package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestKafka runs the whole app against the real broker of compose.yaml: docker compose run --rm test
func TestKafka(t *testing.T) {
	brokers := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if brokers == "" {
		t.Skip("KAFKA_BOOTSTRAP_SERVERS is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	deleteTopics := func() {
		_, _ = adm.DeleteTopics(ctx, inputTopic, stateTopic)
	}
	deleteTopics()
	_, _ = adm.DeleteGroups(ctx, group)
	time.Sleep(2 * time.Second) // the broker deletes them in the background

	send := func(ip string, messages int, age time.Duration) {
		t.Helper()
		// a new client each time: an old one remembers topics that were deleted
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.DefaultProduceTopic(inputTopic), kgo.AllowAutoTopicCreation())
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		msg := message(t, server(text("client.address", ip)), server(text("client.address", ip)))
		for range messages {
			r := &kgo.Record{Value: msg, Timestamp: time.Now().Add(-age)}
			if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
	}
	prom := newFakePrometheus(t, 200)
	start := func(flushEvery time.Duration) (stop func() error, done chan error) {
		prom.forget() // what the previous run pushed
		a := &app{brokers: strings.Split(brokers, ","), pusher: newPusher([]string{prom.URL}, "24h"),
			flushEvery: flushEvery, pushEvery: 200 * time.Millisecond}
		runCtx, cancel := context.WithCancel(ctx)
		done = make(chan error, 1)
		go func() { done <- a.run(runCtx) }()
		return func() error { cancel(); return <-done }, done
	}
	waitFor := func(requests, unique float64) {
		t.Helper()
		const labels = ",instance=ip-agg-streams,job=ip-agg-streams,window=24h"
		var got map[string]float64
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			got = prom.last()
			if got["__name__=ip_agg_requests"+labels] == requests && got["__name__=ip_agg_unique_ips"+labels] == unique {
				return
			}
		}
		t.Fatalf("want %v requests from %v IPs, got %v", requests, unique, got)
	}

	// The collector creates the topic before the app runs, with the broker's defaults.
	send("192.0.2.1", 5, 0)
	stop, _ := start(100 * time.Millisecond)
	waitFor(10, 1)
	send("192.0.2.2", 3, 2*time.Hour)
	waitFor(16, 2)
	configs, err := adm.DescribeTopicConfigs(ctx, inputTopic, stateTopic)
	if err != nil {
		t.Fatal(err)
	}
	for topic, want := range map[string]map[string]string{inputTopic: inputConfig, stateTopic: stateConfig} {
		got := map[string]string{}
		res, _ := configs.On(topic, nil)
		for _, c := range res.Configs {
			got[c.Key] = c.MaybeValue()
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %s = %q, want %q", topic, k, got[k], v)
			}
		}
	}
	if err := stop(); err != nil {
		t.Fatal("clean stop:", err)
	}

	// Requests sent while the app is down are counted after the start, on top of the saved counts.
	send("192.0.2.1", 2, 0)
	stop, done := start(time.Hour) // saves only when it stops
	waitFor(20, 2)
	send("192.0.2.3", 1, 0)
	waitFor(22, 3)
	if err := stop(); err != nil {
		t.Fatal("clean stop:", err)
	}

	// A broker that lost its topics ends the app; the next start counts from zero.
	stop, done = start(100 * time.Millisecond)
	waitFor(22, 3)
	deleteTopics()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("stopped without an error")
		}
		t.Log("stopped with:", err)
	case <-time.After(45 * time.Second):
		t.Fatal("still running without its topics")
	}
	time.Sleep(2 * time.Second)
	send("192.0.2.9", 4, 0)
	stop, _ = start(100 * time.Millisecond)
	waitFor(8, 1)
	if err := stop(); err != nil {
		t.Fatal("clean stop:", err)
	}
}
