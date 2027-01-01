package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	inputTopic = "otlp-spans-ip"
	stateTopic = "top-ips-state"
	group      = "top-ips"

	kafkaTimeout = 30 * time.Second
)

// The topics live on Tempo's broker and share its disk: k8s-monitoring-helm adds these limits up in values.yaml
// (tempo.kafka). Only closed segments are deleted, so segments are well below the limits.
var (
	// The counts are saved in stateTopic, so the input only has to cover the time the app is down.
	inputConfig = map[string]string{
		"cleanup.policy":  "delete",
		"retention.ms":    "3600000",   // 1 hour
		"retention.bytes": "268435456", // 256 MiB per partition
		"segment.ms":      "600000",
		"segment.bytes":   "67108864",
	}
	// Every record holds all counts of its IP, so only the newest one matters, and none once the window has passed.
	stateConfig = map[string]string{
		"cleanup.policy":  "compact,delete",
		"retention.ms":    "93600000",  // 26 hours
		"retention.bytes": "268435456", // 256 MiB
		"segment.ms":      "3600000",
		"segment.bytes":   "33554432",
	}
)

// run counts until ctx ends or Kafka fails.
func (a *app) run(ctx context.Context) error {
	admin, err := kgo.NewClient(kgo.SeedBrokers(a.brokers...))
	if err != nil {
		return err
	}
	defer admin.Close()
	if err := a.waitForKafka(ctx, admin); err != nil {
		return err
	}
	adm := kadm.NewClient(admin)
	// -1: as many partitions as the broker's default, like a topic the collector creates first
	if err := ensureTopic(ctx, adm, inputTopic, -1, inputConfig); err != nil {
		return err
	}
	if err := ensureTopic(ctx, adm, stateTopic, 1, stateConfig); err != nil {
		return err
	}
	counts := newCounter(maxIPs)
	if err := a.restore(ctx, adm, counts); err != nil {
		return fmt.Errorf("reading %s: %w", stateTopic, err)
	}
	slog.Info("restored", "unique_ips", len(counts.ips))
	return a.consume(ctx, counts)
}

// waitForKafka does not give up: restarting over and over would not help, and would raise an alert about the pod.
func (a *app) waitForKafka(ctx context.Context, cl *kgo.Client) error {
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := cl.Ping(pingCtx)
		cancel()
		if err == nil {
			return nil
		}
		slog.Warn("waiting for Kafka", "err", err)
		a.alive()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func ensureTopic(ctx context.Context, adm *kadm.Client, topic string, partitions int32, config map[string]string) error {
	ctx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	// -1: the broker's default replication
	if _, err := adm.CreateTopic(ctx, partitions, -1, nil, topic); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("creating topic %s: %w", topic, err)
	}
	// Always set the config: the collector may have created the topic first, with the broker's defaults.
	var alter []kadm.AlterConfig
	for name, value := range config {
		alter = append(alter, kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: &value})
	}
	res, err := adm.AlterTopicConfigs(ctx, alter, topic)
	if err == nil {
		_, err = res.On(topic, nil)
		for _, r := range res {
			err = errors.Join(err, r.Err)
		}
	}
	if err != nil {
		return fmt.Errorf("configuring topic %s: %w", topic, err)
	}
	return nil
}

func (a *app) restore(ctx context.Context, adm *kadm.Client, counts *counter) error {
	starts, err := adm.ListStartOffsets(ctx, stateTopic)
	if err = errors.Join(err, starts.Error()); err != nil {
		return err
	}
	ends, err := adm.ListEndOffsets(ctx, stateTopic)
	if err = errors.Join(err, ends.Error()); err != nil {
		return err
	}
	start, _ := starts.Lookup(stateTopic, 0)
	end, _ := ends.Lookup(stateTopic, 0)
	cl, err := kgo.NewClient(kgo.SeedBrokers(a.brokers...), kgo.FetchMaxBytes(4<<20),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{stateTopic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return err
	}
	defer cl.Close()
	now := hourOf(time.Now())
	// The last record is the newest of its IP, so compaction never removes it and the loop always gets there.
	for next := start.Offset; next < end.Offset; {
		pollCtx, cancel := context.WithTimeout(ctx, kafkaTimeout)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if err := fetches.Err(); err != nil {
			return err
		}
		fetches.EachRecord(func(r *kgo.Record) {
			counts.restore(r.Key, r.Value, now)
			next = r.Offset + 1
		})
		a.alive()
	}
	return nil
}

func (a *app) consume(ctx context.Context, counts *counter) error {
	var lostPartitions atomic.Bool
	lost := func(context.Context, *kgo.Client, map[string][]int32) { lostPartitions.Store(true) }
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(a.brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(inputTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(10*time.Second),
		kgo.OnPartitionsRevoked(lost),
		kgo.OnPartitionsLost(lost),
		// Report a topic that was deleted or recreated instead of waiting for it forever.
		kgo.KeepRetryableFetchErrors(),
		// A backlog is compressed about tenfold: keep little of it in memory.
		kgo.FetchMaxBytes(2<<20),
		kgo.MaxConcurrentFetches(1),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordDeliveryTimeout(kafkaTimeout),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	lastFlush, lastPush := time.Now(), time.Time{}
	lags := map[int32]int64{}
	for ctx.Err() == nil {
		a.alive()
		pollCtx, cancel := context.WithTimeout(ctx, time.Second)
		fetches := cl.PollRecords(pollCtx, 100)
		cancel()
		for _, e := range fetches.Errors() {
			if !errors.Is(e.Err, context.DeadlineExceeded) && !errors.Is(e.Err, context.Canceled) {
				return fmt.Errorf("reading %s: %w", inputTopic, e.Err)
			}
		}
		// Another copy of the app took over, or the broker forgot this one. Saving now could overwrite newer counts.
		if lostPartitions.Load() {
			return errors.New("lost the input partitions")
		}
		now := time.Now()
		fetches.EachRecord(func(r *kgo.Record) {
			for ip, n := range parse(r.Value) {
				counts.add(ip, hourOf(r.Timestamp), hourOf(now), n)
			}
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if n := len(p.Records); n > 0 {
				lags[p.Partition] = p.HighWatermark - p.Records[n-1].Offset - 1
			}
		})
		var maxLag int64
		for _, l := range lags {
			maxLag = max(maxLag, l)
		}
		lag.WithLabelValues(inputTopic).Set(float64(maxLag))

		if now.Sub(lastFlush) >= a.flushEvery {
			if err := flush(ctx, cl, counts); err != nil {
				return err
			}
			lastFlush = now
		}
		if now.Sub(lastPush) >= a.pushEvery {
			a.pusher.push(ctx, counts.view(hourOf(now)), now)
			lastPush = now
		}
	}
	a.pusher.wait()
	return flush(ctx, cl, counts)
}

// flush saves the changed counts, then the position in the input. A crash in between counts one interval twice, so a
// shutdown (ctx) does not interrupt it.
func flush(ctx context.Context, cl *kgo.Client, counts *counter) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kafkaTimeout)
	defer cancel()
	var produced kgo.FirstErrPromise
	for ip := range counts.changed {
		cl.Produce(ctx, &kgo.Record{Topic: stateTopic, Key: ip[:], Value: encodeHours(counts.ips[ip])}, produced.Promise())
	}
	if err := errors.Join(cl.Flush(ctx), produced.Err()); err != nil {
		return fmt.Errorf("saving counts: %w", err)
	}
	if err := cl.CommitUncommittedOffsets(ctx); err != nil {
		return fmt.Errorf("committing offsets: %w", err)
	}
	counts.changed = map[ipKey]struct{}{}
	return nil
}
