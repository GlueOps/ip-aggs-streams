// loadgen writes made-up requests to the app's input topic and prints the top 10 the app should find.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

const perMessage = 50

func main() {
	total := flag.Int("requests", 30_000, "requests to send")
	rate := flag.Int("rate", 1000, "requests per second")
	ips := flag.Int("ips", 10_000, "distinct quiet IPs, next to 20 busy ones that make 30% of the requests")
	flag.Parse()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("KAFKA_BOOTSTRAP_SERVERS"), ",")...),
		kgo.DefaultProduceTopic("otlp-spans-ip"), kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	sent := map[string]int{}
	next := 0
	tick := time.NewTicker(time.Second * perMessage / time.Duration(*rate))
	for range *total / perMessage {
		var spans []*tracev1.Span
		for range perMessage {
			ip := fmt.Sprintf("192.0.2.%d", int(20*rand.Float64()*rand.Float64()))
			if rand.IntN(10) >= 3 {
				ip = fmt.Sprintf("10.%d.%d.%d", next>>16&255, next>>8&255, next&255)
				next = (next + 1) % *ips
			}
			sent[ip]++
			spans = append(spans, &tracev1.Span{Kind: tracev1.Span_SPAN_KIND_SERVER, Attributes: []*commonv1.KeyValue{{
				Key: "client.address", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: ip}}}}})
		}
		msg, err := proto.Marshal(&tracev1.TracesData{ResourceSpans: []*tracev1.ResourceSpans{{
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: spans}}}}})
		if err != nil {
			log.Fatal(err)
		}
		cl.Produce(context.Background(), &kgo.Record{Value: msg}, func(_ *kgo.Record, err error) {
			if err != nil {
				log.Fatal(err)
			}
		})
		<-tick.C
	}
	if err := cl.Flush(context.Background()); err != nil {
		log.Fatal(err)
	}
	list := make([]string, 0, len(sent))
	for ip := range sent {
		list = append(list, ip)
	}
	slices.SortFunc(list, func(a, b string) int { return sent[b] - sent[a] })
	fmt.Printf("sent %d requests from %d IPs\n", *total/perMessage*perMessage, len(sent))
	for _, ip := range list[:min(10, len(list))] {
		fmt.Println(ip, sent[ip])
	}
}
