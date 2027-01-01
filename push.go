package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

// instance is fixed rather than the pod name: a new pod continues the series of the old one.
const instance = "ip-agg-streams"

// staleNaN is Prometheus' staleness marker: the series ends now instead of after 5 minutes.
var staleNaN = math.Float64frombits(0x7ff0000000000002)

// pusher sends the top list to every Prometheus replica with remote write.
type pusher struct {
	urls   []string
	window string
	client http.Client
	// previous top IPs, to end the series of those that dropped out
	previous map[ipKey]bool
	running  sync.WaitGroup
}

func newPusher(urls []string, window string) *pusher {
	return &pusher{urls: urls, window: window, client: http.Client{Timeout: 10 * time.Second}}
}

func (p *pusher) wait() { p.running.Wait() }

// push sends v in the background, so that a slow Prometheus does not hold up counting. It does not retry: the next push
// sends the full list again, and Prometheus shows the last one for 5 minutes.
func (p *pusher) push(ctx context.Context, v view, at time.Time) {
	p.running.Wait()
	body := snappy.Encode(nil, p.encode(v, at))
	p.running.Go(func() {
		var accepted atomic.Int32
		var sends sync.WaitGroup
		for _, url := range p.urls {
			sends.Go(func() {
				if err := p.post(ctx, url, body); err != nil {
					slog.Warn("remote write failed", "url", url, "err", err)
					return
				}
				accepted.Add(1)
			})
		}
		sends.Wait()
		result := "pushed"
		switch n := int(accepted.Load()); {
		case len(p.urls) == 0:
			result = "no_endpoints"
		case n == 0:
			result = "push_failed"
		case n < len(p.urls):
			result = "partially_pushed"
		}
		pushes.WithLabelValues(result).Inc()
		// Only totals: client IPs stay out of the logs.
		slog.Info("window", "requests", v.requests, "unique_ips", v.unique, "result", result)
	})
}

func (p *pusher) post(ctx context.Context, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("User-Agent", "ip-agg-streams")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	res, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 == 2 {
		return nil
	}
	text, _ := io.ReadAll(io.LimitReader(res.Body, 300))
	return fmt.Errorf("HTTP %d: %s", res.StatusCode, bytes.TrimSpace(text))
}

// encode returns the remote write 1.0 WriteRequest of v.
func (p *pusher) encode(v view, at time.Time) []byte {
	var out []byte
	// remote write wants the labels sorted by name: __name__, instance, ip, job, window
	series := func(name, ip string, value float64) {
		labels := [][2]string{{"__name__", name}, {"instance", instance}}
		if ip != "" {
			labels = append(labels, [2]string{"ip", ip})
		}
		labels = append(labels, [2]string{"job", "ip-agg-streams"})
		if name != "ip_agg_last_push_timestamp_seconds" {
			labels = append(labels, [2]string{"window", p.window})
		}
		out = appendSeries(out, labels, value, at.UnixMilli())
	}
	current := map[ipKey]bool{}
	for _, t := range v.top {
		current[t.ip] = true
		series("ip_agg_top_ip_requests", t.ip.String(), float64(t.n))
	}
	for ip := range p.previous {
		if !current[ip] {
			series("ip_agg_top_ip_requests", ip.String(), staleNaN)
		}
	}
	p.previous = current
	series("ip_agg_unique_ips", "", float64(v.unique))
	series("ip_agg_requests", "", float64(v.requests))
	series("ip_agg_last_push_timestamp_seconds", "", float64(at.Unix()))
	return out
}

// appendSeries appends WriteRequest.timeseries (field 1): labels = 1 {name = 1, value = 2},
// samples = 2 {value = 1, timestamp = 2}.
func appendSeries(out []byte, labels [][2]string, value float64, ms int64) []byte {
	var ts []byte
	for _, l := range labels {
		var b []byte
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, l[0])
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, l[1])
		ts = protowire.AppendTag(ts, 1, protowire.BytesType)
		ts = protowire.AppendBytes(ts, b)
	}
	var sample []byte
	sample = protowire.AppendTag(sample, 1, protowire.Fixed64Type)
	sample = protowire.AppendFixed64(sample, math.Float64bits(value))
	sample = protowire.AppendTag(sample, 2, protowire.VarintType)
	sample = protowire.AppendVarint(sample, uint64(ms))
	ts = protowire.AppendTag(ts, 2, protowire.BytesType)
	ts = protowire.AppendBytes(ts, sample)
	out = protowire.AppendTag(out, 1, protowire.BytesType)
	return protowire.AppendBytes(out, ts)
}
