package main

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/encoding/protowire"
)

// fields splits a protobuf message into its fields.
func fields(b []byte) (nums []protowire.Number, values [][]byte) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		b = b[n:]
		n = protowire.ConsumeFieldValue(num, typ, b)
		v := b[:n]
		if typ == protowire.BytesType {
			v, _ = protowire.ConsumeBytes(v)
		}
		nums, values, b = append(nums, num), append(values, v), b[n:]
	}
	return nums, values
}

// fakePrometheus decodes remote writes; status returns the response code of each request.
type fakePrometheus struct {
	*httptest.Server
	mu       sync.Mutex
	requests int
	series   map[string]float64 // last accepted write
}

func newFakePrometheus(t *testing.T, status func(request int) int) *fakePrometheus {
	f := &fakePrometheus{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.requests++
		if code := status(f.requests); code != 200 {
			w.WriteHeader(code)
			return
		}
		body, _ := io.ReadAll(r.Body)
		raw, err := snappy.Decode(nil, body)
		if err != nil {
			t.Error(err)
		}
		f.series = map[string]float64{}
		_, all := fields(raw)
		for _, ts := range all {
			var labels []string
			var value float64
			nums, parts := fields(ts)
			for i, part := range parts {
				_, v := fields(part)
				if nums[i] == 1 {
					labels = append(labels, fmt.Sprintf("%s=%s", v[0], v[1]))
					continue
				}
				bits, _ := protowire.ConsumeFixed64(v[0])
				value = math.Float64frombits(bits)
			}
			if !slices.IsSorted(labels) {
				t.Errorf("labels are not sorted: %v", labels)
			}
			f.series[strings.Join(labels, ",")] = value
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakePrometheus) last() map[string]float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.series)
}

func (f *fakePrometheus) forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.series = nil
}

func ok(int) int { return 200 }

func push(p *pusher, v view) {
	p.push(context.Background(), v, time.Unix(1_800_000_000, 0))
	p.wait()
}

func TestPushedSeries(t *testing.T) {
	prom := newFakePrometheus(t, ok)
	p := newPusher([]string{prom.URL}, "24h")
	a, b := key(t, "192.0.2.1"), key(t, "2001:db8::1")
	push(p, view{top: []ipTotal{{a, 5}, {b, 3}}, requests: 8, unique: 2})
	const tail = "instance=ip-agg-streams,job=ip-agg-streams"
	topSeries := func(ip string) string {
		return "__name__=ip_agg_top_ip_requests,instance=ip-agg-streams,ip=" + ip + ",job=ip-agg-streams,window=24h"
	}
	want := map[string]float64{
		topSeries("192.0.2.1"):                                5,
		topSeries("2001:db8::1"):                              3,
		"__name__=ip_agg_requests," + tail + ",window=24h":    8,
		"__name__=ip_agg_unique_ips," + tail + ",window=24h":  2,
		"__name__=ip_agg_last_push_timestamp_seconds," + tail: 1_800_000_000,
	}
	if got := prom.last(); !maps.Equal(got, want) {
		t.Errorf("got %v", got)
	}

	// an IP that leaves the top list gets one staleness marker
	push(p, view{top: []ipTotal{{b, 4}}})
	if got, ok := prom.last()[topSeries("192.0.2.1")]; !ok || math.Float64bits(got) != 0x7ff0000000000002 {
		t.Errorf("no staleness marker: %v", prom.last())
	}
	push(p, view{top: []ipTotal{{b, 4}}})
	if _, ok := prom.last()[topSeries("192.0.2.1")]; ok {
		t.Error("staleness marker sent twice")
	}
}

func TestPushOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name, result string
		status       func(int) int // of the second Prometheus
		requests     int
	}{
		{"all fine", "pushed", ok, 1},
		{"retry after 503", "pushed", func(n int) int { return map[bool]int{true: 503, false: 200}[n < 3] }, 3},
		{"retry after 429", "pushed", func(n int) int { return map[bool]int{true: 429, false: 200}[n < 2] }, 2},
		{"gives up", "partially_pushed", func(int) int { return 500 }, 3},
		{"refused", "partially_pushed", func(int) int { return 400 }, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			good, other := newFakePrometheus(t, ok), newFakePrometheus(t, tt.status)
			p := newPusher([]string{good.URL, other.URL}, "24h")
			p.retryDelay = time.Millisecond
			before := testutil.ToFloat64(pushes.WithLabelValues(tt.result))
			push(p, view{})
			if d := testutil.ToFloat64(pushes.WithLabelValues(tt.result)) - before; d != 1 {
				t.Errorf("%s = %v, want 1", tt.result, d)
			}
			if other.requests != tt.requests || good.last() == nil {
				t.Errorf("%d requests, want %d; healthy Prometheus got %v", other.requests, tt.requests, good.last())
			}
		})
	}
}

func TestPushFailsOrHasNoEndpoint(t *testing.T) {
	down := newFakePrometheus(t, ok)
	down.Close()
	for result, urls := range map[string][]string{"push_failed": {down.URL}, "no_endpoints": nil} {
		p := newPusher(urls, "24h")
		p.retryDelay = time.Millisecond
		before := testutil.ToFloat64(pushes.WithLabelValues(result))
		push(p, view{})
		if d := testutil.ToFloat64(pushes.WithLabelValues(result)) - before; d != 1 {
			t.Errorf("%s = %v, want 1", result, d)
		}
	}
}
