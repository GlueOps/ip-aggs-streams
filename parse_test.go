package main

import (
	"bytes"
	"maps"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestParseIP(t *testing.T) {
	for in, want := range map[string]string{
		"192.0.2.1":                    "192.0.2.1",
		" 192.0.2.1 ":                  "192.0.2.1",
		"192.0.2.1:8080":               "192.0.2.1",
		"192.0.2.1, 198.51.100.7":      "192.0.2.1",
		"192.0.2.1:8080, 198.51.100.7": "192.0.2.1",
		"2001:DB8::1":                  "2001:db8::1",
		"2001:db8:0:0:0:0:0:1":         "2001:db8::1",
		"[2001:db8::1]":                "2001:db8::1",
		"[2001:db8::1]:443":            "2001:db8::1",
		"::ffff:192.0.2.1":             "192.0.2.1",
		"":                             "",
		",192.0.2.1":                   "",
		"unknown":                      "",
		"example.com":                  "",
		"example.com:80":               "",
		"256.0.0.1":                    "",
		"192.0.2":                      "",
		"dead:beef":                    "",
		"fe80::1%eth0 <text>":          "",
		"[fe80::1%eth0]:80":            "",
		"12345":                        "",
	} {
		got := ""
		if ip, ok := parseIP(in); ok {
			got = ip.String()
		}
		if got != want {
			t.Errorf("parseIP(%q) = %q, want %q", in, got, want)
		}
	}
}

func text(key, value string) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}}}
}

func server(attributes ...*commonv1.KeyValue) *tracev1.Span {
	return &tracev1.Span{Kind: tracev1.Span_SPAN_KIND_SERVER, Attributes: attributes}
}

func message(t *testing.T, spans ...*tracev1.Span) []byte {
	t.Helper()
	b, err := proto.Marshal(&tracev1.TracesData{ResourceSpans: []*tracev1.ResourceSpans{{
		ScopeSpans: []*tracev1.ScopeSpans{{Spans: spans}}}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func key(t *testing.T, ip string) ipKey {
	t.Helper()
	k, ok := parseIP(ip)
	if !ok {
		t.Fatalf("not an IP: %s", ip)
	}
	return k
}

func TestParse(t *testing.T) {
	number := &commonv1.KeyValue{Key: "client.address", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 7}}}
	boolean := &commonv1.KeyValue{Key: "client.address", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_BoolValue{}}}
	client := server(text("client.address", "192.0.2.9"))
	client.Kind = tracev1.Span_SPAN_KIND_CLIENT

	results := []string{"counted", "skipped_not_server", "skipped_no_ip", "skipped_bad_ip"}
	before := map[string]float64{}
	for _, r := range results {
		before[r] = testutil.ToFloat64(spans.WithLabelValues(r))
	}
	got := parse(message(t,
		server(text("net.peer.ip", "192.0.2.3"), text("http.client_ip", "192.0.2.2"), text("client.address", "192.0.2.1")),
		server(text("client.address", " "), text("net.peer.ip", "192.0.2.3"), text("http.client_ip", "192.0.2.2")),
		server(text("net.peer.ip", "192.0.2.1")),
		server(text("client.address", "nonsense"), text("net.peer.ip", "192.0.2.3")), // an invalid value does not fall through
		server(number),
		server(boolean),
		server(text("http.route", "/")),
		server(&commonv1.KeyValue{Key: "client.address"}),
		client,
	))
	want := map[ipKey]uint32{key(t, "192.0.2.1"): 2, key(t, "192.0.2.2"): 1}
	if !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	for i, n := range []float64{3, 1, 4, 1} {
		if d := testutil.ToFloat64(spans.WithLabelValues(results[i])) - before[results[i]]; d != n {
			t.Errorf("%s = %v, want %v", results[i], d, n)
		}
	}
}

// A visitor controls the text of the address: a broken one must not cost the other requests of the message.
func TestParseInvalidUTF8(t *testing.T) {
	msg := message(t,
		server(text("client.address", "192.0.2.1")),
		server(text("client.address", "\x01\x02")),
		server(text("client.address", "192.0.2.1")))
	msg = bytes.Replace(msg, []byte("\x01\x02"), []byte("\xff\xfe"), 1)
	if proto.Unmarshal(msg, &tracev1.TracesData{}) == nil {
		t.Fatal("the message has no invalid text")
	}
	if got := parse(msg); !maps.Equal(got, map[ipKey]uint32{key(t, "192.0.2.1"): 2}) {
		t.Errorf("got %v", got)
	}
}

func TestParseBadMessage(t *testing.T) {
	before := testutil.ToFloat64(badMessages)
	good := message(t, server(text("client.address", "192.0.2.1")))
	for _, msg := range [][]byte{[]byte("not protobuf"), good[:len(good)-1]} {
		if got := parse(msg); len(got) != 0 {
			t.Errorf("got %v", got)
		}
	}
	parse(nil)
	if d := testutil.ToFloat64(badMessages) - before; d != 2 {
		t.Errorf("failed messages = %v, want 2", d)
	}
}
