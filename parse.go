package main

import (
	"net/netip"
	"strconv"
	"strings"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// ipAttributes hold the client IP; the first one that is not blank wins.
var ipAttributes = [...]string{"client.address", "http.client_ip", "net.peer.ip"}

// parse returns the SERVER spans per client IP of one OTLP message.
func parse(msg []byte) map[ipKey]uint32 {
	var data tracev1.TracesData
	if err := proto.Unmarshal(msg, &data); err != nil {
		badMessages.Inc()
		return nil
	}
	counts := map[ipKey]uint32{}
	var counted, notServer, noIP, badIP int
	for _, rs := range data.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			for _, span := range ss.Spans {
				if span.Kind != tracev1.Span_SPAN_KIND_SERVER {
					notServer++
					continue
				}
				raw := clientIP(span)
				if raw == "" {
					noIP++
					continue
				}
				ip, ok := parseIP(raw)
				if !ok {
					badIP++
					continue
				}
				counted++
				counts[ip]++
			}
		}
	}
	spans.WithLabelValues("counted").Add(float64(counted))
	spans.WithLabelValues("skipped_not_server").Add(float64(notServer))
	spans.WithLabelValues("skipped_no_ip").Add(float64(noIP))
	spans.WithLabelValues("skipped_bad_ip").Add(float64(badIP))
	return counts
}

func clientIP(span *tracev1.Span) string {
	var found [len(ipAttributes)]string
	for _, kv := range span.Attributes {
		for i, name := range ipAttributes {
			if kv.Key == name {
				found[i] = attributeText(kv.Value)
			}
		}
	}
	for _, s := range found {
		if s = strings.TrimSpace(s); s != "" {
			return s
		}
	}
	return ""
}

func attributeText(v *commonv1.AnyValue) string {
	if i, ok := v.GetValue().(*commonv1.AnyValue_IntValue); ok {
		return strconv.FormatInt(i.IntValue, 10)
	}
	return v.GetStringValue()
}

// parseIP accepts an address with or without a port, or an X-Forwarded-For list, whose first entry is the client.
// Clients control this text, so anything that is not exactly an IP address is refused.
func parseIP(s string) (ipKey, bool) {
	s, _, _ = strings.Cut(s, ",")
	s = strings.TrimSpace(s)
	addr, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(s, "["), "]"))
	if err != nil {
		withPort, err := netip.ParseAddrPort(s)
		if err != nil {
			return ipKey{}, false
		}
		addr = withPort.Addr()
	}
	if addr.Zone() != "" {
		return ipKey{}, false
	}
	return addr.As16(), true
}
