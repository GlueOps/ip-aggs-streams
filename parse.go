package main

import (
	"errors"
	"net/netip"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

// ipAttributes hold the client IP; the first one that is not blank wins.
var ipAttributes = [...]string{"client.address", "http.client_ip", "net.peer.ip"}

const spanKindServer = 2

// parse returns the SERVER spans per client IP of one OTLP TracesData message. It reads the few fields it needs itself:
// the protobuf library refuses a whole message when one text in it is not valid UTF-8, and a visitor can cause that.
func parse(msg []byte) map[ipKey]uint32 {
	counts := map[ipKey]uint32{}
	var counted, notServer, noIP, badIP int
	// TracesData.resource_spans = 1, ResourceSpans.scope_spans = 2, ScopeSpans.spans = 2
	err := walk(msg, func(num protowire.Number, resourceSpans []byte, _ uint64) error {
		if num != 1 {
			return nil
		}
		return walk(resourceSpans, func(num protowire.Number, scopeSpans []byte, _ uint64) error {
			if num != 2 {
				return nil
			}
			return walk(scopeSpans, func(num protowire.Number, span []byte, _ uint64) error {
				if num != 2 {
					return nil
				}
				kind, raw, err := readSpan(span)
				if err != nil {
					return err
				}
				ip, ok := parseIP(raw)
				switch {
				case kind != spanKindServer:
					notServer++
				case raw == "":
					noIP++
				case !ok:
					badIP++
				default:
					counted++
					counts[ip]++
				}
				return nil
			})
		})
	})
	if err != nil {
		badMessages.Inc()
		return nil
	}
	spans.WithLabelValues("counted").Add(float64(counted))
	spans.WithLabelValues("skipped_not_server").Add(float64(notServer))
	spans.WithLabelValues("skipped_no_ip").Add(float64(noIP))
	spans.WithLabelValues("skipped_bad_ip").Add(float64(badIP))
	return counts
}

// readSpan returns Span.kind (6) and the client IP text from Span.attributes (9).
func readSpan(span []byte) (kind uint64, ip string, err error) {
	var found [len(ipAttributes)]string
	err = walk(span, func(num protowire.Number, attribute []byte, number uint64) error {
		if num == 6 {
			kind = number
		}
		if num != 9 {
			return nil
		}
		// KeyValue.key = 1, KeyValue.value = 2, AnyValue.string_value = 1
		var key, text string
		err := walk(attribute, func(num protowire.Number, b []byte, _ uint64) error {
			if num == 1 {
				key = string(b)
			}
			if num != 2 {
				return nil
			}
			return walk(b, func(num protowire.Number, b []byte, _ uint64) error {
				if num == 1 {
					text = string(b)
				}
				return nil
			})
		})
		for i, name := range ipAttributes {
			if key == name {
				found[i] = text
			}
		}
		return err
	})
	for _, s := range found {
		if s = strings.TrimSpace(s); s != "" {
			return kind, s, err
		}
	}
	return kind, "", err
}

// walk calls field for every field of a protobuf message, with its bytes or its number.
func walk(msg []byte, field func(num protowire.Number, b []byte, number uint64) error) error {
	for len(msg) > 0 {
		num, typ, n := protowire.ConsumeTag(msg)
		if n < 0 {
			return errors.New("bad tag")
		}
		msg = msg[n:]
		var b []byte
		var number uint64
		switch typ {
		case protowire.BytesType:
			b, n = protowire.ConsumeBytes(msg)
		case protowire.VarintType:
			number, n = protowire.ConsumeVarint(msg)
		default:
			n = protowire.ConsumeFieldValue(num, typ, msg)
		}
		if n < 0 {
			return errors.New("bad field")
		}
		if err := field(num, b, number); err != nil {
			return err
		}
		msg = msg[n:]
	}
	return nil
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
