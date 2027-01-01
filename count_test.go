package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

const now = 500_000

func topOf(v view) string {
	s := ""
	for _, t := range v.top {
		s += fmt.Sprintf("%s=%d ", t.ip, t.n)
	}
	return s
}

func TestWindow(t *testing.T) {
	a, b := key(t, "192.0.2.1"), key(t, "192.0.2.2")
	c := newCounter(100)
	before := testutil.ToFloat64(outsideWindow)
	c.add(a, now-24, now, 1) // oldest hour that still counts
	c.add(a, now, now, 2)
	c.add(a, now-3, now, 4) // late
	c.add(a, now, now, 8)
	c.add(b, now+5, now, 16) // in the future: counts as now
	c.add(b, now-25, now, 32)
	if d := testutil.ToFloat64(outsideWindow) - before; d != 32 {
		t.Errorf("outside window = %v, want 32", d)
	}
	for _, step := range []struct {
		at               uint32
		requests, unique uint64
		top              string
	}{
		{now, 31, 2, "192.0.2.2=16 192.0.2.1=15 "},
		{now + 1, 30, 2, "192.0.2.2=16 192.0.2.1=14 "},
		{now + 22, 26, 2, "192.0.2.2=16 192.0.2.1=10 "},
		{now + 24, 26, 2, "192.0.2.2=16 192.0.2.1=10 "},
		{now + 25, 0, 0, ""},
	} {
		v := c.view(step.at)
		if v.requests != step.requests || v.unique != step.unique || topOf(v) != step.top {
			t.Errorf("at +%d: %d requests, %d IPs, top %s", step.at-now, v.requests, v.unique, topOf(v))
		}
	}
	if len(c.ips) != 0 || len(c.changed) != 0 || c.hours != 0 {
		t.Errorf("expired IPs are still in memory: %v %v %d", c.ips, c.changed, c.hours)
	}
}

func TestTopListIsSortedAndStable(t *testing.T) {
	c := newCounter(1000)
	for i := range 200 {
		c.add(key(t, fmt.Sprintf("10.0.0.%d", i)), now, now, uint32(i/2+1)) // every count twice
	}
	want := "10.0.0.198=100 10.0.0.199=100 10.0.0.196=99 10.0.0.197=99 10.0.0.194=98 10.0.0.195=98 " +
		"10.0.0.192=97 10.0.0.193=97 10.0.0.190=96 10.0.0.191=96 "
	for range 5 {
		if got := topOf(c.view(now)); got != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	}
}

func TestPruneKeepsTheBusiest(t *testing.T) {
	c := newCounter(1000)
	busy := key(t, "192.0.2.1")
	c.add(busy, now, now, 50)
	for i := range 5000 {
		c.add(key(t, fmt.Sprintf("10.0.%d.%d", i>>8, i&255)), now, now, 1)
		if len(c.ips) > 1000 {
			t.Fatalf("%d IPs in memory", len(c.ips))
		}
	}
	if v := c.view(now); v.top[0] != (ipTotal{busy, 50}) {
		t.Errorf("lost the busiest IP: %s", topOf(v))
	}
	for ip := range c.changed {
		if c.ips[ip] == nil {
			t.Fatalf("dropped IP %s would be saved without counts", ip)
		}
	}
}

func TestPruneLimitsTheHours(t *testing.T) {
	busy := key(t, "192.0.2.1")
	c := newCounter(100)
	for h := range uint32(windowHours) {
		for i := range 90 {
			c.add(key(t, fmt.Sprintf("10.0.0.%d", i)), now+h, now+h, uint32(i+1))
		}
		c.add(busy, now+h, now+h, 1000)
	}
	sum := 0
	for _, hours := range c.ips {
		sum += len(hours)
	}
	if c.hours != sum || sum > 100*hoursPerIP {
		t.Errorf("%d hours in memory, counted %d", sum, c.hours)
	}
	if got := c.view(now + windowHours - 1).top[0]; got != (ipTotal{busy, 1000 * windowHours}) {
		t.Errorf("lost the busiest IP: %v", got)
	}
}

func TestRestore(t *testing.T) {
	ip := key(t, "2001:db8::1")
	hours := []hourCount{{now - 30, 1}, {now - 24, 2}, {now, math.MaxUint32}}
	c := newCounter(100)
	c.restore(ip[:], encodeHours(hours), now)
	if got := c.ips[ip]; !slices.Equal(got, hours[1:]) {
		t.Errorf("got %v", got)
	}
	c.restore(ip[:], encodeHours(hours), now) // an older record of the same IP, not compacted yet
	if len(c.changed) != 0 || c.hours != 2 {
		t.Error("restored counts would be saved again")
	}
	c.add(ip, now, now, 1)
	if got := c.ips[ip][1].count; got != math.MaxUint32 {
		t.Errorf("count overflowed to %d", got)
	}
	for name, r := range map[string][2][]byte{
		"key":       {[]byte("192.0.2.1"), encodeHours(hours)},
		"cut off":   {make([]byte, 16), encodeHours(hours)[:4]},
		"too large": {make([]byte, 16), binary.AppendUvarint([]byte{1}, math.MaxUint64)},
		"overlong":  {make([]byte, 16), slices.Repeat([]byte{0xff}, 20)},
		"expired":   {make([]byte, 16), encodeHours(hours[:1])},
		"tombstone": {make([]byte, 16), nil},
	} {
		if c.restore(r[0], r[1], now); len(c.ips) != 1 {
			t.Errorf("%s: record was used", name)
		}
	}
}
