package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"net/netip"
	"slices"
	"time"
)

const (
	// windowHours full hours before the current one are counted too, so the window covers 24 to 25 hours.
	windowHours = 24
	topIPs      = 10
	// maxIPs and hoursPerIP keep the counts within the pod's memory limit: anyone can send requests with made-up
	// addresses. An IP can have more than hoursPerIP hours, as long as the average does not.
	maxIPs     = 1_000_000
	hoursPerIP = 8
)

// ipKey is an IP address as 16 bytes (IPv4 mapped to IPv6): no pointers, so a million of them stay cheap.
type ipKey [16]byte

func (k ipKey) String() string { return netip.AddrFrom16(k).Unmap().String() }

// hourCount is the requests of one hour; hour counts from the Unix epoch.
type hourCount struct{ hour, count uint32 }

func hourOf(t time.Time) uint32 { return uint32(t.Unix() / 3600) }

// counter holds the requests per IP per hour. Only the main loop uses it.
type counter struct {
	ips map[ipKey][]hourCount
	// changed IPs have counts that are not saved yet
	changed map[ipKey]struct{}
	hours   int // of all IPs together
	max     int
}

func newCounter(max int) *counter {
	return &counter{ips: map[ipKey][]hourCount{}, changed: map[ipKey]struct{}{}, max: max}
}

// add counts n requests of the hour at. An hour in the future, from a wrong clock, counts as now.
func (c *counter) add(ip ipKey, at, now, n uint32) {
	at = min(at, now)
	if at+windowHours < now {
		outsideWindow.Add(float64(n))
		return
	}
	hours := c.ips[ip]
	i := slices.IndexFunc(hours, func(h hourCount) bool { return h.hour == at })
	if i < 0 {
		i = len(hours)
		hours = append(hours, hourCount{hour: at})
		c.hours++
	}
	hours[i].count += min(n, math.MaxUint32-hours[i].count)
	c.ips[ip] = hours
	c.changed[ip] = struct{}{}
	c.prune()
}

func (c *counter) fits(maxIPs int) bool {
	return len(c.ips) <= maxIPs && c.hours <= maxIPs*hoursPerIP
}

func (c *counter) remove(ip ipKey) {
	c.hours -= len(c.ips[ip])
	delete(c.ips, ip)
	delete(c.changed, ip)
}

// prune drops the IPs with the fewest requests once there are too many, until a tenth is free.
func (c *counter) prune() {
	if c.fits(c.max) {
		return
	}
	before, target := len(c.ips), c.max-c.max/10
	for limit := uint64(1); !c.fits(target); limit *= 2 {
		for ip, hours := range c.ips {
			if total(hours) <= limit {
				if c.remove(ip); c.fits(target) {
					break
				}
			}
		}
	}
	slog.Warn("too many distinct IPs, dropped those with the fewest requests", "kept", len(c.ips), "dropped", before-len(c.ips))
}

func total(hours []hourCount) uint64 {
	var n uint64
	for _, h := range hours {
		n += uint64(h.count)
	}
	return n
}

type ipTotal struct {
	ip ipKey
	n  uint64
}

type view struct {
	top              []ipTotal
	requests, unique uint64
}

// view forgets the hours that have left the window and returns the totals of the rest, busiest IPs first.
func (c *counter) view(now uint32) view {
	var v view
	for ip, hours := range c.ips {
		before := len(hours)
		kept := inWindow(hours, now)
		if len(kept) != before {
			c.hours -= before - len(kept)
			c.ips[ip] = kept
		}
		if len(kept) == 0 {
			c.remove(ip)
			continue
		}
		t := ipTotal{ip, total(kept)}
		v.unique++
		v.requests += t.n
		i, _ := slices.BinarySearchFunc(v.top, t, busiestFirst)
		if i < topIPs {
			v.top = slices.Insert(v.top, i, t)
			v.top = v.top[:min(len(v.top), topIPs)]
		}
	}
	return v
}

func inWindow(hours []hourCount, now uint32) []hourCount {
	return slices.DeleteFunc(hours, func(h hourCount) bool { return h.hour+windowHours < now })
}

// busiestFirst breaks ties by address, so that equal counts do not swap places on every push.
func busiestFirst(a, b ipTotal) int {
	if a.n != b.n {
		if a.n > b.n {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.ip[:], b.ip[:])
}

// restore sets the saved counts of an IP. A broken record is skipped: failing would stop every start from here on.
func (c *counter) restore(key, value []byte, now uint32) {
	hours, err := decodeHours(value)
	if len(key) != len(ipKey{}) || err != nil {
		slog.Warn("skipped a broken state record")
		return
	}
	if hours = inWindow(hours, now); len(hours) > 0 {
		c.hours += len(hours) - len(c.ips[ipKey(key)])
		c.ips[ipKey(key)] = slices.Clip(hours)
		c.prune()
	}
}

func encodeHours(hours []hourCount) []byte {
	b := make([]byte, 0, len(hours)*6)
	for _, h := range hours {
		b = binary.AppendUvarint(b, uint64(h.hour))
		b = binary.AppendUvarint(b, uint64(h.count))
	}
	return b
}

func decodeHours(b []byte) ([]hourCount, error) {
	var hours []hourCount
	for len(b) > 0 {
		hour, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, errors.New("bad hour")
		}
		count, m := binary.Uvarint(b[n:])
		if m <= 0 || hour > math.MaxUint32 || count > math.MaxUint32 {
			return nil, errors.New("bad count")
		}
		hours = append(hours, hourCount{uint32(hour), uint32(count)})
		b = b[n+m:]
	}
	return hours, nil
}
