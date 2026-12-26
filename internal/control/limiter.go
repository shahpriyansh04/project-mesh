package control

import (
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	loginBurst  = 5
	loginRefill = 10 * time.Second // one more attempt per client
	maxClients  = 1024
)

// limiter is a token bucket per client address. It remembers a bounded number
// of clients: a full bucket says nothing, so it is the first to be forgotten.
type limiter struct {
	now func() time.Time

	mu      sync.Mutex
	buckets map[string]bucket
}

// bucket stores when it will be full again, which implies its current level.
type bucket struct{ fullAt time.Time }

func newLimiter(now func() time.Time) *limiter {
	return &limiter{now: now, buckets: map[string]bucket{}}
}

// take uses one attempt. It returns how long to wait if none is left.
func (l *limiter) take(client string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, known := l.buckets[client]
	if !known {
		l.makeRoomLocked(now)
	}
	if b.fullAt.Before(now) {
		b.fullAt = now
	}
	next := b.fullAt.Add(loginRefill)
	if wait := next.Sub(now) - loginBurst*loginRefill; wait > 0 {
		return wait
	}
	l.buckets[client] = bucket{next}
	return 0
}

func (l *limiter) forget(client string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.buckets, client)
}

func (l *limiter) makeRoomLocked(now time.Time) {
	if len(l.buckets) < maxClients {
		return
	}
	var first string
	var firstFull time.Time
	for client, b := range l.buckets {
		if !b.fullAt.After(now) {
			delete(l.buckets, client)
		} else if firstFull.IsZero() || b.fullAt.Before(firstFull) {
			first, firstFull = client, b.fullAt
		}
	}
	if len(l.buckets) >= maxClients {
		delete(l.buckets, first)
	}
}

// clientKey identifies a client by IPv4 address or IPv6 /64, the smallest
// block a single machine usually controls.
func clientKey(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	ip = ip.Unmap().WithZone("")
	if ip.Is4() {
		return ip.String()
	}
	prefix, err := ip.Prefix(64)
	if err != nil {
		return ip.String()
	}
	return prefix.String()
}
