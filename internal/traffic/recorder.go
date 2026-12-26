// Package traffic counts the requests of this node per second, exactly and in
// fixed memory, and gathers the counts of all nodes when somebody asks.
package traffic

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	// maxWindow is the longest time to look back, in seconds.
	maxWindow = 60
	// slots leaves room for the current second and for a slow reader.
	slots = maxWindow + 4
)

// Recorder counts the requests of the last minute. It is safe for concurrent
// use. Create it with NewRecorder.
type Recorder struct {
	clock   *clock
	ingress *series

	// copies is replaced, never changed, so that counting needs no shared lock.
	copies atomic.Pointer[map[core.CopyID]*series]
	mu     sync.Mutex // serializes replacing copies
}

// NewRecorder returns a recorder that covers the time from now on.
func NewRecorder(now func() time.Time) *Recorder {
	r := &Recorder{clock: newClock(now), ingress: &series{}}
	r.copies.Store(&map[core.CopyID]*series{})
	return r
}

// Ingress counts a request from a client that was answered after d.
func (r *Recorder) Ingress(d time.Duration, failed, replayed bool) {
	r.ingress.add(r.clock, d, failed, replayed)
}

// Sent counts a request that this node sent to a copy, on whatever node, and
// whose response started after d.
func (r *Recorder) Sent(id core.CopyID, d time.Duration, failed bool) {
	for {
		s, ok := (*r.copies.Load())[id]
		if !ok {
			s = r.create(id)
		}
		if s.add(r.clock, d, failed, false) {
			return
		}
	}
}

func (r *Recorder) create(id core.CopyID) *series {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := r.withoutIdleLocked()
	s, ok := next[id]
	if !ok {
		s = &series{}
		next[id] = s
	}
	r.copies.Store(&next)
	return s
}

// withoutIdleLocked returns a copy of the map without the series that have
// nothing left to report.
func (r *Recorder) withoutIdleLocked() map[core.CopyID]*series {
	next := maps.Clone(*r.copies.Load())
	maps.DeleteFunc(next, func(_ core.CopyID, s *series) bool { return s.retire(r.clock) })
	return next
}

// Report returns the counts of the last window seconds without the current one.
func (r *Recorder) Report(window int) *meshv1.ReportResponse {
	now, from := r.clock.read()
	from = min(now, max(from, now-int64(window)))
	out := &meshv1.ReportResponse{CoveredSeconds: int32(now - from)} //nolint:gosec // at most window
	out.Ingress, out.Replayed = r.ingress.sum(from, now)
	for id, s := range r.active() {
		if t, _ := s.sum(from, now); t.GetRequests() > 0 {
			out.Copies = append(out.Copies, &meshv1.CopyTraffic{CopyId: string(id), Series: t})
		}
	}
	return out
}

func (r *Recorder) active() map[core.CopyID]*series {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := r.withoutIdleLocked()
	r.copies.Store(&next)
	return next
}

// series holds one count per second in a ring.
type series struct {
	mu      sync.Mutex
	last    int64 // the second of the latest request
	used    bool
	retired bool // no longer in the map; add nothing
	ring    [slots]second
}

type second struct {
	number   int64
	requests uint32
	failed   uint32
	replayed uint32
	latency  [latencyBuckets]uint32
}

// add returns false if the series is retired. The clock is read under the lock,
// so nothing is added to a second that a reader has seen as past.
func (s *series) add(c *clock, d time.Duration, failed, replayed bool) bool {
	bucket := latencyBucket(d)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return false
	}
	now, _ := c.read()
	slot := &s.ring[now%slots]
	if slot.number != now {
		*slot = second{number: now}
	}
	slot.requests++
	slot.latency[bucket]++
	if failed {
		slot.failed++
	}
	if replayed {
		slot.replayed++
	}
	s.last, s.used = now, true
	return true
}

// retire bars further requests if the last one is over a minute old. A series
// without any was created just now, for a request that is about to be added.
func (s *series) retire(c *clock) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, _ := c.read()
	s.retired = s.used && now-s.last > maxWindow
	return s.retired
}

// sum adds up the seconds from (included) to until (excluded).
func (s *series) sum(from, until int64) (_ *meshv1.TrafficSeries, replayed uint64) {
	out := &meshv1.TrafficSeries{}
	var latency [latencyBuckets]uint64
	s.mu.Lock()
	for n := from; n < until; n++ {
		slot := &s.ring[n%slots]
		if slot.number != n {
			continue
		}
		out.Requests += uint64(slot.requests)
		out.Failed += uint64(slot.failed)
		replayed += uint64(slot.replayed)
		for i, count := range slot.latency {
			latency[i] += uint64(count)
		}
	}
	s.mu.Unlock()
	filled := len(latency)
	for filled > 0 && latency[filled-1] == 0 {
		filled--
	}
	out.LatencyBuckets = append(out.LatencyBuckets, latency[:filled]...)
	return out, replayed
}
