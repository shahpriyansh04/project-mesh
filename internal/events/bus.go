// Package events is the in-memory feed behind the dashboard's live view.
// Publishing never blocks: slow subscribers lose events, and noisy event types
// are sampled.
package events

import (
	"slices"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Type classifies an event.
type Type string

// Event types.
const (
	TypeRequest     Type = "request"
	TypeGossip      Type = "gossip"
	TypeRaft        Type = "raft"
	TypeHealth      Type = "health"
	TypeIdempotency Type = "idempotency"
	TypeCluster     Type = "cluster"
)

// Event is one entry of the live feed. It must never carry bodies, header
// values, idempotency keys or secrets.
type Event struct {
	Seq     uint64    `json:"seq"`
	Time    time.Time `json:"time"`
	Type    Type      `json:"type"`
	Message string    `json:"message"`
	// Request is set for TypeRequest only.
	Request *Request `json:"request,omitempty"`
}

// Request summarizes one proxied request.
type Request struct {
	Method     string           `json:"method"`
	Service    string           `json:"service"`
	Path       string           `json:"path"` // without the query
	Status     int              `json:"status"`
	DurationMS float64          `json:"duration_ms"`
	Copy       core.CopyID      `json:"copy,omitempty"`
	Retried    bool             `json:"retried"`
	Protected  bool             `json:"protected"`
	Replayed   bool             `json:"replayed"`
	State      core.RecordState `json:"state,omitempty"`
}

// Options sizes a Bus.
type Options struct {
	History   int // events kept per type for new subscribers
	PerSecond int // events of one type accepted per second; the rest are dropped
	Now       func() time.Time
}

// DefaultOptions returns the production sizes.
func DefaultOptions() Options { return Options{History: 200, PerSecond: 50, Now: time.Now} }

// Bus distributes events. It is safe for concurrent use.
type Bus struct {
	opts Options

	mu      sync.Mutex
	seq     uint64
	history map[Type][]Event
	window  map[Type]window
	subs    map[chan Event]struct{}
	dropped uint64
}

type window struct {
	start time.Time
	count int
}

// NewBus returns an empty bus.
func NewBus(opts Options) *Bus {
	return &Bus{
		opts: opts, history: map[Type][]Event{},
		window: map[Type]window{}, subs: map[chan Event]struct{}{},
	}
}

// Publish adds a plain event.
func (b *Bus) Publish(t Type, message string) { b.publish(Event{Type: t, Message: message}) }

// PublishRequest adds a request event.
func (b *Bus) PublishRequest(r Request) { b.publish(Event{Type: TypeRequest, Request: &r}) }

func (b *Bus) publish(e Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.opts.Now()
	w := b.window[e.Type]
	if now.Sub(w.start) >= time.Second {
		w = window{start: now}
	}
	w.count++
	b.window[e.Type] = w
	if w.count > b.opts.PerSecond {
		b.dropped++
		return
	}
	b.seq++
	e.Seq, e.Time = b.seq, now.UTC()
	h := b.history[e.Type]
	if len(h) >= b.opts.History {
		h = slices.Delete(h, 0, len(h)-b.opts.History+1)
	}
	b.history[e.Type] = append(h, e)
	for ch := range b.subs {
		select {
		case ch <- e:
		default:
			b.dropped++
		}
	}
}

// Recent returns up to limit events of one type, newest first.
func (b *Bus) Recent(t Type, limit int) []Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	h := b.history[t]
	n := max(0, min(limit, len(h)))
	out := make([]Event, 0, n)
	for i := range n {
		out = append(out, h[len(h)-1-i])
	}
	return out
}

// Subscribe returns a buffered feed of new events and a function that ends it.
// The channel is never closed.
func (b *Bus) Subscribe(buffer int) (<-chan Event, func()) {
	ch := make(chan Event, buffer)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[ch] = struct{}{}
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.subs, ch)
	}
}

// Dropped returns the number of events lost to sampling or slow subscribers.
func (b *Bus) Dropped() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.dropped
}
