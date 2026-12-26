package idempotency

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	saveBackoffMin  = 100 * time.Millisecond
	saveBackoffMax  = 5 * time.Second
	saveConcurrency = 16
	// bodyTries is the number of refusals after which a response is saved
	// without its body, in case its size is the reason.
	bodyTries = 3
	// reconcileInterval is how often the node looks for records it left behind.
	reconcileInterval = time.Second
	// maxNotSent is the number of attempts remembered as never sent. A record
	// that turns up later than that is treated as unknown.
	maxNotSent = 10_000
)

type verdictKind int

const (
	notSent  verdictKind = iota // the service certainly did not see the request
	unknown                     // it may have run the request
	complete                    // it answered
)

// notSentLog remembers the last attempts that were certainly never sent.
type notSentLog struct {
	ids  map[string]struct{}
	ring []string
	next int
}

func (l *notSentLog) add(id string) {
	if _, ok := l.ids[id]; ok {
		return
	}
	if len(l.ring) < maxNotSent {
		l.ring = append(l.ring, id)
	} else {
		delete(l.ids, l.ring[l.next])
		l.ring[l.next] = id
		l.next = (l.next + 1) % maxNotSent
	}
	l.ids[id] = struct{}{}
}

// verdict is what became of an attempt.
type verdict struct {
	kind   verdictKind
	reason string
	resp   core.SavedResponse
}

// unsaved is a verdict waiting to be saved.
type unsaved struct {
	id    string
	key   core.RecordKey
	v     verdict
	bytes int // counted in Protector.unsavedBytes
}

// settled reports whether err leaves nothing to do: the change is committed, or
// the record no longer belongs to the attempt.
func settled(err error) bool {
	return err == nil || errors.Is(err, core.ErrConflict) || errors.Is(err, core.ErrNotFound)
}

func (p *Protector) propose(ctx context.Context, id string, key core.RecordKey, v verdict) error {
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	switch v.kind {
	case complete:
		return p.opts.Client.Complete(ctx, key, id, v.resp)
	case unknown:
		return p.opts.Client.MarkUnknown(ctx, key, id, v.reason)
	default:
		err := p.opts.Client.Abort(ctx, key, id)
		if errors.Is(err, core.ErrConflict) {
			// The leader may have marked the attempt unknown. This node knows
			// better: it was not sent and never will be.
			err = p.opts.Client.ResolveNotDone(ctx, key, id)
		}
		return err
	}
}

// save tries once to commit the verdict and leaves the rest to the background.
// It reports whether the verdict is settled.
func (p *Protector) save(ctx context.Context, a *attempt, v verdict) bool {
	a.fallback = v // in case the proposal panics
	p.remember(a.id, v)
	err := p.propose(ctx, a.id, a.key, v)
	if !settled(err) {
		p.opts.Logger.Warn("outcome not saved yet, retrying in the background",
			"service", a.key.Service, "attempt", a.id, "err", err)
		p.enqueue(a, v)
		return false
	}
	p.report(a.id, a.key, v, err)
	p.release(a)
	return true
}

// remember keeps the positive knowledge that an attempt was not sent.
func (p *Protector) remember(id string, v verdict) {
	if v.kind != notSent {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.neverSent.add(id)
}

func (p *Protector) report(id string, key core.RecordKey, v verdict, err error) {
	switch {
	case v.kind == notSent:
	case err != nil:
		p.opts.Logger.Warn("result came too late, the record belongs to a newer attempt or is gone",
			"service", key.Service, "attempt", id, "err", err)
	case v.kind == unknown:
		p.opts.Events.Publish(events.TypeIdempotency,
			fmt.Sprintf("%s: outcome unknown, %s", describe(key), v.reason))
	}
}

// describe names a request without its key.
func describe(key core.RecordKey) string { return key.Method + " /" + key.Service + key.Path }

// enqueue hands the attempt over to saveLoop.
func (p *Protector) enqueue(a *attempt, v verdict) {
	a.handed = true
	p.remember(a.id, v)
	p.mu.Lock()
	size := len(v.resp.Body)
	if size > 0 && p.unsavedBytes+size > maxUnsavedBytes {
		v.resp, size = withoutBody(v.resp), 0
	}
	p.unsaved++
	p.unsavedBytes += size
	p.queue = append(p.queue, unsaved{a.id, a.key, v, size})
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Protector) saveLoop(ctx context.Context) {
	slots := make(chan struct{}, saveConcurrency)
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.wake:
		}
		p.mu.Lock()
		items := p.queue
		p.queue = nil
		p.mu.Unlock()
		for _, u := range items {
			p.background.Go(func() { p.saveUntilSettled(ctx, slots, u) })
		}
	}
}

func (p *Protector) saveUntilSettled(ctx context.Context, slots chan struct{}, u unsaved) {
	refused := 0
	for try := 0; ; try++ {
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}:
		}
		err := p.propose(ctx, u.id, u.key, u.v)
		<-slots
		if settled(err) {
			p.report(u.id, u.key, u.v, err)
			p.mu.Lock()
			p.unsaved--
			p.unsavedBytes -= u.bytes
			p.mu.Unlock()
			p.finish(u.id)
			return
		}
		if !errors.Is(err, core.ErrNoLeader) && !errors.Is(err, core.ErrCommitUnknown) && ctx.Err() == nil {
			refused++
			p.opts.Logger.Error("saving an outcome was refused", "service", u.key.Service, "attempt", u.id, "err", err)
			if refused == bodyTries && u.v.kind == complete && !u.v.resp.BodyOmitted {
				u.v.resp = withoutBody(u.v.resp)
			}
		}
		if !sleep(ctx, backoff(try, saveBackoffMin, saveBackoffMax)) {
			return
		}
	}
}

// backoff returns the delay after the given number of earlier delays: twice as
// long each time up to limit, less up to half of it at random.
func backoff(earlier int, first, limit time.Duration) time.Duration {
	d := first
	for range earlier {
		if d >= limit/2 {
			d = limit
			break
		}
		d *= 2
	}
	d = min(d, limit)
	return d - time.Duration(rand.Int64N(int64(d)/2+1)) //nolint:gosec // jitter needs no secrecy
}

// sleep waits for d and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// reconcileLoop settles in-progress records of this node that nobody works on:
// those of an earlier session, and those from a Begin that was applied after
// its attempt was given up. The local state may lag behind, so a record can also
// look in progress although its outcome is saved. Only an attempt remembered as
// never sent is therefore aborted; any other becomes unknown, which changes
// nothing if its outcome is saved.
func (p *Protector) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	suspects := map[string]struct{}{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// Waiting for a second look saves proposals that change nothing when
		// the local state lags a little.
		found := map[string]struct{}{}
		healthy := true
		for _, rec := range p.opts.Store.OpenRecords() {
			v, stray := p.strayVerdict(rec)
			if !stray {
				continue
			}
			found[rec.AttemptID] = struct{}{}
			if _, again := suspects[rec.AttemptID]; !again || !healthy {
				continue
			}
			err := p.propose(ctx, rec.AttemptID, rec.Key, v)
			if healthy = settled(err); healthy {
				p.report(rec.AttemptID, rec.Key, v, err)
			}
		}
		suspects = found
	}
}

func (p *Protector) strayVerdict(rec core.Record) (verdict, bool) {
	if rec.State != core.RecordInProgress || rec.OwnerNode != p.opts.NodeID {
		return verdict{}, false
	}
	if rec.OwnerSession != p.opts.Session {
		return verdict{kind: unknown, reason: reasonRestarted}, true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, active := p.active[rec.AttemptID]; active {
		return verdict{}, false
	}
	if _, ok := p.neverSent.ids[rec.AttemptID]; ok {
		return verdict{kind: notSent}, true
	}
	return verdict{kind: unknown, reason: "the outcome of the request was not recorded"}, true
}
