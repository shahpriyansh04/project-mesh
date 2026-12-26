// Package proxy routes HTTP requests to copies of services: it serves the
// ingress, picks a copy, calls it directly or through the node that owns it,
// and runs requests that other nodes forward to this one.
//
// Only HTTP/1.1 is spoken to services. Trailers are not passed on, and protocol
// upgrades such as WebSockets are refused.
package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// Dispatcher picks copies and calls them. It implements core.Dispatcher. Create
// it with NewDispatcher.
type Dispatcher struct {
	opts  DispatcherOptions
	local *localCaller
	next  sync.Map // turnKey to *atomic.Uint64, the round-robin position

	ingress   atomic.Int64 // requests inside Handler
	forwarded atomic.Int64 // requests inside ForwardServer
	attempts  atomic.Int64 // dispatched requests whose response is not closed
}

var _ core.Dispatcher = (*Dispatcher)(nil)

// DispatcherOptions holds what a Dispatcher needs. All fields are required.
type DispatcherOptions struct {
	NodeID     core.NodeID
	Store      *state.Store
	Membership core.Membership
	Peers      core.PeerConns
	Traffic    TrafficCounter
}

// TrafficCounter counts every request, unlike the live feed, which is sampled.
// It is called on the path of each request, so it must be fast.
type TrafficCounter interface {
	// Ingress counts a request from a client that was answered after d.
	Ingress(d time.Duration, failed, replayed bool)
	// Sent counts a request that this node sent to a copy, on whatever node,
	// and whose response started after d.
	Sent(id core.CopyID, d time.Duration, failed bool)
}

// NewDispatcher returns a dispatcher. Close it to drop idle connections.
func NewDispatcher(opts DispatcherOptions) *Dispatcher {
	return &Dispatcher{opts: opts, local: newLocalCaller()}
}

// Close drops idle connections to services. Running requests are not affected.
func (d *Dispatcher) Close() { d.local.close() }

// InFlight returns the number of requests this node is working on: requests
// from clients, requests forwarded by other nodes, and protected attempts that
// outlive their client. It is zero only when none is left.
func (d *Dispatcher) InFlight() int64 {
	// An attempt normally belongs to an ingress request and must not count twice.
	return max(d.ingress.Load(), d.attempts.Load()) + d.forwarded.Load()
}

// Routable returns the copies of service that can receive traffic now, ordered
// by ID. Copies on suspected nodes are included only if there are no others.
func (d *Dispatcher) Routable(service string) []core.ServiceCopy {
	return d.routable(d.opts.Store.CopiesOf(service), nil)
}

func (d *Dispatcher) routable(copies []core.ServiceCopy, exclude []core.CopyID) []core.ServiceCopy {
	var alive, suspected []core.ServiceCopy
	for _, c := range copies {
		if slices.Contains(exclude, c.ID) || !d.opts.Membership.Healthy(c.ID) {
			continue
		}
		if n, ok := d.opts.Store.Node(c.NodeID); !ok || n.Draining {
			continue
		}
		switch d.liveness(c.NodeID) {
		case core.Alive:
			alive = append(alive, c)
		case core.Suspected:
			suspected = append(suspected, c)
		case core.Dead:
		}
	}
	if len(alive) > 0 {
		return alive
	}
	return suspected
}

func (d *Dispatcher) liveness(id core.NodeID) core.Liveness {
	if id == d.opts.NodeID {
		return core.Alive
	}
	return d.opts.Membership.Liveness(id)
}

// turnKey separates retries from first attempts. If they shared a position, a
// failing copy could get every first attempt and a working one every retry.
type turnKey struct {
	service string
	retry   bool
}

func (d *Dispatcher) pick(service string, exclude []core.CopyID) (core.ServiceCopy, error) {
	copies := d.opts.Store.CopiesOf(service)
	if len(copies) == 0 {
		return core.ServiceCopy{}, fmt.Errorf("%w: %w: %q", core.ErrNotSent, core.ErrUnknownService, service)
	}
	candidates := d.routable(copies, exclude)
	if len(candidates) == 0 {
		return core.ServiceCopy{}, fmt.Errorf("%w: %w: %s", core.ErrNotSent, core.ErrNoHealthyCopy, service)
	}
	key := turnKey{service, len(exclude) > 0}
	counter, ok := d.next.Load(key)
	if !ok {
		counter, _ = d.next.LoadOrStore(key, new(atomic.Uint64))
	}
	n := counter.(*atomic.Uint64).Add(1) - 1
	return candidates[n%uint64(len(candidates))], nil
}

// Dispatch implements core.Dispatcher. Like an http.RoundTripper it always
// closes the request body, possibly after it returns. The caller must close the
// response body even if it does not read it.
func (d *Dispatcher) Dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, core.CopyID, error) {
	target, err := d.pick(req.Service, req.Exclude)
	if err != nil {
		closeBody(req.Request)
		return nil, "", err
	}
	resp, err := d.call(ctx, target, req.Request, req.StartBy)
	return resp, target.ID, err
}

// DispatchTo sends one request to the named copy, healthy or not. Its errors
// are those of Dispatch.
func (d *Dispatcher) DispatchTo(ctx context.Context, id core.CopyID, req *http.Request) (*http.Response, error) {
	target, ok := d.opts.Store.Copy(id)
	if !ok {
		closeBody(req)
		return nil, fmt.Errorf("%w: copy %s: %w", core.ErrNotSent, id, core.ErrNotFound)
	}
	return d.call(ctx, target, req, time.Time{})
}

func (d *Dispatcher) call(ctx context.Context, target core.ServiceCopy, req *http.Request, startBy time.Time) (*http.Response, error) {
	d.attempts.Add(1)
	call := d.callRemote
	if target.NodeID == d.opts.NodeID {
		call = d.local.call
	}
	out := withKnownBody(req) // may wait for the client
	expired := ctx.Err() != nil
	start := time.Now()
	resp, err := call(ctx, target, out, startBy)
	if !expired && !gaveUp(err) {
		failed := err == nil && resp.StatusCode >= http.StatusInternalServerError || err != nil && !clientLeft(ctx, req)
		d.opts.Traffic.Sent(target.ID, time.Since(start), failed)
	}
	if err != nil {
		d.attempts.Add(-1)
		return nil, err
	}
	resp.Header.Set(headerServedBy, string(target.NodeID)+"/"+target.Service)
	resp.Body = &countedBody{ReadCloser: resp.Body, open: &d.attempts}
	return resp, nil
}

// gaveUp reports that the mesh dropped a request before it was sent, because
// the client had left or StartBy had passed. That says nothing about the copy.
// A peer gives its reason as text only.
func gaveUp(err error) bool {
	return errors.Is(err, core.ErrNotSent) &&
		(errors.Is(err, context.Canceled) || strings.Contains(err.Error(), errTooLate.Error()))
}

// clientLeft reports that a request failed because of its client.
func clientLeft(ctx context.Context, req *http.Request) bool {
	body, _ := req.Body.(*ingressBody)
	return clientGone(ctx) || body.failed()
}

// countedBody keeps a request counted until its response is closed.
type countedBody struct {
	io.ReadCloser
	open *atomic.Int64
	once sync.Once
}

func (b *countedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.open.Add(-1) })
	return err
}

// notSentError reports a failure before any byte reached the service. The cause
// is included as text only: a dial timeout would otherwise look like the
// expiry of the caller's deadline.
func notSentError(ctx context.Context, doing string, cause error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w: %w", doing, core.ErrNotSent, ctx.Err())
	}
	return fmt.Errorf("%s: %w: %s", doing, core.ErrNotSent, cause.Error())
}

// ambiguousError reports a failure after which the service may have run the
// request. It matches context.DeadlineExceeded only if ctx or cause says that
// the request's own deadline passed.
func ambiguousError(ctx context.Context, doing string, cause error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", doing, ctx.Err())
	}
	var expired *deadlineError
	if errors.As(cause, &expired) {
		return fmt.Errorf("%s: %w", doing, expired)
	}
	return fmt.Errorf("%s: %s", doing, cause.Error())
}

// remaining returns the time left until by. A machine that slept may have a
// monotonic clock that stood still, and the wall clock can be set back, so the
// clock that is further ahead counts.
func remaining(by time.Time) time.Duration {
	now := time.Now()
	return min(by.Sub(now), by.Round(0).Sub(now.Round(0)))
}

// tooLate reports that by has passed. The zero time never does.
func tooLate(by time.Time) bool { return !by.IsZero() && remaining(by) <= 0 }

// deadlineError is a deadline that the node running the request saw expire.
type deadlineError struct{ message string }

func (e *deadlineError) Error() string { return e.message }
func (e *deadlineError) Unwrap() error { return context.DeadlineExceeded }

func hasBody(r *http.Request) bool { return r.Body != nil && r.Body != http.NoBody }

// withKnownBody settles what net/http leaves open: a body with ContentLength 0
// has an unknown length. The protector passes empty bodies that way, and they
// must not become "Transfer-Encoding: chunked", which some services refuse.
func withKnownBody(r *http.Request) *http.Request {
	if !hasBody(r) || r.ContentLength != 0 {
		return r
	}
	out := *r
	var first [1]byte
	n, err := io.ReadFull(r.Body, first[:])
	if errors.Is(err, io.EOF) {
		_ = r.Body.Close() // read to the end
		out.Body = http.NoBody
		return &out
	}
	// Any other error shows up again when the body is read on.
	out.ContentLength = -1
	out.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(first[:n]), r.Body), r.Body}
	return &out
}

func closeBody(r *http.Request) {
	if r.Body != nil {
		_ = r.Body.Close() // nothing was sent, so there is no write to lose
	}
}

// checkStatus refuses codes that cannot be passed on as a final response.
func checkStatus(code int) error {
	if code < 200 || code > 999 {
		return errors.New("service sent the unusable status " + strings.TrimSpace(http.StatusText(code)+" "+fmt.Sprint(code)))
	}
	return nil
}
