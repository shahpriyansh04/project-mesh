// Package idempotency keeps requests that carry an Idempotency-Key from running
// twice. Protector answers such requests on every node; Resolver settles
// unknown outcomes on the Raft leader.
//
// Two rules carry the safety of the package:
//
//   - A request is sent only by the attempt whose Begin was committed, once,
//     and its first byte only within beginWindow of asking for it, wherever the
//     service runs (core.DispatchRequest.StartBy).
//   - The leader calls no check hook, and allows no retry of a repeatable
//     request, sooner than orphanGrace after it first saw the attempt.
//     orphanGrace is longer than beginWindow, so by then the attempt was
//     already sent or never will be.
package idempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// beginWindow limits the time between asking for an attempt and
	// writing its first byte to the service.
	beginWindow = 4 * time.Second
	// saveTimeout limits one try to save an outcome.
	saveTimeout = 4 * time.Second
	// maxUnsaved is the number of unsaved outcomes above which new requests are
	// refused. Saving fails only without a majority, so little is lost.
	maxUnsaved = 1000
	// maxUnsavedBytes limits the response bodies kept for saving later. Beyond
	// it a response is saved without its body.
	maxUnsavedBytes = 64 << 20
)

// Options configures a Protector. Every field is required.
type Options struct {
	NodeID core.NodeID
	// Session identifies this process. It must be new on every start and equal
	// to the session announced through gossip.
	Session    string
	Store      *state.Store
	Client     *state.Client
	Dispatcher core.Dispatcher
	Config     config.Idempotency
	// RequestTimeout limits the single attempt to run a request.
	RequestTimeout time.Duration
	// MaxBody limits the buffered request body in bytes.
	MaxBody int64
	Events  *events.Bus
	Logger  *slog.Logger
}

// Protector implements core.Protector.
type Protector struct {
	opts Options
	stop context.CancelFunc
	// background counts the goroutines started by NewProtector and their children.
	background sync.WaitGroup
	// attempts counts attempts that are running or whose outcome is not saved.
	attempts sync.WaitGroup
	wake     chan struct{}

	mu           sync.Mutex
	closed       bool
	active       map[string]struct{} // attempt IDs counted by attempts
	neverSent    notSentLog
	queue        []unsaved
	unsaved      int
	unsavedBytes int
}

var _ core.Protector = (*Protector)(nil)

// NewProtector returns a running Protector. Close stops it.
func NewProtector(opts Options) *Protector {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Protector{
		opts: opts, stop: cancel, wake: make(chan struct{}, 1), active: map[string]struct{}{},
		neverSent: notSentLog{ids: map[string]struct{}{}},
	}
	p.background.Go(func() { p.saveLoop(ctx) })
	p.background.Go(func() { p.reconcileLoop(ctx) })
	return p
}

// Close refuses new requests and waits until the running ones have ended and
// their outcomes are saved. When ctx ends first it gives up and returns its
// error; the records left in progress become unknown.
func (p *Protector) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	drained := make(chan struct{})
	go func() {
		p.attempts.Wait()
		close(drained)
	}()
	var err error
	select {
	case <-drained:
	case <-ctx.Done():
		err = fmt.Errorf("save the outcomes of protected requests: %w", ctx.Err())
	}
	p.stop()
	p.background.Wait()
	return err
}

// attempt is one try to run a request.
type attempt struct {
	id      string
	key     core.RecordKey
	timeout time.Duration
	// fallback is the outcome to save when the handler ends without a verdict,
	// that is, when it panics.
	fallback verdict
	// handed is set once the outcome is saved, queued, or not needed.
	handed bool
}

func (p *Protector) start(key core.RecordKey, timeout time.Duration) (*attempt, *meshError) {
	a := &attempt{id: rand.Text(), key: key, timeout: timeout, fallback: verdict{kind: notSent}}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, &meshError{http.StatusServiceUnavailable, "draining", "this node is shutting down"}
	}
	if p.unsaved >= maxUnsaved {
		return nil, &errNoQuorum
	}
	p.active[a.id] = struct{}{}
	p.attempts.Add(1)
	return a, nil
}

// release ends an attempt that has nothing left to save.
func (p *Protector) release(a *attempt) {
	a.handed = true
	p.finish(a.id)
}

func (p *Protector) finish(id string) {
	p.mu.Lock()
	delete(p.active, id)
	p.mu.Unlock()
	p.attempts.Done()
}

func (p *Protector) timeout(rule *core.Rule) time.Duration {
	if rule != nil && rule.TimeoutMS > 0 {
		return time.Duration(rule.TimeoutMS) * time.Millisecond
	}
	return p.opts.RequestTimeout
}

// ServeProtected implements core.Protector. It panics with
// http.ErrAbortHandler when a response too large to buffer breaks off after its
// start was sent, or cannot be written to w, because only a cut connection
// tells the client. r need not come from a server: its method, URL, header and
// body are enough, and w needs no optional interfaces.
func (p *Protector) ServeProtected(w http.ResponseWriter, r *http.Request, req core.ProtectedRequest) core.ProtectedResult {
	body, fail := p.readBody(w, r)
	if fail != nil {
		fail.write(w)
		return core.ProtectedResult{}
	}
	key := core.RecordKey{Service: req.Service, Method: r.Method, Path: req.Path, Key: req.Key}
	hash := fingerprint(body, r.URL.RawQuery)
	// The log stores strings as JSON, which would merge different invalid ones.
	if key.Key == "" || !utf8.ValidString(key.Key) || !utf8.ValidString(key.Path) || !utf8.ValidString(hash) {
		(&meshError{http.StatusBadRequest, "bad_key", "the key, path and query must be valid UTF-8, and the key not empty"}).write(w)
		return core.ProtectedResult{}
	}
	a, fail := p.start(key, p.timeout(req.Rule))
	if fail != nil {
		fail.write(w)
		return core.ProtectedResult{}
	}
	defer func() {
		if !a.handed {
			p.enqueue(a, a.fallback)
		}
	}()
	// From here on a client that disconnects changes nothing.
	ctx := context.WithoutCancel(r.Context())
	asked := time.Now()
	acquired, result := p.begin(ctx, w, r, a, hash, asked)
	if !acquired {
		return result
	}
	return p.execute(ctx, w, r, a, core.DispatchRequest{
		Service: a.key.Service, Request: outbound(r, req, body), StartBy: asked.Add(beginWindow),
	})
}

func (p *Protector) readBody(w http.ResponseWriter, r *http.Request) ([]byte, *meshError) {
	if r.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, p.opts.MaxBody))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, &meshError{
			http.StatusRequestEntityTooLarge, "body_too_large",
			fmt.Sprintf("the body of a request with a key is limited to %d bytes", p.opts.MaxBody),
		}
	case err != nil:
		return nil, &meshError{http.StatusBadRequest, "bad_request", "the request body could not be read"}
	}
	return body, nil
}

func fingerprint(body []byte, rawQuery string) string {
	sum := sha256.Sum256(body)
	out := hex.EncodeToString(sum[:])
	if rawQuery != "" {
		out += "?" + rawQuery
	}
	return out
}

// begin claims the key. When it does not return true it has answered the client.
func (p *Protector) begin(
	ctx context.Context, w http.ResponseWriter, r *http.Request, a *attempt, hash string, asked time.Time,
) (bool, core.ProtectedResult) {
	bctx, cancel := context.WithTimeout(ctx, beginWindow)
	defer cancel()
	res, err := p.opts.Client.Begin(bctx, state.BeginParams{
		Key: a.key, Fingerprint: hash, AttemptID: a.id,
		OwnerNode: p.opts.NodeID, OwnerSession: p.opts.Session, TimeoutMS: a.timeout.Milliseconds(),
	})
	if err != nil {
		if errors.Is(err, core.ErrNoLeader) || errors.Is(err, core.ErrInvalid) {
			p.release(a) // certainly no record
		} else {
			p.enqueue(a, verdict{kind: notSent})
		}
		p.opts.Logger.Warn("protected request refused: attempt not recorded",
			"service", a.key.Service, "attempt", a.id, "err", err)
		errNoQuorum.write(w)
		return false, core.ProtectedResult{}
	}
	if res.Outcome == state.BeginAcquired {
		if elapsed(asked) < beginWindow {
			return true, core.ProtectedResult{}
		}
		// The leader may be about to give the attempt up.
		p.save(ctx, a, verdict{kind: notSent})
		errNoQuorum.write(w)
		return false, core.ProtectedResult{}
	}
	if res.Outcome == state.BeginUnknown && res.Record.AttemptID == a.id {
		// The proposal was applied before, and the leader has given this very
		// attempt up in the meantime. It was not sent.
		p.save(ctx, a, verdict{kind: notSent})
		errNoQuorum.write(w)
		return false, core.ProtectedResult{}
	}
	p.remember(a.id, verdict{kind: notSent}) // a delayed duplicate of Begin may still acquire the key
	p.release(a)
	return false, answerRepeat(w, r, res)
}

// elapsed is the time since t. A laptop's monotonic clock may stand still
// while it sleeps, so the wall clock is consulted too.
func elapsed(t time.Time) time.Duration {
	now := time.Now()
	return max(now.Sub(t), now.Round(0).Sub(t.Round(0)))
}

func answerRepeat(w http.ResponseWriter, r *http.Request, res state.BeginResult) core.ProtectedResult {
	result := core.ProtectedResult{State: res.Record.State}
	switch res.Outcome {
	case state.BeginCompleted:
		if res.Record.Response != nil {
			result.Replay = true
			replay(w, r.Method, *res.Record.Response)
			return result
		}
	case state.BeginInProgress:
		(&meshError{http.StatusConflict, "in_progress", "a request with this key is still running"}).write(w)
		return result
	case state.BeginUnknown:
		(&meshError{
			http.StatusConflict, codeOutcomeUnknown,
			"an earlier request with this key may have run; its outcome is not known yet",
		}).write(w)
		return result
	case state.BeginMismatch:
		(&meshError{http.StatusUnprocessableEntity, "key_reused", "the key was used with a different body or query"}).write(w)
		return result
	default:
	}
	(&meshError{http.StatusInternalServerError, "internal", "unexpected idempotency record"}).write(w)
	return result
}

// execute sends the request once and records what became of it.
func (p *Protector) execute(ctx context.Context, w http.ResponseWriter, r *http.Request, a *attempt, out core.DispatchRequest) core.ProtectedResult {
	dctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	out.Request = out.Request.WithContext(dctx)
	a.fallback = verdict{kind: unknown, reason: "the node failed while handling the request"}
	resp, copyID, err := p.opts.Dispatcher.Dispatch(dctx, out)
	result := core.ProtectedResult{Copy: copyID}
	if resp != nil {
		defer func() { _ = resp.Body.Close() }() // nothing depends on it any more
	}
	if errors.Is(err, core.ErrNotSent) {
		p.save(ctx, a, verdict{kind: notSent})
		notSentError(err).write(w)
		return result
	}
	if err == nil && resp.StatusCode < http.StatusOK {
		err = fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	var start []byte
	if err == nil {
		start, err = readStart(resp, r.Method, p.opts.Config.MaxResponseBody)
	}
	if err != nil {
		// This includes a response that broke off. The service did run the
		// request, but its answer is incomplete and must not be replayed, so
		// the check hook has to find the true one.
		return p.outcomeUnknown(ctx, w, a, result, err, dctx.Err() != nil)
	}

	header := endToEnd(resp.Header)
	saved := newSavedResponse(r.Method, resp.StatusCode, header, start, p.opts.Config.MaxResponseBody)
	result.State = core.RecordInProgress
	if p.save(ctx, a, verdict{kind: complete, resp: saved}) {
		result.State = core.RecordCompleted
	}
	if !saved.BodyOmitted {
		writeSaved(w, r.Method, saved)
		return result
	}
	copyHeader(w.Header(), header)
	w.WriteHeader(resp.StatusCode)
	if _, err = w.Write(start); err == nil {
		_, err = io.Copy(w, resp.Body)
	}
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	return result
}

func (p *Protector) outcomeUnknown(
	ctx context.Context, w http.ResponseWriter, a *attempt, result core.ProtectedResult, err error, timedOut bool,
) core.ProtectedResult {
	reason, status := "the connection to the service failed", http.StatusBadGateway
	if timedOut || errors.Is(err, context.DeadlineExceeded) {
		reason, status = "the service did not answer in time", http.StatusGatewayTimeout
	}
	p.opts.Logger.Warn("outcome of a protected request is unknown",
		"service", a.key.Service, "attempt", a.id, "copy", result.Copy, "err", err)
	result.State = core.RecordInProgress
	if p.save(ctx, a, verdict{kind: unknown, reason: reason}) {
		result.State = core.RecordUnknown
	}
	(&meshError{status, codeOutcomeUnknown, reason + "; it may have run the request"}).write(w)
	return result
}
