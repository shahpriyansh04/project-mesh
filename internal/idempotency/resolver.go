package idempotency

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// orphanGrace is how long an owner must look gone, while its record is
	// known here, before the attempt is given up. No check hook runs sooner
	// after the attempt was first seen here. It must exceed beginWindow.
	orphanGrace = 5 * time.Second
	// tick is how often leadership and due work are checked.
	tick = 100 * time.Millisecond
	// scanGap spaces the scans caused by a burst of state changes.
	scanGap        = 20 * time.Millisecond
	purgeInterval  = time.Minute
	barrierTimeout = 5 * time.Second
	hookSlots      = 8
	markSlots      = 8

	reasonRestarted = "the node restarted while handling the request"
	reasonDead      = "the node handling the request failed"
	reasonTooOld    = "the request ran far longer than its time limit"
)

// ResolverOptions configures a Resolver. All fields but Transport are required.
type ResolverOptions struct {
	NodeID     core.NodeID
	Session    string // as in Options
	Store      *state.Store
	Client     *state.Client
	Consensus  core.Consensus
	Membership core.Membership
	Dispatcher core.Dispatcher
	Config     config.Idempotency
	Hooks      config.Hooks
	// RequestTimeout applies to records that do not state their time limit.
	RequestTimeout time.Duration
	Events         *events.Bus
	Logger         *slog.Logger
	// Transport carries hooks with an absolute URL. The default is a copy of
	// http.DefaultTransport.
	Transport http.RoundTripper
}

// Resolver settles records whose attempt ended without a known outcome.
type Resolver struct {
	opts ResolverOptions
	http *http.Client
}

// NewResolver returns a Resolver. Call Run on every node.
func NewResolver(opts ResolverOptions) *Resolver {
	if opts.Transport == nil {
		opts.Transport = http.DefaultTransport
		if t, ok := http.DefaultTransport.(*http.Transport); ok {
			opts.Transport = t.Clone()
		}
	}
	return &Resolver{opts: opts, http: &http.Client{
		Transport:     opts.Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Outcomes accepted by Resolve and by check hooks.
const (
	OutcomeCompleted = "completed"
	OutcomeNotDone   = "not_done"
	outcomeUnsure    = "unsure"
)

// Resolve settles an unknown record on behalf of an operator. outcome is
// OutcomeCompleted, which needs resp, or OutcomeNotDone, which allows one
// retry. It may be called on any node. It returns core.ErrInvalid for bad
// input, core.ErrNotFound if no record has the attempt ID, and
// core.ErrConflict if the attempt is not unknown.
func (r *Resolver) Resolve(ctx context.Context, attemptID, outcome string, resp *core.SavedResponse) error {
	switch {
	case outcome != OutcomeCompleted && outcome != OutcomeNotDone:
		return fmt.Errorf("%w: outcome must be %s or %s", core.ErrInvalid, OutcomeCompleted, OutcomeNotDone)
	case outcome == OutcomeCompleted && (resp == nil || !validStatus(resp.StatusCode)):
		return fmt.Errorf("%w: a completed request needs a response with a status from 200 to 599", core.ErrInvalid)
	case outcome == OutcomeNotDone && resp != nil:
		return fmt.Errorf("%w: a request that was not done has no response", core.ErrInvalid)
	}
	if err := r.opts.Consensus.Barrier(ctx); err != nil {
		return fmt.Errorf("read idempotency records: %w", err)
	}
	for _, rec := range r.opts.Store.OpenRecords() {
		if rec.AttemptID != attemptID {
			continue
		}
		var err error
		if outcome == OutcomeCompleted {
			err = r.opts.Client.ResolveCompleted(ctx, rec.Key, attemptID, r.limited(*resp))
		} else {
			err = r.opts.Client.ResolveNotDone(ctx, rec.Key, attemptID)
		}
		if err != nil {
			return fmt.Errorf("resolve attempt %s: %w", attemptID, err)
		}
		r.publish(rec.Key, "an operator decided "+outcome)
		return nil
	}
	if r.opts.Store.HasAttempt(attemptID) {
		return fmt.Errorf("%w: attempt %s is already completed", core.ErrConflict, attemptID)
	}
	return fmt.Errorf("%w: no idempotency record has attempt %s", core.ErrNotFound, attemptID)
}

func (r *Resolver) limited(s core.SavedResponse) core.SavedResponse {
	if len(s.Body) > r.opts.Config.MaxResponseBody {
		return withoutBody(s)
	}
	return s
}

func (r *Resolver) publish(key core.RecordKey, what string) {
	r.opts.Events.Publish(events.TypeIdempotency, describe(key)+": "+what)
}

// Run works while this node is the Raft leader, until ctx ends. It returns nil.
func (r *Resolver) Run(ctx context.Context) error {
	defer r.http.CloseIdleConnections()
	seen := &history{firstSeen: map[string]time.Time{}}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		if st := r.opts.Consensus.Status(); st.Role == core.RoleLeader {
			r.lead(ctx, st.Term, seen)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// history is what stays true from one term of leadership to the next.
type history struct {
	// firstSeen holds when each attempt with an open record was first seen here.
	firstSeen map[string]time.Time
	lastPurge time.Time
}

func (r *Resolver) leads(term uint64) bool {
	st := r.opts.Consensus.Status()
	return st.Role == core.RoleLeader && st.Term == term
}

// lead does the leader's work until leadership of term is lost or ctx ends.
func (r *Resolver) lead(ctx context.Context, term uint64, seen *history) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		for r.leads(term) && sleep(ctx, tick) {
		}
		cancel()
	})

	bctx, bcancel := context.WithTimeout(ctx, barrierTimeout)
	err := r.opts.Consensus.Barrier(bctx)
	bcancel()
	if err != nil {
		r.opts.Logger.Debug("hook work waits for a majority", "err", err)
		return // Run tries again
	}
	changed, unwatch := r.opts.Store.Watch()
	defer unwatch()
	s := &session{
		r: r, term: term, seen: seen, wg: &wg, tasks: map[string]*task{},
		done: make(chan jobResult, hookSlots+markSlots+1),
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.scan(ctx)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		case <-changed:
			sleep(ctx, scanGap)
		case res := <-s.done:
			s.finish(res)
		}
	}
}

// session is the work of one term of leadership. Its fields belong to the
// goroutine that runs lead. Attempts at hooks are counted here only, so a new
// leader starts counting anew.
type session struct {
	r       *Resolver
	term    uint64
	seen    *history
	wg      *sync.WaitGroup
	tasks   map[string]*task // by attempt ID
	done    chan jobResult
	marking int
	hooking int
	purging bool
}

// task is the work on one record.
type task struct {
	busy bool
	// stage changes when the record moves on; failures counts within a stage.
	stage     string
	failures  int
	notBefore time.Time
	// goneSince is when the owner began to look gone, or zero.
	goneSince time.Time
}

type jobKind int

const (
	jobMark jobKind = iota
	jobHook
	jobPurge
)

type jobResult struct {
	kind      jobKind
	attemptID string
	failed    bool
}

func (s *session) launch(kind jobKind, attemptID string, job func() (ok bool)) {
	s.wg.Go(func() {
		s.done <- jobResult{kind, attemptID, !job()} // done has room for every job
	})
}

func (s *session) finish(res jobResult) {
	switch res.kind {
	case jobPurge:
		s.purging = false
		return
	case jobMark:
		s.marking--
	case jobHook:
		s.hooking--
	}
	t := s.tasks[res.attemptID]
	t.busy = false
	if res.failed {
		h := s.r.opts.Hooks
		t.notBefore = time.Now().Add(backoff(t.failures, h.InitialBackoff.Std(), h.MaxBackoff.Std()))
		t.failures++
	}
}

func (s *session) scan(ctx context.Context) {
	for len(s.done) > 0 { // free the slots of finished jobs first
		s.finish(<-s.done)
	}
	now := time.Now()
	records := s.r.opts.Store.OpenRecords()
	open := make(map[string]struct{}, len(records))
	var members map[core.NodeID]core.Member
	for _, rec := range records {
		open[rec.AttemptID] = struct{}{}
		t := s.tasks[rec.AttemptID]
		if t == nil {
			t = &task{}
			s.tasks[rec.AttemptID] = t
		}
		if stage := string(rec.State) + string(rec.HookPhase); stage != t.stage {
			t.stage, t.failures, t.notBefore = stage, 0, time.Time{}
		}
		first, ok := s.seen.firstSeen[rec.AttemptID]
		if !ok {
			first = now
			s.seen.firstSeen[rec.AttemptID] = now
		}
		reason := ""
		if rec.State == core.RecordInProgress {
			if members == nil {
				members = s.r.members()
			}
			reason = s.orphaned(rec, t, members, first, now)
		}
		if t.busy || now.Before(t.notBefore) {
			continue
		}
		switch {
		case reason != "" && s.marking < markSlots:
			t.busy = true
			s.marking++
			s.launch(jobMark, rec.AttemptID, func() bool { return s.r.mark(ctx, rec, reason) })
		case hooksOwed(rec) && (now.Sub(first) >= orphanGrace || rec.HookPhase == core.HookNotify) && s.hooking < hookSlots:
			t.busy = true
			s.hooking++
			failures := t.failures
			s.launch(jobHook, rec.AttemptID, func() bool { return s.advance(ctx, rec, failures) })
		}
	}
	s.forget(open)
	s.purge(ctx, now)
}

// forget drops what is known about attempts without an open record.
func (s *session) forget(open map[string]struct{}) {
	for id, t := range s.tasks {
		if _, ok := open[id]; !ok && !t.busy {
			delete(s.tasks, id)
		}
	}
	for id := range s.seen.firstSeen {
		if _, ok := open[id]; !ok {
			delete(s.seen.firstSeen, id)
		}
	}
}

func hooksOwed(rec core.Record) bool {
	return rec.State == core.RecordUnknown && !rec.RetryAllowed && rec.HookPhase != core.HookFinished
}

func (r *Resolver) members() map[core.NodeID]core.Member {
	out := map[core.NodeID]core.Member{}
	for _, m := range r.opts.Membership.Members() {
		out[m.ID] = m
	}
	return out
}

// orphaned returns why nobody will report the outcome of an in-progress record,
// or "". It measures time only from what this node observed, because the clocks
// of other machines may be wrong. A changed session has to last as well: gossip
// may still announce the old session of an owner that has already restarted.
func (s *session) orphaned(rec core.Record, t *task, members map[core.NodeID]core.Member, first, now time.Time) string {
	gone := ""
	if rec.OwnerNode == s.r.opts.NodeID {
		if rec.OwnerSession != s.r.opts.Session {
			return reasonRestarted
		}
	} else if s.r.opts.Membership.Liveness(rec.OwnerNode) == core.Dead {
		gone = reasonDead
	} else if session := members[rec.OwnerNode].Session; session != "" && session != rec.OwnerSession {
		gone = reasonRestarted
	}
	if gone == "" {
		t.goneSince = time.Time{}
	} else if t.goneSince.IsZero() {
		t.goneSince = now
	}
	switch {
	case gone != "" && now.Sub(t.goneSince) >= orphanGrace:
		return gone
	case now.Sub(first) > 2*s.r.timeLimit(rec)+30*time.Second:
		return reasonTooOld
	}
	return ""
}

func (r *Resolver) timeLimit(rec core.Record) time.Duration {
	if rec.TimeoutMS > 0 {
		return time.Duration(rec.TimeoutMS) * time.Millisecond
	}
	return r.opts.RequestTimeout
}

func (r *Resolver) mark(ctx context.Context, rec core.Record, reason string) bool {
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	err := r.opts.Client.MarkUnknown(ctx, rec.Key, rec.AttemptID, reason)
	if err == nil {
		r.publish(rec.Key, "outcome unknown, "+reason)
	}
	return settled(err)
}

// purge drops completed records after the retention time. UpdatedAt was stamped
// by the node that completed the record, so clocks that differ shift the time.
func (s *session) purge(ctx context.Context, now time.Time) {
	if s.purging || now.Sub(s.seen.lastPurge) < purgeInterval {
		return
	}
	s.seen.lastPurge = now
	cutoff := now.Add(-s.r.opts.Config.Retention.Std())
	oldest, ok := s.r.opts.Store.OldestCompleted()
	if !ok || !oldest.Before(cutoff) {
		return
	}
	s.purging = true
	s.launch(jobPurge, "", func() bool {
		ctx, cancel := context.WithTimeout(ctx, saveTimeout)
		defer cancel()
		n, err := s.r.opts.Client.PurgeCompleted(ctx, cutoff)
		if err != nil {
			s.r.opts.Logger.Warn("old idempotency records not purged, retrying in a minute", "err", err)
			return false
		}
		s.r.opts.Logger.Debug("purged old idempotency records", "count", n)
		return true
	})
}

// readsOnly reports a GET or HEAD made as a step of an agent task. HTTP calls
// these methods safe, and nobody is there to settle a lost one. A client that
// sends a key with a GET asked for more, so its records keep the usual path.
func readsOnly(key core.RecordKey) bool {
	return strings.HasPrefix(key.Key, core.TaskKeyPrefix) &&
		(key.Method == http.MethodGet || key.Method == http.MethodHead)
}

// advance makes one step with an unknown record: one hook call and the state
// change that follows from it, or a retry allowed without a hook. It returns
// false to be called again later.
func (s *session) advance(ctx context.Context, rec core.Record, failures int) bool {
	r := s.r
	if !r.leads(s.term) {
		return false
	}
	last := failures+1 >= r.opts.Hooks.MaxAttempts
	rule := r.opts.Store.MatchRule(rec.Key.Method, "/"+rec.Key.Service+rec.Key.Path)
	if rule == nil {
		rule = &core.Rule{}
	}
	if rule.Repeatable || readsOnly(rec.Key) {
		return s.persist(ctx, rec, "the endpoint is repeatable, a retry is allowed", func(ctx context.Context) error {
			return r.opts.Client.ResolveNotDone(ctx, rec.Key, rec.AttemptID)
		})
	}
	if rec.HookPhase == core.HookNotify {
		if rule.Notify != nil {
			if err := r.notify(ctx, *rule.Notify, rec); err != nil {
				r.hookFailed("notify", rec, failures, err)
				if !last {
					return false
				}
				r.publish(rec.Key, "the notify hook failed, giving up")
			}
		}
		return s.setPhase(ctx, rec, core.HookFinished)
	}
	if rule.Check != nil {
		ans, err := r.check(ctx, *rule.Check, rec.Key)
		if err == nil && ans.outcome != outcomeUnsure {
			return s.resolve(ctx, rec, ans)
		}
		if err != nil {
			r.hookFailed("check", rec, failures, err)
		}
		if !last {
			return false
		}
		r.publish(rec.Key, "the check hook gave no answer")
	}
	if rule.Notify == nil {
		return s.setPhase(ctx, rec, core.HookFinished)
	}
	return s.setPhase(ctx, rec, core.HookNotify)
}

func (r *Resolver) hookFailed(kind string, rec core.Record, failures int, err error) {
	r.opts.Logger.Warn("hook failed", "hook", kind, "service", rec.Key.Service,
		"attempt", rec.AttemptID, "try", failures+1, "err", err)
}

func (s *session) resolve(ctx context.Context, rec core.Record, ans answer) bool {
	return s.persist(ctx, rec, "the check hook decided "+ans.outcome, func(ctx context.Context) error {
		if ans.outcome == OutcomeCompleted {
			return s.r.opts.Client.ResolveCompleted(ctx, rec.Key, rec.AttemptID, s.r.limited(ans.resp))
		}
		return s.r.opts.Client.ResolveNotDone(ctx, rec.Key, rec.AttemptID)
	})
}

func (s *session) setPhase(ctx context.Context, rec core.Record, phase core.HookPhase) bool {
	what := "hooks finished, the outcome stays unknown"
	if phase == core.HookNotify {
		what = "calling the notify hook"
	}
	return s.persist(ctx, rec, what, func(ctx context.Context) error {
		return s.r.opts.Client.SetHookPhase(ctx, rec.Key, rec.AttemptID, phase)
	})
}

// persist repeats a proposal until it is settled, so that the hook call before
// it is not repeated. It returns false only when leadership or ctx ended.
func (s *session) persist(ctx context.Context, rec core.Record, what string, propose func(context.Context) error) bool {
	for try := 0; ctx.Err() == nil && s.r.leads(s.term); try++ {
		pctx, cancel := context.WithTimeout(ctx, saveTimeout)
		err := propose(pctx)
		cancel()
		if err == nil {
			s.r.publish(rec.Key, what)
		}
		if settled(err) {
			return true
		}
		if !errors.Is(err, core.ErrNoLeader) && !errors.Is(err, core.ErrCommitUnknown) {
			s.r.opts.Logger.Warn("hook result not saved, retrying", "attempt", rec.AttemptID, "err", err)
		}
		sleep(ctx, backoff(try, saveBackoffMin, saveBackoffMax))
	}
	return false
}
