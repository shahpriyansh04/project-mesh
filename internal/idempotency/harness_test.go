package idempotency

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	testTimeout = 10 * time.Second // request timeout
	testLimit   = 64               // saved response body
)

// fault is what happens to one proposal.
type fault struct {
	kind  faultKind
	delay time.Duration
}

type faultKind int

const (
	faultNone faultKind = iota
	noLeader            // ErrNoLeader, never applied
	lost                // ErrCommitUnknown, never applied
	applied             // ErrCommitUnknown, applied
	late                // ErrCommitUnknown, applied after delay
	twice               // succeeds, applied again after delay
	slowReply           // applied, answered after delay
	refuse              // an error outside of the contract, never applied
)

// cluster is a set of nodes. store has every committed command applied. The
// nodes share it, as if replication were instant, unless lag is set.
type cluster struct {
	t     *testing.T
	store *state.Store

	logMu    sync.Mutex
	log      [][]byte
	replicas map[core.NodeID]*replica
	lag      func() time.Duration // set it before creating nodes

	mu       sync.Mutex
	fault    func(op string) fault
	leader   core.NodeID
	term     uint64
	barrier  error
	members  map[core.NodeID]core.Member
	dispatch func(ctx context.Context, req core.DispatchRequest) (*http.Response, error)
	sent     []string // "METHOD service path?query" of every dispatch
	proposed map[string]int
}

func newCluster(t *testing.T) *cluster {
	c := &cluster{
		t: t, store: state.NewStore(), members: map[core.NodeID]core.Member{}, proposed: map[string]int{},
		replicas: map[core.NodeID]*replica{},
		term:     1, fault: func(string) fault { return fault{} },
	}
	c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) {
		return response(201, "done"), nil
	}
	c.setMember("n1", core.Alive, "s1")
	c.setMember("n2", core.Alive, "s1")
	return c
}

// replica is the local state of a node that follows the log.
type replica struct {
	store   *state.Store
	applied int
}

func (c *cluster) storeOf(id core.NodeID) *state.Store {
	if c.lag == nil {
		return c.store
	}
	c.logMu.Lock()
	defer c.logMu.Unlock()
	if c.replicas[id] == nil {
		c.replicas[id] = &replica{store: state.NewStore()}
	}
	c.catchUpLocked(id, len(c.log))
	return c.replicas[id].store
}

// commit applies cmd. Followers see it later, the leader before the proposer
// has its answer.
func (c *cluster) commit(cmd []byte) []byte {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	out := c.store.Apply(0, cmd)
	c.log = append(c.log, cmd)
	index, leader := len(c.log), node{c: c}.Status().LeaderID
	for id := range c.replicas {
		if id == leader {
			c.catchUpLocked(id, index)
			continue
		}
		time.AfterFunc(c.lag(), func() { c.catchUp(id, index) })
	}
	return out
}

func (c *cluster) catchUp(id core.NodeID, index int) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	c.catchUpLocked(id, index)
}

func (c *cluster) catchUpLocked(id core.NodeID, index int) {
	for r := c.replicas[id]; r != nil && r.applied < index; r.applied++ {
		r.store.Apply(0, c.log[r.applied])
	}
}

func (c *cluster) set(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f()
}

func (c *cluster) setMember(id core.NodeID, l core.Liveness, session string) {
	c.set(func() { c.members[id] = core.Member{ID: id, Liveness: l, Session: session, Since: time.Now()} })
}

func (c *cluster) setFault(f func(op string) fault) { c.set(func() { c.fault = f }) }

func (c *cluster) elect(id core.NodeID) { c.set(func() { c.leader = id; c.term++ }) }

func (c *cluster) sentCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.sent)
}

// failOp makes every proposal of op fail with f and all others succeed.
func failOp(op string, f fault) func(string) fault {
	return func(got string) fault {
		if got == op {
			return f
		}
		return fault{}
	}
}

// once applies f to the first proposal of op only.
func once(op string, f fault) func(string) fault {
	used := false
	return func(got string) fault {
		if got == op && !used {
			used = true
			return f
		}
		return fault{}
	}
}

// node is one node's view of the cluster.
type node struct {
	core.Consensus // nil; only the methods below are used
	c              *cluster
	id             core.NodeID
}

func (n node) Propose(ctx context.Context, cmd []byte) ([]byte, error) {
	var env struct {
		Op string `json:"op"`
	}
	if err := json.Unmarshal(cmd, &env); err != nil {
		return nil, err
	}
	n.c.mu.Lock()
	f := n.c.fault(env.Op)
	n.c.proposed[env.Op]++
	n.c.mu.Unlock()
	if ctx.Err() != nil {
		return nil, fmt.Errorf("%w: %w", core.ErrNoLeader, ctx.Err())
	}
	again := func() { n.c.commit(cmd) }
	switch f.kind {
	case noLeader:
		return nil, core.ErrNoLeader
	case lost:
		return nil, core.ErrCommitUnknown
	case refuse:
		return nil, fmt.Errorf("message is too large")
	case late:
		time.AfterFunc(f.delay, again)
		return nil, core.ErrCommitUnknown
	default:
	}
	out := n.c.commit(cmd)
	switch f.kind {
	case applied:
		return nil, core.ErrCommitUnknown
	case twice:
		time.AfterFunc(f.delay, again)
	case slowReply:
		time.Sleep(f.delay) // deliberately deaf to ctx
	default:
	}
	return out, nil
}

func (n node) Barrier(context.Context) error {
	n.c.mu.Lock()
	err := n.c.barrier
	n.c.mu.Unlock()
	if err == nil {
		n.c.logMu.Lock()
		defer n.c.logMu.Unlock()
		n.c.catchUpLocked(n.id, len(n.c.log))
	}
	return err
}

func (n node) Status() core.RaftStatus {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	st := core.RaftStatus{ID: n.id, Role: core.RoleFollower, Term: n.c.term, LeaderID: n.c.leader}
	if n.c.leader == n.id {
		st.Role = core.RoleLeader
	}
	return st
}

func (n node) Dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, core.CopyID, error) {
	n.c.mu.Lock()
	n.c.sent = append(n.c.sent, req.Request.Method+" "+req.Service+" "+req.Request.URL.RequestURI())
	f := n.c.dispatch
	n.c.mu.Unlock()
	resp, err := f(ctx, req)
	return resp, "copy", err
}

func (n node) Liveness(id core.NodeID) core.Liveness {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	if m, ok := n.c.members[id]; ok {
		return m.Liveness
	}
	return core.Dead
}

func (n node) Members() []core.Member {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	var out []core.Member
	for _, m := range n.c.members {
		out = append(out, m)
	}
	return out
}

func (node) PublishHealth(core.CopyID, bool) {}
func (node) Healthy(core.CopyID) bool        { return true }

func (c *cluster) client(id core.NodeID) *state.Client {
	return state.NewClient(node{c: c, id: id}, time.Now)
}

func testConfig() config.Config {
	cfg := config.Default()
	cfg.Idempotency.MaxResponseBody = testLimit
	cfg.Hooks.AllowedHosts = []string{"hooks.example"}
	return cfg
}

// protector returns a Protector that the test does not have to close.
func (c *cluster) protector(id core.NodeID, session string) *Protector {
	p := NewProtector(Options{
		NodeID: id, Session: session, Store: c.storeOf(id), Client: c.client(id), Dispatcher: node{c: c, id: id},
		Config: testConfig().Idempotency, RequestTimeout: testTimeout, MaxBody: 100,
		Events: events.NewBus(events.DefaultOptions()), Logger: slog.New(slog.DiscardHandler),
	})
	c.t.Cleanup(func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = p.Close(ctx) // a second Close, or outcomes the test left unsaved
	})
	return p
}

// lead makes id the leader and runs its Resolver.
func (c *cluster) lead(id core.NodeID, transport http.RoundTripper) *Resolver {
	r := c.resolver(id, transport)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := r.Run(ctx); err != nil {
			c.t.Errorf("Run: %v", err)
		}
	}()
	c.t.Cleanup(func() { cancel(); <-done })
	c.elect(id)
	return r
}

func (c *cluster) resolver(id core.NodeID, transport http.RoundTripper) *Resolver {
	n, cfg := node{c: c, id: id}, testConfig()
	return NewResolver(ResolverOptions{
		NodeID: id, Session: "s1", Store: c.storeOf(id), Client: c.client(id), Consensus: n, Membership: n, Dispatcher: n,
		Config: cfg.Idempotency, Hooks: cfg.Hooks, RequestTimeout: testTimeout,
		Events: events.NewBus(events.DefaultOptions()), Logger: slog.New(slog.DiscardHandler), Transport: transport,
	})
}

func (c *cluster) record() (core.Record, bool) {
	return c.store.Record(core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "k1"})
}

func (c *cluster) wantState(want core.RecordState) core.Record {
	c.t.Helper()
	rec, _ := c.record()
	if rec.State != want {
		c.t.Fatalf("record state = %q, want %q", rec.State, want)
	}
	return rec
}

func (c *cluster) rule(check, notify string) {
	c.t.Helper()
	r := core.Rule{Method: "POST", Path: "/payments/charge", IdempotencyKey: core.KeyOptional}
	for target, hook := range map[string]**core.Hook{check: &r.Check, notify: &r.Notify} {
		if target == "" {
			continue
		}
		h, err := core.ParseHook(target)
		if err != nil {
			c.t.Fatal(err)
		}
		*hook = h
	}
	if err := c.client("n1").PutRule(context.Background(), r); err != nil {
		c.t.Fatal(err)
	}
}

func response(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {"text/plain"}},
		Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)),
	}
}

func charge(body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/payments/charge", strings.NewReader(body))
}

// send serves r with key k1 and returns the answer.
func send(p *Protector, r *http.Request) (*httptest.ResponseRecorder, core.ProtectedResult) {
	w := httptest.NewRecorder()
	res := p.ServeProtected(w, r, core.ProtectedRequest{
		Service: "payments", Path: strings.TrimPrefix(r.URL.Path, "/payments"), Key: "k1",
	})
	return w, res
}

func wantAnswer(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status || w.Header().Get(headerError) != code {
		t.Errorf("answer = %d %q, want %d %q; body %s", w.Code, w.Header().Get(headerError), status, code, w.Body)
	}
	if code != "" && !strings.Contains(w.Body.String(), `"code":"`+code+`"`) {
		t.Errorf("body %s lacks the code %s", w.Body, code)
	}
}

// bubble runs f with fake time.
func bubble(t *testing.T, f func(t *testing.T, c *cluster)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) { f(t, newCluster(t)) })
}

// pass lets d go by and waits until everything due by then has happened.
func pass(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}
