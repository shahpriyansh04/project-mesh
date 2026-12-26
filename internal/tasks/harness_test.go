package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/idempotency"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// network connects HTTP clients and servers in memory, so that they can run
// with fake time.
type network struct {
	mu        sync.Mutex
	listeners map[string]*listener
}

type listener struct {
	addr   string
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *listener) Close() error    { l.once.Do(func() { close(l.closed) }); return nil }
func (l *listener) Addr() net.Addr  { return l }
func (l *listener) Network() string { return "pipe" }
func (l *listener) String() string  { return l.addr }

func (n *network) listen(addr string) *listener {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := &listener{addr: addr, conns: make(chan net.Conn), closed: make(chan struct{})}
	n.listeners[addr] = l
	return l
}

func (n *network) dial(ctx context.Context, _, addr string) (net.Conn, error) {
	n.mu.Lock()
	l := n.listeners[addr]
	n.mu.Unlock()
	if l == nil {
		return nil, errors.New("connection refused")
	}
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		return nil, errors.New("connection refused")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *network) client() *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: n.dial, DisableKeepAlives: true}}
}

// fault is what happens to one proposal.
type fault int

const (
	faultNone   fault = iota
	noLeader          // refused, never applied
	lost              // unknown, never applied
	applied           // unknown, but applied
	twice             // applied again a little later
	crashBefore       // the proposing node dies, nothing is applied
	crashAfter        // the proposing node dies, the command is applied
)

// mesh is a cluster in memory. Every node has its own copy of the state, which
// follows the log unless the node is cut off.
type mesh struct {
	t     *testing.T
	net   *network
	tool  *tool
	mu    sync.Mutex
	log   [][]byte
	truth *state.Store
	nodes map[core.NodeID]*node
	all   []*node // also those that crashed

	leader core.NodeID
	term   uint64
	fault  func(op string, by *node) fault
	seen   map[string]int // proposals by command
}

// node is one process.
type node struct {
	core.Consensus // nil; only the methods below are used
	m              *mesh
	id             core.NodeID
	session        string
	store          *state.Store
	client         *state.Client
	protector      *idempotency.Protector
	resolver       *idempotency.Resolver
	tasks          *Manager
	agent          *agent
	proxy          *http.Server
	stop           context.CancelFunc
	done           sync.WaitGroup

	// Guarded by mesh.mu.
	applied int
	cut     bool // no connection to the others
	crashed bool
	stream  io.ReadCloser // replaces the body of every answer
	buried  bool          // proposals end at once, so that nothing is left to save
}

// play runs a test on a mesh of n nodes with an agent copy each. n1 leads.
func play(t *testing.T, n int, test func(t *testing.T, m *mesh)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		m := &mesh{
			t: t, net: &network{listeners: map[string]*listener{}}, truth: state.NewStore(), nodes: map[core.NodeID]*node{},
			fault: func(string, *node) fault { return faultNone }, seen: map[string]int{}, leader: "n1", term: 1,
		}
		m.tool = &tool{runs: map[string]int{}, onWay: map[string]int{}, answer: func(string, core.DispatchRequest) toolAnswer { return toolAnswer{} }}
		c := m.admin()
		for i := range n {
			id := core.NodeID(fmt.Sprintf("n%d", i+1))
			must(t, c.UpsertNode(t.Context(), core.Node{ID: id, Name: string(id)}))
			must(t, c.PutCopy(t.Context(), m.agentCopy(id, core.AgentSpec{Enabled: true, MaxSteps: 20, MaxRuntimeSeconds: 3600})))
		}
		must(t, c.PutCopy(t.Context(), core.ServiceCopy{
			ID: core.NewCopyID("n1", "tool", "127.0.0.1", 1), Service: "tool", NodeID: "n1", Address: "127.0.0.1", Port: 1, HealthPath: "/health",
		}))
		check := &core.Hook{Method: "GET", Target: "/tool/status?key={key}"}
		for _, r := range []core.Rule{
			{Path: "/tool/checked", Check: check},
			{Path: "/tool/risky", Check: check, Approval: core.ApprovalRequired},
			{Path: "/tool/repeatable", Repeatable: true},
			{Path: "/tool/slow", Check: check, TimeoutMS: 300_000},
		} {
			r.Method, r.IdempotencyKey = "POST", core.KeyOptional
			must(t, c.PutRule(t.Context(), r))
		}
		for i := range n {
			m.start(core.NodeID(fmt.Sprintf("n%d", i+1)), "s1")
		}
		defer func() {
			for _, n := range m.all {
				n.kill()
			}
			time.Sleep(time.Second) // net/http lingers on connections with an unread body
		}()
		test(t, m)
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (m *mesh) agentCopy(id core.NodeID, spec core.AgentSpec) core.ServiceCopy {
	var i int
	_, _ = fmt.Sscanf(string(id), "n%d", &i)
	return core.ServiceCopy{
		ID: core.NewCopyID(id, "trip", "127.0.0.1", 9000+i), Service: "trip", NodeID: id,
		Address: "127.0.0.1", Port: 9000 + i, HealthPath: "/health", Agent: spec,
	}
}

// admin returns a client that has no faults.
func (m *mesh) admin() *state.Client { return state.NewClient(adminProposer{m}, time.Now) }

type adminProposer struct{ m *mesh }

func (p adminProposer) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	return p.m.commit(cmd), nil
}

func (m *mesh) commit(cmd []byte) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.truth.Apply(0, cmd)
	m.log = append(m.log, cmd)
	for _, n := range m.nodes {
		n.catchUpLocked()
	}
	return out
}

func (n *node) catchUpLocked() {
	if n.cut || n.crashed {
		return
	}
	for ; n.applied < len(n.m.log); n.applied++ {
		n.store.Apply(0, n.m.log[n.applied])
	}
}

func (m *mesh) start(id core.NodeID, session string) *node {
	n := &node{m: m, id: id, session: session, store: state.NewStore()}
	n.client = state.NewClient(n, time.Now)
	cfg := config.Default()
	bus, log := events.NewBus(events.DefaultOptions()), slog.New(slog.DiscardHandler)
	n.protector = idempotency.NewProtector(idempotency.Options{
		NodeID: id, Session: session, Store: n.store, Client: n.client, Dispatcher: n, Config: cfg.Idempotency,
		RequestTimeout: cfg.Proxy.RequestTimeout.Std(), MaxBody: cfg.Proxy.MaxProtectedBody, Events: bus, Logger: log,
	})
	n.resolver = idempotency.NewResolver(idempotency.ResolverOptions{
		NodeID: id, Session: session, Store: n.store, Client: n.client, Consensus: n, Membership: n, Dispatcher: n,
		Config: cfg.Idempotency, Hooks: cfg.Hooks, RequestTimeout: cfg.Proxy.RequestTimeout.Std(), Events: bus, Logger: log,
	})
	n.tasks = New(Options{
		NodeID: id, Session: session, Store: n.store, Client: n.client, Consensus: n, Membership: n,
		Protector: n.protector, MaxBody: cfg.Proxy.MaxProtectedBody, Events: bus, Logger: log,
	})
	transport, _ := n.tasks.http.Transport.(*http.Transport)
	transport.DialContext = m.net.dial
	n.agent = m.newAgent(m.agentCopy(id, core.AgentSpec{}).HostPort())

	m.mu.Lock()
	n.catchUpLocked()
	m.nodes[id] = n
	m.all = append(m.all, n)
	m.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	n.stop = cancel
	addr := string(id) + ":8080"
	n.proxy = &http.Server{Handler: counted(&n.done, n.tasks.Handler())}
	l := m.net.listen(addr)
	n.done.Go(func() { _ = n.proxy.Serve(l) })
	n.done.Go(func() { _ = n.resolver.Run(ctx) })
	n.done.Go(func() {
		if err := n.tasks.Run(ctx, addr); err != nil {
			m.t.Errorf("Run: %v", err)
		}
	})
	return n
}

// counted lets wg wait for the requests that h still serves.
func counted(wg *sync.WaitGroup, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wg.Add(1)
		defer wg.Done()
		h.ServeHTTP(w, r)
	})
}

// crash ends a process without a chance to say anything.
func (n *node) crash() {
	n.m.mu.Lock()
	n.crashed = true
	n.m.mu.Unlock()
	n.stop()
	go func() {
		_ = n.proxy.Close()
		_ = n.agent.server.Close()
	}()
}

// kill is crash that waits for all goroutines.
func (n *node) kill() {
	n.crash()
	_ = n.proxy.Close()
	_ = n.agent.server.Close()
	n.m.set(func() { n.buried = true })
	must(n.m.t, n.protector.Close(context.Background()))
	n.done.Wait()
	n.agent.done.Wait()
}

func (m *mesh) set(f func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f()
}

func (m *mesh) node(id core.NodeID) *node {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nodes[id]
}

func (m *mesh) elect(id core.NodeID) { m.set(func() { m.leader = id; m.term++ }) }

func (n *node) cutOff() { n.m.set(func() { n.cut = true }) }
func (n *node) heal()   { n.m.set(func() { n.cut = false; n.catchUpLocked() }) }

func (n *node) reachable() bool {
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	leader := n.m.nodes[n.m.leader]
	return !n.cut && !n.crashed && leader != nil && !leader.cut && !leader.crashed
}

func (n *node) Propose(ctx context.Context, cmd []byte) ([]byte, error) {
	var env struct {
		Op string `json:"op"`
	}
	if err := json.Unmarshal(cmd, &env); err != nil {
		return nil, err
	}
	n.m.mu.Lock()
	buried := n.buried
	n.m.mu.Unlock()
	if buried {
		return []byte(`{"code":"not_found"}`), nil
	}
	if !n.reachable() {
		<-ctx.Done() // as the real one, which waits for a leader
		return nil, fmt.Errorf("%w: %w", core.ErrNoLeader, ctx.Err())
	}
	n.m.mu.Lock()
	f := n.m.fault(env.Op, n)
	n.m.seen[env.Op]++
	n.m.mu.Unlock()
	switch f {
	case noLeader:
		return nil, core.ErrNoLeader
	case lost:
		return nil, core.ErrCommitUnknown
	case crashBefore:
		n.crash()
		return nil, core.ErrCommitUnknown
	default:
	}
	out := n.m.commit(cmd)
	switch f {
	case applied:
		return nil, core.ErrCommitUnknown
	case crashAfter:
		n.crash()
		return nil, core.ErrCommitUnknown
	case twice:
		time.AfterFunc(300*time.Millisecond, func() { n.m.commit(cmd) })
	default:
	}
	return out, nil
}

func (n *node) Barrier(ctx context.Context) error {
	if !n.reachable() {
		<-ctx.Done()
		return fmt.Errorf("%w: %w", core.ErrNoLeader, ctx.Err())
	}
	return nil // the local state follows at once
}

func (n *node) Status() core.RaftStatus {
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	st := core.RaftStatus{ID: n.id, Role: core.RoleFollower, Term: n.m.term, LeaderID: n.m.leader}
	if n.m.leader == n.id && !n.crashed && !n.cut {
		st.Role = core.RoleLeader
	}
	return st
}

func (n *node) Liveness(id core.NodeID) core.Liveness {
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	other := n.m.nodes[id]
	if other == nil || other.crashed || other.cut || n.cut {
		return core.Dead
	}
	return core.Alive
}

func (n *node) Members() []core.Member {
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	var out []core.Member
	for id, other := range n.m.nodes {
		out = append(out, core.Member{ID: id, Session: other.session, Liveness: core.Alive})
	}
	return out
}

func (n *node) Healthy(id core.CopyID) bool {
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	for _, other := range n.m.nodes {
		if strings.HasPrefix(string(id), string(other.id)+"/trip/") {
			return !other.crashed && !other.agent.isDown()
		}
	}
	return true
}

func (*node) PublishHealth(core.CopyID, bool) {}

// tool is the service that agents call. It counts what it does by key.
type tool struct {
	mu     sync.Mutex
	runs   map[string]int
	onWay  map[string]int
	answer func(key string, req core.DispatchRequest) toolAnswer
}

type toolAnswer struct {
	delay       time.Duration
	before      error // the request is not carried out
	after       error // it is, but the answer is lost
	status      int
	contentType string
	body        []byte
}

func (n *node) Dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, core.CopyID, error) {
	x := n.m.tool
	if req.Request.Method == http.MethodGet {
		return httpAnswer(200, "application/json", []byte(x.check(req.Request.URL.Query().Get("key")))), "copy", nil
	}
	key := req.Request.Header.Get("Idempotency-Key")
	x.mu.Lock()
	a := x.answer(key, req)
	if a.before == nil {
		x.onWay[key]++
	}
	x.mu.Unlock()
	if a.before != nil {
		return nil, "", a.before
	}
	time.Sleep(a.delay)
	x.mu.Lock()
	x.onWay[key]--
	x.runs[key]++
	run := x.runs[key]
	x.mu.Unlock()
	switch {
	case a.after != nil:
		return nil, "copy", a.after
	case ctx.Err() != nil:
		return nil, "copy", ctx.Err()
	}
	if a.status == 0 {
		a.status = http.StatusCreated
	}
	if a.body == nil {
		a.body = fmt.Appendf(nil, "%s run %d", key, run)
	}
	resp := httpAnswer(a.status, a.contentType, a.body)
	n.m.mu.Lock()
	defer n.m.mu.Unlock()
	if n.stream != nil {
		resp.Body, resp.ContentLength = n.stream, -1
	}
	return resp, "copy", nil
}

func (x *tool) check(key string) string {
	x.mu.Lock()
	defer x.mu.Unlock()
	switch {
	case x.onWay[key] > 0:
		return `{"outcome":"unsure"}`
	case x.runs[key] > 0:
		return fmt.Sprintf(`{"outcome":"completed","response":{"status_code":201,"content_type":"text/plain","body":"%s run %d"}}`, key, x.runs[key])
	}
	return `{"outcome":"not_done"}`
}

func httpAnswer(status int, contentType string, body []byte) *http.Response {
	h := http.Header{}
	if contentType != "" {
		h.Set("Content-Type", contentType)
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}
}

func (m *mesh) toolAnswers(f func(key string, req core.DispatchRequest) toolAnswer) {
	m.tool.mu.Lock()
	defer m.tool.mu.Unlock()
	m.tool.answer = f
}

func (m *mesh) runsOf(id string, step int) int {
	m.tool.mu.Lock()
	defer m.tool.mu.Unlock()
	return m.tool.runs[core.StepKey(id, step)]
}

// agent is a copy of the agent, served over HTTP.
type agent struct {
	m      *mesh
	server *http.Server
	done   sync.WaitGroup
	mu     sync.Mutex
	down   bool // unhealthy; it still answers
	// stubborn makes it go on after its connection was closed.
	stubborn bool
	script   func(r *agentRun) any
	runs     []*agentRun
}

// agentRun is one turn as the agent sees it.
type agentRun struct {
	a        *agent
	ctx      context.Context
	TaskID   string          `json:"task_id"`
	Turn     uint64          `json:"turn"`
	Input    json.RawMessage `json:"input"`
	Token    string          `json:"token"`
	StepsURL string          `json:"steps_url"`
	answers  []stepAnswer
}

// stepAnswer is what the step API answered.
type stepAnswer struct {
	HTTP     int
	Code     string
	Status   string          `json:"status"`
	Replayed bool            `json:"replayed"`
	Value    json.RawMessage `json:"value"`
	Response struct {
		StatusCode  int     `json:"status_code"`
		ContentType string  `json:"content_type"`
		Body        *string `json:"body"`
		BodyBase64  []byte  `json:"body_base64"`
		BodyOmitted bool    `json:"body_omitted"`
	} `json:"response"`
}

func (s stepAnswer) body() string {
	if s.Response.Body == nil {
		return ""
	}
	return *s.Response.Body
}

func (m *mesh) newAgent(addr string) *agent {
	a := &agent{m: m, script: func(*agentRun) any { return nil }}
	a.server = &http.Server{Handler: counted(&a.done, http.HandlerFunc(a.serve))}
	l := m.net.listen(addr)
	a.done.Go(func() { _ = a.server.Serve(l) })
	return a
}

func (a *agent) isDown() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.down
}

// raw is an answer that is sent as it is.
type raw struct {
	status int
	body   string
}

// failure and errPaused end a run as the contract says.
type failure string

var errPaused = errors.New("paused")

func (a *agent) serve(w http.ResponseWriter, r *http.Request) {
	run := &agentRun{a: a, ctx: r.Context()}
	if r.URL.Path != "/run" || r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(run) != nil {
		a.m.t.Errorf("unexpected request to the agent: %s %s", r.Method, r.URL)
	}
	_, _ = io.Copy(io.Discard, r.Body)
	a.mu.Lock()
	if a.stubborn {
		run.ctx = context.WithoutCancel(r.Context())
	}
	script := a.script
	a.runs = append(a.runs, run)
	a.mu.Unlock()
	switch out := script(run).(type) {
	case raw:
		w.WriteHeader(out.status)
		_, _ = io.WriteString(w, out.body)
	case failure:
		_ = json.NewEncoder(w).Encode(map[string]string{"error": string(out)})
	case error:
		_ = json.NewEncoder(w).Encode(map[string]bool{"paused": true})
	default:
		_ = json.NewEncoder(w).Encode(map[string]any{"result": out})
	}
}

// everywhere gives every running agent copy the same script.
func (m *mesh) everywhere(script func(r *agentRun) any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, n := range m.nodes {
		n.agent.mu.Lock()
		n.agent.script = script
		n.agent.mu.Unlock()
	}
}

// send makes one request to the step API.
func (r *agentRun) send(ctx context.Context, n int, body string) (stepAnswer, error) {
	return r.a.m.post(ctx, fmt.Sprintf("%s/%d", r.StepsURL, n), body, map[string]string{"Authorization": "Bearer " + r.Token})
}

func (m *mesh) post(ctx context.Context, url, body string, header map[string]string) (stepAnswer, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return stepAnswer{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	for name, v := range header {
		req.Header.Set(name, v)
	}
	resp, err := m.net.client().Do(req)
	if err != nil {
		return stepAnswer{}, err
	}
	defer resp.Body.Close()
	out := stepAnswer{HTTP: resp.StatusCode, Code: resp.Header.Get(headerError)}
	if resp.StatusCode == http.StatusOK {
		err = json.NewDecoder(resp.Body).Decode(&out)
	}
	return out, err
}

// step asks for a step until there is an answer, as an agent should.
func (r *agentRun) step(n int, body string) stepAnswer {
	for {
		ans, err := r.send(r.ctx, n, body)
		if err == nil && ans.HTTP != http.StatusServiceUnavailable {
			r.a.mu.Lock()
			r.answers = append(r.answers, ans)
			r.a.mu.Unlock()
			return ans
		}
		if !sleep(r.ctx, 200*time.Millisecond) || r.a.isGone() {
			return stepAnswer{Code: "gone"}
		}
	}
}

// isGone reports that the machine of the agent has crashed.
func (a *agent) isGone() bool {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	return slices.ContainsFunc(a.m.all, func(n *node) bool { return n.agent == a && n.crashed })
}

func post(path, body string) string {
	out, _ := json.Marshal(map[string]any{"call": map[string]string{"service": "tool", "method": "POST", "path": path, "body": body}})
	return string(out)
}

func value(name string, v any) string {
	out, _ := json.Marshal(map[string]any{"value": map[string]any{"name": name, "value": v}})
	return string(out)
}

// calls is a script that calls the paths in order and returns what they said.
func calls(paths ...string) func(r *agentRun) any {
	return func(r *agentRun) any {
		out := []string{}
		for i, p := range paths {
			ans := r.step(i+1, post(p, fmt.Sprint(i+1)))
			switch {
			case ans.Status == "refused":
				out = append(out, "refused")
			case ans.Status != "done":
				return errPaused
			default:
				out = append(out, ans.body())
			}
		}
		return out
	}
}

func (m *mesh) startTask(limits core.TaskLimits) string {
	m.t.Helper()
	res, err := m.admin().CreateTask(m.t.Context(), "task1", "trip", json.RawMessage(`{"to":"Rome"}`), limits)
	must(m.t, err)
	return res.Task.ID
}

// until lets time pass until ok, for at most limit.
func (m *mesh) until(what string, limit time.Duration, ok func() bool) {
	m.t.Helper()
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			for _, t := range m.truth.Tasks() {
				_, steps, _ := m.truth.Task(t.ID)
				m.t.Logf("%+v\n%+v", t, steps)
			}
			m.t.Fatalf("not in %s: %s", limit, what)
		}
	}
	synctest.Wait()
}

func (m *mesh) untilState(id string, want core.TaskState, limit time.Duration) core.Task {
	m.t.Helper()
	m.until(string(want), limit, func() bool { t, _, _ := m.truth.Task(id); return t.State == want })
	t, _, _ := m.truth.Task(id)
	return t
}

func (m *mesh) wantResult(id, want string) {
	m.t.Helper()
	t, _, _ := m.truth.Task(id)
	if string(t.Result) != want {
		m.t.Errorf("result = %s, want %s", t.Result, want)
	}
}
