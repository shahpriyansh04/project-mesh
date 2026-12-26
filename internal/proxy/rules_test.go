package proxy

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// pipeListener is a network in memory, which works with fake time.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
}

func newPipeListener() *pipeListener {
	return &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	select {
	case <-l.closed:
	default:
		close(l.closed)
	}
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "pipe", Net: "pipe"} }

func (l *pipeListener) dial(ctx context.Context) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// slowMesh is a mesh in memory whose only service, on the given node, answers
// after delay. The time limit of its proxy is 30 s.
func slowMesh(t *testing.T, node core.NodeID, delay time.Duration, rule core.Rule) *Handler {
	t.Helper()
	store := state.NewStore()
	client := state.NewClient(storeProposer{store}, time.Now)
	for _, id := range []core.NodeID{nodeA, nodeB} {
		must(t, client.UpsertNode(t.Context(), core.Node{ID: id, Name: string(id)}))
	}
	id := core.NewCopyID(node, "model", "127.0.0.1", 1)
	must(t, client.PutCopy(t.Context(), core.ServiceCopy{
		ID: id, Service: "model", NodeID: node, Address: "127.0.0.1", Port: 1, HealthPath: "/health",
	}))
	must(t, client.PutRule(t.Context(), rule))
	members := &fakeMembership{
		liveness: map[core.NodeID]core.Liveness{nodeA: core.Alive, nodeB: core.Alive}, healthy: map[core.CopyID]bool{id: true},
	}

	serviceNet, peerNet := newPipeListener(), newPipeListener()
	service := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-time.After(delay):
			_, _ = io.WriteString(w, "answer")
		case <-r.Context().Done():
		}
	})}
	go func() { _ = service.Serve(serviceNet) }()

	peers := fakePeers{}
	dispatcher := func(id core.NodeID) *Dispatcher {
		d := NewDispatcher(DispatcherOptions{
			NodeID: id, Store: store, Membership: members, Peers: peers, Traffic: traffic.NewRecorder(time.Now),
		})
		for _, tr := range []*http.Transport{d.local.pooled, d.local.single} {
			tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				c, err := serviceNet.dial(ctx)
				if err != nil {
					return nil, err
				}
				return &trackedConn{Conn: c}, nil
			}
		}
		return d
	}
	a, b := dispatcher(nodeA), dispatcher(nodeB)

	// The keepalive settings are those of internal/rpc.
	srv := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 5 * time.Second, Timeout: 3 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
	)
	meshv1.RegisterForwardServiceServer(srv, NewForwardServer(b))
	go func() { _ = srv.Serve(peerNet) }()
	conn, err := grpc.NewClient("passthrough:///peer", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return peerNet.dial(ctx) }),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 2 * time.Second, PermitWithoutStream: true}))
	must(t, err)
	peers[nodeB] = conn
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		a.Close()
		b.Close()
		_ = service.Close()
	})
	return NewHandler(HandlerOptions{
		Dispatcher: a, Protector: passThrough{a}, Events: events.NewBus(events.DefaultOptions()),
		Config: config.Proxy{RequestTimeout: config.Duration(30 * time.Second)}, Logger: slog.New(slog.DiscardHandler),
	})
}

// The time limit of a rule replaces that of the proxy on every hop, in both
// directions.
func TestRuleTimeout(t *testing.T) {
	const limit = 10 * time.Minute
	for _, tt := range []struct {
		name         string
		path         string
		limit, delay time.Duration
		status       int
		took         time.Duration
	}{
		{"long call", "/model/chat", limit, limit - time.Second, 200, limit - time.Second},
		{"too long call", "/model/chat", limit, limit + time.Second, 504, limit},
		{"short limit", "/model/chat", time.Second, 2 * time.Second, 504, time.Second},
		{"no limit in the rule", "/model/chat", 0, time.Minute, 504, 30 * time.Second},
		{"another endpoint", "/model/other", limit, time.Minute, 504, 30 * time.Second},
	} {
		for _, node := range []core.NodeID{nodeA, nodeB} {
			t.Run(tt.name+" "+string(node), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := slowMesh(t, node, tt.delay, core.Rule{
						Method: "POST", Path: "/model/chat", IdempotencyKey: core.KeyOptional, TimeoutMS: tt.limit.Milliseconds(),
					})
					start := time.Now()
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader("{}")))
					if w.Code != tt.status {
						t.Errorf("status %d, body %s, want %d", w.Code, w.Body, tt.status)
					}
					if took := time.Since(start).Truncate(time.Second); took != tt.took {
						t.Errorf("answered after %v, want %v", took, tt.took)
					}
				})
			})
		}
	}
}

func TestInternalPaths(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	if r := m.do("GET", "/_mesh/tasks/t1", nil); r.status != 404 || r.code != "not_found" {
		t.Errorf("without a handler: got %d %q, want 404 not_found", r.status, r.code)
	}
	calls := 0
	h := m.ingress.Config.Handler.(*Handler)
	h.opts.Internal = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		body, _ := io.ReadAll(r.Body)
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush: %v", err)
		}
		_, _ = io.WriteString(w, r.URL.Path+" "+r.Header.Get("Authorization")+" "+r.Header.Get("Idempotency-Key")+" "+string(body))
	})
	r := m.do("POST", "/_mesh/tasks/t1/steps/1?q=hidden", strings.NewReader("payload"),
		"Authorization", "Bearer token", "Idempotency-Key", "mesh-task-x")
	if r.status != 200 || r.body != "/_mesh/tasks/t1/steps/1 Bearer token mesh-task-x payload" {
		t.Errorf("got %d %q", r.status, r.body)
	}
	e := m.lastEvent(2)
	if want := (events.Request{
		Method: "POST", Service: "_mesh", Path: "/tasks/t1/steps/1", Status: 200, DurationMS: e.DurationMS,
	}); e != want {
		t.Errorf("event %+v, want %+v", e, want)
	}
	m.wantTraffic(tally{2, 0}, nil)

	for _, path := range []string{"/_mesh", "/_meshes/x", "//_mesh/x"} {
		if r := m.do("GET", path, nil); r.status != 404 || r.code != "unknown_service" {
			t.Errorf("%s: got %d %q, want 404 unknown_service", path, r.status, r.code)
		}
	}
	must(t, m.client.SetDraining(t.Context(), nodeA, true))
	if r := m.do("GET", "/_mesh/tasks/t1", nil); r.status != 503 || r.code != "draining" {
		t.Errorf("draining: got %d %q", r.status, r.code)
	}
	if calls != 1 {
		t.Errorf("the handler was called %d times, want once", calls)
	}
}

// A node that has just started may not know a service that exists.
func TestUnknownServiceBeforeReady(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	ready := false
	m.ingress.Config.Handler.(*Handler).opts.Ready = func() bool { return ready }
	for _, header := range [][]string{nil, {"Idempotency-Key", "k"}} {
		ready = false
		if r := m.do("GET", "/nope/x", nil, header...); r.status != 503 || r.code != "no_quorum" {
			t.Errorf("not ready: got %d %q, want 503 no_quorum", r.status, r.code)
		}
		ready = true
		if r := m.do("GET", "/nope/x", nil, header...); r.status != 404 || r.code != "unknown_service" {
			t.Errorf("ready: got %d %q, want 404 unknown_service", r.status, r.code)
		}
	}
}
