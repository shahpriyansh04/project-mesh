package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

const (
	nodeA = core.NodeID("node-a")
	nodeB = core.NodeID("node-b")
	nodeC = core.NodeID("node-c")
)

// fakeMembership is a gossip view that tests set by hand.
type fakeMembership struct {
	mu       sync.Mutex
	liveness map[core.NodeID]core.Liveness
	healthy  map[core.CopyID]bool
}

func (m *fakeMembership) Liveness(id core.NodeID) core.Liveness {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.liveness[id]; ok {
		return l
	}
	return core.Dead
}

func (m *fakeMembership) Members() []core.Member { return nil }

func (m *fakeMembership) PublishHealth(id core.CopyID, healthy bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.healthy[id] = healthy
}

func (m *fakeMembership) Healthy(id core.CopyID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.healthy[id]
}

func (m *fakeMembership) setLiveness(id core.NodeID, l core.Liveness) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.liveness[id] = l
}

// fakePeers maps nodes to real gRPC connections.
type fakePeers map[core.NodeID]grpc.ClientConnInterface

func (p fakePeers) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	if c, ok := p[id]; ok {
		return c, nil
	}
	return nil, fmt.Errorf("no connection to %s", id)
}

// passThrough is a Protector that saves nothing. It builds its single attempt
// the way internal/idempotency does.
type passThrough struct{ d *Dispatcher }

// oneShot hides the type of a reader, as the real protector does.
type oneShot struct{ io.Reader }

func (oneShot) Close() error { return nil }

func (p passThrough) ServeProtected(w http.ResponseWriter, r *http.Request, req core.ProtectedRequest) core.ProtectedResult {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	u := &url.URL{Path: req.Path, RawQuery: r.URL.RawQuery}
	if raw, ok := strings.CutPrefix(r.URL.RawPath, "/"+req.Service); ok {
		u.RawPath = raw
	}
	resp, id, err := p.d.Dispatch(context.WithoutCancel(r.Context()), core.DispatchRequest{Service: req.Service, Request: &http.Request{
		Method: r.Method, URL: u, Header: r.Header.Clone(), Body: oneShot{bytes.NewReader(body)}, ContentLength: int64(len(body)),
	}})
	if err != nil {
		(&Handler{}).writeFailure(w, req.Service, err)
		return core.ProtectedResult{Copy: id, State: core.RecordUnknown}
	}
	defer resp.Body.Close()
	if writeResponse(w, resp) != nil {
		panic(http.ErrAbortHandler)
	}
	return core.ProtectedResult{Copy: id, State: core.RecordCompleted}
}

type storeProposer struct{ s *state.Store }

func (p storeProposer) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	return p.s.Apply(0, cmd), nil
}

// mesh is two nodes that share one replicated state. Requests enter at node A.
type mesh struct {
	t       testing.TB
	store   *state.Store
	client  *state.Client
	members *fakeMembership
	peers   fakePeers
	a, b    *Dispatcher
	// What the two nodes have counted. Use traffic to read it.
	countsA, countsB *traffic.Recorder
	clock            *testClock
	bus              *events.Bus
	ingress          *httptest.Server
}

func newMesh(t testing.TB, timeout time.Duration) *mesh {
	t.Helper()
	store := state.NewStore()
	m := &mesh{
		t: t, store: store, client: state.NewClient(storeProposer{store}, time.Now),
		members: &fakeMembership{
			liveness: map[core.NodeID]core.Liveness{nodeA: core.Alive, nodeB: core.Alive, nodeC: core.Alive},
			healthy:  map[core.CopyID]bool{},
		},
		peers: fakePeers{},
		clock: &testClock{t: time.Now()},
		bus:   events.NewBus(events.Options{History: 1000, PerSecond: 1 << 30, Now: time.Now}),
	}
	for _, id := range []core.NodeID{nodeA, nodeB, nodeC} {
		must(t, m.client.UpsertNode(t.Context(), core.Node{ID: id, Name: string(id)}))
	}
	m.countsA, m.countsB = traffic.NewRecorder(m.clock.now), traffic.NewRecorder(m.clock.now)
	m.a = NewDispatcher(DispatcherOptions{NodeID: nodeA, Store: store, Membership: m.members, Peers: m.peers, Traffic: m.countsA})
	m.b = NewDispatcher(DispatcherOptions{NodeID: nodeB, Store: store, Membership: m.members, Peers: m.peers, Traffic: m.countsB})
	t.Cleanup(m.a.Close)
	t.Cleanup(m.b.Close)
	m.serveForward(nodeB, NewForwardServer(m.b))

	h := NewHandler(HandlerOptions{
		Dispatcher: m.a, Protector: passThrough{m.a}, Events: m.bus,
		Config: config.Proxy{RequestTimeout: config.Duration(timeout)},
		Logger: slog.New(slog.DiscardHandler),
	})
	m.ingress = httptest.NewUnstartedServer(nil)
	m.ingress.Config = NewServer(h)
	m.ingress.Start()
	t.Cleanup(m.ingress.Close)
	return m
}

// serveForward starts a gRPC server for a node and returns it.
func (m *mesh) serveForward(id core.NodeID, impl meshv1.ForwardServiceServer) *grpc.Server {
	m.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(m.t, err)
	srv := grpc.NewServer()
	meshv1.RegisterForwardServiceServer(srv, impl)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	conn, err := grpc.NewClient("passthrough:///"+ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(m.t, err)
	m.peers[id] = conn
	m.t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		<-done
	})
	return srv
}

// add registers a healthy copy of service that runs handler.
func (m *mesh) add(node core.NodeID, service string, handler http.HandlerFunc) core.CopyID {
	m.t.Helper()
	srv := httptest.NewServer(handler)
	m.t.Cleanup(srv.Close)
	return m.register(node, service, srv.Listener.Addr().String())
}

func (m *mesh) register(node core.NodeID, service, addr string) core.CopyID {
	m.t.Helper()
	host, portText, err := net.SplitHostPort(addr)
	must(m.t, err)
	port, err := strconv.Atoi(portText)
	must(m.t, err)
	id := core.NewCopyID(node, service, host, port)
	must(m.t, m.client.PutCopy(m.t.Context(), core.ServiceCopy{
		ID: id, Service: service, NodeID: node, Address: host, Port: port, HealthPath: "/health",
	}))
	m.members.PublishHealth(id, true)
	return id
}

// addDown registers a copy whose port refuses connections.
func (m *mesh) addDown(node core.NodeID, service string) core.CopyID {
	m.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(m.t, err)
	defer ln.Close()
	return m.register(node, service, ln.Addr().String())
}

// lastEvent waits for the event of the most recent request: it is published
// just after the client has its answer.
func (m *mesh) lastEvent(count int) events.Request {
	m.t.Helper()
	var got []events.Event
	eventually(m.t, "request event", func() bool {
		got = m.bus.Recent(events.TypeRequest, 1000)
		return len(got) >= count
	})
	return *got[0].Request
}

type reply struct {
	status int
	header http.Header
	body   string
	// code is the mesh error code in the body, if any.
	code string
}

func (m *mesh) do(method, path string, body io.Reader, headers ...string) reply {
	m.t.Helper()
	req, err := http.NewRequestWithContext(m.t.Context(), method, m.ingress.URL+path, body)
	must(m.t, err)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
	}
	resp, err := m.ingress.Client().Do(req)
	must(m.t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	must(m.t, err)
	r := reply{status: resp.StatusCode, header: resp.Header, body: string(raw)}
	if r.code = resp.Header.Get("Mesh-Error"); r.code != "" && method != http.MethodHead {
		var e struct {
			Error struct{ Code, Message string }
		}
		must(m.t, json.Unmarshal(raw, &e))
		r.code = e.Error.Code
		if r.code != resp.Header.Get("Mesh-Error") || e.Error.Message == "" {
			m.t.Errorf("inconsistent mesh error: header %q, body %s", resp.Header.Get("Mesh-Error"), raw)
		}
	}
	return r
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func text(s string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, s) }
}
