package proxy

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type tally struct{ requests, failed uint64 }

type nodeTraffic struct {
	ingress  tally
	replayed uint64
	copies   map[core.CopyID]tally
}

// traffic returns what r has counted once no request is running any more.
func (m *mesh) traffic(r *traffic.Recorder) nodeTraffic {
	m.t.Helper()
	eventually(m.t, "no requests in flight", func() bool { return m.a.InFlight()+m.b.InFlight() == 0 })
	m.clock.advance(time.Second)
	raw := r.Report(60)
	out := nodeTraffic{
		ingress:  tally{raw.GetIngress().GetRequests(), raw.GetIngress().GetFailed()},
		replayed: raw.GetReplayed(), copies: map[core.CopyID]tally{},
	}
	for _, c := range raw.GetCopies() {
		out.copies[core.CopyID(c.GetCopyId())] = tally{c.GetSeries().GetRequests(), c.GetSeries().GetFailed()}
	}
	return out
}

func (m *mesh) wantTraffic(ingress tally, copies map[core.CopyID]tally) {
	m.t.Helper()
	got := m.traffic(m.countsA)
	if got.ingress != ingress || got.replayed != 0 {
		m.t.Errorf("ingress = %+v with %d replays, want %+v", got.ingress, got.replayed, ingress)
	}
	if len(got.copies) != len(copies) {
		m.t.Errorf("copies = %+v, want %+v", got.copies, copies)
	}
	for id, want := range copies {
		if got.copies[id] != want {
			m.t.Errorf("%s = %+v, want %+v", id, got.copies[id], want)
		}
	}
	// The sender counts. If the owner of a copy did too, all sums would be wrong.
	if b := m.traffic(m.countsB); b.ingress != (tally{}) || len(b.copies) != 0 {
		m.t.Errorf("the node that only runs forwarded requests counted %+v", b)
	}
}

// Many more requests than the live feed takes per second.
func TestTrafficIsCountedExactly(t *testing.T) {
	m := newMesh(t, 30*time.Second)
	bad := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
	local, remote := m.add(nodeA, "users", text("ok")), m.add(nodeB, "users", text("ok"))
	broken := m.add(nodeB, "orders", bad)
	const workers, each = 8, 100
	if workers*each <= 2*events.DefaultOptions().PerSecond {
		t.Fatal("the test must exceed the sampling rate")
	}
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			path := "/users/x"
			if w == 0 {
				path = "/orders/x"
			}
			for range each {
				resp, err := m.ingress.Client().Get(m.ingress.URL + path)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		})
	}
	wg.Wait()
	const users = (workers - 1) * each
	m.wantTraffic(tally{workers * each, each}, map[core.CopyID]tally{
		local: {users / 2, 0}, remote: {users / 2, 0}, broken: {each, each}, // round robin is exact
	})
}

func TestTrafficOfFailures(t *testing.T) {
	cut := func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "partial")
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}
	drop := func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }
	hang := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	for _, node := range bothNodes {
		for _, tt := range []struct {
			name    string
			method  string
			handler http.HandlerFunc // nil for a copy that refuses connections
			ingress tally
			copy    tally
		}{
			{"not found is no failure", "GET", http.NotFound, tally{1, 0}, tally{1, 0}},
			{"refused connection", "POST", nil, tally{1, 1}, tally{1, 1}},
			{"no answer", "POST", drop, tally{1, 1}, tally{1, 1}},
			{"timeout", "POST", hang, tally{1, 1}, tally{1, 1}},
			{"response cut off after its status", "GET", cut, tally{1, 0}, tally{1, 0}},
		} {
			t.Run(string(node)+" "+tt.name, func(t *testing.T) {
				m := newMesh(t, 500*time.Millisecond)
				var id core.CopyID
				if tt.handler == nil {
					id = m.addDown(node, "users")
				} else {
					id = m.add(node, "users", tt.handler)
				}
				req, err := http.NewRequestWithContext(t.Context(), tt.method, m.ingress.URL+"/users/", nil)
				must(t, err)
				if resp, err := m.ingress.Client().Do(req); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				m.wantTraffic(tt.ingress, map[core.CopyID]tally{id: tt.copy})
			})
		}
	}
}

func TestTrafficWithoutACopy(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	m.members.PublishHealth(m.add(nodeA, "users", text("ok")), false)
	m.do("GET", "/nobody/", nil)
	m.do("GET", "/users/", nil)
	m.wantTraffic(tally{2, 1}, nil)
}

// A retry is one request of the client and one to each copy.
func TestTrafficOfRetries(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	down, up := m.addDown(nodeB, "users"), m.add(nodeA, "users", text("ok"))
	for range 4 {
		if r := m.do("GET", "/users/", nil); r.status != http.StatusOK {
			t.Fatalf("got %+v", r)
		}
	}
	m.wantTraffic(tally{4, 0}, map[core.CopyID]tally{down: {2, 2}, up: {4, 0}})
}

func TestTrafficOfClientsThatLeave(t *testing.T) {
	const head = "POST /users/ HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n"
	for _, node := range bothNodes {
		for name, request := range map[string]string{"while waiting": head + "hello", "while uploading": head + "hel"} {
			t.Run(string(node)+" "+name, func(t *testing.T) {
				m := newMesh(t, 30*time.Second)
				started := make(chan struct{})
				id := m.add(node, "users", func(_ http.ResponseWriter, r *http.Request) {
					_, _ = io.ReadFull(r.Body, make([]byte, 3))
					close(started)
					_, _ = io.Copy(io.Discard, r.Body)
					<-r.Context().Done()
				})
				c, err := net.Dial("tcp", m.ingress.Listener.Addr().String())
				must(t, err)
				_, err = io.WriteString(c, request)
				must(t, err)
				<-started
				must(t, c.Close())
				m.lastEvent(1)
				m.wantTraffic(tally{1, 0}, map[core.CopyID]tally{id: {1, 0}})
			})
		}
	}
}

// What the mesh gives up before sending it says nothing about the copy.
func TestUnsentRequestsAreNoTraffic(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			var seen atomic.Int32
			id := m.add(node, "pay", func(http.ResponseWriter, *http.Request) { seen.Add(1) })
			dispatch := func(ctx context.Context, startBy time.Time) {
				t.Helper()
				resp, _, err := m.a.Dispatch(ctx, core.DispatchRequest{
					Service: "pay", StartBy: startBy, Request: httptest.NewRequest(http.MethodPost, "/", strings.NewReader("x")),
				})
				if err == nil {
					resp.Body.Close()
				}
				if !errors.Is(err, core.ErrNotSent) {
					t.Errorf("err = %v, want ErrNotSent", err)
				}
			}
			dispatch(t.Context(), time.Now().Add(-time.Second))
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			dispatch(canceled, time.Time{})

			slowDial(m.a, 200*time.Millisecond)
			slowDial(m.b, 200*time.Millisecond)
			dispatch(t.Context(), time.Now().Add(100*time.Millisecond))
			if node == nodeA { // nobody knows how far a peer got when its caller left
				leaving, cancel := context.WithCancel(t.Context())
				time.AfterFunc(50*time.Millisecond, cancel)
				dispatch(leaving, time.Time{})
			}

			if seen.Load() != 0 {
				t.Errorf("the service saw %d requests", seen.Load())
			}
			m.wantTraffic(tally{}, nil)
			must(t, dispatchBy(t, m, http.MethodPost, time.Now().Add(5*time.Second)))
			m.wantTraffic(tally{}, map[core.CopyID]tally{id: {1, 0}})
		})
	}
}

type replaying struct{}

func (replaying) ServeProtected(w http.ResponseWriter, _ *http.Request, _ core.ProtectedRequest) core.ProtectedResult {
	w.WriteHeader(http.StatusCreated)
	return core.ProtectedResult{Replay: true, State: core.RecordCompleted}
}

func TestTrafficOfReplays(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	m.add(nodeA, "pay", text("ok"))
	h := NewHandler(HandlerOptions{
		Dispatcher: m.a, Protector: replaying{}, Events: m.bus,
		Config: config.Proxy{RequestTimeout: config.Duration(time.Second)}, Logger: slog.New(slog.DiscardHandler),
	})
	req := httptest.NewRequest(http.MethodPost, "/pay/", nil)
	req.Header.Set("Idempotency-Key", "k")
	h.ServeHTTP(httptest.NewRecorder(), req)
	m.do("GET", "/pay/", nil)
	if got := m.traffic(m.countsA); got.ingress != (tally{2, 0}) || got.replayed != 1 || len(got.copies) != 1 {
		t.Errorf("got %+v, want 2 requests, 1 replay and 1 request to the copy", got)
	}
}

func TestEndpointChecksAreTraffic(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	id := m.add(nodeB, "users", text("ok"))
	resp, err := m.a.DispatchTo(t.Context(), id, httptest.NewRequest(http.MethodGet, "/", nil))
	must(t, err)
	resp.Body.Close()
	m.wantTraffic(tally{}, map[core.CopyID]tally{id: {1, 0}})
}
