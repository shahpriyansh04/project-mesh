package proxy

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

func TestRoundRobinAcrossNodes(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	for _, c := range []struct {
		node core.NodeID
		name string
	}{{nodeA, "a1"}, {nodeA, "a2"}, {nodeB, "b1"}} {
		m.add(c.node, "users", text(c.name))
	}
	counts := map[string]int{}
	for range 30 {
		counts[m.do("GET", "/users/", nil).body]++
	}
	for _, name := range []string{"a1", "a2", "b1"} {
		if counts[name] != 10 {
			t.Errorf("copy %s got %d of 30 requests, want 10 (%v)", name, counts[name], counts)
		}
	}
}

func TestUnusableCopiesAreSkipped(t *testing.T) {
	tests := []struct {
		name  string
		setup func(m *mesh, remote core.CopyID)
	}{
		{"unhealthy", func(m *mesh, remote core.CopyID) { m.members.PublishHealth(remote, false) }},
		{"dead node", func(m *mesh, _ core.CopyID) { m.members.setLiveness(nodeB, core.Dead) }},
		{"suspected node", func(m *mesh, _ core.CopyID) { m.members.setLiveness(nodeB, core.Suspected) }},
		{"draining node", func(m *mesh, _ core.CopyID) { must(t, m.client.SetDraining(t.Context(), nodeB, true)) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			m.add(nodeA, "users", text("local"))
			tt.setup(m, m.add(nodeB, "users", text("remote")))
			for range 6 {
				if r := m.do("GET", "/users/", nil); r.body != "local" {
					t.Fatalf("got %d %q, want the local copy", r.status, r.body)
				}
			}
		})
	}
}

func TestSuspectedNodeIsTheLastResort(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	m.add(nodeB, "users", text("remote"))
	m.members.setLiveness(nodeB, core.Suspected)
	if r := m.do("GET", "/users/", nil); r.body != "remote" {
		t.Errorf("suspected copy was not used: %d %q", r.status, r.body)
	}
	m.members.setLiveness(nodeB, core.Dead)
	if r := m.do("GET", "/users/", nil); r.status != 503 || r.code != "no_healthy_copy" {
		t.Errorf("dead node: got %d %q, want 503 no_healthy_copy", r.status, r.code)
	}
}

func TestManyServices(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	const services = 40
	for i := range services {
		name := fmt.Sprintf("svc-%d", i)
		m.add([]core.NodeID{nodeA, nodeB}[i%2], name, text(name))
	}
	for i := range services {
		want := fmt.Sprintf("svc-%d", i)
		r := m.do("GET", "/"+want+"/x", nil)
		if r.body != want || !strings.HasSuffix(r.header.Get("Mesh-Served-By"), "/"+want) {
			t.Errorf("%s: got %d %q served by %q", want, r.status, r.body, r.header.Get("Mesh-Served-By"))
		}
	}
}

func TestReadsAreRetriedOnceOnAnotherCopy(t *testing.T) {
	var broken atomic.Int32
	abort := func(http.ResponseWriter, *http.Request) {
		broken.Add(1)
		panic(http.ErrAbortHandler)
	}
	for _, method := range []string{"GET", "HEAD"} {
		for _, node := range []core.NodeID{nodeA, nodeB} {
			t.Run(method+" "+string(node), func(t *testing.T) {
				m := newMesh(t, 10*time.Second)
				m.add(node, "users", abort)
				m.add(nodeA, "users", text("ok"))
				retried := 0
				for i := range 4 {
					if r := m.do(method, "/users/", nil); r.status != 200 {
						t.Fatalf("got %d", r.status)
					}
					if m.lastEvent(i + 1).Retried {
						retried++
					}
				}
				if retried != 2 {
					t.Errorf("%d of 4 requests were marked as retried, want 2", retried)
				}
			})
		}
	}

	t.Run("only once", func(t *testing.T) {
		m := newMesh(t, 10*time.Second)
		for range 4 {
			m.add(nodeA, "users", abort)
		}
		broken.Store(0)
		if r := m.do("GET", "/users/", nil); r.status != 502 || r.code != "upstream_error" {
			t.Errorf("got %d %q, want 502 upstream_error", r.status, r.code)
		}
		if n := broken.Load(); n != 2 {
			t.Errorf("%d attempts, want 2", n)
		}
	})
}

func TestWritesAreNeverRetried(t *testing.T) {
	for _, node := range []core.NodeID{nodeA, nodeB} {
		for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
			t.Run(string(node)+" "+method, func(t *testing.T) {
				var calls atomic.Int32
				m := newMesh(t, 10*time.Second)
				for range 3 {
					m.add(node, "users", func(http.ResponseWriter, *http.Request) {
						calls.Add(1)
						panic(http.ErrAbortHandler)
					})
				}
				if r := m.do(method, "/users/", nil); r.status != 502 {
					t.Errorf("got %d, want 502", r.status)
				}
				if n := calls.Load(); n != 1 {
					t.Errorf("the service saw %d requests, want 1", n)
				}
			})
		}
	}
	t.Run("GET with a body", func(t *testing.T) {
		var calls atomic.Int32
		m := newMesh(t, 10*time.Second)
		for range 2 {
			m.add(nodeA, "users", func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				calls.Add(1)
				panic(http.ErrAbortHandler)
			})
		}
		m.do("GET", "/users/", strings.NewReader("query"))
		if n := calls.Load(); n != 1 {
			t.Errorf("the service saw %d requests, want 1", n)
		}
	})
}

func TestErrorResponses(t *testing.T) {
	m := newMesh(t, 300*time.Millisecond)
	stall := func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}
	m.add(nodeA, "slow", stall)
	m.add(nodeB, "slow-remote", stall)
	m.addDown(nodeA, "down")
	m.addDown(nodeB, "down-remote")
	m.members.PublishHealth(m.add(nodeA, "sick", text("no")), false)
	m.add(nodeA, "pay", text("ok"))
	must(t, m.client.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/pay/charge/*", IdempotencyKey: core.KeyRequired}))

	tests := []struct {
		method, path string
		headers      []string
		status       int
		code         string
	}{
		{"GET", "/nope/x", nil, 404, "unknown_service"},
		{"GET", "/", nil, 404, "unknown_service"},
		{"GET", "//pay", nil, 404, "unknown_service"},
		{"POST", "/nope/x", []string{"Idempotency-Key", "k"}, 404, "unknown_service"},
		{"GET", "/sick/", nil, 503, "no_healthy_copy"},
		{"POST", "/down/", nil, 503, "no_healthy_copy"},
		{"POST", "/down-remote/", nil, 503, "no_healthy_copy"},
		{"GET", "/slow/", nil, 504, "timeout"},
		{"POST", "/slow/", nil, 504, "timeout"},
		{"POST", "/slow-remote/", nil, 504, "timeout"},
		{"POST", "/pay/charge/1", nil, 400, "key_required"},
		{"POST", "/pay/%63harge/1", nil, 400, "key_required"},
		{"POST", "/pay/charge/1", []string{"Idempotency-Key", "k1"}, 200, ""},
		{"GET", "/pay/charge/1", nil, 200, ""},
		{"POST", "/pay/x", []string{"Idempotency-Key", ""}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", "a b&key=c/%2F?#+~"}, 200, ""},
		{"POST", "/pay/x", []string{"Idempotency-Key", "a\tb"}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", "clé"}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", strings.Repeat("k", 256)}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", strings.Repeat("k", 255)}, 200, ""},
		{"POST", "/pay/x", []string{"Idempotency-Key", "a", "Idempotency-Key", "a"}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", core.StepKey("t", 1)}, 400, "bad_key"},
		{"GET", "/pay/x", []string{"Idempotency-Key", core.TaskKeyPrefix}, 400, "bad_key"},
		{"POST", "/pay/x", []string{"Idempotency-Key", "my-mesh-task-1"}, 200, ""},
		{"GET", "/pay/x", []string{"Connection", "Upgrade", "Upgrade", "websocket"}, 501, "upgrade_unsupported"},
		{"GET", "/pay/x", []string{"Connection", "Upgrade, HTTP2-Settings", "Upgrade", "h2c", "HTTP2-Settings", "x"}, 200, ""},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path+" "+tt.code, func(t *testing.T) {
			r := m.do(tt.method, tt.path, nil, tt.headers...)
			if r.status != tt.status || r.code != tt.code {
				t.Errorf("got %d %q, want %d %q", r.status, r.code, tt.status, tt.code)
			}
		})
	}
	if n := m.a.InFlight() + m.b.InFlight(); n != 0 {
		eventually(t, "no requests in flight", func() bool { return m.a.InFlight()+m.b.InFlight() == 0 })
	}
}

func TestDrainingNodeRefusesNewRequestsAndCountsRunningOnes(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	started, finish := make(chan struct{}, 2), make(chan struct{})
	m.add(nodeB, "users", func(http.ResponseWriter, *http.Request) {
		started <- struct{}{}
		<-finish
	})
	done := make(chan reply, 1)
	go func() { done <- m.do("GET", "/users/", nil) }()
	<-started
	if a, b := m.a.InFlight(), m.b.InFlight(); a != 1 || b != 1 {
		t.Errorf("in flight: node A %d, node B %d, want 1 and 1", a, b)
	}
	must(t, m.client.SetDraining(t.Context(), nodeA, true))
	if r := m.do("GET", "/users/", nil); r.status != 503 || r.code != "draining" {
		t.Errorf("got %d %q, want 503 draining", r.status, r.code)
	}
	close(finish)
	if r := <-done; r.status != 200 {
		t.Errorf("the running request got %d", r.status)
	}
	eventually(t, "no requests in flight", func() bool { return m.a.InFlight()+m.b.InFlight() == 0 })
}

func TestDispatchErrors(t *testing.T) {
	m := newMesh(t, time.Second)
	id := m.add(nodeA, "users", text("ok"))
	_, got, err := m.a.Dispatch(t.Context(), core.DispatchRequest{
		Service: "users", Request: httptest.NewRequest(http.MethodGet, "/", nil), Exclude: []core.CopyID{id},
	})
	if got != "" || !errors.Is(err, core.ErrNotSent) || !errors.Is(err, core.ErrNoHealthyCopy) {
		t.Errorf("all excluded: got copy %q, error %v", got, err)
	}
	_, got, err = m.a.Dispatch(t.Context(), core.DispatchRequest{Service: "nope", Request: httptest.NewRequest(http.MethodGet, "/", nil)})
	if got != "" || !errors.Is(err, core.ErrNotSent) || !errors.Is(err, core.ErrUnknownService) {
		t.Errorf("unknown service: got copy %q, error %v", got, err)
	}
	if _, err = m.a.DispatchTo(t.Context(), "gone", httptest.NewRequest(http.MethodGet, "/", nil)); !errors.Is(err, core.ErrNotSent) {
		t.Errorf("unknown copy: %v", err)
	}
	if n := len(m.a.Routable("users")); n != 1 {
		t.Errorf("%d routable copies, want 1", n)
	}
}

func TestRequestEvents(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	id := m.add(nodeB, "users", text("ok"))
	m.do("GET", "/users/a%2Fb?secret=1", nil)
	e := m.lastEvent(1)
	want := events.Request{
		Method: "GET", Service: "users", Path: "/a/b", Status: 200, DurationMS: e.DurationMS, Copy: id,
	}
	if e != want {
		t.Errorf("got %+v, want %+v", e, want)
	}
	m.do("POST", "/users/x", nil, "Idempotency-Key", "secret")
	e = m.lastEvent(2)
	if !e.Protected || e.State != core.RecordCompleted || e.Copy != id || strings.Contains(fmt.Sprint(e), "secret") {
		t.Errorf("protected request event: %+v", e)
	}
	if paths := []string{e.Path}; !slices.Equal(paths, []string{"/x"}) {
		t.Errorf("path %v", paths)
	}
}
