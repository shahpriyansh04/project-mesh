package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const self = core.NodeID("n1")

type direct struct{ store *state.Store }

func (d direct) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	return d.store.Apply(0, cmd), nil
}

// recorder keeps every announcement.
type recorder struct {
	mu  sync.Mutex
	log map[core.CopyID][]bool
}

func (r *recorder) PublishHealth(id core.CopyID, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log[id] = append(r.log[id], healthy)
}

func (r *recorder) history(id core.CopyID) []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.log[id])
}

func (r *recorder) healthy(id core.CopyID) bool {
	h := r.history(id)
	return len(h) > 0 && h[len(h)-1]
}

type fixture struct {
	t      *testing.T
	client *state.Client
	rec    *recorder
	bus    *events.Bus
	stop   func()
}

func start(t *testing.T, interval, timeout time.Duration) *fixture {
	t.Helper()
	store := state.NewStore()
	f := &fixture{
		t: t, client: state.NewClient(direct{store}, time.Now),
		rec: &recorder{log: map[core.CopyID][]bool{}}, bus: events.NewBus(events.DefaultOptions()),
	}
	for _, id := range []core.NodeID{self, "n2"} {
		must(t, f.client.UpsertNode(t.Context(), core.Node{ID: id, Name: string(id)}))
	}
	c := New(Options{
		NodeID: self, Store: store, Publisher: f.rec, Events: f.bus, Logger: slog.New(slog.DiscardHandler),
		Config: config.Health{
			Interval: config.Duration(interval), Timeout: config.Duration(timeout),
			FailureThreshold: 3, SuccessThreshold: 2,
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	f.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	})
	t.Cleanup(f.stop)
	return f
}

func (f *fixture) register(node core.NodeID, service, addr, path string) core.CopyID {
	f.t.Helper()
	host, portText, err := net.SplitHostPort(addr)
	must(f.t, err)
	port, err := strconv.Atoi(portText)
	must(f.t, err)
	sc := core.ServiceCopy{
		ID: core.NewCopyID(node, service, host, port), Service: service, NodeID: node,
		Address: host, Port: port, HealthPath: path,
	}
	must(f.t, f.client.PutCopy(f.t.Context(), sc))
	return sc.ID
}

func (f *fixture) serve(service string, h http.HandlerFunc) core.CopyID {
	f.t.Helper()
	srv := httptest.NewServer(h)
	f.t.Cleanup(srv.Close)
	return f.register(self, service, srv.Listener.Addr().String(), "/health")
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// scripted answers with the listed statuses, then repeats the last one.
type scripted struct {
	mu       sync.Mutex
	statuses []int
	calls    int
}

func (s *scripted) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	status := s.statuses[min(s.calls, len(s.statuses)-1)]
	s.calls++
	s.mu.Unlock()
	w.WriteHeader(status)
}

func (s *scripted) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestThresholds(t *testing.T) {
	tests := []struct {
		name     string
		statuses []int
		want     []bool // announcements; the first is always "unhealthy"
	}{
		{"new copy needs one success", []int{200}, []bool{false, true}},
		{"new copy recovers from failures", []int{500, 503, 204}, []bool{false, true}},
		{"two failures are tolerated", []int{200, 500, 500, 200, 500, 500, 200}, []bool{false, true}},
		{"three failures remove", []int{200, 500, 404, 500}, []bool{false, true, false}},
		{"one success does not restore", []int{200, 500, 500, 500, 200, 500}, []bool{false, true, false}},
		{"two successes restore", []int{200, 500, 500, 500, 200, 200}, []bool{false, true, false, true}},
		{"a redirect is not healthy", []int{302}, []bool{false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := start(t, 20*time.Millisecond, 5*time.Second)
			s := &scripted{statuses: tt.statuses}
			id := f.serve("users", s.ServeHTTP)
			eventually(t, "enough checks", func() bool { return s.count() > len(tt.statuses)+3 })
			if got := f.rec.history(id); !slices.Equal(got, tt.want) {
				t.Errorf("announced %v, want %v", got, tt.want)
			}
			if got := len(f.bus.Recent(events.TypeHealth, 10)); got != len(tt.want)-1 {
				t.Errorf("%d events, want %d", got, len(tt.want)-1)
			}
		})
	}
}

func TestNewCopyIsHealthyLongBeforeTheInterval(t *testing.T) {
	f := start(t, time.Hour, 5*time.Second)
	id := f.serve("users", (&scripted{statuses: []int{500, 200}}).ServeHTTP)
	eventually(t, "healthy", func() bool { return f.rec.healthy(id) })
}

func TestSlowAndDeadCopiesDelayNoOther(t *testing.T) {
	f := start(t, 50*time.Millisecond, time.Minute)
	release := make(chan struct{})
	slow := make([]core.CopyID, 30)
	for i := range slow {
		slow[i] = f.serve(fmt.Sprintf("slow-%d", i), func(http.ResponseWriter, *http.Request) { <-release })
	}
	defer close(release) // before the servers close
	good := make([]core.CopyID, 30)
	var checks atomic.Int64
	for i := range good {
		good[i] = f.serve(fmt.Sprintf("good-%d", i), func(http.ResponseWriter, *http.Request) { checks.Add(1) })
	}
	for _, id := range good {
		eventually(t, string(id), func() bool { return f.rec.healthy(id) })
	}
	before := checks.Load()
	eventually(t, "repeated checks", func() bool { return checks.Load() > before+90 })
	for _, id := range slow {
		if f.rec.healthy(id) {
			t.Errorf("%s never answered but is healthy", id)
		}
	}
	f.stop() // ends the running checks
}

func TestTimeoutIsAFailure(t *testing.T) {
	f := start(t, 10*time.Millisecond, 100*time.Millisecond)
	var hang atomic.Bool
	id := f.serve("users", func(_ http.ResponseWriter, r *http.Request) {
		if hang.Load() {
			<-r.Context().Done()
		}
	})
	eventually(t, "healthy", func() bool { return f.rec.healthy(id) })
	hang.Store(true)
	eventually(t, "unhealthy", func() bool { return !f.rec.healthy(id) })
}

func TestOnlyOwnRegisteredCopiesAreChecked(t *testing.T) {
	f := start(t, 10*time.Millisecond, 5*time.Second)
	s := &scripted{statuses: []int{200}}
	id := f.serve("users", s.ServeHTTP)

	other := &scripted{statuses: []int{200}}
	srv := httptest.NewServer(other)
	defer srv.Close()
	foreign := f.register("n2", "users", srv.Listener.Addr().String(), "/health")

	eventually(t, "healthy", func() bool { return f.rec.healthy(id) })
	must(t, f.client.DeleteCopy(t.Context(), id))
	eventually(t, "withdrawn", func() bool { return !f.rec.healthy(id) })
	calls := s.count()
	must(t, f.client.PutCopy(t.Context(), core.ServiceCopy{
		ID: core.NewCopyID(self, "probe", "127.0.0.1", 1), Service: "probe", NodeID: self,
		Address: "127.0.0.1", Port: 1, HealthPath: "/",
	}))
	probe := core.NewCopyID(self, "probe", "127.0.0.1", 1)
	eventually(t, "a later change is processed", func() bool { return len(f.rec.history(probe)) > 0 })
	// One check may have been on its way when the copy was withdrawn.
	if got := s.count(); got > calls+1 {
		t.Errorf("%d checks after the copy was unregistered", got-calls)
	}
	if other.count() != 0 || len(f.rec.history(foreign)) != 0 {
		t.Error("a copy of another node was checked")
	}
}

func TestChangedHealthPathIsUsed(t *testing.T) {
	f := start(t, 10*time.Millisecond, 5*time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.String() != "/ready?deep=1" {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	id := f.register(self, "users", addr, "/health")
	eventually(t, "announced", func() bool { return len(f.rec.history(id)) > 0 })
	f.register(self, "users", addr, "/ready?deep=1")
	eventually(t, "healthy", func() bool { return f.rec.healthy(id) })
}
