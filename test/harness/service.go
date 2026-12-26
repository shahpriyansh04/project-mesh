package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
)

// Fault says how a request ends without a response.
type Fault int

// Faults of a Behavior.
const (
	FaultNone        Fault = iota
	DropBeforeActing       // close the connection, nothing happened
	DropAfterActing        // act, then close the connection
	CrashBeforeActing
	CrashAfterActing
)

func (f Fault) crash() bool     { return f == CrashBeforeActing || f == CrashAfterActing }
func (f Fault) beforeAct() bool { return f == DropBeforeActing || f == CrashBeforeActing }

// Behavior scripts one request. The zero value acts and answers 200.
type Behavior struct {
	Before time.Duration // wait before acting
	After  time.Duration // wait between acting and the end
	Status int           // 200 if zero
	Size   int           // extra bytes in the response body
	Tokens int           // reported as used, as a model server does
	Fault  Fault
}

// CheckMode selects how the status hook answers.
type CheckMode int

// Check modes.
const (
	CheckTruthful CheckMode = iota // answer from the ledger
	CheckUnsure                    // always "unsure"
	CheckBroken                    // always 500
	CheckGarbage                   // 200 with a body that breaks the contract
)

// Reply is the JSON body a Service answers with.
type Reply struct {
	ExecutionID string `json:"execution_id"`
	Service     string `json:"service"`
	Copy        string `json:"copy"`
	Method      string `json:"method"`
	Path        string `json:"path"` // escaped
	Query       string `json:"query"`
	Key         string `json:"key"`
	BodySHA256  string `json:"body_sha256"`
	Padding     string `json:"padding,omitempty"`
	Usage       *Usage `json:"usage,omitempty"`
}

// Usage is the token count of an OpenAI-compatible model server.
type Usage struct {
	TotalTokens int `json:"total_tokens"`
}

// Alert is one call of the notify hook.
type Alert struct {
	At      time.Time
	Service string `json:"service"`
	Method  string `json:"method"`
	Path    string `json:"path"`
	Key     string `json:"key"`
	Reason  string `json:"reason"`
	Since   string `json:"since"`
}

// Service is an in-process copy of a test service. It serves
//
//	GET  /health            health check
//	GET  /status?key=K      status hook, answered from the ledger
//	POST /alert             notify hook, recorded
//	any other path          acts once in the ledger as the Behavior says
//
// Requests are counted under their Idempotency-Key, or under "tag:T" for a
// request with the query parameter tag=T and no key.
type Service struct {
	Name   string
	Copy   string
	Port   int
	Ledger *Ledger

	mu       sync.Mutex
	server   *http.Server
	stop     context.CancelFunc // ends the current incarnation
	down     bool               // unhealthy, though reachable
	behavior Behavior
	choose   func(key string) Behavior
	handlers map[string]http.HandlerFunc
	check    CheckMode
	alerts   []Alert
	arrivals int
	onCrash  func(*Service)
}

// NewService starts a copy of the named service on a free port and stops it
// with the test.
func NewService(tb TB, name, copyName string, ledger *Ledger) *Service {
	tb.Helper()
	s := &Service{
		Name: name, Copy: copyName, Port: mustPort(tb), Ledger: ledger,
		handlers: map[string]http.HandlerFunc{},
	}
	if err := s.Start(); err != nil {
		tb.Fatalf("start service %s: %v", copyName, err)
	}
	tb.Cleanup(s.Crash)
	return s
}

// Start listens again after Crash. It does nothing if the service runs.
func (s *Service) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.server != nil {
		return nil
	}
	l, err := listenOwned(s.Port)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &http.Server{
		Handler: http.HandlerFunc(s.serve), ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return context.WithValue(ctx, crashedKey{}, ctx.Done()) },
	}
	s.server, s.stop = srv, cancel
	go func() { _ = srv.Serve(l) }() // ends with ErrServerClosed in Crash
	return nil
}

// crashedKey finds the channel that is closed when the serving incarnation crashes.
type crashedKey struct{}

// Crash closes the listener and every connection. Requests that have not acted
// yet never will; the ledger keeps what has been done.
func (s *Service) Crash() {
	s.mu.Lock()
	srv, stop := s.server, s.stop
	s.server = nil
	s.mu.Unlock()
	if srv != nil {
		stop()
		_ = srv.Close() // a crash does not care
	}
}

// Running reports whether the copy accepts connections.
func (s *Service) Running() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.server != nil
}

// URL returns the direct address of the copy.
func (s *Service) URL() string { return "http://" + loopback(s.Port) }

// Entry returns the copy as a services entry of a node's config file.
func (s *Service) Entry() config.Service {
	return config.Service{Name: s.Name, Address: "127.0.0.1", Port: s.Port, HealthPath: "/health"}
}

// SetHealthy controls the answer of the health check.
func (s *Service) SetHealthy(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = !ok
}

// SetBehavior sets the behavior of requests without a script in the ledger.
func (s *Service) SetBehavior(b Behavior) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.behavior, s.choose = b, nil
}

// SetChooser picks the behavior of each unscripted request. f is called from
// several goroutines.
func (s *Service) SetChooser(f func(key string) Behavior) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.choose = f
}

// Handle serves "METHOD /path" with f instead of the scripted behavior.
func (s *Service) Handle(pattern string, f http.HandlerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[pattern] = f
}

// SetCheck selects how the status hook answers.
func (s *Service) SetCheck(m CheckMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.check = m
}

// OnCrash is called after a crash caused by a Behavior, usually to restart.
func (s *Service) OnCrash(f func(*Service)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onCrash = f
}

// Alerts returns the notifications received for key.
func (s *Service) Alerts(key string) []Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Alert
	for _, a := range s.alerts {
		if a.Key == key {
			out = append(out, a)
		}
	}
	return out
}

// Arrivals returns how many ordinary requests reached this copy.
func (s *Service) Arrivals() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.arrivals
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	custom, down := s.handlers[r.Method+" "+r.URL.Path], s.down
	s.mu.Unlock()
	switch {
	case custom != nil:
		custom(w, r)
	case r.URL.Path == "/health":
		if down {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	case r.URL.Path == "/status":
		s.serveCheck(w, r.URL.Query().Get("key"))
	case r.URL.Path == "/alert":
		s.serveAlert(w, r)
	default:
		s.serveRequest(w, r)
	}
}

func (s *Service) serveCheck(w http.ResponseWriter, key string) {
	s.mu.Lock()
	mode := s.check
	s.mu.Unlock()
	switch mode {
	case CheckUnsure:
		s.Ledger.NoteCheck(key)
		writeJSON(w, http.StatusOK, map[string]any{"outcome": VerdictUnsure})
	case CheckBroken:
		s.Ledger.NoteCheck(key)
		http.Error(w, "status store is down", http.StatusInternalServerError)
	case CheckGarbage:
		s.Ledger.NoteCheck(key)
		writeJSON(w, http.StatusOK, map[string]any{"outcome": "probably"})
	case CheckTruthful:
		verdict, e := s.Ledger.Check(key)
		answer := map[string]any{"outcome": verdict}
		if verdict == VerdictCompleted {
			answer["response"] = map[string]any{
				"status_code": e.Status, "content_type": "application/json",
				"body": Reply{ExecutionID: e.ID, Service: s.Name, Copy: e.Copy, Key: e.Key},
			}
		}
		writeJSON(w, http.StatusOK, answer)
	}
}

func (s *Service) serveAlert(w http.ResponseWriter, r *http.Request) {
	a := Alert{At: time.Now()}
	if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.alerts = append(s.alerts, a)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func requestID(r *http.Request) string {
	if key := r.Header.Get(HeaderKey); key != "" {
		return key
	}
	return "tag:" + r.URL.Query().Get("tag")
}

func (s *Service) nextBehavior(id string) Behavior {
	scripted, ok := s.Ledger.nextScripted(id)
	s.mu.Lock()
	s.arrivals++
	b, choose := s.behavior, s.choose
	s.mu.Unlock()
	if ok {
		return scripted
	}
	if choose != nil {
		return choose(id)
	}
	return b
}

func (s *Service) serveRequest(w http.ResponseWriter, r *http.Request) {
	crashed, _ := r.Context().Value(crashedKey{}).(<-chan struct{})
	id := requestID(r)
	arrival := s.Ledger.Arrive(id, s.Copy)
	defer arrival.End()
	b := s.nextBehavior(id)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler) // the request is incomplete, do not act on it
	}
	// The wait ignores the caller: a real service does not notice either that
	// the client has given up. It ends if this copy crashes.
	if !sleep(crashed, b.Before) {
		panic(http.ErrAbortHandler)
	}
	if b.Fault.beforeAct() {
		arrival.End()
		s.breakConnection(b.Fault)
	}
	status := b.Status
	if status == 0 {
		status = http.StatusOK
	}
	e, ok := arrival.Act(status)
	if !ok { // the status hook promised that this attempt cannot complete
		panic(http.ErrAbortHandler)
	}
	if !sleep(crashed, b.After) {
		panic(http.ErrAbortHandler)
	}
	if b.Fault != FaultNone {
		s.breakConnection(b.Fault)
	}
	var usage *Usage
	if b.Tokens > 0 {
		usage = &Usage{TotalTokens: b.Tokens}
	}
	sum := sha256.Sum256(body)
	writeJSON(w, status, Reply{
		ExecutionID: e.ID, Service: s.Name, Copy: s.Copy, Method: r.Method,
		Path: r.URL.EscapedPath(), Query: r.URL.RawQuery, Key: r.Header.Get(HeaderKey),
		BodySHA256: hex.EncodeToString(sum[:]), Padding: string(bytes.Repeat([]byte("p"), b.Size)), Usage: usage,
	})
}

// breakConnection ends the request without a response and does not return.
func (s *Service) breakConnection(f Fault) {
	if f.crash() {
		s.Crash()
		s.mu.Lock()
		notify := s.onCrash
		s.mu.Unlock()
		if notify != nil {
			notify(s)
		}
	}
	panic(http.ErrAbortHandler)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw) // the client may be gone
}

// Cart is the shopping cart behind the endpoint check. Give every copy its own
// Cart to plant the bug, or share one to do it right.
type Cart struct {
	mu    sync.Mutex
	items []string
}

// AddCart serves DELETE /cart, POST /cart/items and GET /cart on s.
func (s *Service) AddCart(c *Cart) {
	s.Handle("DELETE /cart", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.items = nil
		w.WriteHeader(http.StatusNoContent)
	})
	s.Handle("POST /cart/items", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Item string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Item == "" {
			http.Error(w, "item is required", http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.items = append(c.items, in.Item)
		writeJSON(w, http.StatusCreated, map[string]string{"added": in.Item})
	})
	s.Handle("GET /cart", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string][]string{"items": append([]string{}, c.items...)})
	})
}
