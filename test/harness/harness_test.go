package harness

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func send(t *testing.T, base string, r Request) (Response, error) {
	t.Helper()
	return SendTo(t.Context(), newHTTPClient(5*time.Second), base, r)
}

func mustSend(t *testing.T, base string, r Request) Response {
	t.Helper()
	resp, err := send(t, base, r)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestServiceCountsExecutions(t *testing.T) {
	ledger := NewLedger()
	a, b := NewService(t, "payments", "a", ledger), NewService(t, "payments", "b", ledger)
	first := mustSend(t, a.URL(), Request{Path: "/charge?x=1", Key: "k", Body: []byte("hi")}).Reply()
	mustSend(t, b.URL(), Request{Path: "/charge", Key: "k"})
	if first.ExecutionID == "" || first.Copy != "a" || first.Key != "k" || first.Query != "x=1" || first.Method != http.MethodPost {
		t.Errorf("unexpected reply %+v", first)
	}
	total, duplicates := ledger.Totals()
	if total != 2 || len(duplicates["k"]) != 2 {
		t.Errorf("got %d executions, duplicates %v; want the second run of k to be reported", total, duplicates)
	}
}

func TestServiceBehaviors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		behavior   Behavior
		wantStatus int // 0 for a broken connection
		wantRuns   int
	}{
		{"respond", Behavior{Status: 201}, 201, 1},
		{"large", Behavior{Size: 1 << 20}, 200, 1},
		{"act then drop", Behavior{Fault: DropAfterActing}, 0, 1},
		{"drop before acting", Behavior{Fault: DropBeforeActing}, 0, 0},
		{"act then crash", Behavior{Fault: CrashAfterActing}, 0, 1},
		{"crash before acting", Behavior{Fault: CrashBeforeActing}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewService(t, "payments", "a", NewLedger())
			s.Ledger.Script("k", tc.behavior)
			resp, err := send(t, s.URL(), Request{Path: "/charge", Key: "k"})
			if (err != nil) != (tc.wantStatus == 0) || resp.Status != tc.wantStatus {
				t.Errorf("got status %d and error %v, want status %d", resp.Status, err, tc.wantStatus)
			}
			if len(resp.Body) < tc.behavior.Size {
				t.Errorf("body has %d bytes, want at least %d", len(resp.Body), tc.behavior.Size)
			}
			if got := len(s.Ledger.Executions("k")); got != tc.wantRuns {
				t.Errorf("ran %d times, want %d", got, tc.wantRuns)
			}
			_, err = send(t, s.URL(), Request{Method: http.MethodGet, Path: "/health"})
			if crashed := err != nil; crashed != tc.behavior.Fault.crash() {
				t.Errorf("health check after the request: %v", err)
			}
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			mustSend(t, s.URL(), Request{Path: "/charge", Key: "after"})
		})
	}
}

func TestCrashStopsPendingRequests(t *testing.T) {
	s := NewService(t, "payments", "a", NewLedger())
	s.Ledger.Script("k", Behavior{Before: 300 * time.Millisecond})
	done := make(chan error, 1)
	go func() {
		_, err := send(t, s.URL(), Request{Path: "/charge", Key: "k"})
		done <- err
	}()
	Eventually(t, Patience, "arrival", arrived(s.Ledger, "k", 1))
	s.Crash()
	if err := <-done; err == nil {
		t.Error("the request survived the crash")
	}
	time.Sleep(400 * time.Millisecond) // longer than the wait of the script: it must not act now
	if n := len(s.Ledger.Executions("k")); n != 0 {
		t.Errorf("a crashed copy acted %d times", n)
	}
}

func arrived(l *Ledger, key string, n int) func() error {
	return func() error {
		if l.Arrivals(key) < n {
			return errors.New("the request has not arrived")
		}
		return nil
	}
}

func TestLedgerVerdicts(t *testing.T) {
	l := NewLedger()
	check := func(key string, want Verdict) {
		t.Helper()
		if got, _ := l.Check(key); got != want {
			t.Errorf("check of %s: got %s, want %s", key, got, want)
		}
	}
	check("never-arrived", VerdictUnsure) // it may still be on its way

	pending := l.Arrive("k", "a")
	check("k", VerdictNotDone)
	if _, ok := pending.Act(200); ok {
		t.Error("a fenced attempt acted")
	}
	check("k", VerdictUnsure) // the retry may be on its way
	if _, ok := l.Arrive("k", "a").Act(201); !ok {
		t.Fatal("the retry could not act")
	}
	if got, e := l.Check("k"); got != VerdictCompleted || e.Status != 201 {
		t.Errorf("got %s %+v, want the completed retry", got, e)
	}
	if l.NotDone()["k"] != 1 || len(l.Checks("k")) != 3 {
		t.Errorf("not_done %v, checks %v", l.NotDone(), l.Checks("k"))
	}
}

func TestStatusHookModes(t *testing.T) {
	s := NewService(t, "payments", "a", NewLedger())
	mustSend(t, s.URL(), Request{Path: "/charge", Key: "a b&c"})
	ask := func() Response {
		return mustSend(t, s.URL(), Request{Method: http.MethodGet, Path: "/status?key=a+b%26c"})
	}
	if r := ask(); r.Status != 200 || !strings.Contains(string(r.Body), `"outcome":"completed"`) ||
		!strings.Contains(string(r.Body), `"execution_id":"x1"`) {
		t.Errorf("truthful: %s", r)
	}
	for mode, want := range map[CheckMode]int{CheckUnsure: 200, CheckBroken: 500, CheckGarbage: 200} {
		s.SetCheck(mode)
		if r := ask(); r.Status != want || strings.Contains(string(r.Body), "completed") {
			t.Errorf("mode %d: %s", mode, r)
		}
	}
	mustSend(t, s.URL(), Request{Path: "/alert", Body: []byte(`{"key":"k","reason":"timeout"}`)})
	if got := s.Alerts("k"); len(got) != 1 || got[0].Reason != "timeout" {
		t.Errorf("alerts: %+v", got)
	}
}

func TestCartBugIsPerCopy(t *testing.T) {
	a, b := NewService(t, "shop", "a", NewLedger()), NewService(t, "shop", "b", NewLedger())
	shared := &Cart{}
	a.AddCart(shared)
	b.AddCart(shared)
	add := func() { mustSend(t, a.URL(), Request{Path: "/cart/items", Body: []byte(`{"item":"apple"}`)}) }
	read := func() string {
		return string(mustSend(t, b.URL(), Request{Method: http.MethodGet, Path: "/cart"}).Body)
	}
	add()
	if got := read(); got != `{"items":["apple"]}` {
		t.Errorf("shared cart: %s", got)
	}
	b.AddCart(&Cart{})
	add()
	if got := read(); got != `{"items":[]}` {
		t.Errorf("separate cart: %s", got)
	}
}

func TestToxicProxy(t *testing.T) {
	s := NewService(t, "payments", "a", NewLedger())
	p := NewToxicProxy(t, s)
	base := "http://" + loopback(p.Port)
	mustSend(t, base, Request{Path: "/charge", Key: "plain"})

	if err := p.Delay(150*time.Millisecond, 0); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	mustSend(t, base, Request{Path: "/charge", Key: "slow"})
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Errorf("a request with 150 ms delay each way took %s", d)
	}
	p.Clear(t.Context())

	if err := p.ResetResponses(); err != nil {
		t.Fatal(err)
	}
	if r, err := send(t, base, Request{Path: "/charge", Key: "reset"}); err == nil {
		t.Errorf("got a response through a reset connection: %s", r)
	}
	p.Clear(t.Context())
	mustSend(t, base, Request{Path: "/charge", Key: "healed"})
	if n := len(s.Ledger.Executions("healed")); n != 1 {
		t.Errorf("ran %d times after healing", n)
	}
}

func TestFreePortsAreDistinct(t *testing.T) {
	seen := map[int]bool{}
	for range 250 { // more than one block
		p, err := FreePort()
		if err != nil {
			t.Fatal(err)
		}
		if seen[p] {
			t.Fatalf("port %d was handed out twice", p)
		}
		seen[p] = true
	}
}

func TestRunStandalone(t *testing.T) {
	cleaned := false
	err := RunStandalone(t.Context(), "bench", io.Discard, func(tb TB) {
		tb.Cleanup(func() { cleaned = true })
		tb.Fatalf("broken: %d", 7)
		t.Error("Fatalf returned")
	})
	if err == nil || !strings.Contains(err.Error(), "bench: broken: 7") || !cleaned {
		t.Errorf("got error %v, cleaned %t", err, cleaned)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Poll(ctx, time.Minute, func() error { return io.EOF }); !errors.Is(err, context.Canceled) {
		t.Errorf("poll on an ended context: %v", err)
	}
}
