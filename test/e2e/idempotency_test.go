//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const mebibyte = 1 << 20

// F6 and the guarantee table, except for the rows about failed nodes, which are
// in cluster_test.go. The mesh has no hooks configured here.
func TestF6DuplicateProtection(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{configure: func(_ int, c *config.Config) {
		c.Proxy.RequestTimeout = config.Duration(3 * time.Second)
		c.Proxy.MaxProtectedBody = mebibyte
	}})
	a, b, c := m.Nodes[0], m.Nodes[1], m.Nodes[2]

	t.Run("a repeat on another node receives the saved response", func(t *testing.T) {
		m.ledger.Script("replay", harness.Behavior{Status: 201})
		first := a.Send(t, charge("replay"))
		wantStatus(t, first, 201)
		if first.Replayed() || first.Reply().Key != "replay" {
			t.Errorf("first answer: %s; the service must see the key", first)
		}
		for _, n := range m.Nodes {
			again := n.Send(t, charge("replay"))
			if !again.Replayed() || again.Status != 201 || string(again.Body) != string(first.Body) ||
				again.Header.Get("Content-Type") != first.Header.Get("Content-Type") {
				t.Errorf("a repeat through %s got %s, want %s", n.Name, again, first)
			}
		}
		m.wantExecutions(t, "replay", 1)
	})

	t.Run("a repeat during the first request receives 409", func(t *testing.T) {
		m.ledger.Script("running", harness.Behavior{Before: 1500 * time.Millisecond})
		first := async(t, a, charge("running"))
		waitArrival(t, m.ledger, "running")
		for _, n := range m.Nodes {
			wantMeshError(t, n.Send(t, charge("running")), 409, "in_progress")
		}
		got := <-first
		must(t, got.err)
		wantStatus(t, got.resp, 200)
		if again := c.Send(t, charge("running")); !again.Replayed() {
			t.Errorf("a repeat after the end got %s", again)
		}
		m.wantExecutions(t, "running", 1)
	})

	t.Run("a reused key with another request receives 422", func(t *testing.T) {
		wantStatus(t, a.Send(t, charge("reused")), 200)
		other := charge("reused")
		other.Body = []byte(`{"amount":11}`)
		wantMeshError(t, b.Send(t, other), 422, "key_reused")
		query := charge("reused")
		query.Path += "?currency=eur"
		wantMeshError(t, c.Send(t, query), 422, "key_reused")
		m.wantExecutions(t, "reused", 1)
	})

	t.Run("a record belongs to service, method, path and key", func(t *testing.T) {
		wantStatus(t, a.Send(t, charge("scope")), 200)
		for i, r := range []harness.Request{
			{Path: "/payments/refund", Key: "scope", Body: charge("").Body},
			{Method: http.MethodPut, Path: "/payments/charge", Key: "scope", Body: charge("").Body},
		} {
			if resp := b.Send(t, r); resp.Status != 200 || resp.Replayed() {
				t.Errorf("request %d of its own got %s", i, resp)
			}
		}
		m.wantExecutions(t, "scope", 3)
	})

	t.Run("many clients at once cause one execution", func(t *testing.T) {
		m.ledger.Script("storm", harness.Behavior{Before: 100 * time.Millisecond})
		var mu sync.Mutex
		executed := 0
		var wg sync.WaitGroup
		for i := range 24 {
			wg.Go(func() {
				resp, err := m.Nodes[i%3].Try(t.Context(), charge("storm"))
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err != nil:
					t.Errorf("client %d: %v", i, err)
				case resp.Status == 200 && !resp.Replayed():
					executed++
				case resp.Status == 200, resp.Status == 409 && resp.MeshError() == "in_progress":
				default:
					t.Errorf("client %d got %s", i, resp)
				}
			})
		}
		wg.Wait()
		if executed != 1 {
			t.Errorf("%d clients received a first response", executed)
		}
		m.wantExecutions(t, "storm", 1)
	})

	t.Run("an error response of the service is a completed request", func(t *testing.T) {
		m.ledger.Script("error", harness.Behavior{Status: 500})
		wantStatus(t, a.Send(t, charge("error")), 500)
		if again := b.Send(t, charge("error")); again.Status != 500 || !again.Replayed() {
			t.Errorf("a repeat got %s, want the saved 500", again)
		}
		m.wantExecutions(t, "error", 1)
	})

	t.Run("a keyed GET is protected too", func(t *testing.T) {
		get := harness.Request{Method: http.MethodGet, Path: "/payments/report", Key: "get"}
		wantStatus(t, a.Send(t, get), 200)
		if again := b.Send(t, get); !again.Replayed() {
			t.Errorf("a repeat got %s", again)
		}
		m.wantExecutions(t, "get", 1)
	})

	t.Run("a response over 1 MB is recorded without its body", func(t *testing.T) {
		m.ledger.Script("large", harness.Behavior{Status: 202, Size: mebibyte})
		if first := a.Send(t, charge("large")); first.Status != 202 || len(first.Body) <= mebibyte {
			t.Errorf("the first answer has status %d and %d bytes", first.Status, len(first.Body))
		}
		again := b.Send(t, charge("large"))
		if again.Status != 202 || !again.Replayed() || again.Header.Get(harness.HeaderOmitted) != "true" || len(again.Body) != 0 {
			t.Errorf("a repeat got %s with %d bytes and headers %v", again, len(again.Body), again.Header)
		}
		m.wantExecutions(t, "large", 1)

		m.ledger.Script("fits", harness.Behavior{Size: mebibyte - 1000})
		first := a.Send(t, charge("fits"))
		if again := b.Send(t, charge("fits")); string(again.Body) != string(first.Body) || again.Header.Get(harness.HeaderOmitted) != "" {
			t.Errorf("a response just under 1 MB was not replayed whole: %d of %d bytes", len(again.Body), len(first.Body))
		}
	})

	t.Run("a request body over the limit is refused", func(t *testing.T) {
		big := charge("big-body")
		big.Body = make([]byte, mebibyte+1)
		wantMeshError(t, a.Send(t, big), 413, "body_too_large")
		m.wantExecutions(t, "big-body", 0)
	})

	t.Run("a timeout leaves the outcome unknown", func(t *testing.T) {
		m.ledger.Script("timeout", harness.Behavior{Before: 5 * time.Second})
		wantMeshError(t, a.Send(t, charge("timeout")), 504, "outcome_unknown")
		wantMeshError(t, b.Send(t, charge("timeout")), 409, "outcome_unknown")
	})

	t.Run("a client that disconnects does not stop its request", func(t *testing.T) {
		m.ledger.Script("gone", harness.Behavior{Before: time.Second})
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		if resp, err := a.Try(ctx, charge("gone")); err == nil {
			t.Fatalf("got an answer too early: %s", resp)
		}
		waitReplay(t, b, charge("gone"))
		m.wantExecutions(t, "gone", 1)
	})

	// Go's HTTP transport resends a request that has an Idempotency-Key when a
	// kept-alive connection breaks. The mesh must not let that happen.
	t.Run("a broken kept-alive connection does not repeat the request", func(t *testing.T) {
		for i, body := range [][]byte{nil, []byte(`{"amount":10}`)} {
			for j, n := range m.Nodes {
				for range 6 { // every connection is warm
					wantStatus(t, n.Send(t, unkeyed("POST", "warm")), 200)
				}
				key := fmt.Sprintf("warm-%d-%d", i, j)
				m.ledger.Script(key, harness.Behavior{Fault: harness.DropAfterActing})
				wantMeshError(t, n.Send(t, harness.Request{Path: "/payments/charge", Key: key, Body: body}), 502, "outcome_unknown")
				if got := m.ledger.Arrivals(key); got != 1 {
					t.Errorf("a keyed request with a body of %d bytes was sent %d times", len(body), got)
				}
			}
		}
	})

	t.Run("requests without a key are not protected", func(t *testing.T) {
		for range 2 {
			wantStatus(t, a.Send(t, unkeyed("POST", "plain")), 200)
		}
		m.wantExecutions(t, "tag:plain", 2)
	})

	t.Run("a rule can demand a key", func(t *testing.T) {
		m.putRule(t, core.Rule{Method: "POST", Path: "/payments/strict/*", IdempotencyKey: core.KeyRequired})
		strict := harness.Request{Path: "/payments/strict/charge?tag=strict"}
		for _, n := range m.Nodes {
			wantMeshError(t, n.Send(t, strict), 400, "key_required")
		}
		m.wantExecutions(t, "tag:strict", 0)
		strict.Key = "strict"
		wantStatus(t, a.Send(t, strict), 200)
	})

	t.Run("the counts are shown, the keys are not", func(t *testing.T) {
		got, err := c.API.Idempotency(t.Context())
		must(t, err)
		if got.Counts[core.RecordCompleted] == 0 || got.Counts[core.RecordUnknown] == 0 {
			t.Errorf("counts %v, want completed and unknown records", got.Counts)
		}
		for _, r := range got.Open {
			if len([]rune(r.Key)) > 5 {
				t.Errorf("an open record shows the key %q", r.Key)
			}
		}
	})
}

func openRecord(t *testing.T, n *harness.Node, maskedKey string, ready func(harness.OpenRecord) bool) harness.OpenRecord {
	t.Helper()
	var found harness.OpenRecord
	harness.Eventually(t, harness.Patience, "the record "+maskedKey+" is listed as open", func() error {
		got, err := n.API.Idempotency(t.Context())
		if err != nil {
			return err
		}
		for _, r := range got.Open {
			if r.Key == maskedKey && r.State == core.RecordUnknown && ready(r) {
				found = r
				return nil
			}
		}
		return fmt.Errorf("open records: %+v", got.Open)
	})
	return found
}

// F11 and the hook table.
func TestF11Hooks(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.putRule(t, chargeRule())
	a, b := m.Nodes[0], m.Nodes[1]

	t.Run("completed: a crashed payment is resolved through its check endpoint", func(t *testing.T) {
		m.allCopies(func(s *harness.Service) {
			s.OnCrash(func(s *harness.Service) {
				time.AfterFunc(500*time.Millisecond, func() { _ = s.Start() })
			})
		})
		m.ledger.Script("crashed", harness.Behavior{Status: 201, Fault: harness.CrashAfterActing})
		wantMeshError(t, a.Send(t, charge("crashed")), 502, "outcome_unknown")
		again := waitReplay(t, b, charge("crashed"))
		if want := m.ledger.Executions("crashed")[0]; again.Status != 201 || again.Reply().ExecutionID != want.ID {
			t.Errorf("a repeat got %s, want the result %+v from the check hook", again, want)
		}
		m.wantExecutions(t, "crashed", 1)
		m.WaitRoutable(t, "payments", 3)
	})

	t.Run("not done: one retry with the same key is allowed", func(t *testing.T) {
		m.ledger.Script("dropped", harness.Behavior{Fault: harness.DropBeforeActing})
		wantMeshError(t, a.Send(t, charge("dropped")), 502, "outcome_unknown")
		harness.Eventually(t, harness.Patience, "the retry runs", func() error {
			resp, err := b.Try(t.Context(), charge("dropped"))
			return served(resp, err)
		})
		m.wantExecutions(t, "dropped", 1)
		if again := a.Send(t, charge("dropped")); !again.Replayed() {
			t.Errorf("a repeat of the retry got %s", again)
		}
	})

	t.Run("a timeout is resolved too", func(t *testing.T) {
		m.ledger.Script("slow", harness.Behavior{After: 8 * time.Second})
		wantMeshError(t, a.Send(t, charge("slow")), 504, "outcome_unknown")
		waitReplay(t, b, charge("slow"))
		m.wantExecutions(t, "slow", 1)
	})

	t.Run("a key with special characters reaches the hook unchanged", func(t *testing.T) {
		const key = "a b&key=c/%2F?#+"
		m.ledger.Script(key, harness.Behavior{Fault: harness.DropAfterActing})
		wantMeshError(t, a.Send(t, charge(key)), 502, "outcome_unknown")
		waitReplay(t, b, charge(key))
		m.wantExecutions(t, key, 1)
	})

	for i, tc := range []struct {
		name string
		mode harness.CheckMode
	}{
		{"unsure", harness.CheckUnsure},
		{"the hook fails", harness.CheckBroken},
		{"the hook breaks its contract", harness.CheckGarbage},
	} {
		t.Run(tc.name+": the outcome stays unknown and notify is called", func(t *testing.T) {
			m.allCopies(func(s *harness.Service) { s.SetCheck(tc.mode) })
			defer m.allCopies(func(s *harness.Service) { s.SetCheck(harness.CheckTruthful) })
			key, term := fmt.Sprintf("n%d-unsure", i), status(t, a).Term
			m.ledger.Script(key, harness.Behavior{Fault: harness.DropAfterActing})
			wantMeshError(t, a.Send(t, charge(key)), 502, "outcome_unknown")
			harness.Eventually(t, harness.Patience, "the notify hook is called", func() error {
				if len(m.alerts(key)) == 0 {
					return fmt.Errorf("no alert after %d checks", len(m.ledger.Checks(key)))
				}
				return nil
			})
			alert := m.alerts(key)[0]
			if alert.Service != "payments" || alert.Method != http.MethodPost || alert.Path != "/charge" || alert.Reason == "" || alert.Since == "" {
				t.Errorf("incomplete notification: %+v", alert)
			}
			checks := m.ledger.Checks(key)
			if tc.mode == harness.CheckUnsure { // a failing GET may be sent to a second copy as well
				// A new leader starts to count again.
				if len(checks) < 5 || (len(checks) > 5 && status(t, a).Term == term) {
					t.Fatalf("the check hook was called %d times, want 5", len(checks))
				}
				if first, last := checks[1].Sub(checks[0]), checks[4].Sub(checks[3]); last <= first {
					t.Errorf("the delays do not grow: first %s, last %s", first, last)
				}
			}
			wantMeshError(t, b.Send(t, charge(key)), 409, "outcome_unknown")
			m.wantExecutions(t, key, 1)
			if got := m.ledger.Arrivals(key); got != 1 {
				t.Errorf("the request was sent %d times", got)
			}
		})
	}

	t.Run("an operator settles what the hooks could not", func(t *testing.T) {
		settled := func(r harness.OpenRecord) bool { return r.HookPhase == core.HookFinished }
		completed := openRecord(t, b, "n0-u…", settled)
		saved := json.RawMessage(`{"id":"p1"}`)
		must(t, b.API.ResolveCompleted(t.Context(), completed.AttemptID, 201, saved))
		if again := waitReplay(t, a, charge("n0-unsure")); again.Status != 201 || string(again.Body) != string(saved) {
			t.Errorf("a repeat got %s, want the response given by the operator", again)
		}
		err := b.API.ResolveCompleted(t.Context(), completed.AttemptID, 201, saved)
		if e := harness.AsAPIError(err); e == nil || e.Status != 409 {
			t.Errorf("settling twice must fail with 409, got %v", err)
		}

		m.ledger.Script("oper-ator", harness.Behavior{Fault: harness.DropBeforeActing})
		m.allCopies(func(s *harness.Service) { s.SetCheck(harness.CheckUnsure) })
		defer m.allCopies(func(s *harness.Service) { s.SetCheck(harness.CheckTruthful) })
		wantMeshError(t, a.Send(t, charge("oper-ator")), 502, "outcome_unknown")
		must(t, b.API.ResolveNotDone(t.Context(), openRecord(t, b, "oper…", settled).AttemptID))
		harness.Eventually(t, harness.Patience, "the retry runs", func() error {
			if resp := a.Send(t, charge("oper-ator")); resp.Status != 200 {
				return fmt.Errorf("got %s", resp)
			}
			return nil
		})
		m.wantExecutions(t, "oper-ator", 1)
	})

	t.Run("a hook outside the mesh must be allowed in the config", func(t *testing.T) {
		r := chargeRule()
		r.Path = "/payments/external"
		r.Notify = &core.Hook{Method: "POST", Target: "http://192.0.2.1/alert"}
		if e := harness.AsAPIError(a.API.PutRule(t.Context(), r)); e == nil || e.Status != 400 {
			t.Errorf("a hook to a host that is not listed must be refused with 400, got %v", e)
		}
	})
}

// "Node or service fails before the result is saved": the node that runs the
// request dies, or the node of the copy does.
func TestNodeFailsDuringRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		restart bool
	}{
		{"owner killed", false},
		{"owner restarted", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := newMesh(t, meshOptions{copyOn: []int{0}})
			m.putRule(t, chargeRule())
			owner, other := m.Nodes[2], m.Nodes[1]
			m.ledger.Script("k", harness.Behavior{Before: 700 * time.Millisecond})
			first := async(t, owner, charge("k"))
			waitArrival(t, m.ledger, "k")
			must(t, owner.Kill())
			if got := <-first; got.err == nil {
				t.Errorf("a killed node answered %s", got.resp)
			}
			if tc.restart {
				owner.Restart(t)
			}
			// Either the service acted, and the hook finds its result, or it was
			// fenced, and the repeat is the first to act.
			harness.Eventually(t, harness.Patience, "a repeat is answered", func() error {
				resp, err := other.Try(t.Context(), charge("k"))
				return served(resp, err)
			})
			m.wantExecutions(t, "k", 1)
		})
	}

	t.Run("node of the copy killed", func(t *testing.T) {
		t.Parallel()
		m := newMesh(t, meshOptions{copyOn: []int{1, 2}})
		m.putRule(t, chargeRule())
		m.payments[0].SetHealthy(false) // the request must go to node 3
		m.WaitRoutable(t, "payments", 1)
		m.ledger.Script("k", harness.Behavior{Before: 700 * time.Millisecond})
		first := async(t, m.Nodes[0], charge("k"))
		waitArrival(t, m.ledger, "k")
		m.payments[0].SetHealthy(true) // answers the check hook later
		must(t, m.Nodes[2].Kill())
		got := <-first
		must(t, got.err)
		if got.resp.MeshError() != "outcome_unknown" || (got.resp.Status != 502 && got.resp.Status != 504) {
			t.Errorf("got %s, want 502 or 504 with outcome_unknown", got.resp)
		}
		harness.Eventually(t, harness.Patience, "a repeat is answered", func() error {
			resp, err := m.Nodes[1].Try(t.Context(), charge("k"))
			return served(resp, err)
		})
		m.wantExecutions(t, "k", 1)
	})
}
