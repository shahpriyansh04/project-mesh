package idempotency

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	checkHook  = "GET /payments/status?key={key}"
	notifyHook = "POST /alerts/unknown"
)

// begin records an attempt a1 of owner without running it.
func (c *cluster) begin(owner core.NodeID, session string) core.RecordKey {
	c.t.Helper()
	key := core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "k1"}
	_, err := c.client(owner).Begin(context.Background(), state.BeginParams{
		Key: key, Fingerprint: fingerprint([]byte("b"), ""), AttemptID: "a1", OwnerNode: owner, OwnerSession: session,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return key
}

func (c *cluster) beginUnknown() core.RecordKey {
	c.t.Helper()
	key := c.begin("n2", "s1")
	if err := c.client("n2").MarkUnknown(context.Background(), key, "a1", "timeout"); err != nil {
		c.t.Fatal(err)
	}
	return key
}

// hooks answers check hooks with the replies in turn, repeating the last one,
// and notify hooks with status 200.
type hooks struct {
	mu       sync.Mutex
	replies  []string
	checks   []time.Time
	notified []string
	running  int
	overlap  bool
	delay    time.Duration
}

func (h *hooks) dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, error) {
	if req.Service == "alerts" {
		body, err := io.ReadAll(req.Request.Body)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.notified = append(h.notified, string(body))
		return response(200, ""), err
	}
	h.mu.Lock()
	reply := h.replies[min(len(h.checks), len(h.replies)-1)]
	h.checks = append(h.checks, time.Now())
	h.running++
	h.overlap = h.overlap || h.running > 1
	h.mu.Unlock()
	defer func() { h.mu.Lock(); h.running--; h.mu.Unlock() }()
	if !sleep(ctx, h.delay+1) {
		return nil, ctx.Err()
	}
	if reply == "fail" {
		return nil, errors.New("connection lost")
	}
	if status, ok := strings.CutPrefix(reply, "status "); ok {
		var code int
		_, err := fmt.Sscan(status, &code)
		return response(code, `{"outcome":"not_done"}`), err
	}
	return response(200, reply), nil
}

// The PRD's hook table, including every malformed reply.
func TestCheckReplies(t *testing.T) {
	const ok = `{"outcome":"completed","response":{"status_code":201,"content_type":"application/json","body":{"id": "p1"}}}`
	tests := []struct {
		name    string
		replies []string
		checks  int
		state   core.RecordState
		body    string
		notDone bool
	}{
		{"completed", []string{ok}, 1, core.RecordCompleted, `{"id": "p1"}`, false},
		{"text body", []string{`{"outcome":"completed","response":{"status_code":404,"content_type":"text/plain","body":"no"}}`}, 1, core.RecordCompleted, "no", false},
		{"no body", []string{`{"outcome":"completed","response":{"status_code":204}}`}, 1, core.RecordCompleted, "", false},
		{"not done", []string{`{"outcome":"not_done"}`}, 1, core.RecordUnknown, "", true},
		{"unsure, then completed", []string{`{"outcome":"unsure"}`, "fail", ok}, 3, core.RecordCompleted, `{"id": "p1"}`, false},
		{"always unsure", []string{`{"outcome":"unsure"}`}, 5, core.RecordUnknown, "", false},
		{"always failing", []string{"fail"}, 5, core.RecordUnknown, "", false},
		{"not 200", []string{"status 202"}, 5, core.RecordUnknown, "", false},
		{"redirect", []string{"status 302"}, 5, core.RecordUnknown, "", false},
		{"no JSON", []string{"not_done"}, 5, core.RecordUnknown, "", false},
		{"trailing data", []string{`{"outcome":"not_done"} x`}, 5, core.RecordUnknown, "", false},
		{"other outcome", []string{`{"outcome":"NOT_DONE"}`}, 5, core.RecordUnknown, "", false},
		{"no outcome", []string{`{}`}, 5, core.RecordUnknown, "", false},
		{"no response", []string{`{"outcome":"completed"}`}, 5, core.RecordUnknown, "", false},
		{"contradiction", []string{`{"outcome":"not_done","response":{"status_code":200}}`}, 5, core.RecordUnknown, "", false},
		{"bad status", []string{`{"outcome":"completed","response":{"status_code":199}}`}, 5, core.RecordUnknown, "", false},
		{"status too high", []string{`{"outcome":"completed","response":{"status_code":600}}`}, 5, core.RecordUnknown, "", false},
		{"bad content type", []string{`{"outcome":"completed","response":{"status_code":200,"content_type":";"}}`}, 5, core.RecordUnknown, "", false},
		{"object as text", []string{`{"outcome":"completed","response":{"status_code":200,"content_type":"text/plain","body":{}}}`}, 5, core.RecordUnknown, "", false},
		{"endless", []string{`{"outcome":"not_done"}` + strings.Repeat(" ", 100<<10)}, 5, core.RecordUnknown, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				h := &hooks{replies: tt.replies}
				c.dispatch = h.dispatch
				c.rule(checkHook, notifyHook)
				c.lead("n1", nil)
				pass(time.Second)
				c.beginUnknown()
				pass(3 * time.Minute)
				rec := c.wantState(tt.state)
				if rec.RetryAllowed != tt.notDone || len(h.checks) != tt.checks {
					t.Errorf("retry allowed %v after %d checks, want %v after %d", rec.RetryAllowed, len(h.checks), tt.notDone, tt.checks)
				}
				wantNotified := 0
				if tt.state == core.RecordUnknown {
					if rec.HookPhase != core.HookFinished {
						t.Errorf("phase %s", rec.HookPhase)
					}
					if !tt.notDone {
						wantNotified = 1
					}
				} else if string(rec.Response.Body) != tt.body {
					t.Errorf("body %q, want %q", rec.Response.Body, tt.body)
				}
				if len(h.notified) != wantNotified {
					t.Errorf("notified %d times, want %d", len(h.notified), wantNotified)
				}
			})
		})
	}
}

// The first check waits until the attempt can no longer start.
func TestCheckStartsInTimeAndSlowsDown(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		h := &hooks{replies: []string{"fail"}}
		c.dispatch = h.dispatch
		c.rule(checkHook, "")
		c.lead("n1", nil)
		pass(time.Second)
		start := time.Now()
		c.beginUnknown()
		pass(time.Minute)
		if len(h.checks) != 5 {
			t.Fatalf("%d checks, want 5", len(h.checks))
		}
		if d := h.checks[0].Sub(start); d < orphanGrace || d > orphanGrace+3*tick {
			t.Errorf("first check after %v", d)
		}
		for i, limit := 1, time.Second; i < 5; i, limit = i+1, 2*limit {
			if d := h.checks[i].Sub(h.checks[i-1]); d < limit/2 || d > limit+3*tick {
				t.Errorf("delay %d is %v, want between %v and %v", i, d, limit/2, limit)
			}
		}
	})
}

func TestNotify(t *testing.T) {
	tests := []struct {
		name          string
		check, notify string
		failures      int // of the notify hook
		wantNotify    int
	}{
		{"no hooks", "", "", 0, 0},
		{"no check goes straight to notify", "", notifyHook, 0, 1},
		{"check without notify", checkHook, "", 0, 0},
		{"notify is retried", "", notifyHook, 3, 4},
		{"notify gives up", "", notifyHook, 99, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				h := &hooks{replies: []string{`{"outcome":"unsure"}`}}
				c.dispatch = func(ctx context.Context, req core.DispatchRequest) (*http.Response, error) {
					resp, err := h.dispatch(ctx, req)
					if req.Service == "alerts" && len(h.notified) <= tt.failures {
						resp = response(500, "")
					}
					return resp, err
				}
				if tt.check+tt.notify != "" {
					c.rule(tt.check, tt.notify)
				}
				c.lead("n1", nil)
				c.beginUnknown()
				pass(3 * time.Minute)
				if rec := c.wantState(core.RecordUnknown); rec.HookPhase != core.HookFinished || rec.RetryAllowed {
					t.Errorf("phase %s, retry allowed %v", rec.HookPhase, rec.RetryAllowed)
				}
				if len(h.notified) != tt.wantNotify {
					t.Fatalf("notified %d times, want %d", len(h.notified), tt.wantNotify)
				}
				for _, body := range h.notified {
					for _, want := range []string{`"service":"payments"`, `"method":"POST"`, `"path":"/charge"`, `"key":"k1"`, `"reason":"timeout"`, `"since":"`} {
						if !strings.Contains(body, want) {
							t.Errorf("notification %s lacks %s", body, want)
						}
					}
				}
			})
		})
	}
}

func TestOrphans(t *testing.T) {
	const tooOld = 2*testTimeout + 30*time.Second
	tests := []struct {
		name   string
		change func(c *cluster) // after 1 s
		after  time.Duration    // when the record becomes unknown, after change; 0 for never
		reason string
	}{
		{"owner alive", func(*cluster) {}, tooOld - time.Second, reasonTooOld},
		{"owner suspected", func(c *cluster) { c.setMember("n2", core.Suspected, "s1") }, tooOld - time.Second, reasonTooOld},
		{"owner dead", func(c *cluster) { c.setMember("n2", core.Dead, "s1") }, orphanGrace, reasonDead},
		{"owner never seen", func(c *cluster) { c.set(func() { delete(c.members, "n2") }) }, orphanGrace, reasonDead},
		{"owner restarted", func(c *cluster) { c.setMember("n2", core.Alive, "s2") }, orphanGrace, reasonRestarted},
		{"owner without session", func(c *cluster) { c.setMember("n2", core.Alive, "") }, tooOld - time.Second, reasonTooOld},
		{"owner dead for a moment", func(c *cluster) {
			c.setMember("n2", core.Dead, "s1")
			time.AfterFunc(orphanGrace-time.Second, func() { c.setMember("n2", core.Alive, "s1") })
		}, tooOld - time.Second, reasonTooOld},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				c.lead("n1", nil)
				c.begin("n2", "s1")
				pass(time.Second)
				tt.change(c)
				pass(tt.after - 2*tick)
				c.wantState(core.RecordInProgress)
				pass(6 * tick)
				if rec := c.wantState(core.RecordUnknown); rec.Reason != tt.reason {
					t.Errorf("reason %q, want %q", rec.Reason, tt.reason)
				}
			})
		})
	}
	t.Run("own earlier session", func(t *testing.T) {
		bubble(t, func(_ *testing.T, c *cluster) {
			c.begin("n1", "s0")
			c.lead("n1", nil)
			pass(time.Second)
			c.wantState(core.RecordUnknown)
		})
	})
	t.Run("dead before the record appeared", func(t *testing.T) {
		bubble(t, func(_ *testing.T, c *cluster) {
			c.setMember("n2", core.Dead, "s1")
			c.lead("n1", nil)
			pass(time.Minute)
			c.begin("n2", "s1")
			pass(beginWindow)
			c.wantState(core.RecordInProgress) // the owner may still send it
			pass(2 * time.Second)
			c.wantState(core.RecordUnknown)
		})
	})
}

// Clocks of other machines must not make a running attempt look old.
func TestAgeIgnoresTheOwnersClock(t *testing.T) {
	bubble(t, func(_ *testing.T, c *cluster) {
		c.lead("n1", nil)
		wrong := state.NewClient(node{c: c, id: "n2"}, func() time.Time { return time.Now().Add(-24 * time.Hour) })
		_, err := wrong.Begin(context.Background(), state.BeginParams{
			Key:         core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "k1"},
			Fingerprint: "f", AttemptID: "a1", OwnerNode: "n2", OwnerSession: "s1",
		})
		if err != nil {
			c.t.Fatal(err)
		}
		pass(testTimeout)
		c.wantState(core.RecordInProgress)
	})
}

func TestLateResultAfterOwnerWasGivenUp(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		h := &hooks{replies: []string{`{"outcome":"unsure"}`}}
		c.dispatch = func(ctx context.Context, req core.DispatchRequest) (*http.Response, error) {
			if req.Request.Method == http.MethodPost && req.Service == "payments" {
				time.Sleep(8 * time.Second)
				return response(201, "late"), nil
			}
			return h.dispatch(ctx, req)
		}
		c.rule(checkHook, "")
		c.lead("n1", nil)
		p1, p2 := c.protector("n1", "s1"), c.protector("n2", "s1")
		c.setMember("n2", core.Dead, "s1")
		var wg sync.WaitGroup
		wg.Go(func() { send(p2, charge("b")) })
		pass(6 * time.Second)
		c.wantState(core.RecordUnknown)
		wg.Wait()
		w, res := send(p1, charge("b"))
		if w.Body.String() != "late" || !res.Replay {
			t.Errorf("repeat got %q, %+v", w.Body, res)
		}
	})
}

func TestLeadershipChangeDuringHooks(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		h := &hooks{replies: []string{`{"outcome":"unsure"}`, `{"outcome":"not_done"}`}, delay: 3 * time.Second}
		c.dispatch = h.dispatch
		c.rule(checkHook, notifyHook)
		c.lead("n1", nil)
		c.beginUnknown()
		pass(orphanGrace + time.Second)
		if h.running != 1 {
			t.Fatalf("%d checks running, want 1", h.running)
		}
		c.elect("n9") // nobody runs a resolver there
		pass(2 * tick)
		if h.running != 0 {
			t.Error("the check goes on after leadership was lost")
		}
		pass(time.Minute)
		if len(h.checks) != 1 {
			t.Errorf("%d checks without leadership, want the first only", len(h.checks))
		}
		c.lead("n2", nil)
		pass(time.Minute)
		if rec := c.wantState(core.RecordUnknown); !rec.RetryAllowed || h.overlap || len(h.notified) != 0 {
			t.Errorf("retry allowed %v, overlap %v, notified %d", rec.RetryAllowed, h.overlap, len(h.notified))
		}
	})
}

func TestLeaderWaitsForBarrier(t *testing.T) {
	bubble(t, func(_ *testing.T, c *cluster) {
		c.barrier = core.ErrNoLeader
		c.begin("n1", "s0")
		c.lead("n1", nil)
		pass(time.Minute)
		c.wantState(core.RecordInProgress)
		c.set(func() { c.barrier = nil })
		pass(time.Second)
		c.wantState(core.RecordUnknown)
	})
}

// A verdict that cannot be saved at first is kept, not asked for again.
func TestVerdictSurvivesFailedProposals(t *testing.T) {
	for _, kind := range []faultKind{noLeader, lost, applied, late, refuse} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				h := &hooks{replies: []string{`{"outcome":"not_done"}`}}
				c.dispatch = h.dispatch
				c.rule(checkHook, notifyHook)
				c.setFault(failOp("resolve_record", fault{kind, time.Second}))
				c.lead("n1", nil)
				c.beginUnknown()
				pass(10 * time.Second)
				c.setFault(failOp("", fault{}))
				pass(10 * time.Second)
				if rec := c.wantState(core.RecordUnknown); !rec.RetryAllowed || len(h.checks) != 1 {
					t.Errorf("retry allowed %v after %d checks, want true after 1", rec.RetryAllowed, len(h.checks))
				}
			})
		})
	}
}

func TestManyRecordsAreCheckedInParallelButOnceEach(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		var mu sync.Mutex
		running, most, runs := map[string]int{}, 0, 0
		c.dispatch = func(_ context.Context, req core.DispatchRequest) (*http.Response, error) {
			id := req.Request.URL.RawQuery
			mu.Lock()
			running[id]++
			if running[id] > 1 {
				t.Errorf("two checks of %s at once", id)
			}
			runs++
			most = max(most, len(running))
			mu.Unlock()
			time.Sleep(time.Second)
			mu.Lock()
			defer mu.Unlock()
			delete(running, id)
			return response(200, `{"outcome":"not_done"}`), nil
		}
		c.rule(checkHook, "")
		cl := c.client("n2")
		for i := range 40 {
			key := core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: fmt.Sprint("k", i)}
			_, err := cl.Begin(context.Background(), state.BeginParams{
				Key: key, Fingerprint: "f", AttemptID: fmt.Sprint("a", i), OwnerNode: "n2", OwnerSession: "s1",
			})
			if err = errors.Join(err, cl.MarkUnknown(context.Background(), key, fmt.Sprint("a", i), "x")); err != nil {
				t.Fatal(err)
			}
		}
		c.lead("n1", nil)
		pass(10 * time.Second)
		if runs != 40 || most != hookSlots {
			t.Errorf("%d checks, at most %d at once; want 40 and %d", runs, most, hookSlots)
		}
	})
}

func TestPurge(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		purges := func() int {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.proposed["purge_completed"]
		}
		send(c.protector("n1", "s1"), charge("b"))
		pass(23*time.Hour + 30*time.Minute)
		c.lead("n1", nil)
		pass(29 * time.Minute)
		if c.wantState(core.RecordCompleted); purges() != 0 {
			t.Errorf("%d purges with nothing to purge", purges())
		}
		pass(3 * time.Minute)
		if _, ok := c.record(); ok || purges() != 1 {
			t.Errorf("record present %v after %d purges", ok, purges())
		}
	})
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAbsoluteHooks(t *testing.T) {
	tests := []struct {
		name, hook string
		calls      []string
	}{
		{"allowed", "GET https://hooks.example/status?key={key}", []string{"https://hooks.example/status?key=k1"}},
		{"allowed host with port", "GET http://hooks.example:81/{key}", []string{"http://hooks.example:81/k1"}},
		{"other host", "GET https://evil.example/status", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				var calls []string
				c.rule(tt.hook, "")
				c.lead("n1", transportFunc(func(r *http.Request) (*http.Response, error) {
					calls = append(calls, r.URL.String())
					resp := response(302, `{"outcome":"not_done"}`)
					resp.Header.Set("Location", "https://evil.example/")
					return resp, nil
				}))
				c.beginUnknown()
				pass(time.Minute)
				if rec := c.wantState(core.RecordUnknown); rec.RetryAllowed || rec.HookPhase != core.HookFinished {
					t.Errorf("a redirect or a forbidden host settled the record: %+v", rec)
				}
				if tt.calls == nil && len(calls) != 0 || tt.calls != nil && (len(calls) != 5 || calls[0] != tt.calls[0] || calls[4] != tt.calls[0]) {
					t.Errorf("calls %v, want 5 of %v", calls, tt.calls)
				}
			})
		})
	}
}

func TestExpand(t *testing.T) {
	const key = "a/../b?c&d=#%"
	tests := []struct{ target, key, want string }{
		{"/p/status?key={key}&x=1", key, "/p/status?key=" + url.QueryEscape(key) + "&x=1"},
		{"/p/{key}/status", key, "/p/" + url.PathEscape(key) + "/status"},
		{"https://h/{key}?k={key}", "a b", "https://h/a%20b?k=a+b"},
		{"/p/{key}", "..", ""},
		{"/p?k={key}", "..", "/p?k=.."},
		{"/{key}/status", "users", ""},
		{"https://{key}/status", "h", ""},
		{"https://{key}.h:80", "h", ""},
		{"//evil/x", "k", ""},
	}
	for _, tt := range tests {
		u, err := expand(core.Hook{Method: "GET", Target: tt.target}, tt.key)
		if (err != nil) != (tt.want == "") || (err == nil && u.String() != tt.want) {
			t.Errorf("expand(%s, %s) = %v, %v; want %q", tt.target, tt.key, u, err, tt.want)
		}
	}
}

func TestResolveByOperator(t *testing.T) {
	ok := &core.SavedResponse{StatusCode: 201, Body: []byte("ok")}
	tests := []struct {
		name    string
		prepare func(c *cluster)
		attempt string
		outcome string
		resp    *core.SavedResponse
		want    error
		state   core.RecordState
	}{
		{"completed", func(c *cluster) { c.beginUnknown() }, "a1", OutcomeCompleted, ok, nil, core.RecordCompleted},
		{"not done", func(c *cluster) { c.beginUnknown() }, "a1", OutcomeNotDone, nil, nil, core.RecordUnknown},
		{"in progress", func(c *cluster) { c.begin("n2", "s1") }, "a1", OutcomeNotDone, nil, core.ErrConflict, core.RecordInProgress},
		{"already completed", func(c *cluster) {
			c.beginUnknown()
			if err := c.resolver("n1", nil).Resolve(c.t.Context(), "a1", OutcomeCompleted, ok); err != nil {
				c.t.Fatal(err)
			}
		}, "a1", OutcomeCompleted, ok, core.ErrConflict, core.RecordCompleted},
		{"other attempt", func(c *cluster) { c.beginUnknown() }, "a2", OutcomeNotDone, nil, core.ErrNotFound, core.RecordUnknown},
		{"no response", func(c *cluster) { c.beginUnknown() }, "a1", OutcomeCompleted, nil, core.ErrInvalid, core.RecordUnknown},
		{"bad status", func(c *cluster) { c.beginUnknown() }, "a1", OutcomeCompleted, &core.SavedResponse{}, core.ErrInvalid, core.RecordUnknown},
		{"response for not done", func(c *cluster) { c.beginUnknown() }, "a1", OutcomeNotDone, ok, core.ErrInvalid, core.RecordUnknown},
		{"other outcome", func(c *cluster) { c.beginUnknown() }, "a1", outcomeUnsure, nil, core.ErrInvalid, core.RecordUnknown},
		{"no majority", func(c *cluster) { c.beginUnknown(); c.barrier = core.ErrNoLeader }, "a1", OutcomeNotDone, nil, core.ErrNoLeader, core.RecordUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newCluster(t)
			tt.prepare(c)
			err := c.resolver("n1", nil).Resolve(t.Context(), tt.attempt, tt.outcome, tt.resp)
			if !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
			if rec := c.wantState(tt.state); rec.RetryAllowed != (tt.name == "not done") {
				t.Errorf("retry allowed = %v", rec.RetryAllowed)
			}
		})
	}
}

func TestRunStopsWithContext(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		h := &hooks{replies: []string{`{"outcome":"unsure"}`}, delay: time.Hour}
		c.dispatch = h.dispatch
		c.rule(checkHook, "")
		c.beginUnknown()
		c.elect("n1")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() { done <- c.resolver("n1", nil).Run(ctx) }()
		pass(time.Second)
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil || h.running != 0 {
				t.Errorf("Run = %v, %d checks running", err, h.running)
			}
		default:
			t.Error("Run goes on after its context ended")
			<-done
		}
	})
}

// A call that may take ten minutes is not given up after the usual time.
func TestTooOldFollowsTheRecord(t *testing.T) {
	for _, limit := range []time.Duration{time.Second, 10 * time.Minute} {
		bubble(t, func(t *testing.T, c *cluster) {
			c.lead("n1", nil)
			_, err := c.client("n2").Begin(context.Background(), state.BeginParams{
				Key:         core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "k1"},
				Fingerprint: "f", AttemptID: "a1", OwnerNode: "n2", OwnerSession: "s1", TimeoutMS: limit.Milliseconds(),
			})
			if err != nil {
				t.Fatal(err)
			}
			pass(2*limit + 30*time.Second - tick)
			c.wantState(core.RecordInProgress)
			pass(4 * tick)
			if rec := c.wantState(core.RecordUnknown); rec.Reason != reasonTooOld {
				t.Errorf("reason %q", rec.Reason)
			}
		})
	}
}

func (c *cluster) repeatableRule() {
	c.t.Helper()
	check, err := core.ParseHook(checkHook)
	if err != nil {
		c.t.Fatal(err)
	}
	err = c.client("n1").PutRule(context.Background(), core.Rule{
		Method: "POST", Path: "/payments/charge", IdempotencyKey: core.KeyOptional, Repeatable: true,
		Check: check, Notify: &core.Hook{Method: "POST", Target: "/alerts/unknown"},
	})
	if err != nil {
		c.t.Fatal(err)
	}
}

func TestRepeatableAllowsARetryWithoutHooks(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.repeatableRule()
		c.lead("n1", nil)
		pass(time.Second)
		start := time.Now()
		c.dispatch = fails(errors.New("connection lost"))
		p := c.protector("n2", "s1")
		w, _ := send(p, charge("b"))
		wantAnswer(t, w, 502, codeOutcomeUnknown)

		pass(orphanGrace - tick - time.Since(start))
		if c.wantState(core.RecordUnknown).RetryAllowed {
			t.Error("a retry is allowed before a check hook would be called")
		}
		w, _ = send(p, charge("b"))
		wantAnswer(t, w, 409, codeOutcomeUnknown)
		pass(4 * tick)
		if !c.wantState(core.RecordUnknown).RetryAllowed {
			t.Fatal("no retry is allowed")
		}
		c.set(func() {
			c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) { return response(201, "done"), nil }
		})
		w, _ = send(p, charge("b"))
		wantAnswer(t, w, 201, "")
		pass(time.Minute)
		c.wantState(core.RecordCompleted)
		if want := []string{"POST payments /charge", "POST payments /charge"}; !slices.Equal(c.sent, want) {
			t.Errorf("sent %v, want %v and no hook", c.sent, want)
		}
	})
}

// A leader that was elected just now does not know how old an attempt is, so it
// waits until the attempt can no longer start.
func TestRepeatableWaitsUntilTheAttemptCannotStart(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.repeatableRule()
		c.beginUnknown()
		pass(time.Hour)
		c.lead("n1", nil) // knows nothing about how long the record exists
		pass(orphanGrace - 2*tick)
		if c.wantState(core.RecordUnknown).RetryAllowed {
			t.Error("a new leader allowed the retry at once")
		}
		pass(5 * tick)
		if !c.wantState(core.RecordUnknown).RetryAllowed {
			t.Error("no retry is allowed")
		}
	})
	bubble(t, func(t *testing.T, c *cluster) {
		c.repeatableRule()
		c.setFault(failOp("resolve_record", fault{kind: noLeader}))
		c.lead("n1", nil)
		c.beginUnknown()
		pass(time.Minute)
		if c.wantState(core.RecordUnknown).RetryAllowed {
			t.Fatal("the fault did not work")
		}
		c.setFault(func(string) fault { return fault{} })
		pass(2 * saveBackoffMax)
		if !c.wantState(core.RecordUnknown).RetryAllowed || c.sentCount() != 0 {
			t.Errorf("no retry after a failed proposal, or %d hooks called", c.sentCount())
		}
	})
}

// A lost read of an agent must not wait for a person. A client's keyed GET must.
func TestLostReadOfATaskMayRunAgain(t *testing.T) {
	for _, tc := range []struct {
		method, key string
		retry       bool
	}{
		{"GET", core.StepKey("t1", 1), true},
		{"HEAD", core.StepKey("t1", 1), true},
		{"POST", core.StepKey("t1", 1), false},
		{"GET", "k1", false},
	} {
		t.Run(tc.method+" "+tc.key, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				c.lead("n1", nil)
				key := core.RecordKey{Service: "payments", Method: tc.method, Path: "/status", Key: tc.key}
				client := c.client("n2")
				if _, err := client.Begin(t.Context(), state.BeginParams{
					Key: key, AttemptID: "a1", OwnerNode: "n2", OwnerSession: "s1",
				}); err != nil {
					t.Fatal(err)
				}
				if err := client.MarkUnknown(t.Context(), key, "a1", "timeout"); err != nil {
					t.Fatal(err)
				}
				pass(time.Minute)
				open := c.store.OpenRecords()
				if len(open) != 1 || open[0].RetryAllowed != tc.retry {
					t.Errorf("records = %+v, want one with retry allowed = %v", open, tc.retry)
				}
			})
		})
	}
}
