package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

type taskFixture struct {
	t *testing.T
	s *Store
	c *Client
	*clock
}

func agentCopy(node core.NodeID, port int, spec core.AgentSpec) core.ServiceCopy {
	return core.ServiceCopy{
		ID: core.NewCopyID(node, "trip", "127.0.0.1", port), Service: "trip", NodeID: node,
		Address: "127.0.0.1", Port: port, HealthPath: "/health", Agent: spec,
	}
}

var testAgent = core.AgentSpec{Enabled: true, MaxSteps: 5, MaxRuntimeSeconds: 100}

// newTaskFixture has the agent trip on n1 and n2, the services model and
// bookings, and a rule that demands approval for bookings.
func newTaskFixture(t *testing.T, repeat bool) *taskFixture {
	s, c, clk := newFixture(repeat)
	f := &taskFixture{t, s, c, clk}
	for i, id := range []core.NodeID{"n1", "n2"} {
		must(t, c.UpsertNode(t.Context(), core.Node{ID: id, Name: string(id)}))
		must(t, c.PutCopy(t.Context(), agentCopy(id, 9000+i, testAgent)))
	}
	for i, name := range []string{"model", "bookings"} {
		must(t, c.PutCopy(t.Context(), core.ServiceCopy{
			ID: core.NewCopyID("n1", name, "127.0.0.1", 9100+i), Service: name, NodeID: "n1",
			Address: "127.0.0.1", Port: 9100 + i, HealthPath: "/health",
		}))
	}
	must(t, c.PutRule(t.Context(), core.Rule{
		Method: "POST", Path: "/bookings", IdempotencyKey: core.KeyRequired, Approval: core.ApprovalRequired,
	}))
	return f
}

func (f *taskFixture) create(limits core.TaskLimits) {
	f.t.Helper()
	_, err := f.c.CreateTask(f.t.Context(), "t1", "trip", json.RawMessage(`{"to":"<Rome>"}`), limits)
	must(f.t, err)
}

func (f *taskFixture) assign(turn uint64) {
	f.t.Helper()
	must(f.t, f.tryAssign(turn, "n1", "tok"))
}

func (f *taskFixture) tryAssign(turn uint64, node core.NodeID, token string) error {
	f.t.Helper()
	port := 9000
	if node == "n2" {
		port++
	}
	return f.c.AssignTask(f.t.Context(), Assignment{
		TaskID: "t1", Turn: turn, Copy: core.NewCopyID(node, "trip", "127.0.0.1", port), Node: node, Session: "s", Token: token,
	})
}

func call(service string) *core.StepRequest {
	return &core.StepRequest{Kind: core.StepCall, Service: service, Method: "POST", Path: "/"}
}

func (f *taskFixture) begin(turn uint64, n int, req *core.StepRequest) BeginStepResult {
	f.t.Helper()
	res, err := f.tryBegin(turn, n, req)
	must(f.t, err)
	return res
}

func (f *taskFixture) tryBegin(turn uint64, n int, req *core.StepRequest) (BeginStepResult, error) {
	st := StepStart{TaskID: "t1", Turn: turn, Number: n, Hash: req.Service + req.Path + req.Name, Request: req}
	if req.Kind == core.StepValue {
		st.Value = json.RawMessage(`null`)
	}
	return f.c.BeginStep(f.t.Context(), st)
}

func (f *taskFixture) finish(turn uint64, n int, body string, tokens int) FinishStepResult {
	f.t.Helper()
	res, err := f.c.FinishStep(f.t.Context(), "t1", turn, n, core.SavedResponse{StatusCode: 200, Body: []byte(body)}, tokens)
	must(f.t, err)
	return res
}

func (f *taskFixture) end(turn uint64, end TurnEnd) {
	f.t.Helper()
	must(f.t, f.c.EndTurn(f.t.Context(), "t1", turn, end))
}

func (f *taskFixture) want(state core.TaskState, reason string) core.Task {
	f.t.Helper()
	task, _, _ := f.s.Task("t1")
	if task.State != state || !strings.Contains(task.Reason, reason) {
		f.t.Fatalf("task is %s (%q), want %s (%q)", task.State, task.Reason, state, reason)
	}
	return task
}

func (f *taskFixture) lastStep() core.Step {
	st, _ := f.s.TaskStatus("t1")
	return st.Last
}

// both runs a test with every command applied once and twice.
func both(t *testing.T, test func(t *testing.T, f *taskFixture)) {
	for name, repeat := range map[string]bool{"once": false, "twice": true} {
		t.Run(name, func(t *testing.T) { test(t, newTaskFixture(t, repeat)) })
	}
}

func TestTaskRunsAndIsTakenOver(t *testing.T) {
	both(t, func(t *testing.T, f *taskFixture) {
		f.create(core.TaskLimits{})
		f.assign(1)
		if v := f.begin(1, 1, call("model")).Verdict; v != StepGo {
			t.Fatalf("new step: %s", v)
		}
		if v := f.finish(1, 1, "a", 7); v.Verdict != StepFinished || v.Earlier != nil {
			t.Fatalf("finish: %+v", v)
		}
		f.begin(1, 2, call("model"))
		f.end(1, TurnEnd{Outcome: TurnIncomplete})
		f.want(core.TaskQueued, "")
		must(t, f.tryAssign(2, "n2", "tok2"))

		// The old owner returns.
		if v := f.begin(1, 2, call("model")).Verdict; v != StepNotOwner {
			t.Errorf("begin by the old owner: %s", v)
		}
		if v := f.finish(1, 2, "late", 1).Verdict; v != StepNotOwner {
			t.Errorf("finish by the old owner: %s", v)
		}
		f.end(1, TurnEnd{Outcome: TurnCompleted, Result: json.RawMessage(`1`)})
		f.want(core.TaskRunning, "")

		res := f.begin(2, 1, call("model"))
		if res.Verdict != StepFinished || !res.Replayed || string(res.Step.Response.Body) != "a" {
			t.Errorf("replay: %+v", res)
		}
		if v := f.begin(2, 2, call("model")).Verdict; v != StepGo {
			t.Errorf("started step of the old owner: %s", v)
		}
		f.finish(2, 2, "b", 3)
		if again := f.finish(2, 2, "c", 3); again.Earlier == nil || string(again.Earlier.Response.Body) != "b" {
			t.Errorf("second finish: %+v", again)
		}
		f.end(2, TurnEnd{Outcome: TurnCompleted, Result: json.RawMessage(`{"ok":true}`)})
		task := f.want(core.TaskCompleted, "")
		if task.Tokens != 10 || task.Steps != 2 || string(task.Result) != `{"ok":true}` {
			t.Errorf("task = %+v", task)
		}
		if v := f.begin(2, 3, call("model")).Verdict; v != StepStopped {
			t.Errorf("step after the end: %s", v)
		}
	})
}

func TestCreateTask(t *testing.T) {
	f := newTaskFixture(t, false)
	lower := agentCopy("n2", 9001, core.AgentSpec{Enabled: true, MaxSteps: 9, MaxTokens: 50, MaxRuntimeSeconds: 10})
	must(t, f.c.PutCopy(t.Context(), lower))
	f.create(core.TaskLimits{MaxSteps: 3, MaxTokens: 80})
	if got := f.want(core.TaskQueued, "").Limits; got != (core.TaskLimits{MaxSteps: 3, MaxTokens: 50, MaxRuntimeSeconds: 10}) {
		t.Errorf("limits = %+v", got)
	}
	must(t, f.c.PutCopy(t.Context(), agentCopy("n2", 9001, testAgent))) // must not make the repeat differ
	input, limits := json.RawMessage(`{"to":"<Rome>"}`), core.TaskLimits{MaxSteps: 3, MaxTokens: 80}
	res, err := f.c.CreateTask(t.Context(), "t1", "trip", input, limits)
	if err != nil || res.Created || res.Task.ID != "t1" {
		t.Errorf("repeat = %+v, %v", res, err)
	}
	for name, tt := range map[string]struct {
		id, agent, input string
		limits           core.TaskLimits
		want             error
	}{
		"other input":  {"t1", "trip", `1`, limits, core.ErrConflict},
		"other limits": {"t1", "trip", string(input), core.TaskLimits{}, core.ErrConflict},
		"other agent":  {"t1", "model", string(input), limits, core.ErrConflict},
		"no agent":     {"t2", "model", `1`, limits, core.ErrUnknownService},
		"no service":   {"t2", "nope", `1`, limits, core.ErrUnknownService},
		"negative":     {"t2", "trip", `1`, core.TaskLimits{MaxSteps: -1}, core.ErrInvalid},
		"too large":    {"t2", "trip", `"` + strings.Repeat("x", core.MaxStepResult) + `"`, limits, core.ErrInvalid},
	} {
		if _, err := f.c.CreateTask(t.Context(), tt.id, tt.agent, json.RawMessage(tt.input), tt.limits); !errors.Is(err, tt.want) {
			t.Errorf("%s: %v, want %v", name, err, tt.want)
		}
	}
}

func TestTasksHaveTotalLimits(t *testing.T) {
	f := newTaskFixture(t, false)
	for i := range maxOpenTasks {
		_, err := f.c.CreateTask(t.Context(), string(rune('a'+i%26))+time.Duration(i).String(), "trip", json.RawMessage(`1`), core.TaskLimits{})
		must(t, err)
	}
	if _, err := f.c.CreateTask(t.Context(), "t1", "trip", json.RawMessage(`1`), core.TaskLimits{}); !errors.Is(err, core.ErrConflict) {
		t.Errorf("task over the number: %v", err)
	}
	must(t, f.c.CancelTask(t.Context(), f.s.OpenTasks()[0].ID))
	f.s.d.taskBytes += maxAllTaskBytes - maxOpenTasks
	if _, err := f.c.CreateTask(t.Context(), "t1", "trip", json.RawMessage(`1`), core.TaskLimits{}); !errors.Is(err, core.ErrConflict) {
		t.Errorf("task over the size: %v", err)
	}
	f.s.d.taskBytes--
	f.s.d.taskBytes--
	_, err := f.c.CreateTask(t.Context(), "t1", "trip", json.RawMessage(`1`), core.TaskLimits{})
	must(t, err)
}

func TestAssignmentIsAcceptedOnce(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{})
	must(t, f.tryAssign(1, "n1", "a"))
	must(t, f.tryAssign(1, "n1", "a"))
	for name, err := range map[string]error{
		"same turn, other token": f.tryAssign(1, "n2", "b"),
		"next turn too early":    f.tryAssign(2, "n2", "b"),
	} {
		if !errors.Is(err, core.ErrConflict) {
			t.Errorf("%s: %v", name, err)
		}
	}
	f.end(1, TurnEnd{Outcome: TurnIncomplete})
	if err := f.tryAssign(1, "n1", "a"); !errors.Is(err, core.ErrConflict) {
		t.Errorf("late duplicate: %v", err)
	}
	must(t, f.c.SetDraining(t.Context(), "n2", true))
	if err := f.tryAssign(2, "n2", "c"); !errors.Is(err, core.ErrConflict) {
		t.Errorf("draining node: %v", err)
	}
	must(t, f.c.DeleteCopy(t.Context(), core.NewCopyID("n1", "trip", "127.0.0.1", 9000)))
	if err := f.tryAssign(2, "n1", "c"); !errors.Is(err, core.ErrConflict) {
		t.Errorf("unregistered copy: %v", err)
	}
	if st, _ := f.s.TaskStatus("t1"); st.Token != "a" || st.Turn != 1 {
		t.Errorf("turn %d belongs to %s", st.Turn, st.Token)
	}
}

func TestStepsThatAreRefused(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{})
	f.assign(1)
	at := func(path string) *core.StepRequest {
		r := call("model")
		r.Path = path
		return r
	}
	big := call("model")
	big.Body = make([]byte, core.MaxStepResult+1)
	for name, tt := range map[string]struct {
		n    int
		req  *core.StepRequest
		want error
	}{
		"gap":             {2, call("model"), core.ErrInvalid},
		"zero":            {0, call("model"), core.ErrInvalid},
		"no such service": {1, call("nope"), core.ErrUnknownService},
		"no kind":         {1, &core.StepRequest{}, core.ErrInvalid},
		"large body":      {1, big, core.ErrInvalid},
		"relative path":   {1, at("x"), core.ErrInvalid},
		"double slash":    {1, at("//"), core.ErrInvalid},
		"dots":            {1, at("/a/%2e%2e/b"), core.ErrInvalid},
		"hidden slash":    {1, at("/%2F"), core.ErrInvalid},
		"space":           {1, at("/a b"), core.ErrInvalid},
		"space in query":  {1, at("/a?b c"), core.ErrInvalid},
		"fragment":        {1, at("/a#b"), core.ErrInvalid},
		"bad escape":      {1, at("/%zz"), core.ErrInvalid},
		"not UTF-8":       {1, at("/%ff"), core.ErrInvalid},
	} {
		if _, err := f.tryBegin(1, tt.n, tt.req); !errors.Is(err, tt.want) {
			t.Errorf("%s: %v, want %v", name, err, tt.want)
		}
	}
	if task := f.want(core.TaskRunning, ""); task.Steps != 0 {
		t.Errorf("%d steps were saved", task.Steps)
	}
	f.begin(1, 1, at("/a%20b/?q=//"))
	if _, err := f.tryBegin(1, 2, call("model")); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("step beside a running one: %v", err)
	}
	if key := StepRecordKey("t1", f.lastStep()); key.Path != "/a b/" || key.Key != core.StepKey("t1", 1) {
		t.Errorf("record key = %+v", key)
	}
}

func TestMismatchFailsTheTask(t *testing.T) {
	both(t, func(t *testing.T, f *taskFixture) {
		f.create(core.TaskLimits{})
		f.assign(1)
		f.begin(1, 1, &core.StepRequest{Kind: core.StepValue, Name: "a"})
		if v := f.begin(1, 1, &core.StepRequest{Kind: core.StepValue, Name: "b"}).Verdict; v != StepMismatch {
			t.Errorf("verdict = %s", v)
		}
		f.want(core.TaskFailed, "step 1 differs")
	})
}

func TestTaskLimits(t *testing.T) {
	value := &core.StepRequest{Kind: core.StepValue, Name: "v"}
	tests := map[string]struct {
		limits core.TaskLimits
		run    func(f *taskFixture)
		reason string
	}{
		"steps across owners": {core.TaskLimits{MaxSteps: 2}, func(f *taskFixture) {
			f.begin(1, 1, value)
			f.end(1, TurnEnd{Outcome: TurnIncomplete})
			f.assign(2)
			f.begin(2, 1, value) // a replay does not count
			f.begin(2, 1, value)
			f.begin(2, 2, value)
		}, reasonSteps},
		"tokens": {core.TaskLimits{MaxTokens: 10}, func(f *taskFixture) {
			f.begin(1, 1, call("model"))
			f.finish(1, 1, "", 9)
			f.begin(1, 2, call("model"))
			f.finish(1, 2, "", 100) // the last call may exceed the limit
			f.finish(1, 2, "", 100)
		}, reasonTokens},
		"time without waiting": {core.TaskLimits{MaxRuntimeSeconds: 10}, func(f *taskFixture) {
			f.t.Helper()
			f.clock.t = f.clock.t.Add(6 * time.Second)
			f.begin(1, 1, call("bookings"))
			f.clock.t = f.clock.t.Add(time.Hour)
			must(f.t, f.c.DecideStep(f.t.Context(), "t1", 1, "bookings/", false))
			f.assign(2)
			f.clock.t = f.clock.t.Add(-time.Minute) // another node's clock
			f.begin(2, 2, value)
			f.clock.t = f.clock.t.Add(time.Minute + 4*time.Second)
		}, reasonTime},
		"size": {core.TaskLimits{MaxSteps: 5}, func(f *taskFixture) {
			f.s.d.tasks["t1"].bytes = core.MaxTaskBytes
		}, reasonSize},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newTaskFixture(t, false)
			f.create(tt.limits)
			f.assign(1)
			tt.run(f)
			before := f.want(core.TaskRunning, "")
			if v := f.begin(before.Turn, before.Steps+1, value).Verdict; v != StepStopped {
				t.Errorf("verdict at the limit: %s", v)
			}
			if after := f.want(core.TaskFailed, tt.reason); after.Steps != before.Steps {
				t.Error("a step was saved at the limit")
			}
		})
	}
}

func TestLargeAnswersAreOmitted(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{})
	f.assign(1)
	f.begin(1, 1, call("model"))
	if !f.finish(1, 1, strings.Repeat("x", core.MaxStepResult+1), 3).BodyOmitted {
		t.Error("an answer over the limit of a step was kept")
	}
	f.begin(1, 2, call("model"))
	f.s.d.tasks["t1"].bytes = core.MaxTaskBytes - 10
	if !f.finish(1, 2, strings.Repeat("x", 11), 3).BodyOmitted {
		t.Error("an answer over the limit of the task was kept")
	}
	if s := f.lastStep(); s.State != core.StepDone || s.Response.StatusCode != http.StatusOK || s.Tokens != 3 {
		t.Errorf("step = %+v", s)
	}
}

func TestFruitlessTurnsFailTheTask(t *testing.T) {
	both(t, func(t *testing.T, f *taskFixture) {
		f.create(core.TaskLimits{})
		turn := uint64(0)
		run := func(end TurnEnd, step int) {
			turn++
			f.assign(turn)
			if step > 0 {
				f.begin(turn, step, &core.StepRequest{Kind: core.StepValue, Name: "v"})
			}
			f.end(turn, end)
		}
		lost := TurnEnd{Outcome: TurnIncomplete}
		for range 4 {
			run(lost, 0)
		}
		run(TurnEnd{Outcome: TurnIncomplete, Excused: true}, 0)
		if n := f.want(core.TaskQueued, "").FruitlessRuns; n != 4 {
			t.Fatalf("%d fruitless runs, want 4", n)
		}
		run(lost, 1)
		if n := f.want(core.TaskQueued, "").FruitlessRuns; n != 0 {
			t.Fatalf("%d fruitless runs after a finished step", n)
		}
		run(lost, 1) // only a replay
		for range 4 {
			f.want(core.TaskQueued, "")
			run(lost, 0)
		}
		f.want(core.TaskFailed, "5 runs")
	})
}

func TestApproval(t *testing.T) {
	both(t, func(t *testing.T, f *taskFixture) {
		ctx := t.Context()
		f.create(core.TaskLimits{})
		f.assign(1)
		req := call("bookings")
		if v := f.begin(1, 1, req).Verdict; v != StepPaused {
			t.Fatalf("risky step: %s", v)
		}
		f.want(core.TaskWaitingApproval, "step 1")
		if v := f.begin(1, 1, req).Verdict; v != StepPaused {
			t.Errorf("repeat while waiting: %s", v)
		}
		if _, err := f.c.FinishStep(ctx, "t1", 1, 1, core.SavedResponse{StatusCode: 200}, 0); !errors.Is(err, core.ErrConflict) {
			t.Errorf("finish while waiting: %v", err)
		}
		if err := f.c.DecideStep(ctx, "t1", 1, "other", true); !errors.Is(err, core.ErrConflict) {
			t.Errorf("approval of another request: %v", err)
		}
		must(t, f.c.DecideStep(ctx, "t1", 1, "bookings/", true))
		must(t, f.c.DecideStep(ctx, "t1", 1, "bookings/", true))
		if err := f.c.DecideStep(ctx, "t1", 1, "bookings/", false); !errors.Is(err, core.ErrConflict) {
			t.Errorf("opposite decision: %v", err)
		}
		f.want(core.TaskQueued, "")
		for turn := uint64(2); turn < 4; turn++ { // also not asked again after a takeover
			f.assign(turn)
			if v := f.begin(turn, 1, req).Verdict; v != StepGo {
				t.Errorf("approved step in turn %d: %s", turn, v)
			}
			f.end(turn, TurnEnd{Outcome: TurnIncomplete})
		}
		f.assign(4)
		f.finish(4, 1, "ok", 0)
		if v := f.begin(4, 2, req).Verdict; v != StepPaused {
			t.Errorf("the approval was used for a second step: %s", v)
		}
		must(t, f.c.DecideStep(ctx, "t1", 2, "bookings/", false))
		f.assign(5)
		if res := f.begin(5, 2, req); res.Verdict != StepFinished || res.Step.State != core.StepRefused {
			t.Errorf("refused step: %+v", res)
		}
		f.begin(5, 3, req)
		must(t, f.c.CancelTask(ctx, "t1"))
		if err := f.c.DecideStep(ctx, "t1", 3, "bookings/", true); !errors.Is(err, core.ErrConflict) {
			t.Errorf("approval after cancel: %v", err)
		}
		f.begin(5, 1, req)
		f.want(core.TaskCancelled, "")
	})
}

func TestOnlyWaitingStepsAreDecided(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{})
	f.assign(1)
	f.begin(1, 1, call("model"))
	if err := f.c.DecideStep(t.Context(), "t1", 1, "model/", true); !errors.Is(err, core.ErrConflict) {
		t.Errorf("approval of a step that needs none: %v", err)
	}
	if err := f.c.DecideStep(t.Context(), "t1", 2, "model/", true); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("approval of a missing step: %v", err)
	}
}

func TestCancelKeepsTheRunningCall(t *testing.T) {
	both(t, func(t *testing.T, f *taskFixture) {
		f.create(core.TaskLimits{})
		f.assign(1)
		f.begin(1, 1, call("model"))
		must(t, f.c.CancelTask(t.Context(), "t1"))
		f.finish(1, 1, "answer", 4)
		f.end(1, TurnEnd{Outcome: TurnFailed, Reason: "x"})
		task := f.want(core.TaskCancelled, reasonCancelled)
		if s := f.lastStep(); s.State != core.StepDone || string(s.Response.Body) != "answer" || task.Tokens != 4 {
			t.Errorf("step = %+v", s)
		}
		if err := f.c.CancelTask(t.Context(), "nope"); !errors.Is(err, core.ErrNotFound) {
			t.Errorf("cancel of a missing task: %v", err)
		}
	})
}

func TestEndOfATurn(t *testing.T) {
	for name, tt := range map[string]struct {
		end    TurnEnd
		open   bool
		state  core.TaskState
		reason string
	}{
		"unfinished step": {TurnEnd{Outcome: TurnCompleted, Result: json.RawMessage(`1`)}, true, core.TaskFailed, "before step 1"},
		"null result":     {TurnEnd{Outcome: TurnCompleted, Result: json.RawMessage(`null`)}, false, core.TaskCompleted, ""},
		"failed":          {TurnEnd{Outcome: TurnFailed, Reason: strings.Repeat("é", maxReason)}, false, core.TaskFailed, "éé"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTaskFixture(t, true)
			f.create(core.TaskLimits{})
			f.assign(1)
			if tt.open {
				f.begin(1, 1, call("model"))
			}
			f.end(1, tt.end)
			if task := f.want(tt.state, tt.reason); len(task.Reason) > maxReason {
				t.Errorf("the reason has %d bytes", len(task.Reason))
			}
			if err := f.c.CancelTask(t.Context(), "t1"); !errors.Is(err, core.ErrConflict) {
				t.Errorf("cancel after the end: %v", err)
			}
		})
	}
}

func (f *taskFixture) record(attempt string, settle func(key core.RecordKey)) {
	f.t.Helper()
	key := StepRecordKey("t1", f.lastStep())
	_, err := f.c.Begin(f.t.Context(), BeginParams{Key: key, Fingerprint: "f", AttemptID: attempt, OwnerNode: "n1", OwnerSession: "s"})
	must(f.t, err)
	settle(key)
}

func TestPauseForAnUnknownOutcome(t *testing.T) {
	ok := core.SavedResponse{StatusCode: 200}
	for name, tt := range map[string]struct {
		before, after func(f *taskFixture, key core.RecordKey) // the pause
		want          StepVerdict
	}{
		"settled by an operator": {nil, func(f *taskFixture, key core.RecordKey) {
			must(f.t, f.c.ResolveCompleted(f.t.Context(), key, "a1", ok))
		}, StepPaused},
		"retry allowed": {nil, func(f *taskFixture, key core.RecordKey) {
			must(f.t, f.c.ResolveNotDone(f.t.Context(), key, "a1"))
		}, StepPaused},
		"late answer": {nil, func(f *taskFixture, key core.RecordKey) {
			must(f.t, f.c.Complete(f.t.Context(), key, "a1", ok))
		}, StepPaused},
		"late finish": {nil, func(f *taskFixture, _ core.RecordKey) { f.finish(1, 1, "x", 0) }, StepPaused},
		"settled before the pause": {func(f *taskFixture, key core.RecordKey) {
			must(f.t, f.c.ResolveCompleted(f.t.Context(), key, "a1", ok))
		}, nil, StepGo},
		"retry before the pause": {func(f *taskFixture, key core.RecordKey) {
			must(f.t, f.c.ResolveNotDone(f.t.Context(), key, "a1"))
		}, nil, StepGo},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTaskFixture(t, false)
			f.create(core.TaskLimits{})
			f.assign(1)
			f.begin(1, 1, call("model"))
			f.record("a1", func(key core.RecordKey) {
				must(t, f.c.MarkUnknown(t.Context(), key, "a1", "x"))
				if v, err := f.c.PauseOutcome(t.Context(), "t1", 1, 1); err != nil || v != StepGo {
					t.Errorf("pause while the check hook is tried: %s, %v", v, err)
				}
				must(t, f.c.SetHookPhase(t.Context(), key, "a1", core.HookFinished))
				if tt.before != nil {
					tt.before(f, key)
				}
				for range 2 {
					if v, err := f.c.PauseOutcome(t.Context(), "t1", 1, 1); err != nil || v != tt.want {
						t.Fatalf("pause = %s, %v; want %s", v, err, tt.want)
					}
				}
				if tt.want == StepGo {
					f.want(core.TaskRunning, "")
					return
				}
				f.want(core.TaskWaitingOutcome, "step 1")
				if err := f.c.ResumeTask(t.Context(), "t1", 1); !errors.Is(err, core.ErrConflict) {
					t.Errorf("resume while unknown: %v", err)
				}
				tt.after(f, key)
				must(t, f.c.ResumeTask(t.Context(), "t1", 1))
				f.want(core.TaskQueued, "")
				if v, err := f.c.PauseOutcome(t.Context(), "t1", 1, 1); err != nil || v != StepNotOwner {
					t.Errorf("late duplicate of the pause: %s, %v", v, err)
				}
				f.assign(2)
				must(t, f.c.ResumeTask(t.Context(), "t1", 1)) // late duplicate
				f.want(core.TaskRunning, "")
			})
		})
	}
}

func TestRecordsOfStepsLiveAsLongAsTheTask(t *testing.T) {
	f := newTaskFixture(t, false)
	ctx := t.Context()
	start := f.clock.t
	f.create(core.TaskLimits{})
	f.assign(1)
	body := []byte("the answer")
	f.begin(1, 1, call("model"))
	f.record("a1", func(key core.RecordKey) {
		must(t, f.c.Complete(ctx, key, "a1", core.SavedResponse{StatusCode: 200, Header: http.Header{"X": {"y"}}, Body: body}))
	})
	f.finish(1, 1, string(body), 0)
	f.begin(1, 2, call("model"))
	f.record("a2", func(core.RecordKey) {}) // stays in progress
	rec := f.s.d.records[StepRecordKey("t1", f.s.d.tasks["t1"].steps[0].Step)]
	if unsafe.SliceData(rec.Response.Body) != unsafe.SliceData(f.s.d.tasks["t1"].steps[0].Response.Body) {
		t.Error("the answer is in memory twice")
	}
	begin(t, f.c, "other", "f")
	must(t, f.c.Complete(ctx, testKey, "other", core.SavedResponse{StatusCode: 200}))

	f.clock.t = start.Add(48 * time.Hour)
	if n, err := f.c.PurgeCompleted(ctx, f.clock.t); err != nil || n != 1 {
		t.Errorf("purged %d records, %v; want the one without a task", n, err)
	}
	if _, ok := f.s.OldestCompleted(); ok {
		t.Error("the record of a step looks ready to be purged")
	}
	if n, err := f.c.PurgeTasks(ctx, f.clock.t); err != nil || n != 0 {
		t.Errorf("purged %d unfinished tasks, %v", n, err)
	}
	must(t, f.c.CancelTask(ctx, "t1"))
	if n, err := f.c.PurgeTasks(ctx, f.clock.t.Add(time.Second)); err != nil || n != 1 {
		t.Errorf("purged %d tasks, %v", n, err)
	}
	f.s.d.checkBodies(t)
	if len(f.s.d.records) != 0 || len(f.s.d.open) != 0 || len(f.s.d.bodies) != 0 || f.s.d.taskBytes != 0 {
		t.Errorf("left behind: %d records, %d bytes of tasks", len(f.s.d.records), f.s.d.taskBytes)
	}
	f.clock.t = start
	if _, err := f.c.CreateTask(ctx, "t1", "trip", json.RawMessage(`1`), core.TaskLimits{}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a delayed duplicate revived a purged task: %v", err)
	}
}

func TestSnapshotHoldsTasks(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{MaxSteps: 4})
	f.assign(1)
	f.begin(1, 1, &core.StepRequest{Kind: core.StepValue, Name: "<a>&"})
	f.begin(1, 2, call("model"))
	f.record("a1", func(key core.RecordKey) {
		must(t, f.c.Complete(t.Context(), key, "a1", core.SavedResponse{StatusCode: 200, Body: []byte("<b>")}))
	})
	f.finish(1, 2, "<b>", 5)
	f.begin(1, 3, call("bookings"))
	_, err := f.c.PurgeTasks(t.Context(), f.clock.t.Add(-time.Hour))
	must(t, err)
	snap := f.s.Snapshot()
	must(t, f.c.DecideStep(t.Context(), "t1", 3, "bookings/", true)) // after the capture

	var first, second bytes.Buffer
	_, err = snap.WriteTo(&first)
	must(t, err)
	r := NewStore()
	must(t, r.Restore(bytes.NewReader(first.Bytes())))
	_, err = r.Snapshot().WriteTo(&second)
	must(t, err)
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Error("snapshot changed across a restore")
	}
	must(t, NewClient(direct{r, false}, f.clock.now).DecideStep(t.Context(), "t1", 3, "bookings/", true))
	if !reflect.DeepEqual(r.d.tasks, f.s.d.tasks) || r.d.taskBytes != f.s.d.taskBytes || !r.d.tasksPurged.Equal(f.s.d.tasksPurged) {
		t.Errorf("restored tasks differ:\n%+v\n%+v", r.d.tasks["t1"], f.s.d.tasks["t1"])
	}
	cut := first.String()
	cut = cut[:strings.LastIndex(strings.TrimSpace(cut), "\n")]
	if err := r.Restore(strings.NewReader(cut)); err == nil {
		t.Error("a snapshot without its last step was accepted")
	}
}

func TestVersion2SnapshotIsStillRead(t *testing.T) {
	const old = `{"version":2,"nodes":[{"id":"n1","name":"a"}],"removed":null,"copies":[],"rules":[],"tokens":[],"records":1}
{"key":{"service":"s","method":"POST","path":"/","key":"k"},"state":"in_progress","fingerprint":"f","attempt_id":"a"}
`
	s := NewStore()
	must(t, s.Restore(strings.NewReader(old)))
	if len(s.OpenRecords()) != 1 || len(s.Nodes()) != 1 || len(s.Tasks()) != 0 {
		t.Error("the content of the old snapshot is missing")
	}
	if err := s.Restore(strings.NewReader(`{"version":4}`)); err == nil {
		t.Error("a newer snapshot was accepted")
	}
}

// A retry of a repeatable endpoint may overlap the first attempt.
func TestLateWritesOfTheFirstAttemptChangeNothing(t *testing.T) {
	for name, settle := range map[string]func(*testing.T, *Client){
		"running": func(*testing.T, *Client) {},
		"completed": func(t *testing.T, c *Client) {
			must(t, c.Complete(t.Context(), testKey, "a2", core.SavedResponse{StatusCode: 201}))
		},
		"unknown": func(t *testing.T, c *Client) { must(t, c.MarkUnknown(t.Context(), testKey, "a2", "x")) },
		"aborted": func(t *testing.T, c *Client) { must(t, c.Abort(t.Context(), testKey, "a2")) },
	} {
		t.Run(name, func(t *testing.T) {
			s, c, _ := newFixture(false)
			begin(t, c, "a1", "f")
			must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
			must(t, c.ResolveNotDone(t.Context(), testKey, "a1"))
			begin(t, c, "a2", "f")
			settle(t, c)
			before, existed := s.Record(testKey)
			_ = c.Complete(t.Context(), testKey, "a1", core.SavedResponse{StatusCode: 500})
			_ = c.MarkUnknown(t.Context(), testKey, "a1", "late")
			_ = c.Abort(t.Context(), testKey, "a1")
			_ = c.ResolveNotDone(t.Context(), testKey, "a1")
			if after, exists := s.Record(testKey); exists != existed || !reflect.DeepEqual(before, after) {
				t.Errorf("record changed from %+v to %+v", before, after)
			}
		})
	}
}

func TestStepPathIsSentAsShown(t *testing.T) {
	for _, p := range []string{"/a%2Fb{", `/a"b`, "/a|b", `/a\b`, "/a^b"} {
		if _, _, _, err := SplitStepPath(p); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: err = %v, but it would be sent in another spelling", p, err)
		}
	}
	for _, p := range []string{"/", "/a%2Fb", "/a%7Bb", "/a:b;c=1,(d)!$&'*+@[e]~", "/%C3%A9?q={\"x\"}|"} {
		path, escaped, query, err := SplitStepPath(p)
		if err != nil {
			t.Errorf("%s: %v", p, err)
			continue
		}
		u := url.URL{Path: "/s" + path, RawPath: "/s" + escaped, RawQuery: query}
		if got := u.RequestURI(); got != "/s"+p {
			t.Errorf("%s is sent as %s", p, got)
		}
	}
}

func TestHugeRunningTimeIsRefused(t *testing.T) {
	f := newTaskFixture(t, false)
	spec := testAgent
	spec.MaxRuntimeSeconds = int(math.MaxInt64 / time.Second)
	for _, port := range []int{9000, 9001} { // the lowest limit of all copies applies
		must(t, f.c.PutCopy(t.Context(), agentCopy(core.NodeID([]string{"n1", "n2"}[port-9000]), port, spec)))
	}
	f.create(core.TaskLimits{})
	f.assign(1)
	if res := f.begin(1, 1, call("model")); res.Verdict != StepGo {
		t.Errorf("verdict = %s", res.Verdict)
	}
	spec.MaxRuntimeSeconds++
	if err := f.c.PutCopy(t.Context(), agentCopy("n1", 9000, spec)); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("err = %v; the limit would overflow and stop every task at once", err)
	}
}

func TestRunningTasksHaveATotalSize(t *testing.T) {
	f := newTaskFixture(t, false)
	f.create(core.TaskLimits{})
	f.assign(1)
	f.s.d.taskBytes += maxRunningTaskBytes
	if v := f.begin(1, 1, call("bookings")).Verdict; v != StepStopped {
		t.Errorf("step over the size of all tasks: %s", v)
	}
	f.want(core.TaskFailed, reasonStorage)
}

func TestNeedsApproval(t *testing.T) {
	rule := func(method, path string, approval core.ApprovalPolicy) core.Rule {
		return core.Rule{Method: method, Path: path, IdempotencyKey: core.KeyOptional, Approval: approval}
	}
	rules := []core.Rule{
		rule("GET", "/pay/*", core.ApprovalRequired), rule("GET", "/pay/list", core.ApprovalNone),
		rule("HEAD", "/pay/x", core.ApprovalNone), rule("HEAD", "/pay/list", core.ApprovalRequired),
	}
	for _, tt := range []struct {
		method, path string
		want         bool
	}{
		{"GET", "/pay/x", true},
		{"HEAD", "/pay/y", true},
		{"HEAD", "/pay/x", true}, // its own rule does not lift the one for GET
		{"GET", "/pay/list", false},
		{"HEAD", "/pay/list", true},
		{"POST", "/pay/x", false},
	} {
		if got := NeedsApproval(rules, tt.method, tt.path); got != tt.want {
			t.Errorf("%s %s: %v, want %v", tt.method, tt.path, got, tt.want)
		}
	}
}
