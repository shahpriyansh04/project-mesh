//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// callOnce returns a script with a single call.
func callOnce(path string) harness.Script {
	return func(ctx context.Context, r *harness.Run) any {
		return []string{r.Post(ctx, "payments", path, "{}").Response.Reply().ExecutionID}
	}
}

// unknownRecord waits until the call to path is left to an operator.
func unknownRecord(t *testing.T, n *harness.Node, path string) harness.OpenRecord {
	t.Helper()
	return openRecord(t, n, core.TaskKeyPrefix[:4]+"…", func(r harness.OpenRecord) bool {
		return r.Path == path && r.HookPhase == core.HookFinished && !r.RetryAllowed
	})
}

// F13: a step whose outcome is unknown is settled by the check hook, by
// repeating it, or by a person, and never by guessing.
func TestF13UnknownOutcome(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{configure: shortTimeout(2 * time.Second)})
	a, b := m.Nodes[0], m.Nodes[1]

	for name, tc := range map[string]struct {
		path       string
		behavior   harness.Behavior
		arrivals   int
		executions int
		checked    bool
	}{
		"the check hook finds the result":           {"/charge", harness.Behavior{Status: 201, Fault: harness.DropAfterActing}, 1, 1, true},
		"the check hook allows a retry":             {"/charge", harness.Behavior{Fault: harness.DropBeforeActing}, 2, 1, true},
		"the check hook settles a timeout":          {"/charge", harness.Behavior{After: 4 * time.Second}, 1, 1, true},
		"a repeatable call is sent again":           {"/model/chat", harness.Behavior{Fault: harness.DropAfterActing}, 2, 2, false},
		"a repeatable call is sent after a timeout": {"/model/slow", harness.Behavior{Before: 4 * time.Second}, 2, 2, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			id := m.start(t, job{script: callOnce(tc.path), tool: map[int]harness.Behavior{1: tc.behavior}})
			d := m.finish(t, id)
			if d.Task.Turn != 1 {
				t.Errorf("the task changed its owner:\n%s", m.describe(d))
			}
			harness.Eventually(t, harness.Patience, "the slow call ends", func() error {
				if n := len(m.ledger.Executions(core.StepKey(id, 1))); n < tc.executions {
					return fmt.Errorf("%d executions", n)
				}
				return nil
			})
			m.wantToolRuns(t, id, 1, tc.arrivals, tc.executions)
			if checks := len(m.ledger.Checks(core.StepKey(id, 1))); (checks > 0) != tc.checked {
				t.Errorf("the check hook was asked %d times", checks)
			}
		})
	}

	t.Run("a person states the result", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 1)
		id := m.start(t, job{
			tool: map[int]harness.Behavior{1: {Fault: harness.DropAfterActing}},
			script: func(ctx context.Context, r *harness.Run) any {
				answers <- r.Post(ctx, "payments", "/transfer", "{}")
				return "settled"
			},
		})
		d := m.awaitState(t, a, id, core.TaskWaitingOutcome)
		if d.Task.Reason == "" || d.Steps[0].State != core.StepStarted {
			t.Errorf("got\n%s", m.describe(d))
		}
		saved := json.RawMessage(`{"id":"p1"}`)
		must(t, b.API.ResolveCompleted(t.Context(), unknownRecord(t, b, "/transfer").AttemptID, 201, saved))
		d = m.awaitState(t, a, id, core.TaskCompleted)
		if got := receive(t, answers, "the answer"); got.Response.StatusCode != http.StatusCreated || string(got.Response.Bytes()) != string(saved) {
			t.Errorf("the agent received %s", got)
		}
		if string(d.Task.Result) != `"settled"` || d.Task.FruitlessRuns != 0 {
			t.Errorf("got\n%s", m.describe(d))
		}
		m.wantToolRuns(t, id, 1, 1, 1)
	})

	t.Run("a person allows a retry", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: callOnce("/refund"), tool: map[int]harness.Behavior{1: {Fault: harness.DropBeforeActing}}})
		m.awaitState(t, a, id, core.TaskWaitingOutcome)
		must(t, b.API.ResolveNotDone(t.Context(), unknownRecord(t, b, "/refund").AttemptID))
		m.wantResult(t, m.finish(t, id))
		m.wantToolRuns(t, id, 1, 2, 1)
	})

	t.Run("a call that waits for a person can be cancelled", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: callOnce("/payout"), tool: map[int]harness.Behavior{1: {Fault: harness.DropAfterActing}}})
		m.awaitState(t, a, id, core.TaskWaitingOutcome)
		must(t, a.API.CancelTask(t.Context(), id))
		m.awaitState(t, b, id, core.TaskCancelled)
		m.wantToolRuns(t, id, 1, 1, 1)
	})
}

// The task waits for a person only once the check hook has given up.
func TestF13CheckHookGivesUp(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	m.allCopies(func(s *harness.Service) { s.SetCheck(harness.CheckUnsure) })
	id := m.start(t, job{script: callOnce("/charge"), tool: map[int]harness.Behavior{1: {Fault: harness.DropAfterActing}}})
	m.awaitState(t, m.Nodes[0], id, core.TaskWaitingOutcome)
	key := core.StepKey(id, 1)
	if n := len(m.ledger.Checks(key)); n < 5 {
		t.Errorf("the task waits for a person after %d checks, want 5", n)
	}
	harness.Eventually(t, harness.Patience, "the notify hook is called", func() error {
		if len(m.alerts(key)) == 0 {
			return fmt.Errorf("no alert")
		}
		return nil
	})
	reply := m.ledger.Executions(key)[0]
	body, err := json.Marshal(harness.Reply{ExecutionID: reply.ID})
	must(t, err)
	must(t, m.Nodes[1].API.ResolveCompleted(t.Context(), unknownRecord(t, m.Nodes[1], "/charge").AttemptID, 200, body))
	m.wantResult(t, m.finish(t, id))
	m.wantToolRuns(t, id, 1, 1, 1)
}
