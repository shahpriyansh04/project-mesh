//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// taskMesh is a mesh with a copy of the agent "trip" next to every node. Its
// tools are endpoints of the payments service, which differ by their rules:
//
//	/charge   a check hook that finds out what happened
//	/book/*   needs approval, and has the check hook
//	/model/*  repeatable
//	others    no rule, so an unknown outcome is left to a person
type taskMesh struct {
	*mesh
	book   *harness.Playbook
	agents []*harness.Agent // agent i runs next to node i
}

func newTaskMesh(t *testing.T, o meshOptions) *taskMesh {
	t.Helper()
	m := &taskMesh{mesh: newMesh(t, o), book: harness.NewPlaybook()}
	for i, n := range m.Nodes {
		a := harness.NewAgent(t, "trip", fmt.Sprintf("trip-%d", i+1), m.book)
		_, err := m.Nodes[0].API.RegisterAgent(t.Context(), n.ID, a.Service, harness.TaskLimits{})
		must(t, err)
		m.agents = append(m.agents, a)
	}
	m.WaitRoutable(t, "trip", len(m.Nodes))
	m.putRule(t, chargeRule())
	book := chargeRule()
	book.Path, book.Approval = "/payments/book/*", core.ApprovalRequired
	m.putRule(t, book)
	m.putRule(t, core.Rule{Method: "POST", Path: "/payments/model/*", IdempotencyKey: core.KeyOptional, Repeatable: true})
	return m
}

func repeatable(c harness.Call) bool { return strings.HasPrefix(c.Path, "/model/") }

// job is a task to start.
type job struct {
	script   harness.Script
	stubborn bool // the agent ignores that its connection was closed
	limits   harness.TaskLimits
	tool     map[int]harness.Behavior // how the tool treats the first call of a step
	via      *harness.Node            // the first running node if nil
}

// start starts a task and returns its ID. The script begins once the behavior
// of the tool is set.
func (m *taskMesh) start(t *testing.T, j job) string {
	t.Helper()
	ready := harness.NewGate()
	script := func(ctx context.Context, r *harness.Run) any {
		r.Hold(ctx, ready)
		return j.script(ctx, r)
	}
	add := m.book.Add
	if j.stubborn {
		add = m.book.AddStubborn
	}
	if j.via == nil {
		j.via = m.Running()[0]
	}
	task, created, err := j.via.API.StartTask(t.Context(), harness.TaskStart{Agent: "trip", Input: add(script), Limits: j.limits})
	must(t, err)
	if !created {
		t.Fatalf("a start without a key found the task %s", task.ID)
	}
	for step, b := range j.tool {
		m.ledger.Script(core.StepKey(task.ID, step), b)
	}
	ready.Open()
	return task.ID
}

// startOn is start for a task that must begin on a certain node. The script
// begins once all agent copies are healthy again.
func (m *taskMesh) startOn(t *testing.T, owner *harness.Node, j job) string {
	t.Helper()
	for i, a := range m.agents {
		a.SetHealthy(m.Nodes[i] == owner)
	}
	m.WaitRoutable(t, "trip", 1)
	placed, script := harness.NewGate(), j.script
	j.script = func(ctx context.Context, r *harness.Run) any {
		r.Hold(ctx, placed)
		return script(ctx, r)
	}
	id := m.start(t, j)
	m.await(t, m.Running()[0], id, "runs on "+owner.Name, func(d harness.TaskDetails) error {
		if d.Task.State != core.TaskRunning || d.Task.OwnerNode != owner.ID {
			return errors.New("it does not yet")
		}
		return nil
	})
	for _, a := range m.agents {
		a.SetHealthy(true)
	}
	m.WaitRoutable(t, "trip", len(m.agents))
	placed.Open()
	return id
}

// agentOf returns the agent copy next to n.
func (m *taskMesh) agentOf(n *harness.Node) *harness.Agent { return m.agents[slices.Index(m.Nodes, n)] }

func (m *taskMesh) nodeByID(t *testing.T, id core.NodeID) *harness.Node {
	t.Helper()
	i := slices.IndexFunc(m.Nodes, func(n *harness.Node) bool { return n.ID == id })
	if i < 0 {
		t.Fatalf("no node has the ID %q", id)
	}
	return m.Nodes[i]
}

// await polls a task on one node until check returns nil.
func (m *taskMesh) await(t *testing.T, on *harness.Node, id, what string, check func(harness.TaskDetails) error) harness.TaskDetails {
	t.Helper()
	var d harness.TaskDetails
	err := harness.Poll(t.Context(), harness.Patience, func() (err error) {
		if d, err = on.API.Task(t.Context(), id); err != nil {
			return err
		}
		return check(d)
	})
	if err != nil {
		t.Fatalf("task %s: never %s: %v\n%s", id, what, err, m.describe(d))
	}
	return d
}

func (m *taskMesh) awaitState(t *testing.T, on *harness.Node, id string, want core.TaskState) harness.TaskDetails {
	t.Helper()
	return m.await(t, on, id, string(want), func(d harness.TaskDetails) error {
		if d.Task.State != want {
			return fmt.Errorf("it is %s", d.Task.State)
		}
		return nil
	})
}

// finish waits until the task is completed and compares it with the ledger.
func (m *taskMesh) finish(t *testing.T, id string) harness.TaskDetails {
	t.Helper()
	d := m.awaitState(t, m.Running()[0], id, core.TaskCompleted)
	m.compare(t, d)
	return d
}

// compare checks a task against what the tool has done.
func (m *taskMesh) compare(t *testing.T, d harness.TaskDetails) {
	t.Helper()
	for _, err := range harness.CheckTask(d, m.ledger, repeatable) {
		t.Errorf("task %s: %v", d.Task.ID, err)
	}
	if t.Failed() {
		t.Log(m.describe(d))
	}
}

func (m *taskMesh) describe(d harness.TaskDetails) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  %s, reason %q, turn %d on %s, %d steps, result %.200s\n",
		d.Task.State, d.Task.Reason, d.Task.Turn, d.Task.OwnerName, d.Task.Steps, d.Task.Result)
	for _, s := range d.Steps {
		fmt.Fprintf(&b, "  step %d: %s %s%s, turn %d", s.Number, s.State, s.Request.Name, s.Request.Path, s.Turn)
		if s.Response != nil {
			fmt.Fprintf(&b, ", %d %.100q", s.Response.StatusCode, s.Response.Bytes())
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "  runs %+v, problems %q", m.book.Runs(d.Task.ID), m.book.Problems())
	return b.String()
}

// wantToolRuns checks how often the call of a step reached the tool and ran.
func (m *taskMesh) wantToolRuns(t *testing.T, id string, step, arrivals, executions int) {
	t.Helper()
	key := core.StepKey(id, step)
	if a, e := m.ledger.Arrivals(key), len(m.ledger.Executions(key)); a != arrivals || e != executions {
		t.Errorf("step %d reached the tool %d times and ran %d times, want %d and %d", step, a, e, arrivals, executions)
	}
}

// charges returns a script that charges count times. In its first turn it waits
// at the gate after the given number of steps.
func charges(count, stopAfter int, gate *harness.Gate) harness.Script {
	return func(ctx context.Context, r *harness.Run) any {
		var ids []string
		for i := range count {
			if i == stopAfter && r.Turn == 1 {
				r.Hold(ctx, gate)
			}
			ids = append(ids, r.Post(ctx, "payments", "/charge", fmt.Sprintf(`{"amount":%d}`, i+1)).Response.Reply().ExecutionID)
		}
		return ids
	}
}

// executionIDs lists what the ledger recorded for the steps of a task.
func (m *taskMesh) executionIDs(id string, steps int) []string {
	var out []string
	for n := range steps {
		for _, e := range m.ledger.Executions(core.StepKey(id, n+1)) {
			out = append(out, e.ID)
		}
	}
	return out
}

// wantResult checks that the result lists the executions of the ledger.
func (m *taskMesh) wantResult(t *testing.T, d harness.TaskDetails) {
	t.Helper()
	var got []string
	must(t, json.Unmarshal(d.Task.Result, &got))
	if want := m.executionIDs(d.Task.ID, d.Task.Steps); !slices.Equal(got, want) {
		t.Errorf("the result is %q, the tool recorded %q", got, want)
	}
}

// waitStep waits until step n is done, as seen by one node.
func (m *taskMesh) waitStep(t *testing.T, on *harness.Node, id string, n int) harness.TaskDetails {
	t.Helper()
	return m.await(t, on, id, fmt.Sprintf("done with step %d", n), func(d harness.TaskDetails) error {
		if len(d.Steps) < n || d.Steps[n-1].State != core.StepDone {
			return fmt.Errorf("it has %d steps", len(d.Steps))
		}
		return nil
	})
}

func wantStepAnswer(t *testing.T, what string, got harness.StepAnswer, status int, code string) {
	t.Helper()
	if got.HTTPStatus != status || got.MeshError != code {
		t.Errorf("%s was answered with %s, want %d %q", what, got, status, code)
	}
}

func wantAPIError(t *testing.T, what string, err error, status int, code string) {
	t.Helper()
	if e := harness.AsAPIError(err); e == nil || e.Status != status || (code != "" && e.Code != code) {
		t.Errorf("%s: got %v, want %d %s", what, err, status, code)
	}
}

// receive waits for a value a script sends to the test.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	var out T
	harness.Eventually(t, harness.Patience, what, func() error {
		select {
		case out = <-ch:
			return nil
		default:
			return errors.New("nothing yet")
		}
	})
	return out
}
