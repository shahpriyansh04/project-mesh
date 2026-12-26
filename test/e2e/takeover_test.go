//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// takeoverTarget is the target of the PRD, from the kill to the next step.
const takeoverTarget = 10 * time.Second

func shortTimeout(d time.Duration) func(int, *config.Config) {
	return func(_ int, c *config.Config) { c.Proxy.RequestTimeout = config.Duration(d) }
}

// killMachine kills a node and the agent copy next to it at once.
func (m *taskMesh) killMachine(t *testing.T, n *harness.Node) {
	t.Helper()
	must(t, n.Kill())
	m.agentOf(n).Crash()
}

// F13: the agent, its machine, or the machine that also leads dies between two
// steps. Another copy finishes the task without repeating a finished step.
func TestF13Takeover(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		owner func(*testing.T, *taskMesh) *harness.Node
		kill  func(*testing.T, *taskMesh, *harness.Node)
	}{
		{"agent dies", follower, func(_ *testing.T, m *taskMesh, n *harness.Node) { m.agentOf(n).Crash() }},
		{"machine dies", follower, func(t *testing.T, m *taskMesh, n *harness.Node) { m.killMachine(t, n) }},
		{"machine of the leader dies", leader, func(t *testing.T, m *taskMesh, n *harness.Node) { m.killMachine(t, n) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := newTaskMesh(t, meshOptions{})
			gate := harness.NewGate()
			owner := tc.owner(t, m)
			id := m.startOn(t, owner, job{script: charges(4, 2, gate)})
			gate.WaitReached(t)
			killed := time.Now()
			tc.kill(t, m, owner)
			d := m.finish(t, id)
			if took := d.Steps[2].StartedAt.Sub(killed); took > takeoverTarget {
				t.Errorf("the next step started %s after the kill, want at most %s", took, takeoverTarget)
			} else {
				t.Logf("the next step started %s after the kill", took.Round(time.Millisecond))
			}
			if d.Task.OwnerNode == owner.ID || d.Task.Turn != 2 || d.Steps[1].Turn != 1 || d.Steps[2].Turn != 2 {
				t.Errorf("got\n%s", m.describe(d))
			}
			m.wantResult(t, d)
			for step := range 4 {
				m.wantToolRuns(t, id, step+1, 1, 1)
			}
		})
	}
}

func follower(t *testing.T, m *taskMesh) *harness.Node { return m.Follower(t) }
func leader(t *testing.T, m *taskMesh) *harness.Node   { return m.Leader(t) }

// "The leader dies: running agents continue", in the same turn.
func TestF14LeaderDiesAgentContinues(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	gate := harness.NewGate()
	old, owner := m.Leader(t), m.Follower(t)
	id := m.startOn(t, owner, job{script: charges(4, 2, gate)})
	gate.WaitReached(t)
	must(t, old.Kill())
	gate.Open() // the next step meets the election
	d := m.finish(t, id)
	if d.Task.Turn != 1 || len(m.book.Runs(id)) != 1 {
		t.Errorf("the running agent was replaced:\n%s", m.describe(d))
	}
	m.wantResult(t, d)
}

// "The agent dies while its call is running": the new owner receives the result
// of the first call.
func TestF13AgentDiesDuringCall(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	id := m.start(t, job{script: charges(2, 2, nil), tool: map[int]harness.Behavior{1: {Before: 2 * time.Second}}})
	waitArrival(t, m.ledger, core.StepKey(id, 1))
	owner := m.nodeByID(t, m.awaitState(t, m.Nodes[0], id, core.TaskRunning).Task.OwnerNode)
	m.agentOf(owner).Crash()
	d := m.finish(t, id)
	if d.Task.Turn != 2 {
		t.Errorf("got\n%s", m.describe(d))
	}
	m.wantResult(t, d)
	m.wantToolRuns(t, id, 1, 1, 1)
	if n := len(m.ledger.Checks(core.StepKey(id, 1))); n != 0 {
		t.Errorf("the check hook was asked %d times about a call that was known to run", n)
	}
}

// "The node that sent the call dies": the check hook finds the result, or
// fences the call, and the tool acts once either way.
func TestF13NodeDiesDuringCall(t *testing.T) {
	t.Parallel()
	for name, behavior := range map[string]harness.Behavior{
		"after the tool acted":  {After: 4 * time.Second},
		"before the tool acted": {Before: 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newTaskMesh(t, meshOptions{})
			owner := m.Follower(t)
			id := m.startOn(t, owner, job{script: charges(2, 2, nil), tool: map[int]harness.Behavior{1: behavior}})
			key := core.StepKey(id, 1)
			waitArrival(t, m.ledger, key)
			if behavior.Before == 0 {
				harness.Eventually(t, harness.Patience, "the tool acts", func() error {
					if len(m.ledger.Executions(key)) == 0 {
						return errors.New("it has not acted")
					}
					return nil
				})
			}
			m.killMachine(t, owner)
			d := m.finish(t, id)
			if d.Task.OwnerNode == owner.ID {
				t.Errorf("got\n%s", m.describe(d))
			}
			m.wantResult(t, d)
			if len(m.ledger.Checks(key)) == 0 {
				t.Error("the check hook was never asked")
			}
		})
	}
}

// F14: an owner that was cut off and returns can no longer start or save a
// step, while the new owner goes on. The agent keeps its token and ignores that
// the mesh has closed its connection.
func TestF14CutOffOwnerIsRefused(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	cut, healed, last := harness.NewGate(), harness.NewGate(), harness.NewGate()
	next := harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: `{"amount":2}`}
	during, late := make(chan harness.StepAnswer, 1), make(chan harness.StepAnswer, 3)
	owner := m.Follower(t)
	id := m.startOn(t, owner, job{stubborn: true, script: func(ctx context.Context, r *harness.Run) any {
		r.Post(ctx, "payments", "/charge", `{"amount":1}`)
		if r.Turn == 1 {
			r.Hold(ctx, cut)
			got, err := r.Send(ctx, 2, next)
			if err != nil {
				got.MeshError = err.Error()
			}
			during <- got
			r.Hold(ctx, healed)
			for _, step := range []struct {
				number int
				step   any
			}{
				{2, next}, // finished by the new owner
				{3, next},
				{3, harness.Value{Name: "late", Value: "old owner"}},
			} {
				got, _ := r.Until(ctx, step.number, step.step)
				late <- got
			}
			r.Abandon()
		}
		r.Do(ctx, next)
		r.Hold(ctx, last)
		r.Keep(ctx, "end", "new owner")
		return r.Agent()
	}})
	cut.WaitReached(t)
	rest := m.Others(owner)
	harness.MustPartition(t, []*harness.Node{owner}, rest)
	d := m.waitStep(t, rest[0], id, 2)
	if d.Task.OwnerNode == owner.ID || d.Task.Turn != 2 {
		t.Fatalf("the cut-off owner made step 2:\n%s", m.describe(d))
	}
	cut.Open()
	if got := receive(t, during, "the answer during the partition"); got.HTTPStatus == 200 {
		t.Errorf("a node without a majority answered %s", got)
	}

	m.MustHeal(t)
	m.WaitConverged(t)
	healed.Open()
	for _, what := range []string{"asking for a finished step", "starting a step", "saving a value"} {
		wantStepAnswer(t, what+" with the old token", receive(t, late, "the answer to "+what), 409, "not_owner")
	}
	last.Open()
	d = m.finish(t, id)
	if d.Task.Turn != 2 || d.Task.Steps != 3 || string(d.Steps[2].Value) != `"new owner"` {
		t.Errorf("got\n%s", m.describe(d))
	}
	m.wantToolRuns(t, id, 1, 1, 1)
	m.wantToolRuns(t, id, 2, 1, 1)
}

// F14, the other half: the owner is cut off while its call runs. It gets the
// result of the tool but cannot save it or hand it to its agent.
func TestF14CutOffOwnerCannotSaveAResult(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	late := make(chan harness.StepAnswer, 1)
	owner := m.Follower(t)
	call := harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: "{}"}
	id := m.startOn(t, owner, job{
		stubborn: true, tool: map[int]harness.Behavior{1: {After: 4 * time.Second}},
		script: func(ctx context.Context, r *harness.Run) any {
			if r.Turn == 1 {
				got, _ := r.Until(ctx, 1, call)
				late <- got
				r.Abandon()
			}
			return r.Do(ctx, call).Response.Reply().ExecutionID
		},
	})
	waitArrival(t, m.ledger, core.StepKey(id, 1))
	rest := m.Others(owner)
	harness.MustPartition(t, []*harness.Node{owner}, rest)
	d := m.awaitState(t, rest[0], id, core.TaskCompleted)
	select {
	case got := <-late:
		t.Errorf("the cut-off agent was answered with %s", got)
	default:
	}
	m.MustHeal(t)
	wantStepAnswer(t, "the call of the old owner", receive(t, late, "an answer to the old owner"), 409, "not_owner")
	m.compare(t, d)
	if want := m.executionIDs(id, 1); len(want) != 1 || string(d.Task.Result) != `"`+want[0]+`"` {
		t.Errorf("the result is %s, the tool recorded %q", d.Task.Result, want)
	}
}

// "Two of three nodes are down": no step starts and no task moves. Both go on
// when the majority is back.
func TestF13MajorityLost(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	gate := harness.NewGate()
	owner := m.Nodes[0]
	id := m.startOn(t, owner, job{script: charges(3, 1, gate)})
	gate.WaitReached(t)
	for _, n := range m.Others(owner) {
		must(t, n.Kill())
	}
	gate.Open()
	harness.Consistently(t, 3*time.Second, "nothing moves", func() error {
		if n := m.ledger.Arrivals(core.StepKey(id, 2)); n > 0 {
			return fmt.Errorf("step 2 was sent %d times", n)
		}
		d, err := owner.API.Task(t.Context(), id)
		if err != nil {
			return err
		}
		if d.Task.Steps != 1 || d.Task.Turn != 1 {
			return fmt.Errorf("the task moved:\n%s", m.describe(d))
		}
		return nil
	})
	_, _, err := owner.API.StartTask(t.Context(), harness.TaskStart{Agent: "trip", Input: m.book.Add(charges(1, 1, nil))})
	wantAPIError(t, "a start without a majority", err, 503, "")
	for _, n := range m.Others(owner) {
		must(t, n.Start())
	}
	m.wantResult(t, m.finish(t, id))
}

// Tasks survive a restart of all nodes: a finished one, one that waits for a
// person and one that was running.
func TestF13TasksSurviveFullRestart(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	done := m.start(t, job{script: charges(2, 2, nil)})
	before := m.finish(t, done)
	waiting := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
		return []string{r.Post(ctx, "payments", "/book/restart", "{}").Response.Reply().ExecutionID}
	}})
	m.awaitState(t, m.Nodes[0], waiting, core.TaskWaitingApproval)
	gate := harness.NewGate()
	running := m.start(t, job{script: charges(3, 1, gate)})
	gate.WaitReached(t)

	for _, n := range m.Nodes {
		must(t, n.Kill())
	}
	for _, n := range m.Nodes {
		must(t, n.Start())
	}
	for _, n := range m.Nodes {
		must(t, n.WaitReady(t.Context()))
	}
	m.WaitConverged(t)
	after := m.finish(t, done)
	if string(after.Task.Result) != string(before.Task.Result) || len(after.Steps) != 2 || after.Task.Turn != before.Task.Turn {
		t.Errorf("before\n%s\nafter\n%s", m.describe(before), m.describe(after))
	}
	d := m.finish(t, running)
	m.wantResult(t, d)
	m.wantToolRuns(t, running, 1, 1, 1)
	d = m.awaitState(t, m.Nodes[1], waiting, core.TaskWaitingApproval)
	must(t, m.Nodes[1].API.DecideStep(t.Context(), waiting, 1, d.Steps[0].Hash, true))
	m.wantResult(t, m.finish(t, waiting))
}

// "A task gets a new owner when the owner's node is being removed."
func TestF14DrainedNodeHandsOverItsTask(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	gate := harness.NewGate()
	owner := m.Follower(t)
	id := m.startOn(t, owner, job{script: charges(3, 1, gate)})
	gate.WaitReached(t)
	rest := m.Others(owner)
	removed := make(chan error, 1)
	go func() { removed <- rest[0].API.RemoveNode(t.Context(), owner.ID) }()
	d := m.awaitState(t, rest[0], id, core.TaskCompleted)
	m.compare(t, d)
	m.wantResult(t, d)
	if d.Task.OwnerNode == owner.ID || d.Task.Turn != 2 || d.Task.FruitlessRuns != 0 {
		t.Errorf("got\n%s", m.describe(d))
	}
	must(t, receive(t, removed, "the node is removed"))
	must(t, unlisted(t, rest[0], owner))
}
