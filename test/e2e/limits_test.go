//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// F16: limits count across owners and stop the task; a person can stop it too.
func TestF16Limits(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	a := m.Nodes[0]
	forever := func(ctx context.Context, r *harness.Run) any {
		for ctx.Err() == nil {
			r.Post(ctx, "payments", "/charge", "{}")
		}
		return nil
	}
	stopped := func(t *testing.T, id, reason string) harness.TaskDetails {
		t.Helper()
		d := m.awaitState(t, a, id, core.TaskFailed)
		if !strings.Contains(d.Task.Reason, reason) {
			t.Errorf("the reason is %q, want %q", d.Task.Reason, reason)
		}
		m.compare(t, d)
		return d
	}

	t.Run("a looping agent is stopped at its step limit", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: forever, limits: harness.TaskLimits{MaxSteps: 5}})
		if d := stopped(t, id, "step limit"); len(d.Steps) != 5 || d.Task.Limits.MaxSteps != 5 || len(m.executionIDs(id, 10)) != 5 {
			t.Errorf("got\n%s", m.describe(d))
		}
	})

	t.Run("the default is 50 steps", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			for i := 0; ; i++ {
				r.Keep(ctx, "loop", i)
			}
		}})
		want := core.TaskLimits{MaxSteps: 50, MaxRuntimeSeconds: 3600}
		if d := stopped(t, id, "step limit"); len(d.Steps) != 50 || d.Task.Limits != want {
			t.Errorf("limits %+v\n%s", d.Task.Limits, m.describe(d))
		}
	})

	t.Run("replayed steps do not count twice", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{
			tool: map[int]harness.Behavior{1: {Tokens: 60}, 2: {Tokens: 30}},
			script: func(ctx context.Context, r *harness.Run) any {
				ids := charges(4, 4, nil)(ctx, r)
				if r.Turn <= 2 {
					r.Abandon()
				}
				return ids
			},
			limits: harness.TaskLimits{MaxSteps: 4, MaxTokens: 100},
		})
		d := m.finish(t, id)
		if d.Task.Turn != 3 || d.Task.Tokens != 90 || d.Task.Steps != 4 {
			t.Errorf("%d tokens\n%s", d.Task.Tokens, m.describe(d))
		}
		m.wantResult(t, d)
	})

	t.Run("the call that exceeds the token limit is the last", func(t *testing.T) {
		t.Parallel()
		tool := map[int]harness.Behavior{}
		for step := range 10 {
			tool[step+1] = harness.Behavior{Tokens: 100}
		}
		id := m.start(t, job{script: forever, tool: tool, limits: harness.TaskLimits{MaxTokens: 250}})
		if d := stopped(t, id, "token limit"); d.Task.Tokens != 300 || len(d.Steps) != 3 || d.Steps[2].Tokens != 100 {
			t.Errorf("%d tokens\n%s", d.Task.Tokens, m.describe(d))
		}
		m.wantToolRuns(t, id, 4, 0, 0)
	})

	t.Run("a hanging agent is stopped at its time limit", func(t *testing.T) {
		t.Parallel()
		ended := make(chan struct{}, 1)
		id := m.start(t, job{limits: harness.TaskLimits{MaxRuntimeSeconds: 2}, script: func(ctx context.Context, r *harness.Run) any {
			defer func() { ended <- struct{}{} }()
			r.Hold(ctx, harness.NewGate())
			return nil
		}})
		d := stopped(t, id, "time limit")
		if took := d.Task.UpdatedAt.Sub(d.Task.CreatedAt); took < 2*time.Second || took > 20*time.Second {
			t.Errorf("the task was stopped after %s", took)
		}
		receive(t, ended, "the mesh closes the connection to the agent")
		if runs := m.book.Runs(id); len(runs) != 1 {
			t.Errorf("the agent was called again: %+v", runs)
		}
	})

	t.Run("waiting for a person does not count as running", func(t *testing.T) {
		t.Parallel()
		const limit = 4 * time.Second
		id := m.start(t, job{script: callOnce("/book/patience"), limits: harness.TaskLimits{MaxRuntimeSeconds: int(limit.Seconds())}})
		step := m.waitingStep(t, a, id)
		harness.Consistently(t, limit+time.Second, "the task still waits", func() error {
			d, err := a.API.Task(t.Context(), id)
			if err == nil && d.Task.State != core.TaskWaitingApproval {
				err = fmt.Errorf("it is %s", d.Task.State)
			}
			return err
		})
		must(t, a.API.DecideStep(t.Context(), id, 1, step.Hash, true))
		if d := m.finish(t, id); d.Task.RuntimeMS <= 0 || d.Task.RuntimeMS >= limit.Milliseconds() {
			t.Errorf("the running time is %d ms", d.Task.RuntimeMS)
		}
	})

	t.Run("the results of a task are limited to 8 MB", func(t *testing.T) {
		t.Parallel()
		agent := harness.NewAgent(t, "hoarder", "hoarder-1", m.book)
		_, err := a.API.RegisterAgent(t.Context(), a.ID, agent.Service, harness.TaskLimits{MaxSteps: 60})
		must(t, err)
		m.WaitRoutable(t, "hoarder", 1)
		const each = 200 << 10
		task, _, err := a.API.StartTask(t.Context(), harness.TaskStart{Agent: "hoarder", Input: m.book.Add(
			func(ctx context.Context, r *harness.Run) any {
				for {
					r.Keep(ctx, "page", strings.Repeat("x", each))
				}
			})})
		must(t, err)
		// The list leaves the pages out, so it is the cheaper one to poll.
		harness.Eventually(t, harness.Patience, "the hoarder is stopped", func() error {
			list, err := a.API.Tasks(t.Context(), 100)
			if err != nil {
				return err
			}
			for _, listed := range list.Tasks {
				if listed.ID == task.ID && !listed.State.Final() {
					return fmt.Errorf("it is %s with %d steps", listed.State, listed.Steps)
				}
			}
			return nil
		})
		if d := stopped(t, task.ID, "size limit"); len(d.Steps) < 35 || len(d.Steps) > (8<<20)/each {
			t.Errorf("the task was stopped after %d steps of %d bytes", len(d.Steps), each)
		}
	})

	t.Run("the lowest limits of all copies apply, and a start can only lower them", func(t *testing.T) {
		t.Parallel()
		for i, limits := range []harness.TaskLimits{{MaxSteps: 7, MaxTokens: 500}, {MaxSteps: 4, MaxRuntimeSeconds: 90}} {
			agent := harness.NewAgent(t, "mixed", fmt.Sprintf("mixed-%d", i+1), m.book)
			_, err := a.API.RegisterAgent(t.Context(), m.Nodes[i].ID, agent.Service, limits)
			must(t, err)
		}
		m.WaitRoutable(t, "mixed", 2)
		input := m.book.Add(func(context.Context, *harness.Run) any { return 1 })
		for _, tc := range []struct{ ask, want core.TaskLimits }{
			{core.TaskLimits{}, core.TaskLimits{MaxSteps: 4, MaxTokens: 500, MaxRuntimeSeconds: 90}},
			{core.TaskLimits{MaxSteps: 2, MaxTokens: 10, MaxRuntimeSeconds: 30}, core.TaskLimits{MaxSteps: 2, MaxTokens: 10, MaxRuntimeSeconds: 30}},
			{core.TaskLimits{MaxSteps: 900, MaxTokens: 9000, MaxRuntimeSeconds: 9000}, core.TaskLimits{MaxSteps: 4, MaxTokens: 500, MaxRuntimeSeconds: 90}},
		} {
			task, _, err := a.API.StartTask(t.Context(), harness.TaskStart{Agent: "mixed", Input: input, Limits: harness.TaskLimits(tc.ask)})
			if e := harness.AsAPIError(err); e != nil && e.Status == 400 && tc.ask.MaxSteps == 900 {
				continue // refusing to raise a limit is as good as keeping it
			}
			must(t, err)
			if task.Limits != tc.want {
				t.Errorf("asked for %+v and got %+v, want %+v", tc.ask, task.Limits, tc.want)
			}
		}
	})
}

// F16: a cancelled task starts no further step. The call that already runs
// finishes, and its result is saved.
func TestF16Cancel(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	a, b := m.Nodes[0], m.Nodes[1]

	for _, stubborn := range []bool{false, true} {
		t.Run(fmt.Sprintf("during a call, agent that goes on: %t", stubborn), func(t *testing.T) {
			t.Parallel()
			next := make(chan harness.StepAnswer, 1)
			id := m.start(t, job{
				stubborn: stubborn, tool: map[int]harness.Behavior{1: {Before: 2 * time.Second}},
				script: func(ctx context.Context, r *harness.Run) any {
					call := harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: "{}"}
					r.Do(ctx, call)
					got, _ := r.Until(ctx, 2, call)
					next <- got
					return "too late"
				},
			})
			waitArrival(t, m.ledger, core.StepKey(id, 1))
			must(t, b.API.CancelTask(t.Context(), id))
			d := m.awaitState(t, b, id, core.TaskCancelled)
			if d.Task.Steps != 1 || len(m.executionIDs(id, 1)) != 0 {
				t.Errorf("the call was over before the cancelling:\n%s", m.describe(d))
			}
			d = m.waitStep(t, a, id, 1)
			m.compare(t, d)
			if stubborn {
				if got := receive(t, next, "the answer to the next step"); got.HTTPStatus != 409 || (got.MeshError != "task_stopped" && got.MeshError != "not_owner") {
					t.Errorf("the next step was answered with %s", got)
				}
			}
			d = m.awaitState(t, a, id, core.TaskCancelled)
			if d.Task.Steps != 1 || len(d.Task.Result) > 0 && string(d.Task.Result) != "null" {
				t.Errorf("got\n%s", m.describe(d))
			}
			m.wantToolRuns(t, id, 1, 1, 1)
			m.wantToolRuns(t, id, 2, 0, 0)
			must(t, a.API.CancelTask(t.Context(), id)) // a repeat changes nothing
		})
	}

	t.Run("a finished task cannot be cancelled", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: charges(1, 1, nil)})
		m.finish(t, id)
		wantAPIError(t, "cancelling a completed task", a.API.CancelTask(t.Context(), id), 409, "")
		wantAPIError(t, "cancelling an unknown task", a.API.CancelTask(t.Context(), "nobody"), 404, "not_found")
		m.finish(t, id)
	})

	t.Run("a queued task ends at once", func(t *testing.T) {
		t.Parallel()
		agent := harness.NewAgent(t, "asleep", "asleep-1", m.book)
		agent.SetHealthy(false)
		_, err := a.API.RegisterAgent(t.Context(), a.ID, agent.Service, harness.TaskLimits{})
		must(t, err)
		task, _, err := a.API.StartTask(t.Context(), harness.TaskStart{Agent: "asleep", Input: json.RawMessage(`{}`)})
		must(t, err)
		if task.State != core.TaskQueued {
			t.Errorf("the task is %s", task.State)
		}
		must(t, a.API.CancelTask(t.Context(), task.ID))
		m.awaitState(t, a, task.ID, core.TaskCancelled)
	})
}

// The YAML of the PRD: an agent with its limits, and the rules of its tools.
func TestF16AgentAndRulesInTheConfigFile(t *testing.T) {
	t.Parallel()
	book := harness.NewPlaybook()
	agent := harness.NewAgent(t, "trip", "trip-1", book)
	tool := harness.NewService(t, "payments", "payments-1", harness.NewLedger())
	n := harness.NewLooseNode(t, "single", nil)
	editConfig(t, n, map[string]any{
		"services": []any{
			map[string]any{"name": "payments", "port": tool.Port},
			map[string]any{"name": "trip", "port": agent.Port, "agent": map[string]any{"max_steps": 30, "max_tokens": 20000}},
		},
		"rules": map[string]any{
			"POST /payments/book": map[string]any{"approval": "required"},
			"POST /payments/model/*": map[string]any{
				"idempotency_key": "optional", "timeout": "5m", "repeatable": true,
			},
		},
	})
	_, err := n.Command(t.Context(), "init")
	must(t, err)
	must(t, n.Start())
	must(t, n.WaitReady(t.Context()))
	harness.Eventually(t, harness.Patience, "the services are routable", func() error {
		return errors.Join(n.CheckRoutable(t.Context(), "trip", 1), n.CheckRoutable(t.Context(), "payments", 1))
	})

	check := func() {
		t.Helper()
		rules, err := n.API.Rules(t.Context())
		must(t, err)
		for _, want := range []core.Rule{
			{Method: "POST", Path: "/payments/book", IdempotencyKey: core.KeyOptional, Approval: core.ApprovalRequired},
			{Method: "POST", Path: "/payments/model/*", IdempotencyKey: core.KeyOptional, TimeoutMS: 300_000, Repeatable: true},
		} {
			if !slices.Contains(rules, want) {
				t.Errorf("the rules are %+v, want %+v among them", rules, want)
			}
		}
		services, err := n.API.Services(t.Context())
		must(t, err)
		want := core.AgentSpec{Enabled: true, MaxSteps: 30, MaxTokens: 20000, MaxRuntimeSeconds: 3600}
		if i := slices.IndexFunc(services, func(s harness.ServiceInfo) bool { return s.Name == "trip" }); i < 0 || services[i].Copies[0].Agent != want {
			t.Errorf("the services are %+v, want the agent %+v", services, want)
		}
	}
	check()
	// A change through the API rewrites the file. It must keep the new fields.
	must(t, n.API.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/payments/other", IdempotencyKey: core.KeyRequired}))
	harness.Eventually(t, harness.Patience, "the file is rewritten", func() error {
		c, err := readConfig(t, n)
		if err == nil && len(c.Rules) != 3 {
			err = fmt.Errorf("it has %d rules", len(c.Rules))
		}
		return err
	})
	n.Restart(t)
	check()
	task, _, err := n.API.StartTask(t.Context(), harness.TaskStart{Agent: "trip", Input: book.Add(func(context.Context, *harness.Run) any { return 1 })})
	must(t, err)
	if want := (core.TaskLimits{MaxSteps: 30, MaxTokens: 20000, MaxRuntimeSeconds: 3600}); task.Limits != want {
		t.Errorf("the task has the limits %+v, want %+v", task.Limits, want)
	}
}

// editConfig sets top-level fields of a config file. The test writes YAML
// itself, because the names in the file are part of the promise.
func editConfig(t *testing.T, n *harness.Node, fields map[string]any) {
	t.Helper()
	raw, err := os.ReadFile(n.ConfigPath)
	must(t, err)
	var doc map[string]any
	must(t, yaml.Unmarshal(raw, &doc))
	maps.Copy(doc, fields)
	raw, err = yaml.Marshal(doc)
	must(t, err)
	must(t, os.WriteFile(n.ConfigPath, raw, 0o600))
}
