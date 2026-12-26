package controltest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// Tasks is a core.TaskService that keeps tasks in memory and runs no agent.
type Tasks struct {
	Now   func() time.Time
	store *state.Store

	mu    sync.Mutex
	err   error
	tasks map[string]savedTask
}

type savedTask struct {
	core.Task
	steps []core.Step
}

// StepHash returns a hash for a made-up request.
func StepHash(r core.StepRequest) string {
	raw, err := json.Marshal(r)
	if err != nil { // impossible: the type has only strings and bytes
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Put adds or replaces a task with its steps.
func (t *Tasks) Put(task core.Task, steps ...core.Step) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tasks[task.ID] = savedTask{task, slices.Clone(steps)}
}

// Fail makes every later change return err; nil ends that.
func (t *Tasks) Fail(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.err = err
}

// Start implements core.TaskService.
func (t *Tasks) Start(ctx context.Context, req core.StartTask) (core.Task, error) {
	task, _, err := t.StartNew(ctx, req)
	return task, err
}

// StartNew implements control.Tasks.
func (t *Tasks) StartNew(_ context.Context, req core.StartTask) (core.Task, bool, error) {
	limits, ok := t.agentLimits(req.Agent)
	if !ok {
		return core.Task{}, false, fmt.Errorf("%w: no agent %q", core.ErrUnknownService, req.Agent)
	}
	lower := func(limit *int, wish int) {
		if wish > 0 && (*limit == 0 || wish < *limit) {
			*limit = wish
		}
	}
	lower(&limits.MaxSteps, req.Limits.MaxSteps)
	lower(&limits.MaxTokens, req.Limits.MaxTokens)
	lower(&limits.MaxRuntimeSeconds, req.Limits.MaxRuntimeSeconds)
	sum := sha256.Sum256([]byte(cmp.Or(req.Key, rand.Text())))
	id := hex.EncodeToString(sum[:16])

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return core.Task{}, false, t.err
	}
	if old, ok := t.tasks[id]; ok {
		if old.Agent != req.Agent || !bytes.Equal(old.Input, req.Input) || old.Limits != limits {
			return core.Task{}, false, fmt.Errorf("%w: the key was used for another task", core.ErrConflict)
		}
		return old.Task, false, nil
	}
	now := t.Now().UTC()
	task := core.Task{
		ID: id, Agent: req.Agent, Input: req.Input, State: core.TaskQueued, Limits: limits, CreatedAt: now, UpdatedAt: now,
	}
	t.tasks[id] = savedTask{Task: task}
	return task, true, nil
}

func (t *Tasks) agentLimits(agent string) (core.TaskLimits, bool) {
	for _, c := range t.store.CopiesOf(agent) {
		if a := c.Agent; a.Enabled {
			return core.TaskLimits{MaxSteps: a.MaxSteps, MaxTokens: a.MaxTokens, MaxRuntimeSeconds: a.MaxRuntimeSeconds}, true
		}
	}
	return core.TaskLimits{}, false
}

// List implements core.TaskService.
func (t *Tasks) List() []core.Task {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]core.Task, 0, len(t.tasks))
	for _, task := range t.tasks {
		out = append(out, task.Task)
	}
	slices.SortFunc(out, func(a, b core.Task) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return out
}

// Get implements core.TaskService.
func (t *Tasks) Get(id string) (core.Task, []core.Step, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	task, ok := t.tasks[id]
	return task.Task, slices.Clone(task.steps), ok
}

// Cancel implements core.TaskService.
func (t *Tasks) Cancel(_ context.Context, id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	task, ok := t.tasks[id]
	switch {
	case !ok:
		return fmt.Errorf("%w: task", core.ErrNotFound)
	case task.State == core.TaskCancelled:
		return nil
	case task.State.Final():
		return fmt.Errorf("%w: the task has already ended", core.ErrConflict)
	}
	now := t.Now().UTC()
	if !task.RunningSince.IsZero() {
		task.RuntimeMS += now.Sub(task.RunningSince).Milliseconds()
	}
	task.State, task.Reason = core.TaskCancelled, "cancelled by a person"
	task.RunningSince, task.WaitingSince, task.UpdatedAt = time.Time{}, time.Time{}, now
	t.tasks[id] = task
	return nil
}

// Decide implements core.TaskService.
func (t *Tasks) Decide(_ context.Context, id string, number int, hash string, approve bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	task, ok := t.tasks[id]
	if !ok || number > len(task.steps) {
		return fmt.Errorf("%w: step", core.ErrNotFound)
	}
	step := task.steps[number-1]
	want := core.StepRefused
	if approve {
		want = core.StepStarted
	}
	switch {
	case step.Hash != hash:
		return fmt.Errorf("%w: the request is not the one that was shown", core.ErrConflict)
	case step.State == want:
		return nil
	case step.State != core.StepWaitingApproval || task.State != core.TaskWaitingApproval:
		return fmt.Errorf("%w: the step does not wait for a decision", core.ErrConflict)
	}
	now := t.Now().UTC()
	step.State = want
	if !approve {
		step.FinishedAt = now
	}
	task.steps = slices.Clone(task.steps)
	task.steps[number-1] = step
	task.State, task.Reason, task.WaitingSince, task.UpdatedAt = core.TaskQueued, "", time.Time{}, now
	t.tasks[id] = task
	return nil
}
