package state

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Reasons for the end of a task.
const (
	reasonSteps     = "step limit"
	reasonTokens    = "token limit"
	reasonTime      = "time limit"
	reasonSize      = "size limit"
	reasonStorage   = "the storage for all tasks is full"
	reasonCancelled = "cancelled"
)

// StepVerdict tells the step API what to answer the agent.
type StepVerdict string

// Step verdicts.
const (
	// StepGo: the step is committed as started; the call may be made.
	StepGo StepVerdict = "go"
	// StepFinished: the step is done or refused; the answer is saved.
	StepFinished StepVerdict = "finished"
	// StepPaused: the task waits for a person.
	StepPaused StepVerdict = "paused"
	// StepStopped: the task has ended.
	StepStopped StepVerdict = "stopped"
	// StepNotOwner: the turn is over.
	StepNotOwner StepVerdict = "not_owner"
	// StepMismatch: another request was saved under the number. The task failed.
	StepMismatch StepVerdict = "mismatch"
)

// standing returns why a command from the given turn can no longer act, or "".
func (t *task) standing(turn uint64) StepVerdict {
	switch {
	case turn != t.Turn:
		return StepNotOwner
	case t.State == core.TaskRunning:
		return ""
	case t.State.Final():
		return StepStopped
	case t.State == core.TaskWaitingApproval || t.State == core.TaskWaitingOutcome:
		return StepPaused
	default:
		return StepNotOwner // queued: the turn has ended, the next has not begun
	}
}

// CreateTaskResult is the committed answer to CreateTask.
type CreateTaskResult struct {
	Task core.Task `json:"task"`
	// Created is false if the task existed already.
	Created bool `json:"created"`
}

type createTask struct {
	ID     string          `json:"id"`
	Agent  string          `json:"agent"`
	Input  json.RawMessage `json:"input"`
	Limits core.TaskLimits `json:"limits"`
	Now    time.Time       `json:"now"`
}

func (createTask) op() string { return "create_task" }

func (c createTask) apply(d *data) (any, error) {
	if old, ok := d.tasks[c.ID]; ok {
		if old.Agent != c.Agent || old.Asked != c.Limits || !bytes.Equal(old.Input, c.Input) {
			return nil, fmt.Errorf("%w: the key was used to start a different task", core.ErrConflict)
		}
		return CreateTaskResult{Task: old.Task}, nil
	}
	l := c.Limits
	if c.ID == "" || len(c.Input) == 0 || len(c.Input) > core.MaxStepResult ||
		l.MaxSteps < 0 || l.MaxTokens < 0 || l.MaxRuntimeSeconds < 0 {
		return nil, fmt.Errorf("%w: bad ID, input or limits of a task", core.ErrInvalid)
	}
	if c.Now.Before(d.tasksPurged) {
		// Either a delayed duplicate, whose task may have come and gone, or a
		// clock that is a day behind.
		return nil, fmt.Errorf("%w: the start request is older than the tasks that are kept", core.ErrInvalid)
	}
	limits, ok := d.agentLimits(c.Agent)
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: no agent %q", core.ErrUnknownService, c.Agent)
	case len(d.openTasks) >= maxOpenTasks:
		return nil, fmt.Errorf("%w: %d tasks are unfinished, which is the limit", core.ErrConflict, maxOpenTasks)
	case d.taskBytes+len(c.Input) > maxAllTaskBytes:
		return nil, fmt.Errorf("%w: the saved tasks take up all the space for tasks", core.ErrConflict)
	}
	t := &task{
		taskMeta: taskMeta{
			Task: core.Task{
				ID: c.ID, Agent: c.Agent, Input: c.Input, State: core.TaskQueued,
				Limits: lowest(limits, l), CreatedAt: c.Now, UpdatedAt: c.Now,
			},
			Asked: l,
		},
		bytes: len(c.Input),
	}
	d.putTask(t)
	return CreateTaskResult{Task: t.Task, Created: true}, nil
}

// lowest combines limits. Zero means that a side sets none.
func lowest(a, b core.TaskLimits) core.TaskLimits {
	pick := func(x, y int) int {
		if x == 0 || (y != 0 && y < x) {
			return y
		}
		return x
	}
	return core.TaskLimits{
		MaxSteps: pick(a.MaxSteps, b.MaxSteps), MaxTokens: pick(a.MaxTokens, b.MaxTokens),
		MaxRuntimeSeconds: pick(a.MaxRuntimeSeconds, b.MaxRuntimeSeconds),
	}
}

// agentLimits returns the lowest limits of all copies of an agent.
func (d *data) agentLimits(agent string) (core.TaskLimits, bool) {
	var out core.TaskLimits
	found := false
	for _, c := range d.copies {
		if c.Service == agent && c.Agent.Enabled {
			found = true
			out = lowest(out, core.TaskLimits{
				MaxSteps: c.Agent.MaxSteps, MaxTokens: c.Agent.MaxTokens, MaxRuntimeSeconds: c.Agent.MaxRuntimeSeconds,
			})
		}
	}
	return out, found
}

type assignTask struct {
	ID      string      `json:"id"`
	Turn    uint64      `json:"turn"` // the new turn
	Copy    core.CopyID `json:"copy"`
	Node    core.NodeID `json:"node"`
	Session string      `json:"session"`
	Token   string      `json:"token"`
	Now     time.Time   `json:"now"`
}

func (assignTask) op() string { return "assign_task" }

func (c assignTask) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	if t.State == core.TaskRunning && t.Turn == c.Turn && t.Token == c.Token {
		return nil, nil // repeated proposal
	}
	if t.State != core.TaskQueued || c.Turn != t.Turn+1 {
		return nil, fmt.Errorf("%w: the task does not wait for turn %d", core.ErrConflict, c.Turn)
	}
	owner, ok := d.copies[c.Copy]
	node, known := d.nodes[c.Node]
	if !ok || !known || owner.NodeID != c.Node || owner.Service != t.Agent || !owner.Agent.Enabled || node.Draining ||
		c.Session == "" || c.Token == "" {
		return nil, fmt.Errorf("%w: %s cannot take the task", core.ErrConflict, c.Copy)
	}
	t = t.edit(c.Now)
	t.State, t.Reason, t.RunningSince = core.TaskRunning, "", c.Now
	t.Turn, t.Token, t.Progress = c.Turn, c.Token, false
	t.OwnerCopy, t.OwnerNode, t.OwnerSession = c.Copy, c.Node, c.Session
	d.putTask(t)
	return nil, nil
}

// BeginStepResult is the committed answer to BeginStep.
type BeginStepResult struct {
	Verdict StepVerdict `json:"verdict"`
	// Step is set for StepFinished, without its request.
	Step *core.Step `json:"step,omitempty"`
	// Replayed is set if the step was finished before.
	Replayed bool `json:"replayed,omitempty"`
}

type beginStep struct {
	ID     string `json:"id"`
	Turn   uint64 `json:"turn"`
	Number int    `json:"number"`
	Hash   string `json:"hash"`
	// Request can be left out if the step is known to exist.
	Request *core.StepRequest `json:"request,omitempty"`
	Value   json.RawMessage   `json:"value,omitempty"`
	Now     time.Time         `json:"now"`
}

func (beginStep) op() string { return "begin_step" }

func (c beginStep) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	if v := t.standing(c.Turn); v != "" {
		return BeginStepResult{Verdict: v}, nil
	}
	if old := t.step(c.Number); old != nil {
		if old.Hash != c.Hash {
			t = t.edit(c.Now)
			t.leave(core.TaskFailed, fmt.Sprintf("step %d differs from the saved one", c.Number), c.Now)
			d.putTask(t)
			return BeginStepResult{Verdict: StepMismatch}, nil
		}
		if old.finished() {
			return finishedStep(old, true), nil
		}
		return BeginStepResult{Verdict: StepGo}, nil
	}
	approval, err := c.check(d, t)
	if err != nil {
		return nil, err
	}
	s := &step{Step: core.Step{
		Number: c.Number, Hash: c.Hash, Request: *c.Request, State: core.StepStarted,
		Value: c.Value, Turn: c.Turn, StartedAt: c.Now,
	}}
	t = t.edit(c.Now)
	reason := t.reached(s.size(), c.Now)
	if reason == "" && d.taskBytes+s.size() > maxRunningTaskBytes {
		reason = reasonStorage
	}
	if reason != "" {
		t.leave(core.TaskFailed, reason, c.Now)
		d.putTask(t)
		return BeginStepResult{Verdict: StepStopped}, nil
	}
	result := BeginStepResult{Verdict: StepGo}
	switch {
	case c.Request.Kind == core.StepValue:
		s.State, s.FinishedAt = core.StepDone, c.Now
		t.Progress, t.FruitlessRuns = true, 0
		result = finishedStep(s, false)
	case approval:
		s.State = core.StepWaitingApproval
		t.leave(core.TaskWaitingApproval, fmt.Sprintf("step %d needs approval", c.Number), c.Now)
		result.Verdict = StepPaused
	}
	t.addStep(s)
	d.putTask(t)
	return result, nil
}

func finishedStep(s *step, replayed bool) BeginStepResult {
	out := s.Step
	out.Request = core.StepRequest{Kind: s.Request.Kind}
	return BeginStepResult{Verdict: StepFinished, Step: &out, Replayed: replayed}
}

// check refuses a new step that cannot be saved, and reports whether it
// needs approval.
func (c beginStep) check(d *data, t *task) (approval bool, err error) {
	if last := t.last(); c.Number != len(t.steps)+1 || (last != nil && !last.finished()) {
		return false, fmt.Errorf("%w: step %d is out of order: %d are saved, and steps run one after another",
			core.ErrInvalid, c.Number, len(t.steps))
	}
	if c.Hash == "" || c.Request == nil || len(c.Request.Body) > core.MaxStepResult || len(c.Value) > core.MaxStepResult {
		return false, fmt.Errorf("%w: step %d has no request, or too large a one", core.ErrInvalid, c.Number)
	}
	switch c.Request.Kind {
	case core.StepValue:
		if len(c.Value) == 0 {
			return false, fmt.Errorf("%w: step %d has no value", core.ErrInvalid, c.Number)
		}
		return false, nil
	case core.StepCall:
	default:
		return false, fmt.Errorf("%w: step %d is neither a call nor a value", core.ErrInvalid, c.Number)
	}
	path, _, _, err := SplitStepPath(c.Request.Path)
	if err != nil {
		return false, err
	}
	for _, sc := range d.copies {
		if sc.Service == c.Request.Service {
			return needsApproval(maps.Values(d.rules), c.Request.Method, "/"+c.Request.Service+path), nil
		}
	}
	return false, fmt.Errorf("%w: %q", core.ErrUnknownService, c.Request.Service)
}

// reached returns the limit that forbids another step of the given size, or "".
func (t *task) reached(size int, now time.Time) string {
	switch {
	case len(t.steps) >= t.Limits.MaxSteps:
		return reasonSteps
	case t.Limits.MaxTokens > 0 && t.Tokens >= t.Limits.MaxTokens:
		return reasonTokens
	case t.outOfTime(now):
		return reasonTime
	case t.bytes+size > core.MaxTaskBytes:
		return reasonSize
	}
	return ""
}

// FinishStepResult is the committed answer to FinishStep.
type FinishStepResult struct {
	// Verdict is StepFinished or StepNotOwner.
	Verdict StepVerdict `json:"verdict"`
	// BodyOmitted is set if the body was too large to be saved.
	BodyOmitted bool `json:"body_omitted,omitempty"`
	// Earlier is the step, without its request, if it was finished before.
	Earlier *core.Step `json:"earlier,omitempty"`
}

type finishStep struct {
	ID       string             `json:"id"`
	Turn     uint64             `json:"turn"`
	Number   int                `json:"number"`
	Response core.SavedResponse `json:"response"`
	Tokens   int                `json:"tokens"`
	Now      time.Time          `json:"now"`
}

func (finishStep) op() string { return "finish_step" }

// apply accepts the answer from the latest turn also when that turn has ended:
// the call was made and this is its true answer.
func (c finishStep) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	old := t.step(c.Number)
	switch {
	case t.Turn != c.Turn:
		return FinishStepResult{Verdict: StepNotOwner}, nil
	case old == nil:
		return nil, fmt.Errorf("%w: step %d", core.ErrNotFound, c.Number)
	case old.State == core.StepDone:
		return FinishStepResult{
			Verdict: StepFinished, BodyOmitted: old.Response != nil && old.Response.BodyOmitted,
			Earlier: finishedStep(old, true).Step,
		}, nil
	case old.State != core.StepStarted:
		return nil, fmt.Errorf("%w: step %d is %s, not started", core.ErrConflict, c.Number, old.State)
	}
	resp := c.Response
	if len(resp.Body) > core.MaxStepResult || t.bytes+responseSize(&resp) > core.MaxTaskBytes {
		resp = core.SavedResponse{StatusCode: resp.StatusCode, BodyOmitted: true}
	}
	s := *old
	s.State, s.Response, s.FinishedAt, s.Tokens = core.StepDone, &resp, c.Now, max(0, c.Tokens)
	d.shareBody(t.ID, &s)
	t = t.edit(c.Now)
	t.replaceStep(&s)
	t.Tokens += s.Tokens
	t.Progress, t.FruitlessRuns = true, 0
	d.putTask(t)
	return FinishStepResult{Verdict: StepFinished, BodyOmitted: resp.BodyOmitted}, nil
}

// undecided reports that only a person can settle the outcome of a step: it is
// unknown, no retry is allowed, and the check hook has given up.
func (d *data) undecided(taskID string, s *step) bool {
	if s == nil || s.State != core.StepStarted {
		return false
	}
	r := d.records[StepRecordKey(taskID, s.Step)]
	return r != nil && r.State == core.RecordUnknown && !r.RetryAllowed && phaseAfter(r.HookPhase, core.HookPending)
}

type pauseOutcome struct {
	ID     string    `json:"id"`
	Turn   uint64    `json:"turn"`
	Number int       `json:"number"`
	Now    time.Time `json:"now"`
}

func (pauseOutcome) op() string { return "pause_outcome" }

// apply looks at the record itself, because it may have been settled since the
// caller saw it. The answer is then StepGo.
func (c pauseOutcome) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	if v := t.standing(c.Turn); v != "" {
		return v, nil
	}
	if s := t.last(); s == nil || s.Number != c.Number || !d.undecided(t.ID, s) {
		return StepGo, nil
	}
	t = t.edit(c.Now)
	t.leave(core.TaskWaitingOutcome, fmt.Sprintf("the outcome of step %d is unknown", c.Number), c.Now)
	d.putTask(t)
	return StepPaused, nil
}

type resumeTask struct {
	ID   string    `json:"id"`
	Turn uint64    `json:"turn"`
	Now  time.Time `json:"now"`
}

func (resumeTask) op() string { return "resume_task" }

func (c resumeTask) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	if t.State != core.TaskWaitingOutcome || t.Turn != c.Turn {
		return nil, nil
	}
	if d.undecided(t.ID, t.last()) {
		return nil, fmt.Errorf("%w: the outcome is still unknown", core.ErrConflict)
	}
	t = t.edit(c.Now)
	t.queue(c.Now)
	d.putTask(t)
	return nil, nil
}

// TurnOutcome says how a turn ended.
type TurnOutcome string

// Turn outcomes.
const (
	TurnCompleted  TurnOutcome = "completed"  // with a result
	TurnFailed     TurnOutcome = "failed"     // for good, with a reason
	TurnIncomplete TurnOutcome = "incomplete" // another owner goes on
)

// TurnEnd describes the end of a turn.
type TurnEnd struct {
	Outcome TurnOutcome     `json:"outcome"`
	Result  json.RawMessage `json:"result,omitempty"`
	Reason  string          `json:"reason,omitempty"`
	// Excused keeps an incomplete turn from counting as fruitless.
	Excused bool `json:"excused,omitempty"`
}

type endTurn struct {
	ID   string    `json:"id"`
	Turn uint64    `json:"turn"`
	End  TurnEnd   `json:"end"`
	Now  time.Time `json:"now"`
}

func (endTurn) op() string { return "end_turn" }

// apply does nothing if the turn is over already.
func (c endTurn) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	if t.standing(c.Turn) != "" {
		return nil, nil
	}
	t = t.edit(c.Now)
	switch c.End.Outcome {
	case TurnCompleted:
		if len(c.End.Result) == 0 || len(c.End.Result) > core.MaxStepResult {
			return nil, fmt.Errorf("%w: a result must have 1 to %d bytes", core.ErrInvalid, core.MaxStepResult)
		}
		t.complete(c.End.Result, c.Now)
	case TurnFailed:
		t.leave(core.TaskFailed, limitText(c.End.Reason, maxReason), c.Now)
	case TurnIncomplete:
		if !t.Progress && !c.End.Excused {
			t.FruitlessRuns++
		}
		t.queue(c.Now)
		if t.State == core.TaskQueued && t.FruitlessRuns >= maxFruitlessRuns {
			t.leave(core.TaskFailed, fmt.Sprintf("%d runs in a row finished no step", maxFruitlessRuns), c.Now)
		}
	default:
		return nil, fmt.Errorf("%w: unknown end of a turn %q", core.ErrInvalid, c.End.Outcome)
	}
	d.putTask(t)
	return nil, nil
}

func (t *task) complete(result json.RawMessage, now time.Time) {
	last := t.last()
	switch {
	case last != nil && !last.finished():
		t.leave(core.TaskFailed, fmt.Sprintf("the agent ended before step %d was finished", last.Number), now)
	case t.bytes+len(result) > core.MaxTaskBytes:
		t.leave(core.TaskFailed, reasonSize, now)
	default:
		t.leave(core.TaskCompleted, "", now)
		t.Result = result
		t.bytes += len(result)
	}
}

func limitText(s string, limit int) string {
	if len(s) > limit {
		s = s[:limit]
	}
	return strings.ToValidUTF8(s, "") // the cut may have split a character
}

type cancelTask struct {
	ID  string    `json:"id"`
	Now time.Time `json:"now"`
}

func (cancelTask) op() string { return "cancel_task" }

func (c cancelTask) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	switch {
	case err != nil:
		return nil, err
	case t.State == core.TaskCancelled:
		return nil, nil
	case t.State.Final():
		return nil, fmt.Errorf("%w: the task has already %s", core.ErrConflict, t.State)
	}
	t = t.edit(c.Now)
	t.leave(core.TaskCancelled, reasonCancelled, c.Now)
	d.putTask(t)
	return nil, nil
}

type decideStep struct {
	ID      string    `json:"id"`
	Number  int       `json:"number"`
	Hash    string    `json:"hash"`
	Approve bool      `json:"approve"`
	Now     time.Time `json:"now"`
}

func (decideStep) op() string { return "decide_step" }

func (c decideStep) apply(d *data) (any, error) {
	t, err := d.task(c.ID)
	if err != nil {
		return nil, err
	}
	old := t.step(c.Number)
	switch {
	case old == nil:
		return nil, fmt.Errorf("%w: step %d", core.ErrNotFound, c.Number)
	case old.Hash != c.Hash:
		return nil, fmt.Errorf("%w: step %d is another request than the one decided on", core.ErrConflict, c.Number)
	case (c.Approve && old.Approved) || (!c.Approve && old.State == core.StepRefused):
		return nil, nil // the same decision again
	case old.State != core.StepWaitingApproval || t.State != core.TaskWaitingApproval:
		return nil, fmt.Errorf("%w: step %d does not wait for a decision", core.ErrConflict, c.Number)
	}
	s := *old
	if c.Approve {
		s.State, s.Approved, s.StartedAt = core.StepStarted, true, c.Now
	} else {
		s.State, s.FinishedAt = core.StepRefused, c.Now
	}
	t = t.edit(c.Now)
	t.replaceStep(&s)
	t.queue(c.Now)
	d.putTask(t)
	return nil, nil
}

type purgeTasks struct {
	Before time.Time `json:"before"`
}

func (purgeTasks) op() string { return "purge_tasks" }

// apply removes final tasks and the records of their steps, and returns the
// number of tasks removed.
func (c purgeTasks) apply(d *data) (any, error) {
	n := 0
	for id, t := range d.tasks {
		if !t.State.Final() || !t.UpdatedAt.Before(c.Before) {
			continue
		}
		for _, s := range t.steps {
			if s.Request.Kind == core.StepCall {
				key := StepRecordKey(id, s.Step)
				delete(d.records, key)
				delete(d.open, key)
			}
		}
		delete(d.tasks, id)
		d.taskBytes -= t.bytes
		n++
	}
	if n > 0 {
		d.forgetBodies()
	}
	if c.Before.After(d.tasksPurged) {
		d.tasksPurged = c.Before
	}
	return n, nil
}
