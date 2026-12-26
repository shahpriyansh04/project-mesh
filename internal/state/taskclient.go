package state

import (
	"context"
	"encoding/json"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// CreateTask starts a task, or returns the one that has the ID already. input
// must be compact JSON. Besides the usual errors it returns
// core.ErrUnknownService if no such agent is registered.
func (c *Client) CreateTask(ctx context.Context, id, agent string, input json.RawMessage, limits core.TaskLimits) (CreateTaskResult, error) {
	var res CreateTaskResult
	err := c.do(ctx, createTask{id, agent, input, limits, c.now()}, &res)
	return res, err
}

// Assignment gives a queued task to an owner.
type Assignment struct {
	TaskID  string
	Turn    uint64 // one more than the task's latest
	Copy    core.CopyID
	Node    core.NodeID
	Session string
	Token   string // unique per assignment
}

// AssignTask begins a turn.
func (c *Client) AssignTask(ctx context.Context, a Assignment) error {
	return c.do(ctx, assignTask{a.TaskID, a.Turn, a.Copy, a.Node, a.Session, a.Token, c.now()}, nil)
}

// StepStart describes a step that an agent asks for.
type StepStart struct {
	TaskID string
	Turn   uint64
	Number int
	Hash   string // identifies the request
	// Request can be nil if the step is known to exist.
	Request *core.StepRequest
	Value   json.RawMessage // of a value step
}

// BeginStep saves a step before it is carried out, or returns the saved one.
// Only StepGo permits the call. It returns core.ErrUnknownService if a new step
// calls a service that is not registered.
func (c *Client) BeginStep(ctx context.Context, s StepStart) (BeginStepResult, error) {
	var res BeginStepResult
	err := c.do(ctx, beginStep{s.TaskID, s.Turn, s.Number, s.Hash, s.Request, s.Value, c.now()}, &res)
	return res, err
}

// FinishStep saves the answer to a started step. The first answer stays.
func (c *Client) FinishStep(ctx context.Context, taskID string, turn uint64, number int, resp core.SavedResponse, tokens int) (FinishStepResult, error) {
	var res FinishStepResult
	err := c.do(ctx, finishStep{taskID, turn, number, resp, tokens, c.now()}, &res)
	return res, err
}

// PauseOutcome lets the task wait for a person if the outcome of its step is
// unknown for good. It returns StepGo if the outcome is or can be settled.
func (c *Client) PauseOutcome(ctx context.Context, taskID string, turn uint64, number int) (StepVerdict, error) {
	var v StepVerdict
	err := c.do(ctx, pauseOutcome{taskID, turn, number, c.now()}, &v)
	return v, err
}

// ResumeTask queues a task whose outcome is settled.
func (c *Client) ResumeTask(ctx context.Context, taskID string, turn uint64) error {
	return c.do(ctx, resumeTask{taskID, turn, c.now()}, nil)
}

// EndTurn ends a turn. It has no effect if the turn is over already.
func (c *Client) EndTurn(ctx context.Context, taskID string, turn uint64, end TurnEnd) error {
	return c.do(ctx, endTurn{taskID, turn, end, c.now()}, nil)
}

// CancelTask stops a task for good.
func (c *Client) CancelTask(ctx context.Context, taskID string) error {
	return c.do(ctx, cancelTask{taskID, c.now()}, nil)
}

// DecideStep allows or refuses a step that waits for approval.
func (c *Client) DecideStep(ctx context.Context, taskID string, number int, hash string, approve bool) error {
	return c.do(ctx, decideStep{taskID, number, hash, approve, c.now()}, nil)
}

// PurgeTasks drops the final tasks last updated before the cutoff.
func (c *Client) PurgeTasks(ctx context.Context, before time.Time) (int, error) {
	var n int
	err := c.do(ctx, purgeTasks{before.UTC()}, &n)
	return n, err
}
