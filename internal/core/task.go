package core

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Limits of agent tasks. Those on sizes and steps are part of the state
// machine: changing them between versions makes replicas differ.
const (
	DefaultTaskSteps   = 50
	DefaultTaskRuntime = time.Hour
	MaxTaskSteps       = 1000
	// MaxStepResult limits the result of a step, the input and the final
	// result of a task, and the request body of a step, in bytes.
	MaxStepResult = 256 << 10
	// MaxTaskBytes limits all requests and results saved for one task.
	MaxTaskBytes = 8 << 20
	// MaxRuleTimeout is the longest time limit a rule can set.
	MaxRuleTimeout = 10 * time.Minute
	// TaskKeyPrefix starts the Idempotency-Key of every step. Clients of the
	// proxy cannot use such keys.
	TaskKeyPrefix = "mesh-task-"
)

// StepKey returns the Idempotency-Key of a step. It does not depend on the
// turn, so a new owner cannot run a finished call again.
func StepKey(taskID string, step int) string {
	return fmt.Sprintf("%s%s-%d", TaskKeyPrefix, taskID, step)
}

// AgentSpec marks a service copy as an agent and holds its limits. It is
// comparable. In MaxTokens, 0 means no limit.
type AgentSpec struct {
	Enabled           bool `json:"enabled"`
	MaxSteps          int  `json:"max_steps"`
	MaxTokens         int  `json:"max_tokens"`
	MaxRuntimeSeconds int  `json:"max_runtime_seconds"`
}

// TaskLimits are fixed when a task starts. MaxTokens 0 means no limit.
type TaskLimits struct {
	MaxSteps          int `json:"max_steps"`
	MaxTokens         int `json:"max_tokens"`
	MaxRuntimeSeconds int `json:"max_runtime_seconds"`
}

// TaskState is the state of an agent task.
type TaskState string

// Task states. The last three are final.
const (
	TaskQueued          TaskState = "queued"           // waits for an owner
	TaskRunning         TaskState = "running"          // an owner runs the agent
	TaskWaitingApproval TaskState = "waiting_approval" // a person must allow a step
	TaskWaitingOutcome  TaskState = "waiting_outcome"  // the outcome of a call is unknown
	TaskCompleted       TaskState = "completed"
	TaskFailed          TaskState = "failed"
	TaskCancelled       TaskState = "cancelled"
)

// Final reports whether the task can no longer change its state.
func (s TaskState) Final() bool {
	return s == TaskCompleted || s == TaskFailed || s == TaskCancelled
}

// StepKind says what a step does.
type StepKind string

// Step kinds.
const (
	StepCall  StepKind = "call"  // a request to a registered service
	StepValue StepKind = "value" // a value the agent wants to keep
)

// StepState is the state of a step.
type StepState string

// Step states.
const (
	StepWaitingApproval StepState = "waiting_approval"
	StepStarted         StepState = "started" // committed; the call may have been sent
	StepDone            StepState = "done"
	StepRefused         StepState = "refused" // by a person, or nobody decided in time
)

// StepRequest is what a step asks for. Path is within the service and may have
// a query.
type StepRequest struct {
	Kind        StepKind `json:"kind"`
	Service     string   `json:"service,omitempty"`
	Method      string   `json:"method,omitempty"`
	Path        string   `json:"path,omitempty"`
	ContentType string   `json:"content_type,omitempty"`
	Body        []byte   `json:"body,omitempty"`
	// Name labels a value step.
	Name string `json:"name,omitempty"`
}

// Step is one saved step of a task. Number counts from 1.
type Step struct {
	Number int `json:"number"`
	// Hash identifies the exact request; an approval is given to it. For a
	// value step it covers the kind and name only, as the value may differ.
	Hash    string      `json:"hash"`
	Request StepRequest `json:"request"`
	State   StepState   `json:"state"`
	// Response is set on a finished call and Value on a finished value step.
	Response   *SavedResponse  `json:"response,omitempty"`
	Value      json.RawMessage `json:"value,omitempty"`
	Tokens     int             `json:"tokens"`
	Turn       uint64          `json:"turn"` // turn that started the step
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt time.Time       `json:"finished_at,omitzero"`
}

// Task is an agent task without its steps. Like records, tasks and steps are
// immutable values: the state machine replaces them.
type Task struct {
	ID    string          `json:"id"`
	Agent string          `json:"agent"` // service name
	Input json.RawMessage `json:"input"`
	State TaskState       `json:"state"`
	// Reason says why the task waits, failed or was cancelled.
	Reason string          `json:"reason,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Limits TaskLimits      `json:"limits"`

	// Turn grows with every owner. A command from an earlier turn is refused.
	// The owner fields name the latest owner, also after its turn has ended.
	Turn         uint64 `json:"turn"`
	OwnerCopy    CopyID `json:"owner_copy,omitempty"`
	OwnerNode    NodeID `json:"owner_node,omitempty"`
	OwnerSession string `json:"owner_session,omitempty"`

	Steps         int       `json:"steps"`
	Tokens        int       `json:"tokens"`
	RuntimeMS     int64     `json:"runtime_ms"`               // of the ended turns
	RunningSince  time.Time `json:"running_since,omitzero"`   // of the current turn
	WaitingSince  time.Time `json:"waiting_since,omitzero"`   // for a person
	FruitlessRuns int       `json:"fruitless_runs,omitempty"` // turns in a row without a new step

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// StartTask asks for a new task.
type StartTask struct {
	Agent string
	Input json.RawMessage
	// Key makes a repeat return the task that already exists. Optional.
	Key string
	// Limits can only lower those of the agent. Zero fields keep them.
	Limits TaskLimits
}

// TaskService starts, shows and steers agent tasks on any node. Implemented by
// internal/tasks. Reads come from the local state and may be slightly old.
type TaskService interface {
	// Start returns the existing task when the key repeats. Errors wrap
	// ErrUnknownService if there is no such agent, ErrInvalid, or ErrConflict
	// if the key was used for something else or too many tasks exist.
	Start(ctx context.Context, req StartTask) (Task, error)
	// List returns all tasks, newest first.
	List() []Task
	// Get returns a task with its steps in order.
	Get(id string) (Task, []Step, bool)
	// Cancel stops a task. It wraps ErrConflict if the task has ended otherwise.
	Cancel(ctx context.Context, id string) error
	// Decide approves or refuses a waiting step. hash must be that of the
	// request the person has seen, else the error wraps ErrConflict.
	Decide(ctx context.Context, id string, step int, hash string, approve bool) error
}
