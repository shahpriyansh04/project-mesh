package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Task is a task as the control API shows it.
type Task struct {
	core.Task
	OwnerName string `json:"owner_name"`
}

// TaskStep is a step as the control API shows it.
type TaskStep struct {
	Number     int             `json:"number"`
	Hash       string          `json:"hash"`
	Request    CallInfo        `json:"request"`
	State      core.StepState  `json:"state"`
	Response   *CallResponse   `json:"response"`
	Value      json.RawMessage `json:"value"`
	Tokens     int             `json:"tokens"`
	Turn       uint64          `json:"turn"`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt time.Time       `json:"finished_at"`
}

// CallInfo is the request of a step as the control API shows it.
type CallInfo struct {
	Kind core.StepKind `json:"kind"`
	Name string        `json:"name"`
	Call
}

// CallResponse is the saved response of a step.
type CallResponse struct {
	StatusCode  int         `json:"status_code"`
	Header      http.Header `json:"header"` // only the Content-Type
	Body        string      `json:"body"`
	BodyBase64  []byte      `json:"body_base64"`
	BodyOmitted bool        `json:"body_omitted"`
}

// Bytes returns the body, whichever way it was encoded.
func (r CallResponse) Bytes() []byte {
	if r.BodyBase64 != nil {
		return r.BodyBase64
	}
	return []byte(r.Body)
}

// Reply decodes the answer of a test Service. It is zero for other bodies.
func (r CallResponse) Reply() Reply { return Response{Body: r.Bytes()}.Reply() }

// TaskDetails is the reply of GET /api/v1/tasks/{id}.
type TaskDetails struct {
	Task  Task       `json:"task"`
	Steps []TaskStep `json:"steps"`
}

// TaskList is the reply of GET /api/v1/tasks.
type TaskList struct {
	Tasks  []Task                 `json:"tasks"`
	Counts map[core.TaskState]int `json:"counts"`
}

// TaskStart is the body of POST /api/v1/tasks.
type TaskStart struct {
	Agent  string          `json:"agent"`
	Input  json.RawMessage `json:"input"`
	Key    string          `json:"key,omitempty"`
	Limits TaskLimits      `json:"limits"`
}

// TaskLimits are the limits of a start request or of an agent. Zero fields are
// left out.
type TaskLimits struct {
	MaxSteps          int `json:"max_steps,omitempty"`
	MaxTokens         int `json:"max_tokens,omitempty"`
	MaxRuntimeSeconds int `json:"max_runtime_seconds,omitempty"`
}

// StartTask starts a task. created is false if the key found an earlier one.
func (a *API) StartTask(ctx context.Context, s TaskStart) (task Task, created bool, err error) {
	raw, status, err := a.send(ctx, http.MethodPost, "/api/v1/tasks", s, nil)
	if err != nil {
		return Task{}, false, err
	}
	if err := json.Unmarshal(raw, &task); err != nil {
		return Task{}, false, fmt.Errorf("decode the started task %q: %w", truncate(raw), err)
	}
	if task.ID == "" {
		return Task{}, false, fmt.Errorf("the reply to a start names no task: %q", truncate(raw))
	}
	return task, status == http.StatusCreated, nil
}

// Tasks lists the tasks.
func (a *API) Tasks(ctx context.Context, limit int) (TaskList, error) {
	return get[TaskList](ctx, a, "/api/v1/tasks?limit="+strconv.Itoa(limit))
}

func taskPath(id string) string { return "/api/v1/tasks/" + url.PathEscape(id) }

// Task returns a task with its steps.
func (a *API) Task(ctx context.Context, id string) (TaskDetails, error) {
	return get[TaskDetails](ctx, a, taskPath(id))
}

// CancelTask cancels a task.
func (a *API) CancelTask(ctx context.Context, id string) error {
	return a.Do(ctx, http.MethodPost, taskPath(id)+"/cancel", struct{}{}, nil)
}

// DecideStep approves or refuses a waiting step.
func (a *API) DecideStep(ctx context.Context, id string, step int, hash string, approve bool) error {
	return a.Do(ctx, http.MethodPost, fmt.Sprintf("%s/steps/%d/decide", taskPath(id), step),
		map[string]any{"hash": hash, "approve": approve}, nil)
}

// RegisterAgent registers a running agent copy on node. Zero limits mean the
// defaults.
func (a *API) RegisterAgent(ctx context.Context, node core.NodeID, s *Service, limits TaskLimits) (CopyInfo, error) {
	spec := struct {
		Enabled bool `json:"enabled"`
		TaskLimits
	}{true, limits}
	var out CopyInfo
	err := a.Do(ctx, http.MethodPost, "/api/v1/services", map[string]any{
		"service": s.Name, "node_id": node, "address": "127.0.0.1", "port": s.Port, "health_path": "/health", "agent": spec,
	}, &out)
	return out, err
}

// Login opens a session that all later calls of a use. Do not call it while
// other calls run.
func (a *API) Login(ctx context.Context, password string) error {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return fmt.Errorf("create a cookie jar: %w", err)
	}
	a.http.Jar = jar
	return a.Do(ctx, http.MethodPost, "/api/v1/login", map[string]string{"password": password}, nil)
}

// CheckTask compares the steps of a task with what the tools have really done:
// no gaps, one execution per finished call, none for a call that was not
// allowed, and results that are those the tool recorded. repeatable names the
// calls that may run more than once. Calls settled by an operator do not fit.
func CheckTask(d TaskDetails, l *Ledger, repeatable func(Call) bool) []error {
	var errs []error
	if d.Task.Steps != len(d.Steps) {
		errs = append(errs, fmt.Errorf("the task counts %d steps but lists %d", d.Task.Steps, len(d.Steps)))
	}
	tokens := 0
	for i, s := range d.Steps {
		tokens += s.Tokens
		if s.Number != i+1 {
			errs = append(errs, fmt.Errorf("step %d is listed at position %d", s.Number, i+1))
		}
		if i < len(d.Steps)-1 && s.State != core.StepDone && s.State != core.StepRefused {
			errs = append(errs, fmt.Errorf("step %d is %s although step %d exists", s.Number, s.State, s.Number+1))
		}
		if err := checkStep(d.Task.ID, s, l, repeatable); err != nil {
			errs = append(errs, fmt.Errorf("step %d: %w", s.Number, err))
		}
	}
	if d.Task.Tokens != tokens {
		errs = append(errs, fmt.Errorf("the task counts %d tokens, its steps %d", d.Task.Tokens, tokens))
	}
	return errs
}

func checkStep(taskID string, s TaskStep, l *Ledger, repeatable func(Call) bool) error {
	if s.Request.Kind == core.StepValue {
		if s.State != core.StepDone || s.Value == nil {
			return fmt.Errorf("a value is %s with %q", s.State, s.Value)
		}
		return nil
	}
	key := core.StepKey(taskID, s.Number)
	runs := l.Executions(key)
	if len(runs) > 1 && !repeatable(s.Request.Call) {
		return fmt.Errorf("the tool ran %d times: %+v", len(runs), runs)
	}
	switch s.State {
	case core.StepStarted:
		return nil
	case core.StepWaitingApproval, core.StepRefused:
		if n := l.Arrivals(key); n > 0 {
			return fmt.Errorf("the call is %s but reached the tool %d times", s.State, n)
		}
		return nil
	case core.StepDone:
	}
	if s.Response == nil || len(runs) == 0 {
		return fmt.Errorf("it is %s with the response %+v after %d executions", s.State, s.Response, len(runs))
	}
	for _, e := range runs {
		if s.Response.StatusCode == e.Status && (s.Response.BodyOmitted || s.Response.Reply().ExecutionID == e.ID) {
			return nil
		}
	}
	return fmt.Errorf("the saved result %d %.200q is not what the tool recorded: %+v", s.Response.StatusCode, s.Response.Bytes(), runs)
}
