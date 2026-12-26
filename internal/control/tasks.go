package control

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	// maxFeedTasks limits the tasks in a snapshot of the live feed.
	maxFeedTasks = 100
	// maxListedReason is the length of a task's reason in a list, in bytes. It
	// can be a text of the agent.
	maxListedReason = 300
	maxTaskKey      = 255
)

// taskView is a task as the API shows it. The owner's session is internal.
type taskView struct {
	core.Task
	OwnerSession *struct{} `json:"owner_session,omitempty"` // hides the field of Task
	OwnerName    string    `json:"owner_name,omitempty"`
}

// listedTask leaves out what can be large.
type listedTask struct {
	taskView
	Input  *struct{} `json:"input,omitempty"`
	Result *struct{} `json:"result,omitempty"`
}

// The body of a call is text, or Base64 if it is not UTF-8: JSON would change
// such bytes. The fields hide those of the embedded types.
type stepRequestView struct {
	core.StepRequest
	Body       string `json:"body,omitempty"`
	BodyBase64 []byte `json:"body_base64,omitempty"`
}

type savedResponseView struct {
	core.SavedResponse
	Header     http.Header `json:"header,omitempty"`
	Body       string      `json:"body,omitempty"`
	BodyBase64 []byte      `json:"body_base64,omitempty"`
}

func viewBody(b []byte) (text string, binary []byte) {
	if utf8.Valid(b) {
		return string(b), nil
	}
	return "", b
}

type stepView struct {
	core.Step
	Request  stepRequestView    `json:"request"`
	Response *savedResponseView `json:"response,omitempty"`
}

func viewStep(st core.Step) stepView {
	v := stepView{Step: st, Request: stepRequestView{StepRequest: st.Request}}
	v.Request.Body, v.Request.BodyBase64 = viewBody(st.Request.Body)
	if r := st.Response; r != nil {
		v.Response = &savedResponseView{SavedResponse: *r}
		v.Response.Body, v.Response.BodyBase64 = viewBody(r.Body)
		// Other headers, such as cookies, can hold secrets.
		if ct := r.Header.Values("Content-Type"); len(ct) > 0 {
			v.Response.Header = http.Header{"Content-Type": ct}
		}
	}
	return v
}

func (s *Server) viewTask(t core.Task) taskView {
	owner, _ := s.opts.Store.Node(t.OwnerNode)
	return taskView{Task: t, OwnerName: owner.Name}
}

func waitsForPerson(t core.Task) bool {
	return t.State == core.TaskWaitingApproval || t.State == core.TaskWaitingOutcome
}

// listTasks returns the first tasks, those that wait for a person before all
// others, and how many there are in each state.
func (s *Server) listTasks(limit int) ([]listedTask, map[core.TaskState]int) {
	tasks := slices.Clone(s.opts.Tasks.List())
	counts := map[core.TaskState]int{}
	for _, t := range tasks {
		counts[t.State]++
	}
	slices.SortStableFunc(tasks, func(a, b core.Task) int {
		rank := func(t core.Task) int {
			if waitsForPerson(t) {
				return 0
			}
			return 1
		}
		return cmp.Compare(rank(a), rank(b))
	})
	views := make([]listedTask, 0, min(limit, len(tasks)))
	for _, t := range tasks[:min(limit, len(tasks))] {
		t.Reason = cut(t.Reason, maxListedReason)
		views = append(views, listedTask{taskView: s.viewTask(t)})
	}
	return views, counts
}

// cut shortens text to at most limit bytes, and says so with an ellipsis.
func cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "…"
}

func (s *Server) getTasks(w http.ResponseWriter, r *http.Request) error {
	limit, err := listLimit(r)
	if err != nil {
		return err
	}
	tasks, counts := s.listTasks(limit)
	return writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks, "counts": counts})
}

func (s *Server) startTask(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Agent  string          `json:"agent"`
		Input  json.RawMessage `json:"input"`
		Key    string          `json:"key"`
		Limits core.TaskLimits `json:"limits"`
	}
	if err := readJSON(w, r, core.MaxStepResult+bodyLimit, &in); err != nil {
		return err
	}
	switch {
	case in.Agent == "":
		return badRequest("agent is missing")
	case len(in.Input) == 0:
		return badRequest("input is missing; send null if the agent needs none")
	case len(in.Input) > core.MaxStepResult:
		return &apiError{http.StatusRequestEntityTooLarge, "body_too_large",
			fmt.Sprintf("the input is over %d bytes", core.MaxStepResult)}
	case len(in.Key) > maxTaskKey:
		return badRequest("key must have at most %d characters", maxTaskKey)
	case in.Limits.MaxSteps < 0 || in.Limits.MaxTokens < 0 || in.Limits.MaxRuntimeSeconds < 0:
		return badRequest("limits must not be negative")
	}
	// Start does not say whether the key repeats, so compare with what this
	// node knew before.
	known := map[string]bool{}
	if in.Key != "" {
		for _, t := range s.opts.Tasks.List() {
			known[t.ID] = true
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	task, err := s.opts.Tasks.Start(ctx, core.StartTask{Agent: in.Agent, Input: in.Input, Key: in.Key, Limits: in.Limits})
	if err != nil {
		return err
	}
	status := http.StatusCreated
	if known[task.ID] {
		status = http.StatusOK
	}
	return writeJSON(w, status, s.viewTask(task))
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) error {
	task, steps, ok := s.opts.Tasks.Get(r.PathValue("id"))
	if !ok {
		return errNoTask
	}
	views := make([]stepView, 0, len(steps))
	for _, st := range steps {
		views = append(views, viewStep(st))
	}
	return writeJSON(w, http.StatusOK, map[string]any{"task": s.viewTask(task), "steps": views})
}

var errNoTask = &apiError{http.StatusNotFound, "not_found", "there is no such task; tasks are removed 24 hours after they end"}

func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.opts.Tasks.Cancel(ctx, r.PathValue("id")); err != nil {
		return err
	}
	return noContent(w)
}

func (s *Server) decideStep(w http.ResponseWriter, r *http.Request) error {
	number, err := strconv.Atoi(r.PathValue("n"))
	if err != nil || number < 1 {
		return badRequest("the step must be a number from 1")
	}
	var in struct {
		Hash    string `json:"hash"`
		Approve *bool  `json:"approve"`
	}
	if err := readJSON(w, r, bodyLimit, &in); err != nil {
		return err
	}
	if strings.TrimSpace(in.Hash) == "" {
		return badRequest("hash is missing; it names the request that was shown")
	}
	if in.Approve == nil {
		return badRequest("approve must be true or false")
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.opts.Tasks.Decide(ctx, r.PathValue("id"), number, in.Hash, *in.Approve); err != nil {
		return err
	}
	return noContent(w)
}

// withDefaults fills the limits that a caller left out. In MaxTokens, 0
// already means no limit.
func withDefaults(a core.AgentSpec) core.AgentSpec {
	if a.Enabled {
		a.MaxSteps = cmp.Or(a.MaxSteps, core.DefaultTaskSteps)
		a.MaxRuntimeSeconds = cmp.Or(a.MaxRuntimeSeconds, int(core.DefaultTaskRuntime/time.Second))
	}
	return a
}
