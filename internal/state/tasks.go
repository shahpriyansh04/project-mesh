package state

import (
	"bytes"
	"cmp"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Limits of all tasks together. Every node holds them in memory. Like the
// limits in core they are part of the state machine.
const (
	maxOpenTasks    = 1000
	maxAllTaskBytes = 256 << 20 // beyond it no task starts
	// maxRunningTaskBytes leaves the running tasks room to finish. Beyond it no
	// further step starts.
	maxRunningTaskBytes = 512 << 20
	maxFruitlessRuns    = 5
	// maxReason limits the text an agent gives for its failure, in bytes.
	maxReason = 1000
)

// task is a saved task. It is never changed after it is stored: edit returns a
// copy to change and put back.
type task struct {
	taskMeta
	steps []*step
	// bytes is the size of the input, the result, and all requests and answers.
	bytes int
}

// taskMeta is a task without its steps, as a snapshot holds it.
type taskMeta struct {
	core.Task
	// Token proves to the step API that a call comes from the latest turn.
	Token string `json:"token,omitempty"`
	// Asked are the limits in the start request, to recognize a repeat.
	Asked core.TaskLimits `json:"asked"`
	// Progress is set once a step was finished in the current turn.
	Progress bool `json:"progress,omitempty"`
}

type step struct {
	core.Step
	Approved bool `json:"approved,omitempty"` // by a person
}

func (s *step) finished() bool { return s.State == core.StepDone || s.State == core.StepRefused }

func (s *step) size() int {
	r := s.Request
	n := len(r.Service) + len(r.Method) + len(r.Path) + len(r.ContentType) + len(r.Body) + len(r.Name) + len(s.Value)
	return n + responseSize(s.Response)
}

func responseSize(r *core.SavedResponse) int {
	if r == nil {
		return 0
	}
	n := len(r.Body)
	for name, values := range r.Header {
		n += len(name)
		for _, v := range values {
			n += len(v)
		}
	}
	return n
}

// edit never moves UpdatedAt back, as a delayed command or a slow clock would.
// So whatever is purged was also created before the cutoff, and a duplicate of
// its start request is recognized as too old.
func (t *task) edit(now time.Time) *task {
	out := *t
	if now.After(out.UpdatedAt) {
		out.UpdatedAt = now
	}
	return &out
}

// last returns the latest step or nil. Only that one can be unfinished.
func (t *task) last() *step {
	if len(t.steps) == 0 {
		return nil
	}
	return t.steps[len(t.steps)-1]
}

func (t *task) step(number int) *step {
	if number < 1 || number > len(t.steps) {
		return nil
	}
	return t.steps[number-1]
}

// addStep appends to the shared array. That is safe, because only the latest
// version of a task is ever edited and the earlier ones are shorter.
func (t *task) addStep(s *step) {
	t.steps = append(t.steps, s)
	t.Steps = len(t.steps)
	t.bytes += s.size()
}

func (t *task) replaceStep(s *step) {
	t.bytes += s.size() - t.steps[s.Number-1].size()
	t.steps = slices.Clone(t.steps)
	t.steps[s.Number-1] = s
}

func (t *task) runtime(now time.Time) time.Duration {
	total := time.Duration(t.RuntimeMS) * time.Millisecond
	if !t.RunningSince.IsZero() {
		total += max(0, now.Sub(t.RunningSince))
	}
	return total
}

func (t *task) outOfTime(now time.Time) bool {
	return t.runtime(now) >= time.Duration(t.Limits.MaxRuntimeSeconds)*time.Second
}

// leave ends the current turn, if there is one, and moves to another state.
func (t *task) leave(to core.TaskState, reason string, now time.Time) {
	t.RuntimeMS = t.runtime(now).Milliseconds()
	t.RunningSince, t.WaitingSince = time.Time{}, time.Time{}
	t.State, t.Reason = to, reason
	if to == core.TaskWaitingApproval || to == core.TaskWaitingOutcome {
		t.WaitingSince = now
	}
}

// queue lets the task wait for its next owner, unless its time is used up.
func (t *task) queue(now time.Time) {
	t.leave(core.TaskQueued, "", now)
	if t.outOfTime(now) {
		t.leave(core.TaskFailed, reasonTime, now)
	}
}

func (d *data) putTask(t *task) {
	if old := d.tasks[t.ID]; old != nil {
		d.taskBytes -= old.bytes
	}
	d.taskBytes += t.bytes
	d.tasks[t.ID] = t
	if t.State.Final() {
		delete(d.openTasks, t.ID)
	} else {
		d.openTasks[t.ID] = struct{}{}
	}
}

func (d *data) task(id string) (*task, error) {
	t, ok := d.tasks[id]
	if !ok {
		return nil, fmt.Errorf("%w: task %q", core.ErrNotFound, id)
	}
	return t, nil
}

// SplitStepPath splits the path of a step into its decoded and escaped form
// and its query. It refuses spellings such as "//" and "/../" that a service
// may take for another path, since they would avoid the rule of that path.
func SplitStepPath(p string) (path, escaped, query string, err error) {
	for i := range len(p) {
		if p[i] <= ' ' || p[i] > '~' || p[i] == '#' {
			return "", "", "", fmt.Errorf("%w: the path of a step must be percent-encoded, without a fragment", core.ErrInvalid)
		}
	}
	escaped, query, _ = strings.Cut(p, "?")
	path, uerr := url.PathUnescape(escaped)
	if uerr != nil || !utf8.ValidString(path) || !strings.HasPrefix(path, "/") {
		return "", "", "", fmt.Errorf("%w: the path of a step must start with / and be valid", core.ErrInvalid)
	}
	// net/url sends a path with a character that needs an escape in its own
	// spelling, in which "%2F" becomes "/". People approve what they are shown.
	if (&url.URL{Path: path, RawPath: escaped}).EscapedPath() != escaped {
		return "", "", "", fmt.Errorf("%w: the path of a step has a character that must be percent-encoded", core.ErrInvalid)
	}
	segments := strings.Split(path[1:], "/")
	for i, s := range segments {
		if s == "." || s == ".." || (s == "" && i < len(segments)-1) {
			return "", "", "", fmt.Errorf("%w: the path of a step must not have empty or dot segments", core.ErrInvalid)
		}
	}
	return path, escaped, query, nil
}

// StepRecordKey returns the key of the idempotency record that protects a step.
func StepRecordKey(taskID string, s core.Step) core.RecordKey {
	path, _, _, _ := SplitStepPath(s.Request.Path) // checked before the step was saved
	return core.RecordKey{
		Service: s.Request.Service, Method: s.Request.Method, Path: path, Key: core.StepKey(taskID, s.Number),
	}
}

// ofTask reports whether a record protects a step of an existing task.
func (d *data) ofTask(key core.RecordKey) bool {
	rest, ok := strings.CutPrefix(key.Key, core.TaskKeyPrefix)
	i := strings.LastIndexByte(rest, '-')
	if !ok || i < 0 {
		return false
	}
	_, ok = d.tasks[rest[:i]]
	return ok
}

// shareBody lets a step use the body of its record, so that it is in memory
// only once.
func (d *data) shareBody(taskID string, s *step) {
	if s.Request.Kind != core.StepCall || s.Response == nil || len(s.Response.Body) == 0 {
		return
	}
	r := d.records[StepRecordKey(taskID, s.Step)]
	if r != nil && r.Response != nil && bytes.Equal(r.Response.Body, s.Response.Body) {
		s.Response.Body = r.Response.Body
	}
}

// TaskStatus is what the scheduler, the runners and the step API need to know
// about a task. The bodies in it are shared: do not modify them.
type TaskStatus struct {
	core.Task
	// Token belongs to the latest turn. It is a secret.
	Token string
	// Last is the latest step. Its number is 0 if there is none.
	Last core.Step
}

func (t *task) status() TaskStatus {
	out := TaskStatus{Task: t.Task, Token: t.Token}
	if last := t.last(); last != nil {
		out.Last = last.Step
	}
	return out
}

// TaskStatus returns the status of one task.
func (s *Store) TaskStatus(id string) (TaskStatus, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.d.tasks[id]
	if !ok {
		return TaskStatus{}, false
	}
	return t.status(), true
}

// OpenTasks returns every task that is not final, oldest first.
func (s *Store) OpenTasks() []TaskStatus {
	return s.taskStatuses(func(*task) bool { return true })
}

// RunningTasks returns the tasks whose current turn belongs to the given
// process, oldest first.
func (s *Store) RunningTasks(node core.NodeID, session string) []TaskStatus {
	return s.taskStatuses(func(t *task) bool {
		return t.State == core.TaskRunning && t.OwnerNode == node && t.OwnerSession == session
	})
}

func (s *Store) taskStatuses(include func(*task) bool) []TaskStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []TaskStatus
	for id := range s.d.openTasks {
		if t := s.d.tasks[id]; include(t) {
			out = append(out, t.status())
		}
	}
	slices.SortFunc(out, func(a, b TaskStatus) int { return compareTasks(&a.Task, &b.Task) })
	return out
}

func compareTasks(a, b *core.Task) int {
	return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
}

// Tasks returns all tasks, newest first. Inputs and results are shared: do not
// modify them.
func (s *Store) Tasks() []core.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]core.Task, 0, len(s.d.tasks))
	for _, t := range s.d.tasks {
		out = append(out, t.Task)
	}
	slices.SortFunc(out, func(a, b core.Task) int { return compareTasks(&b, &a) })
	return out
}

// Task returns a task with its steps in order. The bodies are shared: do not
// modify them.
func (s *Store) Task(id string) (core.Task, []core.Step, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.d.tasks[id]
	if !ok {
		return core.Task{}, nil, false
	}
	steps := make([]core.Step, len(t.steps))
	for i, st := range t.steps {
		steps[i] = st.Step
	}
	return t.Task, steps, true
}

// OldestFinalTask returns the last update time of the oldest final task.
func (s *Store) OldestFinalTask() (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var oldest time.Time
	found := false
	for _, t := range s.d.tasks {
		if t.State.Final() && (!found || t.UpdatedAt.Before(oldest)) {
			oldest, found = t.UpdatedAt, true
		}
	}
	return oldest, found
}
