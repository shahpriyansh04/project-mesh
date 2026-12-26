package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
)

// Script is the code of an agent. It runs from its start in every turn, so it
// must take its steps in the same order each time. Its return value becomes the
// result of the task, or the reason of a failure for an AgentError.
//
// The context ends when the copy crashes, and for a script made with Add also
// when the mesh closes the connection. A step that tells the agent to stop ends
// the script by a panic that the Agent recovers.
type Script func(ctx context.Context, r *Run) any

// AgentError is a result that fails the task for good.
type AgentError string

// Playbook holds the scripts of all copies of an agent. A task names its script
// in the input, so one agent can serve many tests.
type Playbook struct {
	mu       sync.Mutex
	scripts  map[string]play
	runs     map[string][]RunInfo // by task ID, in the order they began
	problems []string
}

type play struct {
	script   Script
	stubborn bool
}

// RunInfo describes one call of an agent.
type RunInfo struct {
	Turn    uint64
	Copy    string
	Started time.Time
}

// NewPlaybook returns an empty playbook.
func NewPlaybook() *Playbook {
	return &Playbook{scripts: map[string]play{}, runs: map[string][]RunInfo{}}
}

// Add stores a script and returns the input of a task that runs it.
func (p *Playbook) Add(s Script) json.RawMessage { return p.add(play{script: s}) }

// AddStubborn is Add for an agent that ignores a closed connection. It goes on
// with its old token until its copy crashes.
func (p *Playbook) AddStubborn(s Script) json.RawMessage {
	return p.add(play{script: s, stubborn: true})
}

func (p *Playbook) add(s play) json.RawMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	name := "script-" + strconv.Itoa(len(p.scripts)+1)
	p.scripts[name] = s
	return json.RawMessage(`{"script":"` + name + `"}`)
}

// Runs returns the calls of the agent for a task.
func (p *Playbook) Runs(taskID string) []RunInfo {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.runs[taskID])
}

// Problems lists the step answers that a correct mesh does not give to a
// script that repeats its steps.
func (p *Playbook) Problems() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.problems)
}

func (p *Playbook) begin(r *Run) (play, bool) {
	var in struct{ Script string }
	if json.Unmarshal(r.Input, &in) != nil {
		return play{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.scripts[in.Script]
	p.runs[r.TaskID] = append(p.runs[r.TaskID], RunInfo{Turn: r.Turn, Copy: r.copied, Started: time.Now()})
	return s, ok
}

func (p *Playbook) problem(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.problems = append(p.problems, fmt.Sprintf(format, args...))
}

// Agent is an in-process copy of an agent. It serves POST /run with the scripts
// of its playbook and can be crashed, restarted and made unhealthy like any
// Service.
type Agent struct {
	*Service
	book *Playbook

	mu   sync.Mutex
	over bool // the test has ended
	busy sync.WaitGroup
}

// NewAgent starts a copy of the named agent. It ends with the test, which also
// waits for its scripts.
func NewAgent(tb TB, name, copyName string, book *Playbook) *Agent {
	tb.Helper()
	a := &Agent{Service: NewService(tb, name, copyName, NewLedger()), book: book}
	a.Handle("POST /run", a.serveRun)
	tb.Cleanup(func() {
		a.mu.Lock()
		a.over = true
		a.mu.Unlock()
		a.Crash()
		a.busy.Wait()
	})
	return a
}

func (a *Agent) enter() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.over {
		a.busy.Add(1)
	}
	return !a.over
}

func (a *Agent) serveRun(w http.ResponseWriter, req *http.Request) {
	if !a.enter() {
		panic(http.ErrAbortHandler)
	}
	defer a.busy.Done()
	r := &Run{book: a.book, copied: a.Copy, client: newHTTPClient(Patience)}
	if err := json.NewDecoder(req.Body).Decode(r); err != nil || r.TaskID == "" || r.Turn == 0 || r.Token == "" || r.StepsURL == "" {
		a.book.problem("%s got an incomplete call: %+v, %v", a.Copy, r, err)
		http.Error(w, "incomplete call", http.StatusBadRequest)
		return
	}
	s, ok := a.book.begin(r)
	if !ok {
		a.book.problem("%s got an input without a script: %s", a.Copy, r.Input)
		http.Error(w, "unknown script", http.StatusBadRequest)
		return
	}
	ctx := req.Context()
	r.stubborn = s.stubborn
	if s.stubborn {
		var stop context.CancelFunc
		ctx, stop = untilCrash(ctx)
		defer stop()
	}
	answerRun(w, func() any { return s.script(ctx, r) })
}

// untilCrash returns a context that outlives the request, but not the copy.
func untilCrash(ctx context.Context) (context.Context, context.CancelFunc) {
	crashed, _ := ctx.Value(crashedKey{}).(<-chan struct{})
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	go func() {
		select {
		case <-crashed:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// runEnd is the panic value that ends a script early.
type runEnd struct {
	status int // of the answer to the mesh; 0 breaks the connection
}

func answerRun(w http.ResponseWriter, script func() any) {
	defer func() {
		switch end := recover().(type) {
		case nil:
		case runEnd:
			switch end.status {
			case 0:
				panic(http.ErrAbortHandler)
			case http.StatusOK:
				writeJSON(w, end.status, map[string]bool{"paused": true})
			default:
				http.Error(w, "the agent gave up", end.status)
			}
		default:
			panic(end)
		}
	}()
	result := script()
	if text, failed := result.(AgentError); failed {
		writeJSON(w, http.StatusOK, map[string]string{"error": string(text)})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": result})
}

// Run is one turn of a task, as the agent sees it.
type Run struct {
	TaskID   string          `json:"task_id"`
	Turn     uint64          `json:"turn"`
	Input    json.RawMessage `json:"input"`
	Token    string          `json:"token"`
	StepsURL string          `json:"steps_url"`

	book   *Playbook
	copied string
	client *http.Client
	// stubborn is set for an agent that may outlive its turn, and even the
	// process of its node, which then no longer knows the token.
	stubborn bool
	last     int // number of the last step
}

// Agent returns the name of the copy that runs the turn.
func (r *Run) Agent() string { return r.copied }

// Call is a request to a service, made as a step.
type Call struct {
	Service     string `json:"service"`
	Method      string `json:"method"`
	Path        string `json:"path"`
	ContentType string `json:"content_type,omitempty"`
	Body        string `json:"body,omitempty"`
	BodyBase64  []byte `json:"body_base64,omitempty"`
}

// Value is something the agent wants to keep, saved as a step.
type Value struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

// StepAnswer is the mesh's answer to a step.
type StepAnswer struct {
	HTTPStatus int    `json:"-"`
	MeshError  string `json:"-"`

	Status   string          `json:"status"` // "done" or "refused"
	Replayed bool            `json:"replayed"`
	Response *CallResponse   `json:"response"`
	Value    json.RawMessage `json:"value"`
}

// Refused reports whether a person refused the step.
func (a StepAnswer) Refused() bool { return a.Status == "refused" }

// String describes the answer in failure messages.
func (a StepAnswer) String() string {
	s := fmt.Sprintf("%d %s=%q status=%q replayed=%t value=%.100s", a.HTTPStatus, HeaderError, a.MeshError, a.Status, a.Replayed, a.Value)
	if a.Response != nil {
		s += fmt.Sprintf(" response=%d %.200q", a.Response.StatusCode, a.Response.Bytes())
	}
	return s
}

// Send sends step n once and returns whatever the mesh answers. step is a Call
// or a Value.
func (r *Run) Send(ctx context.Context, n int, step any) (StepAnswer, error) {
	return r.SendAs(ctx, "Bearer "+r.Token, n, step)
}

// SendAs is Send with another Authorization header, or none if it is empty.
func (r *Run) SendAs(ctx context.Context, authorization string, n int, step any) (StepAnswer, error) {
	kind := "call"
	if _, ok := step.(Value); ok {
		kind = "value"
	}
	raw, err := json.Marshal(map[string]any{kind: step})
	if err != nil {
		return StepAnswer{}, fmt.Errorf("encode step %d: %w", n, err)
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if authorization != "" {
		header.Set("Authorization", authorization)
	}
	resp, err := SendTo(ctx, r.client, r.StepsURL, Request{Path: "/" + strconv.Itoa(n), Body: raw, Header: header})
	if err != nil {
		return StepAnswer{}, err
	}
	out := StepAnswer{HTTPStatus: resp.Status, MeshError: resp.MeshError()}
	if resp.Status == http.StatusOK {
		if err := json.Unmarshal(resp.Body, &out); err != nil {
			return StepAnswer{}, fmt.Errorf("decode the answer to step %d: %w", n, err)
		}
	}
	return out, nil
}

const (
	firstRetry = 100 * time.Millisecond
	lastRetry  = time.Second
)

// Until sends step n, as AGENT_TASKS.md asks an agent to, until there is an
// answer other than 503. ok is false if ctx has ended first.
func (r *Run) Until(ctx context.Context, n int, step any) (answer StepAnswer, ok bool) {
	for delay := firstRetry; ; delay = min(2*delay, lastRetry) {
		answer, err := r.Send(ctx, n, step)
		if err == nil && answer.HTTPStatus != http.StatusServiceUnavailable {
			return answer, true
		}
		if !sleep(ctx.Done(), delay) {
			return StepAnswer{}, false
		}
	}
}

// Do takes the next step. It returns a finished or refused step, and otherwise
// ends the run.
func (r *Run) Do(ctx context.Context, step any) StepAnswer {
	r.last++
	answer, ok := r.Until(ctx, r.last, step)
	switch {
	case !ok:
		r.Drop()
	case answer.HTTPStatus == http.StatusOK && (answer.Status == "done" || answer.Refused()):
	case answer.HTTPStatus == http.StatusConflict, answer.HTTPStatus == http.StatusUnauthorized && r.stubborn:
		panic(runEnd{http.StatusOK})
	default:
		r.book.problem("task %s, turn %d: step %d was answered with %s", r.TaskID, r.Turn, r.last, answer)
		r.Abandon()
	}
	return answer
}

// Post makes a POST with a small JSON body as the next step.
func (r *Run) Post(ctx context.Context, service, path, body string) StepAnswer {
	return r.Do(ctx, Call{Service: service, Method: http.MethodPost, Path: path, ContentType: "application/json", Body: body})
}

// Keep saves a value as the next step and returns the one that was saved first.
func (r *Run) Keep(ctx context.Context, name string, v any) json.RawMessage {
	return r.Do(ctx, Value{Name: name, Value: v}).Value
}

// Abandon ends the run with an answer that is no result.
func (r *Run) Abandon() { panic(runEnd{http.StatusInternalServerError}) }

// Drop ends the run by breaking the connection.
func (r *Run) Drop() { panic(runEnd{}) }

// Hold waits at a gate. The run ends if ctx ends first.
func (r *Run) Hold(ctx context.Context, g *Gate) {
	g.arrive()
	select {
	case <-g.open:
	case <-ctx.Done():
		r.Drop()
	}
}

// Gate stops a script until the test lets it go on.
type Gate struct {
	reached, open chan struct{}
	once, opened  sync.Once
}

// NewGate returns a closed gate.
func NewGate() *Gate { return &Gate{reached: make(chan struct{}), open: make(chan struct{})} }

func (g *Gate) arrive() { g.once.Do(func() { close(g.reached) }) }

// Open lets the script pass, now and later.
func (g *Gate) Open() { g.opened.Do(func() { close(g.open) }) }

// WaitReached waits until a script stands at the gate.
func (g *Gate) WaitReached(tb TB) {
	tb.Helper()
	Eventually(tb, Patience, "the agent reaches the gate", func() error {
		select {
		case <-g.reached:
			return nil
		default:
			return errors.New("it is not there yet")
		}
	})
}
