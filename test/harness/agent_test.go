package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// fakeSteps answers the step API from memory. It knows a single task and just
// enough of the contract to try the agent out.
type fakeSteps struct {
	mu     sync.Mutex
	token  string
	reject []string // codes for the next requests, before anything else
	steps  []string // the bodies of the saved steps
	auth   []string
}

func (f *fakeSteps) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fail := func(status int, code string) {
		w.Header().Set(HeaderError, code)
		w.WriteHeader(status)
	}
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	if len(f.reject) > 0 {
		code := f.reject[0]
		f.reject = f.reject[1:]
		fail(map[string]int{"no_quorum": 503, "task_paused": 409, "not_owner": 409, "step_mismatch": 422}[code], code)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		fail(401, "bad_token")
		return
	}
	var n int
	if _, err := fmt.Sscanf(r.URL.Path, "/_mesh/tasks/t1/steps/%d", &n); err != nil || n > len(f.steps)+1 {
		fail(400, "bad_request")
		return
	}
	var in struct {
		Call  *Call
		Value *struct {
			Name  string
			Value json.RawMessage
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || (in.Call == nil) == (in.Value == nil) {
		fail(400, "bad_request")
		return
	}
	replayed := n <= len(f.steps)
	if in.Value != nil {
		if !replayed {
			f.steps = append(f.steps, string(in.Value.Value))
		}
		writeJSON(w, 200, map[string]any{"status": "done", "replayed": replayed, "value": json.RawMessage(f.steps[n-1])})
		return
	}
	if !replayed {
		f.steps = append(f.steps, in.Call.Method+" "+in.Call.Path+" "+in.Call.Body)
	}
	writeJSON(w, 200, map[string]any{"status": "done", "replayed": replayed, "response": map[string]any{"status_code": 201, "body": f.steps[n-1]}})
}

func newFakeSteps(t *testing.T) (*fakeSteps, string) {
	f := &fakeSteps{token: "secret"}
	s := httptest.NewServer(f)
	t.Cleanup(s.Close)
	return f, s.URL + "/_mesh/tasks/t1/steps"
}

func callAgent(ctx context.Context, a *Agent, url string, turn int, input json.RawMessage) (Response, error) {
	raw, err := json.Marshal(map[string]any{"task_id": "t1", "turn": turn, "input": input, "token": "secret", "steps_url": url})
	if err != nil {
		return Response{}, err
	}
	return SendTo(ctx, newHTTPClient(10*time.Second), a.URL(), Request{Path: "/run", Body: raw})
}

func TestAgentRunsItsScript(t *testing.T) {
	steps, url := newFakeSteps(t)
	book := NewPlaybook()
	a := NewAgent(t, "trip", "trip-1", book)
	input := book.Add(func(ctx context.Context, r *Run) any {
		kept := r.Keep(ctx, "turn", r.Turn)
		booked := r.Post(ctx, "bookings", "/", `{"flight":"LH1"}`)
		if r.Turn == 1 {
			r.Abandon()
		}
		return map[string]any{"kept": kept, "status": booked.Response.StatusCode, "replayed": booked.Replayed}
	})
	steps.reject = []string{"no_quorum", "no_quorum"}
	if resp, err := callAgent(t.Context(), a, url, 1, input); err != nil || resp.Status != 500 {
		t.Fatalf("an abandoned run: %s, %v", resp, err)
	}
	resp, err := callAgent(t.Context(), a, url, 2, input)
	if err != nil || string(resp.Body) != `{"result":{"kept":1,"replayed":true,"status":201}}` {
		t.Errorf("second turn: %s, %v", resp, err)
	}
	if len(steps.steps) != 2 || steps.steps[1] != `POST / {"flight":"LH1"}` {
		t.Errorf("saved steps %q", steps.steps)
	}
	runs := book.Runs("t1")
	if len(runs) != 2 || runs[1].Turn != 2 || runs[1].Copy != "trip-1" || len(book.Problems()) != 0 {
		t.Errorf("runs %+v, problems %q", runs, book.Problems())
	}
}

func TestAgentAnswers(t *testing.T) {
	step := func(ctx context.Context, r *Run) any { return r.Keep(ctx, "x", 1) }
	for _, tc := range []struct {
		name, reject string
		script       Script
		status       int // 0 for a broken connection
		body         string
		problems     int
	}{
		{"result", "", step, 200, `{"result":1}`, 0},
		{"failure", "", func(context.Context, *Run) any { return AgentError("no seats") }, 200, `{"error":"no seats"}`, 0},
		{"paused", "task_paused", step, 200, `{"paused":true}`, 0},
		{"turn over", "not_owner", step, 200, `{"paused":true}`, 0},
		{"mismatch", "step_mismatch", step, 500, "", 1},
		{"dropped", "", func(_ context.Context, r *Run) any { r.Drop(); return nil }, 0, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps, url := newFakeSteps(t)
			if tc.reject != "" {
				steps.reject = []string{tc.reject}
			}
			book := NewPlaybook()
			resp, err := callAgent(t.Context(), NewAgent(t, "trip", "a", book), url, 1, book.Add(tc.script))
			if (err != nil) != (tc.status == 0) || resp.Status != tc.status || !strings.HasPrefix(string(resp.Body), tc.body) {
				t.Errorf("got %s, %v", resp, err)
			}
			if got := book.Problems(); len(got) != tc.problems {
				t.Errorf("problems %q, want %d", got, tc.problems)
			}
		})
	}
}

func TestAgentSendsOtherTokens(t *testing.T) {
	steps, url := newFakeSteps(t)
	r := &Run{StepsURL: url, Token: "old", client: newHTTPClient(time.Second)}
	for _, auth := range []string{"Bearer old", ""} {
		if got, err := r.SendAs(t.Context(), auth, 1, Value{Name: "x"}); err != nil || got.HTTPStatus != 401 || got.MeshError != "bad_token" {
			t.Errorf("token %q: %s, %v", auth, got, err)
		}
	}
	if len(steps.auth) != 2 || steps.auth[1] != "" {
		t.Errorf("sent %q", steps.auth)
	}
}

// An ordinary agent stops when its connection is closed, a stubborn one only
// when it crashes.
func TestStubbornAgent(t *testing.T) {
	for _, stubborn := range []bool{false, true} {
		t.Run(fmt.Sprint(stubborn), func(t *testing.T) {
			steps, url := newFakeSteps(t)
			book := NewPlaybook()
			a := NewAgent(t, "trip", "a", book)
			gate, after := NewGate(), NewGate()
			ended := make(chan struct{})
			script := func(ctx context.Context, r *Run) any {
				defer close(ended)
				r.Hold(ctx, gate)
				r.Keep(ctx, "late", true)
				r.Hold(ctx, after)
				return nil
			}
			input := book.Add(script)
			if stubborn {
				input = book.AddStubborn(script)
			}
			ctx, hangUp := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = callAgent(ctx, a, url, 1, input) // cut off below
			}()
			gate.WaitReached(t)
			hangUp()
			<-done
			if stubborn {
				gate.Open()
				after.WaitReached(t)
				a.Crash()
			}
			<-ended
			if want := map[bool]int{false: 0, true: 1}[stubborn]; len(steps.steps) != want {
				t.Errorf("%d steps after the connection was closed, want %d", len(steps.steps), want)
			}
		})
	}
}

func TestTaskAPI(t *testing.T) {
	var got []string
	mux := http.NewServeMux()
	reply := func(pattern string, status int, body string) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			var in json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&in) // GET has no body
			got = append(got, r.Method+" "+r.URL.Path+" "+string(in))
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		})
	}
	reply("POST /api/v1/tasks", 201, `{"id":"t1","agent":"trip","state":"queued"}`)
	reply("GET /api/v1/tasks", 200, `{"tasks":[{"id":"t1","owner_name":"node-1"}],"counts":{"running":1}}`)
	reply("GET /api/v1/tasks/t1", 200, `{"task":{"id":"t1","turn":2},"steps":[
		{"number":1,"request":{"kind":"call","service":"bookings","body":"hi"},"response":{"status_code":200,"body_base64":"/w=="}}]}`)
	reply("POST /api/v1/tasks/t1/cancel", 204, "")
	reply("POST /api/v1/tasks/t1/steps/3/decide", 204, "")
	server := httptest.NewServer(mux)
	defer server.Close()
	api := NewAPI(strings.TrimPrefix(server.URL, "http://"))

	task, created, err := api.StartTask(t.Context(), TaskStart{Agent: "trip", Input: json.RawMessage(`{}`), Limits: TaskLimits{MaxSteps: 3}})
	if err != nil || !created || task.ID != "t1" || task.State != core.TaskQueued {
		t.Errorf("start: %+v, %t, %v", task, created, err)
	}
	if list, err := api.Tasks(t.Context(), 5); err != nil || list.Tasks[0].OwnerName != "node-1" || list.Counts[core.TaskRunning] != 1 {
		t.Errorf("list: %+v, %v", list, err)
	}
	d, err := api.Task(t.Context(), "t1")
	if err != nil || d.Task.Turn != 2 || d.Steps[0].Request.Body != "hi" || d.Steps[0].Request.Kind != core.StepCall ||
		string(d.Steps[0].Response.Bytes()) != "\xff" {
		t.Errorf("details: %+v, %v", d, err)
	}
	if err := api.CancelTask(t.Context(), "t1"); err != nil {
		t.Error(err)
	}
	if err := api.DecideStep(t.Context(), "t1", 3, "h", true); err != nil {
		t.Error(err)
	}
	if got[0] != `POST /api/v1/tasks {"agent":"trip","input":{},"limits":{"max_steps":3}}` ||
		got[len(got)-1] != `POST /api/v1/tasks/t1/steps/3/decide {"approve":true,"hash":"h"}` {
		t.Errorf("sent %q", got)
	}
}

func TestCheckTask(t *testing.T) {
	l := NewLedger()
	run := func(n, status int) string {
		e, _ := l.Arrive(core.StepKey("t", n), "a").Act(status)
		return `{"execution_id":"` + e.ID + `"}`
	}
	call := func(n int, state core.StepState, path, body string) TaskStep {
		s := TaskStep{Number: n, State: state, Request: CallInfo{Kind: core.StepCall, Call: Call{Path: path}}}
		if body != "" {
			s.Response = &CallResponse{StatusCode: 201, Body: body}
		}
		return s
	}
	once := run(1, 201)
	run(2, 201)
	again := run(2, 201)
	repeatable := func(c Call) bool { return c.Path == "/model" }
	for _, tc := range []struct {
		name  string
		steps []TaskStep
		count int
		want  int
	}{
		{"correct", []TaskStep{call(1, core.StepDone, "/book", once), call(2, core.StepDone, "/model", again),
			{Number: 3, State: core.StepDone, Request: CallInfo{Kind: core.StepValue}, Value: json.RawMessage("1")},
			call(4, core.StepRefused, "/book", ""), call(5, core.StepStarted, "/book", "")}, 5, 0},
		{"wrong count", nil, 1, 1},
		{"gap", []TaskStep{call(2, core.StepDone, "/model", again)}, 1, 1},
		{"ran twice", []TaskStep{call(1, core.StepDone, "/book", once), call(2, core.StepDone, "/book", again)}, 2, 1},
		{"unfinished before another", []TaskStep{call(1, core.StepStarted, "/book", ""), call(2, core.StepDone, "/model", again)}, 2, 1},
		{"ran before the approval", []TaskStep{call(1, core.StepWaitingApproval, "/book", "")}, 1, 1},
		{"another result", []TaskStep{call(1, core.StepDone, "/book", again)}, 1, 1},
		{"never ran", []TaskStep{call(1, core.StepDone, "/book", once), call(2, core.StepRefused, "/model", ""), call(3, core.StepDone, "/book", once)}, 3, 2},
	} {
		d := TaskDetails{Task: Task{Task: core.Task{ID: "t", Steps: tc.count}}, Steps: tc.steps}
		if errs := CheckTask(d, l, repeatable); len(errs) != tc.want {
			t.Errorf("%s: %d errors, want %d: %v", tc.name, len(errs), tc.want, errs)
		}
	}
}
