package tasks

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// session starts a task whose agent waits, and returns the open run.
func (m *mesh) session(limits core.TaskLimits) (string, *agentRun) {
	m.t.Helper()
	runs := make(chan *agentRun, 1)
	m.everywhere(func(r *agentRun) any {
		select {
		case runs <- r:
		default:
		}
		<-r.ctx.Done()
		return errPaused
	})
	return m.startTask(limits), <-runs
}

func (r *agentRun) want(n int, body string, status int, code string) stepAnswer {
	t := r.a.m.t
	t.Helper()
	ans, err := r.send(t.Context(), n, body)
	if err != nil || ans.HTTP != status || ans.Code != code {
		t.Errorf("step %d %.80s: %d %q %v, want %d %q", n, body, ans.HTTP, ans.Code, err, status, code)
	}
	return ans
}

func TestStepRequestsThatAreRefused(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{})
		large := strings.Repeat("x", core.MaxStepResult+1)
		for body, code := range map[string]string{
			`{`:                                   "bad_request",
			`{}`:                                  "bad_request",
			`[]`:                                  "bad_request",
			`{"value":{"name":"a","value":1}} {}`: "bad_request",
			`{"value":{"name":"a"}}`:              "bad_request",
			`{"value":{"name":"a","value":1},"call":{"service":"tool"}}`:                         "bad_request",
			`{"value":{"name":"a","value":1,"more":1}}`:                                          "bad_request",
			`{"value":{"name":"` + strings.Repeat("n", 256) + `","value":1}}`:                    "bad_request",
			"{\"value\":{\"name\":\"a\",\"value\":\"\xff\"}}":                                    "bad_request",
			`{"call":{"service":"tool","method":"post","path":"/"}}`:                             "bad_request",
			`{"call":{"service":"Tool","method":"POST","path":"/"}}`:                             "bad_request",
			`{"call":{"service":"tool","method":"POST","path":"/a/../risky"}}`:                   "bad_request",
			`{"call":{"service":"tool","method":"POST","path":"/","body":"a","body_base64":""}}`: "bad_request",
			`{"call":{"service":"tool","method":"POST","path":"/","body_base64":"?"}}`:           "bad_request",
			`{"call":{"service":"tool","method":"POST","path":"/","content_type":"a\nb"}}`:       "bad_request",
			post("/", large):  "body_too_large",
			value("a", large): "body_too_large",
			value("a", strings.Repeat("x", maxRequest)):              "body_too_large",
			`{"call":{"service":"tool","method":"POST"}}`:            "bad_request", // no path
			`{"call":{"service":"nope","method":"POST","path":"/"}}`: "unknown_service",
		} {
			status := map[string]int{"bad_request": 400, "body_too_large": 413, "unknown_service": 404}[code]
			r.want(1, body, status, code)
		}
		r.want(2, value("a", 1), 400, "bad_request")
		r.want(0, value("a", 1), 400, "bad_request")

		type h = map[string]string
		url := r.StepsURL + "/1"
		for name, tt := range map[string]struct {
			url    string
			header h
			status int
			code   string
		}{
			"no token":     {url, nil, 401, "bad_token"},
			"wrong token":  {url, h{"Authorization": "Bearer 1.x"}, 401, "bad_token"},
			"later turn":   {url, h{"Authorization": "Bearer 2.x"}, 401, "bad_token"},
			"turn zero":    {url, h{"Authorization": "Bearer 0.x"}, 401, "bad_token"},
			"other scheme": {url, h{"Authorization": "Basic " + r.Token}, 401, "bad_token"},
			"no such task": {strings.Replace(url, id, "nope", 1), h{"Authorization": "Bearer " + r.Token}, 404, "not_found"},
			"no such path": {strings.Replace(url, "steps", "nope", 1), h{"Authorization": "Bearer " + r.Token}, 404, "not_found"},
			"content type": {url, h{"Authorization": "Bearer " + r.Token, "Content-Type": "text/plain"}, 400, "bad_request"},
			"not a number": {r.StepsURL + "/x", h{"Authorization": "Bearer " + r.Token}, 400, "bad_request"},
		} {
			ans, err := m.post(t.Context(), tt.url, value("a", 1), tt.header)
			if err != nil || ans.HTTP != tt.status || ans.Code != tt.code {
				t.Errorf("%s: %+v, %v", name, ans, err)
			}
		}
		if s, _ := m.truth.TaskStatus(id); s.Steps != 0 || s.State != core.TaskRunning {
			t.Errorf("a refused request changed the task: %+v", s)
		}
		if ans := r.want(1, value("a", nil), 200, ""); string(ans.Value) != "null" || ans.Replayed {
			t.Errorf("answer = %+v", ans)
		}
		if ans := r.want(1, value("a", 7), 200, ""); string(ans.Value) != "null" || !ans.Replayed {
			t.Errorf("replay = %+v", ans)
		}
		r.want(1, value("b", 1), 422, "step_mismatch")
		r.want(1, value("a", 1), 409, "task_stopped")
	})
}

func TestVerdictsOfTheStepAPI(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{MaxSteps: 2})
		ctx := t.Context()
		r.want(1, post("/risky", ""), 409, "task_paused")
		r.want(1, post("/risky", ""), 409, "task_paused")
		s, _ := m.truth.TaskStatus(id)
		must(t, m.node("n1").tasks.Decide(ctx, id, 1, s.Last.Hash, false))
		m.until("the next turn", time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Turn == 2 })
		r.want(1, post("/risky", ""), 409, "not_owner")
		m.until("the next run", time.Second, func() bool { return len(m.node("n1").agent.runs) == 2 })
		r = m.node("n1").agent.runs[1]
		if ans := r.want(1, post("/risky", ""), 200, ""); ans.Status != "refused" {
			t.Errorf("answer = %+v", ans)
		}
		r.want(2, value("a", 1), 200, "")
		r.want(3, value("a", 1), 409, "task_stopped")
		if task, _, _ := m.truth.Task(id); task.Reason != "step limit" {
			t.Errorf("task = %+v", task)
		}
	})
}

func TestAnswersOfCalls(t *testing.T) {
	big := `{"usage":{"total_tokens":3},"x":"` + strings.Repeat("x", core.MaxStepResult) + `"}`
	tests := []struct {
		name   string
		tool   toolAnswer
		body   string
		tokens int
		check  func(a stepAnswer) bool
	}{
		{"total tokens", toolAnswer{status: 200, contentType: "application/json; charset=utf-8", body: []byte(`{"usage":{"total_tokens":12,"prompt_tokens":1}}`)}, "", 12,
			func(a stepAnswer) bool { return a.Response.ContentType == "application/json; charset=utf-8" }},
		{"prompt and completion", toolAnswer{status: 200, contentType: "application/json", body: []byte(`{"usage":{"prompt_tokens":2,"completion_tokens":3}}`)}, "", 5, nil},
		{"input and output", toolAnswer{status: 200, contentType: "application/json", body: []byte(`{"usage":{"input_tokens":2,"output_tokens":4}}`)}, "", 6, nil},
		{"negative", toolAnswer{status: 200, contentType: "application/json", body: []byte(`{"usage":{"total_tokens":-4}}`)}, "", 0, nil},
		{"an error uses none", toolAnswer{status: 500, contentType: "application/json", body: []byte(`{"usage":{"total_tokens":12}}`)}, "", 0,
			func(a stepAnswer) bool { return a.Response.StatusCode == http.StatusInternalServerError }},
		{"binary", toolAnswer{status: 200, body: []byte{0xff, 0}}, "", 0,
			func(a stepAnswer) bool { return a.Response.Body == nil && string(a.Response.BodyBase64) == "\xff\x00" }},
		{"empty", toolAnswer{status: 204, body: []byte{}}, "", 0, func(a stepAnswer) bool { return a.Response.Body != nil && a.body() == "" }},
		{"large", toolAnswer{status: 200, contentType: "application/json", body: []byte(big)}, "", 3,
			func(a stepAnswer) bool { return a.Response.BodyOmitted && a.Response.Body == nil }},
		{"streamed", toolAnswer{status: 200, body: make([]byte, 5<<20)}, "", 0, func(a stepAnswer) bool { return a.Response.BodyOmitted }},
	}
	play(t, 1, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{})
		sum := 0
		for i, tt := range tests {
			m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return tt.tool })
			first := r.want(i+1, post("/checked", "x"), 200, "")
			again := r.want(i+1, post("/checked", "x"), 200, "")
			if first.Replayed || !again.Replayed || fmt.Sprintf("%+v", first.Response.StatusCode) != fmt.Sprintf("%+v", again.Response.StatusCode) ||
				first.body() != again.body() || first.Response.BodyOmitted != again.Response.BodyOmitted || first.Response.ContentType != again.Response.ContentType {
				t.Errorf("%s: the replay differs from the first answer", tt.name)
			}
			if tt.check != nil && !tt.check(first) {
				t.Errorf("%s: answer %+v", tt.name, first.Response)
			}
			sum += tt.tokens
			if s, _ := m.truth.TaskStatus(id); s.Last.Tokens != tt.tokens || s.Tokens != sum {
				t.Errorf("%s: %d tokens, %d in all; want %d and %d", tt.name, s.Last.Tokens, s.Tokens, tt.tokens, sum)
			}
			if runs := m.runsOf(id, i+1); runs != 1 {
				t.Errorf("%s: %d runs", tt.name, runs)
			}
		}
	})
}

// breakingBody fails after a large start, when the client already has a part.
type breakingBody struct{ left int }

func (b *breakingBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, errors.New("connection lost")
	}
	n := min(len(p), b.left)
	b.left -= n
	return n, nil
}
func (*breakingBody) Close() error { return nil }

func TestAnswerThatBreaksOff(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{})
		m.set(func() { m.nodes["n1"].stream = &breakingBody{2 << 20} })
		if ans := r.want(1, post("/checked", "x"), 200, ""); !ans.Response.BodyOmitted || !ans.Replayed {
			t.Errorf("answer = %+v", ans)
		}
		if runs := m.runsOf(id, 1); runs != 1 {
			t.Errorf("%d runs", runs)
		}
	})
}

// Two requests for one step at the same time send one call.
func TestStepIsAskedForTwice(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{})
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 3 * time.Second} })
		answers := make(chan stepAnswer, 3)
		for range 3 {
			go func() { answers <- r.want(1, post("/checked", "x"), 200, "") }()
		}
		for range 3 {
			if ans := <-answers; ans.body() != core.StepKey(id, 1)+" run 1" {
				t.Errorf("answer = %+v", ans)
			}
		}
	})
}

func TestCallThatCannotBeSentIsRepeated(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		_, r := m.session(core.TaskLimits{})
		for _, err := range []error{core.ErrNoHealthyCopy, core.ErrUnknownService} {
			m.toolAnswers(func(string, core.DispatchRequest) toolAnswer {
				return toolAnswer{before: fmt.Errorf("%w: %w", core.ErrNotSent, err)}
			})
			r.want(1, post("/checked", "x"), 503, "no_healthy_copy")
		}
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{} })
		r.want(1, post("/checked", "x"), 200, "")
		m.set(func() { m.fault = func(string, *node) fault { return noLeader } })
		r.want(2, post("/checked", "x"), 503, "no_quorum")
	})
}

func TestStartOverHTTP(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		url := "http://n1:8080/_mesh/tasks"
		send := func(body, key string) (int, string, core.Task) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
			must(t, err)
			req.Header.Set("Content-Type", "application/json")
			if key != "" {
				req.Header.Set("Idempotency-Key", key)
			}
			resp, err := m.net.client().Do(req)
			must(t, err)
			defer resp.Body.Close()
			var task core.Task
			must(t, json.NewDecoder(resp.Body).Decode(&task))
			return resp.StatusCode, resp.Header.Get(headerError), task
		}
		body := `{"agent":"trip","input":{"a": "<b>"},"limits":{"max_steps":3,"max_tokens":5,"max_runtime_seconds":999999}}`
		status, _, first := send(body, "k")
		if status != 201 || first.Limits != (core.TaskLimits{MaxSteps: 3, MaxTokens: 5, MaxRuntimeSeconds: 3600}) {
			t.Errorf("start = %d, %+v", status, first)
		}
		if status, _, again := send(strings.ReplaceAll(body, " ", ""), "k"); status != 200 || again.ID != first.ID {
			t.Errorf("repeat = %d, %+v", status, again)
		}
		a, _, one := send(body, "")
		b, _, two := send(body, "")
		if a != 201 || b != 201 || one.ID == two.ID {
			t.Errorf("starts without a key: %d %s, %d %s", a, one.ID, b, two.ID)
		}
		for _, tt := range []struct {
			body, key string
			status    int
			code      string
		}{
			{`{"agent":"trip","input":2}`, "k", 409, "conflict"},
			{`{"agent":"tool","input":2}`, "", 404, "unknown_service"},
			{`{"agent":"trip","limits":{"max_steps":-1}}`, "", 400, "bad_request"},
			{`{"agent":"trip"}`, strings.Repeat("k", 256), 400, "bad_key"},
			{`{"agent":"trip","input":"` + strings.Repeat("x", core.MaxStepResult) + `"}`, "", 413, "body_too_large"},
		} {
			if status, code, _ := send(tt.body, tt.key); status != tt.status || code != tt.code {
				t.Errorf("%.60s: %d %s, want %d %s", tt.body, status, code, tt.status, tt.code)
			}
		}
		if got := len(m.node("n2").tasks.List()); got != 3 {
			t.Errorf("%d tasks are listed", got)
		}

		m.untilState(first.ID, core.TaskCompleted, time.Second)
		resp, err := m.net.client().Get("http://n2:8080/_mesh/tasks/" + first.ID)
		must(t, err)
		defer resp.Body.Close()
		var got map[string]map[string]any
		must(t, json.NewDecoder(resp.Body).Decode(&got))
		if got["task"]["state"] != "completed" || got["task"]["token"] != nil {
			t.Errorf("task = %+v", got)
		}
	})
}

// A node that has just started does not know the services and tasks yet.
func TestNodeThatIsNotReady(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		id, r := m.session(core.TaskLimits{})
		m.node("n1").crash()
		late := m.start("n3", "s1")
		m.elect("n2")
		late.cutOff()
		token := map[string]string{"Authorization": "Bearer " + r.Token}
		for _, url := range []string{"http://n3:8080/_mesh/tasks/" + id + "/steps/1", "http://n3:8080/_mesh/tasks"} {
			if ans, err := m.post(t.Context(), url, value("a", 1), token); err != nil || ans.HTTP != 503 || ans.Code != "no_quorum" {
				t.Errorf("%s: %+v, %v", url, ans, err)
			}
		}
		if _, err := late.tasks.Start(t.Context(), core.StartTask{Agent: "trip"}); !errors.Is(err, core.ErrNoLeader) {
			t.Errorf("start: %v", err)
		}
		late.heal()
		if _, err := late.tasks.Start(t.Context(), core.StartTask{Agent: "trip"}); err != nil {
			t.Errorf("start after the state was loaded: %v", err)
		}
	})
}

func TestAgentReplies(t *testing.T) {
	text := strings.Repeat("x", core.MaxStepResult)
	for _, tt := range []struct {
		reply raw
		state core.TaskState
		check string // part of the result or the reason
	}{
		{raw{200, `{"result":null}`}, core.TaskCompleted, "null"},
		{raw{200, `{"result": {"a" : "<"} }`}, core.TaskCompleted, `{"a":"<"}`},
		{raw{200, `{"error":"no seats"}`}, core.TaskFailed, "no seats"},
		{raw{200, `{"result":null,"error":"no seats"}`}, core.TaskFailed, "no seats"},
		{raw{200, `{"error":""}`}, core.TaskFailed, "no reason"},
		{raw{200, `{"result":"` + text + `"}`}, core.TaskFailed, "over 256 KB"},
		{raw{200, `{"result":"` + strings.Repeat(text, 5) + `"}`}, core.TaskFailed, "over 256 KB"},
		{raw{200, `{"paused":true}`}, core.TaskQueued, ""},
		{raw{200, `{}`}, core.TaskQueued, ""},
		{raw{200, `done`}, core.TaskQueued, ""},
		{raw{201, `{"result":1}`}, core.TaskQueued, ""},
		{raw{302, ``}, core.TaskQueued, ""},
	} {
		t.Run(fmt.Sprintf("%d %.30s", tt.reply.status, tt.reply.body), func(t *testing.T) {
			play(t, 1, func(t *testing.T, m *mesh) {
				m.everywhere(func(*agentRun) any { return tt.reply })
				id := m.startTask(core.TaskLimits{})
				m.until("one turn", time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Turn == 1 && s.State != core.TaskRunning })
				task := m.untilState(id, tt.state, time.Second)
				if !strings.Contains(string(task.Result)+task.Reason, tt.check) {
					t.Errorf("task = %+v", task)
				}
			})
		})
	}
}

func TestStepsBase(t *testing.T) {
	for in, want := range map[string]string{
		"127.0.0.1:8080": "http://127.0.0.1:8080", "[::]:80": "http://127.0.0.1:80", "0.0.0.0:80": "http://127.0.0.1:80",
		"192.168.1.5:80": "http://192.168.1.5:80", "[::1]:80": "http://[::1]:80", ":80": "http://127.0.0.1:80",
	} {
		if got := stepsBase(in); got != want {
			t.Errorf("stepsBase(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestStepHash(t *testing.T) {
	base := core.StepRequest{Kind: core.StepCall, Service: "a", Method: "POST", Path: "/b", Body: []byte("c")}
	seen := map[string]bool{stepHash(base): true}
	for _, change := range []func(r *core.StepRequest){
		func(r *core.StepRequest) { r.Kind = core.StepValue },
		func(r *core.StepRequest) { r.Service, r.Method = "aP", "OST" },
		func(r *core.StepRequest) { r.Path = "/b?" },
		func(r *core.StepRequest) { r.ContentType, r.Body = "c", nil },
		func(r *core.StepRequest) { r.Body, r.Name = nil, "c" },
		func(r *core.StepRequest) { r.Body = []byte(base64.StdEncoding.EncodeToString(r.Body)) },
	} {
		r := base
		change(&r)
		if h := stepHash(r); seen[h] {
			t.Errorf("%+v has the hash of another request", r)
		} else {
			seen[h] = true
		}
	}
}

// The agent hears why its turn ended before the mesh closes the connection.
func TestAgentHearsWhyItWasStopped(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		answers, closing := make(chan stepAnswer, 1), make(chan time.Duration, 1)
		m.everywhere(func(r *agentRun) any {
			r.step(1, value("a", 1))
			answers <- r.step(1, value("b", 1))
			began := time.Now()
			<-r.ctx.Done()
			closing <- time.Since(began)
			return nil
		})
		id := m.startTask(core.TaskLimits{})
		m.untilState(id, core.TaskFailed, time.Second)
		heard, closed := <-answers, <-closing
		if heard.Code != "step_mismatch" || closed == 0 || closed > closeGrace {
			t.Errorf("answer %+v, closed after %s", heard, closed)
		}
	})
}

func TestUnknownTaskWithoutAMajority(t *testing.T) {
	play(t, 3, func(t *testing.T, m *mesh) {
		get := func() (int, string) {
			resp, err := m.net.client().Get("http://n3:8080/_mesh/tasks/task1")
			must(t, err)
			defer resp.Body.Close()
			return resp.StatusCode, resp.Header.Get(headerError)
		}
		if status, code := get(); status != 404 || code != "not_found" {
			t.Errorf("no task: %d %s", status, code)
		}
		m.node("n3").cutOff()
		m.startTask(core.TaskLimits{})
		if status, code := get(); status != 503 || code != "no_quorum" {
			t.Errorf("a node that may be behind: %d %s", status, code)
		}
		m.node("n3").heal()
		if status, _ := get(); status != 200 {
			t.Errorf("after the partition: %d", status)
		}
	})
}

func TestInputReachesTheAgentUnchanged(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		input := `"` + strings.Repeat("<", core.MaxStepResult-2) + `"`
		size := make(chan int64, 1)
		agent := m.node("n1").agent
		serve := agent.server.Handler
		agent.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			size <- r.ContentLength
			serve.ServeHTTP(w, r)
		})
		task, err := m.node("n1").tasks.Start(t.Context(), core.StartTask{Agent: "trip", Input: json.RawMessage(input)})
		must(t, err)
		m.untilState(task.ID, core.TaskCompleted, time.Second)
		// agent.js reads at most 1 MB.
		if got := <-size; got > int64(len(input)+1000) {
			t.Errorf("an input of %d bytes is sent as %d bytes", len(input), got)
		}
	})
}
