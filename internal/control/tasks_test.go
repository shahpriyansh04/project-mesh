package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

var taskStart = time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)

// withPassword sets a password without changing the address.
func withPassword(o *control.Options) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		panic(err)
	}
	o.PasswordHash = string(hash)
}

func makeTask(id string, state core.TaskState, age time.Duration) core.Task {
	return core.Task{
		ID: id, Agent: "trip", Input: json.RawMessage(`{"to":"secret-input"}`), State: state, Turn: 2,
		Limits: core.TaskLimits{MaxSteps: 50, MaxRuntimeSeconds: 3600}, OwnerNode: "n2", OwnerSession: "session-secret",
		CreatedAt: taskStart.Add(-age), UpdatedAt: taskStart,
	}
}

// putWaiting adds task t1, whose second step waits for approval, and returns
// the hash of that step.
func (f *fixture) putWaiting() string {
	request := core.StepRequest{Kind: core.StepCall, Service: "bookings", Method: "POST", Path: "/", Body: []byte(`{"flight":"LH1"}`)}
	hash := controltest.StepHash(request)
	f.Tasks.Put(makeTask("t1", core.TaskWaitingApproval, 0),
		core.Step{Number: 1, Hash: "h1", State: core.StepDone, Turn: 1, StartedAt: taskStart},
		core.Step{Number: 2, Hash: hash, Request: request, State: core.StepWaitingApproval, Turn: 2, StartedAt: taskStart})
	return hash
}

func (f *fixture) addAgent() {
	f.t.Helper()
	f.want(http.StatusCreated, "POST", "/api/v1/services", `{"service":"trip","port":9200,"agent":{"enabled":true}}`)
}

type tasksJSON struct {
	Tasks  []map[string]any
	Counts map[string]int
}

func TestTaskList(t *testing.T) {
	f := newFixture(t, loopback)
	if a := f.want(http.StatusOK, "GET", "/api/v1/tasks", nil); string(a.body) != `{"counts":{},"tasks":[]}` {
		t.Fatalf("without tasks: %s", a.body)
	}
	for i, state := range []core.TaskState{core.TaskRunning, core.TaskWaitingOutcome, core.TaskCompleted, core.TaskWaitingApproval, core.TaskRunning} {
		task := makeTask(fmt.Sprint("t", i), state, time.Duration(i)*time.Minute)
		task.Result, task.Reason = json.RawMessage(`"secret-result"`), strings.Repeat("é", 1000)
		f.Tasks.Put(task)
	}
	a := f.want(http.StatusOK, "GET", "/api/v1/tasks", nil)
	var got tasksJSON
	must(t, json.Unmarshal(a.body, &got))
	var ids []string
	for _, task := range got.Tasks {
		ids = append(ids, task["id"].(string))
	}
	if want := []string{"t1", "t3", "t0", "t2", "t4"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("order = %v, want %v", ids, want)
	}
	if want := map[string]int{"running": 2, "waiting_outcome": 1, "completed": 1, "waiting_approval": 1}; !reflect.DeepEqual(got.Counts, want) {
		t.Errorf("counts = %v, want %v", got.Counts, want)
	}
	first := got.Tasks[0]
	if first["owner_name"] != "laptop-n2" || first["agent"] != "trip" || first["turn"] != 2.0 {
		t.Errorf("task = %v", first)
	}
	if reason := first["reason"].(string); reason != strings.Repeat("é", 150)+"…" {
		t.Errorf("reason has %d bytes: %s", len(reason), reason)
	}
	for _, hidden := range []string{"input", "result", "session"} {
		if strings.Contains(string(a.body), hidden) {
			t.Errorf("the list has a field %q: %s", hidden, a.body)
		}
	}

	if got := get[tasksJSON](f, "/api/v1/tasks?limit=2"); len(got.Tasks) != 2 || got.Counts["running"] != 2 {
		t.Errorf("limit=2: %d tasks, counts %v", len(got.Tasks), got.Counts)
	}
	for _, limit := range []string{"0", "-1", "1001", "x"} {
		f.want(http.StatusBadRequest, "GET", "/api/v1/tasks?limit="+limit, nil)
	}
}

func TestTaskDetails(t *testing.T) {
	f := newFixture(t, loopback)
	task := makeTask("t1", core.TaskCompleted, 0)
	task.Input, task.Result = json.RawMessage(`{"n":12345678901234567890}`), json.RawMessage(`{"ok":true}`)
	const hostile = "<img src=x onerror=alert(1)>\u202e\x00"
	f.Tasks.Put(task,
		core.Step{Number: 1, Hash: "h1", State: core.StepDone, Turn: 1, StartedAt: taskStart, FinishedAt: taskStart.Add(time.Second), Tokens: 7,
			Request: core.StepRequest{Kind: core.StepCall, Service: "model", Method: "POST", Path: "/v1?a=b", ContentType: "text/plain", Body: []byte(hostile)},
			Response: &core.SavedResponse{StatusCode: 200, Body: []byte{0xff, 0x00},
				Header: http.Header{"Content-Type": {"image/png"}, "Set-Cookie": {"sid=cookie-secret"}}}},
		core.Step{Number: 2, Hash: "h2", State: core.StepDone, Turn: 2, StartedAt: taskStart, Response: &core.SavedResponse{StatusCode: 200, BodyOmitted: true}},
		core.Step{Number: 3, Hash: "h3", State: core.StepDone, Turn: 2, StartedAt: taskStart,
			Request: core.StepRequest{Kind: core.StepValue, Name: "now"}, Value: json.RawMessage(`[1.0]`)},
	)
	a := f.want(http.StatusOK, "GET", "/api/v1/tasks/t1", nil)
	var got struct {
		Task struct {
			Input, Result json.RawMessage
			OwnerName     string `json:"owner_name"`
		}
		Steps []struct {
			Number  int
			Hash    string
			Tokens  int
			Turn    int
			Value   json.RawMessage
			Request struct {
				Kind, Service, Method, Path, Body, Name string
				Type                                    string  `json:"content_type"`
				BodyBase64                              *string `json:"body_base64"`
			}
			Response *struct {
				StatusCode  int `json:"status_code"`
				Header      http.Header
				Body        *string
				BodyBase64  []byte `json:"body_base64"`
				BodyOmitted bool   `json:"body_omitted"`
			}
		}
	}
	must(t, json.Unmarshal(a.body, &got))
	if string(got.Task.Input) != string(task.Input) || string(got.Task.Result) != string(task.Result) || got.Task.OwnerName != "laptop-n2" {
		t.Errorf("task = %+v", got.Task)
	}
	if len(got.Steps) != 3 {
		t.Fatalf("%d steps", len(got.Steps))
	}
	one, two, three := got.Steps[0], got.Steps[1], got.Steps[2]
	if r := one.Request; r.Body != hostile || r.BodyBase64 != nil || r.Path != "/v1?a=b" || r.Type != "text/plain" || r.Kind != "call" {
		t.Errorf("request = %+v", r)
	}
	if r := one.Response; r.StatusCode != http.StatusOK || r.Body != nil || string(r.BodyBase64) != "\xff\x00" ||
		!reflect.DeepEqual(r.Header, http.Header{"Content-Type": {"image/png"}}) {
		t.Errorf("response = %+v", r)
	}
	if one.Hash != "h1" || one.Tokens != 7 || one.Turn != 1 {
		t.Errorf("step 1 = %+v", one)
	}
	if !two.Response.BodyOmitted {
		t.Error("an omitted body is not marked")
	}
	if three.Request.Name != "now" || string(three.Value) != "[1.0]" || three.Response != nil {
		t.Errorf("step 3 = %+v", three)
	}
	for _, secret := range []string{"cookie-secret", "session", "token\""} {
		if strings.Contains(string(a.body), secret) {
			t.Errorf("the answer contains %q", secret)
		}
	}
	if code := f.want(http.StatusNotFound, "GET", "/api/v1/tasks/nope", nil).code(t); code != "not_found" {
		t.Errorf("code = %s", code)
	}
	f.want(http.StatusMethodNotAllowed, "DELETE", "/api/v1/tasks/t1", nil)
}

func TestStartTask(t *testing.T) {
	f := newFixture(t, loopback)
	f.addAgent()
	const body = `{"agent":"trip","input":{"n":12345678901234567890},"key":"k1","limits":{"max_steps":5}}`
	var first, second map[string]any
	must(t, json.Unmarshal(f.want(http.StatusCreated, "POST", "/api/v1/tasks", body).body, &first))
	must(t, json.Unmarshal(f.want(http.StatusOK, "POST", "/api/v1/tasks", body).body, &second))
	if first["id"] == "" || first["id"] != second["id"] || first["state"] != "queued" {
		t.Errorf("first = %v, repeat = %v", first, second)
	}
	task, _, _ := f.Tasks.Get(first["id"].(string))
	if string(task.Input) != `{"n":12345678901234567890}` || task.Limits != (core.TaskLimits{MaxSteps: 5, MaxRuntimeSeconds: 3600}) {
		t.Errorf("task = %+v", task)
	}
	f.want(http.StatusCreated, "POST", "/api/v1/tasks", `{"agent":"trip","input":null}`)
	f.want(http.StatusCreated, "POST", "/api/v1/tasks", `{"agent":"trip","input":null}`)

	for _, tt := range []struct {
		name, body, code string
		status           int
	}{
		{"other input", `{"agent":"trip","input":1,"key":"k1"}`, "conflict", http.StatusConflict},
		{"no such agent", `{"agent":"nope","input":1}`, "unknown_service", http.StatusNotFound},
		{"service that is no agent", `{"agent":"payments","input":1}`, "unknown_service", http.StatusNotFound},
		{"no agent", `{"input":1}`, "invalid", http.StatusBadRequest},
		{"no input", `{"agent":"trip"}`, "invalid", http.StatusBadRequest},
		{"negative limit", `{"agent":"trip","input":1,"limits":{"max_steps":-1}}`, "invalid", http.StatusBadRequest},
		{"unknown field", `{"agent":"trip","input":1,"token":"x"}`, "invalid", http.StatusBadRequest},
		{"long key", `{"agent":"trip","input":1,"key":"` + strings.Repeat("k", 256) + `"}`, "invalid", http.StatusBadRequest},
		{"large input", `{"agent":"trip","input":"` + strings.Repeat("x", core.MaxStepResult) + `"}`, "body_too_large", http.StatusRequestEntityTooLarge},
		{"huge body", `{"agent":"trip","input":"` + strings.Repeat("x", 1<<20) + `"}`, "body_too_large", http.StatusRequestEntityTooLarge},
	} {
		if a := f.call("POST", "/api/v1/tasks", tt.body); a.status != tt.status || a.code(t) != tt.code {
			t.Errorf("%s = %d %s, want %d %s", tt.name, a.status, a.body, tt.status, tt.code)
		}
	}
}

func TestCancelTask(t *testing.T) {
	f := newFixture(t, loopback)
	f.Tasks.Put(makeTask("running", core.TaskRunning, 0))
	f.Tasks.Put(makeTask("done", core.TaskCompleted, 0))
	f.want(http.StatusNoContent, "POST", "/api/v1/tasks/running/cancel", nil)
	if task, _, _ := f.Tasks.Get("running"); task.State != core.TaskCancelled {
		t.Errorf("state = %s", task.State)
	}
	f.want(http.StatusNoContent, "POST", "/api/v1/tasks/running/cancel", nil)
	if code := f.want(http.StatusConflict, "POST", "/api/v1/tasks/done/cancel", nil).code(t); code != "conflict" {
		t.Errorf("code = %s", code)
	}
	f.want(http.StatusNotFound, "POST", "/api/v1/tasks/nope/cancel", nil)
	f.want(http.StatusMethodNotAllowed, "GET", "/api/v1/tasks/done/cancel", nil)
}

func decision(hash string, approve bool) map[string]any {
	return map[string]any{"hash": hash, "approve": approve}
}

const decidePath = "/api/v1/tasks/t1/steps/2/decide"

func TestDecideStep(t *testing.T) {
	for _, approve := range []bool{true, false} {
		f := newFixture(t, loopback)
		hash := f.putWaiting()
		if code := f.want(http.StatusConflict, "POST", decidePath, decision("other", approve)).code(t); code != "conflict" {
			t.Errorf("code = %s", code)
		}
		for name, body := range map[string]string{
			"no hash": `{"approve":true}`, "no decision": `{"hash":"` + hash + `"}`, "null": `{"hash":"` + hash + `","approve":null}`,
			"text": `{"hash":"` + hash + `","approve":"yes"}`,
		} {
			if a := f.call("POST", decidePath, body); a.status != http.StatusBadRequest {
				t.Errorf("%s = %d %s", name, a.status, a.body)
			}
		}
		if task, _, _ := f.Tasks.Get("t1"); task.State != core.TaskWaitingApproval {
			t.Fatalf("a bad call decided: %s", task.State)
		}
		f.want(http.StatusNoContent, "POST", decidePath, decision(hash, approve))
		want := core.StepRefused
		if approve {
			want = core.StepStarted
		}
		if _, steps, _ := f.Tasks.Get("t1"); steps[1].State != want {
			t.Errorf("approve=%t: step is %s", approve, steps[1].State)
		}
		f.want(http.StatusNoContent, "POST", decidePath, decision(hash, approve))
		f.want(http.StatusConflict, "POST", decidePath, decision(hash, !approve))
		f.want(http.StatusNotFound, "POST", "/api/v1/tasks/nope/steps/1/decide", decision(hash, approve))
		for _, n := range []string{"0", "-1", "x", "99999999999999999999"} {
			f.want(http.StatusBadRequest, "POST", "/api/v1/tasks/t1/steps/"+n+"/decide", decision(hash, approve))
		}
	}
}

type decisionSession struct {
	sessionJSON
	DecisionsNeedLogin bool `json:"decisions_need_login"`
	LoggedIn           bool `json:"logged_in"`
}

func TestDecisionNeedsLoginOnLoopback(t *testing.T) {
	c := newClock()
	f := newFixture(t, loopback, withPassword, c.use)
	hash := f.putWaiting()
	f.addAgent()
	open := decisionSession{sessionJSON{false, true}, true, false}
	if s := get[decisionSession](f, "/api/v1/session"); s != open {
		t.Errorf("session = %+v", s)
	}
	// Everything else stays open.
	f.want(http.StatusOK, "GET", "/api/v1/status", nil)
	f.want(http.StatusOK, "GET", "/api/v1/tasks/t1", nil)
	f.want(http.StatusCreated, "POST", "/api/v1/tasks", `{"agent":"trip","input":1}`)
	f.dial().message()

	refused := func(change ...func(*http.Request)) {
		t.Helper()
		if code := f.want(http.StatusUnauthorized, "POST", decidePath, decision(hash, true), change...).code(t); code != "login_required" {
			t.Errorf("code = %s", code)
		}
		if task, _, _ := f.Tasks.Get("t1"); task.State != core.TaskWaitingApproval {
			t.Fatal("decided without a login")
		}
	}
	refused()
	if a := f.want(http.StatusUnauthorized, "POST", "/api/v1/login", map[string]string{"password": "nope"}); a.code(t) != "wrong_password" {
		t.Errorf("answer = %s", a.body)
	}
	f.login()
	if ck := f.cookie; !ck.HttpOnly || ck.SameSite != http.SameSiteStrictMode {
		t.Errorf("cookie = %+v", ck)
	}
	if s := get[decisionSession](f, "/api/v1/session"); !s.LoggedIn || !s.DecisionsNeedLogin {
		t.Errorf("session = %+v", s)
	}
	foreign := func(r *http.Request) { r.Header.Set("Origin", "http://evil.example") }
	f.want(http.StatusForbidden, "POST", decidePath, decision(hash, true), foreign)
	f.want(http.StatusForbidden, "POST", "/api/v1/login", map[string]string{"password": password}, foreign)
	c.advance(13 * time.Hour)
	refused()
	f.login()
	f.want(http.StatusNoContent, "POST", "/api/v1/logout", nil)
	refused()
	f.login()
	f.want(http.StatusNoContent, "POST", decidePath, decision(hash, true))

	f.cookie = nil
	for range 5 {
		f.want(http.StatusUnauthorized, "POST", "/api/v1/login", map[string]string{"password": "nope"})
	}
	f.want(http.StatusTooManyRequests, "POST", "/api/v1/login", map[string]string{"password": password})
}

func TestSessionWithoutDecisionLogin(t *testing.T) {
	if s := get[decisionSession](newFixture(t, loopback), "/api/v1/session"); s.DecisionsNeedLogin || s.LoggedIn {
		t.Errorf("without a password: %+v", s)
	}
	if s := get[decisionSession](newFixture(t, public), "/api/v1/session"); s.DecisionsNeedLogin || !s.LoginRequired {
		t.Errorf("on a public address: %+v", s)
	}
}

func TestBadHashOnLoopbackIsRefused(t *testing.T) {
	m, err := controltest.NewMesh(t.Context(), "n1", "laptop-a")
	must(t, err)
	opts := m.Options(loopback)
	opts.PasswordHash = "plain text"
	if _, err := control.New(opts); err == nil || strings.Contains(err.Error(), "plain text") {
		t.Errorf("err = %v, want a refusal that does not quote the hash", err)
	}
}

func TestTaskErrors(t *testing.T) {
	f := newFixture(t, loopback)
	f.addAgent()
	hash := f.putWaiting()
	for _, tt := range []struct {
		err    error
		status int
		code   string
	}{
		{fmt.Errorf("propose: %w", core.ErrNoLeader), http.StatusServiceUnavailable, "no_quorum"},
		{fmt.Errorf("propose: %w", core.ErrCommitUnknown), http.StatusServiceUnavailable, "commit_unknown"},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{errors.New("disk /secret/path is full"), http.StatusInternalServerError, "internal"},
	} {
		f.Tasks.Fail(tt.err)
		for path, body := range map[string]any{
			"/api/v1/tasks": `{"agent":"trip","input":1}`, "/api/v1/tasks/t1/cancel": nil, decidePath: decision(hash, true),
		} {
			a := f.want(tt.status, "POST", path, body)
			if a.code(t) != tt.code || strings.Contains(string(a.body), "/secret") {
				t.Errorf("%s with %v = %s, want code %s", path, tt.err, a.body, tt.code)
			}
		}
	}
}

func TestSnapshotTasks(t *testing.T) {
	f := newFixture(t, loopback)
	for i := range 130 {
		f.Tasks.Put(makeTask(fmt.Sprintf("done-%03d", i), core.TaskCompleted, time.Duration(i)*time.Second))
	}
	f.Tasks.Put(makeTask("old", core.TaskWaitingApproval, 20*time.Hour))
	raw := f.dial().read()
	var got struct {
		Tasks  []map[string]any
		Counts map[string]int `json:"task_counts"`
	}
	must(t, json.Unmarshal(raw, &got))
	if len(got.Tasks) != 100 || got.Tasks[0]["id"] != "old" || got.Tasks[1]["id"] != "done-000" {
		t.Errorf("%d tasks, first %v", len(got.Tasks), got.Tasks[:2])
	}
	if got.Counts["completed"] != 130 || got.Counts["waiting_approval"] != 1 {
		t.Errorf("counts = %v", got.Counts)
	}
	if strings.Contains(string(raw), "secret-input") || strings.Contains(string(raw), "session-secret") {
		t.Error("the snapshot shows an input or a session")
	}
}

func TestAgentCopies(t *testing.T) {
	f := newFixture(t, loopback)
	agentOf := func(body string) core.AgentSpec {
		t.Helper()
		a := f.want(http.StatusCreated, "POST", "/api/v1/services", body)
		var c struct {
			ID    core.CopyID
			Agent core.AgentSpec
		}
		must(t, json.Unmarshal(a.body, &c))
		saved, _ := f.Store.Copy(c.ID)
		if saved.Agent != c.Agent {
			t.Errorf("saved %+v, answered %+v", saved.Agent, c.Agent)
		}
		return c.Agent
	}
	if got, want := agentOf(`{"service":"trip","port":1,"agent":{"enabled":true}}`), (core.AgentSpec{Enabled: true, MaxSteps: 50, MaxRuntimeSeconds: 3600}); got != want {
		t.Errorf("defaults = %+v", got)
	}
	full := core.AgentSpec{Enabled: true, MaxSteps: 3, MaxTokens: 9, MaxRuntimeSeconds: 60}
	if got := agentOf(`{"service":"trip","port":2,"agent":{"enabled":true,"max_steps":3,"max_tokens":9,"max_runtime_seconds":60}}`); got != full {
		t.Errorf("agent = %+v", got)
	}
	if got := agentOf(`{"service":"trip","port":3}`); got != (core.AgentSpec{}) {
		t.Errorf("a plain copy became an agent: %+v", got)
	}
	if body := string(f.want(http.StatusOK, "GET", "/api/v1/services", nil).body); strings.Count(body, `"agent":`) != 2 {
		t.Errorf("services = %s", body)
	}
	for _, agent := range []string{`{"max_steps":3}`, `{"enabled":true,"max_steps":-1}`, `{"enabled":true,"max_steps":1001}`,
		`{"enabled":true,"max_tokens":-1}`, `{"enabled":true,"max_runtime_seconds":-1}`, `{"enabled":true,"x":1}`} {
		f.want(http.StatusBadRequest, "POST", "/api/v1/services", `{"service":"trip","port":4,"agent":`+agent+`}`)
	}
}

func TestRuleFieldsOfAgentTasks(t *testing.T) {
	f := newFixture(t, loopback)
	const rule = `{"method":"POST","path":"/model/*","idempotency_key":"optional","timeout_ms":300000,"repeatable":true,"approval":"required"}`
	if a := f.want(http.StatusOK, "PUT", "/api/v1/rules", rule); string(a.body) != rule {
		t.Errorf("answer = %s", a.body)
	}
	if a := f.want(http.StatusOK, "GET", "/api/v1/rules", nil); string(a.body) != `{"rules":[`+rule+`]}` {
		t.Errorf("rules = %s", a.body)
	}
	for _, extra := range []string{`"timeout_ms":-1`, `"timeout_ms":600001`, `"approval":"maybe"`, `"repeatable":"yes"`} {
		f.want(http.StatusBadRequest, "PUT", "/api/v1/rules", `{"method":"POST","path":"/model","idempotency_key":"optional",`+extra+`}`)
	}
}

func TestWeakerApprovalNeedsLogin(t *testing.T) {
	const strict = `{"method":"POST","path":"/bookings/*","idempotency_key":"required","approval":"required"}`
	const plain = `{"method":"POST","path":"/bookings/*","idempotency_key":"required"}`
	const shadow = `{"method":"POST","path":"/bookings/new","idempotency_key":"required"}`
	const remove = "/api/v1/rules?id=POST%20/bookings/*"

	f := newFixture(t, loopback, withPassword)
	for range 2 { // as a service does at every start
		f.want(http.StatusOK, "PUT", "/api/v1/rules", strict)
	}
	f.want(http.StatusOK, "PUT", "/api/v1/rules", `{"method":"POST","path":"/users","idempotency_key":"optional"}`)
	f.want(http.StatusNoContent, "DELETE", "/api/v1/rules?id=POST%20/users", nil)
	refused := func() {
		t.Helper()
		for _, call := range []struct {
			method, path string
			body         any
		}{{"PUT", "/api/v1/rules", plain}, {"PUT", "/api/v1/rules", shadow}, {"DELETE", remove, nil}} {
			if code := f.want(http.StatusUnauthorized, call.method, call.path, call.body).code(t); code != "login_required" {
				t.Errorf("code = %s", code)
			}
		}
		if rules := f.Store.Rules(); len(rules) != 1 || rules[0].Approval != core.ApprovalRequired {
			t.Fatalf("rules = %+v", rules)
		}
	}
	refused()
	f.login()
	f.want(http.StatusOK, "PUT", "/api/v1/rules", shadow)
	f.want(http.StatusOK, "PUT", "/api/v1/rules", plain)
	f.want(http.StatusOK, "PUT", "/api/v1/rules", strict)
	f.want(http.StatusNoContent, "DELETE", remove, nil)

	open := newFixture(t, loopback)
	open.want(http.StatusOK, "PUT", "/api/v1/rules", strict)
	open.want(http.StatusOK, "PUT", "/api/v1/rules", plain)
	open.want(http.StatusNoContent, "DELETE", remove, nil)
}

// lagging is a consensus whose local store has not applied anything yet.
type lagging struct {
	core.Consensus
	truth, local *state.Store
	err          error
}

func (l lagging) Barrier(context.Context) error {
	if l.err != nil {
		return l.err
	}
	var buf bytes.Buffer
	if _, err := l.truth.Snapshot().WriteTo(&buf); err != nil {
		return err
	}
	return l.local.Restore(&buf)
}

func TestWeakerApprovalOnANodeThatIsBehind(t *testing.T) {
	const rule = `{"method":"POST","path":"/bookings","idempotency_key":"required"}`
	for _, cut := range []bool{false, true} {
		f := newFixture(t, loopback, withPassword, func(o *control.Options) {
			l := lagging{Consensus: o.Consensus, truth: o.Store, local: state.NewStore()}
			if cut {
				l.err = core.ErrNoLeader
			}
			o.Consensus, o.Store = l, l.local
		})
		must(t, f.Client.PutRule(t.Context(), core.Rule{
			Method: "POST", Path: "/bookings", IdempotencyKey: core.KeyRequired, Approval: core.ApprovalRequired,
		}))
		want := http.StatusUnauthorized
		if cut {
			want = http.StatusServiceUnavailable
		}
		f.want(want, "PUT", "/api/v1/rules", rule)
		f.want(want, "DELETE", "/api/v1/rules?id=POST%20/bookings", nil)
		if r := f.Store.MatchRule("POST", "/bookings"); r == nil || r.Approval != core.ApprovalRequired {
			t.Errorf("the approval is gone without a login: %+v", r)
		}
	}
}
