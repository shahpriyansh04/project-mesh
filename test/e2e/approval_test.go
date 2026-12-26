//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// waitingStep waits until the task waits for approval and returns that step.
func (m *taskMesh) waitingStep(t *testing.T, on *harness.Node, id string) harness.TaskStep {
	t.Helper()
	d := m.awaitState(t, on, id, core.TaskWaitingApproval)
	step := d.Steps[len(d.Steps)-1]
	if step.State != core.StepWaitingApproval || step.Hash == "" || d.Task.WaitingSince.IsZero() {
		t.Fatalf("task %s waits, but not for its last step:\n%s", id, m.describe(d))
	}
	m.compare(t, d)
	return step
}

// F15: a risky step waits for a person, who sees exactly what will be sent.
func TestF15Approval(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	a, b, c := m.Nodes[0], m.Nodes[1], m.Nodes[2]

	t.Run("an approved call is sent once", func(t *testing.T) {
		t.Parallel()
		const body = `{"flight":"LH1","price":120}`
		ended := make(chan struct{}, 2)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			defer func() { ended <- struct{}{} }()
			r.Keep(ctx, "plan", "fly")
			return []string{r.Post(ctx, "payments", "/book/flight?seat=1", body).Response.Reply().ExecutionID}
		}})
		step := m.waitingStep(t, a, id)
		if q := step.Request; step.Number != 2 || q.Service != "payments" || q.Method != http.MethodPost || q.Path != "/book/flight?seat=1" || q.Body != body {
			t.Errorf("the person is shown %+v", q)
		}
		receive(t, ended, "the agent's run ends while the task waits")

		wantAPIError(t, "a decision about another request", b.API.DecideStep(t.Context(), id, 2, strings.Repeat("0", len(step.Hash)), true), 409, "")
		wantAPIError(t, "a decision about a finished step", b.API.DecideStep(t.Context(), id, 1, step.Hash, true), 409, "")
		if err := b.API.DecideStep(t.Context(), id, 3, step.Hash, true); harness.AsAPIError(err) == nil {
			t.Errorf("a decision about a step that does not exist: %v", err)
		}
		m.waitingStep(t, a, id)

		must(t, b.API.DecideStep(t.Context(), id, 2, step.Hash, true))
		m.wantResult(t, m.finish(t, id))
		m.wantToolRuns(t, id, 2, 1, 1)
		must(t, c.API.DecideStep(t.Context(), id, 2, step.Hash, true)) // the same decision again
		wantAPIError(t, "the opposite decision", c.API.DecideStep(t.Context(), id, 2, step.Hash, false), 409, "")
		m.wantToolRuns(t, id, 2, 1, 1)
	})

	t.Run("a refusal is a result the agent can work with", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 1)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			first := r.Post(ctx, "payments", "/book/hotel", "{}")
			if !first.Refused() {
				return "booked"
			}
			answers <- first
			r.Post(ctx, "payments", "/charge", "{}")
			return "another way"
		}})
		must(t, a.API.DecideStep(t.Context(), id, 1, m.waitingStep(t, a, id).Hash, false))
		d := m.finish(t, id)
		if string(d.Task.Result) != `"another way"` || d.Steps[0].State != core.StepRefused {
			t.Errorf("got\n%s", m.describe(d))
		}
		if got := <-answers; got.HTTPStatus != 200 || got.Response != nil {
			t.Errorf("the refusal reached the agent as %s", got)
		}
		m.wantToolRuns(t, id, 1, 0, 0)
		m.wantToolRuns(t, id, 2, 1, 1)
	})

	t.Run("an approval survives a change of the owner", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			if r.Turn == 2 {
				r.Drop() // approved, but this owner dies before it sends the step
			}
			out := []string{r.Post(ctx, "payments", "/book/car", "{}").Response.Reply().ExecutionID}
			if r.Turn == 3 {
				r.Drop() // and this one after it
			}
			return out
		}})
		must(t, a.API.DecideStep(t.Context(), id, 1, m.waitingStep(t, a, id).Hash, true))
		d := m.finish(t, id) // nobody decides again, so another question would block it
		if d.Task.Turn != 4 {
			t.Errorf("got\n%s", m.describe(d))
		}
		m.wantResult(t, d)
		m.wantToolRuns(t, id, 1, 1, 1)
	})

	t.Run("an approval is used once", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			one := r.Post(ctx, "payments", "/book/twice", "{}")
			two := r.Post(ctx, "payments", "/book/twice", "{}")
			return []string{one.Response.Reply().ExecutionID, two.Response.Reply().ExecutionID}
		}})
		must(t, a.API.DecideStep(t.Context(), id, 1, m.waitingStep(t, a, id).Hash, true))
		m.waitStep(t, a, id, 1)
		second := m.waitingStep(t, a, id)
		if second.Number != 2 {
			t.Fatalf("step %d waits, want 2", second.Number)
		}
		must(t, a.API.DecideStep(t.Context(), id, 2, second.Hash, true))
		m.wantResult(t, m.finish(t, id))
	})

	t.Run("a waiting task can be cancelled", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: callOnce("/book/cancelled")})
		step := m.waitingStep(t, a, id)
		must(t, b.API.CancelTask(t.Context(), id))
		wantAPIError(t, "a decision after the end", b.API.DecideStep(t.Context(), id, 1, step.Hash, true), 409, "")
		m.awaitState(t, a, id, core.TaskCancelled)
		m.wantToolRuns(t, id, 1, 0, 0)
	})

	t.Run("other clients need no approval", func(t *testing.T) {
		t.Parallel()
		wantStatus(t, a.Send(t, harness.Request{Path: "/payments/book/client", Key: "client", Body: []byte("{}")}), 200)
		m.wantExecutions(t, "client", 1)
	})

	t.Run("the proxy takes no decisions", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: callOnce("/book/proxy")})
		step := m.waitingStep(t, a, id)
		for _, path := range []string{"/_mesh/tasks/" + id + "/steps/1/decide", "/api/v1/tasks/" + id + "/steps/1/decide"} {
			resp := a.Send(t, harness.Request{
				Path: path, Header: http.Header{"Content-Type": {"application/json"}}, Body: fmt.Appendf(nil, `{"hash":%q,"approve":true}`, step.Hash),
			})
			if resp.Status/100 != 4 {
				t.Errorf("POST %s on the proxy got %s", path, resp)
			}
		}
		m.waitingStep(t, a, id)
	})
}

// F15: "also if the leader dies while the task waits".
func TestF15LeaderDiesWhileTaskWaits(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	old := m.Leader(t)
	id := m.start(t, job{script: callOnce("/book/flight")})
	hash := m.waitingStep(t, old, id).Hash
	m.killMachine(t, old)
	leader := m.Leader(t)
	if step := m.waitingStep(t, leader, id); step.Hash != hash {
		t.Errorf("the new leader shows the hash %s, want %s", step.Hash, hash)
	}
	must(t, leader.API.DecideStep(t.Context(), id, 1, hash, true))
	m.wantResult(t, m.finish(t, id))
	m.wantToolRuns(t, id, 1, 1, 1)
}

// F15: with a password, decisions need a login on localhost too. The live feed
// shows the waiting task without its input.
func TestF15DecisionsNeedLogin(t *testing.T) {
	t.Parallel()
	const password = "correct horse battery"
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	must(t, err)
	m := newTaskMesh(t, meshOptions{nodes: 1, configure: func(_ int, c *config.Config) { c.Dashboard.PasswordHash = string(hash) }})
	api := m.Nodes[0].API
	id := m.start(t, job{script: callOnce("/book/flight")})
	step := m.waitingStep(t, m.Nodes[0], id)

	var session struct {
		LoginRequired      bool `json:"login_required"`
		DecisionsNeedLogin bool `json:"decisions_need_login"`
	}
	must(t, api.Do(t.Context(), "GET", "/api/v1/session", nil, &session))
	if session.LoginRequired || !session.DecisionsNeedLogin {
		t.Errorf("the session is %+v", session)
	}

	conn, resp, err := websocket.Dial(t.Context(), "ws://"+m.Nodes[0].Config.Listen.Control+"/api/v1/stream", nil)
	must(t, err)
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(16 << 20)
	_, raw, err := conn.Read(t.Context())
	must(t, err)
	var first struct{ Tasks []harness.Task }
	must(t, json.Unmarshal(raw, &first))
	if !slices.ContainsFunc(first.Tasks, func(task harness.Task) bool { return task.ID == id && task.State == core.TaskWaitingApproval }) ||
		strings.Contains(string(raw), `"script"`) {
		t.Errorf("the feed begins with %.1000s", raw)
	}

	for _, approve := range []bool{true, false} {
		wantAPIError(t, "a decision without a login", api.DecideStep(t.Context(), id, 1, step.Hash, approve), 401, "login_required")
	}
	wantAPIError(t, "a wrong password", api.Login(t.Context(), "wrong"), 401, "wrong_password")
	wantAPIError(t, "a decision after a failed login", api.DecideStep(t.Context(), id, 1, step.Hash, true), 401, "login_required")
	m.waitingStep(t, m.Nodes[0], id)
	must(t, api.Login(t.Context(), password))
	must(t, api.DecideStep(t.Context(), id, 1, step.Hash, true))
	m.wantResult(t, m.finish(t, id))
}

// Without a password the session says so, as anyone on the machine can decide.
func TestF15SessionWithoutPassword(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	var session map[string]bool
	must(t, c.Nodes[0].API.Do(t.Context(), "GET", "/api/v1/session", nil, &session))
	if need, ok := session["decisions_need_login"]; !ok || need {
		t.Errorf("the session is %v", session)
	}
}
