//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const maxResult = 256 << 10 // of a step and of a task, from the PRD

// F13 without failed nodes: starting, steps, results and errors.
func TestF13Tasks(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	a, b := m.Nodes[0], m.Nodes[1]

	t.Run("a task runs its steps and returns its result", func(t *testing.T) {
		t.Parallel()
		const secret = "s3cret-step-body"
		tokens := make(chan string, 1)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			tokens <- r.Token
			day := r.Keep(ctx, "departure", map[string]string{"day": "monday"})
			id := r.Post(ctx, "payments", "/charge?currency=eur", secret).Response.Reply().ExecutionID
			return map[string]any{"day": day, "paid": id}
		}})
		d := m.finish(t, id)
		if d.Task.Turn != 1 || d.Task.Agent != "trip" || d.Task.Tokens != 0 || d.Task.OwnerName == "" || len(d.Steps) != 2 {
			t.Fatalf("got\n%s", m.describe(d))
		}
		var result struct {
			Day  struct{ Day string }
			Paid string
		}
		must(t, json.Unmarshal(d.Task.Result, &result))
		if result.Day.Day != "monday" || result.Paid != m.executionIDs(id, 2)[0] {
			t.Errorf("the result is %s", d.Task.Result)
		}
		value, call := d.Steps[0], d.Steps[1]
		if value.Request.Kind != core.StepValue || value.Request.Name != "departure" {
			t.Errorf("step 1 is shown as %+v", value.Request)
		}
		if q := call.Request; q.Kind != core.StepCall || q.Service != "payments" || q.Method != http.MethodPost || q.Path != "/charge?currency=eur" || q.Body != secret {
			t.Errorf("step 2 is shown as %+v", q)
		}
		if reply := call.Response.Reply(); reply.Key != core.StepKey(id, 2) || reply.Query != "currency=eur" {
			t.Errorf("the tool saw key %q and query %q", reply.Key, reply.Query)
		}
		token := <-tokens
		for _, n := range m.Nodes {
			m.awaitState(t, n, id, core.TaskCompleted)
			raw, err := n.API.Raw(t.Context(), "GET", "/api/v1/tasks/"+id, nil, nil)
			must(t, err)
			if strings.Contains(string(raw), token) || strings.Contains(n.Log(), token) || strings.Contains(n.Log(), secret) {
				t.Errorf("%s shows the token, or logs it or a body", n.Name)
			}
		}
	})

	t.Run("the list leaves out input and result", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(context.Context, *harness.Run) any { return "listed" }})
		m.finish(t, id)
		list, err := a.API.Tasks(t.Context(), 100)
		must(t, err)
		found := false
		for _, task := range list.Tasks {
			found = found || task.ID == id
			if len(task.Input) > 0 && string(task.Input) != "null" || len(task.Result) > 0 && string(task.Result) != "null" {
				t.Errorf("the list shows input %s and result %s", task.Input, task.Result)
			}
		}
		if !found || list.Counts[core.TaskCompleted] == 0 {
			t.Errorf("the list misses the task, or the counts %v are wrong", list.Counts)
		}
	})

	t.Run("a repeated start key finds the same task", func(t *testing.T) {
		t.Parallel()
		start := harness.TaskStart{Agent: "trip", Key: "start-1", Input: m.book.Add(func(context.Context, *harness.Run) any { return 1 })}
		var mu sync.Mutex
		ids, created := map[string]bool{}, 0
		var wg sync.WaitGroup
		for i := range 9 {
			wg.Go(func() {
				task, isNew, err := m.Nodes[i%3].API.StartTask(t.Context(), start)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					t.Errorf("start %d: %v", i, err)
					return
				}
				ids[task.ID] = true
				if isNew {
					created++
				}
			})
		}
		wg.Wait()
		if len(ids) != 1 || created != 1 {
			t.Fatalf("nine starts with one key made the tasks %v, %d of them as new", ids, created)
		}
		for id := range ids {
			m.finish(t, id)
			if runs := m.book.Runs(id); len(runs) != 1 {
				t.Errorf("the agent was called %d times", len(runs))
			}
			if again, isNew, err := b.API.StartTask(t.Context(), start); err != nil || isNew || again.ID != id {
				t.Errorf("a repeat after the end: %s, new %t, %v", again.ID, isNew, err)
			}
		}
		other := start
		other.Input = json.RawMessage(`{"script":"script-1","other":true}`)
		_, _, err := b.API.StartTask(t.Context(), other)
		wantAPIError(t, "the key with another input", err, 409, "conflict")
	})

	t.Run("a client starts a task through the proxy", func(t *testing.T) {
		t.Parallel()
		input := m.book.Add(func(context.Context, *harness.Run) any { return "proxied" })
		req := harness.Request{
			Path: "/_mesh/tasks", Key: "proxy-1", Header: http.Header{"Content-Type": {"application/json"}},
			Body: fmt.Appendf(nil, `{"agent":"trip","input":%s,"limits":{}}`, input),
		}
		first, again := a.Send(t, req), b.Send(t, req)
		wantStatus(t, first, 201)
		wantStatus(t, again, 200)
		var one, two core.Task
		must(t, errors.Join(json.Unmarshal(first.Body, &one), json.Unmarshal(again.Body, &two)))
		if one.ID == "" || one.ID != two.ID {
			t.Fatalf("a repeat started another task: %s, then %s", first, again)
		}
		harness.Eventually(t, harness.Patience, "the proxy shows the result", func() error {
			resp := b.Send(t, harness.Request{Method: "GET", Path: "/_mesh/tasks/" + one.ID})
			var got struct{ Task core.Task }
			if err := json.Unmarshal(resp.Body, &got); err != nil {
				return err
			}
			if string(got.Task.Result) != `"proxied"` || strings.Contains(string(resp.Body), "token\"") {
				return fmt.Errorf("got %s", resp)
			}
			return nil
		})
		req.Header, req.Key = nil, ""
		if resp := a.Send(t, req); resp.Status/100 != 4 {
			t.Errorf("a start without the JSON content type got %s", resp)
		}
	})

	t.Run("only registered agents can be started", func(t *testing.T) {
		t.Parallel()
		for _, agent := range []string{"nobody", "payments"} {
			_, _, err := a.API.StartTask(t.Context(), harness.TaskStart{Agent: agent, Input: json.RawMessage(`{}`)})
			wantAPIError(t, "a task for "+agent, err, 404, "unknown_service")
		}
		_, err := a.API.Task(t.Context(), "no-such-task")
		wantAPIError(t, "an unknown task", err, 404, "not_found")
	})

	t.Run("an agent can fail its task for good", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(context.Context, *harness.Run) any { return harness.AgentError("no seats left") }})
		d := m.awaitState(t, a, id, core.TaskFailed)
		if !strings.Contains(d.Task.Reason, "no seats left") || len(m.book.Runs(id)) != 1 {
			t.Errorf("got\n%s", m.describe(d))
		}
	})

	t.Run("an error of the service is a result", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{
			tool: map[int]harness.Behavior{1: {Status: 500}},
			script: func(ctx context.Context, r *harness.Run) any {
				return r.Post(ctx, "payments", "/charge", "{}").Response.StatusCode
			},
		})
		if d := m.finish(t, id); string(d.Task.Result) != "500" {
			t.Errorf("the agent received %s", d.Task.Result)
		}
		m.wantToolRuns(t, id, 1, 1, 1)
	})

	t.Run("a new turn replays finished steps and calls nothing", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 3)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			kept := r.Do(ctx, harness.Value{Name: "turn", Value: r.Turn})
			paid := r.Post(ctx, "payments", "/charge", "{}")
			if r.Turn == 1 {
				r.Abandon() // the run ends without a result
			}
			answers <- kept
			answers <- paid
			answers <- r.Post(ctx, "payments", "/charge", "{}")
			return nil
		}})
		d := m.finish(t, id)
		kept, paid, fresh := <-answers, <-answers, <-answers
		if !kept.Replayed || string(kept.Value) != "1" {
			t.Errorf("the value of the first turn came back as %s", kept)
		}
		if !paid.Replayed || paid.Response.Reply().ExecutionID != m.executionIDs(id, 2)[0] {
			t.Errorf("the call of the first turn came back as %s", paid)
		}
		if fresh.Replayed || d.Task.Turn != 2 || d.Steps[1].Turn != 1 || d.Steps[2].Turn != 2 {
			t.Errorf("the new step was answered with %s\n%s", fresh, m.describe(d))
		}
		m.wantToolRuns(t, id, 2, 1, 1)
		m.wantToolRuns(t, id, 3, 1, 1)
	})

	t.Run("a step can be sent again in the same turn", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 2)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			call := harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: "{}"}
			answers <- r.Do(ctx, call)
			again, _ := r.Until(ctx, 1, call)
			answers <- again
			return nil
		}})
		first, again := receive(t, answers, "the first answer"), receive(t, answers, "the second answer")
		if first.Replayed || !again.Replayed || string(again.Response.Bytes()) != string(first.Response.Bytes()) {
			t.Errorf("got %s, then %s", first, again)
		}
		m.finish(t, id)
		m.wantToolRuns(t, id, 1, 1, 1)
	})

	t.Run("an agent that does not repeat its steps is stopped", func(t *testing.T) {
		t.Parallel()
		for name, second := range map[string]harness.Call{
			"another body":   {Service: "payments", Method: "POST", Path: "/charge", Body: `{"amount":2}`},
			"another path":   {Service: "payments", Method: "POST", Path: "/charge/now", Body: `{"amount":1}`},
			"another method": {Service: "payments", Method: "PUT", Path: "/charge", Body: `{"amount":1}`},
		} {
			answers := make(chan harness.StepAnswer, 1)
			id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
				if r.Turn == 1 {
					r.Do(ctx, harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: `{"amount":1}`})
					r.Abandon()
				}
				got, _ := r.Until(ctx, 1, second)
				answers <- got
				return nil
			}})
			wantStepAnswer(t, name, receive(t, answers, "the answer"), 422, "step_mismatch")
			d := m.awaitState(t, a, id, core.TaskFailed)
			if d.Task.Reason == "" || d.Task.Steps != 1 {
				t.Errorf("%s: got\n%s", name, m.describe(d))
			}
			m.wantToolRuns(t, id, 1, 1, 1)
		}
	})

	t.Run("a broken step saves nothing and leaves its number free", func(t *testing.T) {
		t.Parallel()
		good := harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: "{}"}
		bad := []struct {
			name   string
			number int
			step   harness.Call
			status int
			code   string
		}{
			{"an unknown service", 1, harness.Call{Service: "nobody", Method: "POST", Path: "/"}, 404, "unknown_service"},
			{"a gap in the numbers", 2, good, 400, "bad_request"},
			{"no path", 1, harness.Call{Service: "payments", Method: "POST"}, 400, "bad_request"},
			{"a large body", 1, harness.Call{Service: "payments", Method: "POST", Path: "/charge", Body: strings.Repeat("x", maxResult+1)}, 413, "body_too_large"},
		}
		answers := make(chan harness.StepAnswer, len(bad))
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			for _, tc := range bad {
				got, _ := r.Until(ctx, tc.number, tc.step)
				answers <- got
			}
			r.Do(ctx, good)
			return nil
		}})
		for _, tc := range bad {
			wantStepAnswer(t, tc.name, receive(t, answers, "the answer to "+tc.name), tc.status, tc.code)
		}
		if d := m.finish(t, id); d.Task.Steps != 1 {
			t.Errorf("got\n%s", m.describe(d))
		}
	})

	t.Run("a wrong token is refused", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 3)
		step := harness.Value{Name: "x", Value: 1}
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			for _, auth := range []string{"", "Bearer wrong", r.Token} {
				got, _ := r.SendAs(ctx, auth, 1, step)
				answers <- got
			}
			return nil
		}})
		for _, name := range []string{"no token", "a wrong token", "a token without its scheme"} {
			wantStepAnswer(t, name, receive(t, answers, "the answer to "+name), 401, "bad_token")
		}
		if d := m.finish(t, id); d.Task.Steps != 0 {
			t.Errorf("got\n%s", m.describe(d))
		}
	})

	t.Run("large answers are recorded without their content", func(t *testing.T) {
		t.Parallel()
		answers := make(chan harness.StepAnswer, 3)
		id := m.start(t, job{
			tool: map[int]harness.Behavior{1: {Size: maxResult}, 2: {Status: 201, Size: 2 * mebibyte}},
			script: func(ctx context.Context, r *harness.Run) any {
				over, huge := r.Post(ctx, "payments", "/charge", "{}"), r.Post(ctx, "payments", "/charge", "{}")
				if r.Turn == 1 {
					answers <- over
					answers <- huge
					r.Abandon()
				}
				answers <- huge
				return nil
			},
		})
		for i, status := range []int{200, 201, 201} {
			got := receive(t, answers, "an answer")
			if got.Status != "done" || got.Response.StatusCode != status || !got.Response.BodyOmitted || len(got.Response.Bytes()) != 0 || got.Replayed != (i == 2) {
				t.Errorf("answer %d is %s", i+1, got)
			}
		}
		d := m.finish(t, id)
		if !d.Steps[1].Response.BodyOmitted {
			t.Errorf("got\n%s", m.describe(d))
		}
		m.wantToolRuns(t, id, 1, 1, 1)
		m.wantToolRuns(t, id, 2, 1, 1)
	})

	t.Run("binary bodies survive", func(t *testing.T) {
		t.Parallel()
		body := []byte{0xff, 0, 0xfe}
		answers := make(chan harness.StepAnswer, 1)
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			answers <- r.Do(ctx, harness.Call{Service: "payments", Method: "POST", Path: "/charge", ContentType: "image/x", BodyBase64: body})
			return nil
		}})
		got := receive(t, answers, "the answer").Response.Reply()
		direct := a.Send(t, harness.Request{Path: "/payments/other", Body: body}).Reply()
		if got.BodySHA256 == "" || got.BodySHA256 != direct.BodySHA256 {
			t.Errorf("the tool received the hash %s, want %s", got.BodySHA256, direct.BodySHA256)
		}
		if d := m.finish(t, id); string(d.Steps[0].Request.BodyBase64) != string(body) {
			t.Errorf("the request is shown as %+v", d.Steps[0].Request)
		}
	})

	t.Run("a final result over the limit fails the task", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(context.Context, *harness.Run) any { return strings.Repeat("x", maxResult+1) }})
		if d := m.awaitState(t, a, id, core.TaskFailed); d.Task.Reason == "" || len(d.Task.Result) > 0 && string(d.Task.Result) != "null" {
			t.Errorf("got\n%s", m.describe(d))
		}
	})

	t.Run("clients cannot use the keys of steps", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{core.StepKey("some-task", 1), core.TaskKeyPrefix} {
			for _, n := range m.Nodes {
				wantMeshError(t, n.Send(t, charge(key)), 400, "bad_key")
			}
			m.wantExecutions(t, key, 0)
		}
	})
}

// F14: five owners in a row without a new step end the task, but a task that
// makes progress may have as many owners as it needs.
func TestF14FruitlessOwners(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	t.Run("without progress", func(t *testing.T) {
		t.Parallel()
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			r.Keep(ctx, "first", 1) // finished by the first owner only
			r.Abandon()
			return nil
		}})
		d := m.awaitState(t, m.Nodes[0], id, core.TaskFailed)
		runs := m.book.Runs(id)
		if len(runs) != 6 || d.Task.Reason == "" { // the first one made progress
			t.Fatalf("got\n%s", m.describe(d))
		}
		if early, late := runs[2].Started.Sub(runs[1].Started), runs[5].Started.Sub(runs[4].Started); late <= early {
			t.Errorf("the delays do not grow: %s, later %s", early, late)
		}
	})
	t.Run("with progress", func(t *testing.T) {
		t.Parallel()
		const steps = 7
		id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any {
			for n := range steps {
				if !r.Do(ctx, harness.Value{Name: "part", Value: n}).Replayed && n < steps-1 {
					r.Drop()
				}
			}
			return nil
		}})
		if d := m.finish(t, id); d.Task.Turn != steps || d.Task.Steps != steps {
			t.Errorf("got\n%s", m.describe(d))
		}
	})
}

// "No other healthy copy of the agent exists": the task waits until there is one.
func TestF13TaskWaitsForAnAgent(t *testing.T) {
	t.Parallel()
	m := newTaskMesh(t, meshOptions{})
	for _, a := range m.agents {
		a.SetHealthy(false)
	}
	m.WaitRoutable(t, "trip", 0)
	id := m.start(t, job{script: func(ctx context.Context, r *harness.Run) any { return r.Agent() }})
	harness.Consistently(t, 2*time.Second, "the task waits", func() error {
		d, err := m.Nodes[0].API.Task(t.Context(), id)
		if err != nil {
			return err
		}
		if d.Task.State != core.TaskQueued || len(m.book.Runs(id)) > 0 {
			return fmt.Errorf("it is not queued:\n%s", m.describe(d))
		}
		return nil
	})
	m.agents[1].SetHealthy(true)
	if d := m.finish(t, id); string(d.Task.Result) != `"trip-2"` || d.Task.OwnerNode != m.Nodes[1].ID {
		t.Errorf("got\n%s", m.describe(d))
	}
}

// F13: a rule raises the time limit of a call above the request timeout, also
// when the call crosses to another node.
func TestF13RuleTimeout(t *testing.T) {
	t.Parallel()
	const requestTimeout, answerTime = time.Second, 3 * time.Second
	m := newTaskMesh(t, meshOptions{copyOn: []int{1}, configure: shortTimeout(requestTimeout)})
	m.putRule(t, core.Rule{Method: "POST", Path: "/payments/slow/*", IdempotencyKey: core.KeyOptional, TimeoutMS: 20_000})
	m.payments[0].SetBehavior(harness.Behavior{After: answerTime})

	id := m.startOn(t, m.Nodes[0], job{script: func(ctx context.Context, r *harness.Run) any {
		return r.Post(ctx, "payments", "/slow/model", "{}").Response.StatusCode
	}})
	slow := harness.Request{Path: "/payments/slow/client", Body: []byte("{}")}
	keyed, short := slow, charge("short")
	keyed.Key = "slow-key"
	plain, protected, limited := async(t, m.Nodes[2], slow), async(t, m.Nodes[0], keyed), async(t, m.Nodes[2], short)
	for name, ch := range map[string]<-chan answer{"an unprotected request": plain, "a protected request": protected} {
		if got := <-ch; got.err != nil || got.resp.Status != 200 || got.resp.MeshError() != "" {
			t.Errorf("%s with a longer limit got %s, %v", name, got.resp, got.err)
		}
	}
	got := <-limited
	must(t, got.err)
	wantMeshError(t, got.resp, 504, "outcome_unknown")
	d := m.finish(t, id)
	if string(d.Task.Result) != "200" || d.Task.Turn != 1 || d.Steps[0].FinishedAt.Sub(d.Steps[0].StartedAt) < answerTime-requestTimeout {
		t.Errorf("got\n%s", m.describe(d))
	}
	m.wantToolRuns(t, id, 1, 1, 1)
}
