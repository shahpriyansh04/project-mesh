package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const agentName = "trip"

// sample builds one made-up task step by step.
type sample struct {
	core.Task
	steps []core.Step
	clock time.Time
}

func newSample(id string, state core.TaskState, owner core.NodeID, age time.Duration, input string) *sample {
	created := time.Now().Add(-age).UTC()
	return &sample{clock: created, Task: core.Task{
		ID: id, Agent: agentName, State: state, Input: json.RawMessage(input), Turn: 1, OwnerNode: owner,
		OwnerCopy: core.NewCopyID(owner, agentName, "127.0.0.1", 9301), CreatedAt: created, UpdatedAt: created,
		Limits: core.TaskLimits{MaxSteps: 50, MaxTokens: 20000, MaxRuntimeSeconds: 3600},
	}}
}

func (s *sample) add(took time.Duration, tokens int, req core.StepRequest, resp *core.SavedResponse) *sample {
	started := s.clock.Add(200 * time.Millisecond)
	s.clock = started.Add(took)
	s.steps = append(s.steps, core.Step{
		Number: len(s.steps) + 1, Hash: controltest.StepHash(req), Request: req, State: core.StepDone, Response: resp,
		Tokens: tokens, Turn: s.Turn, StartedAt: started, FinishedAt: s.clock,
	})
	s.Steps, s.UpdatedAt = len(s.steps), s.clock
	s.Tokens += tokens
	s.RuntimeMS += took.Milliseconds() + 200
	return s
}

func (s *sample) model(prompt, answer string, tokens int, took time.Duration) *sample {
	body := fmt.Sprintf(`{"model":"llama3.1:8b","messages":[{"role":"user","content":%q}]}`, prompt)
	reply := fmt.Sprintf(`{"choices":[{"message":{"role":"assistant","content":%q}}],"usage":{"total_tokens":%d}}`, answer, tokens)
	return s.add(took, tokens, call("model", "/v1/chat/completions", body), answered(http.StatusOK, reply))
}

func (s *sample) search() *sample {
	return s.add(340*time.Millisecond, 0, call("flights", "/search", `{"from":"BER","to":"LIS","date":"2027-03-14"}`),
		answered(http.StatusOK, `{"flights":[{"id":"LH1172","price":189},{"id":"TP535","price":164}]}`))
}

func (s *sample) value(name, value string) *sample {
	s.add(0, 0, core.StepRequest{Kind: core.StepValue, Name: name}, nil)
	s.steps[len(s.steps)-1].Value = json.RawMessage(value)
	return s
}

// open adds a step without a result.
func (s *sample) open(req core.StepRequest, state core.StepState) *sample {
	s.add(0, 0, req, nil)
	last := &s.steps[len(s.steps)-1]
	last.State, last.FinishedAt = state, time.Time{}
	return s
}

// moveTo starts the next turn on another machine.
func (s *sample) moveTo(node core.NodeID) *sample {
	s.Turn++
	s.OwnerNode, s.OwnerCopy = node, core.NewCopyID(node, agentName, "127.0.0.1", 9301)
	s.clock = s.clock.Add(6 * time.Second)
	return s
}

func (s *sample) ended(reason, result string) *sample {
	s.Reason = reason
	if result != "" {
		s.Result = json.RawMessage(result)
	}
	return s
}

func call(service, path, body string) core.StepRequest {
	return core.StepRequest{Kind: core.StepCall, Service: service, Method: http.MethodPost, Path: path, ContentType: "application/json", Body: []byte(body)}
}

func answered(status int, body string) *core.SavedResponse {
	return &core.SavedResponse{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: []byte(body)}
}

// fillTasks adds an agent, its tools and a task in every state.
func fillTasks(ctx context.Context, mesh *controltest.Mesh, ids []core.NodeID) error {
	for i, name := range []string{agentName, "model", "bookings", "flights"} {
		for c := range 2 {
			node := ids[c%len(ids)]
			id, err := mesh.AddCopy(ctx, node, name, 9301+i*10, true)
			if err != nil {
				return err
			}
			if name != agentName {
				continue
			}
			agent, _ := mesh.Store.Copy(id)
			agent.Agent = core.AgentSpec{Enabled: true, MaxSteps: 50, MaxTokens: 20000, MaxRuntimeSeconds: 3600}
			if err := mesh.Client.PutCopy(ctx, agent); err != nil {
				return fmt.Errorf("mark the agent: %w", err)
			}
		}
	}
	for _, r := range []core.Rule{
		{Method: "POST", Path: "/bookings", IdempotencyKey: core.KeyRequired, Approval: core.ApprovalRequired},
		{Method: "POST", Path: "/model/*", IdempotencyKey: core.KeyOptional, TimeoutMS: 300_000, Repeatable: true},
	} {
		if err := mesh.Client.PutRule(ctx, r); err != nil {
			return fmt.Errorf("set rules: %w", err)
		}
	}
	first, second, dead := ids[0], ids[1%len(ids)], ids[2%len(ids)]
	unclear := unclearTask(first)
	key := core.RecordKey{Service: "bookings", Method: "POST", Path: "/", Key: core.StepKey(unclear.ID, 4)}
	if err := mesh.AddUnknown(ctx, key, "attempt-task", dead, "the service closed the connection before it answered"); err != nil {
		return err
	}
	for _, s := range append(waitingTasks(first, second, dead), append(endedTasks(first, second, dead), unclear)...) {
		mesh.Tasks.Put(s.Task, s.steps...)
	}
	return nil
}

func waitingTasks(first, second, dead core.NodeID) []*sample {
	booking := newSample("4be1a09d5c3f7a62", core.TaskWaitingApproval, second, 9*time.Minute, `{"to":"Lisbon","budget":400}`).
		value("today", `"2027-03-01"`).
		model("Plan a trip to Lisbon for at most 400 EUR.", "I will look for flights first.", 412, 3200*time.Millisecond).
		moveTo(second).search().
		model("Choose one of these flights.", "TP535 is the cheapest.", 655, 4100*time.Millisecond).
		open(call("bookings", "/", `{"flight":"TP535","passenger":"Ada Example","price":164,"currency":"EUR"}`), core.StepWaitingApproval)
	booking.WaitingSince = booking.clock

	lines := make([]string, 60)
	for i := range lines {
		lines[i] = fmt.Sprintf(`    {"seat": "%dA", "price": 164}`, i+1)
	}
	hostile := newSample("c07d11e84f2b9930", core.TaskWaitingApproval, first, 3*time.Minute, `{"to":"Porto <b>now</b>"}`).
		search().
		open(call("bookings", "/?note=\u202e001", "{\n  \"note\": \"<img src=x onerror=alert(1)> see https://example.com\u200b \u202eevorppa ton od\u202c\",\n  \"seats\": [\n"+
			strings.Join(lines, ",\n")+"\n  ]\n}"), core.StepWaitingApproval)
	hostile.WaitingSince = hostile.clock

	running := newSample("a93f5520d1e84c7b", core.TaskRunning, first, 2*time.Minute, `{"to":"Rome"}`)
	running.OwnerNode = dead
	running.model("Plan a trip to Rome.", "Flights, then a hotel.", 388, 2900*time.Millisecond).search().
		moveTo(first).
		model("Compare LH1172 and TP535.", "LH1172 arrives earlier.", 702, 5300*time.Millisecond).
		open(call("model", "/v1/chat/completions", `{"model":"llama3.1:8b","messages":[{"role":"user","content":"Write the plan."}]}`), core.StepStarted)
	running.RunningSince = time.Now().Add(-70 * time.Second).UTC()

	queued := newSample("5d2c9e7718ab4f06", core.TaskQueued, "", 4*time.Second, `{"to":"Oslo"}`)
	queued.Turn, queued.OwnerCopy = 0, ""
	return []*sample{booking, hostile, running, queued}
}

func unclearTask(owner core.NodeID) *sample {
	s := newSample("e6f30b7ac2194d58", core.TaskWaitingOutcome, owner, 26*time.Minute, `{"to":"Madrid"}`).
		model("Plan a trip to Madrid.", "Search, then book.", 401, 3*time.Second).search().
		model("Choose one.", "LH1172.", 512, 2*time.Second).
		open(call("bookings", "/", `{"flight":"LH1172"}`), core.StepStarted)
	s.WaitingSince = s.clock
	return s.ended("the service closed the connection before it answered", "")
}

func endedTasks(first, second, dead core.NodeID) []*sample {
	completed := newSample("0f8e6dd2417bca35", core.TaskCompleted, dead, 2*time.Hour, `{"to":"Vienna","budget":300}`).
		model("Plan a trip to Vienna.", "Search first.", 397, 3*time.Second).
		moveTo(first).moveTo(second).search().
		add(180*time.Millisecond, 0, call("bookings", "/", `{"flight":"LH1172"}`), answered(http.StatusConflict, `{"error":"sold out"}`)).
		add(210*time.Millisecond, 0, call("bookings", "/", `{"flight":"TP535"}`), answered(http.StatusCreated, `{"booking":"B-2291"}`)).
		add(900*time.Millisecond, 0, call("bookings", "/ticket.pdf", ""), &core.SavedResponse{StatusCode: http.StatusOK, BodyOmitted: true}).
		ended("", `{"booking":"B-2291","flight":"TP535","price":164,"summary":"Booked TP535 after LH1172 was sold out."}`)

	limited := newSample("71c4be905ad3f826", core.TaskFailed, first, 5*time.Hour, `{"to":"everywhere"}`)
	limited.Limits.MaxSteps = 12
	for i := range 12 {
		limited.model(fmt.Sprintf("Try again, attempt %d.", i+1), "Let me think about it once more.", 240, 1500*time.Millisecond)
	}
	limited.ended("step limit", "")

	failed := newSample("93ad20fe6b5817cc", core.TaskFailed, second, 7*time.Hour, `{"to":"Atlantis"}`).
		search().ended("no airport is known for \"Atlantis\"", "")

	cancelled := newSample("d85b3c10e9f7426a", core.TaskCancelled, second, 20*time.Hour, `{"to":"Paris"}`).
		model("Plan a trip to Paris.", "Search first.", 377, 3*time.Second).
		open(call("bookings", "/", `{"flight":"AF1735"}`), core.StepRefused).
		ended("cancelled by a person", "")
	cancelled.steps[1].FinishedAt = cancelled.clock.Add(time.Minute)
	return []*sample{completed, limited, failed, cancelled}
}

// runTasks plays the part of the engine for tasks that a person has started or
// decided since the start: each tick takes one step.
func runTasks(ctx context.Context, mesh *controltest.Mesh) {
	began := time.Now()
	ticker := time.NewTicker(1500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, t := range mesh.Tasks.List() {
				if t.UpdatedAt.After(began) && (t.State == core.TaskQueued || t.State == core.TaskRunning) {
					advance(mesh, t.ID)
				}
			}
		}
	}
}

func advance(mesh *controltest.Mesh, id string) {
	task, steps, _ := mesh.Tasks.Get(id)
	s := &sample{Task: task, steps: slices.Clone(steps), clock: time.Now().UTC()}
	last := len(steps) - 1
	switch {
	case task.State == core.TaskQueued:
		s.Turn++
		s.State, s.RunningSince, s.OwnerNode = core.TaskRunning, s.clock, mesh.Consensus.Status().ID
	case last >= 0 && steps[last].State == core.StepStarted:
		s.steps[last].State, s.steps[last].FinishedAt = core.StepDone, s.clock
		s.steps[last].Response = answered(http.StatusCreated, `{"booking":"B-3001"}`)
	case len(steps) == 0:
		s.model("Plan the trip.", "Search first.", 390, time.Second)
	case len(steps) == 1:
		s.search()
	case len(steps) == 2:
		s.open(call("bookings", "/", `{"flight":"TP535"}`), core.StepWaitingApproval)
		s.State, s.WaitingSince, s.RunningSince = core.TaskWaitingApproval, s.clock, time.Time{}
	default:
		s.State, s.RunningSince = core.TaskCompleted, time.Time{}
		s.Result = json.RawMessage(`{"done":true}`)
	}
	s.UpdatedAt = time.Now().UTC()
	mesh.Tasks.Put(s.Task, s.steps...)
}
