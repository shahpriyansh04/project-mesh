package tasks

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

func TestTaskRunsToItsResult(t *testing.T) {
	play(t, 3, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any {
			v := r.step(1, value("day", map[string]string{"a": "<b>"}))
			c := r.step(2, post("/checked?x=1", "in"))
			return []any{v.Value, c.body(), c.Response.StatusCode, r.Turn, r.Input}
		})
		id := m.startTask(core.TaskLimits{})
		task := m.untilState(id, core.TaskCompleted, time.Second)
		m.wantResult(id, `[{"a":"\u003cb\u003e"},"mesh-task-task1-2 run 1",201,1,{"to":"Rome"}]`)
		if task.OwnerCopy == "" || task.Turn != 1 || task.Steps != 2 {
			t.Errorf("task = %+v", task)
		}
		for _, n := range m.nodes {
			if got, steps, _ := n.tasks.Get(id); got.State != core.TaskCompleted || len(steps) != 2 {
				t.Errorf("%s shows %+v", n.id, got)
			}
		}
	})
}

// The owner of the first turn dies at every point of a step.
func TestTakeoverAfterACrash(t *testing.T) {
	for _, op := range []string{"assign_task", "begin_step", "begin_record", "complete_record", "finish_step", "end_turn"} {
		for name, f := range map[string]fault{"before": crashBefore, "after": crashAfter} {
			for _, path := range []string{"/checked", "/repeatable"} {
				t.Run(fmt.Sprintf("%s/%s%s", name, op, path), func(t *testing.T) {
					play(t, 3, func(t *testing.T, m *mesh) {
						m.everywhere(calls("/checked", path, "/checked"))
						count := 0
						m.set(func() {
							m.fault = func(got string, _ *node) fault {
								if got == op {
									count++
								}
								if got == op && (count == 2 || (count == 1 && (op == "end_turn" || op == "assign_task"))) {
									count = 100
									return f
								}
								return faultNone
							}
						})
						id := m.startTask(core.TaskLimits{})
						m.until("the crash", 5*time.Second, func() bool {
							m.mu.Lock()
							defer m.mu.Unlock()
							return m.all[0].crashed || m.all[1].crashed || m.all[2].crashed
						})
						if m.node("n1").crashed {
							m.elect("n2")
						}
						m.untilState(id, core.TaskCompleted, 30*time.Second)
						for step := 1; step <= 3; step++ {
							limit := 1
							if step == 2 && path == "/repeatable" {
								limit = 2
							}
							if runs := m.runsOf(id, step); runs < 1 || runs > limit {
								t.Errorf("step %d ran %d times", step, runs)
							}
						}
					})
				})
			}
		}
	}
}

func TestNewOwnerWaitsForTheRunningCall(t *testing.T) {
	play(t, 3, func(t *testing.T, m *mesh) {
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 20 * time.Second} })
		script := calls("/checked")
		m.everywhere(func(r *agentRun) any {
			if r.Turn == 1 { // the agent dies while its call runs
				ctx, cancel := context.WithTimeout(r.ctx, time.Second)
				defer cancel()
				_, _ = r.send(ctx, 1, post("/checked", "1"))
				return raw{http.StatusInternalServerError, ""}
			}
			return script(r)
		})
		id := m.startTask(core.TaskLimits{})
		task := m.untilState(id, core.TaskCompleted, 21*time.Second)
		if runs := m.runsOf(id, 1); runs != 1 || task.Turn != 2 {
			t.Errorf("%d runs, turn %d", runs, task.Turn)
		}
	})
}

// An owner that is cut off keeps running, and returns after another has taken over.
func TestOwnerReturnsAfterAPartition(t *testing.T) {
	play(t, 3, func(t *testing.T, m *mesh) {
		script := calls("/checked", "/slow", "/checked")
		m.everywhere(script)
		m.toolAnswers(func(_ string, req core.DispatchRequest) toolAnswer {
			if req.Request.URL.Path == "/slow" {
				return toolAnswer{delay: 30 * time.Second}
			}
			return toolAnswer{}
		})
		for _, n := range m.nodes {
			n.agent.stubborn = true
			n.agent.down = n.id == "n1" // the leader stays
		}
		id := m.startTask(core.TaskLimits{})
		m.until("the slow call", 5*time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Steps == 2 })
		first, _ := m.truth.TaskStatus(id)
		old := m.node(first.OwnerNode)
		old.cutOff()
		m.until("the next owner", 10*time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Turn == 2 })
		time.Sleep(15 * time.Second)
		old.heal()
		m.untilState(id, core.TaskCompleted, time.Minute)
		time.Sleep(time.Second)
		answers := old.agent.runs[0].answers
		if last := answers[len(answers)-1]; last.Code != "not_owner" {
			t.Errorf("the old owner was answered %+v", last)
		}
		for step := 1; step <= 3; step++ {
			if runs := m.runsOf(id, step); runs != 1 {
				t.Errorf("step %d ran %d times", step, runs)
			}
		}
	})
}

// Every command is lost, refused, applied without an answer, or applied twice
// before it succeeds.
func TestUnreliableCommits(t *testing.T) {
	for name, f := range map[string]fault{"refused": noLeader, "lost": lost, "applied": applied, "twice": twice} {
		t.Run(name, func(t *testing.T) {
			play(t, 2, func(t *testing.T, m *mesh) {
				m.everywhere(calls("/checked", "/risky", "/checked"))
				tries := map[string]int{}
				m.set(func() {
					m.fault = func(op string, _ *node) fault {
						tries[op]++
						if f == twice || tries[op]%2 == 1 {
							return f
						}
						return faultNone
					}
				})
				svc := m.node("n2").tasks
				task, err := svc.Start(t.Context(), core.StartTask{Agent: "trip"})
				must(t, err)
				m.untilState(task.ID, core.TaskWaitingApproval, 30*time.Second)
				s, _ := m.truth.TaskStatus(task.ID)
				must(t, svc.Decide(t.Context(), task.ID, 2, s.Last.Hash, true))
				m.untilState(task.ID, core.TaskCompleted, 60*time.Second)
				for step := 1; step <= 3; step++ {
					if runs := m.runsOf(task.ID, step); runs != 1 {
						t.Errorf("step %d ran %d times", step, runs)
					}
				}
				if len(m.truth.Tasks()) != 1 {
					t.Errorf("%d tasks were started", len(m.truth.Tasks()))
				}
			})
		})
	}
}

func TestApprovalSurvivesTheLeader(t *testing.T) {
	for _, approve := range []bool{true, false} {
		t.Run(fmt.Sprint(approve), func(t *testing.T) {
			play(t, 3, func(t *testing.T, m *mesh) {
				m.everywhere(calls("/risky", "/checked"))
				id := m.startTask(core.TaskLimits{})
				m.untilState(id, core.TaskWaitingApproval, time.Second)
				s, _ := m.truth.TaskStatus(id)
				m.node("n1").crash()
				time.Sleep(time.Hour)
				m.elect("n2")
				if m.runsOf(id, 1) != 0 {
					t.Error("the step ran without approval")
				}
				svc := m.node("n3").tasks
				if err := svc.Decide(t.Context(), id, 1, "other", true); !errors.Is(err, core.ErrConflict) {
					t.Errorf("decision about another request: %v", err)
				}
				must(t, svc.Decide(t.Context(), id, 1, s.Last.Hash, approve))
				// The next owner dies as well. Nobody is asked again.
				if approve {
					m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 2 * time.Second} })
				}
				m.untilState(id, core.TaskCompleted, time.Minute)
				task, _, _ := m.truth.Task(id)
				want := `["refused","mesh-task-task1-2 run 1"]`
				if approve {
					want = `["mesh-task-task1-1 run 1","mesh-task-task1-2 run 1"]`
				}
				m.wantResult(id, want)
				if task.RuntimeMS > 10_000 || task.FruitlessRuns != 0 {
					t.Errorf("waiting was counted: %+v", task)
				}
			})
		})
	}
}

func TestUnknownOutcomeWaitsForAPerson(t *testing.T) {
	for _, outcome := range []string{"completed", "not_done", "before the pause"} {
		t.Run(outcome, func(t *testing.T) {
			play(t, 3, func(t *testing.T, m *mesh) {
				m.everywhere(calls("/plain"))
				broken := true
				m.toolAnswers(func(string, core.DispatchRequest) toolAnswer {
					if broken {
						broken = false
						return toolAnswer{after: errors.New("connection lost")}
					}
					return toolAnswer{}
				})
				settle := func() {
					rec := m.truth.OpenRecords()[0]
					resp := core.SavedResponse{StatusCode: 200, Body: []byte("by hand")}
					if outcome == "not_done" {
						must(t, m.node("n2").resolver.Resolve(t.Context(), rec.AttemptID, outcome, nil))
						return
					}
					must(t, m.node("n2").resolver.Resolve(t.Context(), rec.AttemptID, "completed", &resp))
				}
				if outcome == "before the pause" {
					m.set(func() {
						m.fault = func(op string, _ *node) fault {
							if op != "pause_outcome" {
								return faultNone
							}
							m.fault = func(string, *node) fault { return faultNone }
							go settle() // the pause is refused once and comes too late then
							return noLeader
						}
					})
				}
				id := m.startTask(core.TaskLimits{})
				if outcome != "before the pause" {
					task := m.untilState(id, core.TaskWaitingOutcome, 10*time.Second)
					m.elect("n3")
					time.Sleep(time.Hour)
					if now, _, _ := m.truth.Task(id); now.State != core.TaskWaitingOutcome || now.RuntimeMS != task.RuntimeMS {
						t.Errorf("task = %+v", now)
					}
					settle()
				}
				task := m.untilState(id, core.TaskCompleted, 10*time.Second)
				want, runs := `["by hand"]`, 1
				if outcome == "not_done" {
					want, runs = `["mesh-task-task1-1 run 2"]`, 2
				}
				m.wantResult(id, want)
				if got := m.runsOf(id, 1); got != runs {
					t.Errorf("the call ran %d times, want %d", got, runs)
				}
				if outcome == "before the pause" && task.Turn != 1 {
					t.Errorf("the task was paused although the outcome was settled: %+v", task)
				}
			})
		})
	}
}

// The new owner finds a record that lost its body to the limit on saved bodies.
func TestTakeoverWithoutTheSavedBody(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any {
			ans := r.step(1, post("/plain", ""))
			return []any{ans.Status, ans.Response.StatusCode, ans.Response.BodyOmitted, ans.Replayed}
		})
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer {
			return toolAnswer{after: errors.New("connection lost")}
		})
		id := m.startTask(core.TaskLimits{})
		m.untilState(id, core.TaskWaitingOutcome, 10*time.Second)
		rec := m.truth.OpenRecords()[0]
		must(t, m.admin().ResolveCompleted(t.Context(), rec.Key, rec.AttemptID, core.SavedResponse{StatusCode: 201, BodyOmitted: true}))
		task := m.untilState(id, core.TaskCompleted, 5*time.Second)
		m.wantResult(id, `["done",201,true,true]`)
		if runs := m.runsOf(id, 1); runs != 1 || task.Turn != 2 {
			t.Errorf("%d runs, turn %d", runs, task.Turn)
		}
	})
}

func TestRepeatableCallRunsAgain(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.everywhere(calls("/repeatable"))
		first := true
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer {
			defer func() { first = false }()
			if first {
				return toolAnswer{after: errors.New("connection lost")}
			}
			return toolAnswer{}
		})
		id := m.startTask(core.TaskLimits{})
		if task := m.untilState(id, core.TaskCompleted, 10*time.Second); task.Turn != 1 {
			t.Errorf("the task needed %d turns", task.Turn)
		}
		m.wantResult(id, `["mesh-task-task1-1 run 2"]`)
	})
}

func TestCancelSavesTheRunningCall(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 10 * time.Second} })
		var ended time.Time
		m.everywhere(func(r *agentRun) any {
			r.step(1, post("/checked", ""))
			ended = time.Now()
			return nil
		})
		id := m.startTask(core.TaskLimits{})
		m.until("the call", time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Steps == 1 })
		time.Sleep(time.Second)
		cancelled := time.Now()
		must(t, m.node("n2").tasks.Cancel(t.Context(), id))
		must(t, m.node("n1").tasks.Cancel(t.Context(), id))
		m.until("the answer", 10*time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Last.State == core.StepDone })
		if ended.Sub(cancelled) > time.Second {
			t.Error("the connection to the agent stayed open")
		}
		if task, _, _ := m.truth.Task(id); task.State != core.TaskCancelled {
			t.Errorf("task = %+v", task)
		}
	})
}

func TestStoppingNodeHandsItsTaskBack(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.node("n1").agent.down = true
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 5 * time.Second} })
		m.everywhere(calls("/checked"))
		id := m.startTask(core.TaskLimits{})
		m.until("the call", time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Steps == 1 })
		n1, n2 := m.node("n1"), m.node("n2")
		n1.agent.mu.Lock()
		n1.agent.down = false
		n1.agent.mu.Unlock()
		time.Sleep(time.Second)
		n2.stop()
		m.until("the next turn", time.Second, func() bool { s, _ := m.truth.TaskStatus(id); return s.Turn == 2 })
		task := m.untilState(id, core.TaskCompleted, 10*time.Second)
		if runs := m.runsOf(id, 1); runs != 1 || task.OwnerNode != "n1" {
			t.Errorf("%d runs, owner %s", runs, task.OwnerNode)
		}
	})
}

func TestStopDoesNotCountAsFruitless(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any { <-r.ctx.Done(); return nil })
		id := m.startTask(core.TaskLimits{})
		m.untilState(id, core.TaskRunning, time.Second)
		synctest.Wait()
		n := m.node("n1")
		n.stop()
		m.untilState(id, core.TaskQueued, time.Second)
		if task, _, _ := m.truth.Task(id); task.FruitlessRuns != 0 {
			t.Errorf("%d fruitless runs", task.FruitlessRuns)
		}
		n.crash()
		m.start("n1", "s2")
		m.everywhere(func(*agentRun) any { return "ok" })
		m.untilState(id, core.TaskCompleted, time.Second)
	})
}

// A stopping node without a majority must not hang.
func TestStopWithoutAMajority(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any { <-r.ctx.Done(); return nil })
		id := m.startTask(core.TaskLimits{})
		m.untilState(id, core.TaskRunning, time.Second)
		synctest.Wait()
		s, _ := m.truth.TaskStatus(id)
		n := m.node(s.OwnerNode)
		n.cutOff()
		began := time.Now()
		n.stop()
		_ = n.proxy.Close()
		n.done.Wait()
		if took := time.Since(began); took > 2*handBackTime {
			t.Errorf("stopping took %s", took)
		}
	})
}

func TestRestartedOwner(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any { r.step(1, post("/checked", "")); <-r.ctx.Done(); return nil })
		id := m.startTask(core.TaskLimits{})
		m.until("the step", time.Second, func() bool { return m.runsOf(id, 1) == 1 })
		m.node("n1").crash()
		m.start("n1", "s2")
		m.everywhere(calls("/checked"))
		if task := m.untilState(id, core.TaskFailed, 15*time.Second); task.Turn != 2 {
			t.Errorf("task = %+v", task) // the body differs, which also shows that the step was compared
		}
	})
}

func TestDrainingAndRemovedOwners(t *testing.T) {
	for name, leave := range map[string]func(ctx context.Context, m *mesh, s state.TaskStatus) error{
		"draining": func(ctx context.Context, m *mesh, s state.TaskStatus) error {
			return m.admin().SetDraining(ctx, s.OwnerNode, true)
		},
		"copy removed": func(ctx context.Context, m *mesh, s state.TaskStatus) error {
			return m.admin().DeleteCopy(ctx, s.OwnerCopy)
		},
	} {
		t.Run(name, func(t *testing.T) {
			play(t, 2, func(t *testing.T, m *mesh) {
				m.everywhere(func(r *agentRun) any {
					if r.Turn == 1 {
						<-r.ctx.Done()
					}
					return "ok"
				})
				id := m.startTask(core.TaskLimits{})
				m.untilState(id, core.TaskRunning, time.Second)
				s, _ := m.truth.TaskStatus(id)
				must(t, leave(t.Context(), m, s))
				task := m.untilState(id, core.TaskCompleted, time.Second)
				if task.OwnerNode == s.OwnerNode || task.FruitlessRuns != 0 {
					t.Errorf("task = %+v", task)
				}
			})
		})
	}
}

func TestFruitlessOwners(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		var starts []time.Time
		var owners []*agent
		m.everywhere(func(r *agentRun) any {
			starts, owners = append(starts, time.Now()), append(owners, r.a)
			return raw{http.StatusInternalServerError, ""}
		})
		id := m.startTask(core.TaskLimits{})
		m.untilState(id, core.TaskFailed, time.Minute)
		if len(starts) != maxOwners {
			t.Fatalf("%d runs", len(starts))
		}
		for i := 1; i < len(starts); i++ {
			if gap, want := starts[i].Sub(starts[i-1]), time.Second<<(i-1); gap < want || gap > want+time.Second/2 {
				t.Errorf("pause %d took %s, want %s", i, gap, want)
			}
			if owners[i] == owners[i-1] {
				t.Errorf("owner %d is the same as before", i+1)
			}
		}
	})
}

const maxOwners = 5

func TestTimeLimitEndsAHangingRun(t *testing.T) {
	play(t, 2, func(t *testing.T, m *mesh) {
		m.toolAnswers(func(string, core.DispatchRequest) toolAnswer { return toolAnswer{delay: 15 * time.Second} })
		m.everywhere(calls("/checked", "/checked"))
		id := m.startTask(core.TaskLimits{MaxRuntimeSeconds: 10})
		if task := m.untilState(id, core.TaskFailed, 11*time.Second); task.Reason != "time limit" {
			t.Errorf("reason = %q", task.Reason)
		}
		m.until("the answer of the running call", 10*time.Second, func() bool {
			s, _ := m.truth.TaskStatus(id)
			return s.Last.State == core.StepDone && s.Steps == 1
		})
	})
}

func TestTaskWaitsForAnAgent(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		a := m.node("n1").agent
		a.mu.Lock()
		a.down = true
		a.mu.Unlock()
		id := m.startTask(core.TaskLimits{})
		time.Sleep(time.Minute)
		if m.seen["assign_task"] != 0 {
			t.Error("the task was given to an unhealthy copy")
		}
		a.mu.Lock()
		a.down = false
		a.mu.Unlock()
		m.untilState(id, core.TaskCompleted, time.Second)
	})
}

// After a day a step nobody decided on is refused, and a final task is gone.
func TestTimePasses(t *testing.T) {
	play(t, 1, func(t *testing.T, m *mesh) {
		ctx := t.Context()
		m.everywhere(calls("/risky"))
		a := m.node("n1").agent
		a.mu.Lock()
		a.down = true // this test gives the task its first owner
		a.mu.Unlock()
		past := state.NewClient(adminProposer{m}, func() time.Time { return time.Now().Add(time.Minute - approvalTime) })
		for _, id := range []string{"task1", "old"} {
			_, err := past.CreateTask(ctx, id, "trip", []byte(`1`), core.TaskLimits{})
			must(t, err)
		}
		must(t, past.CancelTask(ctx, "old"))
		must(t, past.AssignTask(ctx, state.Assignment{
			TaskID: "task1", Turn: 1, Copy: m.agentCopy("n1", core.AgentSpec{}).ID, Node: "n1", Session: "gone", Token: "1.x",
		}))
		req := core.StepRequest{Kind: core.StepCall, Service: "tool", Method: "POST", Path: "/risky", ContentType: "application/json", Body: []byte("1")}
		_, err := past.BeginStep(ctx, state.StepStart{TaskID: "task1", Turn: 1, Number: 1, Hash: stepHash(req), Request: &req})
		must(t, err)
		a.mu.Lock()
		a.down = false
		a.mu.Unlock()

		time.Sleep(59 * time.Second)
		m.untilState("task1", core.TaskWaitingApproval, 0)
		m.untilState("old", core.TaskCancelled, 0)
		m.untilState("task1", core.TaskCompleted, 2*time.Second)
		m.wantResult("task1", `["refused"]`)
		m.until("the old task is removed", 2*time.Minute, func() bool { return len(m.truth.Tasks()) == 1 })
	})
}

func TestTasksAreSpreadOverCopies(t *testing.T) {
	play(t, 3, func(t *testing.T, m *mesh) {
		m.everywhere(func(r *agentRun) any { <-r.ctx.Done(); return nil })
		for i := range 6 {
			_, err := m.admin().CreateTask(t.Context(), fmt.Sprint(i), "trip", []byte(`1`), core.TaskLimits{})
			must(t, err)
		}
		m.until("all run", 2*time.Second, func() bool {
			return len(m.truth.RunningTasks("n1", "s1"))+len(m.truth.RunningTasks("n2", "s1"))+len(m.truth.RunningTasks("n3", "s1")) == 6
		})
		for _, n := range m.nodes {
			if got := len(m.truth.RunningTasks(n.id, "s1")); got != 2 {
				t.Errorf("%s runs %d tasks", n.id, got)
			}
		}
	})
}
