package tasks

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// dice is a random source for many goroutines.
type dice struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func (d *dice) n(n int) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rng.IntN(n)
}

// Nodes crash, restart and are cut off, the leader changes, commits get lost
// and calls break, while tasks run. In the end every task has its result, and
// no call was made twice. MESH_TASK_SEEDS runs more seeds.
func TestRandomFaults(t *testing.T) {
	seeds := 25
	if s, err := strconv.Atoi(os.Getenv("MESH_TASK_SEEDS")); err == nil {
		seeds = s
	}
	for seed := range seeds {
		t.Run(strconv.Itoa(seed), func(t *testing.T) {
			play(t, 3, func(t *testing.T, m *mesh) { randomFaults(t, m, uint64(seed)) })
		})
	}
}

func randomFaults(t *testing.T, m *mesh, seed uint64) {
	d := &dice{rng: rand.New(rand.NewPCG(seed, 2))}
	const tasks = 4
	calm := false
	paths := []string{"/checked", "/risky", "/checked", "/checked", "/risky", "/checked"}
	good := calls(paths...)
	script := func(r *agentRun) any {
		if d.n(4) == 0 && !m.isCalm(&calm) { // the agent dies at some time
			ctx, cancel := context.WithTimeout(r.ctx, time.Duration(d.n(5000))*time.Millisecond)
			defer cancel()
			r.ctx = ctx
		}
		return good(r)
	}
	m.everywhere(script)
	m.toolAnswers(func(string, core.DispatchRequest) toolAnswer {
		a := toolAnswer{delay: time.Duration(d.n(800)) * time.Millisecond}
		if m.isCalm(&calm) {
			return a
		}
		switch d.n(12) {
		case 0:
			a.before = fmt.Errorf("%w: %w", core.ErrNotSent, core.ErrNoHealthyCopy)
		case 1:
			a.after = errors.New("connection lost")
		case 2:
			a.delay = 35 * time.Second // over the time limit
		case 3:
			a.delay = time.Duration(d.n(10_000)) * time.Millisecond
		}
		return a
	})
	m.set(func() {
		m.fault = func(string, *node) fault {
			if calm || d.n(8) > 0 {
				return faultNone
			}
			return []fault{noLeader, lost, applied, twice}[d.n(4)]
		}
	})
	ids := make([]string, tasks)
	for i := range ids {
		ids[i] = fmt.Sprintf("task%d", i)
		_, err := m.admin().CreateTask(t.Context(), ids[i], "trip", []byte(`1`), core.TaskLimits{})
		must(t, err)
	}
	stop := make(chan struct{})
	var person sync.WaitGroup
	person.Go(func() { m.decideAll(ids, stop, d) })
	defer person.Wait()
	defer close(stop)

	session := 1
	for range 12 {
		time.Sleep(time.Duration(500+d.n(6000)) * time.Millisecond)
		n := m.node(core.NodeID(fmt.Sprintf("n%d", 1+d.n(3))))
		switch d.n(4) {
		case 0:
			n.crash()
			m.electOther(n.id)
			time.Sleep(time.Duration(d.n(8000)) * time.Millisecond)
			session++
			m.start(n.id, fmt.Sprintf("s%d", session))
			m.everywhere(script)
		case 1:
			n.cutOff()
			m.electOther(n.id)
			time.Sleep(time.Duration(d.n(12_000)) * time.Millisecond)
			n.heal()
		case 2:
			m.elect(n.id)
		case 3:
			n.stop() // orderly
			time.Sleep(handBackTime + time.Second)
			n.crash()
			m.electOther(n.id)
			session++
			m.start(n.id, fmt.Sprintf("s%d", session))
			m.everywhere(script)
		}
	}
	m.set(func() { calm = true })
	m.until("all tasks end", 10*time.Minute, func() bool {
		return len(m.truth.OpenTasks()) == 0
	})
	for _, id := range ids {
		m.checkEnd(id, len(paths))
	}
}

func (m *mesh) isCalm(calm *bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return *calm
}

func (m *mesh) electOther(id core.NodeID) {
	for other := range m.nodes {
		if other != id {
			m.elect(other)
			return
		}
	}
}

// decideAll is the person who allows every step sooner or later, and looks at
// the tool when the hooks gave up on a call.
func (m *mesh) decideAll(ids []string, stop chan struct{}, d *dice) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(500+d.n(3000)) * time.Millisecond):
		}
		for _, id := range ids {
			if s, _ := m.truth.TaskStatus(id); s.State == core.TaskWaitingApproval {
				_ = m.admin().DecideStep(context.Background(), id, s.Last.Number, s.Last.Hash, true) // decided already
			}
			if s, _ := m.truth.TaskStatus(id); s.State == core.TaskWaitingOutcome {
				m.settle(core.StepKey(id, s.Last.Number))
			}
		}
	}
}

// settle tells the mesh what the tool did, once that is certain.
func (m *mesh) settle(key string) {
	m.tool.mu.Lock()
	onWay, runs := m.tool.onWay[key], m.tool.runs[key]
	m.tool.mu.Unlock()
	for _, rec := range m.truth.OpenRecords() {
		if onWay > 0 || rec.State != core.RecordUnknown || !strings.HasSuffix(rec.Key.Key, key) {
			continue
		}
		if runs == 0 {
			_ = m.admin().ResolveNotDone(context.Background(), rec.Key, rec.AttemptID) // or it is settled already
			continue
		}
		_ = m.admin().ResolveCompleted(context.Background(), rec.Key, rec.AttemptID, core.SavedResponse{
			StatusCode: 201, Body: fmt.Appendf(nil, "%s run %d", key, runs),
		})
	}
}

func (m *mesh) checkEnd(id string, steps int) {
	m.t.Helper()
	task, saved, _ := m.truth.Task(id)
	// Agents that die again and again may end the task for good. A late answer
	// may then still be saved, which resets the counter but not the reason.
	if task.State == core.TaskFailed && strings.Contains(task.Reason, "runs in a row") {
		m.t.Logf("%s failed after %d turns", id, task.Turn)
	} else if task.State != core.TaskCompleted || len(saved) != steps {
		m.t.Errorf("%s ended as %s (%s) with %d steps", id, task.State, task.Reason, len(saved))
	}
	for _, s := range saved {
		runs := m.runsOf(id, s.Number)
		if runs > 1 || (s.State == core.StepDone && runs != 1) {
			m.t.Errorf("%s: step %d is %s and ran %d times", id, s.Number, s.State, runs)
		}
		if want := fmt.Sprintf("%s run 1", core.StepKey(id, s.Number)); s.State == core.StepDone && string(s.Response.Body) != want {
			m.t.Errorf("%s: step %d has the answer %q", id, s.Number, s.Response.Body)
		}
	}
	for _, n := range m.nodes {
		if other, _, _ := n.store.Task(id); other.State != task.State || other.Turn != task.Turn {
			m.t.Errorf("%s: %s sees %+v", id, n.id, other)
		}
	}
}
