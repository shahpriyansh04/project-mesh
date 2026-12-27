package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const (
	stepsPerRound = 500
	stepBody      = `{"amount":10,"currency":"eur","customer":"c-1"}` // as in load.js
)

// agents starts a copy of the agent "bench" next to each of the given nodes.
func agents(tb harness.TB, c *harness.Cluster, book *harness.Playbook, nodes ...*harness.Node) []*harness.Agent {
	tb.Helper()
	var out []*harness.Agent
	for i, n := range nodes {
		a := harness.NewAgent(tb, "bench", fmt.Sprintf("bench-%d", i+1), book)
		if _, err := c.Nodes[0].API.RegisterAgent(tb.Context(), n.ID, a.Service, harness.TaskLimits{MaxSteps: core.MaxTaskSteps}); err != nil {
			tb.Fatalf("register the agent: %v", err)
		}
		out = append(out, a)
	}
	c.WaitRoutable(tb, "bench", len(nodes))
	return out
}

func startTask(tb harness.TB, c *harness.Cluster, input json.RawMessage) string {
	tb.Helper()
	task, _, err := c.Nodes[0].API.StartTask(tb.Context(), harness.TaskStart{Agent: "bench", Input: input})
	if err != nil {
		tb.Fatalf("start a task: %v", err)
	}
	return task.ID
}

// awaitTask polls a task through n until ok accepts it.
func awaitTask(tb harness.TB, n *harness.Node, id, what string, ok func(harness.TaskDetails) bool) harness.TaskDetails {
	tb.Helper()
	var d harness.TaskDetails
	harness.Eventually(tb, harness.Patience, "the task "+what, func() (err error) {
		if d, err = n.API.Task(tb.Context(), id); err != nil {
			return err
		}
		if !ok(d) {
			return fmt.Errorf("it is %s, reason %q, with %d steps", d.Task.State, d.Task.Reason, d.Task.Steps)
		}
		return nil
	})
	return d
}

// samples are the durations of one kind of request in one round.
type samples struct {
	times  []time.Duration
	failed int
}

func (s *samples) measure(send func() bool) {
	start := time.Now()
	ok := send()
	s.times = append(s.times, time.Since(start))
	if !ok {
		s.failed++
	}
}

// load summarizes the samples the way k6 does.
func (s *samples) load() Load {
	if len(s.times) == 0 {
		return Load{}
	}
	sorted := slices.Sorted(slices.Values(s.times))
	millis := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	total := time.Duration(0)
	for _, d := range sorted {
		total += d
	}
	return Load{
		Requests: len(sorted), Failed: s.failed, RPS: float64(len(sorted)) / total.Seconds(),
		Mean: millis(total) / float64(len(sorted)), P50: millis(percentile(sorted, 0.5)), P99: millis(percentile(sorted, 0.99)),
		Max: millis(sorted[len(sorted)-1]),
	}
}

// percentile interpolates between the two closest of the sorted values.
func percentile(sorted []time.Duration, p float64) time.Duration {
	at := p * float64(len(sorted)-1)
	low := int(at)
	high := min(low+1, len(sorted)-1)
	return sorted[low] + time.Duration((at-float64(low))*float64(sorted[high]-sorted[low]))
}

type stepRound struct{ protected, steps samples }

func (b *bench) steps(tb harness.TB) {
	port := echo(tb, 1)[0]
	c := newCluster(tb, 3, map[int][]config.Service{0: {entry("echo", port)}})
	c.WaitRoutable(tb, "echo", 1)
	node := c.Nodes[0]
	book := harness.NewPlaybook()
	agents(tb, c, book, node)
	measured := make(chan stepRound, 1)
	script := book.Add(func(ctx context.Context, r *harness.Run) any {
		if r.Turn > 1 {
			return harness.AgentError("the measurement was interrupted")
		}
		var out stepRound
		for i := range stepsPerRound {
			out.protected.measure(func() bool {
				resp, err := node.Try(ctx, harness.Request{
					Path: "/echo/charge", Key: fmt.Sprintf("%s-%d", r.TaskID, i), Body: []byte(stepBody),
					Header: http.Header{"Content-Type": {"application/json"}},
				})
				return err == nil && resp.Status == http.StatusOK && !resp.Replayed()
			})
			out.steps.measure(func() bool {
				answer := r.Post(ctx, "echo", "/charge", stepBody)
				return !answer.Replayed && answer.Response.StatusCode == http.StatusOK
			})
		}
		measured <- out
		return stepsPerRound
	})
	out := &Steps{Meta: b.meta(), PerRound: stepsPerRound, Rows: []LatencyRow{
		{ID: rowProtected, Name: "Protected request"}, {ID: rowStep, Name: "Step of an agent task"},
	}}
	for range b.opts.rounds {
		id := startTask(tb, c, script)
		awaitTask(tb, node, id, "is completed", func(d harness.TaskDetails) bool { return d.Task.State == core.TaskCompleted })
		round := <-measured
		out.Rows[0].Rounds = append(out.Rows[0].Rounds, round.protected.load())
		out.Rows[1].Rounds = append(out.Rows[1].Rounds, round.steps.load())
		tb.Logf("  protected p99 %.2f ms, step p99 %.2f ms", round.protected.load().P99, round.steps.load().P99)
	}
	b.results.Steps = out
}

// takeover kills the machine that runs a task, with the agent on it, between
// two steps, and measures the time until the next step starts.
func (b *bench) takeover(tb harness.TB) {
	c := newCluster(tb, 3, nil)
	book := harness.NewPlaybook()
	copies := agents(tb, c, book, c.Nodes...)
	out := &Takeover{Meta: b.meta()}
	for range b.opts.rounds {
		trial, err := killOwner(tb, c, book, copies)
		if err != nil {
			tb.Fatalf("%v", err)
		}
		tb.Logf("  %s killed: next step after %.2f s", trial.Role, trial.Seconds)
		out.Trials = append(out.Trials, trial)
	}
	b.results.Takeover = out
}

func killOwner(tb harness.TB, c *harness.Cluster, book *harness.Playbook, copies []*harness.Agent) (TakeoverTrial, error) {
	c.WaitConverged(tb)
	c.WaitRoutable(tb, "bench", len(copies))
	gate := harness.NewGate()
	id := startTask(tb, c, book.Add(func(ctx context.Context, r *harness.Run) any {
		r.Keep(ctx, "first", 1)
		if r.Turn == 1 {
			r.Hold(ctx, gate)
		}
		r.Keep(ctx, "second", 2)
		return nil
	}))
	gate.WaitReached(tb)
	d := awaitTask(tb, c.Nodes[0], id, "has an owner", func(d harness.TaskDetails) bool { return d.Task.OwnerNode != "" })
	i := slices.IndexFunc(c.Nodes, func(n *harness.Node) bool { return n.ID == d.Task.OwnerNode })
	if i < 0 {
		return TakeoverTrial{}, fmt.Errorf("the owner %q is no node", d.Task.OwnerNode)
	}
	trial := TakeoverTrial{Role: string(core.RoleFollower)}
	if c.Leader(tb) == c.Nodes[i] {
		trial.Role = string(core.RoleLeader)
	}
	killed := time.Now()
	err := c.Nodes[i].Kill()
	copies[i].Crash()
	if err != nil {
		return TakeoverTrial{}, err
	}
	d = awaitTask(tb, c.Others(c.Nodes[i])[0], id, "is completed", func(d harness.TaskDetails) bool { return d.Task.State == core.TaskCompleted })
	if len(d.Steps) != 2 || d.Task.Turn != 2 {
		return TakeoverTrial{}, fmt.Errorf("the task ended in turn %d with %d steps", d.Task.Turn, len(d.Steps))
	}
	trial.Seconds = d.Steps[1].StartedAt.Sub(killed).Seconds()
	c.Nodes[i].Restart(tb)
	return trial, copies[i].Start()
}
