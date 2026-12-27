//go:build e2e

package fault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const (
	tasksPerRun   = 8
	settlingTime  = 2 * time.Minute
	operatorPause = 150 * time.Millisecond
	unattended    = 5 * time.Second // after that nobody will settle an outcome
)

// TestTaskFaultRuns is the fault test of the PRD for agent tasks: agents, their
// nodes and the leader are killed and cut off at random points, and no finished
// step runs twice.
func TestTaskFaultRuns(t *testing.T) {
	runs := envInt(t, "TASK_FAULT_RUNS", 3)
	first := uint64(envInt(t, "TASK_FAULT_SEED", int(time.Now().UnixMilli()%1_000_000_000)))
	load := time.Duration(envInt(t, "TASK_FAULT_SECONDS", 12)) * time.Second
	total := &taskTotals{TaskSummary: TaskSummary{
		StartedAt: time.Now().UTC(), FirstSeed: first, LoadSeconds: load.Seconds(),
		States: map[string]int{}, Faults: map[string]int{},
	}}
	t.Run("seeds", func(t *testing.T) { // returns after all parallel runs
		for i := range runs {
			seed := first + uint64(i)
			t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
				t.Parallel()
				r := &taskRun{run: &run{t: t, seed: seed, faults: map[string]int{}}, states: map[string]int{}}
				defer total.add(r)
				defer func() {
					if t.Failed() {
						t.Logf("to repeat this run: TASK_FAULT_SEED=%d TASK_FAULT_RUNS=1 go test -tags e2e -run TestTaskFaultRuns ./test/fault", seed)
					}
				}()
				r.execute(load)
			})
		}
	})
	total.WallSeconds = time.Since(total.StartedAt).Seconds()
	t.Logf("%d of %d runs passed: %d tasks %v, %d finished steps, %d executions, %d duplicates, %d takeovers, faults %v",
		total.Passed, total.Runs, total.Tasks, total.States, total.Steps, total.Executions, total.Duplicates, total.Takeovers, total.Faults)
	if path := os.Getenv("TASK_FAULT_SUMMARY"); path != "" {
		if err := writeSummary(path, total.Write); err != nil {
			t.Error(err)
		}
	}
}

type taskTotals struct {
	mu sync.Mutex
	TaskSummary
}

func (s *taskTotals) add(r *taskRun) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Runs++
	if r.t.Failed() {
		s.FailedSeeds = append(s.FailedSeeds, r.seed)
	} else {
		s.Passed++
	}
	s.Tasks += len(r.plans)
	s.Steps += r.finished
	s.Executions += r.executions
	s.Duplicates += r.duplicates
	s.Repeats += r.repeats
	s.Takeovers += r.takeovers
	for state, n := range r.states {
		s.States[state] += n
	}
	for name, n := range r.faults {
		s.Faults[name] += n
	}
}

// taskRun is one cluster with agents that work on several tasks under faults.
type taskRun struct {
	*run
	book   *harness.Playbook
	agents []*harness.Agent // agent i runs next to node i
	plans  []*plan

	finished, repeats, takeovers int
	states                       map[string]int
}

// plan is what one task does. The seed fixes it.
type plan struct {
	index    int
	steps    []string        // kind of each step, see stepOf
	think    []time.Duration // before each step
	stubborn bool            // the agent goes on after it was cut off
	ignored  bool            // no person settles its unknown outcomes
	cancel   time.Duration   // after the start; 0 for never

	mu sync.Mutex
	id string // set once the task has started
}

func (p *plan) taskID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.id
}

// Kinds of steps. Every endpoint has another rule.
const (
	kindValue  = "value"  // no call
	kindCharge = "charge" // a check hook
	kindBook   = "book"   // approval, and a check hook
	kindModel  = "model"  // repeatable
	kindPlain  = "plain"  // no rule: an unknown outcome is left to a person
)

func newPlan(seed uint64, index int) *plan {
	rng := rand.New(rand.NewPCG(seed, 1000+uint64(index)))
	p := &plan{index: index, stubborn: rng.Float64() < 0.4, ignored: rng.Float64() < 0.3}
	kinds := []string{kindValue, kindCharge, kindCharge, kindCharge, kindBook, kindModel, kindModel, kindPlain}
	for range 6 + rng.IntN(5) {
		p.steps = append(p.steps, kinds[rng.IntN(len(kinds))])
		p.think = append(p.think, between(rng, 0, 1500*time.Millisecond))
	}
	if rng.Float64() < 0.1 {
		p.cancel = between(rng, time.Second, 8*time.Second)
	}
	return p
}

// path identifies the step, so that a person can recognize its record.
func (p *plan) path(step int) string { return fmt.Sprintf("/%s/%d-%d", p.steps[step-1], p.index, step) }

// script takes the steps of the plan and returns what each of them gave.
func (p *plan) script(ctx context.Context, r *harness.Run) any {
	var out []string
	for i, kind := range p.steps {
		pause(ctx, p.think[i])
		if kind == kindValue {
			// The value differs in every turn; the one saved first counts.
			out = append(out, string(r.Keep(ctx, "pick", fmt.Sprintf("%s in turn %d", r.Agent(), r.Turn))))
			continue
		}
		out = append(out, outcome(r.Post(ctx, "payments", p.path(i+1), fmt.Sprintf(`{"step":%d}`, i+1))))
	}
	return out
}

func outcome(a harness.StepAnswer) string {
	if a.Refused() {
		return "refused"
	}
	return a.Response.Reply().ExecutionID
}

func repeatable(c harness.Call) bool { return strings.HasPrefix(c.Path, "/"+kindModel+"/") }

func (r *taskRun) execute(load time.Duration) {
	r.setUp()
	ctx, cancel := context.WithTimeout(r.t.Context(), load)
	defer cancel()
	whole, stop := context.WithCancel(r.t.Context())
	var background, workers sync.WaitGroup
	defer background.Wait()
	defer stop()
	supervised := slices.Clone(r.services)
	for _, a := range r.agents {
		supervised = append(supervised, a.Service)
	}
	background.Go(func() { r.supervise(whole, supervised) })
	background.Go(func() { r.operate(whole) })
	for _, p := range r.plans {
		background.Go(func() { r.drive(whole, p, load) })
	}
	workers.Go(func() { r.nemesis(ctx, r.taskActions()) })
	workers.Wait()

	r.repair()
	r.cluster.WaitRoutable(r.t, "trip", len(r.agents))
	details := r.settle()
	r.verify(details)
}

func (r *taskRun) setUp() {
	t := r.t
	r.run.setUp()
	r.book = harness.NewPlaybook()
	choose := taskBehaviors(r.seed)
	for _, s := range r.services {
		s.SetChooser(choose)
	}
	api := r.cluster.Nodes[0].API
	for i, n := range r.cluster.Nodes {
		a := harness.NewAgent(t, "trip", fmt.Sprintf("trip-%d", i+1), r.book)
		if _, err := api.RegisterAgent(t.Context(), n.ID, a.Service, harness.TaskLimits{}); err != nil {
			t.Fatalf("register %s: %v", a.Copy, err)
		}
		r.agents = append(r.agents, a)
	}
	check, notify := &core.Hook{Method: "GET", Target: "/payments/status?key={key}"}, &core.Hook{Method: "POST", Target: "/payments/alert"}
	for _, rule := range []core.Rule{
		{Method: "POST", Path: "/payments/" + kindCharge + "/*", IdempotencyKey: core.KeyRequired, Check: check, Notify: notify},
		{Method: "POST", Path: "/payments/" + kindBook + "/*", IdempotencyKey: core.KeyRequired, Check: check, Notify: notify, Approval: core.ApprovalRequired},
		{Method: "POST", Path: "/payments/" + kindModel + "/*", IdempotencyKey: core.KeyOptional, Repeatable: true},
	} {
		if err := api.PutRule(t.Context(), rule); err != nil {
			t.Fatalf("put rule: %v", err)
		}
	}
	r.cluster.WaitRoutable(t, "trip", len(r.agents))
	for i := range tasksPerRun {
		r.plans = append(r.plans, newPlan(r.seed, i))
	}
}

// drive starts one task, through whichever node takes it, and cancels it if
// that is the plan. A repeated start must not make a second task.
func (r *taskRun) drive(ctx context.Context, p *plan, load time.Duration) {
	rng := rand.New(rand.NewPCG(r.seed, 2000+uint64(p.index)))
	add := r.book.Add
	if p.stubborn {
		add = r.book.AddStubborn
	}
	start := harness.TaskStart{Agent: "trip", Key: fmt.Sprintf("seed-%d-task-%d", r.seed, p.index), Input: add(p.script)}
	pause(ctx, between(rng, 0, load/3))
	for ctx.Err() == nil {
		task, _, err := r.anyNode(rng).API.StartTask(ctx, start)
		if err == nil {
			p.mu.Lock()
			p.id = task.ID
			p.mu.Unlock()
			break
		}
		pause(ctx, 200*time.Millisecond)
	}
	if p.cancel == 0 {
		return
	}
	pause(ctx, p.cancel)
	for ctx.Err() == nil {
		err := r.anyNode(rng).API.CancelTask(ctx, p.taskID())
		if e := harness.AsAPIError(err); err == nil || (e != nil && e.Status == 409) {
			return
		}
		pause(ctx, 200*time.Millisecond)
	}
}

// operate is the person: it decides about waiting steps and settles unknown
// outcomes with what the tool really did. Errors are ignored, as the next round
// tries again.
func (r *taskRun) operate(ctx context.Context) {
	rng := rand.New(rand.NewPCG(r.seed, 4))
	for ; ctx.Err() == nil; pause(ctx, operatorPause) {
		api := r.anyNode(rng).API
		for _, p := range r.plans {
			if id := p.taskID(); id != "" {
				r.decide(ctx, api, p, id)
			}
		}
		if open, err := api.Idempotency(ctx); err == nil {
			for _, record := range open.Open {
				r.settleRecord(ctx, api, record)
			}
		}
	}
}

func (r *taskRun) decide(ctx context.Context, api *harness.API, p *plan, id string) {
	d, err := api.Task(ctx, id)
	if err != nil || d.Task.State != core.TaskWaitingApproval || len(d.Steps) == 0 {
		return
	}
	step := d.Steps[len(d.Steps)-1]
	if chance(r.seed, "decide "+p.path(step.Number), 0) < 0.3 { // refused; the same in every round
		_ = api.DecideStep(ctx, id, step.Number, step.Hash, false)
		return
	}
	_ = api.DecideStep(ctx, id, step.Number, step.Hash, true)
}

func (r *taskRun) settleRecord(ctx context.Context, api *harness.API, record harness.OpenRecord) {
	var index, step int
	if _, err := fmt.Sscanf(record.Path, "/"+kindPlain+"/%d-%d", &index, &step); err != nil ||
		record.State != core.RecordUnknown || record.HookPhase != core.HookFinished || record.RetryAllowed ||
		r.plans[index].ignored || r.plans[index].taskID() == "" {
		return
	}
	verdict, e := r.ledger.Check(core.StepKey(r.plans[index].taskID(), step))
	switch verdict {
	case harness.VerdictCompleted:
		if body, err := json.Marshal(harness.Reply{ExecutionID: e.ID}); err == nil {
			_ = api.ResolveCompleted(ctx, record.AttemptID, e.Status, body)
		}
	case harness.VerdictNotDone:
		_ = api.ResolveNotDone(ctx, record.AttemptID)
	case harness.VerdictUnsure: // the task goes on waiting
	}
}

// settle waits until every task has ended or waits for a person who will not
// come, and returns all of them.
func (r *taskRun) settle() []harness.TaskDetails {
	t := r.t
	details := make([]harness.TaskDetails, len(r.plans))
	for i, p := range r.plans {
		err := harness.Poll(t.Context(), settlingTime, func() (err error) {
			if p.taskID() == "" {
				return errors.New("it was never started")
			}
			if details[i], err = r.cluster.Nodes[0].API.Task(t.Context(), p.taskID()); err != nil {
				return err
			}
			switch task := details[i].Task; {
			case task.State.Final():
				return nil
			case task.State == core.TaskWaitingOutcome && time.Since(task.UpdatedAt) > unattended:
				return nil
			default:
				return fmt.Errorf("it is %s", task.State)
			}
		})
		if err != nil {
			t.Errorf("task %d did not come to an end after the faults: %v\n%s", i, err, r.describe(p, details[i]))
		}
	}
	return details
}

func (r *taskRun) describe(p *plan, d harness.TaskDetails) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  plan %v, stubborn %t, ignored %t\n  %s %s, reason %q, turn %d on %s, result %s\n",
		p.steps, p.stubborn, p.ignored, d.Task.ID, d.Task.State, d.Task.Reason, d.Task.Turn, d.Task.OwnerName, d.Task.Result)
	for _, s := range d.Steps {
		key := core.StepKey(d.Task.ID, s.Number)
		fmt.Fprintf(&b, "  step %d: %s %s, turn %d, response %+v, value %s, %d arrivals, executions %+v\n", s.Number, s.State, s.Request.Path,
			s.Turn, s.Response, s.Value, r.ledger.Arrivals(key), r.ledger.Executions(key))
	}
	fmt.Fprintf(&b, "  runs %+v", r.book.Runs(d.Task.ID))
	return b.String()
}

func (r *taskRun) verify(details []harness.TaskDetails) {
	t := r.t
	known := map[string]bool{}
	for i, d := range details {
		p := r.plans[i]
		errs := harness.CheckTask(d, r.ledger, repeatable)
		errs = append(errs, checkPlan(p, d)...)
		for _, n := range r.cluster.Nodes[1:] {
			errs = append(errs, sameOn(t.Context(), n, d))
		}
		if err := errors.Join(errs...); err != nil {
			t.Errorf("task %d: %v\n%s", i, err, r.describe(p, d))
		}
		if d.Task.State == core.TaskFailed {
			t.Logf("task %d failed: %s\n%s", i, d.Task.Reason, r.describe(p, d))
		}
		r.states[string(d.Task.State)]++
		r.takeovers += max(0, len(r.book.Runs(d.Task.ID))-1)
		for _, s := range d.Steps {
			known[core.StepKey(d.Task.ID, s.Number)] = true
			r.count(d.Task.ID, s)
		}
	}
	// A step is committed before its call is sent, so there is no call without one.
	for _, key := range r.ledger.Keys() {
		if strings.HasPrefix(key, core.TaskKeyPrefix) && !known[key] {
			t.Errorf("the tool ran %s, which no task has as a step: %+v", key, r.ledger.Executions(key))
		}
	}
	for _, problem := range r.book.Problems() {
		t.Errorf("an agent got a wrong answer: %s", problem)
	}
	t.Logf("tasks %v, %d finished steps, %d executions, %d takeovers", r.states, r.finished, r.executions, r.takeovers)
}

func (r *taskRun) count(taskID string, s harness.TaskStep) {
	if s.State == core.StepDone {
		r.finished++
	}
	runs := len(r.ledger.Executions(core.StepKey(taskID, s.Number)))
	r.executions += runs
	if runs > 1 {
		if repeatable(s.Request.Call) {
			r.repeats += runs - 1
		} else {
			r.duplicates += runs - 1
		}
	}
}

// checkPlan compares the steps with the plan, and the result of a completed
// task with its steps.
func checkPlan(p *plan, d harness.TaskDetails) []error {
	var errs []error
	var want []string
	for i, s := range d.Steps {
		if i >= len(p.steps) {
			return append(errs, fmt.Errorf("%d steps, the plan has %d", len(d.Steps), len(p.steps)))
		}
		switch {
		case p.steps[i] == kindValue:
			if s.Request.Kind != core.StepValue {
				errs = append(errs, fmt.Errorf("step %d is %+v, not the value of the plan", i+1, s.Request))
			}
			want = append(want, string(s.Value))
			continue
		case s.Request.Path != p.path(i+1):
			errs = append(errs, fmt.Errorf("step %d calls %s, the plan says %s", i+1, s.Request.Path, p.path(i+1)))
		}
		switch {
		case s.State == core.StepRefused:
			want = append(want, "refused")
		case s.Response != nil:
			want = append(want, s.Response.Reply().ExecutionID)
		}
	}
	if d.Task.State != core.TaskCompleted {
		return errs
	}
	var got []string
	if err := json.Unmarshal(d.Task.Result, &got); err != nil || len(want) != len(p.steps) || !slices.Equal(got, want) {
		errs = append(errs, fmt.Errorf("the result is %s, the steps gave %q", d.Task.Result, want))
	}
	return errs
}

// sameOn checks that another node shows the same task.
func sameOn(ctx context.Context, n *harness.Node, want harness.TaskDetails) error {
	return harness.Poll(ctx, harness.Patience, func() error {
		got, err := n.API.Task(ctx, want.Task.ID)
		if err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		if got.Task.State != want.Task.State || got.Task.Turn != want.Task.Turn || len(got.Steps) != len(want.Steps) || string(got.Task.Result) != string(want.Task.Result) {
			return fmt.Errorf("%s shows another task: %+v", n.Name, got.Task)
		}
		return nil
	})
}

// owner returns the index of the node that runs a task now, or of any node.
func (r *taskRun) owner(ctx context.Context, rng *rand.Rand) int {
	p := r.plans[rng.IntN(len(r.plans))]
	if id := p.taskID(); id != "" {
		if d, err := r.anyNode(rng).API.Task(ctx, id); err == nil && d.Task.State == core.TaskRunning {
			if i := slices.IndexFunc(r.cluster.Nodes, func(n *harness.Node) bool { return n.ID == d.Task.OwnerNode }); i >= 0 {
				return i
			}
		}
	}
	return rng.IntN(len(r.cluster.Nodes))
}

// taskActions returns the faults that aim at the owner of a task, followed by
// those of the other fault runs.
func (r *taskRun) taskActions() []action {
	return append([]action{
		{"crash agent", func(ctx context.Context, _ *run, rng *rand.Rand) {
			r.agents[r.owner(ctx, rng)].Crash() // the supervisor restarts it
			pause(ctx, 300*time.Millisecond)
		}},
		{"kill machine of agent", func(ctx context.Context, _ *run, rng *rand.Rand) {
			i := r.owner(ctx, rng)
			_ = r.cluster.Nodes[i].Kill()
			r.agents[i].Crash()
			// Sometimes the node is back before it is declared dead.
			pause(ctx, between(rng, 200*time.Millisecond, 9*time.Second))
			_ = r.cluster.Nodes[i].Start() //nolint:contextcheck // the node outlives the fault
		}},
		{"kill node of agent", func(ctx context.Context, _ *run, rng *rand.Rand) {
			r.killAndRestart(ctx, r.cluster.Nodes[r.owner(ctx, rng)], rng)
		}},
		{"cut off agent", func(ctx context.Context, _ *run, rng *rand.Rand) {
			n := r.cluster.Nodes[r.owner(ctx, rng)]
			_ = harness.Partition(ctx, []*harness.Node{n}, r.cluster.Others(n))
			pause(ctx, between(rng, 2*time.Second, 10*time.Second)) // long enough for a new owner
			_ = r.cluster.Heal(context.WithoutCancel(ctx))
		}},
		{"lose majority", func(ctx context.Context, _ *run, rng *rand.Rand) {
			away := r.cluster.Others(r.anyNode(rng))
			_ = errors.Join(away[0].Kill(), away[1].Kill())
			pause(ctx, between(rng, 500*time.Millisecond, 3*time.Second))
			_ = errors.Join(away[0].Start(), away[1].Start()) //nolint:contextcheck // the nodes outlive the fault
		}},
	}, actions...)
}

// chance returns a number from 0 to 1 that depends on its arguments only.
func chance(seed uint64, what string, attempt int) float64 {
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d %s %d", seed, what, attempt) // a hash never fails
	return rand.New(rand.NewPCG(h.Sum64(), 0)).Float64()
}

// taskBehaviors is behaviors for calls of agents. The behavior depends on the
// key and on how often it has arrived, not on the order of all requests, so
// that a seed repeats it.
func taskBehaviors(seed uint64) func(string) harness.Behavior {
	var mu sync.Mutex
	arrivals := map[string]int{}
	return func(key string) harness.Behavior {
		mu.Lock()
		arrivals[key]++
		attempt := arrivals[key]
		mu.Unlock()
		wait := time.Duration(chance(seed, "wait "+key, attempt) * float64(time.Second))
		const beyondTimeout = requestTimeout + 700*time.Millisecond
		switch p := chance(seed, key, attempt); {
		case p < 0.06:
			return harness.Behavior{Before: wait / 4, Fault: harness.DropAfterActing}
		case p < 0.12:
			return harness.Behavior{Before: wait / 4, Fault: harness.DropBeforeActing}
		case p < 0.14:
			return harness.Behavior{After: beyondTimeout}
		case p < 0.16:
			return harness.Behavior{Before: beyondTimeout}
		case p < 0.18:
			return harness.Behavior{Before: wait / 4, Fault: harness.CrashAfterActing}
		case p < 0.20:
			return harness.Behavior{Before: wait / 4, Fault: harness.CrashBeforeActing}
		case p < 0.24:
			return harness.Behavior{Before: wait / 4, Status: 500}
		case p < 0.60: // long enough to be hit by a fault
			return harness.Behavior{Before: wait / 2, After: wait / 2}
		}
		return harness.Behavior{Before: wait / 20}
	}
}

// A seed must give the same plans and behaviors again.
func TestTaskPlansRepeat(t *testing.T) {
	kinds := map[string]int{}
	for i := range 50 {
		a, b := newPlan(7, i), newPlan(7, i)
		if !slices.Equal(a.steps, b.steps) || !slices.Equal(a.think, b.think) || a.stubborn != b.stubborn || a.cancel != b.cancel {
			t.Errorf("plan %d differs: %v and %v", i, a.steps, b.steps)
		}
		for _, kind := range a.steps {
			kinds[kind]++
		}
	}
	if len(kinds) != 5 {
		t.Errorf("the plans use only %v", kinds)
	}
	one, two := taskBehaviors(7), taskBehaviors(7)
	two("another key first")
	for i := range 20 {
		key := fmt.Sprint("k", i%4)
		if a, b := one(key), two(key); a != b {
			t.Errorf("request %d for %s: %+v and %+v", i, key, a, b)
		}
	}
}
