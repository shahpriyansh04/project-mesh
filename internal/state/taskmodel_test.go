package state

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// unreliable applies commands late, twice and out of order. After every
// command it checks what must always hold.
type unreliable struct {
	t       *testing.T
	rng     *rand.Rand
	store   *Store
	replica *Store   // started from a snapshot on the way
	past    [][]byte // proposed commands, applied or not

	owners map[string]string // by task and turn
	added  map[string]bool   // decisions to approve, by task, step and hash
	before map[string]*task
}

func (u *unreliable) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	for u.rng.IntN(3) == 0 && len(u.past) > 0 {
		u.apply(u.past[u.rng.IntN(len(u.past))])
	}
	u.past = append(u.past, cmd)
	if u.rng.IntN(10) == 0 {
		return nil, core.ErrCommitUnknown // may be applied later
	}
	out := u.apply(cmd)
	if u.rng.IntN(20) == 0 {
		var buf bytes.Buffer
		if _, err := u.store.Snapshot().WriteTo(&buf); err != nil {
			u.t.Fatal(err)
		}
		u.replica = NewStore()
		must(u.t, u.replica.Restore(&buf))
	}
	return out, nil
}

func (u *unreliable) apply(cmd []byte) []byte {
	out := u.store.Apply(0, cmd)
	if u.replica != nil {
		if other := u.replica.Apply(0, cmd); !bytes.Equal(out, other) {
			u.t.Fatalf("replicas answer differently to %s:\n%s\n%s", cmd, out, other)
		}
	}
	u.check(cmd)
	return out
}

func (u *unreliable) check(cmd []byte) {
	u.t.Helper()
	d := &u.store.d
	total, open := 0, 0
	for id, t := range d.tasks {
		if err := u.checkTask(t, u.before[id]); err != nil {
			u.t.Fatalf("after %s: %v", cmd, err)
		}
		total += t.bytes
		if !t.State.Final() {
			open++
		}
		u.before[id] = t
	}
	for id := range u.before {
		if _, ok := d.tasks[id]; !ok {
			if !u.before[id].State.Final() {
				u.t.Fatalf("after %s: an unfinished task is gone", cmd)
			}
			delete(u.before, id)
		}
	}
	if total != d.taskBytes || open != len(d.openTasks) {
		u.t.Fatalf("after %s: %d bytes and %d open tasks, but %d and %d are accounted for",
			cmd, total, open, d.taskBytes, len(d.openTasks))
	}
}

func (u *unreliable) checkTask(t, old *task) error {
	turn := fmt.Sprintf("%s/%s/%d", t.ID, t.CreatedAt, t.Turn)
	owner := fmt.Sprint(t.OwnerCopy, t.OwnerNode, t.OwnerSession, t.Token)
	if known, ok := u.owners[turn]; ok && known != owner {
		return fmt.Errorf("turn %s has two owners", turn)
	}
	u.owners[turn] = owner
	size, tokens := len(t.Input)+len(t.Result), 0
	for i, s := range t.steps {
		size += s.size()
		tokens += s.Tokens
		switch {
		case s.Number != i+1 || t.Steps != len(t.steps):
			return fmt.Errorf("steps have a gap at %d", i+1)
		case !s.finished() && i != len(t.steps)-1:
			return fmt.Errorf("step %d follows an unfinished one", i+2)
		case s.Request.Service == "bookings" && s.State != core.StepWaitingApproval && s.State != core.StepRefused &&
			!u.added[fmt.Sprint(t.ID, s.Number, s.Hash)]:
			return fmt.Errorf("step %d runs without approval", s.Number)
		}
	}
	switch {
	case size != t.bytes || tokens != t.Tokens:
		return fmt.Errorf("%d bytes and %d tokens, but %d and %d are accounted for", size, tokens, t.bytes, t.Tokens)
	case len(t.steps) > t.Limits.MaxSteps || t.bytes > core.MaxTaskBytes:
		return fmt.Errorf("over a limit: %d steps, %d bytes", len(t.steps), t.bytes)
	case (t.State == core.TaskRunning) == t.RunningSince.IsZero():
		return fmt.Errorf("%s with running since %s", t.State, t.RunningSince)
	case t.State == core.TaskCompleted && len(t.steps) > 0 && !t.last().finished():
		return fmt.Errorf("completed with an unfinished step")
	}
	if old == nil {
		return nil
	}
	return checkChange(t, old)
}

func checkChange(t, old *task) error {
	switch {
	case t.Turn < old.Turn || len(t.steps) < len(old.steps):
		return fmt.Errorf("the task went back")
	case old.State.Final() && (t.State != old.State || t.Turn != old.Turn || len(t.steps) != len(old.steps)):
		return fmt.Errorf("a final task changed")
	case len(t.steps) > len(old.steps):
		if old.State != core.TaskRunning || t.steps[len(old.steps)].Turn != t.Turn {
			return fmt.Errorf("a step began outside of the current turn")
		}
		if old.Limits.MaxTokens > 0 && old.Tokens >= old.Limits.MaxTokens {
			return fmt.Errorf("a step began over the token limit")
		}
	}
	for i, s := range old.steps {
		now := t.steps[i]
		if s.Hash != now.Hash || (s.finished() && s != now) {
			return fmt.Errorf("saved step %d changed", i+1)
		}
	}
	return nil
}

func TestRandomTaskCommands(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { randomTaskCommands(t, seed) })
	}
}

func randomTaskCommands(t *testing.T, seed uint64) {
	f := newTaskFixture(t, false)
	rng := rand.New(rand.NewPCG(seed, 1))
	u := &unreliable{
		t: t, rng: rng, store: f.s, owners: map[string]string{}, added: map[string]bool{}, before: map[string]*task{},
	}
	c := NewClient(u, func() time.Time { // clocks of the nodes differ
		return f.clock.t.Add(time.Duration(rng.IntN(2000)-1000) * time.Millisecond)
	})
	ctx := t.Context()
	ids := []string{"a", "b"}
	services := []string{"model", "bookings"}
	token := 0
	for range 400 {
		f.clock.t = f.clock.t.Add(time.Duration(rng.IntN(500)) * time.Millisecond)
		if rng.IntN(100) == 0 {
			f.clock.t = f.clock.t.Add(25 * time.Hour)
		}
		id := ids[rng.IntN(len(ids))]
		st, _ := f.s.TaskStatus(id)
		turn := st.Turn
		if turn > 0 && rng.IntN(5) == 0 {
			turn-- // the previous owner
		}
		n := max(1, st.Steps+rng.IntN(3)-1)
		// Errors are part of the test; check looks at the state instead.
		switch rng.IntN(16) {
		case 0:
			_, _ = c.CreateTask(ctx, id, "trip", json.RawMessage(`{"a":"<"}`), core.TaskLimits{MaxSteps: 4 + rng.IntN(2), MaxTokens: 20})
		case 1, 2, 3:
			token++
			i := rng.IntN(2)
			node := core.NodeID([]string{"n1", "n2"}[i])
			_ = c.AssignTask(ctx, Assignment{
				TaskID: id, Turn: st.Turn + 1, Copy: core.NewCopyID(node, "trip", "127.0.0.1", 9000+i),
				Node: node, Session: "s", Token: fmt.Sprint(token),
			})
		case 4, 5, 6:
			req := call(services[n%2])
			_, _ = c.BeginStep(ctx, StepStart{TaskID: id, Turn: turn, Number: n, Hash: req.Service, Request: req})
		case 7:
			_, _ = c.BeginStep(ctx, StepStart{
				TaskID: id, Turn: turn, Number: n, Hash: services[n%2], Value: json.RawMessage(`1`),
				Request: &core.StepRequest{Kind: core.StepValue},
			})
		case 8, 9:
			_, _ = c.FinishStep(ctx, id, turn, n, core.SavedResponse{StatusCode: 200, Body: fmt.Appendf(nil, "%d", rng.Int())}, rng.IntN(8))
		case 10:
			ends := []TurnEnd{
				{Outcome: TurnIncomplete}, {Outcome: TurnIncomplete, Excused: true},
				{Outcome: TurnCompleted, Result: json.RawMessage(`2`)}, {Outcome: TurnFailed, Reason: "x"},
			}
			_ = c.EndTurn(ctx, id, turn, ends[slices.Index([]bool{rng.IntN(2) == 0, rng.IntN(2) == 0, rng.IntN(4) == 0, true}, true)])
		case 11:
			if rng.IntN(10) == 0 {
				_ = c.CancelTask(ctx, id)
			}
		case 12:
			approve := rng.IntN(3) > 0
			if approve {
				u.added[fmt.Sprint(id, n, "bookings")] = true
			}
			_ = c.DecideStep(ctx, id, n, "bookings", approve)
		case 13, 14:
			if st.Last.Number > 0 && st.Last.Request.Kind == core.StepCall {
				randomRecordCommand(ctx, c, rng, StepRecordKey(id, st.Last))
			}
			if rng.IntN(2) == 0 {
				_, _ = c.PauseOutcome(ctx, id, turn, n)
			} else {
				_ = c.ResumeTask(ctx, id, turn)
			}
		case 15:
			_, _ = c.PurgeTasks(ctx, f.clock.t.Add(-24*time.Hour))
			_, _ = c.PurgeCompleted(ctx, f.clock.t.Add(-24*time.Hour))
		}
	}
	f.s.d.checkBodies(t)
}

func randomRecordCommand(ctx context.Context, c *Client, rng *rand.Rand, key core.RecordKey) {
	attempt := fmt.Sprint("a", rng.IntN(3))
	switch rng.IntN(5) {
	case 0, 1:
		_, _ = c.Begin(ctx, BeginParams{Key: key, Fingerprint: "f", AttemptID: attempt, OwnerNode: "n1", OwnerSession: "s"})
	case 2:
		_ = c.MarkUnknown(ctx, key, attempt, "x")
		_ = c.SetHookPhase(ctx, key, attempt, core.HookFinished)
	case 3:
		_ = c.Complete(ctx, key, attempt, core.SavedResponse{StatusCode: 200, Body: []byte("body")})
	case 4:
		_ = c.ResolveNotDone(ctx, key, attempt)
	}
}
