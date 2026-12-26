package tasks

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// tick is how often leadership and due work are checked.
	tick = 100 * time.Millisecond
	// scanGap spaces the scans caused by a burst of state changes.
	scanGap = 20 * time.Millisecond
	// ownerGrace is how long an owner must look gone before its turn is ended.
	ownerGrace = 5 * time.Second
	// A task waits this long after a fruitless turn, doubling with each one.
	fruitlessMin = time.Second
	fruitlessMax = 30 * time.Second
	// approvalTime is how long a person can decide on a step.
	approvalTime = 24 * time.Hour
	// retention is how long a final task is kept.
	retention     = 24 * time.Hour
	purgeInterval = time.Minute
	proposalSlots = 16

	reasonTime = "time limit"
)

// schedule leads whenever this node is the Raft leader, until ctx ends.
func (m *Manager) schedule(ctx context.Context) {
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		if st := m.opts.Consensus.Status(); st.Role == core.RoleLeader {
			m.lead(ctx, st.Term)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) leads(term uint64) bool {
	st := m.opts.Consensus.Status()
	return st.Role == core.RoleLeader && st.Term == term
}

// lead does the leader's work until leadership of term is lost or ctx ends.
func (m *Manager) lead(ctx context.Context, term uint64) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		for m.leads(term) && sleep(ctx, tick) {
		}
		cancel()
	})
	if err := m.barrier(ctx); err != nil {
		m.opts.Logger.Debug("scheduling of tasks waits for a majority", "err", err)
		return // schedule tries again
	}
	changed, unwatch := m.opts.Store.Watch()
	defer unwatch()
	s := &scheduler{m: m, wg: &wg, work: map[string]*work{}, done: make(chan jobResult, proposalSlots)}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.scan(ctx)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		case <-changed:
			sleep(ctx, scanGap)
		case res := <-s.done:
			s.finish(res)
		}
	}
}

// scheduler is the work of one term of leadership. Its fields belong to the
// goroutine that runs lead.
type scheduler struct {
	m         *Manager
	wg        *sync.WaitGroup
	work      map[string]*work // by task ID, and "" for the purge
	done      chan jobResult
	busy      int
	lastPurge time.Time
}

// work is what this leader knows about one task besides the state.
type work struct {
	busy bool
	// stage changes when the task moves on.
	stage     string
	since     time.Time // when the stage was first seen here
	failures  int
	notBefore time.Time
	// goneSince is when the owner began to look gone, or zero.
	goneSince time.Time
}

type jobResult struct {
	id     string
	failed bool
}

// launch proposes a command for a task, unless all slots are taken. A refused
// command needs no care: the next scan sees the state that refused it. The
// pause after an error keeps scans from repeating a proposal without end.
func (s *scheduler) launch(ctx context.Context, id, what string, w *work, propose func(context.Context) error) bool {
	if s.busy >= proposalSlots {
		return false
	}
	s.busy++
	w.busy = true
	s.wg.Go(func() {
		pctx, cancel := context.WithTimeout(ctx, proposeTimeout)
		defer cancel()
		err := propose(pctx)
		if err != nil && ctx.Err() == nil {
			s.m.opts.Logger.Debug("task command not committed", "doing", what, "task", id, "err", err)
		}
		s.done <- jobResult{id, err != nil} // done has room for every job
	})
	return true
}

func (s *scheduler) finish(res jobResult) {
	s.busy--
	w := s.work[res.id]
	w.busy = false
	if res.failed {
		w.notBefore = time.Now().Add(backoff(w.failures, tick, retryMax))
		w.failures++
	}
}

func (s *scheduler) scan(ctx context.Context) {
	for len(s.done) > 0 { // free the slots of finished jobs first
		s.finish(<-s.done)
	}
	now := time.Now()
	tasks := s.m.opts.Store.OpenTasks()
	open := make(map[string]struct{}, len(tasks))
	c := newCandidates(s.m, tasks)
	for i := range tasks {
		t := &tasks[i]
		open[t.ID] = struct{}{}
		w := s.workOn(t.ID)
		if stage := string(t.State) + strconv.FormatUint(t.Turn, 10); stage != w.stage {
			w.stage, w.since, w.failures = stage, now, 0
			w.notBefore, w.goneSince = time.Time{}, time.Time{}
		}
		gone, excused := s.ownerGone(t, w, c, now)
		if w.busy || now.Before(w.notBefore) {
			continue
		}
		switch t.State {
		case core.TaskQueued:
			s.assign(ctx, t, w, c, now)
		case core.TaskRunning:
			s.watchTurn(ctx, t, w, now, gone, excused)
		case core.TaskWaitingApproval:
			if now.Sub(t.WaitingSince) >= approvalTime {
				s.launch(ctx, t.ID, "refuse", w, func(ctx context.Context) error {
					return s.m.opts.Client.DecideStep(ctx, t.ID, t.Last.Number, t.Last.Hash, false)
				})
			}
		case core.TaskWaitingOutcome:
			if s.m.settled(t) {
				s.launch(ctx, t.ID, "resume", w, func(ctx context.Context) error {
					return s.m.opts.Client.ResumeTask(ctx, t.ID, t.Turn)
				})
			}
		default:
		}
	}
	for id, w := range s.work {
		if _, ok := open[id]; !ok && !w.busy && id != "" {
			delete(s.work, id)
		}
	}
	s.purge(ctx, now)
}

func (s *scheduler) workOn(id string) *work {
	w := s.work[id]
	if w == nil {
		w = &work{}
		s.work[id] = w
	}
	return w
}

// watchTurn ends a turn whose owner is gone or whose time is up.
func (s *scheduler) watchTurn(ctx context.Context, t *state.TaskStatus, w *work, now time.Time, gone string, excused bool) {
	end := state.TurnEnd{Outcome: state.TurnIncomplete, Excused: excused}
	running := time.Duration(t.RuntimeMS)*time.Millisecond + max(0, now.Sub(t.RunningSince))
	switch {
	case running >= time.Duration(t.Limits.MaxRuntimeSeconds)*time.Second:
		end, gone = state.TurnEnd{Outcome: state.TurnFailed, Reason: reasonTime}, reasonTime
	case gone == "":
		return
	}
	s.launch(ctx, t.ID, "end turn", w, func(ctx context.Context) error {
		err := s.m.opts.Client.EndTurn(ctx, t.ID, t.Turn, end)
		if err == nil {
			s.m.publish(&t.Task, fmt.Sprintf("turn %d ended, %s", t.Turn, gone))
		}
		return err
	})
}

// ownerGone returns why the owner of a running task will not go on, or "", and
// whether that is no fault of the run. A changed session has to last like a
// dead node: gossip may still announce the old session of a node that has
// already restarted.
func (s *scheduler) ownerGone(t *state.TaskStatus, w *work, c *candidates, now time.Time) (reason string, excused bool) {
	if t.State != core.TaskRunning {
		return "", false
	}
	node, ok := s.m.opts.Store.Node(t.OwnerNode)
	if !ok || node.Draining {
		return "its node is leaving", true
	}
	if _, ok := s.m.opts.Store.Copy(t.OwnerCopy); !ok {
		return "its agent was removed", true
	}
	if t.OwnerNode == s.m.opts.NodeID {
		if t.OwnerSession != s.m.opts.Session {
			return "its node restarted", false
		}
		return "", false
	}
	if s.m.opts.Membership.Liveness(t.OwnerNode) == core.Dead {
		reason = "its node failed"
	} else if session := c.sessions[t.OwnerNode]; session != "" && session != t.OwnerSession {
		reason = "its node restarted"
	}
	switch {
	case reason == "":
		w.goneSince = time.Time{}
	case w.goneSince.IsZero():
		w.goneSince = now
	}
	if reason == "" || now.Sub(w.goneSince) < ownerGrace {
		return "", false
	}
	return reason, false
}

func (s *scheduler) assign(ctx context.Context, t *state.TaskStatus, w *work, c *candidates, now time.Time) {
	if t.FruitlessRuns > 0 && now.Sub(w.since) < backoff(t.FruitlessRuns-1, fruitlessMin, fruitlessMax) {
		return
	}
	owner, ok := c.pick(t)
	if !ok {
		return // until there is a healthy copy
	}
	a := state.Assignment{
		TaskID: t.ID, Turn: t.Turn + 1, Copy: owner.ID, Node: owner.NodeID,
		Session: c.sessions[owner.NodeID], Token: newToken(t.Turn + 1),
	}
	launched := s.launch(ctx, t.ID, "assign", w, func(ctx context.Context) error {
		err := s.m.opts.Client.AssignTask(ctx, a)
		if err == nil {
			s.m.publish(&t.Task, fmt.Sprintf("turn %d given to %s", a.Turn, a.Copy))
		}
		return err
	})
	if launched {
		c.running[owner.ID]++
	}
}

// newToken returns the secret of a turn. The turn in it lets the step API tell
// an owner whose turn is over from a caller that never had one.
func newToken(turn uint64) string { return strconv.FormatUint(turn, 10) + "." + rand.Text() }

// candidates are the copies that could own a task, as of one scan.
type candidates struct {
	m        *Manager
	sessions map[core.NodeID]string
	running  map[core.CopyID]int // tasks per copy
	byAgent  map[string][]core.ServiceCopy
}

func newCandidates(m *Manager, tasks []state.TaskStatus) *candidates {
	c := &candidates{
		m: m, sessions: map[core.NodeID]string{}, running: map[core.CopyID]int{}, byAgent: map[string][]core.ServiceCopy{},
	}
	if len(tasks) == 0 {
		return c
	}
	for _, member := range m.opts.Membership.Members() {
		c.sessions[member.ID] = member.Session
	}
	c.sessions[m.opts.NodeID] = m.opts.Session
	for i := range tasks {
		if tasks[i].State == core.TaskRunning {
			c.running[tasks[i].OwnerCopy]++
		}
	}
	return c
}

func (c *candidates) healthy(agent string) []core.ServiceCopy {
	copies, ok := c.byAgent[agent]
	if ok {
		return copies
	}
	for _, sc := range c.m.opts.Store.CopiesOf(agent) {
		node, known := c.m.opts.Store.Node(sc.NodeID)
		alive := sc.NodeID == c.m.opts.NodeID || c.m.opts.Membership.Liveness(sc.NodeID) == core.Alive
		if sc.Agent.Enabled && known && !node.Draining && alive && c.sessions[sc.NodeID] != "" && c.m.opts.Membership.Healthy(sc.ID) {
			copies = append(copies, sc)
		}
	}
	c.byAgent[agent] = copies
	return copies
}

// pick prefers another copy than the last owner, then the least busy one.
func (c *candidates) pick(t *state.TaskStatus) (core.ServiceCopy, bool) {
	copies := c.healthy(t.Agent)
	if len(copies) == 0 {
		return core.ServiceCopy{}, false
	}
	last := func(sc core.ServiceCopy) int {
		if sc.ID == t.OwnerCopy {
			return 1
		}
		return 0
	}
	return slices.MinFunc(copies, func(a, b core.ServiceCopy) int {
		return cmp.Or(last(a)-last(b), c.running[a.ID]-c.running[b.ID], cmp.Compare(a.ID, b.ID))
	}), true
}

// settled reports whether a task that waits for an outcome can go on. The
// command to resume it checks this again.
func (m *Manager) settled(t *state.TaskStatus) bool {
	if t.Last.State != core.StepStarted {
		return true
	}
	rec, ok := m.opts.Store.Record(state.StepRecordKey(t.ID, t.Last))
	return !ok || rec.State != core.RecordUnknown || rec.RetryAllowed
}

func (s *scheduler) purge(ctx context.Context, now time.Time) {
	w := s.workOn("")
	if w.busy || now.Sub(s.lastPurge) < purgeInterval {
		return
	}
	s.lastPurge = now
	cutoff := now.Add(-retention)
	if oldest, ok := s.m.opts.Store.OldestFinalTask(); !ok || !oldest.Before(cutoff) {
		return
	}
	s.launch(ctx, "", "purge", w, func(ctx context.Context) error {
		_, err := s.m.opts.Client.PurgeTasks(ctx, cutoff)
		if err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("purge old tasks: %w", err)
		}
		return nil
	})
}
