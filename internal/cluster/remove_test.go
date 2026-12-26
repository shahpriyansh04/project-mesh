package cluster

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

func (w *world) gone(n *testNode) bool {
	w.mu.Lock()
	leader := w.nodes[w.leader]
	w.mu.Unlock()
	_, registered := leader.store.Node(n.id)
	return !registered && leader.store.Removed(n.id) && !slices.Contains(w.members(false), n.id)
}

func TestCheckRemoval(t *testing.T) {
	tests := map[string]struct {
		nodes, nonvoters int // nonvoters are the last ones
		dead             []int
		target           int
		want             error
	}{
		"last node":                         {nodes: 1, want: core.ErrWouldBreakMajority},
		"one of two":                        {nodes: 2, target: 1},
		"dead one of two":                   {nodes: 2, dead: []int{1}, target: 1},
		"live one of two, other dead":       {nodes: 2, dead: []int{1}, target: 0, want: core.ErrWouldBreakMajority},
		"live one of three":                 {nodes: 3, target: 2},
		"dead one of three":                 {nodes: 3, dead: []int{2}, target: 2},
		"live one of three, another dead":   {nodes: 3, dead: []int{2}, target: 1, want: core.ErrWouldBreakMajority},
		"non-voter":                         {nodes: 4, nonvoters: 1, target: 3},
		"only voter":                        {nodes: 2, nonvoters: 1, target: 0, want: core.ErrWouldBreakMajority},
		"live one of five, one dead":        {nodes: 5, dead: []int{4}, target: 1},
		"live one of five, two dead":        {nodes: 5, dead: []int{3, 4}, target: 1, want: core.ErrWouldBreakMajority},
		"dead one of five, two dead":        {nodes: 5, dead: []int{3, 4}, target: 4},
		"non-voter does not count for them": {nodes: 4, nonvoters: 1, dead: []int{2}, target: 1, want: core.ErrWouldBreakMajority},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w, nodes := newWorld(t, tt.nodes)
			for _, n := range nodes {
				n.stop() // only the check is tested
			}
			w.with(func() {
				for i := tt.nodes - tt.nonvoters; i < tt.nodes; i++ {
					w.servers[i].Voter = false
				}
				for _, i := range tt.dead {
					w.dead[nodes[i].id] = true
				}
			})
			if err := nodes[0].CheckRemoval(nodes[tt.target].id); !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
	_, nodes := newWorld(t, 1)
	if err := nodes[0].CheckRemoval("nobody"); !errors.Is(err, core.ErrNodeUnknown) {
		t.Errorf("unknown node: %v", err)
	}
}

func TestRemoveWaitsForRunningRequests(t *testing.T) {
	w, nodes := newWorld(t, 3)
	target := nodes[2]
	target.inFlight.Store(2)
	done := make(chan error, 1)
	go func() { done <- nodes[1].RemoveNode(context.WithoutCancel(t.Context()), target.id) }() // through a follower
	eventually(t, "draining", func() bool { n, _ := nodes[0].store.Node(target.id); return n.Draining })
	select {
	case err := <-done:
		t.Fatalf("removed with requests running: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	target.inFlight.Store(0)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !w.gone(target) {
		t.Error("the node is still there")
	}
	if err := nodes[1].RemoveNode(t.Context(), target.id); err != nil {
		t.Errorf("repeated removal: %v", err)
	}
	if err := nodes[1].RemoveNode(t.Context(), "nobody"); !errors.Is(err, core.ErrNodeUnknown) {
		t.Errorf("unknown node: %v", err)
	}
	// Its certificate is still valid, but nobody accepts it any more.
	if _, err := target.opts.Conns.Conn(nodes[0].id); err != nil {
		t.Fatal(err)
	}
	c, err := target.peer(nodes[0].id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.InFlight(t.Context(), nil); err == nil {
		t.Error("a removed node was served")
	}
}

func TestRemoveLeader(t *testing.T) {
	for i, via := range []string{"itself", "a follower"} {
		t.Run("through "+via, func(t *testing.T) {
			w, nodes := newWorld(t, 3)
			if err := nodes[i].RemoveNode(t.Context(), nodes[0].id); err != nil {
				t.Fatal(err)
			}
			if !w.gone(nodes[0]) || len(w.voters()) != 2 {
				t.Errorf("voters = %v", w.voters())
			}
		})
	}
}

func TestRemoveDeadNodeDoesNotWait(t *testing.T) {
	w, nodes := newWorld(t, 3)
	nodes[2].inFlight.Store(5)
	w.kill(nodes[2])
	begin := time.Now()
	if err := nodes[0].RemoveNode(t.Context(), nodes[2].id); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > nodes[0].opts.DrainTimeout/2 || !w.gone(nodes[2]) {
		t.Errorf("took %v", took)
	}
	if err := nodes[0].RemoveNode(t.Context(), nodes[1].id); err != nil {
		t.Errorf("two live voters can lose one: %v", err)
	}
	if err := nodes[0].RemoveNode(t.Context(), nodes[0].id); !errors.Is(err, core.ErrWouldBreakMajority) {
		t.Errorf("last node: %v", err)
	}
}

func TestRemoveGivesUpWaiting(t *testing.T) {
	w, nodes := newWorld(t, 3)
	nodes[0].opts.DrainTimeout = 200 * time.Millisecond
	nodes[2].inFlight.Store(1)
	if err := nodes[0].RemoveNode(t.Context(), nodes[2].id); err != nil || !w.gone(nodes[2]) {
		t.Errorf("err = %v", err)
	}
}

func TestFailedRemovalStopsDraining(t *testing.T) {
	stopped := func(t *testing.T, leader, target *testNode) {
		t.Helper()
		eventually(t, "not draining", func() bool { n, ok := leader.store.Node(target.id); return ok && !n.Draining })
	}
	t.Run("Raft refuses", func(t *testing.T) {
		w, nodes := newWorld(t, 3)
		w.with(func() { w.removeErr = errors.New("refused") })
		if err := nodes[1].RemoveNode(t.Context(), nodes[2].id); err == nil {
			t.Fatal("no error")
		}
		stopped(t, nodes[0], nodes[2])
	})
	t.Run("caller gives up", func(t *testing.T) {
		_, nodes := newWorld(t, 3)
		nodes[2].inFlight.Store(1)
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		if err := nodes[1].RemoveNode(ctx, nodes[2].id); err == nil {
			t.Fatal("no error")
		}
		stopped(t, nodes[0], nodes[2])
	})
	t.Run("a voter dies meanwhile", func(t *testing.T) {
		w, nodes := newWorld(t, 4)
		nodes[3].inFlight.Store(1)
		done := make(chan error, 1)
		go func() { done <- nodes[0].RemoveNode(context.WithoutCancel(t.Context()), nodes[3].id) }()
		eventually(t, "draining", func() bool { n, _ := nodes[0].store.Node(nodes[3].id); return n.Draining })
		w.kill(nodes[1])
		w.with(func() { w.servers[2].Voter = false }) // leaves two voters, one of them dead
		nodes[3].inFlight.Store(0)
		if err := <-done; !errors.Is(err, core.ErrWouldBreakMajority) {
			t.Fatalf("err = %v", err)
		}
		stopped(t, nodes[0], nodes[3])
	})
}

func TestAutopilotFinishesInterruptedChanges(t *testing.T) {
	w, nodes := newWorld(t, 4)
	leader := nodes[0]
	ctx := t.Context()

	joined := pending(t)
	if err := leader.client.UpsertNode(ctx, core.Node{ID: joined.NodeID, Name: "joined", PeerAddr: "127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "registered node enters Raft", func() bool { return slices.Contains(w.members(false), joined.NodeID) })

	if err := leader.client.DeleteNode(ctx, nodes[3].id); err != nil {
		t.Fatal(err)
	}
	eventually(t, "deleted node leaves Raft", func() bool { return w.gone(nodes[3]) })

	if err := leader.client.SetDraining(ctx, nodes[2].id, true); err != nil {
		t.Fatal(err)
	}
	if err := (fakeRaft{leader}).RemoveServer(ctx, nodes[2].id); err != nil {
		t.Fatal(err)
	}
	eventually(t, "drained node outside Raft is deleted", func() bool { return w.gone(nodes[2]) })
}

func TestAbandonedDrainingEnds(t *testing.T) {
	_, nodes := newWorld(t, 3)
	leader := nodes[0]
	if err := leader.client.SetDraining(t.Context(), nodes[2].id, true); err != nil {
		t.Fatal(err)
	}
	fresh := map[core.NodeID]time.Time{nodes[2].id: time.Now()}
	if s := leader.plan(fresh); s != nil {
		t.Errorf("acted on a running removal: %+v", s)
	}
	old := map[core.NodeID]time.Time{nodes[2].id: time.Now().Add(-time.Minute)}
	s := leader.plan(old)
	if s == nil {
		t.Fatal("no step for an abandoned removal")
	}
	if err := s.do(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n, _ := leader.store.Node(nodes[2].id); n.Draining {
		t.Error("still draining")
	}
}

func TestPromotion(t *testing.T) {
	w, nodes := newWorld(t, 1)
	leader := nodes[0]
	add := func(name string) core.NodeID {
		t.Helper()
		id, err := w.cluster.Issue(pending(t), name, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if err := leader.client.UpsertNode(t.Context(), core.Node{ID: id.NodeID, Name: name, PeerAddr: "127.0.0.1:1"}); err != nil {
			t.Fatal(err)
		}
		return id.NodeID
	}
	slow, silent := pending(t), pending(t)
	w.with(func() { w.lagging[slow.NodeID], w.dead[silent.NodeID] = true, true })
	for name, p := range map[string]identity.Pending{"slow": slow, "silent": silent} {
		if err := leader.client.UpsertNode(t.Context(), core.Node{ID: p.NodeID, Name: name, PeerAddr: "127.0.0.1:1"}); err != nil {
			t.Fatal(err)
		}
	}
	first := add("first")
	eventually(t, "the healthy node votes", func() bool { return slices.Contains(w.voters(), first) })
	eventually(t, "all are in Raft", func() bool { return len(w.members(false)) == 4 })
	if v := w.voters(); len(v) != 2 {
		t.Errorf("voters = %v, want the leader and the healthy node", v)
	}
	w.with(func() { delete(w.lagging, slow.NodeID) })
	eventually(t, "the node votes once it caught up", func() bool { return slices.Contains(w.voters(), slow.NodeID) })
	w.with(func() { delete(w.dead, silent.NodeID) })
	fourth := add("fourth")
	eventually(t, "the fourth is in Raft", func() bool { return slices.Contains(w.members(false), fourth) })
	if v := w.voters(); len(v) != 3 {
		t.Errorf("%d voters, want the target of 3", len(v))
	}
	if err := leader.RemoveNode(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a non-voter takes the free place", func() bool { return len(w.voters()) == 3 })
}
