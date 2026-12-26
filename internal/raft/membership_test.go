package raft

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func TestNonvoterReceivesLogButDoesNotCount(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		c.start("n4", false)
		l := c.leader()
		if err := l.raft.AddNonvoter(testCtx(t, 5*time.Second), "n4", "n4:1"); err != nil {
			t.Fatal(err)
		}
		c.converge()
		if st := c.nodes["n4"].raft.Status(); st.Role != core.RoleNonvoter {
			t.Errorf("role is %s", st.Role)
		}
		// Two of three voters are gone. The non-voter must not make a majority.
		for _, id := range []core.NodeID{"n1", "n2", "n3"} {
			if id != l.id {
				c.crash(id)
			}
		}
		if _, err := l.raft.Propose(testCtx(t, 5*time.Second), put("k", "v").encode()); err == nil {
			t.Error("committed without a majority of voters")
		}
		time.Sleep(10 * time.Second)
		if st := c.nodes["n4"].raft.Status(); st.Role != core.RoleNonvoter || st.LeaderID != "" {
			t.Errorf("non-voter without leader: %+v", st)
		}
	})
}

func TestMembershipCallsAreIdempotent(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader().raft
		ctx := testCtx(t, 30*time.Second)
		if err := l.PromoteVoter(ctx, "n2"); err != nil {
			t.Error(err)
		}
		if err := l.AddNonvoter(ctx, "n2", "n2:2"); err != nil {
			t.Error(err)
		}
		for _, s := range l.Status().Servers {
			if s.ID == "n2" && (!s.Voter || s.Addr != "n2:2") {
				t.Errorf("after adding an existing voter: %+v", s)
			}
		}
		if err := l.RemoveServer(ctx, "nobody"); err != nil {
			t.Error(err)
		}
		if err := l.PromoteVoter(ctx, "nobody"); !errors.Is(err, core.ErrNodeUnknown) {
			t.Errorf("promoting an unknown node: %v", err)
		}
		if err := l.AddNonvoter(ctx, "", "x"); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("adding an empty ID: %v", err)
		}
		if err := c.followers()[0].raft.RemoveServer(ctx, "n1"); !errors.Is(err, core.ErrNotLeader) {
			t.Errorf("removal on a follower: %v", err)
		}
	})
}

func TestConcurrentMembershipChanges(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader().raft
		errs := make(chan error)
		for i := 4; i <= 8; i++ {
			id := core.NodeID(fmt.Sprintf("n%d", i))
			c.start(id, false)
			go func() {
				err := l.AddNonvoter(testCtx(t, 30*time.Second), id, "addr")
				if err == nil {
					err = l.PromoteVoter(testCtx(t, 30*time.Second), id)
				}
				errs <- err
			}()
		}
		for range 5 {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
		c.converge()
		for _, id := range c.order {
			for _, s := range c.nodes[id].raft.Status().Servers {
				if !s.Voter {
					t.Errorf("%s still sees %s as a non-voter", id, s.ID)
				}
			}
		}
	})
}

func TestPromotionWaitsForCatchUp(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(1)
		l := c.leader().raft
		if err := l.AddNonvoter(testCtx(t, 5*time.Second), "n2", "n2:1"); err != nil {
			t.Fatal(err)
		}
		// n2 does not run. Promoting it would block all commits.
		if err := l.PromoteVoter(testCtx(t, 5*time.Second), "n2"); !errors.Is(err, core.ErrConflict) {
			t.Errorf("promoted an unreachable node: %v", err)
		}
		c.mustPropose(c.nodes["n1"], put("k", "v"))
		c.start("n2", false)
		if err := l.PromoteVoter(testCtx(t, 5*time.Second), "n2"); err != nil {
			t.Error(err)
		}
	})
}

func TestRemoveFollower(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(4)
		l, gone := c.leader(), c.followers()[0]
		term := l.raft.Status().Term
		if err := l.raft.RemoveServer(testCtx(t, 5*time.Second), gone.id); err != nil {
			t.Fatal(err)
		}
		c.eventually("the removed node knows", func() bool {
			st := gone.raft.Status()
			return len(st.Servers) == 3 && st.Role == core.RoleNonvoter
		})
		time.Sleep(20 * time.Second) // It keeps running and must not disturb.
		if st := l.raft.Status(); st.Role != core.RoleLeader || st.Term != term {
			t.Errorf("leader was disturbed: %+v", st)
		}
	})
}

// TestUnawareRemovedNode removes a node that is cut off at the time, so it
// still thinks of itself as a voter when it returns.
func TestUnawareRemovedNode(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(4)
		l, gone := c.leader(), c.followers()[0]
		c.net.isolate(gone.id, c.order...)
		if err := l.raft.RemoveServer(testCtx(t, 5*time.Second), gone.id); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		c.net.heal()
		term := l.raft.Status().Term
		time.Sleep(20 * time.Second)
		if st := l.raft.Status(); st.Role != core.RoleLeader || st.Term != term {
			t.Errorf("leader was disturbed: %+v", st)
		}
	})
}

func TestLeaderRemovesItself(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		c.mustPropose(old, put("k", "1"))
		if err := old.raft.RemoveServer(testCtx(t, 5*time.Second), old.id); err != nil {
			t.Fatal(err)
		}
		c.eventually("the old leader steps down", func() bool { return old.raft.Status().Role == core.RoleNonvoter })
		var rest []core.NodeID
		for _, id := range c.order {
			if id != old.id {
				rest = append(rest, id)
			}
		}
		next := c.leader(rest...)
		c.mustPropose(next, put("k", "2"))
		if servers := next.raft.Status().Servers; len(servers) != 2 {
			t.Errorf("servers are %v", servers)
		}
		time.Sleep(10 * time.Second)
		if role := old.raft.Status().Role; role != core.RoleNonvoter {
			t.Errorf("removed leader became %s", role)
		}
		c.stop(old.id)
		c.converge(rest...)
	})
}

func TestShrinkToOne(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		for left := 3; left > 1; left-- {
			l := c.leader()
			if err := l.raft.RemoveServer(testCtx(t, 5*time.Second), l.id); err != nil {
				t.Fatal(err)
			}
			c.eventually("it steps down", func() bool { return l.raft.Status().Role == core.RoleNonvoter })
			c.stop(l.id)
		}
		l := c.leader()
		c.mustPropose(l, put("k", "v"))
		if err := l.raft.RemoveServer(testCtx(t, 5*time.Second), l.id); !errors.Is(err, core.ErrWouldBreakMajority) {
			t.Errorf("removing the last voter: %v", err)
		}
	})
}

// TestRemovalSurvivesLeaderCrash covers the case in which only the removed
// node has the removal in its log: it must be able to win and commit it.
func TestRemovalSurvivesLeaderCrash(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(2)
		old := c.leader()
		other := c.followers()[0]
		c.net.isolate(old.id, other.id)
		if err := old.raft.RemoveServer(testCtx(t, 100*time.Millisecond), old.id); !errors.Is(err, core.ErrCommitUnknown) {
			t.Fatalf("removal without majority: %v", err)
		}
		c.crash(old.id)
		c.net.heal()
		c.start(old.id, false)
		c.eventually("the removal is complete", func() bool {
			st := other.raft.Status()
			return st.Role == core.RoleLeader && len(st.Servers) == 1
		})
		c.mustPropose(other, put("k", "v"))
	})
}

// TestTruncatedConfigurationIsRolledBack lets a minority leader append a
// removal that never commits.
func TestTruncatedConfigurationIsRolledBack(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		victim := c.followers()[0]
		c.net.isolate(old.id, c.order...)
		if err := old.raft.RemoveServer(testCtx(t, 5*time.Second), victim.id); !errors.Is(err, core.ErrCommitUnknown) {
			t.Fatalf("removal without majority: %v", err)
		}
		if n := len(old.raft.Status().Servers); n != 2 {
			t.Errorf("configuration has %d servers, want the appended one with 2", n)
		}
		var rest []core.NodeID
		for _, id := range c.order {
			if id != old.id {
				rest = append(rest, id)
			}
		}
		c.mustPropose(c.leader(rest...), put("k", "v"))
		c.net.heal()
		c.converge()
		for _, id := range c.order {
			if n := len(c.nodes[id].raft.Status().Servers); n != 3 {
				t.Errorf("%s has %d servers", id, n)
			}
		}
	})
}

// TestSnapshotHasConfigurationOfItsIndex takes a snapshot while a newer
// configuration is in the log. That one is never committed, so after it is
// rolled back the snapshot's must be right.
func TestSnapshotHasConfigurationOfItsIndex(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.tune = func(o *Options) { o.SnapshotThreshold = 20 }
		c.boot(3)
		old := c.leader()
		victim := c.followers()[0]
		old.kv.applyDelay.Store(int64(20 * time.Millisecond))
		for range 25 {
			go func() { _, _ = old.raft.Propose(testCtx(t, 5*time.Second), put("k", "v").encode()) }()
		}
		time.Sleep(50 * time.Millisecond) // Committed, but mostly not applied.
		c.net.isolate(old.id, c.order...)
		before := old.raft.Status()
		if err := old.raft.RemoveServer(testCtx(t, 5*time.Second), victim.id); !errors.Is(err, core.ErrCommitUnknown) {
			t.Fatalf("removal without majority: %v", err)
		}
		c.eventually("a snapshot is taken", func() bool { return old.raft.Status().SnapshotIdx > before.SnapshotIdx })
		if st := old.raft.Status(); st.SnapshotIdx > before.CommitIndex || len(st.Servers) != 2 {
			t.Fatalf("the removal is not ahead of the snapshot: %+v", st)
		}
		c.crash(old.id)
		var rest []core.NodeID
		for _, id := range c.order {
			if id != old.id {
				rest = append(rest, id)
			}
		}
		c.mustPropose(c.leader(rest...), put("k", "w"))
		c.net.heal()
		c.start(old.id, false)
		c.converge()
		if n := len(old.raft.Status().Servers); n != 3 {
			t.Errorf("%d servers after the rollback, want 3", n)
		}
	})
}

func TestManyNonvoters(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		for i := range 12 {
			id := core.NodeID(fmt.Sprintf("x%d", i))
			c.start(id, false)
			if err := c.leader().raft.AddNonvoter(testCtx(t, 5*time.Second), id, "addr"); err != nil {
				t.Fatal(err)
			}
		}
		c.mustPropose(c.nodes["x3"], put("k", "v"))
		c.converge()
	})
}
