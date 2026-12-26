package raft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func TestReplicatesToAllNodes(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		for i := range 20 {
			for _, id := range c.order { // Followers forward to the leader.
				c.mustPropose(c.nodes[id], put(fmt.Sprintf("k%d", i), string(id)))
			}
		}
		c.converge()
		for _, id := range c.order {
			if got := c.nodes[id].kv.get("k7"); got != "n3" {
				t.Errorf("%s has %q", id, got)
			}
		}
	})
}

func TestProposeReturnsStateMachineResult(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		for _, n := range append(c.followers(), c.leader()) {
			c.mustPropose(n, put("k", "before"))
			got, err := n.raft.Propose(testCtx(t, time.Second), put("k", "after").encode())
			if err != nil || string(got) != "before" {
				t.Errorf("%s: got %q, %v", n.id, got, err)
			}
		}
	})
}

func TestLeaderFailure(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		c.mustPropose(old, put("k", "1"))
		c.crash(old.id)
		start := time.Now()
		next := c.leader()
		c.mustPropose(next, put("k", "2"))
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("recovery took %v", d)
		}
		c.start(old.id, false)
		c.converge()
		if got := old.kv.get("k"); got != "2" {
			t.Errorf("restarted leader has %q", got)
		}
	})
}

func TestNoMajority(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader()
		for _, n := range c.followers() {
			c.crash(n.id)
		}
		// The leader still believes in itself, so the entry reaches its log.
		_, err := l.raft.Propose(testCtx(t, 10*time.Second), put("k", "1").encode())
		if !errors.Is(err, core.ErrCommitUnknown) {
			t.Errorf("proposal without majority: %v", err)
		}
		c.eventually("the leader steps down", func() bool { return l.raft.Status().Role != core.RoleLeader })
		// Now there is no leader: the proposal waits, and certainly fails.
		late := put("k", "2")
		_, err = l.raft.Propose(testCtx(t, 2*time.Second), late.encode())
		if !errors.Is(err, core.ErrNoLeader) || errors.Is(err, core.ErrCommitUnknown) {
			t.Errorf("proposal without leader: %v", err)
		}
		if err := l.raft.Barrier(testCtx(t, 2*time.Second)); err == nil {
			t.Error("barrier passed without a majority")
		}
		for _, id := range c.order {
			if c.nodes[id].raft == nil {
				c.start(id, false)
			}
		}
		c.converge()
		if n := l.kv.appliedCount(late.ID); n != 0 {
			t.Errorf("a command reported as not committed was applied %d times", n)
		}
	})
}

func TestProposeWaitsForLeader(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		others := c.followers()
		c.crash(old.id)
		c.eventually("the leader is missed", func() bool { return others[0].raft.Status().LeaderID != old.id })
		c.mustPropose(others[0], put("k", "1"))
	})
}

// TestPartitionedLeader covers a minority leader with uncommitted entries that
// conflict with what the majority commits meanwhile.
func TestPartitionedLeader(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(5)
		old := c.leader()
		c.mustPropose(old, put("k", "base"))
		c.net.isolate(old.id, c.order...)
		lost := make([]command, 10)
		errs := make(chan error, len(lost))
		for i := range lost {
			lost[i] = put("k", "lost")
			go func() {
				_, err := old.raft.Propose(testCtx(t, 10*time.Second), lost[i].encode())
				errs <- err
			}()
		}
		var majority []core.NodeID
		for _, id := range c.order {
			if id != old.id {
				majority = append(majority, id)
			}
		}
		next := c.leader(majority...)
		for range 5 {
			c.mustPropose(next, put("k", "won"))
		}
		for range lost {
			if err := <-errs; !errors.Is(err, core.ErrCommitUnknown) {
				t.Errorf("minority proposal: %v", err)
			}
		}
		if role := old.raft.Status().Role; role == core.RoleLeader {
			t.Error("the minority leader did not step down")
		}
		c.net.heal()
		c.converge()
		if got := old.kv.get("k"); got != "won" {
			t.Errorf("old leader has %q", got)
		}
		for _, cmd := range lost {
			if old.kv.appliedCount(cmd.ID) != 0 {
				t.Error("an overwritten command was applied")
			}
		}
	})
}

// TestReturningNodeDoesNotDisrupt checks pre-vote and leader stickiness.
func TestReturningNodeDoesNotDisrupt(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l, away := c.leader(), c.followers()[0]
		term := l.raft.Status().Term
		c.net.isolate(away.id, c.order...)
		time.Sleep(20 * time.Second)
		if got := away.raft.Status().Term; got != term {
			t.Errorf("isolated node moved from term %d to %d", term, got)
		}
		c.net.heal()
		time.Sleep(5 * time.Second)
		if st := l.raft.Status(); st.Role != core.RoleLeader || st.Term != term {
			t.Errorf("leader was disturbed: %+v", st)
		}
		c.converge()
	})
}

// TestOneWayLink cuts only the messages from the leader to one follower. The
// follower campaigns forever and must not depose the leader the others follow.
func TestOneWayLink(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l, deaf := c.leader(), c.followers()[0]
		term := l.raft.Status().Term
		c.net.setCut(l.id, deaf.id, true)
		time.Sleep(20 * time.Second)
		if st := l.raft.Status(); st.Role != core.RoleLeader || st.Term != term {
			t.Errorf("leader was disturbed: %+v", st)
		}
	})
}

func TestRestartKeepsEverything(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.tune = func(o *Options) { o.SnapshotThreshold = 30 }
		c.boot(3)
		var cmds []command
		for i := range 100 {
			cmds = append(cmds, put(fmt.Sprintf("k%d", i), "v"))
			c.mustPropose(c.leader(), cmds[i])
		}
		for _, id := range c.order {
			c.crash(id)
		}
		for _, id := range c.order {
			n := c.start(id, false)
			if !n.raft.HasState() || len(n.raft.Status().Servers) != 3 {
				t.Errorf("%s lost its state: %+v", id, n.raft.Status())
			}
			if err := n.raft.Bootstrap(); err == nil {
				t.Errorf("%s allowed a second bootstrap", id)
			}
		}
		c.converge()
		for _, id := range c.order {
			for _, cmd := range cmds {
				if got := c.nodes[id].kv.appliedCount(cmd.ID); got != 1 {
					t.Fatalf("%s has command %s %d times", id, cmd.ID, got)
				}
			}
		}
	})
}

func TestSingleNodeRestart(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		n := c.start("n1", true)
		c.mustPropose(n, put("k", "1"))
		c.crash("n1")
		n = c.start("n1", false)
		if err := n.raft.Barrier(testCtx(t, 5*time.Second)); err != nil {
			t.Fatal(err)
		}
		if got := n.kv.get("k"); got != "1" {
			t.Errorf("got %q after restart", got)
		}
	})
}

func TestFreshNodeStaysPassive(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		n := c.start("n1", false)
		time.Sleep(30 * time.Second)
		if st := n.raft.Status(); st.Term != 0 || st.Role != core.RoleNonvoter || n.raft.HasState() {
			t.Errorf("fresh node acted on its own: %+v", st)
		}
		if _, err := n.raft.Propose(testCtx(t, time.Second), put("k", "1").encode()); !errors.Is(err, core.ErrNoLeader) {
			t.Errorf("propose: %v", err)
		}
	})
}

func TestSnapshotCatchUp(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.tune = func(o *Options) { o.SnapshotThreshold = 20 }
		c.padding = 3 * snapshotChunkSize
		c.boot(3)
		l, away := c.leader(), c.followers()[0]
		c.crash(away.id)
		for i := range 200 {
			c.mustPropose(l, put(fmt.Sprintf("k%d", i), "v"))
		}
		c.eventually("the log is compacted", func() bool { return l.raft.Status().SnapshotIdx > 150 })
		away = c.start(away.id, false)
		// The first attempts deliver damaged snapshots, which must be refused.
		f := c.net.currentFaults()
		damaged := f
		damaged.corrupt = 1
		c.net.setFaults(damaged)
		time.Sleep(3 * time.Second)
		if got := away.raft.Status().SnapshotIdx; got > 100 {
			t.Errorf("a damaged snapshot was installed up to %d", got)
		}
		c.net.setFaults(f)
		c.converge()
		if st := away.raft.Status(); st.SnapshotIdx < 100 || len(st.Servers) != 3 {
			t.Errorf("no snapshot was installed: %+v", st)
		}
		if got := away.kv.get("k3"); got != "v" {
			t.Errorf("k3 is %q", got)
		}
		// The installed state must survive a restart, too.
		c.crash(away.id)
		c.start(away.id, false)
		c.converge()
	})
}

// TestSlowSnapshotUnderLoad proves that a follower catches up although the
// leader compacts its log many times during one transfer.
func TestSlowSnapshotUnderLoad(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.tune = func(o *Options) { o.SnapshotThreshold = 20 }
		c.padding = 4 * snapshotChunkSize
		c.boot(3)
		l, away := c.leader(), c.followers()[0]
		c.crash(away.id)
		for range 100 {
			c.mustPropose(l, put("k", "v"))
		}
		stop := make(chan struct{})
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = l.raft.Propose(testCtx(t, 5*time.Second), put("k", "v").encode())
				}
			}
		}()
		c.net.setFaults(faults{minDelay: 20 * time.Millisecond, maxDelay: 25 * time.Millisecond})
		away = c.start(away.id, false)
		c.eventually("the node has caught up", func() bool {
			st := away.raft.Status()
			return st.AppliedIndex > 100 && st.AppliedIndex+50 > l.raft.Status().CommitIndex
		})
		close(stop)
		<-stopped
		c.converge()
	})
}

func TestTransferLeadership(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		if err := c.followers()[0].raft.TransferLeadership(testCtx(t, time.Second)); !errors.Is(err, core.ErrNotLeader) {
			t.Errorf("transfer on a follower: %v", err)
		}
		// Proposals during the transfer succeed or were certainly not committed.
		errs := make(chan error, 50)
		for range cap(errs) {
			go func() {
				time.Sleep(time.Duration(len(errs)) * time.Millisecond)
				_, err := old.raft.Propose(testCtx(t, 10*time.Second), put("k", "v").encode())
				errs <- err
			}()
		}
		start := time.Now()
		if err := old.raft.TransferLeadership(testCtx(t, 5*time.Second)); err != nil {
			t.Fatal(err)
		}
		next := c.leader()
		if next.id == old.id {
			t.Error("leadership did not move")
		}
		if d := time.Since(start); d > 200*time.Millisecond {
			t.Errorf("transfer took %v, as long as an election", d)
		}
		for range cap(errs) {
			if err := <-errs; err != nil {
				t.Errorf("proposal during transfer: %v", err)
			}
		}
		c.converge()
	})
}

func TestTransferWithoutTarget(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		n := c.start("n1", true)
		c.leader()
		if err := n.raft.TransferLeadership(testCtx(t, time.Second)); !errors.Is(err, core.ErrConflict) {
			t.Errorf("transfer in a single-node cluster: %v", err)
		}
		c.mustPropose(n, put("k", "v"))
	})
}

func TestTransferTimesOut(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader()
		c.net.setIntercept(func(_, _ core.NodeID, method string) error {
			if method == "TimeoutNow" {
				return errDial
			}
			return nil
		})
		if err := l.raft.TransferLeadership(testCtx(t, 30*time.Second)); !errors.Is(err, core.ErrConflict) {
			t.Errorf("got %v", err)
		}
		c.mustPropose(l, put("k", "v")) // The leader works again.
		if l.raft.Status().Role != core.RoleLeader {
			t.Error("leader stepped down after a failed transfer")
		}
	})
}

func TestBarrierSeesEarlierWrites(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		for i := range 50 {
			c.mustPropose(c.nodes[c.order[i%3]], put("k", fmt.Sprint(i)))
			reader := c.nodes[c.order[(i+1)%3]]
			if err := reader.raft.Barrier(testCtx(t, 5*time.Second)); err != nil {
				t.Fatal(err)
			}
			if got := reader.kv.get("k"); got != fmt.Sprint(i) {
				t.Fatalf("read %q after writing %d", got, i)
			}
		}
	})
}

func TestBarrierOnDeposedLeader(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		old := c.leader()
		c.net.isolate(old.id, c.order...)
		// It still calls itself leader, but cannot confirm it.
		if err := old.raft.Barrier(testCtx(t, 5*time.Second)); err == nil {
			t.Error("barrier passed on an isolated leader")
		}
	})
}

func TestCommitLatency(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		c.net.setFaults(faults{minDelay: 5 * time.Millisecond, maxDelay: 5*time.Millisecond + 1})
		l := c.leader()
		time.Sleep(time.Second)
		start := time.Now()
		c.mustPropose(l, put("k", "v"))
		if d := time.Since(start); d > 11*time.Millisecond {
			t.Errorf("a commit took %v on a link with 10 ms round trips", d)
		}
	})
}

func TestStorageFailureStopsNode(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader()
		l.crashed.Store(true) // From now on every write fails.
		_, err := l.raft.Propose(testCtx(t, 5*time.Second), put("k", "v").encode())
		if err == nil {
			t.Error("a proposal succeeded without storage")
		}
		if _, err := l.raft.Propose(testCtx(t, 5*time.Second), put("k", "v").encode()); !errors.Is(err, core.ErrNoLeader) {
			t.Errorf("proposal on a stopped node: %v", err)
		}
		var others []core.NodeID
		for _, id := range c.order {
			if id != l.id {
				others = append(others, id)
			}
		}
		c.mustPropose(c.leader(others...), put("k", "w"))
	})
}

func TestCloseReleasesCallers(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader()
		for _, n := range c.followers() {
			c.net.isolate(n.id, c.order...)
		}
		errs := make(chan error, 2)
		go func() {
			_, err := l.raft.Propose(context.Background(), put("k", "v").encode())
			errs <- err
		}()
		go func() { errs <- l.raft.Barrier(context.Background()) }()
		time.Sleep(50 * time.Millisecond)
		r := l.raft
		c.stop(l.id)
		for range 2 {
			if err := <-errs; err == nil {
				t.Error("a call succeeded on a closed node")
			}
		}
		if err := r.Close(); err != nil {
			t.Errorf("second close: %v", err)
		}
		if _, err := r.Propose(context.Background(), nil); !errors.Is(err, core.ErrNoLeader) {
			t.Errorf("propose after close: %v", err)
		}
	})
}
