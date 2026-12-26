package raft

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// These tests read Status right after a call returns, without polling: it must
// already show what the call did. They repeat, because a violation is a race.

func TestStatusAfterPropose(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader().raft
		for i := range 500 {
			before := l.Status()
			if _, err := l.Propose(testCtx(t, 5*time.Second), put("k", "v").encode()); err != nil {
				t.Fatal(err)
			}
			if st := l.Status(); st.CommitIndex <= before.CommitIndex || st.AppliedIndex <= before.AppliedIndex {
				t.Fatalf("proposal %d returned before the status showed it: %+v", i, st)
			}
		}
	})
}

func TestStatusAfterMembershipChange(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.boot(3)
		l := c.leader().raft
		for i := range 200 {
			id := core.NodeID(fmt.Sprintf("x%d", i))
			if err := l.AddNonvoter(testCtx(t, 5*time.Second), id, "addr"); err != nil {
				t.Fatal(err)
			}
			if st := l.Status(); st.CommitIndex != st.LastIndex || st.AppliedIndex != st.LastIndex || len(st.Servers) != 4 {
				t.Fatalf("status after adding a server: %+v", st)
			}
			if err := l.RemoveServer(testCtx(t, 5*time.Second), id); err != nil {
				t.Fatal(err)
			}
			if st := l.Status(); st.CommitIndex != st.LastIndex || len(st.Servers) != 3 {
				t.Fatalf("status after removing a server: %+v", st)
			}
		}
	})
}

func TestStatusAfterSelfRemovalAndTransfer(t *testing.T) {
	for i := range 40 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			inBubble(t, func(t *testing.T, c *cluster) {
				c.boot(3)
				old := c.leader()
				if err := old.raft.TransferLeadership(testCtx(t, 5*time.Second)); err != nil {
					t.Fatal(err)
				}
				if st := old.raft.Status(); st.Role == core.RoleLeader {
					t.Errorf("still leader after the transfer returned: %+v", st)
				}
				next := c.leader()
				if err := next.raft.RemoveServer(testCtx(t, 5*time.Second), next.id); err != nil {
					t.Fatal(err)
				}
				if st := next.raft.Status(); st.Role != core.RoleNonvoter || len(st.Servers) != 2 {
					t.Errorf("status after the leader removed itself: %+v", st)
				}
			})
		})
	}
}

func TestStatusAfterMessage(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		r := c.nodes["a"].raft
		for i := uint64(2); i < 1000; i++ {
			if _, err := s.AppendEntries(context.Background(), appendMsg("b", 1, i-1, 1, i, cmdEntry(i, 1, "v"))); err != nil {
				t.Fatal(err)
			}
			if st := r.Status(); st.LastIndex != i || st.CommitIndex != i {
				t.Fatalf("status after entry %d: %+v", i, st)
			}
		}
	})
}
