//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// unlisted returns an error if a node still knows the other one.
func unlisted(t *testing.T, on, node *harness.Node) error {
	nodes, err := on.API.Nodes(t.Context())
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if n.ID == node.ID {
			return fmt.Errorf("%s lists %s", on.Name, node.Name)
		}
	}
	return nil
}

func wantRemoval(t *testing.T, via, node *harness.Node, allowed bool) {
	t.Helper()
	got, err := via.API.CheckRemoval(t.Context(), node.ID)
	must(t, err)
	if got.Allowed != allowed || (!allowed && got.Reason == "") {
		t.Errorf("removal check of %s: %+v, want allowed = %t", node.Name, got, allowed)
	}
}

// F8: a removal is blocked if the remaining voters could not form a majority.
func TestF8RemovalThatBreaksMajorityIsBlocked(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	for _, n := range m.Nodes {
		wantRemoval(t, m.Nodes[0], n, true)
	}
	dead := m.Follower(t)
	must(t, dead.Kill())
	alive := m.Others(dead)
	waitDead(t, alive, dead)

	// Without one of the two live nodes, one live voter of two would remain.
	wantRemoval(t, alive[0], alive[1], false)
	err := alive[0].API.RemoveNode(t.Context(), alive[1].ID)
	if e := harness.AsAPIError(err); e == nil || e.Status != 409 || e.Code != "would_break_majority" {
		t.Fatalf("got %v, want 409 would_break_majority", err)
	}
	m.WaitRoutable(t, "payments", 2)
	wantStatus(t, alive[1].Send(t, charge("still-serving")), 200)

	// The dead node itself may go.
	wantRemoval(t, alive[0], dead, true)
	must(t, alive[0].API.RemoveNode(t.Context(), dead.ID))
	for _, n := range alive {
		harness.Eventually(t, harness.Patience, "the dead node is gone", func() error {
			if err := unlisted(t, n, dead); err != nil {
				return err
			}
			if st := status(t, n); st.Voters != 2 {
				return fmt.Errorf("%d voters, want 2", st.Voters)
			}
			return nil
		})
	}
	wantStatus(t, alive[0].Send(t, charge("after")), 200)
}

func TestF8LastNodeCannotBeRemoved(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	wantRemoval(t, c.Nodes[0], c.Nodes[0], false)
	if e := harness.AsAPIError(c.Nodes[0].API.RemoveNode(t.Context(), c.Nodes[0].ID)); e == nil || e.Status != 409 {
		t.Errorf("got %v, want 409", e)
	}
}

// F8: the leaving node finishes its requests, takes no new ones, and hands over
// the leadership first.
func TestF8LeaderDrainsBeforeRemoval(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{configure: func(_ int, c *config.Config) {
		c.Proxy.RequestTimeout = config.Duration(20 * time.Second)
	}})
	leaving := m.Leader(t)
	rest := m.Others(leaving)
	m.ledger.Script("tag:slow", harness.Behavior{After: 7 * time.Second})
	slow := async(t, leaving, unkeyed("POST", "slow"))
	waitArrival(t, m.ledger, "tag:slow")

	removed := make(chan error, 1)
	go func() { removed <- rest[0].API.RemoveNode(t.Context(), leaving.ID) }()
	harness.Eventually(t, 6*time.Second, "the leaving node refuses new requests", func() error {
		resp, err := leaving.Try(t.Context(), unkeyed("POST", "new"))
		if err != nil {
			return err
		}
		if resp.Status != 503 || resp.MeshError() != "draining" {
			return fmt.Errorf("got %s", resp)
		}
		return nil
	})
	got := <-slow
	must(t, got.err)
	wantStatus(t, got.resp, 200)
	must(t, <-removed)

	if leader := m.Leader(t); leader == leaving {
		t.Error("the removed node still leads")
	}
	for _, n := range rest {
		harness.Eventually(t, harness.Patience, "the node and its copies are gone", func() error {
			if err := unlisted(t, n, leaving); err != nil {
				return err
			}
			return n.CheckRoutable(t.Context(), "payments", 2)
		})
		for range 4 {
			wantStatus(t, n.Send(t, unkeyed("POST", "after")), 200)
		}
	}
	wantStatus(t, rest[0].Send(t, charge("after")), 200)
}

// F8, F9: a removed node cannot come back with its old identity.
func TestRemovedNodeIsBarred(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	out := m.Follower(t)
	rest := m.Others(out)
	must(t, rest[0].API.RemoveNode(t.Context(), out.ID))
	term := status(t, rest[0]).Term
	must(t, out.Stop())
	must(t, out.Start())

	i := 0
	harness.Consistently(t, 6*time.Second, "the removed node stays out", func() error {
		for _, n := range rest {
			if err := unlisted(t, n, out); err != nil {
				return err
			}
		}
		// It may have exited, or answer with an error, but it must not serve.
		i++
		key := fmt.Sprintf("barred-%d", i)
		ctx, cancel := timeout(t, time.Second)
		defer cancel()
		if resp, err := out.Try(ctx, charge(key)); err == nil && resp.MeshError() == "" {
			return fmt.Errorf("the removed node answered a protected request with %s", resp)
		}
		if got := len(m.ledger.Executions(key)); got != 0 {
			return fmt.Errorf("a request through the removed node ran")
		}
		return nil
	})
	for _, n := range rest {
		st := status(t, n)
		if st.Voters != 2 || !st.HasLeader || st.LeaderID == out.ID {
			t.Errorf("%s sees %+v, want 2 voters and a leader among them", n.Name, st)
		}
		if st.Term > term+2 {
			t.Errorf("the removed node disturbs elections: term %d became %d", term, st.Term)
		}
	}
	wantStatus(t, rest[1].Send(t, charge("after")), 200)
	must(t, rest[0].CheckLiveness(t.Context(), rest[1].ID, core.Alive))
}
