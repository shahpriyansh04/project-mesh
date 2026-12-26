//go:build e2e

package e2e

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// Two of three nodes come back after a full stop, and one of them misses the
// last entries. Only the other can lead, so it must find its peer without a
// leader's help. The first node never got a list of peers by joining.
func TestMajorityWithUnequalLogsRecovers(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	first, behind, lost := m.Nodes[0], m.Nodes[1], m.Nodes[2]
	must(t, behind.Kill())
	m.putRule(t, chargeRule())
	must(t, errors.Join(lost.Kill(), first.Kill()))

	must(t, errors.Join(first.Start(), behind.Start()))
	m.WaitConverged(t)
	if state := waitAgreement(t, m.Running()); !strings.Contains(state, "rule ") {
		t.Errorf("the committed rule was lost:\n%s", state)
	}
	m.WaitRoutable(t, "payments", 2)
	wantStatus(t, first.Send(t, charge("after")), 200)
}

// A laptop often returns with another address.
func TestNodeReturnsAtAnotherAddress(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	moved := m.Follower(t)
	must(t, moved.Stop())
	raw, err := os.ReadFile(moved.ConfigPath)
	must(t, err)
	text := string(raw)
	for _, old := range []string{moved.Config.Listen.Peer, moved.Config.Listen.Gossip} {
		text = strings.ReplaceAll(text, old, freeAddr(t))
	}
	must(t, os.WriteFile(moved.ConfigPath, []byte(text), 0o600))
	moved.Restart(t)
	m.WaitConverged(t)
	m.WaitRoutable(t, "payments", 3)

	// The new address must also reach the Raft configuration, which is all that
	// is left to find each other after a full stop.
	for _, n := range m.Nodes {
		must(t, n.Kill())
	}
	must(t, errors.Join(m.Others(moved)[0].Start(), moved.Start()))
	m.WaitConverged(t)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l := harness.NewLooseNode(t, "ports", nil)
	return l.Config.Listen.Peer
}

// A node that was removed while it was off learns it when it returns, and ends.
func TestNodeRemovedWhileOfflineEnds(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	out := m.Follower(t)
	must(t, out.Kill())
	rest := m.Others(out)
	waitDead(t, rest, out)
	must(t, rest[0].API.RemoveNode(t.Context(), out.ID))
	must(t, out.Start())
	harness.Eventually(t, harness.Patience, "the removed node ends", func() error {
		if out.Running() {
			return errors.New("it is still running")
		}
		return nil
	})
}

// A planned stop lets forwarded requests finish.
func TestStopFinishesForwardedRequests(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.allCopies(func(s *harness.Service) { s.SetBehavior(harness.Behavior{After: 3 * time.Second}) })
	leaving := m.Follower(t)
	entry := m.Others(leaving)[0]
	var running []<-chan answer // round-robin puts two of them on the leaving node
	keys := []string{"slow-1", "slow-2", "slow-3", "slow-4", "slow-5", "slow-6"}
	for _, key := range keys {
		running = append(running, async(t, entry, charge(key)))
	}
	for _, key := range keys {
		waitArrival(t, m.ledger, key)
	}
	must(t, leaving.Stop())
	for _, ch := range running {
		if a := <-ch; a.err != nil || a.resp.Status != 200 {
			t.Errorf("a running request was cut: %v %v", a.resp, a.err)
		}
	}
}

// A port that is in use gives a clear error.
func TestBusyGossipPortIsReported(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 1})
	second := harness.NewLooseNode(t, "second", func(c *config.Config) {
		c.Listen.Gossip = m.Nodes[0].Config.Listen.Gossip
	})
	if _, err := second.Command(t.Context(), "init"); err != nil {
		t.Fatal(err)
	}
	_, err := second.Command(t.Context(), "run")
	if err == nil || strings.Contains(err.Error(), "goroutine") || !strings.Contains(err.Error(), "in use") {
		t.Errorf("run on a busy port: %v", err)
	}
}
