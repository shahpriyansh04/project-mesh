//go:build e2e

package e2e

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// F2: a stopped node is marked dead on the other two and its copies leave the
// routing. Gossip never changes the Raft membership.
func TestF2FailureDetection(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	victim := m.Follower(t)
	others := m.Others(victim)

	must(t, victim.Kill())
	suspected := false
	harness.Eventually(t, harness.Patience, "the killed node is dead on the others", func() error {
		var errs []error
		for _, n := range others {
			suspected = suspected || n.CheckLiveness(t.Context(), victim.ID, core.Suspected) == nil
			errs = append(errs, n.CheckLiveness(t.Context(), victim.ID, core.Dead))
		}
		return errors.Join(errs...)
	})
	if !suspected {
		t.Error("the node was declared dead without having been suspected")
	}
	m.WaitRoutable(t, "payments", 2)
	for _, n := range others {
		if st := status(t, n); st.Voters != 3 {
			t.Errorf("%s counts %d voters after a failure, want 3", n.Name, st.Voters)
		}
	}

	victim.Restart(t)
	m.WaitConverged(t)
	m.WaitRoutable(t, "payments", 3)

	must(t, victim.Stop())
	waitDead(t, others, victim)
}

// sharedState is what all nodes must agree on, without health and liveness.
func sharedState(t *testing.T, n *harness.Node) (string, error) {
	services, err := n.API.Services(t.Context())
	if err != nil {
		return "", err
	}
	rules, err := n.API.Rules(t.Context())
	if err != nil {
		return "", err
	}
	nodes, err := n.API.Nodes(t.Context())
	if err != nil {
		return "", err
	}
	var out []string
	for _, s := range services {
		for _, c := range s.Copies {
			out = append(out, "copy "+string(c.ID)+" "+c.HealthPath)
		}
	}
	for _, r := range rules {
		out = append(out, "rule "+r.ID()+" "+string(r.IdempotencyKey))
	}
	for _, node := range nodes {
		out = append(out, "node "+string(node.ID)+" "+node.Name)
	}
	slices.Sort(out)
	return strings.Join(out, "\n"), nil
}

func waitAgreement(t *testing.T, nodes []*harness.Node) string {
	t.Helper()
	var state string
	harness.Eventually(t, harness.Patience, "all nodes agree", func() (err error) {
		if state, err = sharedState(t, nodes[0]); err != nil {
			return err
		}
		for _, n := range nodes[1:] {
			other, err := sharedState(t, n)
			if err != nil {
				return err
			}
			if other != state {
				return fmt.Errorf("%s has\n%s\n%s has\n%s", nodes[0].Name, state, n.Name, other)
			}
		}
		return nil
	})
	return state
}

func registerCopy(t *testing.T, via, owner *harness.Node, s *harness.Service) core.CopyID {
	t.Helper()
	got, err := via.API.RegisterCopy(t.Context(), owner.ID, s.Name, s.Port)
	must(t, err)
	if want := core.NewCopyID(owner.ID, s.Name, "127.0.0.1", s.Port); got.ID != want {
		t.Fatalf("registered copy has ID %q, want %q", got.ID, want)
	}
	return got.ID
}

// F3: all nodes agree after a leader restart, including changes made while the
// old leader was away. Followers accept writes.
func TestF3LeaderRestart(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	old := m.Leader(t)
	term := status(t, old).Term
	registerCopy(t, m.Follower(t), old, harness.NewService(t, "users", "users", m.ledger))
	m.putRule(t, chargeRule())

	must(t, old.Kill())
	leader := m.Leader(t)
	if st := status(t, leader); leader == old || st.Term <= term {
		t.Fatalf("leader %s in term %d after %s in term %d", leader.Name, st.Term, old.Name, term)
	}
	survivor := m.Follower(t)
	registerCopy(t, survivor, survivor, harness.NewService(t, "orders", "orders", m.ledger))
	must(t, survivor.API.DeleteRule(t.Context(), chargeRule().ID()))

	old.Restart(t)
	m.WaitConverged(t)
	state := waitAgreement(t, m.Nodes)
	if !strings.Contains(state, "/users/") || !strings.Contains(state, "/orders/") || strings.Contains(state, "rule ") {
		t.Errorf("the agreed state misses a change:\n%s", state)
	}
}

// A restart of the whole cluster keeps the config and the idempotency records.
func TestFullClusterRestartKeepsState(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.putRule(t, chargeRule())
	first := m.Nodes[0].Send(t, charge("before"))
	wantStatus(t, first, 200)
	before := waitAgreement(t, m.Nodes)

	for _, n := range m.Nodes {
		must(t, n.Kill())
	}
	for _, n := range m.Nodes {
		must(t, n.Start())
	}
	for _, n := range m.Nodes {
		must(t, n.WaitReady(t.Context()))
	}
	m.WaitConverged(t)
	if after := waitAgreement(t, m.Nodes); after != before {
		t.Errorf("state before\n%s\nafter\n%s", before, after)
	}
	for _, n := range m.Nodes {
		if again := waitReplay(t, n, charge("before")); string(again.Body) != string(first.Body) {
			t.Errorf("%s replays %s, want %s", n.Name, again, first)
		}
	}
	m.WaitRoutable(t, "payments", 3)
	wantStatus(t, m.Nodes[2].Send(t, charge("after")), 200)
	m.wantExecutions(t, "before", 1)
}

func readConfig(t *testing.T, n *harness.Node) (config.Config, error) {
	t.Helper()
	raw, err := os.ReadFile(n.ConfigPath)
	must(t, err)
	return config.Parse(raw)
}

// "The GUI reads and writes the same settings": a change through the API ends
// up in the YAML file and survives a restart of the node.
func TestConfigFileIsRewritten(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	node := m.Follower(t)
	users := harness.NewService(t, "users", "users", m.ledger)
	id := registerCopy(t, node, node, users)
	must(t, node.API.PutRule(t.Context(), chargeRule()))

	inFile := func(want bool) error {
		c, err := readConfig(t, node)
		if err != nil {
			return err
		}
		if got := slices.ContainsFunc(c.Services, func(s config.Service) bool { return s == users.Entry() }); got != want {
			return fmt.Errorf("service in the file: %t, want %t", got, want)
		}
		r, ok := c.Rules[chargeRule().ID()]
		if ok != want {
			return fmt.Errorf("rule in the file: %t, want %t", ok, want)
		}
		if ok && (r.OnUnknown == nil || r.OnUnknown.Check != chargeRule().Check.String()) {
			return fmt.Errorf("the rule lost its hooks: %+v", r)
		}
		return nil
	}
	harness.Eventually(t, harness.Patience, "the changes are in the file", func() error { return inFile(true) })
	shown, err := node.API.ConfigYAML(t.Context())
	must(t, err)
	if !strings.Contains(string(shown), "users") || !strings.Contains(string(shown), "POST /payments/charge") {
		t.Errorf("the config shown by the API misses the changes:\n%s", shown)
	}

	node.Restart(t)
	m.WaitConverged(t)
	m.WaitRoutable(t, "users", 1)
	m.WaitRoutable(t, "payments", 3)
	must(t, hasRule(t, node, chargeRule().ID()))

	must(t, node.API.DeleteCopy(t.Context(), id))
	must(t, node.API.DeleteRule(t.Context(), chargeRule().ID()))
	harness.Eventually(t, harness.Patience, "the changes are gone from the file", func() error { return inFile(false) })
	wantMeshError(t, node.Send(t, harness.Request{Method: "GET", Path: "/users/list"}), 404, "unknown_service")
}

// Services and rules of the config file are registered at the start.
func TestConfigFileIsApplied(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 1, configure: func(_ int, c *config.Config) {
		c.Rules = map[string]config.Rule{"POST /payments/charge": {IdempotencyKey: core.KeyRequired}}
	}})
	harness.Eventually(t, harness.Patience, "the rule is known", func() error {
		return hasRule(t, m.Nodes[0], "POST /payments/charge")
	})
	wantMeshError(t, m.Nodes[0].Send(t, charge("")), 400, "key_required")
}

// load sends n keyed requests through the running nodes, 8 at a time.
func (m *mesh) load(t *testing.T, prefix string, n int) {
	t.Helper()
	nodes := m.Running()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < n; i += 8 {
				resp, err := nodes[i%len(nodes)].Try(t.Context(), charge(fmt.Sprintf("%s-%d", prefix, i)))
				if err != nil || resp.Status != 200 {
					t.Errorf("request %d: %s, %v", i, resp, err)
				}
			}
		})
	}
	wg.Wait()
}

// F3: snapshots compact the log, and a node that lags behind the compacted log
// catches up from a snapshot.
func TestF3SnapshotCatchUp(t *testing.T) {
	t.Parallel()
	const threshold = 40
	m := newMesh(t, meshOptions{configure: func(_ int, c *config.Config) { c.Raft.SnapshotThreshold = threshold }})
	first := m.Nodes[0].Send(t, charge("early"))
	wantStatus(t, first, 200)
	lagging := m.Follower(t)
	must(t, lagging.Stop())
	waitDead(t, m.Others(lagging), lagging)
	// The leader keeps its log for a follower that has answered this recently.
	time.Sleep(time.Duration(lagging.Config.Raft.ElectionTimeoutMax))
	leader := m.Leader(t)
	start := status(t, leader).LastIndex

	m.load(t, "bulk", 100)
	m.putRule(t, chargeRule())
	harness.Eventually(t, harness.Patience, "the leader compacts its log", func() error {
		leader = m.Leader(t)
		if st := status(t, leader); st.SnapshotIndex <= start {
			return fmt.Errorf("snapshot at %d, last index %d", st.SnapshotIndex, st.LastIndex)
		}
		return nil
	})

	lagging.Restart(t)
	m.WaitConverged(t)
	if st := status(t, lagging); st.SnapshotIndex <= start {
		t.Errorf("the lagging node has its snapshot at %d; the log before %d was gone", st.SnapshotIndex, start)
	}
	waitAgreement(t, m.Nodes)
	harness.Eventually(t, harness.Patience, "the lagging node has all records", func() error {
		mine, err := lagging.API.Idempotency(t.Context())
		if err != nil {
			return err
		}
		if got := mine.Counts[core.RecordCompleted]; got != 101 {
			return fmt.Errorf("it has %d completed records, want 101", got)
		}
		return nil
	})
	if again := lagging.Send(t, charge("early")); !again.Replayed() || string(again.Body) != string(first.Body) {
		t.Errorf("got %s, want the saved %s", again, first)
	}

	// The snapshot must also be good enough to start from.
	lagging.Restart(t)
	m.WaitConverged(t)
	waitAgreement(t, m.Nodes)
}

func roles(t *testing.T, n *harness.Node) map[string]int {
	t.Helper()
	nodes, err := n.API.Nodes(t.Context())
	must(t, err)
	out := map[string]int{}
	for _, node := range nodes {
		out[node.RaftRole]++
	}
	return out
}

// F12: three nodes vote and further ones do not, but every node serves. When a
// voter is removed, a non-voter takes its place.
func TestF12FiveNodesThreeVoters(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 5})
	for _, n := range m.Nodes {
		if got := roles(t, n); got["leader"] != 1 || got["voter"] != 2 || got["nonvoter"] != 2 {
			t.Errorf("%s sees roles %v, want 1 leader, 2 voters, 2 non-voters", n.Name, got)
		}
	}
	for i, n := range m.Nodes {
		key := fmt.Sprintf("k%d", i)
		wantStatus(t, n.Send(t, charge(key)), 200)
		if again := m.Nodes[(i+3)%5].Send(t, charge(key)); !again.Replayed() {
			t.Errorf("a repeat of a request through %s got %s", n.Name, again)
		}
		m.wantExecutions(t, key, 1)
	}

	voter := m.Nodes[1] // the first three nodes became voters
	must(t, m.Nodes[4].API.RemoveNode(t.Context(), voter.ID))
	harness.Eventually(t, harness.Patience, "a non-voter is promoted", func() error {
		if got := roles(t, m.Nodes[4]); got["leader"] != 1 || got["voter"] != 2 || got["nonvoter"] != 1 {
			return fmt.Errorf("roles %v, want 1 leader, 2 voters, 1 non-voter", got)
		}
		return nil
	})
}

// One of three nodes is down: the rest continues, for every node in turn.
func TestOneOfThreeDown(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	for i, down := range m.Nodes {
		must(t, down.Kill())
		m.Leader(t)
		for j, n := range m.Others(down) {
			key := fmt.Sprintf("k-%d-%d", i, j)
			// The first attempts may hit the copy of the dead node, or no leader.
			harness.Eventually(t, harness.Patience, "protected requests are served", func() error {
				resp, err := n.Try(t.Context(), charge(key))
				if err := served(resp, err); err != nil {
					key += "x"
					return err
				}
				return nil
			})
			m.wantExecutions(t, key, 1)
			must(t, n.API.PutRule(t.Context(), core.Rule{
				Method: "POST", Path: fmt.Sprintf("/payments/r%d-%d", i, j), IdempotencyKey: core.KeyOptional,
			}))
		}
		down.Restart(t)
		m.WaitConverged(t)
		m.WaitRoutable(t, "payments", 3)
	}
	waitAgreement(t, m.Nodes)
}

// refusesProtected checks what a node without a majority may still do.
func (m *mesh) refusesProtected(t *testing.T, n *harness.Node, key string) {
	t.Helper()
	wantMeshError(t, n.Send(t, charge(key)), 503, "no_quorum")
	m.wantExecutions(t, key, 0)
	err := n.API.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/payments/x", IdempotencyKey: core.KeyOptional})
	if err == nil {
		t.Errorf("%s accepted a config change without a majority", n.Name)
	}
	harness.Eventually(t, harness.Patience, "unkeyed requests reach the local copy", func() error {
		resp, err := n.Try(t.Context(), harness.Request{Path: "/payments/ping?tag=" + key})
		return served(resp, err)
	})
}

// Two of three nodes are down: protected requests and config changes are
// refused, unkeyed requests to local copies still work.
func TestTwoOfThreeDown(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	first := m.Nodes[2].Send(t, charge("done"))
	wantStatus(t, first, 200)
	last := m.Nodes[2]
	must(t, errors.Join(m.Nodes[0].Kill(), m.Nodes[1].Kill()))
	m.refusesProtected(t, last, "refused")

	m.Nodes[0].Restart(t)
	m.WaitConverged(t)
	waitReplay(t, last, charge("done"))
	harness.Eventually(t, harness.Patience, "the refused request can run", func() error {
		resp, err := last.Try(t.Context(), charge("refused"))
		return served(resp, err)
	})
	m.wantExecutions(t, "refused", 1)
	m.wantExecutions(t, "done", 1)
}

// Two of three nodes are cut off: a leader in the minority must not accept
// anything, while the majority goes on without it.
func TestLeaderInMinorityPartition(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	old := m.Leader(t)
	majority := m.Others(old)
	harness.MustPartition(t, []*harness.Node{old}, majority)
	m.refusesProtected(t, old, "minority")

	var first harness.Response
	key := "majority"
	harness.Eventually(t, harness.Patience, "the majority serves protected requests", func() (err error) {
		first, err = majority[0].Try(t.Context(), charge(key))
		if err := served(first, err); err != nil {
			key += "x"
			return err
		}
		return nil
	})
	if again := majority[1].Send(t, charge(key)); !again.Replayed() {
		t.Errorf("a repeat within the majority got %s", again)
	}

	m.MustHeal(t)
	m.WaitConverged(t)
	if again := waitReplay(t, old, charge(key)); string(again.Body) != string(first.Body) {
		t.Errorf("the old leader replays %s, want %s", again, first)
	}
	m.wantExecutions(t, key, 1)
	waitAgreement(t, m.Nodes)
}

// A slow link must not make the cluster lose anything.
func TestDelayedLinks(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.putRule(t, chargeRule())
	slow := m.Follower(t)
	must(t, harness.DelayLinks(t.Context(), []*harness.Node{slow}, m.Others(slow), 60*time.Millisecond))
	for i := range 10 {
		key := fmt.Sprintf("k%d", i)
		harness.Eventually(t, harness.Patience, "a request through the slow node is served", func() error {
			resp, err := slow.Try(t.Context(), charge(key))
			return served(resp, err)
		})
		m.wantExecutions(t, key, 1)
	}
}
