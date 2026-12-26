package harness

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

// Options configures a cluster.
type Options struct {
	Nodes int // 3 if zero
	// Configure adjusts the config of node i before it is written.
	Configure func(i int, c *config.Config)
	// Extra is set for a second cluster in a test that already runs one.
	Extra bool
}

// Cluster is a set of nodes that were joined through the join-token API.
type Cluster struct {
	Nodes []*Node

	opts   Options
	binary string
	dir    string
}

// NewCluster starts a cluster and waits until all its nodes agree. Everything
// ends with the test.
func NewCluster(tb TB, opts Options) *Cluster {
	tb.Helper()
	if opts.Nodes == 0 {
		opts.Nodes = 3
	}
	if !opts.Extra {
		takeSlot(tb)
	}
	binary, err := Binary()
	if err != nil {
		tb.Fatalf("%v", err)
	}
	c := &Cluster{opts: opts, binary: binary, dir: tb.TempDir()}
	first := c.NewNode(tb)
	if _, err := first.Command(tb.Context(), "init"); err != nil {
		tb.Fatalf("%v", err)
	}
	c.adopt(tb, first)
	for len(c.Nodes) < opts.Nodes {
		c.AddNode(tb)
	}
	c.WaitConverged(tb)
	return c
}

// NewNode prepares the next node without joining or starting it.
func (c *Cluster) NewNode(tb TB) *Node {
	tb.Helper()
	i := len(c.Nodes)
	name := "node-" + strconv.Itoa(i+1)
	return newNode(tb, c.binary, filepath.Join(c.dir, name), name, func(cfg *config.Config) {
		if c.opts.Configure != nil {
			c.opts.Configure(i, cfg)
		}
	})
}

// AddNode joins and starts one more node and waits until it has its role.
func (c *Cluster) AddNode(tb TB) *Node {
	tb.Helper()
	ctx := tb.Context()
	token, err := c.Nodes[0].API.CreateJoinToken(ctx)
	if err != nil {
		tb.Fatalf("create a join token: %v", err)
	}
	n := c.NewNode(tb)
	if _, err := n.Join(ctx, token.Server, token.Token); err != nil {
		tb.Fatalf("%v", err)
	}
	c.adopt(tb, n)
	Eventually(tb, Patience, n.Name+" gets its raft role", func() error { return c.checkVoters(ctx) })
	return n
}

func (c *Cluster) adopt(tb TB, n *Node) {
	tb.Helper()
	if err := errors.Join(n.Start(), n.WaitReady(tb.Context())); err != nil {
		tb.Fatalf("%v", err)
	}
	c.Nodes = append(c.Nodes, n)
}

// Running returns the nodes whose process exists.
func (c *Cluster) Running() []*Node {
	var out []*Node
	for _, n := range c.Nodes {
		if n.Running() {
			out = append(out, n)
		}
	}
	return out
}

// Others returns all nodes except the given ones.
func (c *Cluster) Others(except ...*Node) []*Node {
	return slices.DeleteFunc(slices.Clone(c.Nodes), func(n *Node) bool { return slices.Contains(except, n) })
}

// checkVoters verifies the voter count that belongs to the number of nodes.
func (c *Cluster) checkVoters(ctx context.Context) error {
	for _, n := range c.Running() {
		st, err := n.API.Status(ctx)
		if err != nil {
			return err
		}
		if want := min(len(c.Nodes), st.TargetVoters); st.Voters != want {
			return fmt.Errorf("%s sees %d voters, want %d", n.Name, st.Voters, want)
		}
	}
	return nil
}

// CurrentLeader returns the node that a majority of the running nodes follow.
func (c *Cluster) CurrentLeader(ctx context.Context) (*Node, error) {
	running := c.Running()
	votes := map[core.NodeID]int{}
	for _, n := range running {
		if st, err := n.API.Status(ctx); err == nil && st.HasLeader {
			votes[st.LeaderID]++
		}
	}
	for _, n := range running {
		if votes[n.ID]*2 <= len(running) {
			continue
		}
		if st, err := n.API.Status(ctx); err == nil && st.Role == core.RoleLeader {
			return n, nil
		}
	}
	return nil, fmt.Errorf("no agreed leader among %d running nodes", len(running))
}

// Leader waits for an agreed leader.
func (c *Cluster) Leader(tb TB) *Node {
	tb.Helper()
	var leader *Node
	Eventually(tb, Patience, "a leader is elected", func() (err error) {
		leader, err = c.CurrentLeader(tb.Context())
		return err
	})
	return leader
}

// Follower returns a running node that is not the leader.
func (c *Cluster) Follower(tb TB) *Node {
	tb.Helper()
	leader := c.Leader(tb)
	for _, n := range c.Running() {
		if n != leader {
			return n
		}
	}
	tb.Fatalf("the cluster has no follower")
	return nil
}

// WaitConverged waits until every running node follows the same leader, has
// applied what is committed and sees the other running nodes alive.
func (c *Cluster) WaitConverged(tb TB) {
	tb.Helper()
	Eventually(tb, Patience, "the nodes converge", func() error { return c.Converged(tb.Context()) })
}

// Converged is the condition behind WaitConverged.
func (c *Cluster) Converged(ctx context.Context) error {
	leader, err := c.CurrentLeader(ctx)
	if err != nil {
		return err
	}
	committed, err := leader.API.Status(ctx)
	if err != nil {
		return err
	}
	for _, n := range c.Running() {
		st, err := n.API.Status(ctx)
		if err != nil {
			return err
		}
		if st.LeaderID != leader.ID {
			return fmt.Errorf("%s follows %q, not %q", n.Name, st.LeaderID, leader.ID)
		}
		if st.AppliedIndex < committed.CommitIndex {
			return fmt.Errorf("%s has applied %d of %d entries", n.Name, st.AppliedIndex, committed.CommitIndex)
		}
		for _, peer := range c.Running() {
			if err := n.CheckLiveness(ctx, peer.ID, core.Alive); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckLiveness returns an error unless n sees peer with the given liveness.
func (n *Node) CheckLiveness(ctx context.Context, peer core.NodeID, want core.Liveness) error {
	nodes, err := n.API.Nodes(ctx)
	if err != nil {
		return err
	}
	for _, info := range nodes {
		if info.ID != peer {
			continue
		}
		if info.Liveness != want {
			return fmt.Errorf("%s sees %s as %s, not %s", n.Name, info.Name, info.Liveness, want)
		}
		return nil
	}
	return fmt.Errorf("%s does not list node %s", n.Name, peer)
}

// CheckRoutable returns an error unless n can route to exactly want copies.
func (n *Node) CheckRoutable(ctx context.Context, service string, want int) error {
	services, err := n.API.Services(ctx)
	if err != nil {
		return err
	}
	got := 0
	for _, s := range services {
		if s.Name != service {
			continue
		}
		for _, sc := range s.Copies {
			if sc.Routable {
				got++
			}
		}
	}
	if got != want {
		return fmt.Errorf("%s can route to %d copies of %s, want %d", n.Name, got, service, want)
	}
	return nil
}

// WaitRoutable waits until every running node routes to exactly want copies.
func (c *Cluster) WaitRoutable(tb TB, service string, want int) {
	tb.Helper()
	Eventually(tb, Patience, "copies of "+service+" become routable", func() error {
		for _, n := range c.Running() {
			if err := n.CheckRoutable(tb.Context(), service, want); err != nil {
				return err
			}
		}
		return nil
	})
}

// Restart starts a stopped node again and waits until it is ready.
func (n *Node) Restart(tb TB) {
	tb.Helper()
	if err := errors.Join(n.Stop(), n.Start(), n.WaitReady(tb.Context())); err != nil {
		tb.Fatalf("%v", err)
	}
}

// Partition cuts every link between a node in left and one in right, on both
// ends. Nodes that do not run are skipped.
func Partition(ctx context.Context, left, right []*Node) error {
	return onLinks(ctx, left, right, fault.Rule{Block: true})
}

// DelayLinks delays every message between left and right.
func DelayLinks(ctx context.Context, left, right []*Node, delay time.Duration) error {
	return onLinks(ctx, left, right, fault.Rule{DelayMS: int(delay.Milliseconds())})
}

// LossyLinks drops a share of the messages between left and right.
func LossyLinks(ctx context.Context, left, right []*Node, rate float64) error {
	return onLinks(ctx, left, right, fault.Rule{DropRate: rate})
}

func onLinks(ctx context.Context, left, right []*Node, r fault.Rule) error {
	var errs []error
	for _, a := range left {
		for _, b := range right {
			for _, end := range [][2]*Node{{a, b}, {b, a}} {
				if end[0].Running() {
					errs = append(errs, end[0].API.SetFault(ctx, end[1].ID, r))
				}
			}
		}
	}
	return errors.Join(errs...)
}

// Heal clears the fault switches of all running nodes.
func (c *Cluster) Heal(ctx context.Context) error {
	var errs []error
	for _, n := range c.Running() {
		errs = append(errs, n.API.ClearFaults(ctx))
	}
	return errors.Join(errs...)
}

// MustPartition is Partition for tests that cannot go on without it.
func MustPartition(tb TB, left, right []*Node) {
	tb.Helper()
	if err := Partition(tb.Context(), left, right); err != nil {
		tb.Fatalf("partition: %v", err)
	}
}

// MustHeal is Heal for tests that cannot go on without it.
func (c *Cluster) MustHeal(tb TB) {
	tb.Helper()
	if err := c.Heal(tb.Context()); err != nil {
		tb.Fatalf("heal: %v", err)
	}
}

// Services maps node index to the entries it registers and returns a
// Configure function for Options.
func Services(perNode map[int][]config.Service) func(int, *config.Config) {
	return func(i int, c *config.Config) { c.Services = append(c.Services, perNode[i]...) }
}
