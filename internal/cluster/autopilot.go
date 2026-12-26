package cluster

import (
	"context"
	"fmt"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	// caughtUpLag is how many entries a node may miss and still be promoted.
	caughtUpLag = 64
	// abandonedAfter is when a draining node without a removal in progress
	// takes requests again.
	abandonedAfter = 10 * time.Second
	stepWait       = 5 * time.Second
)

// step is one repair of the cluster.
type step struct {
	what string
	node core.NodeID
	do   func(ctx context.Context) error
}

// Run keeps the cluster in order until ctx ends: it promotes nodes to voters
// and finishes interrupted joins and removals. Only the leader acts.
func (m *Manager) Run(ctx context.Context) error {
	changes, stop := m.opts.Store.Watch()
	defer stop()
	tick := time.NewTicker(m.opts.Interval)
	defer tick.Stop()
	draining := map[core.NodeID]time.Time{}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-changes:
			m.opts.Conns.Prune()
			continue
		case <-tick.C:
		}
		if !m.isLeader() {
			clear(draining)
			continue
		}
		m.trackDraining(draining)
		if err := m.repair(ctx, draining); err != nil && ctx.Err() == nil {
			m.log.Warn("autopilot will try again", "error", err)
		}
	}
}

// trackDraining notes since when nodes drain without a removal in progress.
func (m *Manager) trackDraining(since map[core.NodeID]time.Time) {
	for id := range since {
		if n, ok := m.opts.Store.Node(id); !ok || !n.Draining || m.isRemoving(id) {
			delete(since, id)
		}
	}
	for _, n := range m.opts.Store.Nodes() {
		if _, known := since[n.ID]; n.Draining && !known && !m.isRemoving(n.ID) {
			since[n.ID] = time.Now()
		}
	}
}

// repair does at most one step, so that every change of the Raft configuration
// is judged by the state that the one before it left.
func (m *Manager) repair(ctx context.Context, draining map[core.NodeID]time.Time) error {
	if m.plan(draining) == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, stepWait)
	defer cancel()
	if err := m.config.acquire(ctx); err != nil {
		return err
	}
	defer m.config.release()
	// A new leader may not have applied everything yet, and a join may have
	// just ended. Decide on the current state.
	if err := m.opts.Raft.Barrier(ctx); err != nil {
		return err
	}
	s := m.plan(draining)
	if s == nil {
		return nil
	}
	if err := s.do(ctx); err != nil {
		return fmt.Errorf("%s %s: %w", s.what, s.node, err)
	}
	m.log.Info("autopilot", "step", s.what, "node", s.node)
	return nil
}

func (m *Manager) plan(draining map[core.NodeID]time.Time) *step {
	st := m.opts.Raft.Status()
	if st.Role != core.RoleLeader {
		return nil
	}
	servers := map[core.NodeID]core.RaftServer{}
	voters := 0
	for _, s := range st.Servers {
		servers[s.ID] = s
		if s.Voter {
			voters++
		}
		if s.ID != m.opts.Self && m.opts.Store.Removed(s.ID) {
			return &step{"finish removal of", s.ID, func(ctx context.Context) error { return m.opts.Raft.RemoveServer(ctx, s.ID) }}
		}
	}
	for _, n := range m.opts.Store.Nodes() {
		s, inRaft := servers[n.ID]
		switch {
		case !inRaft && n.Draining:
			return &step{"finish removal of", n.ID, func(ctx context.Context) error { return m.client.DeleteNode(ctx, n.ID) }}
		case !inRaft:
			return &step{"finish join of", n.ID, func(ctx context.Context) error { return m.opts.Raft.AddNonvoter(ctx, n.ID, n.PeerAddr) }}
		case s.Addr != n.PeerAddr:
			// Raft takes a known server as a change of address, never as a demotion.
			return &step{"update the address of", n.ID, func(ctx context.Context) error { return m.opts.Raft.AddNonvoter(ctx, n.ID, n.PeerAddr) }}
		case n.Draining:
			if t, ok := draining[n.ID]; ok && time.Since(t) > abandonedAfter && !m.isRemoving(n.ID) {
				return &step{"end abandoned removal of", n.ID, func(ctx context.Context) error { return m.client.SetDraining(ctx, n.ID, false) }}
			}
		case !s.Voter && voters < m.opts.Voters && m.promotable(n.ID, st):
			return &step{"promote", n.ID, func(ctx context.Context) error {
				err := m.opts.Raft.PromoteVoter(ctx, n.ID)
				if err == nil {
					m.opts.Events.Publish(events.TypeCluster, fmt.Sprintf("node %s now votes in Raft", n.Name))
				}
				return err
			}}
		}
	}
	return nil
}

func (m *Manager) promotable(id core.NodeID, st core.RaftStatus) bool {
	match := st.MatchIndex[id]
	return match > 0 && match+caughtUpLag >= st.LastIndex && m.opts.Members.Liveness(id) == core.Alive
}
