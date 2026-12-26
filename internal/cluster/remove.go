package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
)

const (
	retryInterval = 200 * time.Millisecond
	// leaderWait is how long a removal survives without a leader.
	leaderWait = 10 * time.Second
	pollDrain  = 50 * time.Millisecond
	callWait   = 2 * time.Second
	// cleanupWait limits taking back the draining flag after a failure.
	cleanupWait = 5 * time.Second
)

// CheckRemoval reports whether node id could be removed now. The error wraps
// core.ErrNodeUnknown or core.ErrWouldBreakMajority.
func (m *Manager) CheckRemoval(id core.NodeID) error {
	if _, ok := m.opts.Store.Node(id); !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
	}
	if len(m.opts.Store.Nodes()) == 1 {
		return fmt.Errorf("%w: it is the last node", core.ErrWouldBreakMajority)
	}
	voters, live := 0, 0
	for _, s := range m.opts.Raft.Status().Servers {
		if !s.Voter || s.ID == id {
			continue
		}
		voters++
		// A suspected voter may be gone already, so do not count on it.
		if m.opts.Members.Liveness(s.ID) == core.Alive {
			live++
		}
	}
	if live < voters/2+1 {
		return fmt.Errorf("%w: only %d of the %d remaining voters are alive", core.ErrWouldBreakMajority, live, voters)
	}
	return nil
}

// RemoveNode drains node id and removes it for good. It works on any node,
// including the one to be removed, and may be repeated after an error.
func (m *Manager) RemoveNode(ctx context.Context, id core.NodeID) error {
	ctx, cancel := context.WithTimeout(ctx, 2*m.opts.DrainTimeout+leaderWait)
	defer cancel()
	answered := time.Now()
	for {
		err := m.removeOnce(ctx, id)
		if err == nil {
			return nil
		}
		if !retryable(err) || isContextError(err) {
			return fmt.Errorf("remove node: %w", err)
		}
		if errors.Is(err, core.ErrNotLeader) {
			answered = time.Now() // there is progress: the leadership moves
		}
		if time.Since(answered) > leaderWait || sleep(ctx, retryInterval) != nil {
			return fmt.Errorf("remove node: %w", err)
		}
	}
}

func (m *Manager) removeOnce(ctx context.Context, id core.NodeID) error {
	if m.isLeader() {
		return m.removeAsLeader(ctx, id)
	}
	leader, err := m.leader()
	if err != nil {
		return err
	}
	_, err = leader.RemoveNode(ctx, &meshv1.RemoveNodeRequest{NodeId: string(id)})
	if id == m.opts.Self && rpc.RefusedAsRemoved(err) {
		return nil // done by an earlier try, whose reply got lost
	}
	return fromStatus(err)
}

func (m *Manager) removeAsLeader(ctx context.Context, id core.NodeID) error {
	if !m.isLeader() {
		return core.ErrNotLeader
	}
	if err := m.removal.acquire(ctx); err != nil {
		return err
	}
	defer m.removal.release()
	m.setRemoving(id)
	defer m.setRemoving("")

	if err := m.opts.Raft.Barrier(ctx); err != nil {
		return err
	}
	node, ok := m.opts.Store.Node(id)
	if !ok {
		if m.opts.Store.Removed(id) {
			return m.expel(ctx, id) // finish an interrupted removal
		}
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
	}
	if err := m.CheckRemoval(id); err != nil {
		return err
	}
	if err := m.client.SetDraining(ctx, id, true); err != nil {
		return err
	}
	err := m.drain(ctx, id)
	if err == nil && id == m.opts.Self {
		if err = m.opts.Raft.TransferLeadership(ctx); err == nil {
			return fmt.Errorf("%w: leadership was handed over for the removal", core.ErrNotLeader)
		}
	}
	if err == nil {
		err = m.expel(ctx, id)
	}
	if err == nil {
		m.opts.Events.Publish(events.TypeCluster, fmt.Sprintf("node %s was removed", node.Name))
		return nil
	}
	// If the outcome is open, the next try or the autopilot settles it.
	if !retryable(err) && m.inRaft(id) {
		m.stopDraining(ctx, id)
	}
	return err
}

func (m *Manager) setRemoving(id core.NodeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removing = id
}

func (m *Manager) isRemoving(id core.NodeID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.removing == id
}

func (m *Manager) inRaft(id core.NodeID) bool {
	return slices.ContainsFunc(m.opts.Raft.Status().Servers, func(s core.RaftServer) bool { return s.ID == id })
}

func (m *Manager) stopDraining(ctx context.Context, id core.NodeID) {
	// The caller may have given up, which must not leave the node unused.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupWait)
	defer cancel()
	if err := m.client.SetDraining(ctx, id, false); err != nil {
		m.log.Warn("could not stop draining; the autopilot will", "node", id, "error", err)
	}
}

// drain waits until id serves no requests, is dead or has used up its time.
// Then it checks again that the node may go, since voters may have failed.
func (m *Manager) drain(ctx context.Context, id core.NodeID) error {
	deadline := time.Now().Add(m.opts.DrainTimeout)
	// Two zeros in a row: a request may be accepted, but not yet counted, when
	// the draining flag arrives.
	for zeros := 0; zeros < 2 && time.Now().Before(deadline); {
		if m.opts.Members.Liveness(id) == core.Dead {
			break
		}
		n, err := m.inFlight(ctx, id)
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("wait for running requests: %w", ctx.Err())
		case err != nil:
			m.log.Debug("ask for running requests", "node", id, "error", err)
			zeros = 0
		case n > 0:
			zeros = 0
		default:
			zeros++
		}
		if err := sleep(ctx, pollDrain); err != nil {
			return fmt.Errorf("wait for running requests: %w", err)
		}
	}
	return m.CheckRemoval(id)
}

func (m *Manager) inFlight(ctx context.Context, id core.NodeID) (int64, error) {
	if id == m.opts.Self {
		return int64(m.opts.InFlight()), nil
	}
	c, err := m.peer(id)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, callWait)
	defer cancel()
	resp, err := c.InFlight(ctx, &meshv1.InFlightRequest{})
	return resp.GetRequests(), err
}

// expel takes id out of Raft and then out of the registry. In this order an
// interruption leaves a registered node outside Raft, which plan recognizes.
func (m *Manager) expel(ctx context.Context, id core.NodeID) error {
	if err := m.config.acquire(ctx); err != nil {
		return err
	}
	defer m.config.release()
	if m.inRaft(id) {
		if err := m.opts.Raft.RemoveServer(ctx, id); err != nil {
			return fmt.Errorf("remove from Raft: %w", err)
		}
	}
	return m.client.DeleteNode(ctx, id)
}
