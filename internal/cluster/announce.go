package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
)

const (
	announceTimeout = 5 * time.Second
	// announceStagger is how long one peer may take before the next is asked too.
	announceStagger = 300 * time.Millisecond
)

// Announce tells the cluster this node's current name, version and addresses.
// It works before this node knows the leader: any of the peers will do, and a
// peer may be listed with several addresses. If the node was removed, the error
// satisfies rpc.RefusedAsRemoved. An error that wraps core.ErrNoLeader is
// worth another try: the peer knows the address now and may need this node to
// elect a leader.
func (m *Manager) Announce(ctx context.Context, self core.Node, peers []identity.Peer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req := &meshv1.AnnounceRequest{
		Name: self.Name, Version: self.Version, PeerAddr: self.PeerAddr, GossipAddr: self.GossipAddr,
	}
	results := make(chan error)
	running := 0
	var errs []error
	defer func() { // no call outlives this function
		cancel()
		for ; running > 0; running-- {
			<-results
		}
	}()
	next := time.NewTimer(0)
	defer next.Stop()
	for len(peers) > 0 || running > 0 {
		var due <-chan time.Time
		if len(peers) > 0 {
			due = next.C
		}
		select {
		case <-due:
			p := peers[0]
			peers = peers[1:]
			next.Reset(announceStagger)
			if p.ID == m.opts.Self {
				next.Reset(0)
				continue
			}
			running++
			go func() { results <- m.announceTo(ctx, p, req) }()
		case err := <-results:
			running--
			if err == nil {
				return nil
			}
			errs = append(errs, err)
			if rpc.RefusedAsRemoved(err) {
				return fmt.Errorf("announce this node: %w", err)
			}
			next.Reset(0)
		}
	}
	if len(errs) == 0 {
		errs = append(errs, fmt.Errorf("%w: no other node is known", core.ErrNoLeader))
	}
	return fmt.Errorf("announce this node: %w", errors.Join(errs...))
}

func (m *Manager) announceTo(ctx context.Context, p identity.Peer, req *meshv1.AnnounceRequest) error {
	conn, err := m.opts.Conns.Dial(p.ID, p.PeerAddr)
	if err != nil {
		return err
	}
	defer conn.Close() //nolint:errcheck // nothing is lost once the call has ended
	ctx, cancel := context.WithTimeout(ctx, announceTimeout)
	defer cancel()
	if _, err := meshv1.NewClusterServiceClient(conn).Announce(ctx, req); err != nil {
		return fmt.Errorf("through %s: %w", p.PeerAddr, fromStatus(err))
	}
	return nil
}

func (m *Manager) handleAnnounce(ctx context.Context, req *meshv1.AnnounceRequest) error {
	id, ok := rpc.PeerID(ctx)
	if !ok {
		return fmt.Errorf("%w: announcement without a certificate", core.ErrInvalid)
	}
	n := core.Node{
		ID: id, Name: req.GetName(), Version: req.GetVersion(),
		PeerAddr: req.GetPeerAddr(), GossipAddr: req.GetGossipAddr(),
	}
	if err := checkNode(n); err != nil {
		return err
	}
	if err := checkReachable(ctx, n); err != nil {
		return err
	}
	// Use the address at once: recording it may need this very node's vote.
	m.opts.Conns.Hint(id, n.PeerAddr)
	ctx, cancel := context.WithTimeout(ctx, announceTimeout)
	defer cancel()
	if err := m.opts.Raft.Barrier(ctx); err != nil {
		return fmt.Errorf("announce: %w", err)
	}
	have, ok := m.opts.Store.Node(id)
	if m.opts.Store.Removed(id) {
		return rpc.ErrRemoved
	}
	if !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
	}
	n.JoinedAt, n.Draining = have.JoinedAt, have.Draining
	if n == have {
		return nil
	}
	if err := m.client.UpsertNode(ctx, n); err != nil {
		if m.opts.Store.Removed(id) { // in the meantime
			return rpc.ErrRemoved
		}
		return fmt.Errorf("announce: %w", err)
	}
	m.opts.Events.Publish(events.TypeCluster, fmt.Sprintf("node %s announced its address %s", n.Name, n.PeerAddr))
	return nil
}
