package raft

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// transferTimeouts is how many election timeouts a leadership transfer may
// take. The leader accepts no proposals meanwhile, so it must end.
const transferTimeouts = 4

// transfer is a leadership transfer in progress.
type transfer struct {
	target   *peer
	deadline time.Time
	sent     bool
	done     []chan<- error
}

// TransferLeadership implements core.Consensus.
func (r *Raft) TransferLeadership(ctx context.Context) error {
	done := make(chan error, 1)
	err := r.do(ctx, func() error { return r.startTransfer(done) })
	if err == nil {
		select {
		case err = <-done:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err != nil {
		return fmt.Errorf("transfer raft leadership: %w", err)
	}
	return nil
}

func (r *Raft) startTransfer(done chan<- error) error {
	if r.role != leader {
		return core.ErrNotLeader
	}
	if r.transfer != nil {
		r.transfer.done = append(r.transfer.done, done)
		return nil
	}
	target := r.bestSuccessor()
	if target == nil {
		return fmt.Errorf("%w: no other voter is reachable", core.ErrConflict)
	}
	r.transfer = &transfer{
		target:   target,
		deadline: time.Now().Add(transferTimeouts * r.opts.ElectionTimeoutMax),
		done:     []chan<- error{done},
	}
	r.notify("handing leadership to %s", target.id)
	return nil
}

// bestSuccessor returns the reachable voter with the longest matching log.
func (r *Raft) bestSuccessor() *peer {
	var best *peer
	now := time.Now()
	for id, p := range r.peers {
		if r.config().isVoter(id) && r.recentlyAcked(id, now) && (best == nil || p.match > best.match) {
			best = p
		}
	}
	return best
}

// advanceTransfer tells the target to start an election once it has the whole
// log; before that it could not win.
func (r *Raft) advanceTransfer() {
	t := r.transfer
	if t == nil || t.sent || t.target.match < r.log.last() {
		return
	}
	t.sent = true
	r.sendTimeoutNow(t.target)
}

func (r *Raft) sendTimeoutNow(p *peer) {
	req := &meshv1.TimeoutNowRequest{Term: r.term, LeaderId: string(r.opts.ID)}
	r.rpc(p.id, r.opts.ElectionTimeoutMax, func(ctx context.Context, client meshv1.RaftServiceClient) (func(), error) {
		resp, err := client.TimeoutNow(ctx, req)
		return func() { r.stepDownIfStale(resp.GetTerm()) }, err
	}, nil)
}

// expireTransfer runs with every heartbeat. It repeats a TimeoutNow that seems
// lost; the target ignores it if it has already started its election.
func (r *Raft) expireTransfer(now time.Time) {
	if r.transfer == nil {
		return
	}
	if now.After(r.transfer.deadline) {
		r.endTransfer(fmt.Errorf("%w: %s did not take over in time", core.ErrConflict, r.transfer.target.id))
		return
	}
	r.transfer.sent = false
}

func (r *Raft) endTransfer(err error) {
	if r.transfer == nil {
		return
	}
	for _, ch := range r.transfer.done {
		answer(r, ch, err)
	}
	r.transfer = nil
}

// handleTimeoutNow starts an election at once, without a pre-vote: the other
// voters still hear the old leader and would refuse it.
func (r *Raft) handleTimeoutNow(req *meshv1.TimeoutNowRequest) (*meshv1.TimeoutNowResponse, error) {
	if req.GetTerm() < r.term {
		return &meshv1.TimeoutNowResponse{Term: r.term}, nil
	}
	if err := r.followLeader(req.GetTerm(), core.NodeID(req.GetLeaderId())); err != nil {
		return nil, err
	}
	if !r.mayCampaign() {
		return nil, errors.New("not a voter")
	}
	r.startElection(true)
	return &meshv1.TimeoutNowResponse{Term: r.term}, nil
}
