package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	grpcpeer "google.golang.org/grpc/peer"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// errNotSent means a forwarded command never left this node.
var errNotSent = fmt.Errorf("command was not sent to the leader: %w", errNotRun)

// Propose implements core.Consensus. It waits for a leader and retries only as
// long as the command certainly did not enter any log, so one call never
// commits a command twice. Commands over 8 MB wrap core.ErrInvalid.
//
// The outcome is exact: ErrNoLeader is returned only on that certainty. A
// leader that loses its majority is noticed after an election timeout; its
// callers get ErrCommitUnknown two more election timeouts later at most.
func (r *Raft) Propose(ctx context.Context, cmd []byte) ([]byte, error) {
	if len(cmd) > maxCommandSize {
		return nil, fmt.Errorf("propose: %w: command of %d bytes is over the limit of %d", core.ErrInvalid, len(cmd), maxCommandSize)
	}
	// The log keeps the command even if the caller gives up waiting.
	cmd = bytes.Clone(cmd)
	backoff := newBackoff()
	for {
		target, err := r.waitForLeader(ctx)
		if err != nil {
			return nil, fmt.Errorf("propose: %w: %w", core.ErrNoLeader, err)
		}
		var result []byte
		if target == r.opts.ID {
			result, err = r.proposeLocal(ctx, cmd)
		} else {
			result, err = r.proposeRemote(ctx, target, cmd)
		}
		switch {
		case err == nil:
			return result, nil
		case errors.Is(err, core.ErrCommitUnknown):
			return nil, fmt.Errorf("propose: %w", err)
		case !notCommitted(err):
			return nil, fmt.Errorf("propose: %w: %w", core.ErrCommitUnknown, err)
		case errors.Is(err, errStopped):
			return nil, fmt.Errorf("propose: %w: %w", core.ErrNoLeader, err)
		}
		if waitErr := backoff.wait(ctx); waitErr != nil {
			return nil, fmt.Errorf("propose: %w: %w: %w", core.ErrNoLeader, waitErr, err)
		}
	}
}

func (r *Raft) waitForLeader(ctx context.Context) (core.NodeID, error) {
	var found core.NodeID
	err := r.waitFor(ctx, func(leader core.NodeID, _ uint64) bool {
		found = leader
		return leader != ""
	})
	return found, err
}

// proposeLocal commits cmd if this node is the leader.
func (r *Raft) proposeLocal(ctx context.Context, cmd []byte) ([]byte, error) {
	done := make(chan outcome, 1)
	err := r.do(ctx, func() error {
		if r.role != leader {
			return core.ErrNotLeader
		}
		if r.transfer != nil || r.uncommittedBytes > maxUncommittedBytes {
			return errBusy
		}
		index := r.appendLocal(&meshv1.Entry{Type: meshv1.EntryType_ENTRY_TYPE_COMMAND, Data: cmd})
		r.waiters[index] = append(r.waiters[index], done)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return r.await(ctx, done)
}

// await waits for the outcome of an entry that is in the leader's log.
func (r *Raft) await(ctx context.Context, done <-chan outcome) ([]byte, error) {
	var cause error
	select {
	case out := <-done:
		return out.result, out.err
	case <-ctx.Done():
		cause = ctx.Err()
	case <-r.stopped:
		cause = errors.New("raft is stopped")
	}
	select {
	case out := <-done: // Both were ready.
		return out.result, out.err
	default:
		return nil, fmt.Errorf("%w: %w", core.ErrCommitUnknown, cause)
	}
}

// proposeRemote forwards cmd to the leader once. An error that satisfies
// notCommitted proves that the command did not enter the leader's log; any
// other error is ambiguous.
func (r *Raft) proposeRemote(ctx context.Context, target core.NodeID, cmd []byte) ([]byte, error) {
	conn, err := r.opts.Peers.Conn(target)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNotSent, err)
	}
	ctx, release := r.untilLeaderLost(ctx, target)
	defer release()
	var remote grpcpeer.Peer
	resp, err := meshv1.NewRaftServiceClient(conn).Propose(ctx, &meshv1.ProposeRequest{Command: cmd}, grpc.Peer(&remote))
	if err != nil {
		// gRPC fills in the peer as soon as a call gets a connection. Without
		// one, nothing was sent. Only gRPC's own type is known to do so.
		_, isGRPC := conn.(*grpc.ClientConn)
		if errors.Is(err, core.ErrNotSent) || (isGRPC && remote.Addr == nil) {
			return nil, fmt.Errorf("%w: %w", errNotSent, err)
		}
		return nil, err
	}
	switch resp.GetStatus() {
	case meshv1.ProposeStatus_PROPOSE_STATUS_COMMITTED:
		return resp.GetResult(), nil
	case meshv1.ProposeStatus_PROPOSE_STATUS_NOT_LEADER:
		return nil, core.ErrNotLeader
	default:
		return nil, core.ErrCommitUnknown
	}
}

// untilLeaderLost derives a context that ends when target has not been this
// node's leader for a while. A forwarded call would otherwise hang until its
// deadline if the leader's machine disappeared. The delay lets a leader that
// merely stepped down still report the outcome.
func (r *Raft) untilLeaderLost(ctx context.Context, target core.NodeID) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		if r.waitFor(ctx, func(leader core.NodeID, _ uint64) bool { return leader != target }) != nil {
			return
		}
		grace := time.NewTimer(3 * r.opts.ElectionTimeoutMax)
		defer grace.Stop()
		select {
		case <-grace.C:
			cancel()
		case <-ctx.Done():
		}
	})
	return ctx, func() {
		cancel()
		wg.Wait()
	}
}

// Barrier implements core.Consensus. It keeps trying until ctx ends, because
// asking again is harmless.
func (r *Raft) Barrier(ctx context.Context) error {
	backoff := newBackoff()
	for {
		target, err := r.waitForLeader(ctx)
		if err != nil {
			return fmt.Errorf("barrier: %w: %w", core.ErrNoLeader, err)
		}
		index, err := r.readIndex(ctx, target)
		if err == nil {
			err = r.waitFor(ctx, func(_ core.NodeID, applied uint64) bool { return applied >= index })
			if err != nil {
				return fmt.Errorf("barrier: wait for entry %d: %w", index, err)
			}
			return nil
		}
		if waitErr := backoff.wait(ctx); waitErr != nil {
			return fmt.Errorf("barrier: %w: %w: %w", core.ErrNoLeader, waitErr, err)
		}
	}
}

func (r *Raft) readIndex(ctx context.Context, target core.NodeID) (uint64, error) {
	// A leader that is gone must not use up the caller's whole deadline.
	ctx, cancel := context.WithTimeout(ctx, 2*r.opts.ElectionTimeoutMax)
	defer cancel()
	if target == r.opts.ID {
		return r.readIndexLocal(ctx)
	}
	conn, err := r.opts.Peers.Conn(target)
	if err != nil {
		return 0, err
	}
	resp, err := meshv1.NewRaftServiceClient(conn).ReadIndex(ctx, &meshv1.ReadIndexRequest{})
	return resp.GetIndex(), err
}

func (r *Raft) readIndexLocal(ctx context.Context) (uint64, error) {
	result := make(chan readResult, 1)
	if err := r.do(ctx, func() error { return r.requestRead(result) }); err != nil {
		return 0, err
	}
	select {
	case res := <-result:
		return res.index, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-r.stopped:
		return 0, errStopped
	}
}

// backoff waits a little longer after every failed attempt.
type backoff struct{ delay time.Duration }

func newBackoff() *backoff { return &backoff{delay: 5 * time.Millisecond} }

func (b *backoff) wait(ctx context.Context) error {
	timer := time.NewTimer(b.delay/2 + rand.N(b.delay)) //nolint:gosec // G404: jitter needs no secure randomness.
	defer timer.Stop()
	b.delay = min(2*b.delay, 100*time.Millisecond)
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
