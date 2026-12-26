package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	// snapshotStallTimeouts is how many election timeouts a snapshot transfer
	// may go without progress. There is no limit on its total time.
	snapshotStallTimeouts = 10
	snapshotMaxDuration   = 24 * time.Hour
	// maxRetainedFactor bounds the log kept for followers that lag, in
	// multiples of the snapshot threshold.
	maxRetainedFactor = 8
)

func (r *Raft) wantsSnapshot() bool {
	if r.snapshotting || r.applied <= r.snapshotAttempt {
		return false
	}
	return r.applied-r.snapshotAttempt >= r.opts.SnapshotThreshold || r.appliedByteCount >= snapshotBytes
}

// startSnapshot captures the state on the applier, which is quick, and writes
// it to storage on a goroutine of its own, while applying goes on.
func (r *Raft) startSnapshot() {
	index := r.applied
	r.snapshotting = true
	r.snapshotAttempt, r.appliedByteCount = index, 0
	r.applierBusy = true
	r.applyTasks <- func() {
		state := r.opts.StateMachine.Snapshot()
		r.wg.Go(func() {
			w, err := r.writeSnapshot(state)
			r.post(func() { r.finishSnapshot(index, w, err) })
		})
		r.post(func() { r.applierBusy = false })
	}
}

func (r *Raft) writeSnapshot(state io.WriterTo) (*snapshotWriter, error) {
	w, err := r.store.newSnapshot()
	if err != nil {
		return nil, err
	}
	if _, err := state.WriteTo(w); err != nil {
		return w, fmt.Errorf("write snapshot: %w", err)
	}
	return w, w.finish()
}

// finishSnapshot makes a written snapshot current and compacts the log.
func (r *Raft) finishSnapshot(index uint64, w *snapshotWriter, err error) {
	r.snapshotting = false
	if w != nil {
		defer r.releaseSnapshot(w.id)
	}
	if err != nil {
		// Nothing is lost: the log still has everything. Try again later.
		r.opts.Logger.Warn("raft snapshot failed", "index", index, "err", err)
		return
	}
	term, ok := r.log.term(index)
	if !ok || index <= r.snapshot.GetLastIncludedIndex() {
		return // A snapshot from the leader has overtaken this one.
	}
	config := r.configAt(index)
	meta := &meshv1.SnapshotMeta{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Configuration:     encodeServers(config.servers),
		Size:              w.size,
		Sha256:            w.hash.Sum(nil),
	}
	base := r.compactionPoint(index)
	baseTerm, _ := r.log.term(base)
	if err := r.store.commitSnapshot(w.id, meta, base, baseTerm, false); err != nil {
		_ = r.fail(err) // The loop ends on r.fatal.
		return
	}
	r.snapshotID, r.snapshot = w.id, meta
	r.log.compact(base)
	r.configs = append([]configuration{config},
		slices.DeleteFunc(r.configs, func(c configuration) bool { return c.index <= index })...)
	r.opts.Logger.Info("raft snapshot taken", "index", index, "bytes", w.size, "log_base", base)
}

// compactionPoint returns the last index to drop from the log after a snapshot
// at index. It keeps one threshold's worth of entries, and more for followers
// that are working on them, so that catching up does not need yet another
// snapshot.
func (r *Raft) compactionPoint(index uint64) uint64 {
	base := index - min(index, r.opts.SnapshotThreshold)
	oldest := index - min(index, maxRetainedFactor*r.opts.SnapshotThreshold)
	budget := snapshotBytes
	now := time.Now()
	for id, p := range r.peers {
		switch {
		case p.sendingIndex != 0:
			base, oldest = min(base, p.sendingIndex), min(oldest, p.sendingIndex)
			budget = 4 * snapshotBytes
		case p.match != 0 && r.recentlyAcked(id, now):
			base = min(base, p.match)
		}
	}
	base = max(base, oldest, r.log.base)
	size := r.log.bytes(base+1, index)
	for size > budget && base < index {
		base++
		size -= r.log.bytes(base, base)
	}
	return base
}

// releaseSnapshot drops the loop's or a transfer's hold on a snapshot. Deleting
// old ones takes disk time, so it does not run on the event loop.
func (r *Raft) releaseSnapshot(id uint64) {
	r.wg.Go(func() {
		if err := r.store.unpin(id); err != nil {
			r.opts.Logger.Warn("raft snapshot cleanup failed", "err", err)
		}
	})
}

// sendSnapshot streams the current snapshot to a peer whose next entry has
// been compacted away. Heartbeats go on meanwhile.
func (r *Raft) sendSnapshot(p *peer) {
	id, meta, term := r.snapshotID, r.snapshot, r.term
	index := meta.GetLastIncludedIndex()
	p.sendingIndex = index
	r.store.pin(id)
	r.opts.Logger.Info("raft snapshot transfer started", "peer", p.id, "index", index, "bytes", meta.GetSize())
	r.rpc(p.id, snapshotMaxDuration, func(ctx context.Context, client meshv1.RaftServiceClient) (func(), error) {
		resp, err := r.streamSnapshot(ctx, client, term, id, meta)
		return func() {
			r.releaseSnapshot(id)
			if r.stepDownIfStale(resp.GetTerm()) || !r.leads(p, term) {
				return
			}
			p.sendingIndex = 0
			if resp.GetTerm() != term {
				p.paused = true
				return
			}
			p.match = max(p.match, index)
			p.ackedCommit = max(p.ackedCommit, index)
			p.next = p.match + 1
		}, err
	}, func() {
		r.releaseSnapshot(id)
		if r.leads(p, term) {
			p.sendingIndex = 0
			p.paused = true
		}
	})
}

func (r *Raft) streamSnapshot(ctx context.Context, client meshv1.RaftServiceClient, term, id uint64, meta *meshv1.SnapshotMeta) (*meshv1.InstallSnapshotResponse, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stallTimeout := snapshotStallTimeouts * r.opts.ElectionTimeoutMax
	stalled := time.AfterFunc(stallTimeout, cancel)
	defer stalled.Stop()

	stream, err := client.InstallSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	msg := &meshv1.InstallSnapshotRequest{Term: term, LeaderId: string(r.opts.ID), Meta: meta}
	reader := r.store.openSnapshot(id, meta)
	for {
		if err := stream.Send(msg); errors.Is(err, io.EOF) {
			break // The peer has answered early; the answer says why.
		} else if err != nil {
			return nil, err
		}
		stalled.Reset(stallTimeout)
		chunk, err := reader.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			r.opts.Logger.Error("raft snapshot is unreadable", "index", meta.GetLastIncludedIndex(), "err", err)
			return nil, err
		}
		msg = &meshv1.InstallSnapshotRequest{Term: term, LeaderId: string(r.opts.ID), Chunk: chunk}
	}
	return stream.CloseAndRecv()
}

// receiveSnapshot is the follower's side of a transfer. It runs on the RPC's
// goroutine and enters the event loop only to check the term and to install.
func (r *Raft) receiveSnapshot(ctx context.Context, first *meshv1.InstallSnapshotRequest, recv func() (*meshv1.InstallSnapshotRequest, error)) (uint64, error) {
	meta := first.GetMeta()
	servers, err := validateSnapshot(r.opts.ID, first)
	if err != nil {
		return 0, err
	}
	var term uint64
	needed := false
	err = r.do(ctx, func() error {
		var err error
		term, needed, err = r.acceptSnapshot(first)
		return err
	})
	if err != nil || !needed {
		return term, err
	}
	w, err := r.store.newSnapshot()
	if err != nil {
		return 0, err
	}
	if err := receiveChunks(w, first, recv); err != nil {
		return 0, errors.Join(err, r.store.unpin(w.id))
	}
	err = r.do(ctx, func() error {
		defer r.releaseSnapshot(w.id)
		var err error
		term, err = r.installSnapshot(first, servers, w.id)
		return err
	})
	if errors.Is(err, errNotRun) {
		return 0, errors.Join(err, r.store.unpin(w.id))
	}
	if err != nil {
		return 0, err
	}
	r.opts.Logger.Info("raft snapshot installed", "index", meta.GetLastIncludedIndex(), "bytes", w.size)
	return term, nil
}

func receiveChunks(w *snapshotWriter, first *meshv1.InstallSnapshotRequest, recv func() (*meshv1.InstallSnapshotRequest, error)) error {
	want := first.GetMeta()
	received := uint64(0)
	for msg := first; ; {
		received += uint64(len(msg.GetChunk()))
		if received > want.GetSize() {
			return invalidf("snapshot is larger than announced")
		}
		if _, err := w.Write(msg.GetChunk()); err != nil {
			return err
		}
		next, err := recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		msg = next
	}
	if err := w.finish(); err != nil {
		return err
	}
	if w.size != want.GetSize() || !bytes.Equal(w.hash.Sum(nil), want.GetSha256()) {
		return invalidf("%w", errSnapshotCorrupt)
	}
	return nil
}

// acceptSnapshot checks the sender's term and reports whether the snapshot has
// anything this node lacks.
func (r *Raft) acceptSnapshot(req *meshv1.InstallSnapshotRequest) (term uint64, needed bool, err error) {
	if req.GetTerm() < r.term {
		return r.term, false, nil
	}
	if err := r.followLeader(req.GetTerm(), core.NodeID(req.GetLeaderId())); err != nil {
		return 0, false, err
	}
	index := req.GetMeta().GetLastIncludedIndex()
	if index <= r.commit {
		return r.term, false, nil
	}
	if have, ok := r.log.term(index); ok && have == req.GetMeta().GetLastIncludedTerm() {
		// The log already matches up to here, and a snapshot holds only
		// committed entries.
		r.commit = index
		return r.term, false, nil
	}
	return r.term, true, nil
}

// installSnapshot replaces the log and the state by a complete, verified
// snapshot. The storage does so in one transaction.
func (r *Raft) installSnapshot(req *meshv1.InstallSnapshotRequest, servers []core.RaftServer, id uint64) (uint64, error) {
	// Terms and logs may have changed during the transfer.
	term, needed, err := r.acceptSnapshot(req)
	if err != nil || !needed {
		return term, err
	}
	meta := req.GetMeta()
	index := meta.GetLastIncludedIndex()
	if err := r.store.commitSnapshot(id, meta, index, meta.GetLastIncludedTerm(), true); err != nil {
		return 0, r.fail(err)
	}
	r.snapshotID, r.snapshot = id, meta
	r.log.reset(index, meta.GetLastIncludedTerm())
	r.persisted = index
	r.configs = []configuration{{index: index, servers: servers}}
	r.commit, r.handed = index, index
	r.snapshotAttempt, r.appliedByteCount = index, 0
	r.restorePending = true
	r.failWaiters(0)
	r.notify("received a snapshot up to entry %d", index)
	return r.term, nil
}
