package raft

import (
	"context"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// replicationBandwidth is the slowest link, in bytes per second, for which a
// large AppendEntries message is still given time to arrive.
const replicationBandwidth = 256 << 10

// peer is the leader's view of one other server.
//
// At most one message with entries is under way per peer; whatever is proposed
// meanwhile goes into the next one. That batches by itself under load and keeps
// messages in order. Heartbeats are separate and may overlap with it.
type peer struct {
	id    core.NodeID
	next  uint64 // next index to send
	match uint64 // highest index known to be on the peer's disk

	appending bool
	// paused is set after a failed message. Entries wait until a heartbeat gets
	// through, so an unreachable peer costs only heartbeats.
	paused bool
	// sendingIndex is the index of the snapshot being sent, 0 if there is none.
	sendingIndex uint64
	// sentCommit and ackedCommit track which commit index the peer was told.
	sentCommit  uint64
	ackedCommit uint64

	heartbeats int       // heartbeats without an answer yet
	lastAck    time.Time // send time of the latest message it answered
	ackedRound uint64    // latest read round it confirmed, see read.go

	// leaveBy is set once the peer is removed from the configuration. It still
	// gets entries until it knows of its removal, or until this time.
	leaveBy    time.Time
	leaveIndex uint64
}

// replicateAll sends every peer what it is missing.
func (r *Raft) replicateAll() {
	for _, p := range r.peers {
		r.replicate(p)
	}
}

func (r *Raft) replicate(p *peer) {
	if p.appending || p.sendingIndex != 0 || p.paused {
		return
	}
	prevTerm, ok := r.log.term(p.next - 1)
	if !ok {
		r.sendSnapshot(p)
		return
	}
	// An empty message is worth sending when it brings news of a commit.
	if p.next > r.log.last() && p.sentCommit >= min(r.commit, p.match) {
		return
	}
	entries := r.log.from(p.next, maxBatchEntries, maxBatchBytes)
	p.appending = true
	p.sentCommit = max(p.sentCommit, min(r.commit, p.next-1+uint64(len(entries))))
	r.sendAppend(p, &meshv1.AppendEntriesRequest{
		Term:         r.term,
		LeaderId:     string(r.opts.ID),
		PrevLogIndex: p.next - 1,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: r.commit,
	}, false)
}

// heartbeat sends an empty message that builds on the acknowledged prefix, so
// it never fails the log check and never interferes with replication.
func (r *Raft) heartbeat(p *peer) {
	req := &meshv1.AppendEntriesRequest{Term: r.term, LeaderId: string(r.opts.ID), LeaderCommit: r.commit}
	if term, ok := r.log.term(p.match); ok {
		req.PrevLogIndex, req.PrevLogTerm = p.match, term
	}
	p.heartbeats++
	r.sendAppend(p, req, true)
}

func (r *Raft) sendAppend(p *peer, req *meshv1.AppendEntriesRequest, isHeartbeat bool) {
	size := 0
	for _, e := range req.GetEntries() {
		size += len(e.GetData()) + entryOverhead
	}
	timeout := r.opts.ElectionTimeoutMax + time.Duration(size)*time.Second/replicationBandwidth
	term, round, sentAt := r.term, r.reads.round, time.Now()
	r.rpc(p.id, timeout, func(ctx context.Context, client meshv1.RaftServiceClient) (func(), error) {
		resp, err := client.AppendEntries(ctx, req)
		return func() {
			if isHeartbeat {
				p.heartbeats--
			}
			if r.stepDownIfStale(resp.GetTerm()) || !r.leads(p, term) {
				return
			}
			if resp.GetTerm() != term {
				r.appendFailed(p, isHeartbeat)
				return
			}
			// Even a rejection proves that the peer accepted this leader.
			if sentAt.After(p.lastAck) {
				p.lastAck = sentAt
			}
			p.ackedRound = max(p.ackedRound, round)
			if isHeartbeat {
				p.paused = false
			} else {
				p.appending = false
			}
			r.handleAppendResponse(p, req, resp, isHeartbeat)
		}, err
	}, func() {
		if isHeartbeat {
			p.heartbeats--
		}
		if r.leads(p, term) {
			r.appendFailed(p, isHeartbeat)
		}
	})
}

// leads reports whether this node still leads in term and still tracks p. Late
// answers to an earlier leadership fail this check.
func (r *Raft) leads(p *peer, term uint64) bool {
	return r.role == leader && r.term == term && r.peers[p.id] == p
}

func (r *Raft) appendFailed(p *peer, isHeartbeat bool) {
	if isHeartbeat {
		return
	}
	p.appending = false
	p.paused = true
	p.sentCommit = 0
}

func (r *Raft) handleAppendResponse(p *peer, req *meshv1.AppendEntriesRequest, resp *meshv1.AppendEntriesResponse, isHeartbeat bool) {
	if resp.GetSuccess() {
		// The peer matches up to what this message covered. Its own last index
		// may be higher, but proves nothing about the entries.
		covered := req.GetPrevLogIndex() + uint64(len(req.GetEntries()))
		p.match = max(p.match, covered)
		p.next = max(p.next, p.match+1)
		p.ackedCommit = max(p.ackedCommit, min(req.GetLeaderCommit(), covered))
		return
	}
	if isHeartbeat {
		return
	}
	next := r.nextAfterConflict(req, resp)
	if next <= p.match {
		// The peer rejects what it acknowledged before. It lost its disk; do
		// not spin on it.
		next = p.match + 1
		p.paused = true
	}
	p.next = next
}

// nextAfterConflict skips a whole term per round trip instead of one entry.
func (r *Raft) nextAfterConflict(req *meshv1.AppendEntriesRequest, resp *meshv1.AppendEntriesResponse) uint64 {
	next := resp.GetConflictIndex()
	if term := resp.GetConflictTerm(); term != 0 && term < maxNumber {
		if index, ok := r.log.lastOfTerm(term); ok {
			next = index + 1
		}
	}
	// Always move back, by at least one entry.
	return max(1, min(next, req.GetPrevLogIndex()))
}

// leaderTick runs once per heartbeat interval.
func (r *Raft) leaderTick(now time.Time) {
	// Check-quorum: a leader that cannot reach a majority must not keep
	// answering, and must not refuse votes to a candidate that can.
	if !r.quorum(func(id core.NodeID) bool { return r.recentlyAcked(id, now) }) {
		r.opts.Logger.Warn("raft leader lost contact with the majority", "term", r.term)
		_ = r.stepDown(r.term, "") // A failure is recorded in r.fatal and ends the loop.
		return
	}
	r.expireTransfer(now)
	r.nextHeartbeat = now.Add(r.opts.HeartbeatInterval)
	for _, p := range r.peers {
		if !p.leaveBy.IsZero() && (p.ackedCommit >= p.leaveIndex || now.After(p.leaveBy)) {
			delete(r.peers, p.id)
			continue
		}
		r.heartbeat(p)
	}
}

func (r *Raft) recentlyAcked(id core.NodeID, now time.Time) bool {
	if id == r.opts.ID {
		return true
	}
	p := r.peers[id]
	return p != nil && now.Sub(p.lastAck) < r.opts.ElectionTimeoutMax
}

// advanceLeaderCommit commits the highest index that is on the disks of a
// majority, if it is of the current term. Counting copies of older entries
// would be wrong: a later leader could still replace them (figure 8 of the
// Raft paper).
func (r *Raft) advanceLeaderCommit() {
	var matches []uint64
	for _, s := range r.config().servers {
		switch p := r.peers[s.ID]; {
		case !s.Voter:
		case s.ID == r.opts.ID:
			matches = append(matches, r.persisted)
		case p != nil:
			matches = append(matches, p.match)
		default:
			matches = append(matches, 0)
		}
	}
	if len(matches) == 0 {
		return
	}
	slices.Sort(matches)
	index := matches[(len(matches)-1)/2] // At least a majority has this or more.
	if term, ok := r.log.term(index); !ok || term != r.term || index <= r.commit {
		return
	}
	r.uncommittedBytes -= r.log.bytes(r.commit+1, index)
	r.commit = index
	r.replicateAll()
	r.stepDownIfRemoved()
}

// handleAppendEntries is the follower's side of replication. The request has
// passed validateAppend.
func (r *Raft) handleAppendEntries(req *meshv1.AppendEntriesRequest) (*meshv1.AppendEntriesResponse, error) {
	if req.GetTerm() < r.term {
		return &meshv1.AppendEntriesResponse{Term: r.term, LastLogIndex: r.log.last()}, nil
	}
	if err := r.followLeader(req.GetTerm(), core.NodeID(req.GetLeaderId())); err != nil {
		return nil, err
	}
	resp := &meshv1.AppendEntriesResponse{Term: r.term, LastLogIndex: r.log.last()}
	prev, entries := req.GetPrevLogIndex(), req.GetEntries()
	covered := prev + uint64(len(entries))
	if prev > r.log.last() {
		resp.ConflictIndex = r.log.last() + 1
		return resp, nil
	}
	if term, ok := r.log.term(prev); ok && term != req.GetPrevLogTerm() {
		resp.ConflictTerm = term
		resp.ConflictIndex = r.log.firstOfTerm(term)
		return resp, nil
	}
	// Entries up to the log base are in our snapshot. They are committed, so
	// they cannot differ from the leader's.
	if covered <= r.log.base {
		entries = nil
	} else if prev < r.log.base {
		entries = entries[r.log.base-prev:]
	}
	if err := r.mergeEntries(entries); err != nil {
		return nil, err
	}
	// Only what this message covered is known to match the leader's log.
	r.commit = max(r.commit, min(req.GetLeaderCommit(), covered))
	resp.Success = true
	resp.LastLogIndex = r.log.last()
	return resp, nil
}

// mergeEntries adds the entries this log lacks. It truncates the log only at a
// real conflict: a late, shorter message must not remove newer entries. It
// returns once everything is on disk.
func (r *Raft) mergeEntries(entries []*meshv1.Entry) error {
	for len(entries) > 0 {
		term, ok := r.log.term(entries[0].GetIndex())
		if !ok || term != entries[0].GetTerm() {
			break
		}
		entries = entries[1:]
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].GetIndex()
	if first <= r.commit {
		return invalidf("entry %d of the leader differs from a committed one", first)
	}
	if err := r.store.appendEntries(entries); err != nil {
		return r.fail(err)
	}
	if first <= r.log.last() {
		r.log.truncate(first)
		r.forgetConfigsFrom(first)
		r.failWaiters(first)
	}
	r.log.append(entries...)
	r.persisted = r.log.last()
	for _, entry := range entries {
		if err := r.trackConfig(entry); err != nil {
			return err // Unreachable: validateAppend has decoded it.
		}
	}
	return nil
}
