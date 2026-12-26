package raft

import (
	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// maxHeartbeats is the number of unanswered heartbeats to a peer up to which
// reads send it another one.
const maxHeartbeats = 32

// readState implements ReadIndex: the leader notes its commit index and then
// proves, with one round of messages, that it was still the leader after the
// request arrived. Anything committed anywhere before the request is covered.
//
// One round runs at a time. Requests that arrive meanwhile share the next one.
type readState struct {
	round   uint64
	index   uint64
	active  []chan<- readResult
	waiting []chan<- readResult
}

type readResult struct {
	index uint64
	err   error
}

// requestRead registers a ReadIndex request. The channel must be buffered.
func (r *Raft) requestRead(result chan<- readResult) error {
	if r.role != leader {
		return core.ErrNotLeader
	}
	r.reads.waiting = append(r.reads.waiting, result)
	return nil
}

func (r *Raft) advanceReads() {
	reads := &r.reads
	if len(reads.active) > 0 && r.quorum(r.confirmedRound) {
		r.finishReads()
	}
	// Before its first commit, a new leader does not know what is committed.
	if len(reads.active) > 0 || len(reads.waiting) == 0 || r.commit < r.termStart {
		return
	}
	reads.round++
	reads.index = r.commit
	reads.active, reads.waiting = reads.waiting, nil
	if r.quorum(r.confirmedRound) {
		r.finishReads()
		return
	}
	// If one of these is lost, the regular heartbeats complete the round. They
	// also do so for a peer that has stopped answering; frequent reads must not
	// pile up calls to it.
	for _, s := range r.config().servers {
		if p := r.peers[s.ID]; p != nil && s.Voter && p.heartbeats < maxHeartbeats {
			r.heartbeat(p)
		}
	}
}

func (r *Raft) confirmedRound(id core.NodeID) bool {
	if id == r.opts.ID {
		return true
	}
	p := r.peers[id]
	return p != nil && p.ackedRound >= r.reads.round
}

func (r *Raft) finishReads() {
	for _, ch := range r.reads.active {
		answer(r, ch, readResult{index: r.reads.index})
	}
	r.reads.active = nil
}

func (r *Raft) failReads() {
	for _, ch := range append(r.reads.active, r.reads.waiting...) {
		answer(r, ch, readResult{err: core.ErrNotLeader})
	}
	r.reads.active, r.reads.waiting = nil, nil
}
