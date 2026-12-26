package raft

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// view is the copy of the loop's state that other goroutines may read. The
// loop publishes to it at the end of every turn.
type view struct {
	mu     sync.Mutex
	status core.RaftStatus
	// changed is closed at the next change of leader, term or applied index. It
	// is nil while nobody waits.
	changed chan struct{}
}

func (r *Raft) publish() {
	servers := r.config().servers
	v := &r.view
	v.mu.Lock()
	defer v.mu.Unlock()
	old := v.status
	v.status = core.RaftStatus{
		ID:           r.opts.ID,
		Role:         r.publicRole(),
		Term:         r.term,
		LeaderID:     r.leader,
		CommitIndex:  r.commit,
		AppliedIndex: r.applied,
		LastIndex:    r.log.last(),
		SnapshotIdx:  r.snapshot.GetLastIncludedIndex(),
		Servers:      servers,
		MatchIndex:   old.MatchIndex,
	}
	if r.role == leader {
		if v.status.MatchIndex == nil {
			v.status.MatchIndex = map[core.NodeID]uint64{}
		}
		clear(v.status.MatchIndex)
		for _, s := range servers {
			if p := r.peers[s.ID]; p != nil {
				v.status.MatchIndex[s.ID] = p.match
			} else if s.ID == r.opts.ID {
				v.status.MatchIndex[s.ID] = r.persisted
			}
		}
	} else {
		v.status.MatchIndex = nil
	}
	if v.changed != nil && (old.LeaderID != r.leader || old.Term != r.term || old.AppliedIndex != r.applied) {
		close(v.changed)
		v.changed = nil
	}
}

func (r *Raft) publicRole() core.RaftRole {
	switch {
	case r.role == leader:
		return core.RoleLeader
	case r.role == candidate || r.role == preCandidate:
		return core.RoleCandidate
	case !r.config().isVoter(r.opts.ID):
		return core.RoleNonvoter
	default:
		return core.RoleFollower
	}
}

// Status implements core.Consensus.
func (r *Raft) Status() core.RaftStatus {
	r.view.mu.Lock()
	defer r.view.mu.Unlock()
	st := r.view.status
	st.Servers = slices.Clone(st.Servers)
	st.MatchIndex = maps.Clone(st.MatchIndex)
	return st
}

// currentLeader returns the leader this node knows, or "".
func (r *Raft) currentLeader() core.NodeID {
	r.view.mu.Lock()
	defer r.view.mu.Unlock()
	return r.view.status.LeaderID
}

// waitFor blocks until cond holds for the published leader and applied index.
func (r *Raft) waitFor(ctx context.Context, cond func(leader core.NodeID, applied uint64) bool) error {
	for {
		r.view.mu.Lock()
		if cond(r.view.status.LeaderID, r.view.status.AppliedIndex) {
			r.view.mu.Unlock()
			return nil
		}
		if r.view.changed == nil {
			r.view.changed = make(chan struct{})
		}
		changed := r.view.changed
		r.view.mu.Unlock()
		select {
		case <-changed:
		case <-r.stopped:
			return errStopped
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
