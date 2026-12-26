package raft

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

func (r *Raft) resetElectionDeadline() {
	spread := r.opts.ElectionTimeoutMax - r.opts.ElectionTimeoutMin
	//nolint:gosec // G404: the jitter only has to differ between nodes.
	r.electionDeadline = time.Now().Add(r.opts.ElectionTimeoutMin + rand.N(spread))
}

// electionTimeout runs when no leader was heard for a randomized time, or when
// an election did not finish in time.
func (r *Raft) electionTimeout() {
	r.role, r.leader = follower, ""
	r.resetElectionDeadline()
	if r.mayCampaign() {
		r.startPreVote()
	}
}

// mayCampaign reports whether this node may start an election: it is a voter.
//
// A voter whose removal is in its log but not known to be committed may too. If
// the leader that wrote the removal is gone, this node can be the only one with
// a log complete enough to win and finish the removal.
func (r *Raft) mayCampaign() bool {
	if r.config().isVoter(r.opts.ID) {
		return true
	}
	return r.config().index > r.commit && len(r.configs) > 1 && r.configs[len(r.configs)-2].isVoter(r.opts.ID)
}

// startPreVote asks whether an election could be won, without touching any
// term. A node that was cut off therefore cannot depose a healthy leader when
// it returns.
func (r *Raft) startPreVote() {
	r.role = preCandidate
	r.votes = map[core.NodeID]bool{r.opts.ID: true}
	r.opts.Logger.Debug("raft pre-vote", "term", r.term)
	if r.quorum(r.hasVoteOf) {
		r.startElection(false)
		return
	}
	r.requestVotes(true, false)
}

// startElection begins a real election in a new term.
func (r *Raft) startElection(isTransfer bool) {
	if r.setTerm(r.term+1, r.opts.ID) != nil {
		return
	}
	r.role, r.leader = candidate, ""
	r.votes = map[core.NodeID]bool{r.opts.ID: true}
	r.resetElectionDeadline()
	r.opts.Logger.Info("raft election started", "term", r.term)
	r.notify("started an election for term %d", r.term)
	if r.quorum(r.hasVoteOf) {
		r.becomeLeader()
		return
	}
	r.requestVotes(false, isTransfer)
}

func (r *Raft) hasVoteOf(id core.NodeID) bool { return r.votes[id] }

func (r *Raft) requestVotes(preVote, isTransfer bool) {
	req := &meshv1.RequestVoteRequest{
		Term:               r.term,
		CandidateId:        string(r.opts.ID),
		LastLogIndex:       r.log.last(),
		LastLogTerm:        r.log.lastTerm(),
		PreVote:            preVote,
		LeadershipTransfer: isTransfer,
	}
	if preVote {
		req.Term++ // The term this node would campaign in.
	}
	term := r.term
	for _, s := range r.config().servers {
		if !s.Voter || s.ID == r.opts.ID {
			continue
		}
		id := s.ID
		r.rpc(id, r.opts.ElectionTimeoutMax, func(ctx context.Context, client meshv1.RaftServiceClient) (func(), error) {
			resp, err := client.RequestVote(ctx, req)
			//nolint:contextcheck // The reaction runs on the event loop after this RPC has ended.
			return func() { r.handleVoteResponse(id, term, preVote, resp) }, err
		}, nil)
	}
}

func (r *Raft) handleVoteResponse(from core.NodeID, term uint64, preVote bool, resp *meshv1.RequestVoteResponse) {
	if r.stepDownIfStale(resp.GetTerm()) || r.term != term || !resp.GetVoteGranted() {
		return
	}
	if (preVote && r.role != preCandidate) || (!preVote && r.role != candidate) {
		return
	}
	r.votes[from] = true
	switch {
	case !r.quorum(r.hasVoteOf):
	case preVote:
		r.startElection(false)
	default:
		r.becomeLeader()
	}
}

// handleRequestVote answers a candidate.
func (r *Raft) handleRequestVote(req *meshv1.RequestVoteRequest) (*meshv1.RequestVoteResponse, error) {
	refuse := func() *meshv1.RequestVoteResponse { return &meshv1.RequestVoteResponse{Term: r.term} }
	from := core.NodeID(req.GetCandidateId())
	// Leader stickiness: while a leader is active, ignore the request, higher
	// term included. This keeps removed and badly connected nodes from
	// deposing it. A leader stops being active for itself by check-quorum.
	if !req.GetLeadershipTransfer() && r.leaderIsActive() {
		return refuse(), nil
	}
	upToDate := req.GetLastLogTerm() > r.log.lastTerm() ||
		(req.GetLastLogTerm() == r.log.lastTerm() && req.GetLastLogIndex() >= r.log.last())
	if req.GetPreVote() {
		return &meshv1.RequestVoteResponse{Term: r.term, VoteGranted: upToDate && req.GetTerm() > r.term}, nil
	}
	if req.GetTerm() < r.term {
		return refuse(), nil
	}
	if req.GetTerm() == r.term {
		if r.vote == from && upToDate {
			return &meshv1.RequestVoteResponse{Term: r.term, VoteGranted: true}, nil // Our first answer was lost.
		}
		if r.vote != "" || r.leader != "" {
			return refuse(), nil
		}
	}
	vote := core.NodeID("")
	if upToDate {
		vote = from
	}
	if req.GetTerm() > r.term {
		if err := r.stepDown(req.GetTerm(), vote); err != nil {
			return nil, err
		}
	} else if vote != "" {
		if err := r.setTerm(r.term, vote); err != nil {
			return nil, err
		}
	}
	if vote == "" {
		return refuse(), nil
	}
	r.role = follower // A pre-candidate that votes for another gives up its own attempt.
	r.resetElectionDeadline()
	return &meshv1.RequestVoteResponse{Term: r.term, VoteGranted: true}, nil
}

func (r *Raft) leaderIsActive() bool {
	return r.role == leader ||
		(r.leader != "" && time.Since(r.lastLeaderSeen) < r.opts.ElectionTimeoutMin)
}

// stepDownIfStale steps down when a peer has a newer term. It reports whether
// it did, or whether raft has failed.
func (r *Raft) stepDownIfStale(term uint64) bool {
	if term <= r.term || term > maxNumber {
		return r.fatal != nil
	}
	_ = r.stepDown(term, "") // A failure is recorded in r.fatal and ends the loop.
	return true
}

// stepDown makes this node a follower without a known leader. A higher term is
// persisted together with the vote cast in it.
func (r *Raft) stepDown(term uint64, vote core.NodeID) error {
	wasLeader := r.role == leader
	if wasLeader {
		// Outside the leader role the log is always fully persisted.
		if err := r.persistLog(); err != nil {
			return err
		}
	}
	if term > r.term {
		if err := r.setTerm(term, vote); err != nil {
			return err
		}
	}
	r.role, r.leader = follower, ""
	r.resetElectionDeadline()
	if wasLeader {
		// The next leader most likely has our recent entries and commits them.
		// Give it time to do so before the waiting callers get "unknown".
		r.waitersDeadline = time.Now().Add(2 * r.opts.ElectionTimeoutMax)
		r.failReads()
		r.endTransfer(nil)
		r.peers = nil
		r.opts.Logger.Info("raft leadership lost", "term", r.term)
		r.notify("stepped down as leader in term %d", r.term)
	}
	return nil
}

// followLeader accepts the sender of a valid AppendEntries or InstallSnapshot
// message as the leader of term, which is at least the current one.
func (r *Raft) followLeader(term uint64, id core.NodeID) error {
	if term > r.term {
		if err := r.stepDown(term, ""); err != nil {
			return err
		}
	}
	if r.role == leader || (r.leader != "" && r.leader != id) {
		return invalidf("%s claims to lead term %d, which %s leads", id, term, r.leader)
	}
	if r.leader != id {
		r.opts.Logger.Info("raft leader found", "leader", id, "term", term)
		r.notify("following %s in term %d", id, term)
	}
	r.role, r.leader = follower, id
	r.lastLeaderSeen = time.Now()
	r.resetElectionDeadline()
	return nil
}

func (r *Raft) becomeLeader() {
	r.role, r.leader = leader, r.opts.ID
	r.peers = map[core.NodeID]*peer{}
	r.reads = readState{}
	r.uncommittedBytes = r.log.bytes(r.commit+1, r.log.last())
	r.nextHeartbeat = time.Now().Add(r.opts.HeartbeatInterval)
	// Entries of earlier terms cannot be committed by counting copies. The
	// no-op is an entry of this term, and committing it commits them too.
	r.termStart = r.appendLocal(&meshv1.Entry{Type: meshv1.EntryType_ENTRY_TYPE_NOOP})
	r.syncPeers()
	r.opts.Logger.Info("raft became leader", "term", r.term)
	r.notify("became leader for term %d", r.term)
}

// appendLocal adds an entry of the current term to the leader's log. The flush
// at the end of the loop's turn replicates and persists it.
func (r *Raft) appendLocal(entry *meshv1.Entry) uint64 {
	entry.Index, entry.Term = r.log.last()+1, r.term
	r.log.append(entry)
	r.uncommittedBytes += len(entry.GetData()) + entryOverhead
	return entry.Index
}
