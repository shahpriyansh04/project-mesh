package raft

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// single drives one node, a voter among a, b and c, with handmade messages.
// No other node exists, so every answer is the node's own decision.
func single(t *testing.T, fn func(t *testing.T, c *cluster, s meshv1.RaftServiceServer)) {
	inBubble(t, func(t *testing.T, c *cluster) {
		c.start("a", false)
		s := c.net.node("a")
		config, err := configEntry([]core.RaftServer{{ID: "a", Voter: true}, {ID: "b", Voter: true}, {ID: "c", Voter: true}})
		if err != nil {
			t.Fatal(err)
		}
		config.Index, config.Term = 1, 1
		mustAppend(t, s, appendMsg("b", 1, 0, 0, 1, config), true)
		fn(t, c, s)
	})
}

func appendMsg(leader string, term, prev, prevTerm, commit uint64, entries ...*meshv1.Entry) *meshv1.AppendEntriesRequest {
	return &meshv1.AppendEntriesRequest{
		Term: term, LeaderId: leader, PrevLogIndex: prev, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: entries,
	}
}

func cmdEntry(index, term uint64, value string) *meshv1.Entry {
	return &meshv1.Entry{Index: index, Term: term, Type: meshv1.EntryType_ENTRY_TYPE_COMMAND, Data: put("k", value).encode()}
}

func mustAppend(t *testing.T, s meshv1.RaftServiceServer, req *meshv1.AppendEntriesRequest, success bool) *meshv1.AppendEntriesResponse {
	t.Helper()
	resp, err := s.AppendEntries(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetSuccess() != success {
		t.Fatalf("AppendEntries success = %v, want %v: %v", resp.GetSuccess(), success, resp)
	}
	return resp
}

func vote(t *testing.T, s meshv1.RaftServiceServer, req *meshv1.RequestVoteRequest) *meshv1.RequestVoteResponse {
	t.Helper()
	resp, err := s.RequestVote(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestVoteRules(t *testing.T) {
	good := meshv1.RequestVoteRequest{Term: 9, CandidateId: "c", LastLogIndex: 3, LastLogTerm: 2, LeadershipTransfer: true}
	tests := []struct {
		name  string
		edit  func(*meshv1.RequestVoteRequest)
		grant bool
	}{
		{"equal log", func(*meshv1.RequestVoteRequest) {}, true},
		{"higher last term, shorter log", func(r *meshv1.RequestVoteRequest) { r.LastLogIndex, r.LastLogTerm = 1, 3 }, true},
		{"shorter log", func(r *meshv1.RequestVoteRequest) { r.LastLogIndex = 2 }, false},
		{"longer log, lower last term", func(r *meshv1.RequestVoteRequest) { r.LastLogIndex, r.LastLogTerm = 9, 1 }, false},
		{"old term", func(r *meshv1.RequestVoteRequest) { r.Term, r.LastLogTerm = 1, 1 }, false},
		{"active leader", func(r *meshv1.RequestVoteRequest) { r.LeadershipTransfer = false }, false},
		{"pre-vote with an active leader", func(r *meshv1.RequestVoteRequest) { r.LeadershipTransfer, r.PreVote = false, true }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			single(t, func(t *testing.T, _ *cluster, s meshv1.RaftServiceServer) {
				mustAppend(t, s, appendMsg("b", 2, 1, 1, 1, cmdEntry(2, 1, "x"), cmdEntry(3, 2, "y")), true)
				req := &meshv1.RequestVoteRequest{
					Term: good.Term, CandidateId: good.CandidateId, LastLogIndex: good.LastLogIndex,
					LastLogTerm: good.LastLogTerm, LeadershipTransfer: true,
				}
				tt.edit(req)
				if got := vote(t, s, req).GetVoteGranted(); got != tt.grant {
					t.Errorf("granted = %v, want %v", got, tt.grant)
				}
			})
		})
	}
}

func TestVoteSurvivesCrash(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		ask := func(candidate string) bool {
			return vote(t, c.net.node("a"), &meshv1.RequestVoteRequest{
				Term: 5, CandidateId: candidate, LastLogIndex: 1, LastLogTerm: 1, LeadershipTransfer: true,
			}).GetVoteGranted()
		}
		if !ask("b") {
			t.Fatal("vote refused")
		}
		c.crash("a")
		c.start("a", false)
		if ask("c") {
			t.Error("voted twice in one term")
		}
		if !ask("b") {
			t.Error("the repeated request of the chosen candidate was refused")
		}
	})
}

func TestStaleAppendDoesNotTruncate(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		first := appendMsg("b", 1, 1, 1, 1, cmdEntry(2, 1, "x"))
		mustAppend(t, s, appendMsg("b", 1, 1, 1, 1, first.Entries[0], cmdEntry(3, 1, "y"), cmdEntry(4, 1, "z")), true)
		mustAppend(t, s, first, true) // Delivered late.
		if last := c.nodes["a"].raft.Status().LastIndex; last != 4 {
			t.Errorf("last index is %d after a delayed message", last)
		}
	})
}

func TestCommitIsBoundedByMessage(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		mustAppend(t, s, appendMsg("b", 1, 1, 1, 1, cmdEntry(2, 1, "x"), cmdEntry(3, 1, "unconfirmed")), true)
		// The new leader has committed entry 3 of its own log. This message
		// proves agreement up to 2 only.
		mustAppend(t, s, appendMsg("c", 2, 2, 1, 3), true)
		if commit := c.nodes["a"].raft.Status().CommitIndex; commit != 2 {
			t.Errorf("commit index is %d, want 2", commit)
		}
	})
}

func TestConflictIsReportedByTerm(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		mustAppend(t, s, appendMsg("b", 3, 1, 1, 1, cmdEntry(2, 2, "x"), cmdEntry(3, 2, "x"), cmdEntry(4, 2, "x")), true)
		resp := mustAppend(t, s, appendMsg("c", 4, 4, 3, 1), false)
		if resp.GetConflictTerm() != 2 || resp.GetConflictIndex() != 2 {
			t.Errorf("conflict at %d of term %d", resp.GetConflictIndex(), resp.GetConflictTerm())
		}
		resp = mustAppend(t, s, appendMsg("c", 4, 9, 4, 1), false)
		if resp.GetConflictTerm() != 0 || resp.GetConflictIndex() != 5 {
			t.Errorf("gap at %d of term %d", resp.GetConflictIndex(), resp.GetConflictTerm())
		}
		mustAppend(t, s, appendMsg("c", 4, 1, 1, 2, cmdEntry(2, 3, "new")), true)
		if last := c.nodes["a"].raft.Status().LastIndex; last != 2 {
			t.Errorf("last index is %d after a conflict at 2", last)
		}
	})
}

func TestCommittedEntriesAreNeverReplaced(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		mustAppend(t, s, appendMsg("b", 1, 1, 1, 2, cmdEntry(2, 1, "x")), true)
		if _, err := s.AppendEntries(context.Background(), appendMsg("c", 2, 1, 1, 2, cmdEntry(2, 2, "y"))); err == nil {
			t.Error("a committed entry was replaced")
		}
	})
}

// TestOldTermIsNotCommittedByCounting is figure 8 of the Raft paper: a leader
// must not commit an entry of an earlier term because a majority has it.
func TestOldTermIsNotCommittedByCounting(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		mustAppend(t, s, appendMsg("b", 1, 1, 1, 1, cmdEntry(2, 1, "old")), true)
		r := c.nodes["a"].raft
		inspect(t, r, func() {
			if r.startElection(false); r.role != candidate {
				t.Fatalf("role is %d", r.role)
			}
			r.becomeLeader()
			p := r.peers["b"]
			p.match = 2 // A majority has the old entry, but not the no-op.
			r.advanceLeaderCommit()
			if r.commit != 1 {
				t.Errorf("commit index is %d", r.commit)
			}
			p.match = r.log.last()
			if err := r.persistLog(); err != nil {
				t.Error(err)
			}
			r.advanceLeaderCommit()
			if r.commit != r.log.last() {
				t.Errorf("commit index is %d of %d", r.commit, r.log.last())
			}
		})
	})
}

// TestOneConfigurationChangeAtATime checks both conditions for a change: an
// entry of the current term and the previous change are committed.
func TestOneConfigurationChangeAtATime(t *testing.T) {
	single(t, func(t *testing.T, c *cluster, _ meshv1.RaftServiceServer) {
		r := c.nodes["a"].raft
		add := func(id core.NodeID) error {
			return r.changeConfig(func(servers []core.RaftServer) ([]core.RaftServer, error) {
				return append(servers, core.RaftServer{ID: id}), nil
			}, make(chan outcome, 1))
		}
		commit := func() {
			r.peers["b"].match = r.log.last()
			if err := r.persistLog(); err != nil {
				t.Error(err)
			}
			r.advanceLeaderCommit()
		}
		inspect(t, r, func() {
			r.startElection(false)
			r.becomeLeader()
			if err := add("d"); !errors.Is(err, errBusy) {
				t.Errorf("change before the first commit of the term: %v", err)
			}
			commit()
			if err := add("d"); err != nil {
				t.Errorf("first change: %v", err)
			}
			if err := add("e"); !errors.Is(err, errBusy) {
				t.Errorf("change while another is not committed: %v", err)
			}
			commit()
			if err := add("e"); err != nil {
				t.Errorf("second change: %v", err)
			}
		})
	})
}

func inspect(t *testing.T, r *Raft, fn func()) {
	t.Helper()
	if err := r.do(context.Background(), func() error { fn(); return nil }); err != nil {
		t.Fatal(err)
	}
}

// fakeRecv is an InstallSnapshot stream with fixed messages.
type fakeRecv struct {
	grpc.ServerStream
	msgs []*meshv1.InstallSnapshotRequest
	term uint64
}

func (f *fakeRecv) Context() context.Context { return context.Background() }
func (f *fakeRecv) Recv() (*meshv1.InstallSnapshotRequest, error) {
	if len(f.msgs) == 0 {
		return nil, errors.New("stream broke")
	}
	msg := f.msgs[0]
	f.msgs = f.msgs[1:]
	return msg, nil
}

func (f *fakeRecv) SendAndClose(r *meshv1.InstallSnapshotResponse) error {
	f.term = r.GetTerm()
	return nil
}

func TestMalformedMessages(t *testing.T) {
	big := uint64(math.MaxUint64)
	config := &meshv1.Entry{Index: 2, Term: 1, Type: meshv1.EntryType_ENTRY_TYPE_CONFIG, Data: []byte{0xff, 0x01}}
	emptyConfig := &meshv1.Entry{Index: 2, Term: 1, Type: meshv1.EntryType_ENTRY_TYPE_CONFIG}
	appends := map[string]*meshv1.AppendEntriesRequest{
		"nil":             nil,
		"empty":           {},
		"own ID":          appendMsg("a", 1, 1, 1, 1),
		"huge term":       appendMsg("b", big, 1, 1, 1),
		"huge index":      appendMsg("b", 1, big, 1, 1, cmdEntry(0, 1, "x")),
		"nil entry":       appendMsg("b", 1, 1, 1, 1, nil),
		"gap":             appendMsg("b", 1, 1, 1, 1, cmdEntry(3, 1, "x")),
		"falling terms":   appendMsg("b", 3, 1, 2, 1, cmdEntry(2, 1, "x")),
		"future term":     appendMsg("b", 1, 1, 1, 1, cmdEntry(2, 2, "x")),
		"unknown type":    appendMsg("b", 1, 1, 1, 1, &meshv1.Entry{Index: 2, Term: 1}),
		"bad config":      appendMsg("b", 1, 1, 1, 1, config),
		"empty config":    appendMsg("b", 1, 1, 1, 1, emptyConfig),
		"two leaders":     appendMsg("c", 1, 1, 1, 1),
		"term 0 previous": appendMsg("b", 1, 1, 0, 1),
	}
	goodMeta := func() *meshv1.SnapshotMeta {
		return &meshv1.SnapshotMeta{
			LastIncludedIndex: 10, LastIncludedTerm: 1, Size: 3, Sha256: make([]byte, sha256.Size),
			Configuration: encodeServers([]core.RaftServer{{ID: "a", Voter: true}}),
		}
	}
	noServers, hugeIndex := goodMeta(), goodMeta()
	noServers.Configuration = nil
	hugeIndex.LastIncludedIndex = big
	snapshots := map[string][]*meshv1.InstallSnapshotRequest{
		"no message":   nil,
		"nil message":  {nil},
		"no metadata":  {{Term: 1, LeaderId: "b"}},
		"no servers":   {{Term: 1, LeaderId: "b", Meta: noServers}},
		"huge index":   {{Term: 1, LeaderId: "b", Meta: hugeIndex}},
		"broken off":   {{Term: 1, LeaderId: "b", Meta: goodMeta()}, {Chunk: []byte("ab")}},
		"too long":     {{Term: 1, LeaderId: "b", Meta: goodMeta()}, {Chunk: []byte("abcd")}},
		"nil in chunk": {{Term: 1, LeaderId: "b", Meta: goodMeta()}, nil},
	}
	single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
		ctx := context.Background()
		for name, req := range appends {
			if _, err := s.AppendEntries(ctx, req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("AppendEntries %s: %v", name, err)
			}
		}
		for name, msgs := range snapshots {
			if err := s.InstallSnapshot(&fakeRecv{msgs: msgs}); err == nil {
				t.Errorf("InstallSnapshot %s was accepted", name)
			}
		}
		for _, req := range []*meshv1.RequestVoteRequest{nil, {}, {Term: big, CandidateId: "b"}, {Term: 1, CandidateId: "a"}, {Term: 2, CandidateId: "b", LastLogTerm: 3}} {
			if _, err := s.RequestVote(ctx, req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("RequestVote %v: %v", req, err)
			}
		}
		for _, req := range []*meshv1.TimeoutNowRequest{nil, {}, {Term: big, LeaderId: "b"}} {
			if _, err := s.TimeoutNow(ctx, req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("TimeoutNow %v: %v", req, err)
			}
		}
		if _, err := s.Propose(ctx, &meshv1.ProposeRequest{Command: make([]byte, maxCommandSize+1)}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("oversized command: %v", err)
		}
		if _, err := s.ReadIndex(ctx, nil); err == nil {
			t.Error("ReadIndex on a follower succeeded")
		}
		if st := c.nodes["a"].raft.Status(); st.LastIndex != 1 || st.Term > 3 {
			t.Errorf("malformed messages changed the state: %+v", st)
		}
	})
}

// TestForwardingErrors checks that a follower reports exactly what it knows.
func TestForwardingErrors(t *testing.T) {
	// The follower's view of the leader is handmade: node b does not run.
	tests := []struct {
		name  string
		reply func() (*meshv1.ProposeResponse, error)
		want  error
		calls int // 1: must not retry
	}{
		{"committed", func() (*meshv1.ProposeResponse, error) {
			return &meshv1.ProposeResponse{Status: meshv1.ProposeStatus_PROPOSE_STATUS_COMMITTED}, nil
		}, nil, 1},
		{"unknown", func() (*meshv1.ProposeResponse, error) {
			return &meshv1.ProposeResponse{Status: meshv1.ProposeStatus_PROPOSE_STATUS_UNKNOWN}, nil
		}, core.ErrCommitUnknown, 1},
		{"unspecified", func() (*meshv1.ProposeResponse, error) { return &meshv1.ProposeResponse{}, nil }, core.ErrCommitUnknown, 1},
		{"connection broke", func() (*meshv1.ProposeResponse, error) {
			return nil, status.Error(codes.Unavailable, "error reading from server")
		}, core.ErrCommitUnknown, 1},
		{"not leader", func() (*meshv1.ProposeResponse, error) {
			return &meshv1.ProposeResponse{Status: meshv1.ProposeStatus_PROPOSE_STATUS_NOT_LEADER}, nil
		}, core.ErrNoLeader, 0},
		{"not sent", func() (*meshv1.ProposeResponse, error) { return nil, errDial }, core.ErrNoLeader, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			single(t, func(t *testing.T, c *cluster, s meshv1.RaftServiceServer) {
				leader := &scriptedLeader{reply: tt.reply}
				c.net.attach("b", leader)
				c.net.setFaults(faults{})
				stop := make(chan struct{})
				go func() { // Keep b the leader.
					for {
						select {
						case <-stop:
							return
						case <-time.After(50 * time.Millisecond):
							_, _ = s.AppendEntries(context.Background(), appendMsg("b", 1, 0, 0, 0))
						}
					}
				}()
				_, err := c.nodes["a"].raft.Propose(testCtx(t, 2*time.Second), []byte("x"))
				close(stop)
				if !errors.Is(err, tt.want) {
					t.Errorf("got %v, want %v", err, tt.want)
				}
				if errors.Is(err, core.ErrNoLeader) && errors.Is(err, core.ErrCommitUnknown) {
					t.Errorf("contradictory error %v", err)
				}
				if (tt.calls == 1) != (leader.calls == 1) {
					t.Errorf("the leader was called %d times", leader.calls)
				}
			})
		})
	}
}

type scriptedLeader struct {
	meshv1.UnimplementedRaftServiceServer
	reply func() (*meshv1.ProposeResponse, error)
	calls int
}

func (l *scriptedLeader) Propose(context.Context, *meshv1.ProposeRequest) (*meshv1.ProposeResponse, error) {
	l.calls++
	return l.reply()
}

func TestOversizedCommand(t *testing.T) {
	inBubble(t, func(t *testing.T, c *cluster) {
		n := c.start("n1", true)
		if _, err := n.raft.Propose(testCtx(t, time.Second), make([]byte, maxCommandSize+1)); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("got %v", err)
		}
	})
}
