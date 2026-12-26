package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	// promotionLag is how many entries a non-voter may be behind the commit
	// index to become a voter. A voter that lags far behind counts towards the
	// majority size without helping to reach it.
	promotionLag = 128
	// leaveTimeouts is how many election timeouts a removed node is still sent
	// entries, so that it learns of its removal.
	leaveTimeouts = 10
)

// configuration is the set of servers as of a log index. The servers slice is
// never modified, so it may be shared.
//
// Raft.configs holds the configuration of the last snapshot followed by those
// in the log after it. The last one is in force as soon as it is in the log,
// committed or not; removing its entry brings the previous one back.
type configuration struct {
	index   uint64
	servers []core.RaftServer
}

func (c configuration) isVoter(id core.NodeID) bool {
	s, ok := c.find(id)
	return ok && s.Voter
}

func (c configuration) find(id core.NodeID) (core.RaftServer, bool) {
	i := slices.IndexFunc(c.servers, func(s core.RaftServer) bool { return s.ID == id })
	if i < 0 {
		return core.RaftServer{}, false
	}
	return c.servers[i], true
}

func (r *Raft) config() configuration { return r.configs[len(r.configs)-1] }

// quorum reports whether ok holds for a majority of the voters.
func (r *Raft) quorum(ok func(core.NodeID) bool) bool {
	voters, count := 0, 0
	for _, s := range r.config().servers {
		if s.Voter {
			voters++
			if ok(s.ID) {
				count++
			}
		}
	}
	return count > voters/2
}

// trackConfig puts the configuration of a new log entry in force.
func (r *Raft) trackConfig(entry *meshv1.Entry) error {
	if entry.GetType() != meshv1.EntryType_ENTRY_TYPE_CONFIG {
		return nil
	}
	servers, err := decodeConfig(entry.GetData())
	if err != nil {
		return err
	}
	r.configs = append(r.configs, configuration{index: entry.GetIndex(), servers: servers})
	return nil
}

// forgetConfigsFrom rolls back configurations whose entries are truncated.
func (r *Raft) forgetConfigsFrom(index uint64) {
	for len(r.configs) > 1 && r.config().index >= index {
		r.configs = r.configs[:len(r.configs)-1]
	}
}

// configAt returns the configuration that was in force at index.
func (r *Raft) configAt(index uint64) configuration {
	at := r.configs[0]
	for _, c := range r.configs {
		if c.index <= index {
			at = c
		}
	}
	return at
}

// syncPeers matches the peers with the configuration in force.
func (r *Raft) syncPeers() {
	now, config := time.Now(), r.config()
	for _, s := range config.servers {
		if p := r.peers[s.ID]; s.ID != r.opts.ID && (p == nil || !p.leaveBy.IsZero()) {
			// lastAck starts at now, to give new peers time to answer.
			r.peers[s.ID] = &peer{id: s.ID, next: r.log.last(), lastAck: now}
		}
	}
	for id, p := range r.peers {
		if _, ok := config.find(id); !ok && p.leaveBy.IsZero() {
			p.leaveBy = now.Add(leaveTimeouts * r.opts.ElectionTimeoutMax)
			p.leaveIndex = config.index
		}
	}
}

// stepDownIfRemoved ends the leadership of a node whose own removal has been
// committed. Until then it was still needed to replicate the entry.
func (r *Raft) stepDownIfRemoved() {
	if c := r.config(); c.index > r.commit || c.isVoter(r.opts.ID) {
		return
	}
	r.opts.Logger.Info("raft leader was removed from the cluster", "term", r.term)
	if p := r.bestSuccessor(); p != nil {
		r.sendTimeoutNow(p) // Only saves the others an election timeout.
	}
	_ = r.stepDown(r.term, "") // A failure is recorded in r.fatal and ends the loop.
}

// changeConfig applies change to the configuration in force and appends the
// result to the log. committed receives the outcome.
//
// Safety: consecutive configurations differ by one server, so their majorities
// overlap. That argument needs the previous change to be committed, and a
// committed entry of the current term, before the next one starts.
func (r *Raft) changeConfig(change func([]core.RaftServer) ([]core.RaftServer, error), committed chan<- outcome) error {
	if r.role != leader {
		return core.ErrNotLeader
	}
	current := r.config()
	servers, err := change(slices.Clone(current.servers))
	if err != nil {
		return err
	}
	if slices.Equal(servers, current.servers) {
		// Already done, or still being committed by an earlier call.
		if current.index <= r.commit {
			answer(r, committed, outcome{})
			return nil
		}
		r.waiters[current.index] = append(r.waiters[current.index], committed)
		return nil
	}
	if current.index > r.commit || r.commit < r.termStart || r.transfer != nil {
		return fmt.Errorf("%w: another change is in progress", errBusy)
	}
	entry, err := configEntry(servers)
	if err != nil {
		return err
	}
	index := r.appendLocal(entry)
	if err := r.trackConfig(entry); err != nil {
		return err
	}
	r.syncPeers()
	r.waiters[index] = append(r.waiters[index], committed)
	r.opts.Logger.Info("raft configuration change", "index", index, "servers", len(servers))
	return nil
}

// AddNonvoter implements core.Consensus. Adding a server that exists updates
// its address and never demotes a voter.
func (r *Raft) AddNonvoter(ctx context.Context, id core.NodeID, addr string) error {
	if id == "" {
		return fmt.Errorf("add raft server: %w: empty ID", core.ErrInvalid)
	}
	return r.reconfigure(ctx, "add raft server "+string(id), func(servers []core.RaftServer) ([]core.RaftServer, error) {
		for i := range servers {
			if servers[i].ID == id {
				servers[i].Addr = addr
				return servers, nil
			}
		}
		return append(servers, core.RaftServer{ID: id, Addr: addr}), nil
	})
}

// PromoteVoter implements core.Consensus. It waits, within ctx, until the
// server has nearly caught up with the log.
func (r *Raft) PromoteVoter(ctx context.Context, id core.NodeID) error {
	return r.reconfigure(ctx, "promote raft server "+string(id), func(servers []core.RaftServer) ([]core.RaftServer, error) {
		for i := range servers {
			if servers[i].ID != id {
				continue
			}
			if servers[i].Voter {
				return servers, nil
			}
			p := r.peers[id]
			if p == nil || p.match+promotionLag < r.commit || p.match < r.config().index || !r.recentlyAcked(id, time.Now()) {
				return nil, fmt.Errorf("%w: the server has not caught up", errBusy)
			}
			servers[i].Voter = true
			return servers, nil
		}
		return nil, core.ErrNodeUnknown
	})
}

// RemoveServer implements core.Consensus. A leader that removes itself steps
// down once the removal is committed. The last voter cannot be removed.
func (r *Raft) RemoveServer(ctx context.Context, id core.NodeID) error {
	return r.reconfigure(ctx, "remove raft server "+string(id), func(servers []core.RaftServer) ([]core.RaftServer, error) {
		servers = slices.DeleteFunc(servers, func(s core.RaftServer) bool { return s.ID == id })
		if !slices.ContainsFunc(servers, func(s core.RaftServer) bool { return s.Voter }) {
			return nil, fmt.Errorf("%w: it is the last voter", core.ErrWouldBreakMajority)
		}
		return servers, nil
	})
}

// reconfigure runs a change on the event loop, which may call change more than
// once, and waits for its commit.
func (r *Raft) reconfigure(ctx context.Context, what string, change func([]core.RaftServer) ([]core.RaftServer, error)) error {
	backoff := newBackoff()
	for {
		committed := make(chan outcome, 1)
		err := r.do(ctx, func() error { return r.changeConfig(change, committed) })
		if err == nil {
			if _, err = r.await(ctx, committed); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			return nil
		}
		switch {
		case errors.Is(err, errBusy):
			if backoff.wait(ctx) != nil {
				return fmt.Errorf("%s: %w: %w", what, core.ErrConflict, err)
			}
		case errors.Is(err, errNotRun):
			return fmt.Errorf("%s: %w: %w", what, core.ErrNoLeader, err)
		case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
			return fmt.Errorf("%s: %w: %w", what, core.ErrCommitUnknown, err)
		default:
			return fmt.Errorf("%s: %w", what, err)
		}
	}
}

func encodeServers(servers []core.RaftServer) *meshv1.Configuration {
	msg := &meshv1.Configuration{}
	for _, s := range servers {
		msg.Servers = append(msg.Servers, &meshv1.Server{Id: string(s.ID), Addr: s.Addr, Voter: s.Voter})
	}
	return msg
}

func configEntry(servers []core.RaftServer) (*meshv1.Entry, error) {
	data, err := proto.Marshal(encodeServers(servers))
	if err != nil {
		return nil, fmt.Errorf("encode configuration: %w", err)
	}
	return &meshv1.Entry{Type: meshv1.EntryType_ENTRY_TYPE_CONFIG, Data: data}, nil
}

func decodeConfig(data []byte) ([]core.RaftServer, error) {
	msg := &meshv1.Configuration{}
	if err := proto.Unmarshal(data, msg); err != nil {
		return nil, invalidf("configuration: %v", err)
	}
	return decodeServers(msg)
}

func decodeServers(msg *meshv1.Configuration) ([]core.RaftServer, error) {
	seen := map[string]bool{}
	servers := make([]core.RaftServer, 0, len(msg.GetServers()))
	for _, s := range msg.GetServers() {
		if s.GetId() == "" || seen[s.GetId()] {
			return nil, invalidf("configuration has an empty or repeated server ID")
		}
		seen[s.GetId()] = true
		servers = append(servers, core.RaftServer{ID: core.NodeID(s.GetId()), Addr: s.GetAddr(), Voter: s.GetVoter()})
	}
	if len(servers) == 0 {
		return nil, invalidf("configuration is empty")
	}
	return servers, nil
}
