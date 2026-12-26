package cluster

import (
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
)

// move restarts a node at a new address with an empty store, so that it knows
// neither the leader nor anybody's address.
func (w *world) move(n *testNode) *testNode {
	n.stop()
	return w.start(n.identity, listen(w.t))
}

func (n *testNode) self() core.Node {
	return core.Node{ID: n.id, Name: n.identity.Name, Version: "1.4.1", PeerAddr: n.addr, GossipAddr: n.addr}
}

func at(addr string, n *testNode) identity.Peer { return identity.Peer{ID: n.id, PeerAddr: addr} }

func TestAnnounceNewAddress(t *testing.T) {
	w, nodes := newWorld(t, 3)
	closed := listen(t)
	closed.Close()
	moved := w.move(nodes[2])
	peers := []identity.Peer{at(moved.addr, moved), at(closed.Addr().String(), nodes[0]), at(nodes[1].addr, nodes[1])}
	if err := moved.Announce(t.Context(), moved.self(), peers); err != nil {
		t.Fatal(err)
	}
	got, _ := nodes[0].store.Node(moved.id)
	if got.PeerAddr != moved.addr || got.Version != "1.4.1" || got.JoinedAt != (time.Time{}) {
		t.Errorf("registered = %+v", got)
	}
	eventually(t, "Raft knows the address", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return slices.Contains(w.servers, core.RaftServer{ID: moved.id, Addr: moved.addr, Voter: true})
	})

	entries := func() (n uint64) { w.with(func() { n = w.index }); return n }
	before := entries()
	if err := moved.Announce(t.Context(), moved.self(), peers); err != nil {
		t.Fatal(err)
	}
	if after := entries(); after != before {
		t.Errorf("an unchanged announcement wrote %d entries", after-before)
	}
}

// Two nodes need each other to elect a leader. The one that stayed must be able
// to reach the other before the registry can change.
func TestAnnounceWithoutMajority(t *testing.T) {
	w, nodes := newWorld(t, 2)
	moved := w.move(nodes[1])
	w.with(func() { w.leader = "" })
	err := moved.Announce(t.Context(), moved.self(), []identity.Peer{at(nodes[0].addr, nodes[0])})
	if !errors.Is(err, core.ErrNoLeader) {
		t.Fatalf("err = %v", err)
	}
	w.with(func() { w.leader = nodes[0].id })
	c, err := nodes[0].peer(moved.id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.InFlight(t.Context(), &meshv1.InFlightRequest{}); err != nil {
		t.Errorf("the new address is not in use: %v", err)
	}
}

func TestAnnounceRefused(t *testing.T) {
	w, nodes := newWorld(t, 3)
	peers := []identity.Peer{at(nodes[1].addr, nodes[1])}

	for name, change := range map[string]func(*core.Node){
		"unspecified address": func(n *core.Node) { n.PeerAddr = "0.0.0.0:1" },
		"bad gossip address":  func(n *core.Node) { n.GossipAddr = "x" },
		"bad name":            func(n *core.Node) { n.Name = "" },
	} {
		self := nodes[2].self()
		change(&self)
		if err := nodes[2].Announce(t.Context(), self, peers); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	taken := nodes[2].self()
	taken.Name = "node-0"
	if err := nodes[2].Announce(t.Context(), taken, peers); !errors.Is(err, core.ErrConflict) {
		t.Errorf("name of another node: %v", err)
	}
	if err := nodes[2].Announce(t.Context(), nodes[2].self(), nil); !errors.Is(err, core.ErrNoLeader) {
		t.Errorf("no peers: %v", err)
	}

	id, err := w.cluster.Issue(pending(t), "stranger", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	stranger := w.start(id, listen(t))
	if err := stranger.Announce(t.Context(), stranger.self(), peers); !errors.Is(err, core.ErrNodeUnknown) {
		t.Errorf("unregistered node: %v", err)
	}
	if n := len(nodes[0].store.Nodes()); n != 3 {
		t.Errorf("%d nodes registered", n)
	}

	if err := nodes[0].RemoveNode(t.Context(), nodes[2].id); err != nil {
		t.Fatal(err)
	}
	if err := nodes[2].Announce(t.Context(), nodes[2].self(), peers); !rpc.RefusedAsRemoved(err) {
		t.Errorf("removed node: %v", err)
	}
}

func TestRefusedJoinCostsNothing(t *testing.T) {
	w, nodes := newWorld(t, 1)
	p := params(t, nodes[0], "node-0") // the name is taken
	good := p.Token
	p.Token = identity.NewToken(w.cluster.CACertDER).Encode()
	var before, after uint64
	w.with(func() { before = w.index })
	if err := nodes[0].config.acquire(t.Context()); err != nil { // another change is running
		t.Fatal(err)
	}
	for i := range failureBurst {
		if _, err := RequestJoin(t.Context(), p); !errors.Is(err, ErrTokenUnknown) {
			t.Fatalf("try %d: %v", i, err)
		}
	}
	nodes[0].config.release()
	w.with(func() { after = w.index })
	if after != before {
		t.Errorf("refused joins wrote %d log entries", after-before)
	}
	if _, err := RequestJoin(t.Context(), p); !errors.Is(err, ErrTooManyFailures) || status.Code(toStatus(err)) != codes.ResourceExhausted {
		t.Errorf("after %d failures: %v", failureBurst, err)
	}
	p.Token, p.Name = good, "newcomer"
	if _, err := RequestJoin(t.Context(), p); err != nil {
		t.Errorf("a good token was shut out: %v", err)
	}
}

func TestLimiterRecovers(t *testing.T) {
	var l limiter
	now := time.Now()
	for range failureBurst {
		if l.exhausted(now) {
			t.Fatal("exhausted too early")
		}
		l.add(now)
	}
	if !l.exhausted(now) {
		t.Error("not exhausted")
	}
	now = now.Add(failureRefill)
	if l.exhausted(now) {
		t.Error("one failure must be allowed again")
	}
	l.add(now)
	if !l.exhausted(now) {
		t.Error("more than one was allowed")
	}
}
