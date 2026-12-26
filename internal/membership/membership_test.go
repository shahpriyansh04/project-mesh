package membership

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

// newKey keeps test clusters apart: a port that one of them has released may be
// taken by another, which its former peers still talk to.
func newKey() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key) // never fails
	return key
}

// cluster stands in for the replicated node registry.
type cluster struct {
	t      *testing.T
	config config.Gossip
	key    []byte

	mu       sync.Mutex
	registry map[core.NodeID]string
	removed  map[core.NodeID]bool
}

type node struct {
	*Gossip
	faults *fault.Switch
}

func newCluster(t *testing.T) *cluster {
	t.Parallel()
	return &cluster{t: t, config: config.Default().Gossip, key: newKey(), registry: map[core.NodeID]string{}, removed: map[core.NodeID]bool{}}
}

func (c *cluster) seeds() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Collect(maps.Values(c.registry))
}

func (c *cluster) resolve(addr string) (core.NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, a := range c.registry {
		if a == addr {
			return id, true
		}
	}
	return "", false
}

func (c *cluster) isRemoved(id core.NodeID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.removed[id]
}

// start runs a node on listen and enters its address in the registry.
func (c *cluster) start(id core.NodeID, session, listen string) *node {
	c.t.Helper()
	sw := fault.NewSwitch()
	g, err := New(Options{
		ID: id, Name: "name-" + string(id), Session: session, ListenAddr: listen, Key: c.key,
		Config: c.config, Seeds: c.seeds, Resolve: c.resolve, Removed: c.isRemoved,
		Fault: sw, Events: events.NewBus(events.DefaultOptions()), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		c.t.Fatal(err)
	}
	if err := g.Start(c.t.Context()); err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.registry[id] = g.Addr()
	c.mu.Unlock()
	c.t.Cleanup(func() { g.Close() })
	return &node{g, sw}
}

// trio starts a, b and c and waits until they know each other.
func (c *cluster) trio() (na, nb, nc *node) {
	c.t.Helper()
	na, nb, nc = c.start("a", "a1", "127.0.0.1:0"), c.start("b", "b1", "127.0.0.1:0"), c.start("c", "c1", "127.0.0.1:0")
	eventually(c.t, 10*time.Second, "all alive", func() bool {
		return na.sees("b", core.Alive) && na.sees("c", core.Alive) && nb.sees("a", core.Alive) &&
			nb.sees("c", core.Alive) && nc.sees("a", core.Alive) && nc.sees("b", core.Alive)
	})
	return na, nb, nc
}

func (n *node) sees(id core.NodeID, l core.Liveness) bool { return n.Liveness(id) == l }

func (n *node) member(id core.NodeID) core.Member {
	for _, m := range n.Members() {
		if m.ID == id {
			return m
		}
	}
	return core.Member{}
}

func (n *node) block(t *testing.T, on bool, peers ...core.NodeID) {
	t.Helper()
	for _, p := range peers {
		if err := n.faults.Set(p, fault.Rule{Block: on}); err != nil {
			t.Fatal(err)
		}
	}
}

func eventually(t *testing.T, limit time.Duration, what string, ok func() bool) time.Duration {
	t.Helper()
	begin := time.Now()
	for !ok() {
		if time.Since(begin) > limit {
			t.Fatalf("not within %v: %s", limit, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return time.Since(begin)
}

func copyID(node core.NodeID, port int) core.CopyID {
	return core.NewCopyID(node, "orders", "127.0.0.1", port)
}

func TestSuspectedThenDead(t *testing.T) {
	c := newCluster(t)
	a, b, victim := c.trio()
	id := copyID("c", 1)
	victim.PublishHealth(id, true)
	eventually(t, 5*time.Second, "health of c", func() bool { return a.Healthy(id) && b.Healthy(id) })

	changes, stop := a.Watch()
	defer stop()
	for len(changes) > 0 {
		<-changes
	}
	if err := victim.Close(); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	eventually(t, 10*time.Second, "c suspected", func() bool { return a.sees("c", core.Suspected) })
	suspected := time.Since(begin)
	select {
	case <-changes:
	case <-time.After(5 * time.Second):
		t.Error("Watch did not report the suspicion")
	}
	eventually(t, 10*time.Second, "c dead on both", func() bool { return a.sees("c", core.Dead) && b.sees("c", core.Dead) })
	dead := time.Since(begin)
	t.Logf("suspected after %v, dead on all after %v", suspected, dead)
	if dead > 5*time.Second { // about 3 s when the machine is idle
		t.Errorf("death was declared after %v", dead)
	}
	if a.Healthy(id) {
		t.Error("a copy on a dead node is healthy")
	}
	if m := a.member("c"); m.Session != "c1" || time.Since(m.Since) > time.Minute || m.Since.Before(begin) {
		t.Errorf("dead member = %+v", m)
	}
}

func TestSuspicionIsRefuted(t *testing.T) {
	c := newCluster(t)
	c.config.SuspicionMult = 12 // leaves time to answer even on a busy machine
	a, b, victim := c.trio()
	a.block(t, true, "c")
	b.block(t, true, "c")
	eventually(t, 10*time.Second, "c suspected", func() bool { return a.sees("c", core.Suspected) })
	a.block(t, false, "c")
	b.block(t, false, "c")
	eventually(t, 10*time.Second, "c alive again", func() bool {
		if a.sees("c", core.Dead) || b.sees("c", core.Dead) {
			t.Fatal("c was declared dead although it answers")
		}
		return a.sees("c", core.Alive) && b.sees("c", core.Alive)
	})
	// c got no answers either, so it may have suspected the others.
	eventually(t, 10*time.Second, "c sees the others", func() bool {
		return victim.sees("a", core.Alive) && victim.sees("b", core.Alive)
	})
}

func TestRestart(t *testing.T) {
	tests := map[string]struct {
		sameAddr, waitDead bool
	}{
		"at once, same address":      {sameAddr: true},
		"at once, new address":       {},
		"after death, same address":  {sameAddr: true, waitDead: true},
		"after death, other address": {waitDead: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t)
			a, b, old := c.trio()
			id := copyID("c", 1)
			old.PublishHealth(id, true)
			eventually(t, 5*time.Second, "health of c", func() bool { return a.Healthy(id) && b.Healthy(id) })
			listen := "127.0.0.1:0"
			if tt.sameAddr {
				listen = old.Addr()
			}
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}
			if tt.waitDead {
				eventually(t, 10*time.Second, "c dead", func() bool { return a.sees("c", core.Dead) && b.sees("c", core.Dead) })
			}
			c.start("c", "c2", listen)
			took := eventually(t, 15*time.Second, "new session alive on both", func() bool {
				for _, n := range []*node{a, b} {
					if m := n.member("c"); m.Liveness != core.Alive || m.Session != "c2" {
						return false
					}
				}
				return true
			})
			t.Logf("rejoined after %v", took)
			if a.Healthy(id) || b.Healthy(id) {
				t.Error("health of the old process counts for the new one")
			}
		})
	}
}

func TestLeaveIsSeenAtOnce(t *testing.T) {
	c := newCluster(t)
	a, b, leaver := c.trio()
	if err := leaver.Leave(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	leaver.Close()
	took := eventually(t, 5*time.Second, "c dead", func() bool { return a.sees("c", core.Dead) && b.sees("c", core.Dead) })
	t.Logf("seen after %v", took)
}

func TestPartitionHeals(t *testing.T) {
	c := newCluster(t)
	a, b, minority := c.trio()
	isolate := func(on bool) {
		a.block(t, on, "c")
		b.block(t, on, "c")
		minority.block(t, on, "a", "b")
	}
	isolate(true)
	eventually(t, 15*time.Second, "both sides see the other as dead", func() bool {
		return a.sees("c", core.Dead) && b.sees("c", core.Dead) && minority.sees("a", core.Dead) && minority.sees("b", core.Dead)
	})
	eventually(t, 5*time.Second, "the majority holds together", func() bool {
		return a.sees("b", core.Alive) && b.sees("a", core.Alive)
	})
	id := copyID("c", 1)
	minority.PublishHealth(id, true)
	isolate(false)
	took := eventually(t, 15*time.Second, "all alive with current health", func() bool {
		return a.sees("c", core.Alive) && b.sees("c", core.Alive) && minority.sees("a", core.Alive) &&
			minority.sees("b", core.Alive) && a.Healthy(id) && b.Healthy(id)
	})
	t.Logf("healed after %v", took)
}

func TestDelayedPacketsDoNotBlock(t *testing.T) {
	c := newCluster(t)
	a, b, _ := c.trio()
	if err := a.faults.Set("b", fault.Rule{DelayMS: 60}); err != nil {
		t.Fatal(err)
	}
	id := copyID("a", 1)
	a.PublishHealth(id, true)
	eventually(t, 5*time.Second, "health over a slow link", func() bool { return b.Healthy(id) })
	if err := a.faults.Set("b", fault.Rule{DelayMS: 60_000}); err != nil {
		t.Fatal(err)
	}
	a.PublishHealth(id, false)
	eventually(t, 5*time.Second, "delayed packets", func() bool {
		a.transport.mu.Lock()
		defer a.transport.mu.Unlock()
		return len(a.transport.delayed) > 1
	})
	begin := time.Now()
	if err := a.Close(); err != nil || time.Since(begin) > 10*time.Second {
		t.Errorf("Close with delayed packets: %v after %v", err, time.Since(begin))
	}
}

func TestHealthOfManyCopies(t *testing.T) {
	const copies = 150
	c := newCluster(t)
	a, b, owner := c.trio()
	all := func(want bool) func() bool {
		return func() bool {
			for i := range copies {
				if a.Healthy(copyID("c", i+1)) != want || b.Healthy(copyID("c", i+1)) != want {
					return false
				}
			}
			return true
		}
	}
	for _, healthy := range []bool{true, false, true} {
		for i := range copies {
			owner.PublishHealth(copyID("c", i+1), healthy)
		}
		t.Logf("%d changes everywhere after %v", copies, eventually(t, 15*time.Second, "all changes", all(healthy)))
	}
	late := c.start("d", "d1", "127.0.0.1:0")
	took := eventually(t, 5*time.Second, "full state on a new node", func() bool {
		return late.Healthy(copyID("c", 1)) && late.Healthy(copyID("c", copies))
	})
	t.Logf("new node complete after %v", took)

	owner.PublishHealth(copyID("a", 1), true)
	if owner.Healthy(copyID("a", 1)) || a.Healthy(copyID("a", 1)) {
		t.Error("a node announced the health of another node's copy")
	}
}

func TestRemovedNodeIsForgotten(t *testing.T) {
	c := newCluster(t)
	a, _, _ := c.trio()
	c.mu.Lock()
	c.removed["c"] = true
	delete(c.registry, "c")
	c.mu.Unlock()
	eventually(t, 5*time.Second, "c gone", func() bool { return a.member("c").ID == "" })
	if !a.sees("c", core.Dead) || len(a.Members()) != 2 {
		t.Errorf("members = %+v", a.Members())
	}
}

func TestOldSessionNeverWins(t *testing.T) {
	h := newHealthTable()
	id := copyID("c", 1)
	h.set("c", "old", "old", id, copyHealth{9, true})
	h.set("c", "new", "old", id, copyHealth{1, false}) // arrives before the session change
	if !h.healthy("c", "old", id) {
		t.Error("an early announcement changed the current session")
	}
	h.keepOnly("c", "new")
	h.set("c", "old", "new", id, copyHealth{10, true}) // a straggler
	if h.healthy("c", "new", id) {
		t.Error("the old session changed the new one")
	}
	if h.set("c", "new", "new", id, copyHealth{1, true}) {
		t.Error("a repeated number was accepted")
	}
	for i := range 10 {
		h.set("c", fmt.Sprint("stray", i), "new", id, copyHealth{1, true})
	}
	if len(h.nodes["c"]) != maxSessions || h.find("c", "new") == nil {
		t.Errorf("kept %d sessions", len(h.nodes["c"]))
	}
	if h.total != maxSessions {
		t.Errorf("counted %d copies in %d sessions", h.total, maxSessions)
	}
	h.forget("c")
	if h.total != 0 || len(h.nodes) != 0 {
		t.Errorf("left after forget: %d copies", h.total)
	}
	if h.set("b", "s", "s", id, copyHealth{99, true}) {
		t.Error("b spoke for a copy of c")
	}
}

func TestNewRejectsBadOptions(t *testing.T) {
	if _, err := New(Options{Key: []byte("short"), Logger: slog.Default()}); err == nil {
		t.Error("short key accepted")
	}
	c := newCluster(t)
	g, err := New(Options{
		ID: "a", ListenAddr: "0.0.0.0:0", Key: newKey(), Resolve: c.resolve, Fault: fault.NewSwitch(), Logger: slog.Default(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Start(t.Context()); err == nil {
		t.Error("an unspecified advertise address was accepted")
	}
	if err := errors.Join(g.Leave(time.Second), g.Close(), g.Leave(time.Second)); err != nil {
		t.Errorf("stop after a failed start: %v", err)
	}
	ok := c.start("b", "b1", "127.0.0.1:0")
	if err := errors.Join(ok.Close(), ok.Leave(time.Second), ok.Close()); err != nil {
		t.Errorf("leave after close: %v", err)
	}
}
