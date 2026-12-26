package cluster

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const version = "1.4.0"

// world is a cluster with real stores, managers and mTLS connections on top of
// a simulated Raft and a simulated failure detector.
type world struct {
	t       *testing.T
	cluster identity.Cluster
	now     atomic.Pointer[time.Time]

	mu      sync.Mutex
	nodes   map[core.NodeID]*testNode
	leader  core.NodeID
	servers []core.RaftServer
	index   uint64
	lagging map[core.NodeID]bool
	dead    map[core.NodeID]bool
	// removeErr is returned by RemoveServer instead of doing anything.
	removeErr error
}

type testNode struct {
	*Manager
	w        *world
	id       core.NodeID
	addr     string
	identity identity.Identity
	store    *state.Store
	inFlight atomic.Int64
	stop     func()
}

func newWorld(t *testing.T, nodes int) (*world, []*testNode) {
	t.Helper()
	w := &world{t: t, nodes: map[core.NodeID]*testNode{}, lagging: map[core.NodeID]bool{}, dead: map[core.NodeID]bool{}}
	w.advance(0)
	var err error
	if w.cluster, err = identity.NewCluster(time.Now()); err != nil {
		t.Fatal(err)
	}
	var out []*testNode
	for i := range nodes {
		p, err := identity.NewPending()
		if err != nil {
			t.Fatal(err)
		}
		id, err := w.cluster.Issue(p, fmt.Sprintf("node-%d", i), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, w.start(id, listen(t)))
	}
	w.with(func() { w.leader = out[0].id })
	for i, n := range out {
		reg := core.Node{ID: n.id, Name: n.identity.Name, PeerAddr: n.addr, GossipAddr: n.addr, Version: version}
		w.with(func() { w.servers = append(w.servers, core.RaftServer{ID: n.id, Addr: n.addr, Voter: true}) })
		if i == 0 {
			err = n.client.InitCluster(t.Context(), state.Cluster(w.cluster), reg)
		} else {
			w.catchUp(n)
			err = out[0].client.UpsertNode(t.Context(), reg)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return w, out
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return lis
}

func (w *world) advance(d time.Duration) {
	now := time.Now().Add(d)
	w.now.Store(&now)
}

// start runs the server and the manager of a node.
func (w *world) start(id identity.Identity, lis net.Listener) *testNode {
	w.t.Helper()
	n := &testNode{w: w, id: id.NodeID, addr: lis.Addr().String(), identity: id, store: state.NewStore()}
	pool, err := rpc.NewPool(rpc.PoolOptions{
		Identity: id, Removed: n.store.Removed, Fault: fault.NewSwitch(),
		Resolve: func(id core.NodeID) (string, bool) { r, ok := n.store.Node(id); return r.PeerAddr, ok },
	})
	if err != nil {
		w.t.Fatal(err)
	}
	srv, err := rpc.NewServer(id, n.store.Removed)
	if err != nil {
		w.t.Fatal(err)
	}
	n.Manager = New(Options{
		Self: n.id, Version: version, Raft: fakeRaft{n}, Store: n.store, Conns: pool, Members: fakeMembers{w},
		InFlight: func() int { return int(n.inFlight.Load()) }, Voters: 3,
		Events: events.NewBus(events.DefaultOptions()), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		DrainTimeout: 5 * time.Second, Interval: 10 * time.Millisecond, Now: func() time.Time { return *w.now.Load() },
	})
	n.Register(srv)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = srv.Serve(lis) })
	wg.Go(func() { _ = n.Run(ctx) })
	n.stop = sync.OnceFunc(func() {
		cancel()
		srv.Stop()
		pool.Close()
		wg.Wait()
	})
	w.t.Cleanup(n.stop)
	w.mu.Lock()
	w.nodes[n.id] = n
	w.mu.Unlock()
	return n
}

// catchUp gives a node the leader's state, as a snapshot would.
func (w *world) catchUp(n *testNode) {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	var buf bytes.Buffer
	if _, err := w.nodes[w.leader].store.Snapshot().WriteTo(&buf); err != nil {
		w.t.Fatal(err)
	}
	if err := n.store.Restore(&buf); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) kill(n *testNode) {
	w.mu.Lock()
	w.dead[n.id] = true
	w.mu.Unlock()
	n.stop()
}

func (w *world) with(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f()
}

func (w *world) voters() []core.NodeID { return w.members(true) }

func (w *world) members(votersOnly bool) []core.NodeID {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []core.NodeID
	for _, s := range w.servers {
		if s.Voter || !votersOnly {
			out = append(out, s.ID)
		}
	}
	return out
}

func (w *world) hasQuorumLocked() bool {
	voters, live := 0, 0
	for _, s := range w.servers {
		if s.Voter {
			voters++
			if !w.dead[s.ID] {
				live++
			}
		}
	}
	return voters == 0 || live > voters/2
}

type fakeMembers struct{ w *world }

func (f fakeMembers) Liveness(id core.NodeID) core.Liveness {
	f.w.mu.Lock()
	defer f.w.mu.Unlock()
	if f.w.dead[id] {
		return core.Dead
	}
	return core.Alive
}
func (fakeMembers) Members() []core.Member          { return nil }
func (fakeMembers) PublishHealth(core.CopyID, bool) {}
func (fakeMembers) Healthy(core.CopyID) bool        { return false }

// fakeRaft is one node's view of the simulated log, which commits at once.
type fakeRaft struct{ n *testNode }

func (f fakeRaft) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	w := f.n.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.leader == "" || !w.hasQuorumLocked() {
		return nil, core.ErrNoLeader
	}
	w.index++
	out := w.nodes[w.leader].store.Apply(w.index, cmd)
	for _, s := range w.servers {
		if n := w.nodes[s.ID]; n != nil && s.ID != w.leader && !w.dead[s.ID] {
			n.store.Apply(w.index, cmd)
		}
	}
	return out, nil
}

func (f fakeRaft) Barrier(context.Context) error {
	w := f.n.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.leader == "" || !w.hasQuorumLocked() {
		return core.ErrNoLeader
	}
	return nil
}

func (f fakeRaft) Status() core.RaftStatus {
	w := f.n.w
	w.mu.Lock()
	defer w.mu.Unlock()
	st := core.RaftStatus{ID: f.n.id, Role: core.RoleFollower, LeaderID: w.leader, LastIndex: w.index + 1000, Servers: slices.Clone(w.servers)}
	if w.leader == f.n.id {
		st.Role = core.RoleLeader
		st.MatchIndex = map[core.NodeID]uint64{}
		for _, s := range w.servers {
			st.MatchIndex[s.ID] = st.LastIndex
			if w.lagging[s.ID] {
				st.MatchIndex[s.ID] = 1
			}
		}
	}
	return st
}

func (f fakeRaft) change(edit func(servers []core.RaftServer, at int) []core.RaftServer, id core.NodeID) error {
	w := f.n.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.leader != f.n.id {
		return core.ErrNotLeader
	}
	if !w.hasQuorumLocked() {
		return core.ErrCommitUnknown
	}
	w.servers = edit(slices.Clone(w.servers), slices.IndexFunc(w.servers, func(s core.RaftServer) bool { return s.ID == id }))
	return nil
}

func (f fakeRaft) AddNonvoter(_ context.Context, id core.NodeID, addr string) error {
	return f.change(func(s []core.RaftServer, at int) []core.RaftServer {
		if at < 0 {
			return append(s, core.RaftServer{ID: id, Addr: addr})
		}
		s[at].Addr = addr
		return s
	}, id)
}

func (f fakeRaft) PromoteVoter(_ context.Context, id core.NodeID) error {
	return f.change(func(s []core.RaftServer, at int) []core.RaftServer { s[at].Voter = true; return s }, id)
}

func (f fakeRaft) RemoveServer(_ context.Context, id core.NodeID) error {
	f.n.w.mu.Lock()
	err := f.n.w.removeErr
	f.n.w.mu.Unlock()
	if err != nil {
		return err
	}
	return f.change(func(s []core.RaftServer, at int) []core.RaftServer {
		if at >= 0 {
			s = slices.Delete(s, at, at+1)
		}
		return s
	}, id)
}

func (f fakeRaft) TransferLeadership(context.Context) error {
	w := f.n.w
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(w.nodes)) {
		voter := slices.ContainsFunc(w.servers, func(s core.RaftServer) bool { return s.ID == id && s.Voter })
		if voter && id != f.n.id && !w.dead[id] {
			w.leader = id
			return nil
		}
	}
	return core.ErrNoLeader
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within 10 s: %s", what)
		}
	}
}
