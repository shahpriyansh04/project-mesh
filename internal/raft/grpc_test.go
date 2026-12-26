package raft

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// These tests use real gRPC connections and real time.

type grpcPeers struct {
	mu    sync.Mutex
	conns map[core.NodeID]*grpc.ClientConn
}

func (p *grpcPeers) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.conns[id]; c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("no address for %s", id)
}

func (p *grpcPeers) add(t testing.TB, id core.NodeID, addr string) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[id] = conn
}

func serve(t testing.TB, register func(grpc.ServiceRegistrar)) (*grpc.Server, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(grpc.MaxRecvMsgSize(16 << 20))
	register(s)
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(lis) }()
	t.Cleanup(func() { s.Stop(); <-done })
	return s, lis.Addr().String()
}

func poll(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func TestClusterOverGRPC(t *testing.T) {
	check := newChecker()
	peers := &grpcPeers{conns: map[core.NodeID]*grpc.ClientConn{}}
	ctx := testCtx(t, 2*time.Minute)
	nodes, servers, kvs := map[core.NodeID]*Raft{}, map[core.NodeID]*grpc.Server{}, map[core.NodeID]*kvMachine{}
	ids := []core.NodeID{"a", "b", "c"}
	for _, id := range ids {
		kvs[id] = newKV(id, check)
		kvs[id].padding = 2 * snapshotChunkSize
		// Generous timeouts: other tests share the machine.
		r, err := New(Options{
			ID: id, Dir: t.TempDir(), Peers: peers, StateMachine: kvs[id], SnapshotThreshold: 10,
			ElectionTimeoutMin: time.Second, ElectionTimeoutMax: 2 * time.Second,
			OnEvent: func(msg string) { check.event(id, msg) },
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = r
		t.Cleanup(func() { _ = r.Close() })
		var addr string
		servers[id], addr = serve(t, r.Register)
		peers.add(t, id, addr)
	}
	if err := nodes["a"].Bootstrap(); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := nodes[id].Start(); err != nil {
			t.Fatal(err)
		}
	}
	// Enough entries that b and c need a snapshot to join.
	for range 50 {
		if _, err := nodes["a"].Propose(ctx, put("k", "1").encode()); err != nil {
			t.Fatal(err)
		}
	}
	poll(t, "the log is compacted", func() bool { return nodes["a"].Status().SnapshotIdx > 20 })
	for _, id := range ids[1:] {
		if err := nodes["a"].AddNonvoter(ctx, id, ""); err != nil {
			t.Fatal(err)
		}
		if err := nodes["a"].PromoteVoter(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if nodes["b"].Status().SnapshotIdx == 0 {
		t.Error("b joined without a snapshot")
	}
	if _, err := nodes["b"].Propose(ctx, put("k", "2").encode()); err != nil {
		t.Fatal(err)
	}
	if err := nodes["c"].Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	if got := kvs["c"].get("k"); got != "2" {
		t.Errorf("c reads %q", got)
	}

	var old core.NodeID
	for id, r := range nodes {
		if r.Status().Role == core.RoleLeader {
			old = id
		}
	}
	servers[old].Stop()
	if err := nodes[old].Close(); err != nil {
		t.Fatal(err)
	}
	for id, r := range nodes {
		if id == old {
			continue
		}
		cmd := put("k", string(id))
		_, err := r.Propose(ctx, cmd.encode())
		if errors.Is(err, core.ErrCommitUnknown) {
			continue // Allowed: the old leader's connection broke during the call.
		}
		if err != nil {
			t.Errorf("propose on %s after the leader stopped: %v", id, err)
		}
	}
	check.verify(t)
}

// stoppingLeader breaks the connection while it handles a proposal.
type stoppingLeader struct {
	meshv1.UnimplementedRaftServiceServer
	stop func()
}

func (l *stoppingLeader) Propose(ctx context.Context, _ *meshv1.ProposeRequest) (*meshv1.ProposeResponse, error) {
	go l.stop()
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestForwardingOverBrokenConnections checks the distinction between "never
// sent" and "maybe sent" against gRPC's real errors.
func TestForwardingOverBrokenConnections(t *testing.T) {
	peers := &grpcPeers{conns: map[core.NodeID]*grpc.ClientConn{}}
	leader := &stoppingLeader{}
	s, addr := serve(t, func(r grpc.ServiceRegistrar) { meshv1.RegisterRaftServiceServer(r, leader) })
	leader.stop = s.Stop
	peers.add(t, "b", addr)

	r, err := New(Options{
		ID: "a", Dir: t.TempDir(), Peers: peers, StateMachine: newKV("a", newChecker()),
		// b stays the known leader for the whole test.
		ElectionTimeoutMin: time.Hour, ElectionTimeoutMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := (&server{raft: r}).AppendEntries(t.Context(), appendMsg("b", 1, 0, 0, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Propose(testCtx(t, time.Minute), []byte("x")); !errors.Is(err, core.ErrCommitUnknown) {
		t.Errorf("connection broke during the call: %v", err)
	}
	// Now nobody listens on the port.
	if _, err := r.Propose(testCtx(t, 2*time.Second), []byte("x")); !errors.Is(err, core.ErrNoLeader) {
		t.Errorf("connection refused: %v", err)
	}
}
