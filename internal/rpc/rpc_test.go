package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func newCluster(t *testing.T) identity.Cluster {
	return must[identity.Cluster](t)(identity.NewCluster(time.Now()))
}

func newIdentity(t *testing.T, c identity.Cluster) identity.Identity {
	t.Helper()
	p := must[identity.Pending](t)(identity.NewPending())
	return must[identity.Identity](t)(c.Issue(p, "n", time.Now()))
}

// service answers InFlight with the caller's identity recorded.
type service struct {
	meshv1.UnimplementedClusterServiceServer
	meshv1.UnimplementedRaftServiceServer
	calls  atomic.Int64
	joins  atomic.Int64
	caller atomic.Value
}

func (s *service) InFlight(ctx context.Context, _ *meshv1.InFlightRequest) (*meshv1.InFlightResponse, error) {
	id, _ := PeerID(ctx)
	s.caller.Store(id)
	return &meshv1.InFlightResponse{Requests: s.calls.Add(1)}, nil
}

func (s *service) Join(ctx context.Context, _ *meshv1.JoinRequest) (*meshv1.JoinResponse, error) {
	s.joins.Add(1)
	_, member := PeerID(ctx)
	return &meshv1.JoinResponse{ClusterId: map[bool]string{true: "member", false: "stranger"}[member]}, nil
}

func (s *service) InstallSnapshot(stream grpc.ClientStreamingServer[meshv1.InstallSnapshotRequest, meshv1.InstallSnapshotResponse]) error {
	var n uint64
	for {
		if _, err := stream.Recv(); err != nil {
			return stream.SendAndClose(&meshv1.InstallSnapshotResponse{Term: n})
		}
		n++
	}
}

type removedSet struct{ m sync.Map }

func (r *removedSet) has(id core.NodeID) bool { _, ok := r.m.Load(id); return ok }

func serve(t *testing.T, id identity.Identity, removed func(core.NodeID) bool) (string, *service) {
	t.Helper()
	srv := must[*Server](t)(NewServer(id, removed))
	svc := &service{}
	meshv1.RegisterClusterServiceServer(srv, svc)
	meshv1.RegisterRaftServiceServer(srv, svc)
	lis := must[net.Listener](t)(net.Listen("tcp", "127.0.0.1:0"))
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return lis.Addr().String(), svc
}

func none(core.NodeID) bool { return false }

func newPool(t *testing.T, id identity.Identity, resolve func(core.NodeID) (string, bool), removed func(core.NodeID) bool) (*Pool, *fault.Switch) {
	t.Helper()
	sw := fault.NewSwitch()
	p := must[*Pool](t)(NewPool(PoolOptions{Identity: id, Resolve: resolve, Removed: removed, Fault: sw}))
	t.Cleanup(p.Close)
	return p, sw
}

func at(addr string) func(core.NodeID) (string, bool) {
	return func(core.NodeID) (string, bool) { return addr, true }
}

func inFlight(t *testing.T, p *Pool, id core.NodeID) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := p.Conn(id)
	if err != nil {
		return err
	}
	_, err = meshv1.NewClusterServiceClient(conn).InFlight(ctx, &meshv1.InFlightRequest{})
	return err
}

func TestMembersOnly(t *testing.T) {
	c := newCluster(t)
	server, client, stranger := newIdentity(t, c), newIdentity(t, c), newIdentity(t, newCluster(t))
	var removed removedSet
	addr, svc := serve(t, server, removed.has)

	pool, _ := newPool(t, client, at(addr), none)
	if err := inFlight(t, pool, server.NodeID); err != nil {
		t.Fatal(err)
	}
	if got := svc.caller.Load(); got != client.NodeID {
		t.Errorf("PeerID = %v, want %v", got, client.NodeID)
	}

	foreign, _ := newPool(t, stranger, at(addr), none)
	if err := inFlight(t, foreign, server.NodeID); status.Code(err) != codes.Unavailable {
		t.Errorf("foreign CA: %v", err)
	}
	// Go withholds a certificate that the server's CA list does not cover, so
	// force it: the server itself must refuse it.
	foreignCert := must[tls.Certificate](t)(stranger.TLSCertificate())
	pinned := must[*grpc.ClientConn](t)(grpc.NewClient(addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		InsecureSkipVerify:   true,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &foreignCert, nil },
	}))))
	defer pinned.Close()
	if _, err := meshv1.NewClusterServiceClient(pinned).Join(t.Context(), &meshv1.JoinRequest{}); err == nil {
		t.Error("a certificate of a foreign CA was accepted for Join")
	}
	wrongNode, _ := newPool(t, client, at(addr), none)
	if err := inFlight(t, wrongNode, stranger.NodeID); status.Code(err) != codes.Unavailable {
		t.Errorf("server with another node ID: %v", err)
	}

	removed.m.Store(client.NodeID, true)
	if err := inFlight(t, pool, server.NodeID); !RefusedAsRemoved(err) {
		t.Errorf("removed node: %v", err)
	}
	conn := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID))
	stream := must[grpc.ClientStreamingClient[meshv1.InstallSnapshotRequest, meshv1.InstallSnapshotResponse]](t)(
		meshv1.NewRaftServiceClient(conn).InstallSnapshot(t.Context()))
	if _, err := stream.CloseAndRecv(); !RefusedAsRemoved(err) {
		t.Errorf("removed node, stream: %v", err)
	}
	if n := svc.calls.Load(); n != 1 {
		t.Errorf("handler ran %d times, want 1", n)
	}
}

func TestDialJoin(t *testing.T) {
	c := newCluster(t)
	addr, svc := serve(t, newIdentity(t, c), none)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	conn, err := DialJoin(ctx, addr, identity.NewToken(c.CACertDER))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := meshv1.NewClusterServiceClient(conn)
	if resp, err := client.Join(ctx, &meshv1.JoinRequest{}); err != nil || resp.ClusterId != "stranger" {
		t.Errorf("Join = %v, %v", resp, err)
	}
	if _, err := client.InFlight(ctx, &meshv1.InFlightRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("InFlight without a certificate: %v", err)
	}
	if _, err := meshv1.NewRaftServiceClient(conn).Propose(ctx, &meshv1.ProposeRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("Propose without a certificate: %v", err)
	}

	if _, err := DialJoin(ctx, addr, identity.NewToken(newCluster(t).CACertDER)); !errors.Is(err, identity.ErrWrongCA) {
		t.Errorf("wrong pin: %v", err)
	}
	if n := svc.joins.Load(); n != 1 {
		t.Errorf("Join reached the server %d times, want 1", n)
	}

	lis := must[net.Listener](t)(net.Listen("tcp", "127.0.0.1:0"))
	lis.Close()
	if _, err := DialJoin(ctx, lis.Addr().String(), identity.NewToken(c.CACertDER)); !errors.Is(err, ErrUnreachable) {
		t.Errorf("closed port: %v", err)
	}
}

// A server that shows the right CA certificate without owning a certificate
// signed by it must not get the token.
func TestDialJoinRejectsCopiedCA(t *testing.T) {
	c := newCluster(t)
	impostor := newIdentity(t, newCluster(t))
	impostor.CACertDER = c.CACertDER
	addr, svc := serve(t, impostor, none)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := DialJoin(ctx, addr, identity.NewToken(c.CACertDER)); !errors.Is(err, identity.ErrWrongCA) {
		t.Errorf("err = %v", err)
	}
	if svc.joins.Load() != 0 {
		t.Error("the impostor received the join request")
	}
}

func TestPoolFollowsAddressAndRemoval(t *testing.T) {
	c := newCluster(t)
	server, client := newIdentity(t, c), newIdentity(t, c)
	addr1, svc1 := serve(t, server, none)
	addr2, svc2 := serve(t, server, none)
	client.Seeds = []identity.Peer{{ID: server.NodeID, PeerAddr: addr1}}

	var registered atomic.Value
	var removed removedSet
	pool, _ := newPool(t, client, func(core.NodeID) (string, bool) {
		a, ok := registered.Load().(string)
		return a, ok
	}, removed.has)
	call := func() {
		t.Helper()
		if err := inFlight(t, pool, server.NodeID); err != nil {
			t.Fatal(err)
		}
	}
	call() // through the seed, as the registry is still empty
	first := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID))
	if again := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID)); again != first {
		t.Error("the connection is not shared")
	}
	registered.Store(addr2)
	call()
	if svc1.calls.Load() != 1 || svc2.calls.Load() != 1 {
		t.Errorf("calls = %d and %d, want 1 and 1", svc1.calls.Load(), svc2.calls.Load())
	}
	pool.Reset(server.NodeID)
	call()

	conn := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID))
	removed.m.Store(server.NodeID, true)
	pool.Prune()
	if _, err := meshv1.NewClusterServiceClient(conn).InFlight(t.Context(), &meshv1.InFlightRequest{}); status.Code(err) != codes.Canceled {
		t.Errorf("call on a pruned connection: %v", err)
	}
	if _, err := pool.Conn(server.NodeID); !errors.Is(err, core.ErrNodeUnknown) {
		t.Errorf("Conn to a removed node: %v", err)
	}
	if _, err := must[*Pool](t)(NewPool(PoolOptions{
		Identity: server, Removed: none, Fault: fault.NewSwitch(),
		Resolve: func(core.NodeID) (string, bool) { return "", false },
	})).Conn(client.NodeID); !errors.Is(err, core.ErrNodeUnknown) {
		t.Errorf("unknown node: %v", err)
	}
}

func TestServerRestartReconnectsQuickly(t *testing.T) {
	c := newCluster(t)
	server, client := newIdentity(t, c), newIdentity(t, c)
	start := func(addr string) (*Server, string) {
		srv := must[*Server](t)(NewServer(server, none))
		meshv1.RegisterClusterServiceServer(srv, &service{})
		lis := must[net.Listener](t)(net.Listen("tcp", addr))
		go srv.Serve(lis)
		return srv, lis.Addr().String()
	}
	srv, addr := start("127.0.0.1:0")
	pool, _ := newPool(t, client, at(addr), none)
	if err := inFlight(t, pool, server.NodeID); err != nil {
		t.Fatal(err)
	}
	srv.Stop()
	// Fail for a while so that the backoff reaches its maximum.
	for deadline := time.Now().Add(1500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if inFlight(t, pool, server.NodeID) == nil {
			t.Fatal("call to a stopped server succeeded")
		}
	}
	srv, _ = start(addr)
	defer srv.Stop()
	begin := time.Now()
	for inFlight(t, pool, server.NodeID) != nil {
		if time.Since(begin) > 5*time.Second {
			t.Fatal("not reconnected within 5 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("reconnected after %v", time.Since(begin))
}

func TestFaults(t *testing.T) {
	c := newCluster(t)
	server, client := newIdentity(t, c), newIdentity(t, c)
	addr, svc := serve(t, server, none)
	pool, sw := newPool(t, client, at(addr), none)
	conn := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID))
	raft := meshv1.NewRaftServiceClient(conn)
	set := func(r fault.Rule) {
		t.Helper()
		if err := sw.Set(server.NodeID, r); err != nil {
			t.Fatal(err)
		}
	}

	stream, err := raft.InstallSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&meshv1.InstallSnapshotRequest{LeaderId: string(client.NodeID)}); err != nil {
		t.Fatal(err)
	}
	set(fault.Rule{Block: true})
	if err := stream.Send(&meshv1.InstallSnapshotRequest{LeaderId: string(client.NodeID)}); !errors.Is(err, fault.ErrInjected) {
		t.Errorf("Send on an open stream: %v", err)
	}
	if _, err := stream.CloseAndRecv(); status.Code(err) != codes.Canceled {
		t.Errorf("stream after a lost message: %v", err)
	}
	if _, err := raft.InstallSnapshot(t.Context()); !errors.Is(err, fault.ErrInjected) || status.Code(err) != codes.Unavailable {
		t.Errorf("open while blocked: %v", err)
	}
	if err := inFlight(t, pool, server.NodeID); !errors.Is(err, fault.ErrInjected) || status.Code(err) != codes.Unavailable {
		t.Errorf("unary while blocked: %v", err)
	}
	if svc.calls.Load() != 0 {
		t.Error("a blocked call reached the server")
	}

	set(fault.Rule{DelayMS: 80})
	begin := time.Now()
	if err := inFlight(t, pool, server.NodeID); err != nil || time.Since(begin) < 80*time.Millisecond {
		t.Errorf("delayed call: %v after %v", err, time.Since(begin))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := meshv1.NewClusterServiceClient(conn).InFlight(ctx, &meshv1.InFlightRequest{}); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("deadline during the delay: %v", err)
	}

	sw.Clear()
	stream, err = raft.InstallSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := stream.Send(&meshv1.InstallSnapshotRequest{LeaderId: string(client.NodeID), Chunk: make([]byte, 5<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	if resp, err := stream.CloseAndRecv(); err != nil || resp.Term != 3 {
		t.Errorf("stream = %v, %v", resp, err)
	}
}

func TestSenderIsBoundToCertificate(t *testing.T) {
	c := newCluster(t)
	server, client := newIdentity(t, c), newIdentity(t, c)
	addr, _ := serve(t, server, none)
	pool, _ := newPool(t, client, at(addr), none)
	raft := meshv1.NewRaftServiceClient(must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID)))
	calls := map[string]func(id string) error{
		"RequestVote": func(id string) error {
			_, err := raft.RequestVote(t.Context(), &meshv1.RequestVoteRequest{CandidateId: id})
			return err
		},
		"AppendEntries": func(id string) error {
			_, err := raft.AppendEntries(t.Context(), &meshv1.AppendEntriesRequest{LeaderId: id})
			return err
		},
		"TimeoutNow": func(id string) error {
			_, err := raft.TimeoutNow(t.Context(), &meshv1.TimeoutNowRequest{LeaderId: id})
			return err
		},
		"InstallSnapshot": func(id string) error {
			stream, err := raft.InstallSnapshot(t.Context())
			if err != nil {
				return err
			}
			if err := stream.Send(&meshv1.InstallSnapshotRequest{LeaderId: id}); err != nil {
				return err
			}
			if err := stream.Send(&meshv1.InstallSnapshotRequest{}); err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			resp, err := stream.CloseAndRecv()
			if err == nil && resp.Term != 2 {
				t.Errorf("snapshot of %q: %d messages arrived", id, resp.Term)
			}
			return err
		},
	}
	for name, call := range calls {
		for _, id := range []string{"", string(server.NodeID)} {
			if err := call(id); status.Code(err) != codes.PermissionDenied || RefusedAsRemoved(err) {
				t.Errorf("%s in the name of %q: %v", name, id, err)
			}
		}
		// The test service does not implement the unary calls.
		if err := call(string(client.NodeID)); err != nil && status.Code(err) != codes.Unimplemented {
			t.Errorf("%s in its own name: %v", name, err)
		}
	}
}

func TestPoolRecoversFromOutdatedAddress(t *testing.T) {
	c := newCluster(t)
	server, client := newIdentity(t, c), newIdentity(t, c)
	gone := must[net.Listener](t)(net.Listen("tcp", "127.0.0.1:0"))
	gone.Close()
	addr, _ := serve(t, server, none)
	var known atomic.Value
	known.Store(gone.Addr().String())
	pool, _ := newPool(t, client, func(core.NodeID) (string, bool) { return known.Load().(string), true }, none)
	broken := func() {
		t.Helper()
		if err := inFlight(t, pool, server.NodeID); status.Code(err) != codes.Unavailable {
			t.Fatalf("call to the old address: %v", err)
		}
	}

	broken()
	old := must[grpc.ClientConnInterface](t)(pool.Conn(server.NodeID))
	known.Store(addr)
	pool.Prune() // ends calls that wait for the old address
	if _, err := meshv1.NewClusterServiceClient(old).InFlight(t.Context(), &meshv1.InFlightRequest{}); status.Code(err) != codes.Canceled {
		t.Errorf("call on the outdated connection: %v", err)
	}
	if err := inFlight(t, pool, server.NodeID); err != nil {
		t.Errorf("after the change: %v", err)
	}

	known.Store(gone.Addr().String())
	broken()
	pool.Hint(server.NodeID, addr)
	if err := inFlight(t, pool, server.NodeID); err != nil {
		t.Errorf("with a hint: %v", err)
	}
	// Once the registry changes, it is newer than the hint.
	known.Store("127.0.0.1:1")
	broken()
}

func BenchmarkConn(b *testing.B) {
	c, err := identity.NewCluster(time.Now())
	if err != nil {
		b.Fatal(err)
	}
	p, err := identity.NewPending()
	if err != nil {
		b.Fatal(err)
	}
	id, err := c.Issue(p, "n", time.Now())
	if err != nil {
		b.Fatal(err)
	}
	pool, err := NewPool(PoolOptions{Identity: id, Resolve: at("127.0.0.1:1"), Removed: none, Fault: fault.NewSwitch()})
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	for b.Loop() {
		if _, err := pool.Conn("x"); err != nil {
			b.Fatal(err)
		}
	}
}
