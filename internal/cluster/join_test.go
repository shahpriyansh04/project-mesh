package cluster

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
)

func pending(t *testing.T) identity.Pending {
	t.Helper()
	p, err := identity.NewPending()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func token(t *testing.T, n *testNode) string {
	t.Helper()
	tok, _, err := n.CreateToken(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func params(t *testing.T, via *testNode, name string) JoinParams {
	t.Helper()
	return JoinParams{
		Addr: via.addr, Token: token(t, via), Pending: pending(t), Name: name, Version: "1.4.9",
		PeerAddr: "127.0.0.1:7001", GossipAddr: "127.0.0.1:7002",
	}
}

func TestJoinPromoteAndRepeat(t *testing.T) {
	w, nodes := newWorld(t, 1)
	leader := nodes[0]
	lis := listen(t)
	p := params(t, leader, "second")
	p.PeerAddr = lis.Addr().String()
	id, err := RequestJoin(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if len(id.Seeds) != 1 || id.Seeds[0].ID != leader.id || id.ClusterID != w.cluster.ID {
		t.Errorf("identity = %+v", id)
	}
	reg, ok := leader.store.Node(id.NodeID)
	if !ok || reg.Name != "second" || reg.PeerAddr != p.PeerAddr {
		t.Errorf("registered = %+v, %v", reg, ok)
	}
	second := w.start(id, lis)
	w.catchUp(second)
	eventually(t, "the new node votes", func() bool { return len(w.voters()) == 2 })

	// The third joins through a follower, loses its reply and asks again.
	p = params(t, second, "third")
	first, err := RequestJoin(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	w.advance(time.Hour) // even after the token has expired
	again, err := RequestJoin(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if again.NodeID != first.NodeID || len(leader.store.Nodes()) != 3 || again.Seeds[0].ID != leader.id {
		t.Errorf("repeated join: %+v", again)
	}
	thief := p
	thief.Name, thief.Pending = "thief", pending(t)
	if _, err := RequestJoin(t.Context(), thief); !errors.Is(err, ErrTokenUsed) {
		t.Errorf("token used by a second node: %v", err)
	}
}

func TestJoinErrors(t *testing.T) {
	w, nodes := newWorld(t, 2)
	removedID := pending(t)
	if err := nodes[0].client.UpsertNode(t.Context(), core.Node{ID: removedID.NodeID, Name: "gone"}); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].client.DeleteNode(t.Context(), removedID.NodeID); err != nil {
		t.Fatal(err)
	}
	stranger, err := identity.NewCluster(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	closed := listen(t)
	closed.Close()
	tests := map[string]struct {
		change func(*JoinParams)
		want   error
	}{
		"expired token":       {func(*JoinParams) { w.advance(11 * time.Minute) }, ErrTokenExpired},
		"unknown token":       {func(p *JoinParams) { p.Token = identity.NewToken(w.cluster.CACertDER).Encode() }, ErrTokenUnknown},
		"malformed token":     {func(p *JoinParams) { p.Token = "x" }, core.ErrInvalid},
		"other cluster":       {func(p *JoinParams) { p.Token = identity.NewToken(stranger.CACertDER).Encode() }, identity.ErrWrongCA},
		"version mismatch":    {func(p *JoinParams) { p.Version = "1.5.0" }, ErrVersionMismatch},
		"name taken":          {func(p *JoinParams) { p.Name = "node-1" }, ErrNameTaken},
		"bad name":            {func(p *JoinParams) { p.Name = "Bad Name" }, core.ErrInvalid},
		"removed ID":          {func(p *JoinParams) { p.Pending = removedID }, ErrNodeRemoved},
		"unreachable member":  {func(p *JoinParams) { p.Addr = closed.Addr().String() }, rpc.ErrUnreachable},
		"unspecified address": {func(p *JoinParams) { p.PeerAddr = "0.0.0.0:7443" }, core.ErrInvalid},
	}
	for name, tt := range tests {
		for i, via := range []string{"leader", "follower"} {
			t.Run(name+" via "+via, func(t *testing.T) {
				w.advance(0)
				p := params(t, nodes[i], "newcomer")
				tt.change(&p)
				if _, err := RequestJoin(t.Context(), p); !errors.Is(err, tt.want) {
					t.Errorf("err = %v, want %v", err, tt.want)
				}
			})
		}
	}
	if n := len(nodes[0].store.Nodes()); n != 2 {
		t.Errorf("%d nodes are registered after failed joins", n)
	}
}

func TestTokenSurvivesFixableErrors(t *testing.T) {
	_, nodes := newWorld(t, 1)
	p := params(t, nodes[0], "node-0")
	if _, err := RequestJoin(t.Context(), p); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("err = %v", err)
	}
	p.Name, p.Pending = "better", pending(t)
	if _, err := RequestJoin(t.Context(), p); err != nil {
		t.Errorf("the token was used up by a refused join: %v", err)
	}
}

func TestJoinWaitsForLeader(t *testing.T) {
	w, nodes := newWorld(t, 3)
	p := params(t, nodes[1], "newcomer")
	w.with(func() { w.leader = "" })
	done := make(chan error, 1)
	go func() { _, err := RequestJoin(context.WithoutCancel(t.Context()), p); done <- err }()
	select {
	case err := <-done:
		t.Fatalf("join ended without a leader: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	w.with(func() { w.leader = nodes[2].id })
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// The server must not rely on the checks of RequestJoin.
func TestServerValidatesRequest(t *testing.T) {
	_, nodes := newWorld(t, 1)
	n := nodes[0]
	me := pending(t)
	csr, err := me.CSR()
	if err != nil {
		t.Fatal(err)
	}
	remote := peer.NewContext(t.Context(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 9), Port: 1}})
	good := func() *meshv1.JoinRequest {
		return &meshv1.JoinRequest{
			Token: token(t, n), NodeId: string(me.NodeID), Name: "x", Version: version,
			PeerAddr: "192.0.2.9:1", GossipAddr: "laptop.local:2", CsrDer: csr,
		}
	}
	for name, change := range map[string]func(*meshv1.JoinRequest){
		"loopback from afar": func(r *meshv1.JoinRequest) { r.PeerAddr = "127.0.0.1:7443" },
		"localhost":          func(r *meshv1.JoinRequest) { r.GossipAddr = "localhost:7443" },
		"no port":            func(r *meshv1.JoinRequest) { r.PeerAddr = "192.0.2.9" },
		"port 0":             func(r *meshv1.JoinRequest) { r.PeerAddr = "192.0.2.9:0" },
		"empty host":         func(r *meshv1.JoinRequest) { r.PeerAddr = ":7443" },
		"bad host":           func(r *meshv1.JoinRequest) { r.PeerAddr = "a/b:7443" },
		"multicast":          func(r *meshv1.JoinRequest) { r.PeerAddr = "224.0.0.1:7443" },
		"ID of another node": func(r *meshv1.JoinRequest) { r.NodeId = string(n.id) },
		"no CSR":             func(r *meshv1.JoinRequest) { r.CsrDer = nil },
		"empty":              func(r *meshv1.JoinRequest) { *r = meshv1.JoinRequest{Version: version} },
	} {
		r := good()
		change(r)
		if _, err := (service{m: n.Manager}).Join(remote, r); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := (service{m: n.Manager}).Join(remote, good()); err != nil {
		t.Error(err)
	}
}

func TestCompatible(t *testing.T) {
	for _, tt := range []struct {
		a, b string
		want bool
	}{
		{"1.2.3", "1.2.9", true}, {"v1.2.3", "1.2", true}, {"1.2.3", "1.3.3", false},
		{"2.2.3", "1.2.3", false}, {"dev", "dev", true}, {"dev", "1.2.3", false}, {"1.2", "", false}, {"1.x.1", "1.x.2", false},
	} {
		if got := compatible(tt.a, tt.b); got != tt.want {
			t.Errorf("compatible(%q, %q) = %v", tt.a, tt.b, got)
		}
	}
}
