package raft

import (
	"bytes"
	"io"
	"testing"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// BenchmarkPropose commits through three nodes over gRPC on this machine, with
// real syncs.
func BenchmarkPropose(b *testing.B) {
	peers := &grpcPeers{conns: map[core.NodeID]*grpc.ClientConn{}}
	nodes := map[core.NodeID]*Raft{}
	for _, id := range []core.NodeID{"a", "b", "c"} {
		r, err := New(Options{ID: id, Dir: b.TempDir(), Peers: peers, StateMachine: discard{}})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = r.Close() })
		if id == "a" {
			if err := r.Bootstrap(); err != nil {
				b.Fatal(err)
			}
		}
		if err := r.Start(); err != nil {
			b.Fatal(err)
		}
		_, addr := serve(b, r.Register)
		peers.add(b, id, addr)
		nodes[id] = r
	}
	for _, id := range []core.NodeID{"b", "c"} {
		if _, err := nodes["a"].waitForLeader(b.Context()); err != nil {
			b.Fatal(err)
		}
		if err := nodes["a"].AddNonvoter(b.Context(), id, ""); err != nil {
			b.Fatal(err)
		}
		if err := nodes["a"].PromoteVoter(b.Context(), id); err != nil {
			b.Fatal(err)
		}
	}
	cmd := make([]byte, 300)
	b.Run("serial", func(b *testing.B) {
		for b.Loop() {
			if _, err := nodes["a"].Propose(b.Context(), cmd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.SetParallelism(64)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := nodes["a"].Propose(b.Context(), cmd); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("barrier on follower", func(b *testing.B) {
		for b.Loop() {
			if err := nodes["b"].Barrier(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// discard is a state machine without state.
type discard struct{}

func (discard) Apply(uint64, []byte) []byte { return nil }
func (discard) Snapshot() io.WriterTo       { return &bytes.Buffer{} }
func (discard) Restore(io.Reader) error     { return nil }
