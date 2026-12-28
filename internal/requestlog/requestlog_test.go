package requestlog

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// peer is what a node answers to ListRequests.
type peer func(context.Context, *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error)

// Invoke sends the answer through the wire format, which refuses what gRPC would.
func (p peer) Invoke(ctx context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	resp, err := p(ctx, args.(*meshv1.ListRequestsRequest))
	if err != nil {
		return err
	}
	raw, err := proto.Marshal(resp)
	if err != nil {
		return err
	}
	return proto.Unmarshal(raw, reply.(proto.Message))
}

func (peer) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("not a unary call")
}

type fakeMesh struct {
	core.Membership
	nodes []core.Node
	dead  core.NodeID
	peers map[core.NodeID]peer
}

func (m *fakeMesh) Nodes() []core.Node { return m.nodes }

func (m *fakeMesh) Liveness(id core.NodeID) core.Liveness {
	if id == m.dead {
		return core.Dead
	}
	return core.Suspected // which is no reason not to ask
}

func (m *fakeMesh) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	if p, ok := m.peers[id]; ok {
		return p, nil
	}
	return nil, core.ErrNodeUnknown
}

func newMesh(ids ...core.NodeID) *fakeMesh {
	m := &fakeMesh{peers: map[core.NodeID]peer{}}
	for _, id := range ids {
		m.nodes = append(m.nodes, core.Node{ID: id})
	}
	return m
}

func (m *fakeMesh) collector(self core.NodeID, bus *events.Bus) *Collector {
	return NewCollector(CollectorOptions{
		NodeID: self, Events: bus, Registry: m, Membership: m, Peers: m, Logger: slog.New(slog.DiscardHandler),
	})
}

func paths(l Log) []string {
	out := []string{}
	for _, e := range l.Events {
		out = append(out, string(e.NodeID)+e.Request.Path)
	}
	return out
}

func TestEveryNodeShowsTheSame(t *testing.T) {
	now := time.Unix(1000, 0)
	opts := events.Options{History: 10, PerSecond: 10, Now: func() time.Time { return now }}
	buses := map[core.NodeID]*events.Bus{"a": events.NewBus(opts), "b": events.NewBus(opts)}
	m := newMesh("a", "b")
	for id, bus := range buses {
		m.peers[id] = NewServer(bus).ListRequests
	}
	full := events.Request{
		Method: "POST", Service: "pay", Path: "/1", Status: 201, DurationMS: 1.5, Copy: "b/pay/x",
		Retried: true, Protected: true, Replayed: true, State: core.RecordCompleted,
	}
	buses["b"].PublishRequest(full)
	buses["a"].PublishRequest(events.Request{Path: "/2"}) // at the same time
	now = now.Add(time.Second)
	buses["b"].Publish(events.TypeRaft, "not a request")
	buses["b"].PublishRequest(events.Request{Path: "/3"})
	now = now.Add(time.Second)
	buses["a"].PublishRequest(events.Request{Path: "/4"})

	atA, atB := m.collector("a", buses["a"]).Collect(t.Context(), 10), m.collector("b", buses["b"]).Collect(t.Context(), 10)
	if !reflect.DeepEqual(atA, atB) {
		t.Errorf("a shows %+v\nb shows %+v", atA, atB)
	}
	if got, want := paths(atA), []string{"a/4", "b/3", "a/2", "b/1"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := *atA.Events[3].Request; got != full {
		t.Errorf("got %+v, want %+v", got, full)
	}
	// The limit is per node: the newest one of each.
	if got := paths(m.collector("a", buses["a"]).Collect(t.Context(), 1)); !slices.Equal(got, []string{"a/4", "b/3"}) {
		t.Errorf("with limit 1 got %v", got)
	}
}

func TestPeersThatDoNotReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMesh("a", "dead", "gone", "hanging", "ok", "old")
		m.dead = "dead"
		good := func(context.Context, *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error) {
			return &meshv1.ListRequestsResponse{Requests: []*meshv1.LoggedRequest{{Path: "/x"}}}, nil
		}
		m.peers["dead"], m.peers["ok"] = good, good
		m.peers["old"] = func(context.Context, *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error) {
			return nil, status.Error(codes.Unimplemented, "unknown service")
		}
		m.peers["hanging"] = func(ctx context.Context, _ *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		start := time.Now()
		got := m.collector("a", events.NewBus(events.DefaultOptions())).Collect(t.Context(), 10)
		if took := time.Since(start); took != peerTimeout {
			t.Errorf("it took %s, want %s", took, peerTimeout)
		}
		if !slices.Equal(paths(got), []string{"ok/x"}) {
			t.Errorf("got %v", paths(got))
		}
		for _, n := range got.Nodes {
			if want := n.NodeID == "a" || n.NodeID == "ok"; n.Reported != want {
				t.Errorf("%s: reported = %v", n.NodeID, n.Reported)
			}
		}
	})
}

// A client chooses the path. It must not keep the other requests from arriving.
func TestHostilePaths(t *testing.T) {
	bus := events.NewBus(events.DefaultOptions())
	bus.PublishRequest(events.Request{Path: "/\xff"})
	bus.PublishRequest(events.Request{Path: "/" + strings.Repeat("ä", 1<<20)})
	bus.PublishRequest(events.Request{Path: "/fine"})
	m := newMesh("b")
	m.peers["b"] = NewServer(bus).ListRequests
	got := m.collector("a", nil).Collect(t.Context(), 10)
	if len(got.Events) != 3 || got.Events[0].Request.Path != "/fine" || got.Events[2].Request.Path != "/\uFFFD" {
		t.Fatalf("got %d requests, nodes %+v", len(got.Events), got.Nodes)
	}
	if n := len(got.Events[1].Request.Path); n > maxText+10 {
		t.Errorf("a path of %d bytes was sent", n)
	}
}

func TestBadPeerData(t *testing.T) {
	for name, list := range map[string][]*meshv1.LoggedRequest{
		"too many": {{}, {}, {}},
		"NaN":      {{DurationMs: math.NaN()}},
		"infinite": {{DurationMs: math.Inf(1)}},
		"negative": {{DurationMs: -1}},
	} {
		m := newMesh("b")
		m.peers["b"] = func(context.Context, *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error) {
			return &meshv1.ListRequestsResponse{Requests: list}, nil
		}
		if got := m.collector("a", nil).Collect(t.Context(), 2); got.Nodes[0].Reported || len(got.Events) != 0 {
			t.Errorf("%s: it was accepted: %+v", name, got)
		}
	}
	// Any time that fits can be encoded.
	for _, at := range []int64{math.MinInt64, math.MaxInt64} {
		list, err := entries("b", &meshv1.ListRequestsResponse{Requests: []*meshv1.LoggedRequest{{TimeUnixNano: at}}}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := json.Marshal(list); err != nil {
			t.Error(err)
		}
	}
	for _, limit := range []int32{-1, 0, maxLimit + 1} {
		_, err := NewServer(nil).ListRequests(t.Context(), &meshv1.ListRequestsRequest{Limit: limit})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
}
