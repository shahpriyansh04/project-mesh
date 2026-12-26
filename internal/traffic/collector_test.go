package traffic

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// answerFunc is a peer: what it answers to Report.
type answerFunc func(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error)

func (f answerFunc) Invoke(ctx context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	resp, err := f(ctx, args.(*meshv1.ReportRequest))
	if err != nil {
		return err
	}
	proto.Merge(reply.(proto.Message), resp)
	return nil
}

func (answerFunc) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("not a unary call")
}

// fakeMesh is everything around the collector of node a.
type fakeMesh struct {
	core.Membership
	nodes  []core.Node
	copies []core.ServiceCopy
	dead   map[core.NodeID]bool
	peers  map[core.NodeID]answerFunc
}

func (m *fakeMesh) Nodes() []core.Node         { return m.nodes }
func (m *fakeMesh) Copies() []core.ServiceCopy { return m.copies }

func (m *fakeMesh) Liveness(id core.NodeID) core.Liveness {
	if m.dead[id] {
		return core.Dead
	}
	return core.Suspected // which is no reason not to ask
}

func (m *fakeMesh) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	if f, ok := m.peers[id]; ok {
		return f, nil
	}
	return nil, core.ErrNodeUnknown
}

func newFakeMesh(ids ...core.NodeID) *fakeMesh {
	m := &fakeMesh{dead: map[core.NodeID]bool{}, peers: map[core.NodeID]answerFunc{}}
	for _, id := range ids {
		m.nodes = append(m.nodes, core.Node{ID: id})
	}
	return m
}

func (m *fakeMesh) collector(r *Recorder, now func() time.Time) *Collector {
	return NewCollector(CollectorOptions{
		NodeID: "a", Recorder: r, Registry: m, Membership: m, Peers: m, Logger: slog.New(slog.DiscardHandler), Now: now,
	})
}

func collect(t *testing.T, c *Collector, window int) Summary {
	t.Helper()
	s, err := c.Collect(t.Context(), window)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// seriesOf returns a series of requests that took a millisecond each.
func seriesOf(requests, failed uint64) *meshv1.TrafficSeries {
	buckets := make([]uint64, latencyBucket(time.Millisecond)+1)
	buckets[len(buckets)-1] = requests
	return &meshv1.TrafficSeries{Requests: requests, Failed: failed, LatencyBuckets: buckets}
}

func always(r *meshv1.ReportResponse) answerFunc {
	return func(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error) { return r, nil }
}

func TestSummary(t *testing.T) {
	clock := newFakeClock()
	r := NewRecorder(clock.now)
	m := newFakeMesh("a", "b", "c")
	m.copies = []core.ServiceCopy{
		{ID: "b/pay", Service: "pay", NodeID: "b"}, {ID: "c/idle", Service: "idle", NodeID: "c"}, {ID: "c/pay", Service: "pay", NodeID: "c"},
	}
	m.dead["c"] = true
	m.peers["b"] = always(&meshv1.ReportResponse{
		CoveredSeconds: 5, Ingress: seriesOf(10, 1), Replayed: 4,
		Copies: []*meshv1.CopyTraffic{
			{CopyId: "b/pay", Series: seriesOf(10, 2)},
			{CopyId: "removed", Series: seriesOf(1000, 0)},
		},
	})
	for range 30 {
		r.Ingress(time.Millisecond, false, false)
		r.Sent("b/pay", time.Millisecond, false)
	}
	for range 20 {
		r.Sent("c/pay", time.Millisecond, true)
	}
	clock.advance(10 * time.Second)
	got := collect(t, m.collector(r, clock.now), 60)

	var one [latencyBuckets]uint64
	one[latencyBucket(time.Millisecond)] = 1
	latency, now := newLatency(&one), clock.now().UTC()
	share := func(f float64) *float64 { return &f }
	want := Summary{
		WindowSeconds: 60,
		Nodes: []NodeCoverage{
			{NodeID: "a", Reported: true, CoveredSeconds: 10, LastReport: &now},
			{NodeID: "b", Reported: true, CoveredSeconds: 5, LastReport: &now},
			{NodeID: "c"},
		},
		// Each node's requests are divided by the seconds that it covers.
		Ingress: EntryCounts{Rate{40, 5, 1}, 4, latency},
		Entries: []Entry{
			{"a", EntryCounts{Rate{30, 3, 0}, 0, latency}},
			{"b", EntryCounts{Rate{10, 2, 1}, 4, latency}},
		},
		Copies: []Copy{
			{"b/pay", "pay", "b", Rate{40, 5, 2}, share(40.0 / 60), latency},
			{"c/idle", "idle", "c", Rate{}, nil, Latency{}},
			{"c/pay", "pay", "c", Rate{20, 2, 20}, share(20.0 / 60), latency},
		},
		Links: []Link{{"a", "b", Rate{30, 3, 0}}, {"a", "c", Rate{20, 2, 20}}, {"b", "b", Rate{10, 2, 2}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %s\nwant %s", toJSON(t, got), toJSON(t, want))
	}
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestNothingToReport(t *testing.T) {
	m := newFakeMesh()
	got := toJSON(t, collect(t, m.collector(NewRecorder(time.Now), time.Now), 10))
	const want = `{"window_seconds":10,"nodes":[],` +
		`"ingress":{"requests":0,"per_second":0,"failed":0,"replayed":0,"p50_ms":null,"p95_ms":null},` +
		`"entries":[],"copies":[],"links":[]}`
	if got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestWindowIsChecked(t *testing.T) {
	r := NewRecorder(time.Now)
	c := newFakeMesh("a").collector(r, time.Now)
	for _, window := range []int{math.MinInt32, -1, 0, 61, math.MaxInt32} {
		if _, err := c.Collect(t.Context(), window); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("Collect(%d): %v", window, err)
		}
		_, err := NewServer(r).Report(t.Context(), &meshv1.ReportRequest{WindowSeconds: int32(window)})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("Report(%d): %v", window, err)
		}
	}
}

// Peers that fail, hang or are dead cost at most the timeout, and their counts
// are missing. When they last answered is remembered.
func TestPeersThatDoNotReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newFakeMesh("a", "dead", "gone", "hanging", "ok", "old")
		m.copies = []core.ServiceCopy{{ID: "x", Service: "x", NodeID: "a"}}
		good := &meshv1.ReportResponse{
			CoveredSeconds: 10, Ingress: seriesOf(1, 0), Copies: []*meshv1.CopyTraffic{{CopyId: "x", Series: seriesOf(1, 0)}},
		}
		for _, n := range m.nodes[1:] {
			m.peers[n.ID] = always(good)
		}
		c := m.collector(NewRecorder(time.Now), time.Now)
		if got := collect(t, c, 10); got.Ingress.Requests != 5 || got.Copies[0].Requests != 5 {
			t.Fatalf("got %+v", got)
		}
		first := time.Now()

		time.Sleep(5 * time.Second)
		m.dead["dead"] = true
		m.peers["dead"] = func(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
			t.Error("a dead node was asked")
			return good, nil
		}
		delete(m.peers, "gone")
		m.peers["old"] = func(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
			return nil, status.Error(codes.Unimplemented, "unknown service mesh.v1.TrafficService")
		}
		m.peers["hanging"] = func(ctx context.Context, _ *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		start := time.Now()
		got := collect(t, c, 10)
		if took := time.Since(start); took != peerTimeout {
			t.Errorf("it took %s, want %s", took, peerTimeout)
		}
		if got.Ingress.Requests != 1 || got.Copies[0].Requests != 1 || len(got.Entries) != 2 {
			t.Errorf("counts of silent nodes are included: %+v", got)
		}
		for _, n := range got.Nodes {
			reported := n.NodeID == "a" || n.NodeID == "ok"
			if n.Reported != reported || n.LastReport == nil || n.LastReport.Equal(first) == reported {
				t.Errorf("%+v, last report %v", n, n.LastReport)
			}
		}

		// A node that leaves and one that never answered have no last report.
		m.nodes = []core.Node{{ID: "a"}, {ID: "new"}}
		time.Sleep(2 * time.Second)
		if got := collect(t, c, 10); got.Nodes[1].LastReport != nil || len(c.lastReport) != 1 {
			t.Errorf("got %+v, remembered %v", got.Nodes, c.lastReport)
		}
	})
}

func TestCallersShareAResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newFakeMesh("a", "b")
		var asked atomic.Int32
		m.peers["b"] = func(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
			asked.Add(1)
			time.Sleep(200 * time.Millisecond)
			return &meshv1.ReportResponse{}, nil
		}
		c := m.collector(NewRecorder(time.Now), time.Now)

		// The first caller leaves. The others still get their answer.
		leaving, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = c.Collect(leaving, 10) })
		synctest.Wait()
		cancel()
		impatient, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		wg.Go(func() {
			if _, err := c.Collect(impatient, 10); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("a caller out of time got %v", err)
			}
		})
		for range 20 {
			wg.Go(func() {
				if got := collect(t, c, 10); !got.Nodes[1].Reported {
					t.Errorf("got %+v", got.Nodes)
				}
			})
		}
		wg.Wait()
		for _, tt := range []struct {
			wait   time.Duration
			window int
			want   int32
		}{{0, 10, 1}, {0, 60, 2}, {500 * time.Millisecond, 10, 2}, {time.Second, 10, 3}} {
			time.Sleep(tt.wait)
			collect(t, c, tt.window)
			if asked.Load() != tt.want {
				t.Errorf("after %s with window %d: the peer was asked %d times, want %d", tt.wait, tt.window, asked.Load(), tt.want)
			}
		}
	})
}

func TestBadPeerData(t *testing.T) {
	copies := func(c ...*meshv1.CopyTraffic) *meshv1.ReportResponse {
		return &meshv1.ReportResponse{CoveredSeconds: 10, Copies: c}
	}
	with := func(s *meshv1.TrafficSeries) *meshv1.ReportResponse {
		return &meshv1.ReportResponse{CoveredSeconds: 10, Ingress: s}
	}
	for name, resp := range map[string]*meshv1.ReportResponse{
		"covers too much":           {CoveredSeconds: 11},
		"covers a negative time":    {CoveredSeconds: -1},
		"requests in no time":       {Ingress: seriesOf(1, 0)},
		"more replays than all":     {CoveredSeconds: 10, Ingress: seriesOf(1, 0), Replayed: 2},
		"more failures than all":    with(seriesOf(1, 2)),
		"absurd number":             with(seriesOf(math.MaxUint64, 0)),
		"too many buckets":          with(&meshv1.TrafficSeries{LatencyBuckets: make([]uint64, latencyBuckets+1)}),
		"latencies missing":         with(&meshv1.TrafficSeries{Requests: 1}),
		"latencies without request": with(&meshv1.TrafficSeries{LatencyBuckets: []uint64{1}}),
		"latencies that overflow":   with(&meshv1.TrafficSeries{Requests: 1, LatencyBuckets: []uint64{math.MaxUint64, 2}}),
		"a copy twice":              copies(&meshv1.CopyTraffic{CopyId: "x", Series: seriesOf(1, 0)}, &meshv1.CopyTraffic{CopyId: "x"}),
		"a bad copy":                copies(&meshv1.CopyTraffic{CopyId: "x", Series: seriesOf(1, 2)}),
	} {
		t.Run(name, func(t *testing.T) {
			m := newFakeMesh("a", "b")
			m.copies = []core.ServiceCopy{{ID: "x", Service: "x", NodeID: "b"}}
			m.peers["b"] = always(resp)
			got := collect(t, m.collector(NewRecorder(time.Now), time.Now), 10)
			if got.Nodes[1].Reported || got.Ingress.Requests != 0 || got.Copies[0].Requests != 0 {
				t.Errorf("it was accepted: %s", toJSON(t, got))
			}
		})
	}
	for name, resp := range map[string]*meshv1.ReportResponse{"empty": {}, "nil copy": copies(nil)} {
		if _, err := checkReport(resp, 10, map[core.CopyID]bool{"x": true}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A peer must not be able to fill the memory with copies that do not exist.
func TestOnlyRegisteredCopiesAreKept(t *testing.T) {
	raw := &meshv1.ReportResponse{CoveredSeconds: 10}
	add := func(id string, requests uint64) {
		raw.Copies = append(raw.Copies, &meshv1.CopyTraffic{CopyId: id, Series: seriesOf(requests, 0)})
	}
	add("busy", 3)
	add("idle", 0)
	for i := range 100_000 {
		add(strconv.Itoa(i), 1)
	}
	add("0", 1) // not even looked at twice
	got, err := checkReport(raw, 10, map[core.CopyID]bool{"busy": true, "idle": true, "unmentioned": true})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.copies) != 1 || got.copies["busy"].requests != 3 {
		t.Errorf("%d copies are kept, want only the busy one", len(got.copies))
	}
}

// Over a real connection an oversized answer is refused, and so is a node that
// does not know the service yet.
func TestOverTheWire(t *testing.T) {
	clock := newFakeClock()
	r := NewRecorder(clock.now)
	r.Ingress(3*time.Millisecond, false, false)
	clock.advance(time.Second)
	huge := make([]*meshv1.CopyTraffic, 1000)
	for i := range huge {
		huge[i] = &meshv1.CopyTraffic{CopyId: string(make([]byte, 8<<10))}
	}
	for name, tt := range map[string]struct {
		impl     meshv1.TrafficServiceServer
		reported bool
	}{
		"good": {NewServer(r), true}, "old version": {nil, false}, "too large": {tooLarge{copies: huge}, false},
	} {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer()
			if tt.impl != nil {
				meshv1.RegisterTrafficServiceServer(srv, tt.impl)
			}
			done := make(chan error, 1)
			go func() { done <- srv.Serve(listener) }()
			conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithNoProxy(),
				grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = conn.Close()
				srv.Stop()
				<-done
			})
			m := newFakeMesh("a", "b")
			got := collect(t, m.collectorOver(conn), 10)
			if got.Nodes[1].Reported != tt.reported || tt.reported && got.Ingress.Requests != 1 {
				t.Errorf("got %s", toJSON(t, got))
			}
		})
	}
}

type tooLarge struct {
	meshv1.UnimplementedTrafficServiceServer
	copies []*meshv1.CopyTraffic
}

func (s tooLarge) Report(context.Context, *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
	return &meshv1.ReportResponse{Copies: s.copies}, nil
}

type onePeer struct{ grpc.ClientConnInterface }

func (p onePeer) Conn(core.NodeID) (grpc.ClientConnInterface, error) { return p, nil }

func (m *fakeMesh) collectorOver(conn grpc.ClientConnInterface) *Collector {
	c := m.collector(NewRecorder(time.Now), time.Now)
	c.opts.Peers = onePeer{conn}
	return c
}
