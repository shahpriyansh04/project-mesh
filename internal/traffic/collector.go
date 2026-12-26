package traffic

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	// peerTimeout keeps a node that hangs from holding up the answers of the others.
	peerTimeout = time.Second
	// reuseFor is how long a result serves later callers.
	reuseFor = time.Second
	// maxReport leaves room for thousands of copies.
	maxReport = 4 << 20
	// maxRate is the number of requests per second beyond which a count is
	// taken for nonsense. It also keeps every sum far from an overflow.
	maxRate = 10_000_000
)

// Registry lists the nodes and copies of the mesh, each in a stable order.
type Registry interface {
	Nodes() []core.Node
	Copies() []core.ServiceCopy
}

// CollectorOptions holds what a Collector needs. All fields are required.
type CollectorOptions struct {
	NodeID     core.NodeID
	Recorder   *Recorder // of this node
	Registry   Registry
	Membership core.Membership
	Peers      core.PeerConns
	Logger     *slog.Logger
	Now        func() time.Time
}

// Collector gathers the counts of all nodes. It is safe for concurrent use.
// Create it with NewCollector.
type Collector struct {
	opts CollectorOptions

	mu         sync.Mutex
	latest     map[int]*gathering // by window
	lastReport map[core.NodeID]time.Time
}

// gathering is one round of questions. Its summary is set once done is closed.
type gathering struct {
	started time.Time
	done    chan struct{}
	summary Summary
}

// NewCollector returns a collector that has not asked anybody yet.
func NewCollector(opts CollectorOptions) *Collector {
	return &Collector{opts: opts, latest: map[int]*gathering{}, lastReport: map[core.NodeID]time.Time{}}
}

// Collect returns the requests of the last window seconds in the whole mesh.
// Callers share a result that is at most a second old. They must not change it.
func (c *Collector) Collect(ctx context.Context, window int) (Summary, error) {
	if window < 1 || window > maxWindow {
		return Summary{}, fmt.Errorf("%w: the window must be 1 to %d seconds", core.ErrInvalid, maxWindow)
	}
	c.mu.Lock()
	g := c.latest[window]
	mine := g == nil || c.opts.Now().Sub(g.started) >= reuseFor
	if mine {
		g = &gathering{started: c.opts.Now(), done: make(chan struct{})}
		c.latest[window] = g
	}
	c.mu.Unlock()
	if mine {
		// Others may wait for this round, so it goes on if this caller leaves.
		c.gather(context.WithoutCancel(ctx), window, g)
	}
	select {
	case <-g.done:
		return g.summary, nil
	case <-ctx.Done():
		return Summary{}, fmt.Errorf("gather traffic: %w", ctx.Err())
	}
}

func (c *Collector) gather(ctx context.Context, window int, g *gathering) {
	defer close(g.done)
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	nodes, copies := c.opts.Registry.Nodes(), c.opts.Registry.Copies()
	registered := make(map[core.CopyID]bool, len(copies))
	for _, s := range copies {
		registered[s.ID] = true
	}
	reports := make([]*report, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Go(func() {
			raw, err := c.ask(ctx, n.ID, window)
			if err == nil {
				reports[i], err = checkReport(raw, window, registered)
			}
			if err != nil {
				c.opts.Logger.Debug("a node did not report its traffic", "node", n.ID, "err", err)
			}
		})
	}
	wg.Wait()
	g.summary = summarize(window, nodes, copies, reports)
	c.noteReports(g.summary.Nodes)
}

var errDead = errors.New("the node is dead")

func (c *Collector) ask(ctx context.Context, id core.NodeID, window int) (*meshv1.ReportResponse, error) {
	if id == c.opts.NodeID {
		return c.opts.Recorder.Report(window), nil
	}
	if c.opts.Membership.Liveness(id) == core.Dead {
		return nil, errDead
	}
	conn, err := c.opts.Peers.Conn(id)
	if err != nil {
		return nil, err
	}
	return meshv1.NewTrafficServiceClient(conn).Report(ctx,
		&meshv1.ReportRequest{WindowSeconds: int32(window)}, //nolint:gosec // checked to be at most 60
		grpc.MaxCallRecvMsgSize(maxReport))
}

// noteReports remembers and fills in when each node reported last. Nodes that
// are no longer registered are forgotten.
func (c *Collector) noteReports(nodes []NodeCoverage) {
	now := c.opts.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	known := make(map[core.NodeID]time.Time, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		at, ok := c.lastReport[n.NodeID]
		if n.Reported {
			at, ok = now, true
		}
		if ok {
			known[n.NodeID], n.LastReport = at, &at
		}
	}
	c.lastReport = known
}

// report is a checked ReportResponse.
type report struct {
	covered  int
	replayed uint64
	ingress  counts
	copies   map[core.CopyID]counts // registered ones with requests
}

// checkReport refuses what a sound node cannot have counted. It skips copies
// that are not registered, so that a peer cannot fill the memory with made-up
// ones.
func checkReport(raw *meshv1.ReportResponse, window int, registered map[core.CopyID]bool) (*report, error) {
	covered := int(raw.GetCoveredSeconds())
	if covered < 0 || covered > window {
		return nil, fmt.Errorf("it covers %d of %d seconds", covered, window)
	}
	ingress, err := checkSeries(raw.GetIngress(), covered)
	if err != nil {
		return nil, fmt.Errorf("ingress: %w", err)
	}
	if raw.GetReplayed() > ingress.requests {
		return nil, errors.New("more replays than requests")
	}
	out := &report{
		covered: covered, replayed: raw.GetReplayed(), ingress: ingress,
		copies: map[core.CopyID]counts{},
	}
	for _, c := range raw.GetCopies() {
		id := core.CopyID(c.GetCopyId())
		if !registered[id] {
			continue
		}
		if _, twice := out.copies[id]; twice {
			return nil, fmt.Errorf("copy %q is listed twice", id)
		}
		sent, err := checkSeries(c.GetSeries(), covered)
		if err != nil {
			return nil, fmt.Errorf("copy %q: %w", id, err)
		}
		if sent.requests > 0 {
			out.copies[id] = sent
		}
	}
	return out, nil
}

func checkSeries(raw *meshv1.TrafficSeries, covered int) (counts, error) {
	limit := uint64(covered) * maxRate //nolint:gosec // checked not to be negative
	out := counts{requests: raw.GetRequests(), failed: raw.GetFailed()}
	if out.requests > limit || out.failed > out.requests || len(raw.GetLatencyBuckets()) > latencyBuckets {
		return counts{}, errors.New("impossible counts")
	}
	copy(out.latency[:], raw.GetLatencyBuckets())
	left := out.requests
	for _, n := range out.latency {
		if n > left {
			return counts{}, errors.New("more latencies than requests")
		}
		left -= n
	}
	if left != 0 {
		return counts{}, errors.New("fewer latencies than requests")
	}
	return out, nil
}
