// Package requestlog gathers the recent requests of all nodes on demand. Each
// node keeps only those that entered the mesh through it.
package requestlog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	// peerTimeout keeps a node that hangs from holding up the answers of the others.
	peerTimeout = time.Second
	// maxAnswer leaves room for a full history of the longest texts.
	maxAnswer = 4 << 20
)

// Registry lists the nodes of the mesh in a stable order.
type Registry interface {
	Nodes() []core.Node
}

// CollectorOptions holds what a Collector needs. All fields are required.
type CollectorOptions struct {
	NodeID     core.NodeID
	Events     *events.Bus // of this node
	Registry   Registry
	Membership core.Membership
	Peers      core.PeerConns
	Logger     *slog.Logger
}

// Collector gathers the recent requests of all nodes. It is safe for
// concurrent use. Create it with NewCollector.
type Collector struct{ opts CollectorOptions }

// NewCollector returns a Collector.
func NewCollector(opts CollectorOptions) *Collector { return &Collector{opts: opts} }

// Entry is one request and the node it entered the mesh through.
type Entry struct {
	NodeID core.NodeID `json:"node_id"`
	events.Event
}

// Coverage says whether the requests of a node are part of a Log.
type Coverage struct {
	NodeID   core.NodeID `json:"node_id"`
	Reported bool        `json:"reported"`
}

// Log is the recent requests of the whole mesh.
type Log struct {
	Nodes []Coverage `json:"nodes"`
	// Events are newest first, by the clocks of the nodes they come from.
	Events []Entry `json:"events"`
}

// Collect returns up to limit requests of every node. The limit is per node, so
// that neither a busy node nor a clock that is wrong hides the others.
func (c *Collector) Collect(ctx context.Context, limit int) Log {
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	nodes := c.opts.Registry.Nodes()
	found := make([][]Entry, len(nodes))
	out := Log{Nodes: make([]Coverage, len(nodes)), Events: []Entry{}}
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Go(func() {
			raw, err := c.ask(ctx, n.ID, limit)
			if err == nil {
				found[i], err = entries(n.ID, raw, limit)
			}
			out.Nodes[i] = Coverage{NodeID: n.ID, Reported: err == nil}
			if err != nil {
				c.opts.Logger.Debug("a node did not report its requests", "node", n.ID, "err", err)
			}
		})
	}
	wg.Wait()
	for _, list := range found {
		out.Events = append(out.Events, list...)
	}
	// Every node must show the same order, also for equal times.
	slices.SortFunc(out.Events, func(a, b Entry) int {
		return cmp.Or(b.Time.Compare(a.Time), cmp.Compare(a.NodeID, b.NodeID), cmp.Compare(b.Seq, a.Seq))
	})
	return out
}

var errDead = errors.New("the node is dead")

func (c *Collector) ask(ctx context.Context, id core.NodeID, limit int) (*meshv1.ListRequestsResponse, error) {
	if id == c.opts.NodeID {
		return recent(c.opts.Events, limit), nil
	}
	if c.opts.Membership.Liveness(id) == core.Dead {
		return nil, errDead
	}
	conn, err := c.opts.Peers.Conn(id)
	if err != nil {
		return nil, err
	}
	return meshv1.NewRequestLogServiceClient(conn).ListRequests(ctx,
		&meshv1.ListRequestsRequest{Limit: int32(min(limit, maxLimit))}, //nolint:gosec // at most maxLimit
		grpc.MaxCallRecvMsgSize(maxAnswer))
}

// entries checks what a node answered.
func entries(id core.NodeID, raw *meshv1.ListRequestsResponse, limit int) ([]Entry, error) {
	if len(raw.GetRequests()) > limit {
		return nil, fmt.Errorf("it sent %d requests, asked for %d", len(raw.GetRequests()), limit)
	}
	out := make([]Entry, 0, len(raw.GetRequests()))
	for _, r := range raw.GetRequests() {
		took := r.GetDurationMs()
		if !(took >= 0 && took <= maxDurationMS) { // also refuses NaN, which JSON can not hold
			return nil, errors.New("impossible duration")
		}
		out = append(out, Entry{NodeID: id, Event: events.Event{
			Seq: r.GetSeq(), Time: time.Unix(0, r.GetTimeUnixNano()).UTC(), Type: events.TypeRequest,
			Request: &events.Request{
				Method: r.GetMethod(), Service: r.GetService(), Path: r.GetPath(), Status: int(r.GetStatus()),
				DurationMS: took, Copy: core.CopyID(r.GetCopyId()), Retried: r.GetRetried(),
				Protected: r.GetProtected(), Replayed: r.GetReplayed(), State: core.RecordState(r.GetState()),
			},
		}})
	}
	return out, nil
}
