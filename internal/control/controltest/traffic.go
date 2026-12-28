package controltest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// Traffic holds what every node has counted and logged. It implements
// core.PeerConns, but a peer answers only the questions for those.
type Traffic struct {
	// Now is the clock of all recorders. Set it before anything is counted.
	Now func() time.Time

	mu        sync.Mutex
	recorders map[core.NodeID]*traffic.Recorder
	logs      map[core.NodeID]*events.Bus
}

// Recorder returns the recorder of a node. A node without one cannot be reached.
func (t *Traffic) Recorder(id core.NodeID) *traffic.Recorder {
	t.mu.Lock()
	defer t.mu.Unlock()
	r, ok := t.recorders[id]
	if !ok {
		r = traffic.NewRecorder(func() time.Time { return t.Now() })
		t.recorders[id] = r
	}
	return r
}

// Log returns the feed of another node, which holds its requests.
func (t *Traffic) Log(id core.NodeID) *events.Bus {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.logLocked(id)
}

func (t *Traffic) logLocked(id core.NodeID) *events.Bus {
	b, ok := t.logs[id]
	if !ok {
		b = events.NewBus(events.DefaultOptions())
		t.logs[id] = b
	}
	return b
}

// Conn implements core.PeerConns.
func (t *Traffic) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r, ok := t.recorders[id]; ok {
		return trafficConn{traffic.NewServer(r), requestlog.NewServer(t.logLocked(id))}, nil
	}
	return nil, fmt.Errorf("connect to %s: %w", id, core.ErrNodeUnknown)
}

type trafficConn struct {
	traffic  *traffic.Server
	requests *requestlog.Server
}

// Invoke implements grpc.ClientConnInterface.
func (c trafficConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	out, ok := reply.(proto.Message)
	if !ok {
		return fmt.Errorf("%s has no message for the reply", method)
	}
	var resp proto.Message
	var err error
	switch req := args.(type) {
	case *meshv1.ReportRequest:
		resp, err = c.traffic.Report(ctx, req)
	case *meshv1.ListRequestsRequest:
		resp, err = c.requests.ListRequests(ctx, req)
	default:
		return fmt.Errorf("%s is not faked", method)
	}
	if err != nil {
		return err
	}
	proto.Merge(out, resp)
	return nil
}

// NewStream implements grpc.ClientConnInterface.
func (trafficConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("streams are not faked")
}
