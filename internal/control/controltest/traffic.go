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
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// Traffic holds what every node has counted. It implements core.PeerConns, but
// a peer answers nothing except the question for its counts.
type Traffic struct {
	// Now is the clock of all recorders. Set it before anything is counted.
	Now func() time.Time

	mu        sync.Mutex
	recorders map[core.NodeID]*traffic.Recorder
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

// Conn implements core.PeerConns.
func (t *Traffic) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r, ok := t.recorders[id]; ok {
		return trafficConn{traffic.NewServer(r)}, nil
	}
	return nil, fmt.Errorf("connect to %s: %w", id, core.ErrNodeUnknown)
}

type trafficConn struct{ server *traffic.Server }

// Invoke implements grpc.ClientConnInterface.
func (c trafficConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	req, ok := args.(*meshv1.ReportRequest)
	out, isMessage := reply.(proto.Message)
	if !ok || !isMessage {
		return fmt.Errorf("%s is not faked", method)
	}
	resp, err := c.server.Report(ctx, req)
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
