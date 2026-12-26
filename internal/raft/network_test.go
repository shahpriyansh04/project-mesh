package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

type link struct{ from, to core.NodeID }

// faults configures the network. Probabilities are per message.
type faults struct {
	dropRequest, dropResponse, corrupt float64
	minDelay, maxDelay                 time.Duration
}

// network connects the nodes of a test through the generated gRPC handlers. It
// can lose, delay, reorder and duplicate messages and cut links in one
// direction. A request outlives its caller: once it is on its way, a timeout of
// the caller does not stop it, as with a real network.
type network struct {
	mu     sync.Mutex
	rng    *rand.Rand
	faults faults
	cut    map[link]bool
	nodes  map[core.NodeID]meshv1.RaftServiceServer
	// intercept can observe a unary call or fail it before it is sent.
	intercept func(from, to core.NodeID, method string) error
	wg        sync.WaitGroup
}

func newNetwork(seed uint64) *network {
	return &network{
		rng:   rand.New(rand.NewPCG(seed, 1)),
		cut:   map[link]bool{},
		nodes: map[core.NodeID]meshv1.RaftServiceServer{},
	}
}

func (n *network) chance(p float64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return p > 0 && n.rng.Float64() < p
}

func (n *network) delay() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	d := n.faults.minDelay
	if spread := n.faults.maxDelay - n.faults.minDelay; spread > 0 {
		d += time.Duration(n.rng.Int64N(int64(spread)))
	}
	return d
}

func (n *network) setFaults(f faults) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults = f
}

func (n *network) setIntercept(fn func(from, to core.NodeID, method string) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.intercept = fn
}

func (n *network) currentFaults() faults {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.faults
}

func (n *network) isCut(from, to core.NodeID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cut[link{from, to}]
}

func (n *network) setCut(from, to core.NodeID, cut bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[link{from, to}] = cut
}

// isolate cuts all links between id and the others.
func (n *network) isolate(id core.NodeID, others ...core.NodeID) {
	for _, o := range others {
		if o != id {
			n.setCut(id, o, true)
			n.setCut(o, id, true)
		}
	}
}

func (n *network) heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.cut)
}

func (n *network) attach(id core.NodeID, s meshv1.RaftServiceServer) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if s == nil {
		delete(n.nodes, id)
		return
	}
	n.nodes[id] = s
}

func (n *network) node(id core.NodeID) meshv1.RaftServiceServer {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.nodes[id]
}

// registrar captures the service that Raft.Register hands to a gRPC server.
type registrar struct{ impl meshv1.RaftServiceServer }

func (r *registrar) RegisterService(_ *grpc.ServiceDesc, impl any) {
	r.impl = impl.(meshv1.RaftServiceServer)
}

// peersOf is the core.PeerConns of one node.
type peersOf struct {
	net  *network
	from core.NodeID
}

func (p peersOf) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	return &fakeConn{net: p.net, link: link{p.from, id}}, nil
}

type fakeConn struct {
	net *network
	link
}

var errDial = fmt.Errorf("connection refused: %w", core.ErrNotSent)

func (c *fakeConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	name := method[len("/"+meshv1.RaftService_ServiceDesc.ServiceName+"/"):]
	c.net.mu.Lock()
	intercept := c.net.intercept
	c.net.mu.Unlock()
	if intercept != nil {
		if err := intercept(c.from, c.to, name); err != nil {
			return err
		}
	}
	if c.net.node(c.to) == nil {
		return errDial
	}
	req := proto.Clone(args.(proto.Message))
	result := make(chan any, 1)
	c.net.wg.Go(func() {
		// Requests of one link may overtake each other, and may arrive after
		// the caller has given up.
		time.Sleep(c.net.delay())
		if c.net.isCut(c.from, c.to) || c.net.chance(c.net.currentFaults().dropRequest) {
			return
		}
		srv := c.net.node(c.to)
		if srv == nil {
			return
		}
		//nolint:contextcheck // The server side of a call has its own context.
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := dispatch(sctx, srv, name, req)
		if c.net.chance(c.net.currentFaults().dropResponse) || c.net.isCut(c.to, c.from) {
			return
		}
		time.Sleep(c.net.delay())
		if err != nil {
			result <- err
			return
		}
		result <- resp
	})
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case res := <-result:
		if err, ok := res.(error); ok {
			return err
		}
		proto.Merge(reply.(proto.Message), res.(proto.Message))
		return nil
	}
}

func dispatch(ctx context.Context, srv any, name string, req proto.Message) (any, error) {
	for _, m := range meshv1.RaftService_ServiceDesc.Methods {
		if m.MethodName == name {
			return m.Handler(srv, ctx, func(in any) error {
				proto.Merge(in.(proto.Message), req)
				return nil
			}, nil)
		}
	}
	return nil, status.Error(codes.Unimplemented, name)
}

// fakeStream carries a client-streaming call. Messages keep their order, as in
// gRPC; the whole stream breaks when the link is cut.
type fakeStream struct {
	ctx    context.Context
	conn   *fakeConn
	msgs   chan proto.Message
	closed sync.Once
	done   chan struct{} // closed when the handler has returned
	resp   proto.Message
	err    error
}

func (c *fakeConn) NewStream(ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	srv := c.net.node(c.to)
	if srv == nil {
		return nil, errDial
	}
	s := &fakeStream{ctx: ctx, conn: c, msgs: make(chan proto.Message, 4), done: make(chan struct{})}
	c.net.wg.Go(func() {
		defer close(s.done)
		s.err = meshv1.RaftService_ServiceDesc.Streams[0].Handler(srv, &fakeServerStream{s})
	})
	return s, nil
}

var errBroken = status.Error(codes.Unavailable, "connection broken")

func (s *fakeStream) broken() bool {
	return s.conn.net.isCut(s.conn.from, s.conn.to) || s.conn.net.node(s.conn.to) == nil ||
		s.conn.net.chance(s.conn.net.currentFaults().dropRequest/4)
}

func (s *fakeStream) SendMsg(m any) error {
	time.Sleep(s.conn.net.delay())
	if s.broken() {
		<-s.ctx.Done() // A lost packet shows up as a stall.
		return s.ctx.Err()
	}
	msg := proto.Clone(m.(proto.Message))
	if req := msg.(*meshv1.InstallSnapshotRequest); len(req.GetChunk()) > 0 && s.conn.net.chance(s.conn.net.currentFaults().corrupt) {
		req.Chunk[len(req.Chunk)/2] ^= 1
	}
	select {
	case s.msgs <- msg:
		return nil
	case <-s.done:
		return io.EOF
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *fakeStream) CloseSend() error {
	s.closed.Do(func() { close(s.msgs) })
	return nil
}

func (s *fakeStream) RecvMsg(m any) error {
	select {
	case <-s.done:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	if s.conn.net.isCut(s.conn.to, s.conn.from) {
		return errBroken
	}
	if s.err != nil {
		return s.err
	}
	proto.Merge(m.(proto.Message), s.resp)
	return nil
}

func (s *fakeStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }
func (s *fakeStream) Trailer() metadata.MD         { return nil }
func (s *fakeStream) Context() context.Context     { return s.ctx }

type fakeServerStream struct{ s *fakeStream }

func (f *fakeServerStream) RecvMsg(m any) error {
	select {
	case msg, ok := <-f.s.msgs:
		if !ok {
			return io.EOF
		}
		proto.Merge(m.(proto.Message), msg)
		return nil
	case <-f.s.ctx.Done():
		return f.s.ctx.Err()
	}
}

func (f *fakeServerStream) SendMsg(m any) error {
	if f.s.resp != nil {
		return errors.New("second response")
	}
	f.s.resp = proto.Clone(m.(proto.Message))
	return nil
}
func (f *fakeServerStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeServerStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeServerStream) SetTrailer(metadata.MD)       {}
func (f *fakeServerStream) Context() context.Context     { return f.s.ctx }
