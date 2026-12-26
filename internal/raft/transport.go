package raft

import (
	"context"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// rpc calls another node on a goroutine of its own and hands the outcome back
// to the event loop: the function that call returns, or failed (which may be
// nil) after an error.
func (r *Raft) rpc(
	id core.NodeID,
	timeout time.Duration,
	call func(context.Context, meshv1.RaftServiceClient) (func(), error),
	failed func(),
) {
	r.wg.Go(func() {
		ctx, cancel := r.rpcContext(timeout)
		defer cancel()
		var answered func()
		conn, err := r.opts.Peers.Conn(id)
		if err == nil {
			answered, err = call(ctx, meshv1.NewRaftServiceClient(conn))
		}
		switch {
		case err == nil:
			r.post(answered)
		case failed != nil:
			r.post(failed)
		}
	})
}

// server is the gRPC side of Raft. It validates messages before they reach the
// event loop. Who may call it is checked by internal/rpc.
type server struct {
	meshv1.UnimplementedRaftServiceServer
	raft *Raft
}

// rpcError maps an internal error to a gRPC status.
func rpcError(err error) error {
	switch {
	case errors.Is(err, errInvalidMessage):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, core.ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

// handle runs a message handler on the event loop.
func handle[Req, Resp any](ctx context.Context, r *Raft, req *Req, handler func(*Req) (*Resp, error)) (*Resp, error) {
	var resp *Resp
	err := r.do(ctx, func() error {
		var err error
		resp, err = handler(req)
		if err == nil && r.fatal != nil {
			err = errStopped // Never answer from a state that may not be on disk.
		}
		return err
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return resp, nil
}

func (s *server) RequestVote(ctx context.Context, req *meshv1.RequestVoteRequest) (*meshv1.RequestVoteResponse, error) {
	if err := validateVote(s.raft.opts.ID, req); err != nil {
		return nil, rpcError(err)
	}
	return handle(ctx, s.raft, req, s.raft.handleRequestVote)
}

func (s *server) AppendEntries(ctx context.Context, req *meshv1.AppendEntriesRequest) (*meshv1.AppendEntriesResponse, error) {
	if err := validateAppend(s.raft.opts.ID, req); err != nil {
		return nil, rpcError(err)
	}
	return handle(ctx, s.raft, req, s.raft.handleAppendEntries)
}

func (s *server) TimeoutNow(ctx context.Context, req *meshv1.TimeoutNowRequest) (*meshv1.TimeoutNowResponse, error) {
	if err := validateSender(s.raft.opts.ID, req.GetLeaderId(), req.GetTerm()); err != nil {
		return nil, rpcError(err)
	}
	return handle(ctx, s.raft, req, s.raft.handleTimeoutNow)
}

func (s *server) InstallSnapshot(stream grpc.ClientStreamingServer[meshv1.InstallSnapshotRequest, meshv1.InstallSnapshotResponse]) error {
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return rpcError(invalidf("empty snapshot stream"))
	}
	if err != nil {
		return err
	}
	term, err := s.raft.receiveSnapshot(stream.Context(), first, stream.Recv)
	if err != nil {
		return rpcError(err)
	}
	return stream.SendAndClose(&meshv1.InstallSnapshotResponse{Term: term})
}

// Propose runs a command that another node forwarded. It is never forwarded
// again: the sender decides what to do if this node does not lead.
func (s *server) Propose(ctx context.Context, req *meshv1.ProposeRequest) (*meshv1.ProposeResponse, error) {
	if len(req.GetCommand()) > maxCommandSize {
		return nil, rpcError(invalidf("command is too large"))
	}
	result, err := s.raft.proposeLocal(ctx, req.GetCommand())
	switch {
	case err == nil:
		return &meshv1.ProposeResponse{Status: meshv1.ProposeStatus_PROPOSE_STATUS_COMMITTED, Result: result}, nil
	case notCommitted(err):
		return &meshv1.ProposeResponse{
			Status:   meshv1.ProposeStatus_PROPOSE_STATUS_NOT_LEADER,
			LeaderId: string(s.raft.currentLeader()),
		}, nil
	default:
		return &meshv1.ProposeResponse{Status: meshv1.ProposeStatus_PROPOSE_STATUS_UNKNOWN}, nil
	}
}

func (s *server) ReadIndex(ctx context.Context, _ *meshv1.ReadIndexRequest) (*meshv1.ReadIndexResponse, error) {
	index, err := s.raft.readIndexLocal(ctx)
	if err != nil {
		return nil, rpcError(err)
	}
	return &meshv1.ReadIndexResponse{Index: index}, nil
}
