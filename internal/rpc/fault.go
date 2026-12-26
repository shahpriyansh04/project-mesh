package rpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

// faultError looks like the failure of a real network to gRPC-aware callers
// and still matches fault.ErrInjected.
type faultError struct{ error }

func (e faultError) Unwrap() error { return e.error }

func (e faultError) GRPCStatus() *status.Status {
	if st := status.FromContextError(e.error); st.Code() != codes.Unknown {
		return st
	}
	return status.New(codes.Unavailable, e.Error())
}

func faultUnary(sw *fault.Switch, id core.NodeID) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := sw.Wait(ctx, id); err != nil {
			return faultError{err}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func faultStream(sw *fault.Switch, id core.NodeID) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if err := sw.Wait(ctx, id); err != nil {
			return nil, faultError{err}
		}
		ctx, cancel := context.WithCancel(ctx)
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			cancel()
			return nil, err
		}
		return &faultClientStream{ClientStream: cs, sw: sw, id: id, cancel: cancel, single: !desc.ServerStreams}, nil
	}
}

type faultClientStream struct {
	grpc.ClientStream
	sw     *fault.Switch
	id     core.NodeID
	cancel context.CancelFunc
	single bool // the server sends one message, after which the call is over
}

// SendMsg aborts the whole call when a message is lost: a stream never
// continues with a gap.
func (s *faultClientStream) SendMsg(m any) error {
	if err := s.sw.Wait(s.Context(), s.id); err != nil {
		s.cancel()
		return faultError{err}
	}
	return s.ClientStream.SendMsg(m)
}

func (s *faultClientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil || s.single {
		s.cancel()
	}
	return err
}
