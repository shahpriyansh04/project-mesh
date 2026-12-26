package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const chunkSize = 32 << 10

// startCheckKey is gRPC metadata that asks the peer for its header at once. The
// peer then counts start_within_ms from that header instead of from the head
// message. The sender takes the time left when the header arrives, which is
// later, so no delay on the way can stretch the limit: neither a stalled
// connection nor a peer that sleeps with the message in its buffers.
const startCheckKey = "mesh-start-check"

var chunkPool = sync.Pool{New: func() any { return new([chunkSize]byte) }}

type forwardStream = grpc.BidiStreamingClient[meshv1.ForwardRequest, meshv1.ForwardResponse]

// callRemote runs the request on the node that owns target. Until the head
// message is handed to gRPC nothing can have reached the service; after that
// only the remote node's word counts.
func (d *Dispatcher) callRemote(ctx context.Context, target core.ServiceCopy, req *http.Request, startBy time.Time) (*http.Response, error) {
	doing := "forward to " + string(target.ID)
	conn, err := d.opts.Peers.Conn(target.NodeID)
	if err != nil {
		closeBody(req)
		return nil, notSentError(ctx, doing, err)
	}
	streamCtx, cancel := context.WithCancelCause(ctx)
	stream, within, err := openForward(streamCtx, cancel, conn, startBy)
	if err != nil {
		cancel(nil)
		closeBody(req)
		return nil, notSentError(ctx, doing, err)
	}
	call := &remoteCall{stream: stream, cancel: cancel, request: req, within: within, sent: make(chan struct{})}
	go call.send(target.ID)

	head, err := call.receiveHead()
	if err != nil {
		call.stop()
		var failure *remoteFailure
		if errors.As(err, &failure) && failure.GetNotSent() {
			return nil, notSentError(ctx, doing, err)
		}
		if cause := context.Cause(streamCtx); ctx.Err() == nil && cause != nil && !errors.Is(cause, context.Canceled) {
			err = cause // the request body could not be read
		}
		return nil, ambiguousError(ctx, doing, err)
	}
	call.missing = -1
	if req.Method != http.MethodHead && head.GetStatusCode() != http.StatusNoContent &&
		head.GetStatusCode() != http.StatusNotModified {
		call.missing = head.GetContentLength()
	}
	return &http.Response{
		StatusCode: int(head.GetStatusCode()),
		Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header:        decodeHeader(head.GetHeaders()),
		ContentLength: head.GetContentLength(),
		Body:          call,
	}, nil
}

// openForward opens a stream and, if startBy is set, agrees on the time that
// remains for it with the peer. It fails when startBy passes first.
func openForward(
	ctx context.Context, cancel context.CancelCauseFunc, conn grpc.ClientConnInterface, startBy time.Time,
) (forwardStream, time.Duration, error) {
	client := meshv1.NewForwardServiceClient(conn)
	if startBy.IsZero() {
		stream, err := client.Forward(ctx)
		return stream, 0, err
	}
	timer := time.AfterFunc(remaining(startBy), func() { cancel(errTooLate) })
	stream, err := client.Forward(metadata.AppendToOutgoingContext(ctx, startCheckKey, "1"))
	if err == nil {
		_, err = stream.Header()
	}
	left := remaining(startBy).Truncate(time.Millisecond)
	if !timer.Stop() || left <= 0 {
		return nil, 0, errTooLate // the stream may be canceled already
	}
	return stream, left, err
}

// remoteCall is one Forward stream. As the response body it must be closed.
type remoteCall struct {
	stream  forwardStream
	cancel  context.CancelCauseFunc
	request *http.Request
	within  time.Duration // see start_within_ms
	sent    chan struct{} // closed when send has returned
	rest    []byte        // received but not yet read
	missing int64         // bytes the peer still owes, or negative if unknown
	err     error         // sticky read error
}

func (c *remoteCall) send(id core.CopyID) {
	defer close(c.sent)
	defer closeBody(c.request)
	head := &meshv1.ForwardRequestHead{
		CopyId:        string(id),
		Method:        c.request.Method,
		Path:          c.request.URL.EscapedPath(),
		RawQuery:      escapeNonASCII(c.request.URL.RawQuery),
		ContentLength: c.request.ContentLength,
		StartWithinMs: c.within.Milliseconds(),
	}
	header := c.request.Header.Clone()
	removeHopByHop(header)
	head.Headers = encodeHeader(header)
	if !hasBody(c.request) {
		head.ContentLength = 0
	}
	// A failed Send needs no handling: receiveHead reports why the stream ended.
	if c.stream.Send(&meshv1.ForwardRequest{Payload: &meshv1.ForwardRequest_Head{Head: head}}) != nil {
		return
	}
	if head.ContentLength != 0 {
		err := copyChunks(c.request.Body, func(chunk []byte) error {
			return c.stream.Send(&meshv1.ForwardRequest{Payload: &meshv1.ForwardRequest_Chunk{Chunk: chunk}})
		})
		var read *readError
		if errors.As(err, &read) {
			// Half-closing would make a cut-off body look complete.
			c.cancel(fmt.Errorf("read the request body: %w", read.err))
			return
		}
		if err != nil {
			return
		}
	}
	_ = c.stream.CloseSend() // always nil
}

func (c *remoteCall) receiveHead() (*meshv1.ForwardResponseHead, error) {
	msg, err := c.stream.Recv()
	if err != nil {
		return nil, streamError(err)
	}
	if f := msg.GetFailure(); f != nil {
		return nil, &remoteFailure{f}
	}
	head := msg.GetHead()
	if head == nil {
		return nil, errors.New("peer sent no response head")
	}
	return head, checkStatus(int(head.GetStatusCode()))
}

// Read implements io.Reader for the response body.
func (c *remoteCall) Read(p []byte) (int, error) {
	for len(c.rest) == 0 && c.err == nil {
		msg, err := c.stream.Recv()
		switch {
		case errors.Is(err, io.EOF) && c.missing > 0:
			c.err = fmt.Errorf("read the forwarded response: %w", io.ErrUnexpectedEOF)
		case errors.Is(err, io.EOF):
			c.err = io.EOF
		case err != nil:
			c.err = fmt.Errorf("read the forwarded response: %w", streamError(err))
		case msg.GetFailure() != nil:
			c.err = fmt.Errorf("read the forwarded response: %w", &remoteFailure{msg.GetFailure()})
		default:
			c.rest = msg.GetChunk()
			if c.missing > 0 {
				c.missing = max(0, c.missing-int64(len(c.rest)))
			}
		}
	}
	if len(c.rest) == 0 {
		return 0, c.err
	}
	n := copy(p, c.rest)
	c.rest = c.rest[n:]
	return n, nil
}

// Close implements io.Closer for the response body.
func (c *remoteCall) Close() error {
	c.stop()
	return nil
}

// stop ends the stream and waits for the sender. Closing the body unblocks a
// sender that is waiting for the client.
func (c *remoteCall) stop() {
	c.cancel(nil)
	closeBody(c.request)
	<-c.sent
}

// remoteFailure is a failure reported by the node that ran the request.
type remoteFailure struct{ *meshv1.ForwardFailure }

func (f *remoteFailure) Error() string { return "peer: " + f.GetMessage() }

// Unwrap lets a remote timeout match context.DeadlineExceeded.
func (f *remoteFailure) Unwrap() error {
	if f.GetTimeout() {
		return &deadlineError{f.Error()}
	}
	return nil
}

func streamError(err error) error {
	if errors.Is(err, io.EOF) {
		return errors.New("peer ended the stream without an answer")
	}
	if status.Code(err) == codes.DeadlineExceeded {
		return &deadlineError{err.Error()}
	}
	return err
}

// readError marks an error of the source in copyChunks.
type readError struct{ err error }

func (e *readError) Error() string { return e.err.Error() }

// copyChunks passes src on in pooled chunks as soon as data arrives. It returns
// a *readError if src fails, and the error of emit otherwise. emit must not
// keep the chunk.
func copyChunks(src io.Reader, emit func([]byte) error) error {
	buf := chunkPool.Get().(*[chunkSize]byte)
	defer chunkPool.Put(buf)
	for {
		n, err := src.Read(buf[:])
		if n > 0 {
			if err := emit(buf[:n]); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return &readError{err}
		}
	}
}

// ForwardServer runs requests that other nodes send to copies registered here.
type ForwardServer struct {
	meshv1.UnimplementedForwardServiceServer
	d *Dispatcher
}

var _ meshv1.ForwardServiceServer = (*ForwardServer)(nil)

// NewForwardServer returns the gRPC side of d.
func NewForwardServer(d *Dispatcher) *ForwardServer { return &ForwardServer{d: d} }

// Forward implements meshv1.ForwardServiceServer. It calls exactly the named
// copy and never routes again. A draining node still accepts requests, because
// they were routed before the sender learned about the draining.
func (s *ForwardServer) Forward(stream grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error {
	s.d.forwarded.Add(1)
	defer s.d.forwarded.Add(-1)

	ctx := stream.Context()
	opened := time.Now()
	checked := len(metadata.ValueFromIncomingContext(ctx, startCheckKey)) > 0
	if checked {
		if err := stream.SendHeader(nil); err != nil {
			return fmt.Errorf("send the stream header: %w", err)
		}
	}
	first, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("receive the request head: %w", err)
	}
	if !checked {
		opened = time.Now()
	}
	var startBy time.Time
	if ms := first.GetHead().GetStartWithinMs(); ms != 0 {
		startBy = opened.Add(time.Duration(ms) * time.Millisecond)
	}
	resp, err := s.call(ctx, first.GetHead(), &streamBody{stream: stream}, startBy)
	if err != nil {
		return sendFailure(stream, err)
	}
	defer func() { _ = resp.Body.Close() }() // every read error was seen already

	err = stream.Send(&meshv1.ForwardResponse{Payload: &meshv1.ForwardResponse_Head{Head: &meshv1.ForwardResponseHead{
		StatusCode:    int32(resp.StatusCode), //nolint:gosec // checked to have three digits
		Headers:       encodeHeader(resp.Header),
		ContentLength: resp.ContentLength,
	}}})
	if err != nil {
		return fmt.Errorf("send the response head: %w", err)
	}
	err = copyChunks(resp.Body, func(chunk []byte) error {
		return stream.Send(&meshv1.ForwardResponse{Payload: &meshv1.ForwardResponse_Chunk{Chunk: chunk}})
	})
	var read *readError
	if errors.As(err, &read) {
		return sendFailure(stream, ambiguousError(ctx, "read the response", read.err))
	}
	return err
}

func (s *ForwardServer) call(ctx context.Context, head *meshv1.ForwardRequestHead, body io.ReadCloser, startBy time.Time) (*http.Response, error) {
	if head == nil {
		return nil, fmt.Errorf("%w: %w: the first message has no head", core.ErrNotSent, core.ErrInvalid)
	}
	target, ok := s.d.opts.Store.Copy(core.CopyID(head.GetCopyId()))
	if !ok || target.NodeID != s.d.opts.NodeID {
		return nil, fmt.Errorf("%w: copy %q is not registered to this node", core.ErrNotSent, head.GetCopyId())
	}
	path, err := url.PathUnescape(head.GetPath())
	if err != nil {
		return nil, fmt.Errorf("%w: %w: %w", core.ErrNotSent, core.ErrInvalid, err)
	}
	if head.GetContentLength() == 0 {
		body = http.NoBody
	}
	return s.d.local.call(ctx, target, &http.Request{
		Method:        head.GetMethod(),
		URL:           &url.URL{Path: path, RawPath: head.GetPath(), RawQuery: head.GetRawQuery()},
		Header:        decodeHeader(head.GetHeaders()),
		Body:          body,
		ContentLength: head.GetContentLength(),
	}, startBy)
}

func sendFailure(stream grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse], cause error) error {
	err := stream.Send(&meshv1.ForwardResponse{Payload: &meshv1.ForwardResponse_Failure{Failure: &meshv1.ForwardFailure{
		NotSent: errors.Is(cause, core.ErrNotSent),
		Timeout: errors.Is(cause, context.DeadlineExceeded),
		Message: cause.Error(),
	}}})
	if err != nil {
		return fmt.Errorf("report a failed request: %w", err)
	}
	return nil
}

// streamBody reads the request body from a Forward stream. Reads end when the
// handler returns, because that ends the stream.
type streamBody struct {
	stream grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]
	rest   []byte
}

// Read implements io.Reader.
func (b *streamBody) Read(p []byte) (int, error) {
	for len(b.rest) == 0 {
		msg, err := b.stream.Recv()
		if err != nil {
			return 0, err // io.EOF after the sender's half-close
		}
		b.rest = msg.GetChunk()
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

// Close implements io.Closer.
func (b *streamBody) Close() error { return nil }
