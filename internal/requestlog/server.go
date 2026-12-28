package requestlog

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	maxLimit      = 1000
	maxDurationMS = 1e12
	// maxText is the length in bytes after which a method, service or path is
	// cut, so that a few huge URLs cannot make an answer too large.
	maxText = 1024
)

// Server tells other nodes which requests entered the mesh through this one.
type Server struct {
	meshv1.UnimplementedRequestLogServiceServer
	bus *events.Bus
}

var _ meshv1.RequestLogServiceServer = (*Server)(nil)

// NewServer returns the gRPC side of the requests in bus.
func NewServer(bus *events.Bus) *Server { return &Server{bus: bus} }

// ListRequests implements meshv1.RequestLogServiceServer.
func (s *Server) ListRequests(_ context.Context, req *meshv1.ListRequestsRequest) (*meshv1.ListRequestsResponse, error) {
	limit := req.GetLimit()
	if limit < 1 || limit > maxLimit {
		return nil, status.Errorf(codes.InvalidArgument, "limit must be between 1 and %d", maxLimit)
	}
	return recent(s.bus, int(limit)), nil
}

func recent(bus *events.Bus, limit int) *meshv1.ListRequestsResponse {
	out := &meshv1.ListRequestsResponse{}
	for _, e := range bus.Recent(events.TypeRequest, limit) {
		r := e.Request
		out.Requests = append(out.Requests, &meshv1.LoggedRequest{
			Seq: e.Seq, TimeUnixNano: e.Time.UnixNano(),
			Method: text(r.Method), Service: text(r.Service), Path: text(r.Path),
			Status: int32(r.Status), DurationMs: r.DurationMS, //nolint:gosec // an HTTP status
			CopyId: string(r.Copy), Retried: r.Retried, Protected: r.Protected, Replayed: r.Replayed, State: string(r.State),
		})
	}
	return out
}

// text cuts s and makes it valid UTF-8. A client can send any bytes in a path,
// and a single invalid string would make the whole message impossible to send.
func text(s string) string {
	cut := len(s) > maxText
	if cut {
		s = s[:maxText]
	}
	s = strings.ToValidUTF8(s, "\uFFFD")
	if cut {
		s += "…"
	}
	return s
}
