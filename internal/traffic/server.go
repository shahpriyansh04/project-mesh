package traffic

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// Server tells other nodes what this one has counted.
type Server struct {
	meshv1.UnimplementedTrafficServiceServer
	recorder *Recorder
}

var _ meshv1.TrafficServiceServer = (*Server)(nil)

// NewServer returns the gRPC side of r.
func NewServer(r *Recorder) *Server { return &Server{recorder: r} }

// Report implements meshv1.TrafficServiceServer.
func (s *Server) Report(_ context.Context, req *meshv1.ReportRequest) (*meshv1.ReportResponse, error) {
	window := req.GetWindowSeconds()
	if window < 1 || window > maxWindow {
		return nil, status.Errorf(codes.InvalidArgument, "window_seconds must be between 1 and %d", maxWindow)
	}
	return s.recorder.Report(int(window)), nil
}
