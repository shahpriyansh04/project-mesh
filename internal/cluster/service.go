package cluster

import (
	"context"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// service is the RPC side of a Manager. It is a type of its own because the
// RPCs and the Manager's methods share names.
type service struct {
	meshv1.UnimplementedClusterServiceServer
	m *Manager
}

// Join implements meshv1.ClusterServiceServer.
func (s service) Join(ctx context.Context, req *meshv1.JoinRequest) (*meshv1.JoinResponse, error) {
	resp, err := s.m.handleJoin(ctx, req)
	return resp, toStatus(err)
}

// RemoveNode implements meshv1.ClusterServiceServer. The caller looks for the
// leader itself, so another node does not pass the request on.
func (s service) RemoveNode(ctx context.Context, req *meshv1.RemoveNodeRequest) (*meshv1.RemoveNodeResponse, error) {
	if err := s.m.removeAsLeader(ctx, core.NodeID(req.GetNodeId())); err != nil {
		return nil, toStatus(err)
	}
	return &meshv1.RemoveNodeResponse{}, nil
}

// Announce implements meshv1.ClusterServiceServer.
func (s service) Announce(ctx context.Context, req *meshv1.AnnounceRequest) (*meshv1.AnnounceResponse, error) {
	if err := s.m.handleAnnounce(ctx, req); err != nil {
		return nil, toStatus(err)
	}
	return &meshv1.AnnounceResponse{}, nil
}

// InFlight implements meshv1.ClusterServiceServer. The barrier makes sure that
// this node knows it is draining: only then is a zero final.
func (s service) InFlight(ctx context.Context, _ *meshv1.InFlightRequest) (*meshv1.InFlightResponse, error) {
	if err := s.m.opts.Raft.Barrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	return &meshv1.InFlightResponse{Requests: int64(s.m.opts.InFlight())}, nil
}
