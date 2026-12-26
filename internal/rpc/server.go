// Package rpc connects the nodes: a gRPC server and a pool of client
// connections, both authenticated with mutual TLS.
package rpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

const (
	maxMessage = 16 << 20
	// stopGrace is how long Close waits for running calls.
	stopGrace = 2 * time.Second
)

// ErrRemoved refuses a node that was removed from the cluster. Recognize it on
// the client side with RefusedAsRemoved.
var ErrRemoved = status.Error(codes.PermissionDenied, "this node was removed from the cluster")

// Server is the gRPC server on the peer listener. Register services on it
// before calling Serve.
type Server struct {
	*grpc.Server
	clusterID string
	removed   func(core.NodeID) bool
}

// NewServer returns a server that accepts members of id's cluster only, except
// for ClusterService/Join, which is open to callers without a certificate.
// Callers for whom removed returns true are refused. removed must not block.
//
// A caller is not required to be in the local registry: a node that has just
// joined learns about the leader through the leader's own calls.
func NewServer(id identity.Identity, removed func(core.NodeID) bool) (*Server, error) {
	cert, err := id.TLSCertificate()
	if err != nil {
		return nil, fmt.Errorf("rpc server: %w", err)
	}
	pool, err := id.CAPool()
	if err != nil {
		return nil, fmt.Errorf("rpc server: %w", err)
	}
	s := &Server{clusterID: id.ClusterID, removed: removed}
	s.Server = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.VerifyClientCertIfGiven,
			ClientCAs:    pool,
		})),
		grpc.MaxRecvMsgSize(maxMessage),
		grpc.MaxSendMsgSize(maxMessage),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 5 * time.Second, Timeout: 3 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := s.authorize(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			if err := checkSender(ctx, req); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := s.authorize(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			checked := &senderStream{ServerStream: ss}
			err := handler(srv, checked)
			if checked.refusal != nil {
				return checked.refusal // whatever the handler made of it
			}
			return err
		}),
	)
	return s, nil
}

// Serve accepts connections until Close is called.
func (s *Server) Serve(lis net.Listener) error {
	if err := s.Server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve peers: %w", err)
	}
	return nil
}

// Close lets running calls finish for a moment, then cuts them off.
func (s *Server) Close() {
	t := time.AfterFunc(stopGrace, s.Stop)
	defer t.Stop()
	s.GracefulStop()
}

func (s *Server) authorize(ctx context.Context, method string) error {
	cert, ok := peerCert(ctx)
	if !ok {
		if method == meshv1.ClusterService_Join_FullMethodName {
			return nil
		}
		return status.Error(codes.Unauthenticated, "a certificate of this cluster is required")
	}
	id := core.NodeID(cert.Subject.CommonName)
	if err := identity.CheckSubject(cert, id, s.clusterID); err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	if s.removed(id) {
		return ErrRemoved
	}
	return nil
}

// checkSender refuses a Raft message that claims to come from another node than
// the one that sent it.
func checkSender(ctx context.Context, msg any) error {
	var claimed string
	switch m := msg.(type) {
	case interface{ GetLeaderId() string }:
		claimed = m.GetLeaderId()
	case interface{ GetCandidateId() string }:
		claimed = m.GetCandidateId()
	default:
		return nil
	}
	if id, ok := PeerID(ctx); !ok || string(id) != claimed {
		return status.Errorf(codes.PermissionDenied, "node %s sent a message in the name of %q", id, claimed)
	}
	return nil
}

// senderStream applies checkSender to the first message of a stream, which
// carries the metadata.
type senderStream struct {
	grpc.ServerStream
	// RecvMsg is never called concurrently.
	checked bool
	refusal error
}

func (s *senderStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil || s.checked {
		return err
	}
	s.checked = true
	s.refusal = checkSender(s.Context(), m)
	return s.refusal
}

// RefusedAsRemoved reports whether err is another node's refusal to talk to
// this node because it was removed from the cluster.
func RefusedAsRemoved(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.PermissionDenied && strings.Contains(st.Message(), status.Convert(ErrRemoved).Message())
}

// PeerID returns the verified ID of the calling node. It returns false for a
// caller without a certificate, which only Join can see.
func PeerID(ctx context.Context) (core.NodeID, bool) {
	cert, ok := peerCert(ctx)
	if !ok {
		return "", false
	}
	return core.NodeID(cert.Subject.CommonName), true
}

func peerCert(ctx context.Context) (*x509.Certificate, bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, false
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return nil, false
	}
	return info.State.VerifiedChains[0][0], true
}
