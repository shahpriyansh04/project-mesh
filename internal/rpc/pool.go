package rpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

// PoolOptions configures a Pool. Callbacks must not block.
type PoolOptions struct {
	Identity identity.Identity
	// Resolve returns the registered peer address of a node.
	Resolve func(core.NodeID) (string, bool)
	// Removed reports nodes that must not be contacted any more.
	Removed func(core.NodeID) bool
	Fault   *fault.Switch
}

// Pool keeps one client connection per node. Nodes that Resolve does not know
// yet are looked up among the seeds of the identity. It is safe for concurrent
// use.
type Pool struct {
	opts  PoolOptions
	tls   *tls.Config
	seeds map[core.NodeID]string

	mu     sync.Mutex
	closed bool
	conns  map[core.NodeID]poolConn
}

type poolConn struct {
	addr string
	conn *grpc.ClientConn
}

var _ core.PeerConns = (*Pool)(nil)

// NewPool returns an empty pool. Connections are made on first use.
func NewPool(opts PoolOptions) (*Pool, error) {
	cert, err := opts.Identity.TLSCertificate()
	if err != nil {
		return nil, fmt.Errorf("rpc pool: %w", err)
	}
	roots, err := opts.Identity.CAPool()
	if err != nil {
		return nil, fmt.Errorf("rpc pool: %w", err)
	}
	p := &Pool{
		opts:  opts,
		tls:   &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: roots},
		seeds: map[core.NodeID]string{},
		conns: map[core.NodeID]poolConn{},
	}
	for _, s := range opts.Identity.Seeds {
		p.seeds[s.ID] = s.PeerAddr
	}
	return p, nil
}

// Conn implements core.PeerConns. Ask for the connection again for every call:
// it changes when the node's address does.
func (p *Pool) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	if p.opts.Removed(id) {
		p.Reset(id)
		return nil, fmt.Errorf("connect to %s: %w: it was removed", id, core.ErrNodeUnknown)
	}
	addr, ok := p.opts.Resolve(id)
	if !ok {
		addr, ok = p.seeds[id]
	}
	if !ok {
		return nil, fmt.Errorf("connect to %s: %w", id, core.ErrNodeUnknown)
	}
	return p.conn(id, addr)
}

func (p *Pool) conn(id core.NodeID, addr string) (grpc.ClientConnInterface, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errors.New("rpc pool is closed")
	}
	old, ok := p.conns[id]
	if ok && old.addr == addr {
		return old.conn, nil
	}
	conn, err := p.dial(id, addr)
	if err != nil {
		return nil, err
	}
	if ok {
		_ = old.conn.Close() // fails only when it is already closed
	}
	p.conns[id] = poolConn{addr, conn}
	return conn, nil
}

func (p *Pool) dial(id core.NodeID, addr string) (*grpc.ClientConn, error) {
	cfg := p.tls.Clone()
	cfg.ServerName = string(id)
	clusterID := p.opts.Identity.ClusterID
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		return identity.CheckSubject(leaf(cs), id, clusterID)
	}
	conn, err := grpc.NewClient("passthrough:///"+addr, append(dialOptions(cfg),
		grpc.WithChainUnaryInterceptor(faultUnary(p.opts.Fault, id)),
		grpc.WithChainStreamInterceptor(faultStream(p.opts.Fault, id)),
	)...)
	if err != nil {
		return nil, fmt.Errorf("connect to %s at %s: %w", id, addr, err)
	}
	return conn, nil
}

func dialOptions(cfg *tls.Config) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
		grpc.WithNoProxy(), // HTTP proxies are not meant for peers
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: 2 * time.Second,
		}),
		// 10 s is the shortest interval gRPC accepts. Reset covers the gap.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 2 * time.Second, PermitWithoutStream: true}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessage), grpc.MaxCallSendMsgSize(maxMessage)),
	}
}

// leaf is safe: a TLS server always presents a certificate.
func leaf(cs tls.ConnectionState) *x509.Certificate { return cs.PeerCertificates[0] }

// Reset closes the connection to id, which fails its running calls at once.
// The next Conn dials again. Call it when gossip declares a node dead: the
// transport takes seconds to notice a machine that vanished without closing
// its connections.
func (p *Pool) Reset(id core.NodeID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[id]; ok {
		_ = c.conn.Close() // fails only when it is already closed
		delete(p.conns, id)
	}
}

// Prune closes the connections to removed nodes.
func (p *Pool) Prune() {
	p.mu.Lock()
	ids := make([]core.NodeID, 0, len(p.conns))
	for id := range p.conns {
		ids = append(ids, id)
	}
	p.mu.Unlock()
	for _, id := range ids {
		if p.opts.Removed(id) {
			p.Reset(id)
		}
	}
}

// Close closes every connection. Conn fails afterwards.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for id, c := range p.conns {
		_ = c.conn.Close() // fails only when it is already closed
		delete(p.conns, id)
	}
}
