package rpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"slices"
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
	// Resolve returns the current peer address of a node. It is called for
	// every Conn, so it must be fast.
	Resolve func(core.NodeID) (string, bool)
	// Removed reports nodes that must not be contacted any more.
	Removed func(core.NodeID) bool
	Fault   *fault.Switch
}

var errPoolClosed = errors.New("rpc pool is closed")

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
	hints  map[core.NodeID]hint
}

type poolConn struct {
	addr string
	conn *grpc.ClientConn
}

// hint is an address that a node told about itself. It is used until the
// address that it corrects changes.
type hint struct{ addr, insteadOf string }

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
		hints: map[core.NodeID]hint{},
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
	known := p.resolve(id)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errPoolClosed
	}
	addr := p.correct(id, known)
	if addr == "" {
		return nil, fmt.Errorf("connect to %s: %w", id, core.ErrNodeUnknown)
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

// resolve returns "" for an unknown node.
func (p *Pool) resolve(id core.NodeID) string {
	if addr, ok := p.opts.Resolve(id); ok {
		return addr
	}
	return p.seeds[id]
}

// correct applies the hint for id, if it is still of use. The caller locks mu.
func (p *Pool) correct(id core.NodeID, known string) string {
	h, ok := p.hints[id]
	if !ok {
		return known
	}
	if h.insteadOf != known {
		delete(p.hints, id)
		return known
	}
	return h.addr
}

// Hint notes the address that node id itself has announced. Without it a
// cluster that needs id for its majority could neither reach id nor record its
// new address. A wrong hint does no harm beyond id: the certificate is checked.
func (p *Pool) Hint(id core.NodeID, addr string) {
	known := p.resolve(id)
	p.mu.Lock()
	defer p.mu.Unlock()
	if addr == known {
		delete(p.hints, id)
		return
	}
	p.hints[id] = hint{addr: addr, insteadOf: known}
}

// Dial makes a separate connection to id at addr, whatever Resolve says. The
// caller closes it.
func (p *Pool) Dial(id core.NodeID, addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, errPoolClosed
	}
	return p.dial(id, addr)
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

// Prune closes the connections to removed nodes and to outdated addresses, so
// that calls waiting for them fail and can be repeated.
func (p *Pool) Prune() {
	p.mu.Lock()
	ids := slices.Collect(maps.Keys(p.conns))
	p.mu.Unlock()
	for _, id := range ids {
		removed, known := p.opts.Removed(id), p.resolve(id)
		p.mu.Lock()
		c, ok := p.conns[id]
		if ok && (removed || c.addr != p.correct(id, known)) {
			_ = c.conn.Close() // fails only when it is already closed
			delete(p.conns, id)
		}
		if removed {
			delete(p.hints, id)
		}
		p.mu.Unlock()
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
