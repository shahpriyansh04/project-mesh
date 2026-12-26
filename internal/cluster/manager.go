// Package cluster changes who is in the cluster: it admits nodes that present
// a join token, removes nodes safely and keeps enough of them voting in Raft.
package cluster

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// Conns is the part of rpc.Pool that a Manager needs.
type Conns interface {
	core.PeerConns
	// Prune closes the connections to removed nodes and outdated addresses.
	Prune()
	// Hint notes the address that a node has announced itself.
	Hint(id core.NodeID, addr string)
	// Dial makes a separate connection to a node at a certain address.
	Dial(id core.NodeID, addr string) (*grpc.ClientConn, error)
}

// Options configures a Manager. The fields up to Logger are required; zero
// values of the others select the defaults.
type Options struct {
	Self    core.NodeID
	Version string
	Raft    core.Consensus
	Store   *state.Store
	Conns   Conns
	Members core.Membership
	// InFlight returns the number of requests this node is serving.
	InFlight func() int
	Voters   int // target number of voters: 3 or 5
	Events   *events.Bus
	Logger   *slog.Logger

	TokenTTL     time.Duration // default 10 minutes
	DrainTimeout time.Duration // default 30 s
	Interval     time.Duration // between autopilot rounds, default 1 s
	Now          func() time.Time
}

// Manager serves joins and removals on every node, and the autopilot on the
// leader. Its methods work on any node.
type Manager struct {
	opts   Options
	log    *slog.Logger
	client *state.Client

	// Semaphores rather than mutexes, as they are held during network calls.
	config  semaphore // one change of the Raft configuration at a time
	removal semaphore // one removal at a time

	joinFailures limiter

	mu       sync.Mutex
	removing core.NodeID // being removed by this node, as the leader
}

// New returns a Manager. Register its service and call Run.
func New(opts Options) *Manager {
	if opts.TokenTTL == 0 {
		opts.TokenTTL = 10 * time.Minute
	}
	if opts.DrainTimeout == 0 {
		opts.DrainTimeout = 30 * time.Second
	}
	if opts.Interval == 0 {
		opts.Interval = time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Manager{
		opts: opts, log: opts.Logger.With("component", "cluster"),
		client: state.NewClient(opts.Raft, opts.Now),
		config: make(semaphore, 1), removal: make(semaphore, 1),
	}
}

// Register adds the ClusterService to a gRPC server.
func (m *Manager) Register(s grpc.ServiceRegistrar) {
	meshv1.RegisterClusterServiceServer(s, service{m: m})
}

// CreateToken returns a new single-use join token. It is a secret.
func (m *Manager) CreateToken(ctx context.Context) (token string, expiresAt time.Time, err error) {
	c, ok := m.opts.Store.Cluster()
	if !ok {
		return "", time.Time{}, fmt.Errorf("create join token: %w: this node has no cluster yet", core.ErrConflict)
	}
	t := identity.NewToken(c.CACertDER)
	expiresAt = m.opts.Now().Add(m.opts.TokenTTL).UTC()
	if err := m.client.CreateToken(ctx, t.Hash(), expiresAt); err != nil {
		return "", time.Time{}, fmt.Errorf("create join token: %w", err)
	}
	return t.Encode(), expiresAt, nil
}

func (m *Manager) isLeader() bool { return m.opts.Raft.Status().Role == core.RoleLeader }

// leader returns a client for the current leader, which is another node.
func (m *Manager) leader() (meshv1.ClusterServiceClient, error) {
	id := m.opts.Raft.Status().LeaderID
	if id == "" {
		return nil, core.ErrNoLeader
	}
	if id == m.opts.Self {
		return nil, core.ErrNotLeader // it is about to become or cease to be one
	}
	c, err := m.peer(id)
	if err != nil {
		// Not %w: an unknown leader must not look like an unknown target node.
		return nil, fmt.Errorf("%w: %s", core.ErrNoLeader, err.Error())
	}
	return c, nil
}

func (m *Manager) peer(id core.NodeID) (meshv1.ClusterServiceClient, error) {
	conn, err := m.opts.Conns.Conn(id)
	if err != nil {
		return nil, fmt.Errorf("reach node %s: %w", id, err)
	}
	return meshv1.NewClusterServiceClient(conn), nil
}

type semaphore chan struct{}

func (s semaphore) acquire(ctx context.Context) error {
	select {
	case s <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for another cluster change: %w", ctx.Err())
	}
}

func (s semaphore) release() { <-s }

// sleep waits for d and returns the context's error if that ends first.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
