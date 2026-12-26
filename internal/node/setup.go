package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/cluster"
	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/raft"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// ErrHasIdentity means the data directory already belongs to a cluster member.
var ErrHasIdentity = errors.New("this node already belongs to a cluster; use \"mesh run\", or an empty data_dir to start over")

func raftDir(cfg config.Config) string { return filepath.Join(cfg.Node.DataDir, "raft") }

// advertised returns the address at which others reach a listener.
func advertised(cfg config.Config, listen string) (string, error) {
	_, port, err := config.SplitAddr(listen)
	if err != nil {
		return "", fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	return net.JoinHostPort(cfg.Node.Advertise, strconv.Itoa(port)), nil
}

func selfNode(cfg config.Config, id core.NodeID, version string, now time.Time) (core.Node, error) {
	peer, err := advertised(cfg, cfg.Listen.Peer)
	if err != nil {
		return core.Node{}, err
	}
	gossip, err := advertised(cfg, cfg.Listen.Gossip)
	if err != nil {
		return core.Node{}, err
	}
	return core.Node{
		ID: id, Name: cfg.Node.Name, PeerAddr: peer, GossipAddr: gossip,
		Version: version, JoinedAt: now.UTC(),
	}, nil
}

func requireNoIdentity(cfg config.Config) error {
	_, err := identity.Load(cfg.Node.DataDir)
	switch {
	case err == nil:
		return ErrHasIdentity
	case errors.Is(err, fs.ErrNotExist):
		return nil
	}
	return fmt.Errorf("read identity: %w", err)
}

// noPeers is the connection pool of a cluster that has one node.
type noPeers struct{}

func (noPeers) Conn(id core.NodeID) (grpc.ClientConnInterface, error) {
	return nil, fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
}

// Init creates a cluster whose first node is described by cfg. The identity is
// saved last, so an interrupted Init can simply be repeated.
func Init(ctx context.Context, cfg config.Config, version string, log *slog.Logger) (err error) {
	if err := requireNoIdentity(cfg); err != nil {
		return err
	}
	now := time.Now()
	pending, err := identity.LoadOrCreatePending(cfg.Node.DataDir)
	if err != nil {
		return fmt.Errorf("create node key: %w", err)
	}
	self, err := selfNode(cfg, pending.NodeID, version, now)
	if err != nil {
		return err
	}
	store := state.NewStore()
	r, err := raft.New(raftOptions(cfg, self, store, noPeers{}, log, nil)) //nolint:contextcheck // Close ends what New prepares
	if err != nil {
		return fmt.Errorf("open raft storage: %w", err)
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	if !r.HasState() {
		if err := r.Bootstrap(); err != nil {
			return fmt.Errorf("bootstrap raft: %w", err)
		}
	}
	if err := r.Start(); err != nil {
		return fmt.Errorf("start raft: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := r.Barrier(ctx); err != nil {
		return fmt.Errorf("elect the first leader: %w", err)
	}
	if _, ok := store.Cluster(); !ok {
		created, err := identity.NewCluster(now)
		if err != nil {
			return fmt.Errorf("create cluster secrets: %w", err)
		}
		if err := state.NewClient(r, time.Now).InitCluster(ctx, state.Cluster(created), self); err != nil {
			return fmt.Errorf("record the cluster: %w", err)
		}
	}
	secrets, _ := store.Cluster()
	id, err := identity.Cluster(secrets).Issue(pending, cfg.Node.Name, now)
	if err != nil {
		return fmt.Errorf("issue certificate: %w", err)
	}
	if err := identity.Save(cfg.Node.DataDir, id); err != nil {
		return fmt.Errorf("save identity: %w", err)
	}
	return nil
}

// Join obtains an identity from the member at server. It may be repeated with
// the same token if it is interrupted.
func Join(ctx context.Context, cfg config.Config, version, server, token string) error {
	if err := requireNoIdentity(cfg); err != nil {
		return err
	}
	pending, err := identity.LoadOrCreatePending(cfg.Node.DataDir)
	if err != nil {
		return fmt.Errorf("create node key: %w", err)
	}
	self, err := selfNode(cfg, pending.NodeID, version, time.Now())
	if err != nil {
		return err
	}
	id, err := cluster.RequestJoin(ctx, cluster.JoinParams{
		Addr: server, Token: token, Pending: pending, Name: self.Name, Version: version,
		PeerAddr: self.PeerAddr, GossipAddr: self.GossipAddr,
	})
	if errors.Is(err, cluster.ErrNodeRemoved) {
		// The stored key can never be used again; the next try starts afresh.
		err = errors.Join(err, identity.DiscardPending(cfg.Node.DataDir))
	}
	if err != nil {
		return fmt.Errorf("join %s: %w", server, err)
	}
	if err := identity.Save(cfg.Node.DataDir, id); err != nil {
		return fmt.Errorf("save identity: %w", err)
	}
	return nil
}

func raftOptions(cfg config.Config, self core.Node, store *state.Store, peers core.PeerConns, log *slog.Logger, onEvent func(string)) raft.Options {
	return raft.Options{
		ID: self.ID, Addr: self.PeerAddr, Dir: raftDir(cfg), Peers: peers, StateMachine: store,
		HeartbeatInterval:  cfg.Raft.HeartbeatInterval.Std(),
		ElectionTimeoutMin: cfg.Raft.ElectionTimeoutMin.Std(),
		ElectionTimeoutMax: cfg.Raft.ElectionTimeoutMax.Std(),
		SnapshotThreshold:  cfg.Raft.SnapshotThreshold,
		Logger:             log, OnEvent: onEvent,
	}
}
