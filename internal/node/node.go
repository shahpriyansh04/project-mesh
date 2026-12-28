package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/cluster"
	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/endpointcheck"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	meshv1 "github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/health"
	"github.com/shahpriyansh04/project-mesh/internal/idempotency"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/membership"
	"github.com/shahpriyansh04/project-mesh/internal/proxy"
	"github.com/shahpriyansh04/project-mesh/internal/raft"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/tasks"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// ErrRemoved is returned by Run when the cluster has removed this node.
var ErrRemoved = errors.New("this node was removed from the cluster; use an empty data_dir to join again as a new node")

const (
	drainTimeout     = 10 * time.Second // for running requests at shutdown
	dashboardTimeout = 3 * time.Second
	saveTimeout      = 5 * time.Second // for unsaved idempotency outcomes at shutdown
	configPoll       = 2 * time.Second
	removalPoll      = 2 * time.Second
	registerRetry    = 500 * time.Millisecond
	// Without a leader every node asks others at the same time. If each asked
	// all of them, a large cluster would be too busy to elect one. Every round
	// picks others at random, so none is left out for long.
	removalPeers   = 3
	announcePeers  = 8
	clusterTimeout = 5 * time.Second
)

// Node is one running mesh node. Create it with New and run it once.
type Node struct {
	cfg  config.Config
	self core.Node
	log  *slog.Logger
	// seeds are the nodes named in the reply to this node's join.
	seeds []identity.Peer
	// ready is set once the local state has caught up with the cluster.
	ready atomic.Bool

	store      *state.Store
	client     *state.Client
	raft       *raft.Raft
	pool       *rpc.Pool
	server     *rpc.Server
	gossip     *membership.Gossip
	dispatcher *proxy.Dispatcher
	protector  *idempotency.Protector
	resolver   *idempotency.Resolver
	tasks      *tasks.Manager
	checker    *health.Checker
	traffic    *traffic.Recorder
	cluster    *cluster.Manager
	control    *control.Server
	sync       *configSync
	ingress    *http.Server
	dashboard  *http.Server
}

// New opens the node described by the config file at path. Nothing listens or
// runs until Run.
func New(path string, cfg config.Config, version string, log *slog.Logger) (_ *Node, err error) {
	id, err := identity.Load(cfg.Node.DataDir)
	if err != nil {
		return nil, fmt.Errorf("this node has no identity yet; use \"mesh init\" or \"mesh join\" first: %w", err)
	}
	self, err := selfNode(cfg, id.NodeID, version, time.Now())
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, self: self, log: log, seeds: id.Seeds, store: state.NewStore()}
	bus := events.NewBus(events.DefaultOptions())
	faults := fault.NewSwitch()
	session := rand.Text()

	n.pool, err = rpc.NewPool(rpc.PoolOptions{
		Identity: id, Resolve: n.peerAddr, Removed: n.store.Removed, Fault: faults,
	})
	if err != nil {
		return nil, fmt.Errorf("create connection pool: %w", err)
	}
	n.raft, err = raft.New(raftOptions(cfg, self, n.store, n.pool, log, func(msg string) {
		bus.Publish(events.TypeRaft, msg)
	}))
	if err != nil {
		return nil, fmt.Errorf("open raft storage: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, n.raft.Close())
		}
	}()
	n.client = state.NewClient(n.raft, time.Now)

	if n.gossip, err = membership.New(membership.Options{
		ID: self.ID, Name: self.Name, Session: session,
		ListenAddr: cfg.Listen.Gossip, AdvertiseAddr: self.GossipAddr,
		Key: id.GossipKey, Config: cfg.Gossip,
		Seeds: gossipSeeds(n.store, self.ID, id.Seeds), Resolve: gossipResolver(n.store, id.Seeds),
		Removed: n.store.Removed, Fault: faults, Events: bus, Logger: log,
	}); err != nil {
		return nil, fmt.Errorf("create gossip: %w", err)
	}

	n.traffic = traffic.NewRecorder(time.Now)
	n.dispatcher = proxy.NewDispatcher(proxy.DispatcherOptions{
		NodeID: self.ID, Store: n.store, Membership: n.gossip, Peers: n.pool, Traffic: n.traffic,
	})
	n.protector = idempotency.NewProtector(idempotency.Options{
		NodeID: self.ID, Session: session, Store: n.store, Client: n.client, Dispatcher: n.dispatcher,
		Config: cfg.Idempotency, RequestTimeout: cfg.Proxy.RequestTimeout.Std(),
		MaxBody: cfg.Proxy.MaxProtectedBody, Events: bus, Logger: log,
	})
	n.resolver = idempotency.NewResolver(idempotency.ResolverOptions{
		NodeID: self.ID, Session: session, Store: n.store, Client: n.client, Consensus: n.raft,
		Membership: n.gossip, Dispatcher: n.dispatcher, Config: cfg.Idempotency, Hooks: cfg.Hooks,
		RequestTimeout: cfg.Proxy.RequestTimeout.Std(), Events: bus, Logger: log,
	})
	n.tasks = tasks.New(tasks.Options{
		NodeID: self.ID, Session: session, Store: n.store, Client: n.client, Consensus: n.raft,
		Membership: n.gossip, Protector: n.protector, MaxBody: cfg.Proxy.MaxProtectedBody, Events: bus, Logger: log,
	})
	n.ingress = proxy.NewServer(proxy.NewHandler(proxy.HandlerOptions{
		Dispatcher: n.dispatcher, Protector: n.protector, Internal: n.tasks.Handler(),
		Ready: n.ready.Load, Config: cfg.Proxy, Events: bus, Logger: log,
	}))
	n.checker = health.New(health.Options{
		NodeID: self.ID, Store: n.store, Publisher: n.gossip, Config: cfg.Health, Events: bus, Logger: log,
	})
	n.cluster = cluster.New(cluster.Options{
		Self: self.ID, Version: version, Raft: n.raft, Store: n.store, Conns: n.pool, Members: n.gossip,
		InFlight: func() int { return int(n.dispatcher.InFlight()) },
		Voters:   cfg.Raft.Voters, Events: bus, Logger: log,
	})
	n.sync = &configSync{
		path: path, markPath: filepath.Join(cfg.Node.DataDir, "config.sync"), nodeID: self.ID,
		store: n.store, client: n.client, poll: configPoll, log: log,
	}
	if n.server, err = rpc.NewServer(id, n.store.Removed); err != nil {
		return nil, fmt.Errorf("create peer server: %w", err)
	}
	n.raft.Register(n.server)
	n.cluster.Register(n.server)
	meshv1.RegisterForwardServiceServer(n.server, proxy.NewForwardServer(n.dispatcher))
	meshv1.RegisterTrafficServiceServer(n.server, traffic.NewServer(n.traffic))
	meshv1.RegisterRequestLogServiceServer(n.server, requestlog.NewServer(bus))
	return n, n.newControl(path, version, bus, faults)
}

func (n *Node) newControl(path, version string, bus *events.Bus, faults *fault.Switch) error {
	if !n.cfg.Faults.Enabled {
		faults = nil
	}
	var err error
	n.control, err = control.New(control.Options{
		NodeID: n.self.ID, NodeName: n.self.Name, Version: version,
		Listen: n.cfg.Listen.Control, Advertise: n.cfg.Node.Advertise,
		PasswordHash: n.cfg.Dashboard.PasswordHash, TargetVoters: n.cfg.Raft.Voters,
		Consensus: n.raft, Membership: n.gossip, Store: n.store, Client: n.client, Events: bus,
		Cluster: n.cluster, Resolver: operator{n.resolver}, Tasks: n.tasks,
		CheckEndpoint: checkEndpoint(endpointcheck.New(n.dispatcher)),
		Traffic: traffic.NewCollector(traffic.CollectorOptions{
			NodeID: n.self.ID, Recorder: n.traffic, Registry: n.store, Membership: n.gossip, Peers: n.pool,
			Logger: n.log, Now: time.Now,
		}),
		RequestLog: requestlog.NewCollector(requestlog.CollectorOptions{
			NodeID: n.self.ID, Events: bus, Registry: n.store, Membership: n.gossip, Peers: n.pool, Logger: n.log,
		}),
		Config: configFile{path}, Faults: faults, Log: n.log,
	})
	if err != nil {
		return fmt.Errorf("create control API: %w", err)
	}
	n.dashboard = &http.Server{
		Handler: n.control.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	return nil
}

// peerAddr finds the address of a node. After a restart the state is empty until
// a leader is found, and finding one needs addresses: those in the Raft
// configuration, which is read from disk, serve until then.
func (n *Node) peerAddr(id core.NodeID) (string, bool) {
	if peer, ok := n.store.Node(id); ok {
		return peer.PeerAddr, true
	}
	for _, s := range n.raft.Status().Servers {
		if s.ID == id && s.Addr != "" {
			return s.Addr, true
		}
	}
	return "", false
}

// peers lists every other node this one has heard of, from the same sources as
// peerAddr and from the reply to its join. A node can appear more than once,
// with different addresses.
func (n *Node) peers() []identity.Peer {
	var out []identity.Peer
	for _, peer := range n.store.Nodes() {
		out = append(out, identity.Peer{ID: peer.ID, PeerAddr: peer.PeerAddr, GossipAddr: peer.GossipAddr})
	}
	for _, s := range n.raft.Status().Servers {
		out = append(out, identity.Peer{ID: s.ID, PeerAddr: s.Addr})
	}
	out = append(out, n.seeds...)
	return slices.DeleteFunc(out, func(p identity.Peer) bool { return p.ID == n.self.ID || p.PeerAddr == "" })
}

// somePeers returns up to limit of the peers, chosen at random.
func somePeers(peers []identity.Peer, limit int) []identity.Peer {
	mathrand.Shuffle(len(peers), func(i, j int) { peers[i], peers[j] = peers[j], peers[i] }) //nolint:gosec // which peers are asked is no secret
	return peers[:min(limit, len(peers))]
}

// gossipSeeds lists the gossip addresses of the other nodes. Until the local
// state is complete it also uses the nodes named when this one joined.
func gossipSeeds(store *state.Store, self core.NodeID, joined []identity.Peer) func() []string {
	return func() []string {
		var out []string
		for _, peer := range store.Nodes() {
			if peer.ID != self {
				out = append(out, peer.GossipAddr)
			}
		}
		if len(out) > 0 {
			return out
		}
		for _, peer := range joined {
			out = append(out, peer.GossipAddr)
		}
		return out
	}
}

func gossipResolver(store *state.Store, joined []identity.Peer) func(string) (core.NodeID, bool) {
	return func(addr string) (core.NodeID, bool) {
		for _, peer := range store.Nodes() {
			if peer.GossipAddr == addr {
				return peer.ID, true
			}
		}
		for _, peer := range joined {
			if peer.GossipAddr == addr {
				return peer.ID, true
			}
		}
		return "", false
	}
}

// Run serves until ctx ends, a component fails or the cluster removes the
// node. It returns after everything has stopped.
func (n *Node) Run(ctx context.Context) error {
	listeners, err := listenAll(ctx, n.cfg.Listen.Peer, n.cfg.Listen.Proxy, n.cfg.Listen.Control)
	if err != nil {
		return errors.Join(err, n.closeCore())
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	var wg sync.WaitGroup
	start := func(name string, run func() error) {
		wg.Go(func() {
			if err := run(); err != nil && ctx.Err() == nil {
				stop(fmt.Errorf("%s: %w", name, err))
			}
		})
	}
	start("peer server", func() error { return n.server.Serve(listeners[0]) })
	err = n.raft.Start()
	if err == nil {
		err = n.gossip.Start(ctx)
	}
	if err != nil {
		stop(nil)
		for _, l := range listeners[1:] {
			_ = l.Close() // never served
		}
		err = errors.Join(fmt.Errorf("start node: %w", err), n.closeCore())
		wg.Wait()
		return err
	}
	start("proxy", func() error { return n.ingress.Serve(listeners[1]) })
	start("control API", func() error { return n.dashboard.Serve(listeners[2]) })
	checksDone := make(chan struct{})
	start("health checks", func() error {
		defer close(checksDone)
		return n.checker.Run(ctx)
	})
	start("cluster manager", func() error { return n.cluster.Run(ctx) })
	start("failure hooks", func() error { return n.resolver.Run(ctx) })
	// Tasks are handed back after the copies here are announced as unhealthy, so
	// that they do not return at once. Hence a context of their own.
	taskCtx, stopTasks := context.WithCancel(context.WithoutCancel(ctx))
	defer stopTasks()
	tasksDone := make(chan struct{})
	start("agent tasks", func() error {
		defer close(tasksDone)
		return n.tasks.Run(taskCtx, listeners[1].Addr().String())
	})
	start("registration", func() error { return n.register(ctx) })
	start("removal watch", func() error { return n.watchRemoval(ctx) })
	start("peer watch", func() error { return n.watchPeers(ctx) })
	n.log.Info("node is running", "name", n.self.Name, "id", n.self.ID,
		"proxy", listeners[1].Addr().String(), "dashboard", "http://"+listeners[2].Addr().String())

	<-ctx.Done()
	n.log.Info("node is stopping")
	<-checksDone // no check may announce a copy as healthy again
	stopRunner := func() <-chan struct{} { stopTasks(); return tasksDone }
	err = n.shutdown(stopRunner) //nolint:contextcheck // ctx has ended; stopping has its own time limits
	wg.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		err = errors.Join(cause, err)
	}
	return err
}

func listenAll(ctx context.Context, addrs ...string) ([]net.Listener, error) {
	var lc net.ListenConfig
	out := make([]net.Listener, 0, len(addrs))
	for _, addr := range addrs {
		l, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			for _, open := range out {
				_ = open.Close() // already failing
			}
			return nil, fmt.Errorf("listen on %s: %w", addr, err)
		}
		out = append(out, l)
	}
	return out, nil
}

// register announces this node's current addresses and version, then keeps the
// config file in sync. Both need the complete replicated state, hence the barrier.
func (n *Node) register(ctx context.Context) error {
	for {
		err := n.registerOnce(ctx)
		if err == nil {
			return n.sync.Run(ctx)
		}
		if rpc.RefusedAsRemoved(err) {
			return ErrRemoved
		}
		n.log.Debug("not registered yet", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(registerRetry):
		}
	}
}

func (n *Node) registerOnce(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, clusterTimeout)
	defer cancel()
	// After a change of address the leader cannot reach this node, so it would
	// never learn who leads. It therefore tells any member first. Failing is
	// fine if the address is still the old one.
	var announceErr error
	if peers := somePeers(n.peers(), announcePeers); len(peers) > 0 {
		announceErr = n.cluster.Announce(ctx, n.self, peers)
		if rpc.RefusedAsRemoved(announceErr) {
			return announceErr
		}
	}
	if err := n.raft.Barrier(ctx); err != nil {
		return errors.Join(fmt.Errorf("wait for the cluster: %w", err), announceErr)
	}
	n.ready.Store(true)
	if have, ok := n.store.Node(n.self.ID); ok {
		want := n.self
		want.JoinedAt, want.Draining = have.JoinedAt, have.Draining
		if have == want {
			return nil
		}
	}
	return n.client.UpsertNode(ctx, n.self)
}

// watchRemoval ends the node once it is removed. A removed node may never
// receive that entry of the log, so it also asks the others while it has no leader.
func (n *Node) watchRemoval(ctx context.Context) error {
	changed, stop := n.store.Watch()
	defer stop()
	ticker := time.NewTicker(removalPoll)
	defer ticker.Stop()
	for {
		if n.store.Removed(n.self.ID) || (n.raft.Status().LeaderID == "" && n.refusedByPeers(ctx)) {
			return ErrRemoved
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		case <-ticker.C:
		}
	}
}

func (n *Node) refusedByPeers(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for _, peer := range somePeers(n.peers(), removalPeers) {
		conn, err := n.pool.Conn(peer.ID)
		if err != nil {
			continue
		}
		_, err = meshv1.NewClusterServiceClient(conn).InFlight(ctx, &meshv1.InFlightRequest{})
		if rpc.RefusedAsRemoved(err) {
			return true
		}
	}
	return false
}

// watchPeers cuts the connections to nodes that gossip has just declared dead,
// so that calls to them fail at once instead of waiting for a timeout.
func (n *Node) watchPeers(ctx context.Context) error {
	changed, stop := n.gossip.Watch()
	defer stop()
	dead := map[core.NodeID]bool{}
	for {
		for _, m := range n.gossip.Members() {
			isDead := m.Liveness == core.Dead
			if isDead && !dead[m.ID] {
				n.pool.Reset(m.ID)
			}
			dead[m.ID] = isDead
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
	}
}

// shutdown stops in the order that lets running requests finish: first the
// ways in, then the saving of outcomes, then the cluster connections. stopTasks
// ends the agent runs; the channel it returns is closed when that is done.
func (n *Node) shutdown(stopTasks func() <-chan struct{}) error {
	// The others stop sending requests here before gossip calls this node gone,
	// which would cut the requests that are still running.
	for _, c := range n.sync.ownCopies() {
		n.gossip.PublishHealth(c.ID, false)
	}
	tasksDone := stopTasks()
	var errs []error
	if err := n.control.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close live feeds: %w", err))
	}
	// Each server has its own time limit, so that a slow call to the dashboard
	// takes nothing from the running requests.
	stopped := make(chan error, 2)
	go func() { stopped <- stopServer(n.dashboard, dashboardTimeout) }()
	go func() { stopped <- stopServer(n.ingress, drainTimeout) }()
	forwardedUntil := time.Now().Add(drainTimeout)
	errs = append(errs, <-stopped, <-stopped)
	for n.dispatcher.InFlight() > 0 && time.Now().Before(forwardedUntil) {
		time.Sleep(20 * time.Millisecond)
	}
	<-tasksDone // it limits its own time
	saveCtx, cancelSave := context.WithTimeout(context.Background(), saveTimeout)
	defer cancelSave()
	if err := n.protector.Close(saveCtx); err != nil {
		errs = append(errs, fmt.Errorf("save request outcomes: %w", err))
	}
	if st := n.raft.Status(); st.Role == core.RoleLeader && len(st.Servers) > 1 {
		moveCtx, cancelMove := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelMove()
		if err := n.raft.TransferLeadership(moveCtx); err != nil {
			n.log.Debug("leadership was not handed over", "error", err) // the others elect a leader anyway
		}
	}
	if err := n.gossip.Leave(time.Second); err != nil {
		n.log.Debug("leaving was not announced", "error", err) // the others notice anyway
	}
	return errors.Join(append(errs, n.closeCore())...)
}

func stopServer(srv *http.Server, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		return errors.Join(fmt.Errorf("stop HTTP server: %w", err), srv.Close())
	}
	return nil
}

func (n *Node) closeCore() error {
	n.server.Close()
	err := errors.Join(n.gossip.Close(), n.raft.Close())
	n.dispatcher.Close()
	n.pool.Close()
	return err
}
