// Package controltest provides in-memory stand-ins for what a control.Server
// depends on. Tests and the dashboard's development server share them.
package controltest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// Consensus applies every command at once to a local store.
type Consensus struct {
	// The embedded interface is nil: membership changes are not faked.
	core.Consensus

	store *state.Store

	mu     sync.Mutex
	err    error
	status core.RaftStatus
}

// Propose implements core.Consensus.
func (c *Consensus) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	c.status.LastIndex++
	c.status.CommitIndex, c.status.AppliedIndex = c.status.LastIndex, c.status.LastIndex
	return c.store.Apply(c.status.LastIndex, cmd), nil
}

// Barrier implements core.Consensus. The store is never behind.
func (c *Consensus) Barrier(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Status implements core.Consensus.
func (c *Consensus) Status() core.RaftStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.status
	st.Servers = slices.Clone(st.Servers)
	return st
}

// Update changes the reported status.
func (c *Consensus) Update(f func(*core.RaftStatus)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f(&c.status)
}

// Fail makes every later Propose return err; nil ends that.
func (c *Consensus) Fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = err
}

// Membership is a gossip view that the test sets.
type Membership struct {
	mu      sync.Mutex
	members map[core.NodeID]core.Member
	healthy map[core.CopyID]bool
}

// Set records the liveness of a node.
func (m *Membership) Set(id core.NodeID, l core.Liveness, since time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.members[id] = core.Member{ID: id, Liveness: l, Since: since, Session: "session-" + string(id)}
}

// Liveness implements core.Membership.
func (m *Membership) Liveness(id core.NodeID) core.Liveness {
	m.mu.Lock()
	defer m.mu.Unlock()
	if member, ok := m.members[id]; ok {
		return member.Liveness
	}
	return core.Dead
}

// Members implements core.Membership.
func (m *Membership) Members() []core.Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.Member, 0, len(m.members))
	for _, member := range m.members {
		out = append(out, member)
	}
	return out
}

// PublishHealth implements core.Membership.
func (m *Membership) PublishHealth(id core.CopyID, healthy bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.healthy[id] = healthy
}

// Healthy implements core.Membership.
func (m *Membership) Healthy(id core.CopyID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.healthy[id]
}

// Mesh is a complete set of fakes for one node.
type Mesh struct {
	Store      *state.Store
	Client     *state.Client
	Consensus  *Consensus
	Membership *Membership
	Events     *events.Bus
	Faults     *fault.Switch
	Traffic    *Traffic
	Tasks      *Tasks
	// Config is what ConfigYAML returns.
	Config []byte
	// DrainTime is how long RemoveNode takes.
	DrainTime time.Duration
	// CheckEndpoint is used for endpoint checks.
	CheckEndpoint control.EndpointCheckFunc
}

// Secrets that must never show up in an answer.
const (
	GossipKey = "gossip-key-that-is-32-bytes-long"
	CAKey     = "ca-private-key-in-der"
)

// NewMesh returns an initialized cluster whose only node is id.
func NewMesh(ctx context.Context, id core.NodeID, name string) (*Mesh, error) {
	store := state.NewStore()
	consensus := &Consensus{store: store, status: core.RaftStatus{
		ID: id, LeaderID: id, Role: core.RoleLeader, Term: 1,
		Servers: []core.RaftServer{{ID: id, Voter: true}},
	}}
	m := &Mesh{
		Store: store, Client: state.NewClient(consensus, time.Now), Consensus: consensus,
		Membership: &Membership{members: map[core.NodeID]core.Member{}, healthy: map[core.CopyID]bool{}},
		Events:     events.NewBus(events.DefaultOptions()), Faults: fault.NewSwitch(),
		Traffic: &Traffic{Now: time.Now, recorders: map[core.NodeID]*traffic.Recorder{}, logs: map[core.NodeID]*events.Bus{}},
		Tasks:   &Tasks{Now: time.Now, store: store, tasks: map[string]savedTask{}},
		CheckEndpoint: func(context.Context, string, []control.CheckStep) (control.CheckResult, error) {
			return control.CheckResult{Consistent: true}, nil
		},
	}
	m.Membership.Set(id, core.Alive, time.Now())
	err := m.Client.InitCluster(ctx, state.Cluster{
		ID: "c1f0e9d2-demo", CACertDER: []byte("ca-certificate"), CAKeyDER: []byte(CAKey), GossipKey: []byte(GossipKey),
	}, core.Node{ID: id, Name: name, PeerAddr: "192.168.1.10:7443", GossipAddr: "192.168.1.10:7946", Version: "0.1.0", JoinedAt: time.Now().UTC()})
	if err != nil {
		return nil, fmt.Errorf("init cluster: %w", err)
	}
	return m, nil
}

// AddNode registers another alive node.
func (m *Mesh) AddNode(ctx context.Context, n core.Node, voter bool) error {
	if err := m.Client.UpsertNode(ctx, n); err != nil {
		return fmt.Errorf("add node: %w", err)
	}
	m.Consensus.Update(func(st *core.RaftStatus) {
		st.Servers = append(st.Servers, core.RaftServer{ID: n.ID, Addr: n.PeerAddr, Voter: voter})
	})
	m.Membership.Set(n.ID, core.Alive, time.Now())
	return nil
}

// AddCopy registers a copy and announces its health.
func (m *Mesh) AddCopy(ctx context.Context, node core.NodeID, service string, port int, healthy bool) (core.CopyID, error) {
	c := core.ServiceCopy{
		ID: core.NewCopyID(node, service, "127.0.0.1", port), Service: service, NodeID: node,
		Address: "127.0.0.1", Port: port, HealthPath: "/health",
	}
	if err := m.Client.PutCopy(ctx, c); err != nil {
		return "", fmt.Errorf("add copy: %w", err)
	}
	m.Membership.PublishHealth(c.ID, healthy)
	return c.ID, nil
}

// AddUnknown adds an idempotency record with an unknown outcome.
func (m *Mesh) AddUnknown(ctx context.Context, key core.RecordKey, attemptID string, owner core.NodeID, reason string) error {
	_, err := m.Client.Begin(ctx, state.BeginParams{
		Key: key, Fingerprint: "fingerprint-" + attemptID, AttemptID: attemptID, OwnerNode: owner, OwnerSession: "s",
	})
	if err != nil {
		return fmt.Errorf("begin record: %w", err)
	}
	if err := m.Client.MarkUnknown(ctx, key, attemptID, reason); err != nil {
		return fmt.Errorf("mark record unknown: %w", err)
	}
	return nil
}

// Options wires the fakes into the options of a server for the first node.
func (m *Mesh) Options(listen string) control.Options {
	st := m.Consensus.Status()
	self, _ := m.Store.Node(st.ID)
	collector := traffic.NewCollector(traffic.CollectorOptions{
		NodeID: self.ID, Recorder: m.Traffic.Recorder(self.ID), Registry: m.Store,
		Membership: m.Membership, Peers: m.Traffic, Logger: slog.New(slog.DiscardHandler), Now: time.Now,
	})
	return control.Options{
		NodeID: self.ID, NodeName: self.Name, Version: self.Version,
		Listen: listen, Advertise: "192.168.1.10", TargetVoters: 3,
		Consensus: m.Consensus, Membership: m.Membership, Store: m.Store, Client: m.Client,
		Events: m.Events, Cluster: m, Resolver: m, Config: m, Faults: m.Faults, Traffic: collector, Tasks: m.Tasks,
		RequestLog: requestlog.NewCollector(requestlog.CollectorOptions{
			NodeID: self.ID, Events: m.Events, Registry: m.Store,
			Membership: m.Membership, Peers: m.Traffic, Logger: slog.New(slog.DiscardHandler),
		}),
		CheckEndpoint: func(ctx context.Context, service string, steps []control.CheckStep) (control.CheckResult, error) {
			return m.CheckEndpoint(ctx, service, steps)
		},
		Log: slog.New(slog.DiscardHandler),
	}
}

// CreateToken implements control.Cluster.
func (m *Mesh) CreateToken(ctx context.Context) (string, time.Time, error) {
	token, expires := rand.Text()+"."+rand.Text(), time.Now().Add(10*time.Minute)
	if err := m.Client.CreateToken(ctx, "hash-of-"+token, expires); err != nil {
		return "", time.Time{}, fmt.Errorf("create token: %w", err)
	}
	return token, expires, nil
}

// CheckRemoval implements control.Cluster.
func (m *Mesh) CheckRemoval(id core.NodeID) error {
	voters, alive := 0, 0
	for _, server := range m.Consensus.Status().Servers {
		if server.ID == id && !server.Voter {
			return nil
		}
		if server.ID == id || !server.Voter {
			continue
		}
		voters++
		if m.Membership.Liveness(server.ID) == core.Alive {
			alive++
		}
	}
	if alive < voters/2+1 {
		return fmt.Errorf("%w: only %d of the %d remaining voters would be reachable", core.ErrWouldBreakMajority, alive, voters)
	}
	return nil
}

// RemoveNode implements control.Cluster.
func (m *Mesh) RemoveNode(ctx context.Context, id core.NodeID) error {
	if err := m.CheckRemoval(id); err != nil {
		return err
	}
	if err := m.Client.SetDraining(ctx, id, true); err != nil {
		return fmt.Errorf("drain: %w", err)
	}
	select {
	case <-time.After(m.DrainTime):
	case <-ctx.Done():
		return fmt.Errorf("drain: %w", ctx.Err())
	}
	m.Consensus.Update(func(st *core.RaftStatus) {
		st.Servers = slices.DeleteFunc(st.Servers, func(s core.RaftServer) bool { return s.ID == id })
	})
	if err := m.Client.DeleteNode(ctx, id); err != nil {
		return fmt.Errorf("delete node: %w", err)
	}
	return nil
}

// Resolve implements control.Resolver.
func (m *Mesh) Resolve(ctx context.Context, attemptID string, completed bool, resp *core.SavedResponse) error {
	for _, r := range m.Store.OpenRecords() {
		if r.AttemptID != attemptID {
			continue
		}
		if completed {
			return m.Client.ResolveCompleted(ctx, r.Key, attemptID, *resp)
		}
		return m.Client.ResolveNotDone(ctx, r.Key, attemptID)
	}
	return fmt.Errorf("%w: idempotency record", core.ErrNotFound)
}

// ConfigYAML implements control.ConfigSource.
func (m *Mesh) ConfigYAML() ([]byte, error) {
	if m.Config == nil {
		return nil, errors.New("no config set")
	}
	return m.Config, nil
}

// CheckRule implements control.ConfigSource. No external hook host is allowed.
func (m *Mesh) CheckRule(r core.Rule) error {
	for _, h := range []*core.Hook{r.Check, r.Notify} {
		if h != nil && h.IsAbsolute() {
			return fmt.Errorf("%w: rule %q: the hook host is not in hooks.allowed_hosts", core.ErrInvalid, r.ID())
		}
	}
	return nil
}
