// Package membership is the gossip view of the cluster: which nodes are alive,
// suspected or dead, and which service copies their nodes call healthy. It is
// built on hashicorp/memberlist.
package membership

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

const (
	streamTimeout = 2 * time.Second
	// pushPullInterval bounds how long a lost broadcast stays unnoticed.
	pushPullInterval = 5 * time.Second
	// retransmitMult is twice memberlist's default. Targets are random, so in
	// a cluster of three, four transmissions miss a node one time in eight.
	retransmitMult = 8
	// tickInterval is how often lost nodes are contacted again.
	tickInterval = time.Second
	// joinsPerTick limits the lost nodes contacted at once.
	joinsPerTick = 4
	// conflictWindow is how long this node keeps announcing itself after
	// another node was seen to hold its old address.
	conflictWindow = 5 * time.Second
)

// Options configures a Gossip. Callbacks must not block and must not call back
// into the Gossip.
type Options struct {
	ID      core.NodeID
	Name    string
	Session string // new on every process start
	// ListenAddr is host:port for TCP and UDP; port 0 picks a free one.
	ListenAddr string
	// AdvertiseAddr is host:port as other nodes reach it. Port 0 means the
	// listening port, and an empty address means the listening address.
	AdvertiseAddr string
	Key           []byte // 32 bytes
	Config        config.Gossip
	// Seeds returns the gossip addresses of the registered nodes. Those that
	// are not alive are contacted again and again.
	Seeds func() []string
	// Resolve returns the registered node with the given gossip address.
	Resolve func(addr string) (core.NodeID, bool)
	// Removed reports nodes that left the cluster for good. They are ignored.
	Removed func(core.NodeID) bool
	Fault   *fault.Switch
	Events  *events.Bus
	Logger  *slog.Logger
}

type member struct {
	name     string
	session  string
	addr     string // IP:port
	liveness core.Liveness
	since    time.Time
	// round counts refuted suspicions, see message.Seq.
	round        uint64
	suspectUntil time.Time
}

// Gossip implements core.Membership. It is safe for concurrent use.
//
// Lock order: memberlist calls the delegate with its node lock held, and the
// delegate takes mu. So mu must not be held while calling into memberlist.
type Gossip struct {
	opts      Options
	log       *slog.Logger
	list      *memberlist.Memberlist // set by Start
	transport *transport             // set by Start
	queue     *memberlist.TransmitLimitedQueue
	stop      context.CancelFunc
	wg        sync.WaitGroup
	closed    atomic.Bool

	mu            sync.RWMutex
	members       map[core.NodeID]*member // without this node
	health        *healthTable
	seq           uint64 // of this node's health announcements
	selfRound     uint64
	started       time.Time
	conflictUntil time.Time
	watchers      map[chan struct{}]struct{}
}

var _ core.Membership = (*Gossip)(nil)

// New returns a Gossip that knows only this node. Call Start to join in.
func New(opts Options) (*Gossip, error) {
	if len(opts.Key) != 32 {
		return nil, fmt.Errorf("%w: gossip key must have 32 bytes", core.ErrInvalid)
	}
	g := &Gossip{
		opts: opts, log: opts.Logger.With("component", "gossip"),
		members: map[core.NodeID]*member{}, health: newHealthTable(),
		started: time.Now().UTC(), watchers: map[chan struct{}]struct{}{},
	}
	g.queue = &memberlist.TransmitLimitedQueue{RetransmitMult: retransmitMult, NumNodes: g.count}
	return g, nil
}

// Start binds the listeners and begins to gossip. ctx limits the start only.
func (g *Gossip) Start(ctx context.Context) error {
	logger := log.New(logWriter{g}, "", 0)
	t, err := newTransport(ctx, g.opts.ListenAddr, g.opts.AdvertiseAddr, g.opts.Fault, g.nodeAt, logger)
	if err != nil {
		return err
	}
	g.transport = t
	d := &delegate{g}
	c := memberlist.DefaultLANConfig()
	c.Name = string(g.opts.ID)
	c.Transport = t
	c.Logger = logger
	c.SecretKey = g.opts.Key
	c.Delegate, c.Events, c.Alive, c.Ping = d, d, d, d
	c.ProbeInterval = g.opts.Config.ProbeInterval.Std()
	c.ProbeTimeout = g.opts.Config.ProbeTimeout.Std()
	c.SuspicionMult = g.opts.Config.SuspicionMult
	c.GossipInterval = g.opts.Config.GossipInterval.Std()
	// The defaults stretch detection many times over when few nodes confirm a
	// suspicion. A small cluster must fail over in seconds, and a node that is
	// declared dead by mistake comes back by itself.
	c.SuspicionMaxTimeoutMult = 1
	c.AwarenessMaxMultiplier = 2
	c.RetransmitMult = retransmitMult
	c.TCPTimeout = streamTimeout
	c.PushPullInterval = pushPullInterval
	// A dead node may return at another address at once.
	c.DeadNodeReclaimTime = time.Nanosecond
	if g.list, err = memberlist.Create(c); err != nil {
		_ = t.Shutdown() // nothing uses it yet
		return fmt.Errorf("start gossip: %w", err)
	}
	run, stop := context.WithCancel(context.WithoutCancel(ctx))
	g.stop = stop
	g.wg.Go(func() { g.maintain(run) })
	return nil
}

// Addr returns the advertised gossip address, or "" before Start.
func (g *Gossip) Addr() string {
	if g.transport == nil {
		return ""
	}
	return g.transport.advertised()
}

// Leave tells the others that this node stops, so that they need not find out.
// Call Close afterwards. It does nothing if gossip is not running.
func (g *Gossip) Leave(timeout time.Duration) error {
	if g.list == nil || g.closed.Load() {
		return nil
	}
	if err := g.list.Leave(timeout); err != nil {
		return fmt.Errorf("leave gossip: %w", err)
	}
	return nil
}

// Close stops gossip without telling the others.
func (g *Gossip) Close() error {
	if g.list == nil {
		return nil
	}
	g.closed.Store(true) // memberlist panics if it is told to leave later
	g.stop()
	// Shutdown also aborts the dials that maintain may be waiting for.
	err := g.list.Shutdown()
	g.wg.Wait()
	if err != nil {
		return fmt.Errorf("stop gossip: %w", err)
	}
	return nil
}

// Liveness implements core.Membership.
func (g *Gossip) Liveness(id core.NodeID) core.Liveness {
	if id == g.opts.ID {
		return core.Alive
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if m, ok := g.members[id]; ok {
		return m.liveness
	}
	return core.Dead
}

// Members implements core.Membership. It returns every node seen since the
// start, this one included, ordered by ID.
func (g *Gossip) Members() []core.Member {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]core.Member, 0, len(g.members)+1)
	out = append(out, core.Member{ID: g.opts.ID, Liveness: core.Alive, Since: g.started, Session: g.opts.Session})
	for id, m := range g.members {
		out = append(out, core.Member{ID: id, Liveness: m.liveness, Since: m.since, Session: m.session})
	}
	slices.SortFunc(out, func(a, b core.Member) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// PublishHealth implements core.Membership. Announcing an unchanged value
// costs nothing.
func (g *Gossip) PublishHealth(id core.CopyID, healthy bool) {
	if owner(id) != g.opts.ID {
		g.log.Error("refusing to announce the health of another node's copy", "copy", id)
		return
	}
	var e effects
	g.mu.Lock()
	s := g.health.find(g.opts.ID, g.opts.Session)
	known := false
	if s != nil {
		var old copyHealth
		old, known = s.copies[id]
		known = known && old.healthy == healthy
	}
	if !known {
		g.seq++
		g.health.set(g.opts.ID, g.opts.Session, g.opts.Session, id, copyHealth{g.seq, healthy})
		e.changed = true
		e.send(message{Kind: kindHealth, Node: g.opts.ID, Session: g.opts.Session, Seq: g.seq, Copy: id, Healthy: healthy})
	}
	g.mu.Unlock()
	g.perform(e)
}

// Healthy implements core.Membership. Copies on a dead node are unhealthy.
func (g *Gossip) Healthy(id core.CopyID) bool {
	node := owner(id)
	g.mu.RLock()
	defer g.mu.RUnlock()
	if node == g.opts.ID {
		return g.health.healthy(node, g.opts.Session, id)
	}
	m, ok := g.members[node]
	return ok && m.liveness != core.Dead && g.health.healthy(node, m.session, id)
}

// Watch returns a channel that receives after liveness or health changes.
// Bursts are coalesced. Call the returned function to stop.
func (g *Gossip) Watch() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.watchers[ch] = struct{}{}
	return ch, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		delete(g.watchers, ch)
	}
}

// count is called with the queue's lock held, which other code may take while
// memberlist's node lock is held. So it must not ask memberlist.
func (g *Gossip) count() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	n := 1
	for _, m := range g.members {
		if m.liveness != core.Dead {
			n++
		}
	}
	return n
}

func (g *Gossip) nodeAt(addr string) (core.NodeID, bool) {
	g.mu.RLock()
	for id, m := range g.members {
		if m.addr == addr {
			g.mu.RUnlock()
			return id, true
		}
	}
	g.mu.RUnlock()
	return g.opts.Resolve(addr)
}

// effects collects what a state change causes, to be done without the lock.
type effects struct {
	changed  bool
	messages []message
	events   []event
}

type event struct {
	kind events.Type
	text string
}

func (e *effects) send(m message) { e.messages = append(e.messages, m) }

func (e *effects) note(kind events.Type, format string, args ...any) {
	e.changed = true
	e.events = append(e.events, event{kind, fmt.Sprintf(format, args...)})
}

func (g *Gossip) perform(e effects) {
	for _, m := range e.messages {
		b, err := newBroadcast(m)
		if err != nil { // unreachable: a message holds only strings and numbers
			g.log.Error("encode gossip message", "error", err)
			continue
		}
		g.queue.QueueBroadcast(b)
	}
	for _, ev := range e.events {
		g.opts.Events.Publish(ev.kind, ev.text)
	}
	if !e.changed {
		return
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	for ch := range g.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// maintain runs until ctx ends.
func (g *Gossip) maintain(ctx context.Context) {
	tick := time.NewTicker(tickInterval)
	defer tick.Stop()
	for {
		g.expire(time.Now())
		g.rejoin(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// expire ends suspicions that led to nothing and forgets removed nodes.
func (g *Gossip) expire(now time.Time) {
	g.mu.RLock()
	ids := slices.Collect(maps.Keys(g.members))
	ids = slices.AppendSeq(ids, maps.Keys(g.health.nodes))
	g.mu.RUnlock()
	ids = slices.DeleteFunc(ids, func(id core.NodeID) bool { return !g.opts.Removed(id) })
	var e effects
	g.mu.Lock()
	for _, id := range ids {
		if _, ok := g.members[id]; ok {
			e.changed = true
		}
		delete(g.members, id)
		g.health.forget(id)
	}
	for _, m := range g.members {
		if m.liveness == core.Suspected && now.After(m.suspectUntil) {
			m.clear(&e, m.round+1, now)
		}
	}
	g.mu.Unlock()
	g.perform(e)
}

// suspicionWindow is when memberlist has settled a suspicion one way or the
// other: its own timeout plus two slow probes.
func (g *Gossip) suspicionWindow(nodes int) time.Duration {
	c := g.opts.Config
	scale := math.Max(1, math.Log10(float64(nodes)))
	return time.Duration(float64(c.SuspicionMult)*scale*float64(c.ProbeInterval)) + 4*c.ProbeInterval.Std()
}

// rejoin contacts registered nodes that are not alive in gossip, so that the
// halves of a healed partition find each other.
func (g *Gossip) rejoin(ctx context.Context) {
	targets := g.lostNodes()
	g.mu.RLock()
	if time.Now().Before(g.conflictUntil) {
		// Others still hold this node's old address. They take the new one as
		// soon as they have declared the old one dead.
		for id, m := range g.members {
			if m.liveness != core.Dead {
				targets = append(targets, memberlist.Address{Name: string(id), Addr: m.addr})
			}
		}
	}
	g.mu.RUnlock()
	var wg sync.WaitGroup
	//nolint:gosec // only spreads the attempts over the targets
	rand.Shuffle(len(targets), func(i, j int) { targets[i], targets[j] = targets[j], targets[i] })
	for _, a := range targets[:min(len(targets), joinsPerTick)] {
		wg.Go(func() {
			if err := g.join(ctx, a); err != nil {
				g.log.Debug("contact lost node", "node", a.Name, "addr", a.Addr, "error", err)
			}
		})
	}
	wg.Wait()
}

func (g *Gossip) lostNodes() []memberlist.Address {
	var out []memberlist.Address
	for _, addr := range g.opts.Seeds() {
		id, known := g.nodeAt(addr)
		if addr == g.Addr() || known && (id == g.opts.ID || g.Liveness(id) != core.Dead) {
			continue
		}
		out = append(out, memberlist.Address{Name: string(id), Addr: addr})
	}
	return out
}

func (g *Gossip) join(ctx context.Context, a memberlist.Address) error {
	ctx, cancel := context.WithTimeout(ctx, streamTimeout)
	defer cancel()
	// memberlist's own lookup is slower and cannot be canceled.
	ip, port, err := resolve(ctx, a.Addr)
	if err != nil {
		return err
	}
	target := net.JoinHostPort(ip.String(), strconv.Itoa(port))
	if a.Name != "" {
		target = a.Name + "/" + target // memberlist's way to name the node
	}
	if _, err := g.list.Join([]string{target}); err != nil {
		return fmt.Errorf("join gossip: %w", err)
	}
	return nil
}
