package membership

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

// meta travels with memberlist's alive messages, which it orders correctly
// even across restarts. So the session in it is always the latest.
type meta struct {
	Session string `json:"s"`
	Name    string `json:"n"`
}

// delegate receives memberlist's callbacks. Those of EventDelegate and
// AliveDelegate run with memberlist's node lock held.
type delegate struct{ g *Gossip }

var (
	_ memberlist.Delegate      = (*delegate)(nil)
	_ memberlist.EventDelegate = (*delegate)(nil)
	_ memberlist.AliveDelegate = (*delegate)(nil)
	_ memberlist.PingDelegate  = (*delegate)(nil)
)

// parseMeta checks everything that a node says about itself.
func parseMeta(n *memberlist.Node) (meta, error) {
	var info meta
	if err := json.Unmarshal(n.Meta, &info); err != nil {
		return meta{}, fmt.Errorf("gossip metadata of %q: %w", n.Name, err)
	}
	if !validID(n.Name) || !validID(info.Session) {
		return meta{}, rejected("bad node ID or session")
	}
	return info, core.ValidateName(info.Name)
}

func nodeAddr(n *memberlist.Node) string {
	return net.JoinHostPort(n.Addr.String(), strconv.Itoa(int(n.Port)))
}

// NodeMeta implements memberlist.Delegate.
func (d *delegate) NodeMeta(int) []byte {
	raw, err := json.Marshal(meta{Session: d.g.opts.Session, Name: d.g.opts.Name})
	if err != nil { // unreachable: two strings
		return nil
	}
	return raw
}

type rejected string

func (r rejected) Error() string { return string(r) }

// NotifyAlive implements memberlist.AliveDelegate. An error makes memberlist
// ignore the message.
func (d *delegate) NotifyAlive(n *memberlist.Node) error {
	g := d.g
	if id := core.NodeID(n.Name); id != g.opts.ID {
		if g.opts.Removed(id) {
			return rejected("node was removed")
		}
		if _, err := parseMeta(n); err != nil {
			return err
		}
		g.mu.RLock()
		defer g.mu.RUnlock()
		if _, known := g.members[id]; !known && len(g.members) >= maxMembers {
			return rejected("too many nodes")
		}
		return nil
	}
	if nodeAddr(n) != g.Addr() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.conflictUntil = time.Now().Add(conflictWindow)
	}
	return nil
}

// NotifyJoin implements memberlist.EventDelegate.
func (d *delegate) NotifyJoin(n *memberlist.Node) { d.alive(n) }

// NotifyUpdate implements memberlist.EventDelegate.
func (d *delegate) NotifyUpdate(n *memberlist.Node) { d.alive(n) }

func (d *delegate) alive(n *memberlist.Node) {
	g, id := d.g, core.NodeID(n.Name)
	if id == g.opts.ID {
		return
	}
	info, err := parseMeta(n)
	if err != nil { // unreachable: NotifyAlive has checked it
		g.log.Warn("node with unreadable gossip metadata", "node", id, "error", err)
		return
	}
	addr := nodeAddr(n)
	now := time.Now().UTC()
	var e effects
	g.mu.Lock()
	m, known := g.members[id]
	switch {
	case !known:
		m = &member{}
		g.members[id] = m
		e.note(events.TypeGossip, "node %s is alive", info.Name)
	case m.session != info.Session:
		e.note(events.TypeGossip, "node %s restarted", info.Name)
	case m.liveness == core.Dead:
		e.note(events.TypeGossip, "node %s is alive again", info.Name)
	}
	if known && m.liveness == core.Dead {
		// It may have missed changes while it was away.
		g.announceOwnHealth(&e)
	}
	if !known || m.session != info.Session {
		m.session, m.round = info.Session, 0
		g.health.keepOnly(id, info.Session)
	}
	m.name, m.addr = info.Name, addr
	if e.changed {
		m.liveness, m.since = core.Alive, now
	}
	g.mu.Unlock()
	g.perform(e)
}

// announceOwnHealth queues the state of all own copies. The caller locks mu.
func (g *Gossip) announceOwnHealth(e *effects) {
	s := g.health.find(g.opts.ID, g.opts.Session)
	if s == nil {
		return
	}
	for id, c := range s.copies {
		e.send(message{Kind: kindHealth, Node: g.opts.ID, Session: s.session, Seq: c.seq, Copy: id, Healthy: c.healthy})
	}
}

// NotifyLeave implements memberlist.EventDelegate. It covers both a node that
// failed and one that said goodbye.
func (d *delegate) NotifyLeave(n *memberlist.Node) {
	g := d.g
	var e effects
	g.mu.Lock()
	if m, ok := g.members[core.NodeID(n.Name)]; ok && m.liveness != core.Dead {
		m.liveness, m.since = core.Dead, time.Now().UTC()
		e.note(events.TypeGossip, "node %s is dead", m.name)
	}
	g.mu.Unlock()
	g.perform(e)
}

// AckPayload implements memberlist.PingDelegate.
func (d *delegate) AckPayload() []byte { return nil }

// NotifyPingComplete implements memberlist.PingDelegate. It is called when a
// node answered a direct probe.
func (d *delegate) NotifyPingComplete(n *memberlist.Node, _ time.Duration, _ []byte) {
	g, id := d.g, core.NodeID(n.Name)
	if g.Liveness(id) != core.Suspected {
		return
	}
	var e effects
	g.mu.Lock()
	if m, ok := g.members[id]; ok && m.liveness == core.Suspected {
		// Vouch for it: its own refutation may never reach some nodes.
		m.clear(&e, m.round+1, time.Now())
		e.send(message{Kind: kindRefute, Node: id, Session: m.session, Seq: m.round})
	}
	g.mu.Unlock()
	g.perform(e)
}

func (m *member) clear(e *effects, round uint64, now time.Time) {
	m.round = round
	if m.liveness == core.Suspected {
		m.liveness, m.since = core.Alive, now.UTC()
		e.note(events.TypeGossip, "node %s is alive after all", m.name)
	}
}

// probeFailed is called when memberlist suspects a node because of its own
// failed probes.
func (g *Gossip) probeFailed(id core.NodeID) {
	until := time.Now().Add(g.suspicionWindow(g.count()))
	var e effects
	g.mu.Lock()
	if m, ok := g.members[id]; ok && m.liveness != core.Dead {
		if m.liveness == core.Alive {
			g.suspect(&e, m, until)
			e.send(message{Kind: kindSuspect, Node: id, Session: m.session, Seq: m.round})
		}
		m.suspectUntil = until
	}
	g.mu.Unlock()
	g.perform(e)
}

func (g *Gossip) suspect(e *effects, m *member, until time.Time) {
	m.liveness, m.since, m.suspectUntil = core.Suspected, time.Now().UTC(), until
	e.note(events.TypeGossip, "node %s is suspected", m.name)
}

// NotifyMsg implements memberlist.Delegate. The buffer is reused afterwards;
// decoding copies what is kept.
func (d *delegate) NotifyMsg(raw []byte) {
	m, err := decodeMessage(raw)
	if err != nil {
		d.g.log.Debug("drop malformed gossip message", "error", err)
		return
	}
	until := time.Now().Add(d.g.suspicionWindow(d.g.count()))
	var e effects
	d.g.mu.Lock()
	news := d.g.apply(&e, m, until)
	d.g.mu.Unlock()
	if news {
		e.send(m) // pass it on
	}
	d.g.perform(e)
}

// apply merges one message and reports whether it was news. The caller locks mu.
func (g *Gossip) apply(e *effects, m message, until time.Time) bool {
	if !m.valid() {
		return false
	}
	if m.Node == g.opts.ID {
		if m.Kind != kindHealth && m.Session == g.opts.Session {
			g.applySelf(e, m)
		}
		return false // nobody else knows this node's state better
	}
	mem, known := g.members[m.Node]
	if !known {
		return false // the next full state brings it again
	}
	if m.Kind == kindHealth {
		if !g.health.set(m.Node, m.Session, mem.session, m.Copy, copyHealth{m.Seq, m.Healthy}) {
			return false
		}
		if m.Session == mem.session {
			e.note(events.TypeHealth, "copy %s is %s", copyLabel(m.Copy, mem.name), healthLabel(m.Healthy))
		}
		return true
	}
	if mem.session != m.Session || mem.liveness == core.Dead {
		return false
	}
	switch m.Kind {
	case kindSuspect:
		if m.Seq < mem.round || mem.liveness == core.Suspected {
			return false
		}
		mem.round = m.Seq
		g.suspect(e, mem, until)
		return true
	case kindRefute:
		if m.Seq <= mem.round {
			return false
		}
		mem.clear(e, m.Seq, time.Now())
		return true
	default:
		return false // from a newer version
	}
}

func (g *Gossip) applySelf(e *effects, m message) {
	if m.Kind == kindSuspect && m.Seq >= g.selfRound {
		g.selfRound = m.Seq + 1
		e.send(message{Kind: kindRefute, Node: g.opts.ID, Session: g.opts.Session, Seq: g.selfRound})
	}
	if m.Kind == kindRefute {
		g.selfRound = max(g.selfRound, m.Seq)
	}
}

// copyLabel names a copy without the unwieldy node ID.
func copyLabel(id core.CopyID, node string) string {
	_, rest, _ := strings.Cut(string(id), "/")
	return rest + " on " + node
}

func healthLabel(healthy bool) string {
	if healthy {
		return "healthy"
	}
	return "unhealthy"
}

// GetBroadcasts implements memberlist.Delegate.
func (d *delegate) GetBroadcasts(overhead, limit int) [][]byte {
	return d.g.queue.GetBroadcasts(overhead, limit)
}

// LocalState implements memberlist.Delegate.
func (d *delegate) LocalState(bool) []byte {
	g := d.g
	var st fullState
	g.mu.RLock()
	add := func(id core.NodeID, session string) {
		if s := g.health.find(id, session); s != nil {
			h := healthState{Node: id, Session: session, Copies: make([]copyState, 0, len(s.copies))}
			for cid, c := range s.copies {
				h.Copies = append(h.Copies, copyState{ID: cid, Seq: c.seq, Healthy: c.healthy})
			}
			st.Health = append(st.Health, h)
		}
	}
	add(g.opts.ID, g.opts.Session)
	for id, m := range g.members {
		add(id, m.session)
		st.Members = append(st.Members, suspectState{
			Node: id, Session: m.session, Round: m.round, Suspected: m.liveness == core.Suspected,
		})
	}
	g.mu.RUnlock()
	raw, err := json.Marshal(st)
	if err != nil { // unreachable: only strings, numbers and booleans
		return nil
	}
	return raw
}

// MergeRemoteState implements memberlist.Delegate. What it learns is not
// passed on: every node exchanges full states itself.
func (d *delegate) MergeRemoteState(raw []byte, _ bool) {
	g := d.g
	var st fullState
	if err := json.Unmarshal(raw, &st); err != nil {
		g.log.Warn("drop malformed gossip state", "error", err)
		return
	}
	until := time.Now().Add(g.suspicionWindow(g.count()))
	var e effects
	g.mu.Lock()
	for _, h := range st.Health {
		for _, c := range h.Copies {
			g.apply(&e, message{Kind: kindHealth, Node: h.Node, Session: h.Session, Seq: c.Seq, Copy: c.ID, Healthy: c.Healthy}, until)
		}
	}
	for _, s := range st.Members {
		k := kindRefute
		if s.Suspected {
			k = kindSuspect
		}
		g.apply(&e, message{Kind: k, Node: s.Node, Session: s.Session, Seq: s.Round}, until)
	}
	g.mu.Unlock()
	g.perform(e)
}

// suspectLine is the only place where memberlist tells that its probe of a
// node failed: Node.State of Members is never updated and no delegate is
// called. TestSuspectedThenDead fails should a new version word it differently.
var suspectLine = regexp.MustCompile(`Suspect (\S+) has failed, no acks received`)

// logWriter passes memberlist's log to slog.
type logWriter struct{ g *Gossip }

func (w logWriter) Write(line []byte) (int, error) {
	text := strings.TrimSpace(string(line))
	if hit := suspectLine.FindStringSubmatch(text); hit != nil {
		w.g.probeFailed(core.NodeID(hit[1]))
	}
	w.g.log.Log(context.Background(), slog.LevelDebug, text)
	return len(line), nil
}
