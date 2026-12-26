package console

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

type tone int

const (
	toneOK tone = iota
	toneWarn
	toneBad
	toneIdle
)

type finding struct {
	tone          tone
	title, detail string
}

// health is the state of the cluster in words. The dashboard judges the same way
// in web/src/health.ts; change both together.
type health struct {
	tone             tone
	headline, detail string
	findings         []finding
}

type quorum struct{ voters, up, needed int }

// spare is how many more voters can fail before the majority is lost.
func (q quorum) spare() int { return q.up - q.needed }

func quorumOf(s Snapshot) quorum {
	q := quorum{voters: s.Status.Voters, needed: s.Status.Voters/2 + 1}
	for _, n := range s.Nodes {
		if (n.RaftRole == "leader" || n.RaftRole == "voter") && n.Liveness != core.Dead {
			q.up++
		}
	}
	return q
}

func routable(s Service) int {
	n := 0
	for _, c := range s.Copies {
		if c.Routable {
			n++
		}
	}
	return n
}

// copyState says why a copy does or does not receive traffic.
func copyState(c Copy, node Node) (tone, string) {
	switch {
	case c.Routable && node.Liveness == core.Suspected:
		return toneWarn, "answering, last resort"
	case c.Routable:
		return toneOK, "answering"
	case node.Liveness == core.Dead:
		return toneBad, "down"
	case node.Draining:
		return toneWarn, "leaving"
	case !c.Healthy:
		return toneBad, "failing its health check"
	case node.Liveness == core.Suspected:
		return toneWarn, "slow to answer"
	}
	return toneWarn, "not in use yet"
}

// condition sorts the snapshot into what the headline and the findings need.
type condition struct {
	nodes    map[core.NodeID]Node
	down     []Node
	checking []Node
	silent   []Service // no copy answers
	lost     []Service // silent, and all copies are on dead machines
	partial  []Service // some copy on a living machine does not answer
	single   []string  // answers from one machine only
}

func conditionOf(s Snapshot) condition {
	c := condition{nodes: map[core.NodeID]Node{}}
	for _, n := range s.Nodes {
		c.nodes[n.ID] = n
		switch n.Liveness {
		case core.Dead:
			c.down = append(c.down, n)
		case core.Suspected:
			c.checking = append(c.checking, n)
		case core.Alive:
		}
	}
	for _, sv := range s.Services {
		on := map[core.NodeID]bool{}
		allDead, idleOnAlive := len(sv.Copies) > 0, false
		for _, cp := range sv.Copies {
			if cp.Routable {
				on[cp.NodeID] = true
			}
			live := c.nodes[cp.NodeID].Liveness
			allDead = allDead && live == core.Dead
			idleOnAlive = idleOnAlive || (!cp.Routable && live == core.Alive)
		}
		switch {
		case len(on) == 0:
			c.silent = append(c.silent, sv)
			if allDead {
				c.lost = append(c.lost, sv)
			}
		case idleOnAlive:
			c.partial = append(c.partial, sv)
		}
		if len(on) == 1 {
			c.single = append(c.single, sv.Name)
		}
	}
	return c
}

func assess(s Snapshot) health {
	c, q := conditionOf(s), quorumOf(s)
	h := health{findings: c.findings(s.Unclear)}
	margin := marginText(q.spare(), s.Status, c.single)
	total := len(s.Services)
	working := fmt.Sprintf("All %d services work. ", total)
	if total == 1 {
		working = s.Services[0].Name + " works. "
	}
	set := func(t tone, headline, detail string) health {
		h.tone, h.headline, h.detail = t, headline, detail
		return h
	}
	switch {
	case q.spare() < 0:
		return set(toneBad, "Protected requests are stopped", fmt.Sprintf(
			"%d of %s answer and %d are needed. Other requests still reach copies that work.", q.up, plural(q.voters, "voting machine"), q.needed))
	case !s.Status.HasLeader:
		return set(toneBad, "Protected requests are stopped",
			"The machines are electing a new leader, which normally takes seconds. Other requests still reach copies that work.")
	case len(c.silent) > 0:
		headline := fmt.Sprintf("%d services are not answering", len(c.silent))
		if len(c.silent) == 1 {
			headline = c.silent[0].Name + " is not answering"
		}
		rest := ""
		switch n := total - len(c.silent); n {
		case 0:
		case 1:
			rest = "The other service works. "
		default:
			rest = fmt.Sprintf("The other %d services work. ", n)
		}
		return set(toneBad, headline, rest+margin)
	case total == 0:
		t := toneOK
		if len(c.down) > 0 {
			t = toneWarn
		}
		return set(t, "Ready for your first service", "Start a service, then add its address here. "+margin)
	case len(c.down) > 0:
		return set(toneWarn, "Still answering, with "+machines(c.down)+" down", working+margin)
	case len(c.checking) > 0:
		return set(toneWarn, "Checking on "+machines(c.checking), working+margin)
	case s.Unclear > 0:
		verb := "need"
		if s.Unclear == 1 {
			verb = "needs"
		}
		return set(toneWarn, plural(s.Unclear, "request")+" "+verb+" your decision", working+margin)
	case len(c.partial) > 0:
		return set(toneWarn, "All services answer, on fewer copies", margin)
	}
	return set(toneOK, "All is well", working+margin)
}

func (c condition) findings(unclear int) []finding {
	var out []finding
	lost := map[string]bool{}
	for _, n := range c.down {
		var only []string
		for _, sv := range c.lost {
			lost[sv.Name] = true
			if slices.ContainsFunc(sv.Copies, func(cp Copy) bool { return cp.NodeID == n.ID }) {
				only = append(only, sv.Name)
			}
		}
		detail := "Start it again, or remove it for good."
		if len(only) > 0 {
			detail += " It ran the last copy of " + listed(only) + "."
		}
		out = append(out, finding{toneBad, n.Name + " is down", detail})
	}
	for _, sv := range c.silent {
		if lost[sv.Name] {
			continue
		}
		states := make([]string, 0, len(sv.Copies))
		for _, cp := range sv.Copies {
			_, text := copyState(cp, c.nodes[cp.NodeID])
			states = append(states, cmp.Or(cp.NodeName, string(cp.NodeID))+": "+text)
		}
		out = append(out, finding{toneBad, sv.Name + " is not answering", strings.Join(states, ", ")})
	}
	if unclear > 0 {
		out = append(out, finding{toneWarn, plural(unclear, "request") + " may or may not have run", "Settle them in the dashboard, under Protection."})
	}
	for _, n := range c.checking {
		out = append(out, finding{toneWarn, n.Name + " is slow to answer", "The other machines are checking on it."})
	}
	for _, sv := range c.partial {
		verb := "copies answer."
		if len(sv.Copies) == 1 {
			verb = "copy answers."
		}
		out = append(out, finding{toneWarn, sv.Name + " runs on fewer copies", fmt.Sprintf("%d of %d %s", routable(sv), len(sv.Copies), verb)})
	}
	return out
}

func machines(nodes []Node) string {
	if len(nodes) == 1 {
		return nodes[0].Name
	}
	return fmt.Sprintf("%d machines", len(nodes))
}

// listed names a few and counts the rest.
func listed(names []string) string {
	if len(names) > 4 {
		names = append(slices.Clone(names[:3]), fmt.Sprintf("%d more", len(names)-3))
	}
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

// marginText says what the next failure would mean.
func marginText(spare int, s Status, single []string) string {
	switch {
	case spare > 0:
		text := "The cluster survives the loss of any one machine"
		if spare > 1 {
			text = fmt.Sprintf("The cluster survives the loss of any %d machines", spare)
		}
		switch len(single) {
		case 0:
			return text + "."
		case 1:
			return text + ", but " + single[0] + " runs on only one."
		}
		return text + ", but " + listed(single) + " run on only one."
	case spare < 0:
		return "Protected requests are refused until more machines are back."
	case s.Voters < s.TargetVoters:
		return fmt.Sprintf("Add machines until %d vote, so that one can fail.", s.TargetVoters)
	}
	return "If one more voting machine stops, protected requests stop too."
}

func plural(n int, one string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %ss", n, one)
}
