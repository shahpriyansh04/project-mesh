package membership

import (
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// maxSessions bounds the health kept per node: the current session and a few
// whose announcement by the membership layer has not arrived yet.
const maxSessions = 3

// Limits that no real cluster reaches. They keep a faulty or hostile holder of
// the gossip key from filling the memory of the others.
const (
	maxMembers    = 10_000
	maxCopies     = 200_000 // of all nodes together
	maxNodeCopies = 20_000  // of one session of one node
	maxIDLength   = 128     // node IDs and sessions
	maxCopyLength = 512
	maxSeq        = 1 << 62
)

type copyHealth struct {
	seq     uint64
	healthy bool
}

// sessionHealth is what one process of a node announced about its copies.
type sessionHealth struct {
	session string
	copies  map[core.CopyID]copyHealth
}

// healthTable holds the announced health of every node. Data is kept per
// session, so announcements of an earlier process can never pass for current
// ones, whatever order they arrive in. The caller locks.
type healthTable struct {
	nodes map[core.NodeID][]*sessionHealth
	total int // copies in all sessions
}

func newHealthTable() *healthTable {
	return &healthTable{nodes: map[core.NodeID][]*sessionHealth{}}
}

func (h *healthTable) find(node core.NodeID, session string) *sessionHealth {
	for _, s := range h.nodes[node] {
		if s.session == session {
			return s
		}
	}
	return nil
}

// set records an announcement and reports whether it was news. current is the
// node's session as far as it is known.
func (h *healthTable) set(node core.NodeID, session, current string, id core.CopyID, c copyHealth) bool {
	if owner(id) != node {
		return false
	}
	s := h.find(node, session)
	if s != nil {
		if old, ok := s.copies[id]; ok {
			if old.seq < c.seq {
				s.copies[id] = c
				return true
			}
			return false
		}
	}
	if h.total >= maxCopies || (s != nil && len(s.copies) >= maxNodeCopies) {
		return false
	}
	if s == nil {
		s = &sessionHealth{session: session, copies: map[core.CopyID]copyHealth{}}
		h.nodes[node] = append(h.nodes[node], s)
		if list := h.nodes[node]; len(list) > maxSessions {
			oldest := slices.IndexFunc(list, func(s *sessionHealth) bool { return s.session != current })
			h.drop(node, func(s *sessionHealth) bool { return s == list[oldest] })
		}
	}
	s.copies[id] = c
	h.total++
	return true
}

func (h *healthTable) drop(node core.NodeID, unwanted func(*sessionHealth) bool) {
	kept := make([]*sessionHealth, 0, maxSessions)
	for _, s := range h.nodes[node] {
		if unwanted(s) {
			h.total -= len(s.copies)
		} else {
			kept = append(kept, s)
		}
	}
	h.nodes[node] = kept
	if len(kept) == 0 {
		delete(h.nodes, node)
	}
}

// keepOnly drops the data of every session but one.
func (h *healthTable) keepOnly(node core.NodeID, session string) {
	h.drop(node, func(s *sessionHealth) bool { return s.session != session })
}

// forget drops everything about a node.
func (h *healthTable) forget(node core.NodeID) {
	h.drop(node, func(*sessionHealth) bool { return true })
}

func (h *healthTable) healthy(node core.NodeID, session string, id core.CopyID) bool {
	s := h.find(node, session)
	return s != nil && s.copies[id].healthy
}

// owner returns the node that a copy ID belongs to.
func owner(id core.CopyID) core.NodeID {
	node, _, _ := strings.Cut(string(id), "/")
	return core.NodeID(node)
}
