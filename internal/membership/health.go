package membership

import (
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// maxSessions bounds the health kept per node: the current session and a few
// whose announcement by the membership layer has not arrived yet.
const maxSessions = 3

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
type healthTable map[core.NodeID][]*sessionHealth

func (h healthTable) find(node core.NodeID, session string) *sessionHealth {
	for _, s := range h[node] {
		if s.session == session {
			return s
		}
	}
	return nil
}

// set records an announcement and reports whether it was news. current is the
// node's session as far as it is known.
func (h healthTable) set(node core.NodeID, session, current string, id core.CopyID, c copyHealth) bool {
	if owner(id) != node {
		return false
	}
	s := h.find(node, session)
	if s == nil {
		s = &sessionHealth{session: session, copies: map[core.CopyID]copyHealth{}}
		h[node] = append(h[node], s)
		if list := h[node]; len(list) > maxSessions {
			oldest := slices.IndexFunc(list, func(s *sessionHealth) bool { return s.session != current })
			h[node] = slices.Delete(list, oldest, oldest+1)
		}
	}
	if old, ok := s.copies[id]; ok && old.seq >= c.seq {
		return false
	}
	s.copies[id] = c
	return true
}

// keepOnly drops the data of every session but one.
func (h healthTable) keepOnly(node core.NodeID, session string) {
	h[node] = slices.DeleteFunc(h[node], func(s *sessionHealth) bool { return s.session != session })
}

func (h healthTable) healthy(node core.NodeID, session string, id core.CopyID) bool {
	s := h.find(node, session)
	return s != nil && s.copies[id].healthy
}

// owner returns the node that a copy ID belongs to.
func owner(id core.CopyID) core.NodeID {
	node, _, _ := strings.Cut(string(id), "/")
	return core.NodeID(node)
}
