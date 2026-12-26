package control

import (
	"fmt"
	"time"
)

// OpenStreams returns the number of live feeds.
func (s *Server) OpenStreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.open
}

// LimiterClients returns how many clients a limiter remembers after n clients
// have made one attempt each.
func LimiterClients(n int) int {
	now := time.Now()
	l := newLimiter(func() time.Time { return now })
	for i := range n {
		l.take(fmt.Sprint(i))
		now = now.Add(time.Millisecond)
	}
	return len(l.buckets)
}

// SessionCount returns how many sessions are kept after n logins.
func SessionCount(n int) int {
	s := newSessions(time.Now)
	for range n {
		s.create()
	}
	return len(s.byID)
}
