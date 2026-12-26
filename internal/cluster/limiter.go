package cluster

import (
	"sync"
	"time"
)

const (
	failureBurst  = 20
	failureRefill = 3 * time.Second // per failure
)

// limiter bounds how often something may fail: failureBurst times at once and
// then once per failureRefill. The zero value is ready for use.
type limiter struct {
	mu sync.Mutex
	// clear is when all counted failures are forgotten.
	clear time.Time
}

func (l *limiter) add(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.clear.Before(now) {
		l.clear = now
	}
	l.clear = l.clear.Add(failureRefill)
}

func (l *limiter) exhausted(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.clear.Sub(now) > (failureBurst-1)*failureRefill
}
