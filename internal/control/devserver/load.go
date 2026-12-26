package main

import (
	"context"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// load makes up requests second by second and has the nodes count them. Its
// clock starts a minute ago, so that every window is full from the beginning.
type load struct {
	mesh *controltest.Mesh
	now  atomic.Int64 // in Unix seconds
}

func startLoad(ctx context.Context, mesh *controltest.Mesh) {
	l := &load{mesh: mesh}
	end := time.Now().Unix()
	l.now.Store(end - 61)
	mesh.Traffic.Now = func() time.Time { return time.Unix(l.now.Load(), 0) }
	for l.now.Load() < end {
		l.second()
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				l.second()
			}
		}
	}()
}

// second adds the requests of one second and moves the clock on.
func (l *load) second() {
	t := float64(l.now.Load())
	for i, n := range l.mesh.Store.Nodes() {
		if l.mesh.Membership.Liveness(n.ID) == core.Dead {
			continue
		}
		l.mesh.Traffic.Recorder(n.ID) // even without a request it can be asked
		for s, service := range serviceNames {
			// Every service has its own size and rhythm, and nodes get unequal shares.
			rate := 6 / float64(1+s) * (1 + 0.7*math.Sin(t/15+float64(s))) * (1 + 0.5*math.Cos(float64(i)*2))
			for range int(rate + rand.Float64()) { //nolint:gosec // made-up data
				l.request(n.ID, service)
			}
		}
	}
	l.now.Add(1)
}

// request sends one request the way the proxy does.
func (l *load) request(entry core.NodeID, service string) {
	recorder := l.mesh.Traffic.Recorder(entry)
	var copies []core.ServiceCopy
	for _, c := range l.mesh.Store.CopiesOf(service) {
		if l.mesh.Membership.Healthy(c.ID) && l.mesh.Membership.Liveness(c.NodeID) == core.Alive {
			copies = append(copies, c)
		}
	}
	chance := rand.Float64() //nolint:gosec // made-up data
	if len(copies) == 0 {
		if chance < 0.05 { // most clients stop asking a service that is down
			recorder.Ingress(300*time.Microsecond, true, false)
		}
		return
	}
	if chance < 0.03 {
		recorder.Ingress(2*time.Millisecond, false, true) // answered from a saved response
		return
	}
	turn := rand.IntN(len(copies)) //nolint:gosec // made-up data
	took := latency()
	failed := chance > 0.985
	recorder.Sent(copies[turn].ID, took, failed)
	if failed && len(copies) > 1 && chance > 0.99 { // the retry works
		failed = false
		second := latency()
		recorder.Sent(copies[(turn+1)%len(copies)].ID, second, false)
		took += second
	}
	recorder.Ingress(took+300*time.Microsecond, failed, false)
}

func latency() time.Duration {
	return time.Millisecond + time.Duration(rand.ExpFloat64()*float64(8*time.Millisecond)) //nolint:gosec // made-up data
}
