//go:build e2e

package fault

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// action is one kind of fault. do causes it, keeps it up for a while and ends
// it. Errors are ignored on purpose: a fault may hit a node that another fault
// has just taken away, and the end of the run repairs everything.
type action struct {
	name string
	do   func(ctx context.Context, r *run, rng *rand.Rand)
}

func between(rng *rand.Rand, low, high time.Duration) time.Duration {
	return low + time.Duration(rng.Int64N(int64(high-low)))
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// leaderOr returns the leader, or any node if there is none at the moment.
func (r *run) leaderOr(ctx context.Context, rng *rand.Rand) *harness.Node {
	if n, err := r.cluster.CurrentLeader(ctx); err == nil {
		return n
	}
	return r.anyNode(rng)
}

func (r *run) anyNode(rng *rand.Rand) *harness.Node {
	return r.cluster.Nodes[rng.IntN(len(r.cluster.Nodes))]
}

func (r *run) killAndRestart(ctx context.Context, n *harness.Node, rng *rand.Rand) {
	_ = n.Kill()
	pause(ctx, between(rng, 200*time.Millisecond, 2*time.Second))
	_ = n.Start() //nolint:contextcheck // the node outlives the fault
}

func (r *run) isolate(ctx context.Context, n *harness.Node, rng *rand.Rand) {
	_ = harness.Partition(ctx, []*harness.Node{n}, r.cluster.Others(n))
	pause(ctx, between(rng, 800*time.Millisecond, 3*time.Second))
	_ = r.cluster.Heal(context.WithoutCancel(ctx))
}

// toxic applies one of the Toxiproxy faults to one copy.
func toxic(apply func(*harness.ToxicProxy, *rand.Rand) error) func(context.Context, *run, *rand.Rand) {
	return func(ctx context.Context, r *run, rng *rand.Rand) {
		p := r.proxies[rng.IntN(len(r.proxies))]
		_ = apply(p, rng)
		pause(ctx, between(rng, 500*time.Millisecond, 2*time.Second))
		p.Clear(context.WithoutCancel(ctx))
	}
}

var actions = []action{
	{"kill leader", func(ctx context.Context, r *run, rng *rand.Rand) {
		r.killAndRestart(ctx, r.leaderOr(ctx, rng), rng)
	}},
	{"partition leader", func(ctx context.Context, r *run, rng *rand.Rand) {
		r.isolate(ctx, r.leaderOr(ctx, rng), rng)
	}},
	{"kill node", func(ctx context.Context, r *run, rng *rand.Rand) {
		r.killAndRestart(ctx, r.anyNode(rng), rng)
	}},
	{"crash service", func(ctx context.Context, r *run, rng *rand.Rand) {
		r.services[rng.IntN(len(r.services))].Crash() // the supervisor restarts it
		pause(ctx, 300*time.Millisecond)
	}},
	{"partition node", func(ctx context.Context, r *run, rng *rand.Rand) {
		r.isolate(ctx, r.anyNode(rng), rng)
	}},
	{"lose responses", toxic(func(p *harness.ToxicProxy, _ *rand.Rand) error { return p.ResetResponses() })},
	{"slow links", func(ctx context.Context, r *run, rng *rand.Rand) {
		n := r.anyNode(rng)
		_ = harness.DelayLinks(ctx, []*harness.Node{n}, r.cluster.Others(n), between(rng, 20*time.Millisecond, 200*time.Millisecond))
		pause(ctx, between(rng, 500*time.Millisecond, 2*time.Second))
		_ = r.cluster.Heal(context.WithoutCancel(ctx))
	}},
	{"slow service", toxic(func(p *harness.ToxicProxy, rng *rand.Rand) error {
		return p.Delay(between(rng, 50*time.Millisecond, 900*time.Millisecond), 50*time.Millisecond)
	})},
	{"lossy links", func(ctx context.Context, r *run, rng *rand.Rand) {
		n := r.anyNode(rng)
		_ = harness.LossyLinks(ctx, []*harness.Node{n}, r.cluster.Others(n), 0.1+0.4*rng.Float64())
		pause(ctx, between(rng, 500*time.Millisecond, 2*time.Second))
		_ = r.cluster.Heal(context.WithoutCancel(ctx))
	}},
	{"hang responses", toxic(func(p *harness.ToxicProxy, _ *rand.Rand) error { return p.SwallowResponses() })},
}

// nemesis causes faults until ctx ends. The first one depends on the seed
// alone, so that consecutive seeds cover every kind of fault.
func (r *run) nemesis(ctx context.Context, actions []action) {
	rng := rand.New(rand.NewPCG(r.seed, 1))
	next := actions[r.seed%uint64(len(actions))]
	for ctx.Err() == nil {
		r.t.Logf("%7.3fs %s", r.history.Now().Seconds(), next.name)
		r.faults[next.name]++
		next.do(ctx, r, rng)
		pause(ctx, between(rng, 100*time.Millisecond, 700*time.Millisecond))
		next = actions[rng.IntN(len(actions))]
	}
}

// supervise restarts crashed copies after a while, as an init system would.
func (r *run) supervise(ctx context.Context, services []*harness.Service) {
	rng := rand.New(rand.NewPCG(r.seed, 2))
	due := map[*harness.Service]time.Time{}
	for ctx.Err() == nil {
		for _, s := range services {
			at, waiting := due[s]
			switch {
			case s.Running():
			case !waiting:
				due[s] = time.Now().Add(between(rng, 200*time.Millisecond, 1500*time.Millisecond))
			case time.Now().After(at):
				_ = s.Start() //nolint:contextcheck // the copy outlives the load; a failure is tried again
				delete(due, s)
			}
		}
		pause(ctx, 50*time.Millisecond)
	}
}

// behaviors returns how the service treats each request: mostly well.
func behaviors(seed uint64) func(string) harness.Behavior {
	rng := newLockedRand(seed, 3)
	return func(string) harness.Behavior {
		p, wait := rng.next()
		short, long := time.Duration(wait*float64(20*time.Millisecond)), time.Duration(wait*float64(500*time.Millisecond))
		const beyondTimeout = requestTimeout + 700*time.Millisecond
		switch {
		case p < 0.05:
			return harness.Behavior{Before: short, Fault: harness.DropAfterActing}
		case p < 0.10:
			return harness.Behavior{Before: long, Fault: harness.DropBeforeActing}
		case p < 0.12:
			return harness.Behavior{After: beyondTimeout}
		case p < 0.14:
			return harness.Behavior{Before: beyondTimeout}
		case p < 0.15:
			return harness.Behavior{Before: short, Fault: harness.CrashAfterActing}
		case p < 0.16:
			return harness.Behavior{Before: short, Fault: harness.CrashBeforeActing}
		case p < 0.20:
			return harness.Behavior{Before: short, Status: 500}
		case p < 0.30:
			return harness.Behavior{Before: long / 2, After: long / 2}
		}
		return harness.Behavior{Before: short}
	}
}
