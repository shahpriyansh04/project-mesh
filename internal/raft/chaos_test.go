package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// The chaos test runs clients against a cluster while a nemesis breaks nodes
// and links and changes the membership. By default it runs a few seeds. For
// long runs:
//
//	RAFT_CHAOS_SEEDS=500 RAFT_CHAOS_FIRST_SEED=1000 go test -race -run TestChaos -timeout 2h ./internal/raft
//
// A seed fixes the faults and the operations, but not the goroutine schedule.
func TestChaos(t *testing.T) {
	seeds := envInt(t, "RAFT_CHAOS_SEEDS", 12)
	first := envInt(t, "RAFT_CHAOS_FIRST_SEED", 1)
	for seed := first; seed < first+seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runChaos(t, uint64(seed))
		})
	}
}

func envInt(t *testing.T, name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return n
}

const (
	chaosDuration = 40 * time.Second // virtual
	chaosClients  = 6
	chaosKeys     = 4
)

func runChaos(t *testing.T, seed uint64) {
	base := t.TempDir()
	var history []porcupine.Operation
	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewPCG(seed, 2))
		c := newCluster(t, base, seed)
		defer c.shutdown()
		c.tune = func(o *Options) { o.SnapshotThreshold = 20 + rng.Uint64N(60) }
		c.diskDelay = time.Duration(1+rng.IntN(5)) * time.Millisecond
		if rng.IntN(3) == 0 {
			c.padding = snapshotChunkSize + 1000
		}
		c.boot(3 + 2*rng.IntN(2))

		n := &nemesis{c: c, rng: rng, next: 100}
		h := &recorder{start: time.Now(), unknown: map[string]porcupine.Operation{}}
		stop := make(chan struct{})
		var clients sync.WaitGroup
		for id := range chaosClients {
			clientRNG := rand.New(rand.NewPCG(seed, uint64(100+id)))
			clients.Go(func() { h.client(t, id, clientRNG, n, stop) })
		}
		for end := time.Now().Add(chaosDuration); time.Now().Before(end); {
			n.step()
			time.Sleep(time.Duration(50+rng.IntN(1500)) * time.Millisecond)
		}
		n.recover()
		time.Sleep(3 * time.Second)
		close(stop)
		clients.Wait()

		voters := n.finalMembers()
		c.converge(voters...)
		h.checkDurability(t, c, voters)
		history = h.history(c.checker)
	})
	if t.Failed() {
		return
	}
	if res := porcupine.CheckOperationsTimeout(kvModel, history, 2*time.Minute); res != porcupine.Ok {
		t.Errorf("the history of %d operations is not linearizable: %s", len(history), res)
	}
}

// nemesis causes the faults. It runs in the test's goroutine.
type nemesis struct {
	c    *cluster
	rng  *rand.Rand
	next int // number of the next new node

	mu sync.Mutex // guards the nodes' raft fields and c.order against the clients
}

// pick returns a random running node for a client, or nil.
func (n *nemesis) pick(rng *rand.Rand) (*Raft, *kvMachine) {
	n.mu.Lock()
	defer n.mu.Unlock()
	node := n.c.nodes[n.c.order[rng.IntN(len(n.c.order))]]
	return node.raft, node.kv
}

func (n *nemesis) random() core.NodeID { return n.c.order[n.rng.IntN(len(n.c.order))] }

func (n *nemesis) crash(id core.NodeID) {
	n.mu.Lock()
	node := n.c.nodes[id]
	r := node.raft
	node.raft = nil
	n.mu.Unlock()
	if r == nil {
		return
	}
	// Writes that are under way are lost. Messages that were sent before them
	// are not, which is what a missing sync would look like.
	node.crashed.Store(true)
	n.c.net.attach(id, nil)
	if err := r.Close(); err != nil {
		n.c.t.Errorf("close %s: %v", id, err)
	}
}

func (n *nemesis) restart(id core.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.c.nodes[id].raft == nil {
		n.c.start(id, false)
	}
}

func (n *nemesis) leader() *Raft {
	var found *Raft
	var term uint64
	for _, id := range n.c.order {
		if r := n.c.nodes[id].raft; r != nil {
			if st := r.Status(); st.Role == core.RoleLeader && st.Term > term {
				found, term = r, st.Term
			}
		}
	}
	return found
}

func (n *nemesis) step() {
	c, l := n.c, n.leader()
	switch n.rng.IntN(13) {
	case 0, 1:
		n.crash(n.random())
	case 2:
		if l != nil {
			n.crash(l.opts.ID)
		}
	case 3, 4:
		n.restart(n.random())
	case 5: // Everything loses power.
		if n.rng.IntN(3) == 0 {
			for _, id := range c.order {
				n.crash(id)
			}
			for _, id := range c.order {
				n.restart(id)
			}
		}
	case 6:
		c.net.isolate(n.random(), c.order...)
	case 7:
		if l != nil {
			c.net.isolate(l.opts.ID, c.order...)
		}
	case 8: // Split into two groups.
		cutAt := n.rng.IntN(len(c.order))
		for _, a := range c.order[:cutAt] {
			c.net.isolate(a, c.order[cutAt:]...)
		}
	case 9: // One direction only.
		c.net.setCut(n.random(), n.random(), true)
	case 10:
		c.net.heal()
	case 11:
		c.net.setFaults(faults{
			dropRequest: n.rng.Float64() * 0.2, dropResponse: n.rng.Float64() * 0.2, corrupt: 0.05,
			minDelay: 100 * time.Microsecond, maxDelay: time.Duration(1+n.rng.IntN(120)) * time.Millisecond,
		})
	case 12:
		n.reconfigure(l)
	}
}

// reconfigure changes the membership or moves the leadership. Errors are
// expected: the cluster may be unable to do it at the moment.
func (n *nemesis) reconfigure(l *Raft) {
	if l == nil {
		return
	}
	c := n.c
	ctx := testCtx(c.t, 2*time.Second)
	switch n.rng.IntN(4) {
	case 0:
		_ = l.TransferLeadership(ctx)
	case 1, 2: // Add a new node, or go on with one that was not promoted.
		for _, s := range l.Status().Servers {
			if !s.Voter {
				_ = l.PromoteVoter(ctx, s.ID)
				return
			}
		}
		if len(l.Status().Servers) >= 7 {
			return
		}
		id := core.NodeID(fmt.Sprintf("n%d", n.next))
		n.next++
		n.mu.Lock()
		c.start(id, false)
		n.mu.Unlock()
		if l.AddNonvoter(ctx, id, string(id)) == nil {
			_ = l.PromoteVoter(ctx, id)
		}
	case 3:
		if len(l.Status().Servers) > 3 {
			_ = l.RemoveServer(ctx, n.random()) // Removed nodes keep running.
		}
	}
}

// recover ends all faults and starts every node.
func (n *nemesis) recover() {
	n.c.net.heal()
	n.c.net.setFaults(faults{minDelay: 100 * time.Microsecond, maxDelay: 2 * time.Millisecond})
	for _, id := range n.c.order {
		n.restart(id)
	}
}

// finalMembers returns the servers of the current configuration.
func (n *nemesis) finalMembers() []core.NodeID {
	var ids []core.NodeID
	n.c.eventually("the configuration is settled", func() bool {
		l := n.leader()
		if l == nil || l.Barrier(testCtx(n.c.t, 5*time.Second)) != nil {
			return false
		}
		ids = nil
		for _, s := range l.Status().Servers {
			ids = append(ids, s.ID)
		}
		return slices.Contains(ids, l.opts.ID)
	})
	return ids
}

// kvInput and kvOutput describe an operation for the linearizability check.
type kvInput struct {
	op, key, value, old string
}

type kvOutput struct {
	value   string
	unknown bool // the caller does not know whether it happened
}

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			key := op.Input.(kvInput).key
			byKey[key] = append(byKey[key], op)
		}
		var parts [][]porcupine.Operation
		for _, ops := range byKey {
			parts = append(parts, ops)
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		st, in, out := state.(string), input.(kvInput), output.(kvOutput)
		ok := out.unknown || out.value == st
		switch {
		case in.op == "put", in.op == "cas" && in.old == st:
			return ok, in.value
		case in.op == "append":
			return ok, st + in.value
		default:
			return ok, st
		}
	},
	DescribeOperation: func(input, output any) string { return fmt.Sprintf("%+v -> %+v", input, output) },
}

// recorder runs the clients and keeps the history of their operations.
type recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
	// unknown holds the operations with an unknown outcome, by command ID.
	unknown map[string]porcupine.Operation

	acked    []string // command IDs with a successful Propose
	rejected []string // command IDs that were certainly not committed
}

func (h *recorder) now() int64 { return int64(time.Since(h.start)) }

func (h *recorder) client(t *testing.T, id int, rng *rand.Rand, n *nemesis, stop <-chan struct{}) {
	for i := 0; ; i++ {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(rng.IntN(150)) * time.Millisecond):
		}
		r, kv := n.pick(rng)
		if r == nil {
			continue
		}
		in := kvInput{key: fmt.Sprintf("k%d", rng.IntN(chaosKeys)), value: fmt.Sprintf("%d.%d ", id, i)}
		in.op = []string{"get", "get", "put", "append", "cas"}[rng.IntN(5)]
		if in.op == "cas" {
			in.old = kv.get(in.key)
		}
		h.run(t, id, r, kv, in, time.Duration(100+rng.IntN(3000))*time.Millisecond)
	}
}

func (h *recorder) run(t *testing.T, client int, r *Raft, kv *kvMachine, in kvInput, timeout time.Duration) {
	ctx := testCtx(t, timeout)
	op := porcupine.Operation{ClientId: client, Input: in, Call: h.now()}
	var out kvOutput
	if in.op == "get" {
		if r.Barrier(ctx) != nil {
			return // Reads without a result say nothing.
		}
		out.value = kv.get(in.key)
	} else {
		cmd := put(in.key, in.value)
		cmd.Op, cmd.Old = in.op, in.old
		result, err := r.Propose(ctx, cmd.encode())
		h.mu.Lock()
		defer h.mu.Unlock()
		switch {
		case err == nil:
			h.acked = append(h.acked, cmd.ID)
			out.value = string(result)
		case errors.Is(err, core.ErrNoLeader):
			h.rejected = append(h.rejected, cmd.ID)
			return
		case errors.Is(err, core.ErrCommitUnknown):
			out.unknown = true
			op.Output = out
			h.unknown[cmd.ID] = op
			return
		default:
			t.Errorf("unclassified error: %v", err)
			return
		}
		op.Output, op.Return = out, h.now()
		h.ops = append(h.ops, op)
		return
	}
	op.Output, op.Return = out, h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, op)
}

// history returns all operations. The state machines know what became of those
// with an unknown outcome: one that no node applied did not happen, and any
// other took effect before a node first applied it.
func (h *recorder) history(c *checker) []porcupine.Operation {
	c.mu.Lock()
	defer c.mu.Unlock()
	ops := h.ops
	for id, op := range h.unknown {
		if at, ok := c.firstApplied[id]; ok {
			op.Return = int64(at.Sub(h.start))
			ops = append(ops, op)
		}
	}
	return ops
}

// checkDurability verifies the promises made to the callers of Propose.
func (h *recorder) checkDurability(t *testing.T, c *cluster, ids []core.NodeID) {
	if len(h.acked) < 20 {
		t.Errorf("only %d commands succeeded; the test proves little", len(h.acked))
	}
	for _, id := range ids {
		kv := c.nodes[id].kv
		for _, cmd := range h.acked {
			if got := kv.appliedCount(cmd); got != 1 {
				t.Errorf("%s: acknowledged command %s was applied %d times", id, cmd, got)
			}
		}
		for _, cmd := range h.rejected {
			if got := kv.appliedCount(cmd); got != 0 {
				t.Errorf("%s: command %s was reported as not committed, but applied", id, cmd)
			}
		}
	}
}
