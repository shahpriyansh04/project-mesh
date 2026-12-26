package raft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// command is what the test state machine understands. ID is unique per call of
// Propose, which makes lost and repeated commands visible.
type command struct {
	ID    string `json:"id"`
	Op    string `json:"op"` // "put", "append", "cas"
	Key   string `json:"key"`
	Value string `json:"value"`
	Old   string `json:"old,omitempty"`
}

func (c command) encode() []byte {
	raw, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return raw
}

// kvState is a key-value map. Chain is a hash over every command applied so
// far, so two states with equal chains have the same history.
type kvState struct {
	Values  map[string]string `json:"values"`
	Applied map[string]int    `json:"applied"`
	Index   uint64            `json:"index"`
	Chain   string            `json:"chain"`
	// Padding makes snapshots larger than one chunk when a test asks for it.
	Padding []byte `json:"padding,omitempty"`
}

type kvMachine struct {
	mu      sync.Mutex
	st      kvState
	checker *checker
	owner   core.NodeID
	padding int
	// applyDelay slows down Apply, to build up a backlog.
	applyDelay atomic.Int64
}

func newKV(owner core.NodeID, c *checker) *kvMachine {
	return &kvMachine{st: kvState{Values: map[string]string{}, Applied: map[string]int{}}, checker: c, owner: owner}
}

func (m *kvMachine) Apply(index uint64, raw []byte) []byte {
	if d := m.applyDelay.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if index <= m.st.Index {
		m.checker.failf("%s applied entry %d after %d", m.owner, index, m.st.Index)
	}
	var c command
	if err := json.Unmarshal(raw, &c); err != nil {
		m.checker.failf("%s: bad command at %d: %v", m.owner, index, err)
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%s %d %s", m.st.Chain, index, raw))
	m.st.Index, m.st.Chain = index, hex.EncodeToString(sum[:])
	m.st.Applied[c.ID]++
	m.checker.applied(m.owner, index, m.st.Chain)
	m.checker.commandApplied(c.ID)
	old := m.st.Values[c.Key]
	switch c.Op {
	case "put":
		m.st.Values[c.Key] = c.Value
	case "append":
		m.st.Values[c.Key] += c.Value
	case "cas":
		if old == c.Old {
			m.st.Values[c.Key] = c.Value
		}
	}
	return []byte(old)
}

func (m *kvMachine) Snapshot() io.WriterTo {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.st
	st.Padding = bytes.Repeat([]byte{7}, m.padding)
	raw, err := json.Marshal(st)
	if err != nil {
		m.checker.failf("snapshot: %v", err)
	}
	return bytes.NewReader(raw)
}

func (m *kvMachine) Restore(r io.Reader) error {
	var st kvState
	if err := json.NewDecoder(r).Decode(&st); err != nil {
		return err
	}
	st.Padding = nil
	m.mu.Lock()
	defer m.mu.Unlock()
	m.st = st
	if st.Index > 0 {
		m.checker.applied(m.owner, st.Index, st.Chain)
	}
	return nil
}

func (m *kvMachine) get(key string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.st.Values[key]
}

func (m *kvMachine) appliedCount(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.st.Applied[id]
}

func (m *kvMachine) chain() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.st.Chain
}

// checker verifies the safety properties while a test runs.
type checker struct {
	mu      sync.Mutex
	leaders map[uint64]core.NodeID // term -> leader
	chains  map[uint64]string      // index -> history hash
	// firstApplied is when any node first applied a command, by command ID.
	firstApplied map[string]time.Time
	errs         []string
}

func newChecker() *checker {
	return &checker{leaders: map[uint64]core.NodeID{}, chains: map[uint64]string{}, firstApplied: map[string]time.Time{}}
}

func (c *checker) failf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fail(format, args...)
}

func (c *checker) fail(format string, args ...any) {
	if len(c.errs) < 20 {
		c.errs = append(c.errs, fmt.Sprintf(format, args...))
	}
}

// applied checks state machine safety: every node has the same history up to
// the same index, whether it came from entries or from a snapshot.
func (c *checker) applied(id core.NodeID, index uint64, chain string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if known, ok := c.chains[index]; ok && known != chain {
		c.fail("%s applied another history up to entry %d", id, index)
	}
	c.chains[index] = chain
}

func (c *checker) commandApplied(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.firstApplied[id]; !ok {
		c.firstApplied[id] = time.Now()
	}
}

// event checks election safety: at most one leader per term.
func (c *checker) event(id core.NodeID, msg string) {
	var term uint64
	if _, err := fmt.Sscanf(msg, "became leader for term %d", &term); err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if other, ok := c.leaders[term]; ok && other != id {
		c.fail("term %d has two leaders: %s and %s", term, other, id)
	}
	c.leaders[term] = id
}

func (c *checker) verify(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.errs {
		t.Error(e)
	}
}

var errCrashed = errors.New("simulated crash")

type testNode struct {
	id      core.NodeID
	dir     string
	raft    *Raft // nil while crashed
	kv      *kvMachine
	crashed *atomic.Bool
}

// cluster runs nodes inside a synctest bubble: time is virtual and moves only
// when every goroutine waits, so tests do not depend on the machine's load.
type cluster struct {
	t       *testing.T
	net     *network
	checker *checker
	nodes   map[core.NodeID]*testNode
	order   []core.NodeID
	base    string
	tune    func(*Options)
	padding int
	// diskDelay is the longest virtual duration of a storage write.
	diskDelay time.Duration
}

// inBubble runs a test with a cluster in virtual time and verifies the safety
// properties at the end.
func inBubble(t *testing.T, fn func(*testing.T, *cluster)) {
	t.Helper()
	base := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, base, 1)
		defer c.shutdown()
		fn(t, c)
	})
}

func newCluster(t *testing.T, base string, seed uint64) *cluster {
	c := &cluster{
		t: t, net: newNetwork(seed), checker: newChecker(), base: base,
		nodes: map[core.NodeID]*testNode{},
	}
	c.net.setFaults(faults{minDelay: 100 * time.Microsecond, maxDelay: 2 * time.Millisecond})
	return c
}

func (c *cluster) shutdown() {
	for _, id := range c.order {
		c.stop(id)
	}
	c.net.wg.Wait()
	c.checkLogs()
	c.checker.verify(c.t)
}

// start opens node id, which may have run before, and returns it.
func (c *cluster) start(id core.NodeID, bootstrap bool) *testNode {
	c.t.Helper()
	n := c.nodes[id]
	if n == nil {
		n = &testNode{id: id, dir: filepath.Join(c.base, string(id))}
		c.nodes[id] = n
		c.order = append(c.order, id)
	}
	n.kv = newKV(id, c.checker)
	n.kv.padding = c.padding
	n.crashed = &atomic.Bool{}
	opts := Options{
		ID: id, Addr: string(id) + ":1", Dir: n.dir, StateMachine: n.kv,
		Peers:   peersOf{net: c.net, from: id},
		OnEvent: func(msg string) { c.checker.event(id, msg) },
		noSync:  true,
	}
	if os.Getenv("RAFT_LOG") != "" {
		opts.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})).With("node", id)
	}
	if c.tune != nil {
		c.tune(&opts)
	}
	r, err := New(opts)
	if err != nil {
		c.t.Fatalf("open %s: %v", id, err)
	}
	crashed, delay := n.crashed, c.diskDelay
	r.store.beforeWrite = func() error {
		if delay > 0 {
			time.Sleep(rand.N(delay))
		}
		if crashed.Load() {
			return errCrashed
		}
		return nil
	}
	if bootstrap {
		if err := r.Bootstrap(); err != nil {
			c.t.Fatal(err)
		}
	}
	n.raft = r
	if err := r.Start(); err != nil {
		c.t.Fatal(err)
	}
	reg := &registrar{}
	r.Register(reg)
	c.net.attach(id, reg.impl)
	return n
}

// crash stops a node such that nothing it is about to write reaches the disk.
func (c *cluster) crash(id core.NodeID) {
	n := c.nodes[id]
	n.crashed.Store(true)
	c.stop(id)
}

func (c *cluster) stop(id core.NodeID) {
	n := c.nodes[id]
	if n.raft == nil {
		return
	}
	c.net.attach(id, nil)
	if err := n.raft.Close(); err != nil {
		c.t.Errorf("close %s: %v", id, err)
	}
	n.raft = nil
}

// checkLogs verifies the log matching property on the stored logs.
func (c *cluster) checkLogs() {
	type entry struct {
		term uint64
		raw  string
	}
	seen := map[[2]uint64]string{} // (index, term) -> entry and its predecessor's term
	for _, id := range c.order {
		store, err := openStorage(c.nodes[id].dir, true)
		if err != nil {
			c.t.Error(err)
			continue
		}
		st, err := store.load()
		if err != nil {
			c.t.Errorf("%s: %v", id, err)
		}
		if err := store.close(); err != nil {
			c.t.Error(err)
		}
		prev := entry{term: st.log.baseTerm}
		for _, e := range st.log.entries {
			raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(e)
			if err != nil {
				c.t.Fatal(err)
			}
			cur := entry{term: e.GetTerm(), raw: fmt.Sprintf("%d %x", prev.term, raw)}
			key := [2]uint64{e.GetIndex(), e.GetTerm()}
			if known, ok := seen[key]; ok && known != cur.raw {
				c.t.Errorf("%s: log matching violated at entry %d of term %d", id, e.GetIndex(), e.GetTerm())
			}
			seen[key] = cur.raw
			prev = cur
		}
	}
}

func testCtx(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

// eventually polls cond in virtual time.
func (c *cluster) eventually(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting until %s\n%s", what, c.describe())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c *cluster) describe() string {
	var b strings.Builder
	for _, id := range c.order {
		if n := c.nodes[id]; n.raft != nil {
			fmt.Fprintf(&b, "%s: %+v\n", id, n.raft.Status())
		} else {
			fmt.Fprintf(&b, "%s: down\n", id)
		}
	}
	return b.String()
}

// leader waits for a leader among the given nodes, or among all.
func (c *cluster) leader(among ...core.NodeID) *testNode {
	c.t.Helper()
	if len(among) == 0 {
		among = c.order
	}
	var found *testNode
	c.eventually("there is a leader", func() bool {
		var term uint64
		found = nil
		for _, id := range among {
			if n := c.nodes[id]; n.raft != nil {
				if st := n.raft.Status(); st.Role == core.RoleLeader && st.Term > term {
					found, term = n, st.Term
				}
			}
		}
		return found != nil
	})
	return found
}

func (c *cluster) followers() []*testNode {
	l := c.leader()
	var out []*testNode
	for _, id := range c.order {
		if n := c.nodes[id]; n != l && n.raft != nil {
			out = append(out, n)
		}
	}
	return out
}

// boot forms a cluster of size voters n1..nX through the public API.
func (c *cluster) boot(size int) {
	c.t.Helper()
	c.start("n1", true)
	for i := 2; i <= size; i++ {
		c.addVoter(core.NodeID(fmt.Sprintf("n%d", i)))
	}
}

func (c *cluster) addVoter(id core.NodeID) *testNode {
	c.t.Helper()
	n := c.start(id, false)
	l := c.leader().raft
	if err := l.AddNonvoter(testCtx(c.t, 30*time.Second), id, string(id)+":1"); err != nil {
		c.t.Fatal(err)
	}
	if err := l.PromoteVoter(testCtx(c.t, 30*time.Second), id); err != nil {
		c.t.Fatal(err)
	}
	return n
}

var nextCommand atomic.Uint64

func put(key, value string) command {
	return command{ID: fmt.Sprintf("c%d", nextCommand.Add(1)), Op: "put", Key: key, Value: value}
}

func (c *cluster) mustPropose(n *testNode, cmd command) {
	c.t.Helper()
	if _, err := n.raft.Propose(testCtx(c.t, 30*time.Second), cmd.encode()); err != nil {
		c.t.Fatalf("propose on %s: %v\n%s", n.id, err, c.describe())
	}
}

// converge waits until all running nodes have applied the same history.
func (c *cluster) converge(ids ...core.NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.order
	}
	c.mustPropose(c.leader(ids...), put("converge", "x"))
	c.eventually("all nodes have applied the same", func() bool {
		want := c.leader(ids...).kv.chain()
		for _, id := range ids {
			if n := c.nodes[id]; n.raft != nil && n.kv.chain() != want {
				return false
			}
		}
		return true
	})
}
