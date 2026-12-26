//go:build e2e

package fault

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/fault/history"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

const (
	requestTimeout = 1500 * time.Millisecond
	clients        = 6
	hotKeys        = 12 // keys that receive repeats at any moment
	checkTimeout   = 30 * time.Second
)

func TestMain(m *testing.M) {
	code := m.Run()
	harness.RemoveBuilds()
	os.Exit(code)
}

func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		t.Fatalf("%s=%q is not a number", name, v)
	}
	return n
}

// TestFaultRuns is the fault test of the PRD: 0 duplicate executions of keyed
// requests, and an idempotency history that Porcupine accepts.
func TestFaultRuns(t *testing.T) {
	runs := envInt(t, "FAULT_RUNS", 3)
	first := uint64(envInt(t, "FAULT_SEED", int(time.Now().UnixMilli()%1_000_000_000)))
	load := time.Duration(envInt(t, "FAULT_SECONDS", 8)) * time.Second
	total := &totals{Summary: Summary{
		StartedAt: time.Now().UTC(), FirstSeed: first, LoadSeconds: load.Seconds(),
		Answers: map[string]int{}, Faults: map[string]int{},
	}}
	t.Run("seeds", func(t *testing.T) { // returns after all parallel runs
		for i := range runs {
			seed := first + uint64(i)
			t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
				t.Parallel()
				r := &run{t: t, seed: seed, faults: map[string]int{}}
				defer total.add(r)
				defer func() {
					if t.Failed() {
						t.Logf("to repeat this run: FAULT_SEED=%d FAULT_RUNS=1 go test -tags e2e ./test/fault", seed)
					}
				}()
				r.execute(load)
			})
		}
	})
	total.WallSeconds = time.Since(total.StartedAt).Seconds()
	t.Logf("%d of %d runs passed: %d operations on %d keys, %d executions, %d duplicates, answers %v, faults %v",
		total.Passed, total.Runs, total.Operations, total.Keys, total.Executions, total.Duplicates, total.Answers, total.Faults)
	if path := os.Getenv("FAULT_SUMMARY"); path != "" {
		if err := writeSummary(path, total.Write); err != nil {
			t.Error(err)
		}
	}
}

// writeSummary stores a summary at path, which is relative to the module root.
func writeSummary(path string, write func(io.Writer) error) error {
	if !filepath.IsAbs(path) {
		root, err := harness.ModuleRoot()
		if err != nil {
			return err
		}
		path = filepath.Join(root, path)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	return errors.Join(write(file), file.Close())
}

type totals struct {
	mu sync.Mutex
	Summary
}

func (s *totals) add(r *run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Runs++
	if r.t.Failed() {
		s.FailedSeeds = append(s.FailedSeeds, r.seed)
	} else {
		s.Passed++
	}
	s.Keys += len(r.jobs)
	s.Executions += r.executions
	s.Duplicates += r.duplicates
	s.Unsettled += r.unsettled
	if r.linearizable {
		s.Linearizable++
	}
	for name, n := range r.faults {
		s.Faults[name] += n
	}
	if r.history != nil {
		for _, op := range r.history.Ops() {
			s.Operations++
			s.Answers[string(op.Kind)]++
		}
	}
}

// run is one cluster under load and faults.
type run struct {
	t        *testing.T
	seed     uint64
	cluster  *harness.Cluster
	ledger   *harness.Ledger
	services []*harness.Service
	proxies  []*harness.ToxicProxy
	history  *history.Recorder
	faults   map[string]int // written by the nemesis only, read after it ended

	mu   sync.Mutex
	jobs []job

	executions, duplicates, unsettled int
	linearizable                      bool
}

// job is one logical request that clients may send many times.
type job struct{ key, body string }

func (j job) request() harness.Request {
	return harness.Request{Path: "/payments/charge", Key: j.key, Body: []byte(j.body)}
}

func (r *run) execute(load time.Duration) {
	r.setUp()
	ctx, cancel := context.WithTimeout(r.t.Context(), load)
	defer cancel()
	watched, stopSupervisor := context.WithCancel(r.t.Context())
	var supervisor, workers sync.WaitGroup
	defer supervisor.Wait()
	defer stopSupervisor()
	supervisor.Go(func() { r.supervise(watched, r.services) })
	workers.Go(func() { r.nemesis(ctx, actions) })
	for id := range clients {
		workers.Go(func() { r.client(ctx, id) })
	}
	workers.Wait()

	r.repair()
	r.repeatAll()
	r.verify()
}

func (r *run) setUp() {
	t := r.t
	r.ledger = harness.NewLedger()
	entries := map[int][]config.Service{}
	for i := range 3 {
		s := harness.NewService(t, "payments", fmt.Sprintf("payments-%d", i+1), r.ledger)
		p := harness.NewToxicProxy(t, s)
		r.services, r.proxies = append(r.services, s), append(r.proxies, p)
		entries[i] = append(entries[i], p.Entry())
	}
	register := harness.Services(entries)
	r.cluster = harness.NewCluster(t, harness.Options{Configure: func(i int, c *config.Config) {
		register(i, c)
		c.Proxy.RequestTimeout = config.Duration(requestTimeout)
		c.Raft.SnapshotThreshold = 200 // some snapshots in every run
	}})
	r.cluster.WaitRoutable(t, "payments", 3)
	err := r.cluster.Nodes[0].API.PutRule(t.Context(), core.Rule{
		Method: "POST", Path: "/payments/charge", IdempotencyKey: core.KeyRequired,
		Check:  &core.Hook{Method: "GET", Target: "/payments/status?key={key}"},
		Notify: &core.Hook{Method: "POST", Target: "/payments/alert"},
	})
	if err != nil {
		t.Fatalf("put rule: %v", err)
	}
	choose := behaviors(r.seed)
	for _, s := range r.services {
		s.SetChooser(choose)
	}
	r.history = history.NewRecorder()
}

// client sends requests until ctx ends: new ones, and many repeats of recent
// ones by any client, through any node.
func (r *run) client(ctx context.Context, id int) {
	rng := rand.New(rand.NewPCG(r.seed, 100+uint64(id)))
	for i := 0; ctx.Err() == nil; i++ {
		j := r.pick(rng, fmt.Sprintf("c%d-%d", id, i))
		if rng.Float64() < 0.03 {
			j.body = "another body"
		}
		patience := 4 * requestTimeout
		if rng.Float64() < 0.03 { // a client that hangs up
			patience = between(rng, 5*time.Millisecond, 150*time.Millisecond)
		}
		// Not bound to ctx, so that the last requests are recorded properly.
		r.send(context.WithoutCancel(ctx), id, r.anyNode(rng), j, patience)
		pause(ctx, between(rng, 2*time.Millisecond, 25*time.Millisecond))
	}
}

func (r *run) pick(rng *rand.Rand, newKey string) job {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.jobs) == 0 || rng.Float64() < 0.2 {
		j := job{key: newKey, body: "body of " + newKey}
		if rng.Float64() < 0.2 {
			j.body = "" // Go's transport treats requests without a body differently
		}
		r.jobs = append(r.jobs, j)
		return j
	}
	hot := r.jobs[max(0, len(r.jobs)-hotKeys):]
	return hot[rng.IntN(len(hot))]
}

// send performs and records one operation. A request that never left the
// client, because the node is down, is no operation.
func (r *run) send(ctx context.Context, id int, n *harness.Node, j job, patience time.Duration) history.Kind {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	call := r.history.Now()
	resp, err := n.Try(ctx, j.request())
	var dial *net.OpError
	if errors.As(err, &dial) && dial.Op == "dial" {
		return ""
	}
	kind, result := history.Classify(resp, err)
	r.history.Add(history.Op{
		Client: id, Node: n.Name, Key: j.key, Fingerprint: j.body, Kind: kind, Result: result,
		Code: resp.MeshError(), Call: call, Return: r.history.Now(),
	})
	return kind
}

// checkSettleTime covers a health check's timeout and the interval after it.
const checkSettleTime = 1500 * time.Millisecond

// repair ends all faults and waits until the cluster is whole again.
func (r *run) repair() {
	t := r.t
	for i, s := range r.services {
		s.SetBehavior(harness.Behavior{})
		r.proxies[i].Clear(t.Context())
	}
	for _, n := range r.cluster.Nodes {
		if err := n.Start(); err != nil {
			t.Fatalf("after the faults: %v", err)
		}
	}
	// A node that is still cut off cannot become ready, so heal first.
	harness.Eventually(t, harness.Patience, "the faults are cleared", func() error { return r.cluster.Heal(t.Context()) })
	for _, n := range r.cluster.Nodes {
		if err := n.WaitReady(t.Context()); err != nil {
			t.Fatalf("after the faults: %v", err)
		}
	}
	r.cluster.WaitConverged(t)
	// A request to a crashed copy that still counts as healthy fails, rightly.
	// So wait for the supervisor, and then until every check that saw the
	// crash is over.
	harness.Eventually(t, harness.Patience, "the crashed copies are back", func() error {
		for _, s := range r.services {
			if !s.Running() {
				return fmt.Errorf("%s is down", s.Copy)
			}
		}
		return nil
	})
	time.Sleep(checkSettleTime)
	r.cluster.WaitRoutable(t, "payments", 3)
	fresh := job{key: "fresh", body: "fresh"}
	r.jobs = append(r.jobs, fresh)
	if kind := r.send(t.Context(), clients, r.cluster.Nodes[0], fresh, harness.Patience); kind != history.Executed {
		t.Errorf("a new request to the repaired cluster was answered with %q", kind)
	}
}

// repeatAll sends every request once more, which reveals a forgotten record.
func (r *run) repeatAll() {
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := range clients {
		wg.Go(func() {
			for i := w; i < len(r.jobs); i += clients {
				n := r.cluster.Nodes[i%len(r.cluster.Nodes)]
				kind := r.send(r.t.Context(), w, n, r.jobs[i], harness.Patience)
				switch kind {
				case history.Executed, history.Replayed, history.KeyReused:
				case history.InProgress, history.OutcomeUnknown, history.Ambiguous:
					mu.Lock()
					r.unsettled++
					mu.Unlock()
				default:
					r.t.Errorf("a repeat of %s to the repaired cluster was answered with %q", r.jobs[i].key, kind)
				}
			}
		})
	}
	wg.Wait()
}

func (r *run) verify() {
	t := r.t
	ops := r.history.Ops()
	executions, duplicates := r.ledger.Totals()
	r.executions = executions
	for key, runs := range duplicates {
		r.duplicates += len(runs) - 1
		t.Errorf("key %s ran %d times: %+v\n%s", key, len(runs), runs, story(ops, key))
	}
	report := history.Check(ops, r.ledger.NotDone(), checkTimeout)
	r.linearizable = report.OK()
	for i, key := range report.Illegal {
		if i == 5 {
			t.Errorf("and %d more keys", len(report.Illegal)-i)
			break
		}
		t.Errorf("no correct mesh can give the answers for key %s; the service ran it as %+v, %d \"not done\" verdicts\n%s",
			key, r.ledger.Executions(key), r.ledger.NotDone()[key], story(ops, key))
	}
	if len(report.Unknown) > 0 {
		t.Errorf("Porcupine could not decide %d keys within %s: %v", len(report.Unknown), checkTimeout, report.Unknown)
	}
	t.Logf("%d operations on %d keys, %d executions, %d keys unsettled at the end",
		len(ops), report.Keys, executions, r.unsettled)
}

// story lists what the clients saw of one key.
func story(ops []history.Op, key string) string {
	var b strings.Builder
	for _, op := range ops {
		if op.Key == key {
			b.WriteString("  " + op.String() + "\n")
		}
	}
	return b.String()
}

// lockedRand is shared by the requests that arrive at all copies.
type lockedRand struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func newLockedRand(seed, stream uint64) *lockedRand {
	return &lockedRand{rng: rand.New(rand.NewPCG(seed, stream))}
}

func (l *lockedRand) next() (float64, float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rng.Float64(), l.rng.Float64()
}
