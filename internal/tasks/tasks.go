// Package tasks runs agent tasks. On the Raft leader a scheduler gives each
// task an owner and notices when that owner is gone. On every node a runner
// calls the local agent copies for the tasks that the node owns, and the step
// API carries out what those agents ask for.
//
// The replicated state decides everything: each part acts on what it sees and
// proposes a command that names the turn it acts for. A part that is late, cut
// off or replaced therefore changes nothing. The call of a step is protected by
// an idempotency record whose key does not depend on the turn, so two owners
// cannot both send it.
package tasks

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// proposeTimeout limits one try to commit a command, and barrierTimeout one
	// try to bring the local state up to date.
	proposeTimeout = 4 * time.Second
	barrierTimeout = 5 * time.Second
	// persistTimeout limits all tries to commit what a person asked for or an
	// answer to a step.
	persistTimeout = 8 * time.Second

	retryMin = 50 * time.Millisecond
	retryMax = 2 * time.Second

	eventType events.Type = "task"
)

// Options configures a Manager. Every field is required.
type Options struct {
	NodeID core.NodeID
	// Session identifies this process. It must equal the session announced
	// through gossip.
	Session    string
	Store      *state.Store
	Client     *state.Client
	Consensus  core.Consensus
	Membership core.Membership
	Protector  core.Protector
	// MaxBody is the Protector's limit for a request body in bytes.
	MaxBody int64
	Events  *events.Bus
	Logger  *slog.Logger
}

// Manager is the part of agent tasks that runs on one node. It implements
// core.TaskService.
type Manager struct {
	opts Options
	http *http.Client
	// stopping is closed when Run ends, so that waiting steps give up.
	stopping chan struct{}
	stopOnce sync.Once
	// caughtUp is set once the local state was complete.
	caughtUp atomic.Bool
}

var _ core.TaskService = (*Manager)(nil)

// New returns a Manager. Call Run on every node.
func New(opts Options) *Manager {
	return &Manager{opts: opts, http: newAgentClient(), stopping: make(chan struct{})}
}

// Run runs the agents of this node and, while it is the leader, schedules all
// tasks, until ctx ends. proxyAddr is the address the proxy listens on. Before
// Run returns nil it hands the tasks of this node back, so the consensus must
// still work then. Steps whose call is running are not waited for: they belong
// to the proxy.
func (m *Manager) Run(ctx context.Context, proxyAddr string) error {
	defer m.http.CloseIdleConnections()
	defer context.AfterFunc(ctx, func() { m.stopOnce.Do(func() { close(m.stopping) }) })()
	var wg sync.WaitGroup
	wg.Go(func() { m.schedule(ctx) })
	m.runAgents(ctx, stepsBase(proxyAddr))
	wg.Wait()
	return nil
}

// Start implements core.TaskService.
func (m *Manager) Start(ctx context.Context, req core.StartTask) (core.Task, error) {
	task, _, err := m.StartNew(ctx, req)
	return task, err
}

// ready waits until this node has once seen everything that was committed
// before it was asked. Right after a restart the local state is empty, so
// services and rules would seem not to exist.
func (m *Manager) ready(ctx context.Context) error {
	if m.caughtUp.Load() {
		return nil
	}
	if err := m.barrier(ctx); err != nil {
		return fmt.Errorf("load the replicated state: %w", err)
	}
	m.caughtUp.Store(true)
	return nil
}

// StartNew is Start that also reports whether the task is new.
func (m *Manager) StartNew(ctx context.Context, req core.StartTask) (core.Task, bool, error) {
	if err := m.ready(ctx); err != nil {
		return core.Task{}, false, fmt.Errorf("start task: %w: %w", core.ErrNoLeader, err)
	}
	input := req.Input
	if len(input) == 0 {
		input = json.RawMessage("null")
	}
	input, err := compact(input)
	switch {
	case err != nil:
		return core.Task{}, false, fmt.Errorf("%w: the input of a task must be JSON", core.ErrInvalid)
	case len(input) > core.MaxStepResult:
		return core.Task{}, false, fmt.Errorf("%w: %w: the input of a task is limited to %d bytes",
			core.ErrInvalid, errTooLarge, core.MaxStepResult)
	}
	key := req.Key
	if key == "" {
		key = "random:" + rand.Text()
	} else {
		key = "key:" + key
	}
	sum := sha256.Sum256([]byte(key))
	id := hex.EncodeToString(sum[:16])
	var res state.CreateTaskResult
	err = m.persist(ctx, func(ctx context.Context) (err error) {
		res, err = m.opts.Client.CreateTask(ctx, id, req.Agent, input, req.Limits)
		return err
	})
	if err != nil {
		return core.Task{}, false, fmt.Errorf("start task: %w", err)
	}
	created := res.Created || req.Key == "" // a repeated proposal finds its own task
	if created {
		m.publish(&res.Task, "started")
	}
	return res.Task, created, nil
}

var errTooLarge = errors.New("too large")

// compact returns JSON the way the state machine keeps it.
func compact(raw json.RawMessage) (json.RawMessage, error) {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil || !utf8.Valid(raw) {
		return nil, errors.New("not valid JSON in UTF-8") // err may quote the input
	}
	return buf.Bytes(), nil
}

// List implements core.TaskService.
func (m *Manager) List() []core.Task { return m.opts.Store.Tasks() }

// Get implements core.TaskService.
func (m *Manager) Get(id string) (core.Task, []core.Step, bool) { return m.opts.Store.Task(id) }

// Cancel implements core.TaskService.
func (m *Manager) Cancel(ctx context.Context, id string) error {
	err := m.persist(ctx, func(ctx context.Context) error { return m.opts.Client.CancelTask(ctx, id) })
	if err != nil {
		return fmt.Errorf("cancel task: %w", err)
	}
	m.publishID(id, "cancelled")
	return nil
}

// Decide implements core.TaskService.
func (m *Manager) Decide(ctx context.Context, id string, step int, hash string, approve bool) error {
	err := m.persist(ctx, func(ctx context.Context) error {
		return m.opts.Client.DecideStep(ctx, id, step, hash, approve)
	})
	if err != nil {
		return fmt.Errorf("decide step %d: %w", step, err)
	}
	what := "refused"
	if approve {
		what = "approved"
	}
	m.publishID(id, fmt.Sprintf("step %d was %s", step, what))
	return nil
}

// undecided reports an error after which the same command should be proposed
// again. It may have been committed, which is why commands can be repeated.
func undecided(err error) bool {
	return errors.Is(err, core.ErrNoLeader) || errors.Is(err, core.ErrCommitUnknown)
}

// persist proposes a command until its outcome is certain or time is up.
func (m *Manager) persist(ctx context.Context, propose func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, persistTimeout)
	defer cancel()
	for try := 0; ; try++ {
		pctx, pcancel := context.WithTimeout(ctx, proposeTimeout)
		err := propose(pctx)
		pcancel()
		if !undecided(err) || !sleep(ctx, backoff(try, retryMin, retryMax)) {
			return err
		}
	}
}

func (m *Manager) barrier(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, barrierTimeout)
	defer cancel()
	return m.opts.Consensus.Barrier(ctx)
}

// publish reports what happened to a task. what must not contain anything that
// comes from the agent or the input.
func (m *Manager) publish(t *core.Task, what string) {
	m.opts.Events.Publish(eventType, fmt.Sprintf("task %.8s of %s: %s", t.ID, t.Agent, what))
}

func (m *Manager) publishID(id, what string) {
	if t, ok := m.opts.Store.TaskStatus(id); ok {
		m.publish(&t.Task, what)
	}
}

// backoff returns first, doubled for every earlier delay, up to limit.
func backoff(earlier int, first, limit time.Duration) time.Duration {
	d := first
	for range earlier {
		if d >= limit {
			break
		}
		d *= 2
	}
	return min(d, limit)
}

// sleep waits for d and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
