package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	defaultHeartbeat         = 100 * time.Millisecond
	defaultElectionMin       = 300 * time.Millisecond
	defaultElectionMax       = 600 * time.Millisecond
	defaultSnapshotThreshold = 8192

	// maxCommandSize keeps a single entry well below the 16 MB gRPC limit.
	maxCommandSize = 8 << 20
	// maxBatchBytes and maxBatchEntries bound one AppendEntries message.
	maxBatchBytes   = 1 << 20
	maxBatchEntries = 4096
	// entryOverhead is a generous estimate of an entry's size without its data.
	entryOverhead = 32
	// snapshotChunkSize is the unit of storing and sending snapshots.
	snapshotChunkSize = 512 << 10
	// snapshotBytes triggers a snapshot even if few, large entries were applied.
	snapshotBytes = 64 << 20
	// maxUncommittedBytes bounds what a leader accepts ahead of its followers.
	maxUncommittedBytes = 64 << 20

	eventQueue = 1024
	// maxDrain bounds the events handled between two flushes, and with it the
	// size of a group commit.
	maxDrain = 256
)

// Options configures a Raft node.
type Options struct {
	ID core.NodeID
	// Addr is this node's peer address. Bootstrap stores it in the configuration.
	Addr string
	// Dir holds the storage file.
	Dir string
	// Peers provides the connections to other nodes.
	Peers core.PeerConns
	// StateMachine receives the committed commands. New restores it from the
	// last snapshot; Raft is the only caller of its methods.
	StateMachine core.StateMachine

	// HeartbeatInterval defaults to 100 ms, the election timeouts to 300-600 ms.
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// SnapshotThreshold is the number of applied entries after which the log is
	// compacted. It defaults to 8192.
	SnapshotThreshold uint64

	Logger *slog.Logger
	// OnEvent receives short messages for people, such as "became leader for
	// term 4". It runs on its own goroutine; messages are dropped while it is
	// too slow. Close waits for a running call, so it must not call Close.
	OnEvent func(string)

	// noSync skips fsync. Tests that never crash the machine use it for speed.
	noSync bool
}

func (o *Options) setDefaults() error {
	if o.ID == "" || o.Dir == "" || o.Peers == nil || o.StateMachine == nil {
		return errors.New("raft: ID, Dir, Peers and StateMachine are required")
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = defaultHeartbeat
	}
	if o.ElectionTimeoutMin == 0 {
		o.ElectionTimeoutMin = defaultElectionMin
	}
	if o.ElectionTimeoutMax == 0 {
		o.ElectionTimeoutMax = max(defaultElectionMax, 2*o.ElectionTimeoutMin)
	}
	if o.SnapshotThreshold == 0 {
		o.SnapshotThreshold = defaultSnapshotThreshold
	}
	if o.HeartbeatInterval < 0 || o.ElectionTimeoutMin <= o.HeartbeatInterval || o.ElectionTimeoutMax <= o.ElectionTimeoutMin {
		return errors.New("raft: need 0 < heartbeat interval < minimum < maximum election timeout")
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// role is the internal role. Whether a follower is a voter follows from the
// configuration.
type role int

const (
	follower role = iota
	preCandidate
	candidate
	leader
)

// Raft is one member of the consensus group. Create it with New.
//
// The fields below "event loop state" belong to the event loop: only code that
// runs on the loop may touch them. Other goroutines hand the loop a function
// with do or post. See the package documentation for the overall design.
type Raft struct {
	opts  Options
	store *storage

	events  chan func()
	stop    chan struct{} // closed by Close
	stopped chan struct{} // closed when the event loop has ended
	wg      sync.WaitGroup
	// rpcContext derives the context of an outgoing RPC, which ends at Close.
	rpcContext func(timeout time.Duration) (context.Context, context.CancelFunc)
	cancelRPCs context.CancelFunc
	applyTasks chan func()
	notices    chan string

	lifecycle sync.Mutex
	started   bool
	closed    bool

	view view

	// Event loop state from here on.

	// Persistent state, always written to storage before anyone hears of it.
	term uint64
	vote core.NodeID
	log  memLog
	// persisted is the last log index known to be on disk. It trails the log
	// only on a leader, and only between two flushes.
	persisted  uint64
	snapshotID uint64
	snapshot   *meshv1.SnapshotMeta // nil when there is none

	role             role
	leader           core.NodeID
	lastLeaderSeen   time.Time // last message of the current leader
	electionDeadline time.Time
	votes            map[core.NodeID]bool
	configs          []configuration

	commit  uint64
	waiters map[uint64][]chan<- outcome
	// waitersDeadline is when a former leader gives up on its waiters.
	waitersDeadline time.Time

	// Applying. handed is the last index given to the applier.
	handed         uint64
	applied        uint64
	applierBusy    bool
	restorePending bool
	snapshotting   bool
	// Progress since the last snapshot attempt, to decide on the next one.
	snapshotAttempt  uint64
	appliedByteCount int

	// Leader state, reset by becomeLeader.
	peers         map[core.NodeID]*peer
	termStart     uint64 // index of the no-op that opened the term
	nextHeartbeat time.Time
	reads         readState
	// uncommittedBytes is the size of the entries after the commit index.
	uncommittedBytes int
	transfer         *transfer

	// replies answer waiting callers. They run once this turn's state is
	// published, see settle.
	replies []func()

	fatal error
}

var _ core.Consensus = (*Raft)(nil)

// New opens the storage in Options.Dir and restores the state machine from the
// last snapshot. The node stays silent until Start.
func New(opts Options) (*Raft, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	store, err := openStorage(opts.Dir, opts.noSync)
	if err != nil {
		return nil, err
	}
	r := &Raft{
		opts:       opts,
		store:      store,
		events:     make(chan func(), eventQueue),
		stop:       make(chan struct{}),
		stopped:    make(chan struct{}),
		applyTasks: make(chan func(), 1),
		notices:    make(chan string, 64),
		waiters:    map[uint64][]chan<- outcome{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancelRPCs = cancel
	r.rpcContext = func(timeout time.Duration) (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, timeout)
	}
	if err := r.restore(); err != nil {
		cancel()
		return nil, errors.Join(err, store.close())
	}
	return r, nil
}

// restore loads the persisted state. Entries after the snapshot are not applied
// yet: which of them are committed is learned from a leader, or by becoming one.
func (r *Raft) restore() error {
	st, err := r.store.load()
	if err != nil {
		return err
	}
	if err := r.store.deleteUnusedSnapshots(); err != nil {
		return fmt.Errorf("clean up raft storage: %w", err)
	}
	r.term, r.vote, r.log = st.term, core.NodeID(st.vote), st.log
	r.persisted = r.log.last()
	r.configs = []configuration{{}}
	if st.snapshot != nil {
		r.snapshotID, r.snapshot = st.snapshotID, st.snapshot
		servers, err := decodeServers(st.snapshot.GetConfiguration())
		if err != nil {
			return fmt.Errorf("read snapshot configuration: %w", err)
		}
		index := st.snapshot.GetLastIncludedIndex()
		r.configs = []configuration{{index: index, servers: servers}}
		if err := r.restoreStateMachine(st.snapshotID, st.snapshot); err != nil {
			return err
		}
		r.commit, r.handed, r.applied, r.snapshotAttempt = index, index, index, index
	}
	for _, entry := range r.log.entries {
		if entry.GetIndex() <= r.commit {
			continue
		}
		if err := r.trackConfig(entry); err != nil {
			return fmt.Errorf("read configuration entry %d: %w", entry.GetIndex(), err)
		}
	}
	r.publish()
	return nil
}

func (r *Raft) restoreStateMachine(id uint64, meta *meshv1.SnapshotMeta) error {
	reader := r.store.openSnapshot(id, meta)
	if err := r.opts.StateMachine.Restore(reader); err != nil {
		return fmt.Errorf("restore state machine from snapshot %d: %w", meta.GetLastIncludedIndex(), err)
	}
	// The state machine may stop before the end; the checksum covers all of it.
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return fmt.Errorf("restore state machine from snapshot %d: %w", meta.GetLastIncludedIndex(), err)
	}
	return nil
}

// HasState reports whether this node has ever been part of a cluster.
func (r *Raft) HasState() bool {
	st := r.Status()
	return st.Term > 0 || st.LastIndex > 0 || len(st.Servers) > 0
}

// Bootstrap turns a node without state into a cluster of one voter. It must be
// called before Start, and on the first node of a cluster only: all others are
// added by its leader.
func (r *Raft) Bootstrap() error {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	if r.started || r.closed {
		return errors.New("bootstrap raft: must be called before Start")
	}
	if r.HasState() {
		return errors.New("bootstrap raft: this node already has state")
	}
	entry, err := configEntry([]core.RaftServer{{ID: r.opts.ID, Addr: r.opts.Addr, Voter: true}})
	if err != nil {
		return fmt.Errorf("bootstrap raft: %w", err)
	}
	entry.Index, entry.Term = 1, 1
	// The entry goes first. A crash in between leaves term 0 with an entry of
	// term 1, which the next election turns into a proper term.
	if err := r.store.appendEntries([]*meshv1.Entry{entry}); err != nil {
		return fmt.Errorf("bootstrap raft: %w", err)
	}
	if err := r.store.saveTerm(1, ""); err != nil {
		return fmt.Errorf("bootstrap raft: %w", err)
	}
	r.term, r.persisted = 1, 1
	r.log.append(entry)
	if err := r.trackConfig(entry); err != nil {
		return fmt.Errorf("bootstrap raft: %w", err)
	}
	r.publish()
	return nil
}

// Start begins to take part in the cluster. A node with an empty configuration
// only listens.
func (r *Raft) Start() error {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	if r.started || r.closed {
		return errors.New("start raft: already started or closed")
	}
	r.started = true
	r.resetElectionDeadline()
	if r.quorum(func(id core.NodeID) bool { return id == r.opts.ID }) {
		r.electionDeadline = time.Now() // Nobody else could be leader.
	}
	r.wg.Go(r.runLoop)
	r.wg.Go(r.runApplier)
	r.wg.Go(r.runNotifier)
	return nil
}

// Close stops the node and waits for its goroutines. RPC handlers that are
// still called afterwards fail.
func (r *Raft) Close() error {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	close(r.stop)
	r.cancelRPCs()
	if !r.started {
		close(r.stopped)
	}
	r.wg.Wait()
	if err := r.store.close(); err != nil {
		return fmt.Errorf("close raft storage: %w", err)
	}
	return nil
}

// runLoop is the event loop. One turn handles a burst of events, then the
// timers, and then flushes: everything the burst added to the log is sent and
// synced as one batch.
func (r *Raft) runLoop() {
	defer r.shutdown()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for r.fatal == nil {
		r.flush()
		if r.fatal != nil {
			return
		}
		timer.Reset(time.Until(r.nextDeadline()))
		select {
		case <-r.stop:
			return
		case fn := <-r.events:
			fn()
		case <-timer.C:
		}
		// Queued messages come before the timers. If this process was not
		// scheduled for a while, a waiting heartbeat must prevent an election.
		r.drain()
		if r.fatal == nil {
			r.tick(time.Now())
		}
	}
}

func (r *Raft) drain() {
	for range maxDrain {
		if r.fatal != nil {
			return
		}
		select {
		case fn := <-r.events:
			fn()
		default:
			return
		}
	}
}

func (r *Raft) nextDeadline() time.Time {
	if r.role == leader {
		return r.nextHeartbeat
	}
	if len(r.waiters) > 0 && r.waitersDeadline.Before(r.electionDeadline) {
		return r.waitersDeadline
	}
	return r.electionDeadline
}

func (r *Raft) tick(now time.Time) {
	if r.role == leader {
		if !now.Before(r.nextHeartbeat) {
			r.leaderTick(now)
		}
		return
	}
	if len(r.waiters) > 0 && !now.Before(r.waitersDeadline) {
		r.failWaiters(0)
	}
	if !now.Before(r.electionDeadline) {
		r.electionTimeout()
	}
}

// flush completes a turn of the event loop. Followers persist inside their
// handlers, because they must do so before they reply; a leader does it here.
// It sends new entries first and syncs its own copy meanwhile. That is safe
// because it counts itself towards the majority only after the sync.
func (r *Raft) flush() {
	if r.role == leader {
		r.replicateAll()
		if err := r.persistLog(); err != nil {
			return
		}
		r.advanceLeaderCommit()
	}
	if r.role == leader {
		r.advanceReads()
		r.advanceTransfer()
	}
	r.feedApplier()
	r.settle()
}

// answer queues a reply to a caller that waits outside the event loop. The
// channel must have room for it. Nothing on the loop may reply directly:
// otherwise the caller could still read the state from before its call.
func answer[T any](r *Raft, ch chan<- T, value T) {
	r.replies = append(r.replies, func() { ch <- value })
}

// settle publishes the loop's state and then sends the queued replies. Once a
// call returns, Status therefore reflects its effect.
func (r *Raft) settle() {
	r.publish()
	for _, reply := range r.replies {
		reply()
	}
	clear(r.replies)
	r.replies = r.replies[:0]
}

// persistLog writes the entries that a leader has appended in memory only.
func (r *Raft) persistLog() error {
	if r.persisted >= r.log.last() {
		return nil
	}
	entries := r.log.entries[r.persisted-r.log.base:]
	if err := r.store.appendEntries(entries); err != nil {
		return r.fail(err)
	}
	r.persisted = r.log.last()
	return nil
}

// setTerm moves to a term and vote. It returns once they are on disk.
func (r *Raft) setTerm(term uint64, vote core.NodeID) error {
	if err := r.store.saveTerm(term, string(vote)); err != nil {
		return r.fail(err)
	}
	r.term, r.vote = term, vote
	return nil
}

// fail stops this node. After a failed write nobody knows what is on disk, so
// continuing could break a promise already made to another node.
func (r *Raft) fail(err error) error {
	if r.fatal == nil {
		r.fatal = err
		r.opts.Logger.Error("raft stopped", "err", err)
		r.notify("raft stopped: %v", err)
	}
	return fmt.Errorf("%w: %w", errStopped, err)
}

func (r *Raft) shutdown() {
	r.failWaiters(0)
	r.failReads()
	r.endTransfer(errStopped)
	r.role, r.leader = follower, ""
	close(r.applyTasks)
	r.settle() // Before stopped is closed: do relies on that order.
	close(r.stopped)
	r.cancelRPCs()
}

// do runs fn on the event loop and returns its error once the effect of fn is
// visible in Status. An error that wraps
// errNotRun guarantees that fn has not run and never will.
func (r *Raft) do(ctx context.Context, fn func() error) error {
	done := make(chan error, 1)
	select {
	case <-r.stopped:
		return errStopped
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", errNotRun, ctx.Err())
	case r.events <- func() { answer(r, done, fn()) }:
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopped:
		// The loop has ended, so if fn has not run by now it never will.
		select {
		case err := <-done:
			return err
		default:
			return errStopped
		}
	}
}

// post queues fn for the event loop without waiting for it.
func (r *Raft) post(fn func()) {
	select {
	case r.events <- fn:
	case <-r.stopped:
	}
}

func (r *Raft) notify(format string, args ...any) {
	if r.opts.OnEvent == nil {
		return
	}
	select {
	case r.notices <- fmt.Sprintf(format, args...):
	default: // The feed is informational; never wait for it.
	}
}

func (r *Raft) runNotifier() {
	for {
		select {
		case msg := <-r.notices:
			r.opts.OnEvent(msg)
		case <-r.stopped:
			// Deliver what is left, such as the reason for stopping.
			for {
				select {
				case msg := <-r.notices:
					r.opts.OnEvent(msg)
				default:
					return
				}
			}
		}
	}
}

// Register adds the Raft service to a gRPC server.
func (r *Raft) Register(s grpc.ServiceRegistrar) {
	meshv1.RegisterRaftServiceServer(s, &server{raft: r})
}
