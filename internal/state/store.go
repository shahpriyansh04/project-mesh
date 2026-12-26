// Package state is the replicated state machine: the node registry, service
// list, endpoint rules, join tokens, cluster secrets, idempotency records and
// agent tasks.
//
// Every mutation is a command applied through the Raft log. Use Client to
// propose commands and Store to read the local copy.
package state

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Cluster holds the identity and secrets every member shares.
type Cluster struct {
	ID        string `json:"id"`
	CACertDER []byte `json:"ca_cert_der"`
	CAKeyDER  []byte `json:"ca_key_der"` // PKCS #8; secret
	GossipKey []byte `json:"gossip_key"` // 32 bytes; secret
}

// Token is a join token. Only the hash of the secret is stored.
type Token struct {
	Hash      string      `json:"hash"`
	ExpiresAt time.Time   `json:"expires_at"`
	UsedBy    core.NodeID `json:"used_by,omitempty"`
	KeyHash   string      `json:"key_hash,omitempty"` // public key that consumed it
}

// data is the whole replicated state. Pointed-to values are never modified
// after they are stored, so shallow map copies are consistent snapshots.
type data struct {
	cluster *Cluster
	nodes   map[core.NodeID]core.Node
	removed map[core.NodeID]struct{}
	copies  map[core.CopyID]core.ServiceCopy
	rules   map[string]core.Rule
	tokens  map[string]Token
	records map[core.RecordKey]*core.Record
	// open indexes the records that are not completed.
	open map[core.RecordKey]struct{}
	// bodies holds the completed records with a saved body, in the order in
	// which they completed, and bodyBytes the size of those bodies.
	bodies    []*core.Record
	bodyBytes int

	tasks map[string]*task
	// openTasks indexes the tasks that are not final.
	openTasks map[string]struct{}
	taskBytes int // sum of task.bytes
	// tasksPurged is the latest cutoff of a purge. A request to start a task
	// from before it is refused.
	tasksPurged time.Time
}

func newData() data {
	return data{
		nodes:   map[core.NodeID]core.Node{},
		removed: map[core.NodeID]struct{}{},
		copies:  map[core.CopyID]core.ServiceCopy{},
		rules:   map[string]core.Rule{},
		tokens:  map[string]Token{},
		records: map[core.RecordKey]*core.Record{},
		open:    map[core.RecordKey]struct{}{},

		tasks:     map[string]*task{},
		openTasks: map[string]struct{}{},
	}
}

// Store is the local copy of the replicated state. It is safe for concurrent use.
type Store struct {
	mu       sync.RWMutex
	d        data
	watchers map[chan struct{}]struct{}
}

var _ core.StateMachine = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{d: newData(), watchers: map[chan struct{}]struct{}{}}
}

// Watch returns a channel that receives after the state changes. Bursts are
// coalesced: a receiver must re-read everything it cares about. Call the
// returned function to stop.
func (s *Store) Watch() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchers[ch] = struct{}{}
	return ch, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.watchers, ch)
	}
}

func (s *Store) notifyLocked() {
	for ch := range s.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Cluster returns the cluster identity, or false before it is initialized.
func (s *Store) Cluster() (Cluster, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.d.cluster == nil {
		return Cluster{}, false
	}
	return *s.d.cluster, true
}

// Node returns a registered node.
func (s *Store) Node(id core.NodeID) (core.Node, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n, ok := s.d.nodes[id]
	return n, ok
}

// Nodes returns all registered nodes ordered by ID.
func (s *Store) Nodes() []core.Node {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sortedValues(s.d.nodes)
}

// Removed reports whether id once belonged to a node that was removed.
func (s *Store) Removed(id core.NodeID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.d.removed[id]
	return ok
}

// Token returns the join token whose secret has the given hash.
func (s *Store) Token(hash string) (Token, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.d.tokens[hash]
	return t, ok
}

// Copy returns a registered service copy.
func (s *Store) Copy(id core.CopyID) (core.ServiceCopy, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.d.copies[id]
	return c, ok
}

// Copies returns every registered copy ordered by ID.
func (s *Store) Copies() []core.ServiceCopy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sortedValues(s.d.copies)
}

// CopiesOf returns the copies of one service ordered by ID.
func (s *Store) CopiesOf(service string) []core.ServiceCopy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []core.ServiceCopy
	for _, c := range s.d.copies {
		if c.Service == service {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b core.ServiceCopy) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Rules returns all rules ordered by their ID.
func (s *Store) Rules() []core.Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sortedValues(s.d.rules)
}

// MatchRule returns the rule for a mesh path, or nil. An exact rule wins over
// a wildcard, and a longer wildcard over a shorter one.
func (s *Store) MatchRule(method, path string) *core.Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.d.matchRule(method, path)
}

func (d *data) matchRule(method, path string) *core.Rule {
	var best *core.Rule
	for _, r := range d.rules {
		if r.Matches(method, path) && (best == nil || moreSpecific(r, *best)) {
			best = &r
		}
	}
	return best
}

func moreSpecific(a, b core.Rule) bool {
	aWild, bWild := strings.HasSuffix(a.Path, "/*"), strings.HasSuffix(b.Path, "/*")
	if aWild != bWild {
		return bWild
	}
	if len(a.Path) != len(b.Path) {
		return len(a.Path) > len(b.Path)
	}
	return a.Path < b.Path
}

// Record returns an idempotency record.
func (s *Store) Record(key core.RecordKey) (core.Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.d.records[key]
	if !ok {
		return core.Record{}, false
	}
	return *r, true
}

// OpenRecords returns every record that is in progress or unknown, oldest first.
func (s *Store) OpenRecords() []core.Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]core.Record, 0, len(s.d.open))
	for key := range s.d.open {
		out = append(out, *s.d.records[key])
	}
	slices.SortFunc(out, compareRecords)
	return out
}

// HasAttempt reports whether any record, in whatever state, belongs to attemptID.
func (s *Store) HasAttempt(attemptID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.d.records {
		if r.AttemptID == attemptID {
			return true
		}
	}
	return false
}

// RecordCounts returns the number of records in each state.
func (s *Store) RecordCounts() map[core.RecordState]int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	counts := map[core.RecordState]int{core.RecordCompleted: len(s.d.records) - len(s.d.open)}
	for key := range s.d.open {
		counts[s.d.records[key].State]++
	}
	return counts
}

// OldestCompleted returns the last update time of the oldest completed record
// that PurgeCompleted may drop.
func (s *Store) OldestCompleted() (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var oldest time.Time
	found := false
	for _, r := range s.d.records {
		if r.State == core.RecordCompleted && (!found || r.UpdatedAt.Before(oldest)) && !s.d.ofTask(r.Key) {
			oldest, found = r.UpdatedAt, true
		}
	}
	return oldest, found
}

func compareRecords(a, b core.Record) int {
	return cmp.Or(
		a.CreatedAt.Compare(b.CreatedAt),
		cmp.Compare(a.Key.Service, b.Key.Service),
		cmp.Compare(a.Key.Method, b.Key.Method),
		cmp.Compare(a.Key.Path, b.Key.Path),
		cmp.Compare(a.Key.Key, b.Key.Key),
	)
}

func sortedValues[K cmp.Ordered, V any](m map[K]V) []V {
	out := make([]V, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[k])
	}
	return out
}

// snapshotVersion guards against reading a snapshot of another format. Version
// 2 is the same without tasks.
const (
	snapshotVersion    = 3
	oldSnapshotVersion = 2
)

// snapshotHeader is the first JSON value of a snapshot. The records follow it
// one by one, then each task followed by its steps, so that neither side holds
// the encoded whole in memory.
type snapshotHeader struct {
	Version int                `json:"version"`
	Cluster *Cluster           `json:"cluster,omitempty"`
	Nodes   []core.Node        `json:"nodes"`
	Removed []core.NodeID      `json:"removed"`
	Copies  []core.ServiceCopy `json:"copies"`
	Rules   []core.Rule        `json:"rules"`
	Tokens  []Token            `json:"tokens"`
	Records int                `json:"records"` // number of records that follow
	Tasks   int                `json:"tasks,omitempty"`
	// TasksPurged is data.tasksPurged.
	TasksPurged time.Time `json:"tasks_purged,omitzero"`
}

type snapshot struct{ d data }

// Snapshot implements core.StateMachine.
func (s *Store) Snapshot() io.WriterTo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return snapshot{data{
		cluster: s.d.cluster,
		nodes:   maps.Clone(s.d.nodes),
		removed: maps.Clone(s.d.removed),
		copies:  maps.Clone(s.d.copies),
		rules:   maps.Clone(s.d.rules),
		tokens:  maps.Clone(s.d.tokens),
		records: maps.Clone(s.d.records),
		bodies:  slices.Clone(s.d.bodies),

		tasks:       maps.Clone(s.d.tasks),
		tasksPurged: s.d.tasksPurged,
	}}
}

// WriteTo serializes the snapshot. Equal states produce equal bytes. Records
// with a body come last, in the order in which their bodies will be dropped.
func (s snapshot) WriteTo(w io.Writer) (int64, error) {
	records := make([]*core.Record, 0, len(s.d.records))
	for _, r := range s.d.records {
		if r.State != core.RecordCompleted || r.Response == nil || len(r.Response.Body) == 0 {
			records = append(records, r)
		}
	}
	slices.SortFunc(records, func(a, b *core.Record) int { return compareRecords(*a, *b) })
	records = append(records, s.d.bodies...)

	cw := &countingWriter{w: w}
	bw := bufio.NewWriterSize(cw, 64<<10)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false) // as marshal does
	err := enc.Encode(snapshotHeader{
		Version: snapshotVersion,
		Cluster: s.d.cluster,
		Nodes:   sortedValues(s.d.nodes),
		Removed: slices.Sorted(maps.Keys(s.d.removed)),
		Copies:  sortedValues(s.d.copies),
		Rules:   sortedValues(s.d.rules),
		Tokens:  sortedValues(s.d.tokens),
		Records: len(records),
		Tasks:   len(s.d.tasks), TasksPurged: s.d.tasksPurged,
	})
	for i := 0; i < len(records) && err == nil; i++ {
		err = enc.Encode(records[i])
	}
	if err == nil {
		err = encodeTasks(enc, sortedValues(s.d.tasks))
	}
	if err == nil {
		err = bw.Flush()
	}
	if err != nil {
		return cw.n, fmt.Errorf("write state snapshot: %w", err)
	}
	return cw.n, nil
}

func encodeTasks(enc *json.Encoder, tasks []*task) error {
	for _, t := range tasks {
		if err := enc.Encode(t.taskMeta); err != nil {
			return err
		}
		for _, s := range t.steps {
			if err := enc.Encode(s); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *data) decodeTask(dec *json.Decoder) error {
	var t task
	if err := dec.Decode(&t.taskMeta); err != nil {
		return err
	}
	t.bytes = len(t.Input) + len(t.Result)
	for i := range t.Steps {
		var s step
		if err := dec.Decode(&s); err != nil {
			return fmt.Errorf("step %d of %d: %w", i+1, t.Steps, err)
		}
		if s.Number != i+1 {
			return fmt.Errorf("step %d is where step %d belongs", s.Number, i+1)
		}
		d.shareBody(t.ID, &s)
		t.steps = append(t.steps, &s)
		t.bytes += s.size()
	}
	d.putTask(&t)
	return nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// Restore implements core.StateMachine. On error the old state is kept.
func (s *Store) Restore(r io.Reader) error {
	dec := json.NewDecoder(r)
	var in snapshotHeader
	if err := dec.Decode(&in); err != nil {
		return fmt.Errorf("read state snapshot: %w", err)
	}
	if in.Version != snapshotVersion && in.Version != oldSnapshotVersion {
		return fmt.Errorf("read state snapshot: unsupported version %d", in.Version)
	}
	d := newData()
	d.cluster = in.Cluster
	for _, n := range in.Nodes {
		d.nodes[n.ID] = n
	}
	for _, id := range in.Removed {
		d.removed[id] = struct{}{}
	}
	for _, c := range in.Copies {
		d.copies[c.ID] = c
	}
	for _, rule := range in.Rules {
		d.rules[rule.ID()] = rule
	}
	for _, t := range in.Tokens {
		d.tokens[t.Hash] = t
	}
	for i := range in.Records {
		var rec core.Record
		if err := dec.Decode(&rec); err != nil {
			return fmt.Errorf("read state snapshot: record %d of %d: %w", i+1, in.Records, err)
		}
		d.putRecord(rec)
	}
	for i := range in.Tasks {
		if err := d.decodeTask(dec); err != nil {
			return fmt.Errorf("read state snapshot: task %d of %d: %w", i+1, in.Tasks, err)
		}
	}
	d.tasksPurged = in.TasksPurged
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("read state snapshot: data after its end")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.d = d
	s.notifyLocked()
	return nil
}
