// Package history records keyed requests and checks with Porcupine that the
// answers are linearizable: that all clients saw one record per key that moved
// through the states of the PRD, and that no request ran a second time unless a
// "not done" verdict allowed it.
package history

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// Kind classifies what a client learned from one request.
type Kind string

// Kinds of answers.
const (
	// Executed: a response of the service, not a saved one.
	Executed Kind = "executed"
	// Replayed: the saved response.
	Replayed Kind = "replayed"
	// InProgress and OutcomeUnknown: 409 for an unsettled first request.
	InProgress     Kind = "in_progress"
	OutcomeUnknown Kind = "outcome_unknown"
	// KeyReused: 422 for another request body.
	KeyReused Kind = "key_reused"
	// Ambiguous: 502 or 504, the request was sent and its outcome is not known.
	Ambiguous Kind = "ambiguous"
	// Unavailable: 503, nothing was sent. The record may exist until the node
	// has withdrawn it.
	Unavailable Kind = "unavailable"
	// Refused: rejected before a record was involved.
	Refused Kind = "refused"
	// Lost: the client got no answer. Anything may have happened, even later.
	Lost Kind = "lost"
	// Unexpected: an answer the documentation does not allow for a keyed request.
	Unexpected Kind = "unexpected"
)

// Result identifies a response of the service.
type Result struct {
	Status      int
	ExecutionID string // empty if the body was not saved
}

func (r Result) matches(o Result) bool {
	return r.Status == o.Status && (r.ExecutionID == "" || o.ExecutionID == "" || r.ExecutionID == o.ExecutionID)
}

// Op is one keyed request as its client saw it.
type Op struct {
	Client      int
	Node        string
	Key         string
	Fingerprint string // anything that differs between request bodies
	Kind        Kind
	Result      Result // for Executed and Replayed
	Code        string // Mesh-Error, for messages
	Call        time.Duration
	Return      time.Duration
}

// String describes the operation in failure messages.
func (o Op) String() string {
	return fmt.Sprintf("%9.3fs-%9.3fs client %d via %s: body %s -> %s %+v %s",
		o.Call.Seconds(), o.Return.Seconds(), o.Client, o.Node, o.Fingerprint, o.Kind, o.Result, o.Code)
}

// Classify maps the outcome of a keyed request to a kind and a result.
func Classify(resp harness.Response, err error) (Kind, Result) {
	if err != nil {
		return Lost, Result{}
	}
	result := Result{Status: resp.Status, ExecutionID: resp.Reply().ExecutionID}
	code := resp.MeshError()
	switch {
	case resp.Replayed():
		return Replayed, result
	case code == "":
		return Executed, result
	case resp.Status == 409 && code == "in_progress":
		return InProgress, Result{}
	case resp.Status == 409 && code == "outcome_unknown":
		return OutcomeUnknown, Result{}
	case resp.Status == 422 && code == "key_reused":
		return KeyReused, Result{}
	case resp.Status == 502, resp.Status == 504:
		return Ambiguous, Result{}
	case resp.Status == 503:
		return Unavailable, Result{}
	case resp.Status == 400, resp.Status == 404, resp.Status == 413:
		return Refused, Result{}
	}
	return Unexpected, Result{}
}

// Recorder collects operations from concurrent clients.
type Recorder struct {
	start time.Time
	mu    sync.Mutex
	ops   []Op
}

// NewRecorder returns an empty recorder. Now is measured from this moment.
func NewRecorder() *Recorder { return &Recorder{start: time.Now()} }

// Now returns the monotonic time to use as Call or Return.
func (r *Recorder) Now() time.Duration { return time.Since(r.start) }

// Add stores one operation.
func (r *Recorder) Add(op Op) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, op)
}

// Ops returns the operations in the order of their calls.
func (r *Recorder) Ops() []Op {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.SortedFunc(slices.Values(r.ops), func(a, b Op) int { return cmp.Compare(a.Call, b.Call) })
}

// phase is the client-visible part of a record's life.
type phase int

const (
	empty phase = iota // no record
	open               // in progress or unknown
	done               // completed
)

// state is one possible state of a record. An executing request takes effect
// at the point where its in-progress record is committed. The later steps
// (saved, unknown, settled by a hook) are not visible to any client as such, so
// the model does not guess them: "open" covers in progress and unknown, and a
// replay reveals that the record was completed in the meantime.
type state struct {
	phase       phase
	fingerprint string
	// result is what the current attempt answered, if some client saw it.
	result      Result
	resultKnown bool
	// unsent: the attempt sent nothing, so its record may vanish at any time.
	unsent bool
	// retries counts the new attempts that needed a "not done" verdict.
	retries int
}

type input struct {
	key         string
	fingerprint string
	notDone     int // "not done" verdicts the service gave for this key
}

type output struct {
	kind   Kind
	result Result
}

// begin returns the state in which a new attempt runs, if one may start.
func begin(s state, in input) (state, bool) {
	next := state{phase: open, fingerprint: in.fingerprint, retries: s.retries}
	switch {
	case s.phase == empty, s.phase == open && s.unsent:
		return next, true
	case s.phase == open && !s.resultKnown && s.fingerprint == in.fingerprint && s.retries < in.notDone:
		next.retries++
		return next, true
	}
	return state{}, false
}

func step(s state, in input, out output) []state {
	next, canBegin := begin(s, in)
	same := s.phase != empty && s.fingerprint == in.fingerprint
	switch out.kind {
	case Executed:
		next.result, next.resultKnown = out.result, true
		return only(next, canBegin)
	case Ambiguous:
		return only(next, canBegin)
	case Replayed:
		legal := same && !s.unsent && (!s.resultKnown || s.result.matches(out.result))
		return only(state{
			phase: done, fingerprint: s.fingerprint, result: out.result, resultKnown: true, retries: s.retries,
		}, legal)
	case InProgress, OutcomeUnknown:
		return only(s, same && s.phase == open)
	case KeyReused:
		return only(s, s.phase != empty && !same)
	case Refused:
		return []state{s}
	case Unavailable:
		if !canBegin {
			return []state{s}
		}
		next.unsent = true
		return []state{s, next}
	case Lost:
		if !canBegin {
			return []state{s}
		}
		unsent := next
		unsent.unsent = true
		return []state{s, next, unsent}
	default:
		return nil
	}
}

func only(s state, legal bool) []state {
	if !legal {
		return nil
	}
	return []state{s}
}

func model() porcupine.Model {
	m := porcupine.NondeterministicModel{
		Init: func() []any { return []any{state{}} },
		Step: func(s, in, out any) []any {
			var next []any
			for _, n := range step(s.(state), in.(input), out.(output)) {
				next = append(next, n)
			}
			return next
		},
		DescribeOperation: func(in, out any) string {
			i, o := in.(input), out.(output)
			return fmt.Sprintf("body %s -> %s %+v", i.fingerprint, o.kind, o.result)
		},
	}
	return m.ToModel()
}

// Report is the result of a check.
type Report struct {
	Keys    int
	Illegal []string // keys whose history no correct mesh can produce
	Unknown []string // keys that could not be decided in time
}

// OK reports whether every key was proven correct.
func (r Report) OK() bool { return len(r.Illegal)+len(r.Unknown) == 0 }

// Check verifies each key on its own, which is enough because records do not
// influence each other. notDone holds the number of "not done" verdicts the
// service gave per key. timeout applies per key.
func Check(ops []Op, notDone map[string]int, timeout time.Duration) Report {
	byKey := map[string][]porcupine.Operation{}
	for _, op := range ops {
		end := op.Return.Nanoseconds()
		// The record of these requests can still change after the answer: a
		// command whose commit was not confirmed may be committed later.
		if op.Kind == Unavailable || op.Kind == Lost {
			end = math.MaxInt64
		}
		byKey[op.Key] = append(byKey[op.Key], porcupine.Operation{
			ClientId: op.Client,
			Input:    input{key: op.Key, fingerprint: op.Fingerprint, notDone: notDone[op.Key]},
			Output:   output{kind: op.Kind, result: op.Result},
			Call:     op.Call.Nanoseconds(), Return: end,
		})
	}
	report := Report{Keys: len(byKey)}
	m := model()
	for key, ops := range byKey {
		switch porcupine.CheckOperationsTimeout(m, ops, timeout) {
		case porcupine.Illegal:
			report.Illegal = append(report.Illegal, key)
		case porcupine.Unknown:
			report.Unknown = append(report.Unknown, key)
		case porcupine.Ok:
		}
	}
	slices.Sort(report.Illegal)
	slices.Sort(report.Unknown)
	return report
}
