package state

import (
	"fmt"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// maxSavedBytes limits the saved response bodies of the whole cluster. Every
// node holds them in memory. It is part of the state machine: changing it
// between versions makes replicas differ.
const maxSavedBytes = 256 << 20

func (d *data) putRecord(r core.Record) {
	d.records[r.Key] = &r
	if r.State != core.RecordCompleted {
		d.open[r.Key] = struct{}{}
		return
	}
	delete(d.open, r.Key)
	if r.Response == nil || len(r.Response.Body) == 0 {
		return
	}
	d.bodies = append(d.bodies, &r)
	d.bodyBytes += len(r.Response.Body)
	for d.bodyBytes > maxSavedBytes {
		d.dropOldestBody()
	}
}

func (d *data) dropOldestBody() {
	r := *d.bodies[0]
	d.bodies[0] = nil // the array outlives the slice
	d.bodies = d.bodies[1:]
	d.bodyBytes -= len(r.Response.Body)
	resp := *r.Response
	resp.Body, resp.BodyOmitted = nil, true
	r.Response = &resp
	d.records[r.Key] = &r
}

func asUnknown(r core.Record, reason string, now time.Time) core.Record {
	r.State, r.HookPhase = core.RecordUnknown, core.HookPending
	r.Reason, r.UpdatedAt = reason, now
	r.RetryAllowed = false
	return r
}

// attempt returns the record if attemptID still owns it.
func (d *data) attempt(key core.RecordKey, attemptID string) (core.Record, error) {
	r, ok := d.records[key]
	if !ok {
		return core.Record{}, fmt.Errorf("%w: idempotency record", core.ErrNotFound)
	}
	if r.AttemptID != attemptID {
		return core.Record{}, fmt.Errorf("%w: another attempt owns the idempotency record", core.ErrConflict)
	}
	return *r, nil
}

// BeginOutcome tells the caller of Begin what to do.
type BeginOutcome string

// Begin outcomes.
const (
	// BeginAcquired: the caller owns the attempt and must execute the request.
	BeginAcquired BeginOutcome = "acquired"
	// BeginInProgress: another attempt is running.
	BeginInProgress BeginOutcome = "in_progress"
	// BeginCompleted: the saved response is in the record.
	BeginCompleted BeginOutcome = "completed"
	// BeginUnknown: an earlier attempt ended without a known outcome.
	BeginUnknown BeginOutcome = "unknown"
	// BeginMismatch: the key was used with a different body or query.
	BeginMismatch BeginOutcome = "mismatch"
)

// BeginResult is the committed answer to Begin.
type BeginResult struct {
	Outcome BeginOutcome `json:"outcome"`
	Record  core.Record  `json:"record"`
}

type beginRecord struct {
	Key          core.RecordKey `json:"key"`
	Fingerprint  string         `json:"fingerprint"`
	AttemptID    string         `json:"attempt_id"`
	OwnerNode    core.NodeID    `json:"owner_node"`
	OwnerSession string         `json:"owner_session"`
	TimeoutMS    int64          `json:"timeout_ms,omitempty"`
	Now          time.Time      `json:"now"`
}

func (beginRecord) op() string { return "begin_record" }

func (c beginRecord) apply(d *data) (any, error) {
	if c.Key.Key == "" || c.AttemptID == "" {
		return nil, fmt.Errorf("%w: record needs a key and an attempt ID", core.ErrInvalid)
	}
	if old, ok := d.records[c.Key]; ok {
		switch {
		case old.Fingerprint != c.Fingerprint:
			return BeginResult{BeginMismatch, *old}, nil
		case old.State == core.RecordCompleted:
			return BeginResult{BeginCompleted, *old}, nil
		case old.State == core.RecordInProgress && old.AttemptID == c.AttemptID:
			return BeginResult{BeginAcquired, *old}, nil // repeated proposal
		case old.State == core.RecordInProgress:
			return BeginResult{BeginInProgress, *old}, nil
		case !old.RetryAllowed || old.AttemptID == c.AttemptID:
			return BeginResult{BeginUnknown, *old}, nil
		}
	}
	r := core.Record{
		Key: c.Key, State: core.RecordInProgress, Fingerprint: c.Fingerprint,
		AttemptID: c.AttemptID, OwnerNode: c.OwnerNode, OwnerSession: c.OwnerSession,
		TimeoutMS: c.TimeoutMS, CreatedAt: c.Now, UpdatedAt: c.Now,
	}
	d.putRecord(r)
	return BeginResult{BeginAcquired, r}, nil
}

type completeRecord struct {
	Key       core.RecordKey     `json:"key"`
	AttemptID string             `json:"attempt_id"`
	Response  core.SavedResponse `json:"response"`
	Now       time.Time          `json:"now"`
}

func (completeRecord) op() string { return "complete_record" }

// apply accepts a late result for an unknown record too: the attempt still
// owns the record, so its answer is the true outcome.
func (c completeRecord) apply(d *data) (any, error) {
	r, err := d.attempt(c.Key, c.AttemptID)
	if err != nil {
		return nil, err
	}
	if r.State == core.RecordCompleted {
		return nil, nil
	}
	d.putRecord(completed(r, c.Response, c.Now))
	return nil, nil
}

func completed(r core.Record, resp core.SavedResponse, now time.Time) core.Record {
	r.State, r.Response, r.UpdatedAt = core.RecordCompleted, &resp, now
	r.RetryAllowed, r.HookPhase, r.Reason = false, "", ""
	return r
}

type markUnknown struct {
	Key       core.RecordKey `json:"key"`
	AttemptID string         `json:"attempt_id"`
	Reason    string         `json:"reason"`
	Now       time.Time      `json:"now"`
}

func (markUnknown) op() string { return "mark_unknown" }

func (c markUnknown) apply(d *data) (any, error) {
	r, err := d.attempt(c.Key, c.AttemptID)
	if err != nil {
		return nil, err
	}
	if r.State == core.RecordInProgress {
		d.putRecord(asUnknown(r, c.Reason, c.Now))
	}
	return nil, nil
}

type abortRecord struct {
	Key       core.RecordKey `json:"key"`
	AttemptID string         `json:"attempt_id"`
}

func (abortRecord) op() string { return "abort_record" }

// apply forgets the record. A retry can be forgotten as well: whatever allowed
// it allows the next request to run too. The earlier attempt may still be
// running if the endpoint is repeatable. What it reports later changes nothing,
// because attempt finds no record or that of another attempt.
func (c abortRecord) apply(d *data) (any, error) {
	r, ok := d.records[c.Key]
	if !ok {
		return nil, nil
	}
	if r.AttemptID != c.AttemptID || r.State != core.RecordInProgress {
		return nil, fmt.Errorf("%w: the attempt no longer owns the record", core.ErrConflict)
	}
	delete(d.records, c.Key)
	delete(d.open, c.Key)
	return nil, nil
}

type resolveRecord struct {
	Key       core.RecordKey `json:"key"`
	AttemptID string         `json:"attempt_id"`
	// Response is set for "completed" and nil for "not done".
	Response *core.SavedResponse `json:"response,omitempty"`
	Now      time.Time           `json:"now"`
}

func (resolveRecord) op() string { return "resolve_record" }

func (c resolveRecord) apply(d *data) (any, error) {
	r, err := d.attempt(c.Key, c.AttemptID)
	if err != nil {
		return nil, err
	}
	if r.State != core.RecordUnknown {
		return nil, fmt.Errorf("%w: the record is %s, not unknown", core.ErrConflict, r.State)
	}
	if c.Response != nil {
		d.putRecord(completed(r, *c.Response, c.Now))
		return nil, nil
	}
	r.RetryAllowed, r.HookPhase, r.UpdatedAt = true, core.HookFinished, c.Now
	d.putRecord(r)
	return nil, nil
}

type setHookPhase struct {
	Key       core.RecordKey `json:"key"`
	AttemptID string         `json:"attempt_id"`
	Phase     core.HookPhase `json:"phase"`
	Now       time.Time      `json:"now"`
}

// phaseAfter reports whether a comes after b in the order of the hook phases.
func phaseAfter(a, b core.HookPhase) bool {
	order := []core.HookPhase{core.HookPending, core.HookNotify, core.HookFinished}
	return slices.Index(order, a) > slices.Index(order, b)
}

func (setHookPhase) op() string { return "set_hook_phase" }

func (c setHookPhase) apply(d *data) (any, error) {
	r, err := d.attempt(c.Key, c.AttemptID)
	if err != nil {
		return nil, err
	}
	if r.State != core.RecordUnknown || r.RetryAllowed {
		return nil, fmt.Errorf("%w: the outcome is already settled", core.ErrConflict)
	}
	if !phaseAfter(c.Phase, r.HookPhase) {
		return nil, nil // a delayed duplicate must not make a hook run again
	}
	r.HookPhase, r.UpdatedAt = c.Phase, c.Now
	d.putRecord(r)
	return nil, nil
}

type purgeCompleted struct {
	Before time.Time `json:"before"`
}

func (purgeCompleted) op() string { return "purge_completed" }

// apply returns the number of purged records. Open records and those of steps
// are kept: dropping one could let a request run twice.
func (c purgeCompleted) apply(d *data) (any, error) {
	n := 0
	for key, r := range d.records {
		if r.State == core.RecordCompleted && r.UpdatedAt.Before(c.Before) && !d.ofTask(key) {
			delete(d.records, key)
			n++
		}
	}
	if n > 0 {
		d.forgetBodies()
	}
	return n, nil
}

// forgetBodies drops the bodies of records that are gone.
func (d *data) forgetBodies() {
	d.bodies = slices.DeleteFunc(d.bodies, func(r *core.Record) bool {
		if d.records[r.Key] == r {
			return false
		}
		d.bodyBytes -= len(r.Response.Body)
		return true
	})
}
