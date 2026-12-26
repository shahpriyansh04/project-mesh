package raft

import (
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// maxApplyEntries bounds one task of the applier, so that results and the
// applied index are reported in between.
const maxApplyEntries = 256

// outcome is the end of a proposal or configuration change.
type outcome struct {
	result []byte
	err    error
}

// runApplier is the only goroutine that calls the state machine after New. The
// event loop gives it one task at a time.
func (r *Raft) runApplier() {
	for task := range r.applyTasks {
		task()
	}
}

// feedApplier gives the applier its next task if it is idle. Only entries up to
// the commit index are ever handed over.
func (r *Raft) feedApplier() {
	if r.applierBusy || r.fatal != nil {
		return
	}
	switch {
	case r.restorePending:
		r.startRestore()
	case r.wantsSnapshot():
		r.startSnapshot()
	case r.handed < r.commit:
		r.startApply()
	}
}

func (r *Raft) startApply() {
	limit := min(r.commit-r.handed, maxApplyEntries)
	entries := r.log.from(r.handed+1, int(limit), maxBatchBytes)
	waiters := make([][]chan<- outcome, len(entries))
	for i, entry := range entries {
		waiters[i] = r.waiters[entry.GetIndex()]
		delete(r.waiters, entry.GetIndex())
		r.appliedByteCount += len(entry.GetData())
	}
	r.handed += uint64(len(entries))
	index := r.handed
	r.applierBusy = true
	r.applyTasks <- func() {
		results := make([][]byte, len(entries))
		for i, entry := range entries {
			if entry.GetType() == meshv1.EntryType_ENTRY_TYPE_COMMAND {
				results[i] = r.opts.StateMachine.Apply(entry.GetIndex(), entry.GetData())
			}
		}
		r.post(func() {
			r.applierBusy = false
			r.applied = index
			for i, chs := range waiters {
				for _, ch := range chs {
					answer(r, ch, outcome{result: results[i]})
				}
			}
		})
	}
}

// startRestore replaces the state machine's state with an installed snapshot.
func (r *Raft) startRestore() {
	id, meta := r.snapshotID, r.snapshot
	r.store.pin(id)
	r.restorePending = false
	r.applierBusy = true
	r.applyTasks <- func() {
		err := r.restoreStateMachine(id, meta)
		r.post(func() {
			r.applierBusy = false
			r.releaseSnapshot(id)
			if err != nil {
				_ = r.fail(err) // The loop ends on r.fatal.
				return
			}
			r.applied = meta.GetLastIncludedIndex()
		})
	}
}

// failWaiters tells the callers waiting for index from or later that the
// outcome is unknown. Even a truncated entry can still be committed: another
// node may have it and become leader.
func (r *Raft) failWaiters(from uint64) {
	for index, chs := range r.waiters {
		if index < from {
			continue
		}
		for _, ch := range chs {
			answer(r, ch, outcome{err: core.ErrCommitUnknown})
		}
		delete(r.waiters, index)
	}
}
