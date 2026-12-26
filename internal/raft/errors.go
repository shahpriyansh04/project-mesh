package raft

import (
	"errors"
	"fmt"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Internal outcomes of a request to the event loop.
var (
	// errNotRun means a function was not handed to the event loop.
	errNotRun = errors.New("not started")
	// errStopped means the event loop has ended: Close was called or the
	// storage failed.
	errStopped = fmt.Errorf("raft is stopped: %w", errNotRun)
	// errBusy means the leader cannot take the request now but may later. It
	// certainly did nothing.
	errBusy = errors.New("raft leader is busy")
	// errInvalidMessage rejects an RPC that a correct peer would not send.
	errInvalidMessage = errors.New("invalid raft message")
)

// notCommitted reports whether err proves that a command never entered a log.
func notCommitted(err error) bool {
	return errors.Is(err, errNotRun) || errors.Is(err, errBusy) ||
		errors.Is(err, core.ErrNotLeader) || errors.Is(err, core.ErrNoLeader)
}
