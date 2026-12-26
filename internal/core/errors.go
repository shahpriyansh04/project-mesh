package core

import "errors"

// Errors shared across packages. Wrap them with %w and test with errors.Is.
var (
	// ErrNoLeader means a command was certainly not committed: no leader or
	// no majority was reachable before it entered any log.
	ErrNoLeader = errors.New("no raft leader available")
	// ErrNotLeader means a leader-only call reached another node.
	ErrNotLeader = errors.New("not the raft leader")
	// ErrCommitUnknown means a command may or may not be committed, now or later.
	ErrCommitUnknown = errors.New("raft commit outcome unknown")
	// ErrNoHealthyCopy means no copy of the service can take the request.
	ErrNoHealthyCopy = errors.New("no healthy copy of the service")
	// ErrUnknownService means the service name is not registered.
	ErrUnknownService = errors.New("service is not registered")
	// ErrNotSent marks a failure that happened before any byte of the request
	// reached the service, so the service certainly did not run it.
	ErrNotSent = errors.New("request was not sent to the service")
	// ErrDraining means the node is leaving and takes no new requests.
	ErrDraining = errors.New("node is draining")
	// ErrNodeUnknown means no such node is registered.
	ErrNodeUnknown = errors.New("node is not registered")
	// ErrWouldBreakMajority blocks a removal that would lose the majority.
	ErrWouldBreakMajority = errors.New("removal would break the voting majority")
	// ErrInvalid means the caller's input is wrong.
	ErrInvalid = errors.New("invalid input")
	// ErrNotFound means the named object does not exist.
	ErrNotFound = errors.New("not found")
	// ErrConflict means the object's current state does not allow the change.
	ErrConflict = errors.New("conflicts with the current state")
)
