// Package core holds the domain types and the interfaces that the mesh packages
// share. It contains no behavior beyond small helpers and imports no other
// package of this module, so every package can depend on it.
package core

import (
	"net"
	"net/http"
	"strconv"
	"time"
)

// NodeID identifies a mesh node for its whole life. A removed ID is never reused.
type NodeID string

// CopyID identifies one running copy of a service. Build it with NewCopyID.
type CopyID string

// NewCopyID derives the stable ID of the copy of service that listens on
// address:port and is registered by node.
func NewCopyID(node NodeID, service, address string, port int) CopyID {
	return CopyID(string(node) + "/" + service + "/" + net.JoinHostPort(address, strconv.Itoa(port)))
}

// Node is the replicated registry entry of a mesh node.
type Node struct {
	ID         NodeID    `json:"id"`
	Name       string    `json:"name"`
	PeerAddr   string    `json:"peer_addr"`   // host:port of the gRPC listener
	GossipAddr string    `json:"gossip_addr"` // host:port of the gossip listener
	Version    string    `json:"version"`
	JoinedAt   time.Time `json:"joined_at"`
	// Draining is set while the node is being removed: it takes no new requests.
	Draining bool `json:"draining"`
}

// ServiceCopy is one registered, already running copy of a service. Address is
// reachable from the owning node only; other nodes reach it through that node.
type ServiceCopy struct {
	ID         CopyID `json:"id"`
	Service    string `json:"service"`
	NodeID     NodeID `json:"node_id"`
	Address    string `json:"address"`
	Port       int    `json:"port"`
	HealthPath string `json:"health_path"`
	// Agent is set when the copy runs agent tasks.
	Agent AgentSpec `json:"agent,omitzero"`
}

// HostPort returns the dialable address of the copy as seen from its own node.
func (c ServiceCopy) HostPort() string {
	return net.JoinHostPort(c.Address, strconv.Itoa(c.Port))
}

// KeyPolicy says whether an endpoint demands an Idempotency-Key.
type KeyPolicy string

// Key policies. A request that carries a key is protected under either policy.
const (
	KeyOptional KeyPolicy = "optional"
	KeyRequired KeyPolicy = "required"
)

// ApprovalPolicy says whether a person must allow a step of an agent task.
type ApprovalPolicy string

// Approval policies. The policy does not apply to other clients.
const (
	ApprovalNone     ApprovalPolicy = ""
	ApprovalRequired ApprovalPolicy = "required"
)

// Hook is an HTTP call the mesh makes when an outcome is unknown. Target is
// either a mesh path ("/payments/status?key={key}") or an absolute URL whose
// host is listed in the config. "{key}" is replaced by the escaped key.
type Hook struct {
	Method string `json:"method"`
	Target string `json:"target"`
}

// Rule configures one endpoint. Path is a mesh path ("/payments/charge"); a
// trailing "/*" matches every path below it.
type Rule struct {
	Method         string    `json:"method"`
	Path           string    `json:"path"`
	IdempotencyKey KeyPolicy `json:"idempotency_key"`
	Check          *Hook     `json:"check,omitempty"`
	Notify         *Hook     `json:"notify,omitempty"`
	// TimeoutMS replaces the proxy's request timeout; 0 keeps it.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
	// Repeatable promises that running a request twice does no harm. A request
	// with an unknown outcome may then run again without a hook.
	Repeatable bool           `json:"repeatable,omitempty"`
	Approval   ApprovalPolicy `json:"approval,omitempty"`
}

// RecordKey identifies an idempotency record.
type RecordKey struct {
	Service string `json:"service"`
	Method  string `json:"method"`
	Path    string `json:"path"` // path within the service, without the query
	Key     string `json:"key"`
}

// RecordState is the state of an idempotency record.
type RecordState string

// Record states.
const (
	RecordInProgress RecordState = "in_progress"
	RecordCompleted  RecordState = "completed"
	RecordUnknown    RecordState = "unknown"
)

// HookPhase tracks what remains to be done for an unknown record.
type HookPhase string

// Hook phases, in the order they are passed through.
const (
	HookPending  HookPhase = "pending"  // the check hook has not reached a verdict
	HookNotify   HookPhase = "notify"   // checks are exhausted, notify is still owed
	HookFinished HookPhase = "finished" // nothing left to call automatically
)

// SavedResponse is a response kept for repeats.
type SavedResponse struct {
	StatusCode int         `json:"status_code"`
	Header     http.Header `json:"header,omitempty"`
	Body       []byte      `json:"body,omitempty"`
	// BodyOmitted is set when the body was over the size limit and not saved.
	BodyOmitted bool `json:"body_omitted,omitempty"`
}

// Record is a replicated idempotency record. Records are immutable values: the
// state machine replaces a record, it never edits one in place.
type Record struct {
	Key         RecordKey   `json:"key"`
	State       RecordState `json:"state"`
	Fingerprint string      `json:"fingerprint"` // hex SHA-256 of the body, plus the query
	// AttemptID identifies the execution that currently owns the record.
	AttemptID string `json:"attempt_id"`
	// OwnerNode and OwnerSession name the process running the attempt. A
	// session changes on every start, so a restarted owner is detectable.
	OwnerNode    NodeID         `json:"owner_node"`
	OwnerSession string         `json:"owner_session"`
	// TimeoutMS is the time limit of the attempt.
	TimeoutMS int64          `json:"timeout_ms,omitempty"`
	Response     *SavedResponse `json:"response,omitempty"`
	// RetryAllowed is set on an unknown record after a "not done" verdict. The
	// next request with this key and fingerprint becomes a new attempt.
	RetryAllowed bool      `json:"retry_allowed,omitempty"`
	HookPhase    HookPhase `json:"hook_phase,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// Liveness is the gossip view of a node.
type Liveness string

// Liveness values.
const (
	Alive     Liveness = "alive"
	Suspected Liveness = "suspected"
	Dead      Liveness = "dead"
)

// Member is a node as gossip sees it.
type Member struct {
	ID       NodeID    `json:"id"`
	Liveness Liveness  `json:"liveness"`
	Since    time.Time `json:"since"`
	// Session is the owner's current process session, see Record.OwnerSession.
	Session string `json:"session"`
}

// RaftRole is a node's role in consensus.
type RaftRole string

// Raft roles.
const (
	RoleLeader    RaftRole = "leader"
	RoleFollower  RaftRole = "follower"
	RoleCandidate RaftRole = "candidate"
	RoleNonvoter  RaftRole = "nonvoter"
)

// RaftServer is one entry of the Raft configuration.
type RaftServer struct {
	ID    NodeID `json:"id"`
	Addr  string `json:"addr"`
	Voter bool   `json:"voter"`
}

// RaftStatus is a snapshot of the local consensus state.
type RaftStatus struct {
	ID           NodeID       `json:"id"`
	Role         RaftRole     `json:"role"`
	Term         uint64       `json:"term"`
	LeaderID     NodeID       `json:"leader_id"` // empty when unknown
	CommitIndex  uint64       `json:"commit_index"`
	AppliedIndex uint64       `json:"applied_index"`
	LastIndex    uint64       `json:"last_index"`
	SnapshotIdx  uint64       `json:"snapshot_index"`
	Servers      []RaftServer `json:"servers"`
	// MatchIndex is filled on the leader only.
	MatchIndex map[NodeID]uint64 `json:"match_index,omitempty"`
}
