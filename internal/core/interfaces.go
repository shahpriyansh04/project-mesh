package core

import (
	"context"
	"io"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

// Consensus is the replicated log as the rest of the mesh sees it.
// Implemented by internal/raft.
type Consensus interface {
	// Propose commits cmd and returns the state machine's result. It may be
	// called on any node; a follower forwards it to the leader. The error wraps
	// ErrNoLeader when cmd was certainly not committed and ErrCommitUnknown
	// when it may have been. A forwarded command can be applied twice, so
	// commands must be idempotent.
	Propose(ctx context.Context, cmd []byte) ([]byte, error)
	// Barrier returns once the local state machine reflects everything
	// committed before the call. It fails without a majority.
	Barrier(ctx context.Context) error
	// Status returns the local view without blocking on the network.
	Status() RaftStatus

	// AddNonvoter, PromoteVoter and RemoveServer change the configuration one
	// server at a time. They are leader-only (ErrNotLeader), idempotent, and
	// return after the change commits.
	AddNonvoter(ctx context.Context, id NodeID, addr string) error
	PromoteVoter(ctx context.Context, id NodeID) error
	RemoveServer(ctx context.Context, id NodeID) error
	// TransferLeadership hands leadership to the most up-to-date other voter
	// and returns once this node has stepped down.
	TransferLeadership(ctx context.Context) error
}

// StateMachine is what the log is applied to. Implemented by internal/state.
// Apply, Snapshot and Restore are called from one goroutine, never concurrently.
type StateMachine interface {
	// Apply must be deterministic: no clocks, randomness or I/O.
	Apply(index uint64, cmd []byte) []byte
	// Snapshot captures the state cheaply; WriteTo on the result may run
	// concurrently with later Apply calls.
	Snapshot() io.WriterTo
	Restore(r io.Reader) error
}

// PeerConns returns shared client connections to other nodes, authenticated
// with mutual TLS. Implemented by internal/rpc.
type PeerConns interface {
	// Conn returns a connection to id. Callers must not close it.
	Conn(id NodeID) (grpc.ClientConnInterface, error)
}

// Membership is the gossip view of the cluster. It informs routing only and
// never changes Raft membership. Implemented by internal/membership.
type Membership interface {
	// Liveness returns Dead for a node gossip has never seen.
	Liveness(id NodeID) Liveness
	Members() []Member
	// PublishHealth announces the health of a copy registered to this node.
	PublishHealth(id CopyID, healthy bool)
	// Healthy returns the latest announced health; unknown copies are unhealthy.
	Healthy(id CopyID) bool
}

// DispatchRequest is one attempt to run a request on some copy of a service.
type DispatchRequest struct {
	Service string
	// Request is an outbound request. URL.Path and URL.RawQuery are relative
	// to the service; the scheme and host are ignored.
	Request *http.Request
	// Exclude lists copies that must not be chosen.
	Exclude []CopyID
	// StartBy is the wall-clock time after which the request must not be sent
	// any more: if no byte has been written by then, Dispatch gives up with
	// ErrNotSent. Zero means no limit.
	StartBy time.Time
}

// Dispatcher sends one request to one healthy copy on any node. It never
// retries. Implemented by internal/proxy.
type Dispatcher interface {
	// Dispatch returns the chosen copy even on error, unless none was chosen.
	// Errors wrap ErrNotSent when the service certainly did not see the
	// request (this includes ErrNoHealthyCopy and ErrUnknownService) and
	// context.DeadlineExceeded on a timeout. Any other error is ambiguous.
	// The caller closes the response body.
	Dispatch(ctx context.Context, req DispatchRequest) (*http.Response, CopyID, error)
}

// ProtectedRequest is a client request that carries an Idempotency-Key.
type ProtectedRequest struct {
	Service string
	Path    string // decoded, within the service, always starting with "/"
	Key     string
	Rule    *Rule // nil when no rule matches
}

// ProtectedResult describes how a protected request was answered, for the
// request log.
type ProtectedResult struct {
	Copy   CopyID // empty when nothing was dispatched
	Replay bool   // answered from the saved response
	State  RecordState
}

// Protector answers a keyed request, executing it at most once per verdict of
// the check hook. Implemented by internal/idempotency.
type Protector interface {
	// r is the client's original request: r.URL is the full mesh URL.
	ServeProtected(w http.ResponseWriter, r *http.Request, req ProtectedRequest) ProtectedResult
}
