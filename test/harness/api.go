package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// API is a client of one node's control API.
type API struct {
	base string
	http *http.Client
}

// NewAPI returns a client for the control API at host:port.
func NewAPI(addr string) *API {
	// Removal may drain for 30 s, so the client waits longer than that.
	return &API{base: "http://" + addr, http: newHTTPClient(70 * time.Second)}
}

// APIError is an error reply of the control API.
type APIError struct {
	Status  int
	Code    string
	Message string
}

// Error implements error.
func (e *APIError) Error() string {
	return fmt.Sprintf("control API: %d %s: %s", e.Status, e.Code, e.Message)
}

// AsAPIError returns the control API error in err, or nil.
func AsAPIError(err error) *APIError {
	var e *APIError
	if errors.As(err, &e) {
		return e
	}
	return nil
}

// Status is the reply of GET /api/v1/status.
type Status struct {
	NodeID        core.NodeID   `json:"node_id"`
	Name          string        `json:"name"`
	Version       string        `json:"version"`
	ClusterID     string        `json:"cluster_id"`
	Role          core.RaftRole `json:"role"`
	Term          uint64        `json:"term"`
	LeaderID      core.NodeID   `json:"leader_id"`
	HasLeader     bool          `json:"has_leader"`
	CommitIndex   uint64        `json:"commit_index"`
	AppliedIndex  uint64        `json:"applied_index"`
	LastIndex     uint64        `json:"last_index"`
	SnapshotIndex uint64        `json:"snapshot_index"`
	Voters        int           `json:"voters"`
	TargetVoters  int           `json:"target_voters"`
	FaultsEnabled bool          `json:"faults_enabled"`
}

// NodeInfo is one entry of GET /api/v1/nodes.
type NodeInfo struct {
	core.Node
	Liveness core.Liveness `json:"liveness"`
	Since    time.Time     `json:"since"`
	RaftRole string        `json:"raft_role"`
	Self     bool          `json:"self"`
}

// CopyInfo is one copy in GET /api/v1/services.
type CopyInfo struct {
	core.ServiceCopy
	NodeName string `json:"node_name"`
	Healthy  bool   `json:"healthy"`
	Routable bool   `json:"routable"`
}

// ServiceInfo is one entry of GET /api/v1/services.
type ServiceInfo struct {
	Name   string     `json:"name"`
	Copies []CopyInfo `json:"copies"`
}

// JoinToken is the reply of POST /api/v1/join-tokens.
type JoinToken struct {
	Token     string            `json:"token"`
	ExpiresAt time.Time         `json:"expires_at"`
	Server    string            `json:"server"`
	Commands  map[string]string `json:"commands"`
}

// RemovalCheck is the reply of GET /api/v1/nodes/{id}/removal-check.
type RemovalCheck struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason"`
}

// OpenRecord is an unsettled record in GET /api/v1/idempotency.
type OpenRecord struct {
	Service      string           `json:"service"`
	Method       string           `json:"method"`
	Path         string           `json:"path"`
	Key          string           `json:"key"`
	State        core.RecordState `json:"state"`
	AttemptID    string           `json:"attempt_id"`
	OwnerNode    core.NodeID      `json:"owner_node"`
	Reason       string           `json:"reason"`
	HookPhase    core.HookPhase   `json:"hook_phase"`
	RetryAllowed bool             `json:"retry_allowed"`
}

// Idempotency is the reply of GET /api/v1/idempotency.
type Idempotency struct {
	Counts map[core.RecordState]int `json:"counts"`
	Open   []OpenRecord             `json:"open"`
}

// Finding is one difference the endpoint check reports.
type Finding struct {
	Step   int    `json:"step"`
	Path   string `json:"path"`
	Detail string `json:"detail"`
}

// EndpointReport is the reply of POST /api/v1/endpoint-checks.
type EndpointReport struct {
	Consistent bool      `json:"consistent"`
	Findings   []Finding `json:"findings"`
}

// Do sends one control request. in is encoded as JSON unless it is nil; out
// receives the JSON reply unless it is nil.
func (a *API) Do(ctx context.Context, method, path string, in, out any) error {
	raw, err := a.Raw(ctx, method, path, in, nil)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s %s: decode %q: %w", method, path, truncate(raw), err)
	}
	return nil
}

// Raw is Do with extra headers and an undecoded reply.
func (a *API) Raw(ctx context.Context, method, path string, in any, header http.Header) ([]byte, error) {
	raw, _, err := a.send(ctx, method, path, in, header)
	return raw, err
}

// send returns the undecoded reply and its status.
func (a *API) send(ctx context.Context, method, path string, in any, header http.Header) ([]byte, int, error) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return nil, 0, fmt.Errorf("encode control request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, body)
	if err != nil {
		return nil, 0, fmt.Errorf("build control request: %w", err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for name, values := range header {
		if name == "Host" {
			req.Host = values[0]
			continue
		}
		req.Header[name] = values
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("control API: %w", err)
	}
	defer func() { _ = resp.Body.Close() }() // read completely or failed already
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, fmt.Errorf("%s %s: read reply: %w", method, path, err)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		if json.Unmarshal(raw, &e) != nil {
			e.Error.Message = truncate(raw)
		}
		return nil, 0, fmt.Errorf("%s %s: %w", method, path,
			&APIError{Status: resp.StatusCode, Code: e.Error.Code, Message: e.Error.Message})
	}
	return raw, resp.StatusCode, nil
}

func truncate(b []byte) string { return string(b[:min(len(b), 300)]) }

func get[T any](ctx context.Context, a *API, path string) (T, error) {
	var out T
	err := a.Do(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

// Status returns the node's view of itself and of consensus.
func (a *API) Status(ctx context.Context) (Status, error) {
	return get[Status](ctx, a, "/api/v1/status")
}

// Nodes returns the registered nodes.
func (a *API) Nodes(ctx context.Context) ([]NodeInfo, error) {
	out, err := get[struct{ Nodes []NodeInfo }](ctx, a, "/api/v1/nodes")
	return out.Nodes, err
}

// Services returns the registered services.
func (a *API) Services(ctx context.Context) ([]ServiceInfo, error) {
	out, err := get[struct{ Services []ServiceInfo }](ctx, a, "/api/v1/services")
	return out.Services, err
}

// Rules returns the endpoint rules.
func (a *API) Rules(ctx context.Context) ([]core.Rule, error) {
	out, err := get[struct{ Rules []core.Rule }](ctx, a, "/api/v1/rules")
	return out.Rules, err
}

// RegisterCopy registers a running copy of a service on node.
func (a *API) RegisterCopy(ctx context.Context, node core.NodeID, service string, port int) (CopyInfo, error) {
	var out CopyInfo
	err := a.Do(ctx, http.MethodPost, "/api/v1/services", map[string]any{
		"service": service, "node_id": node, "address": "127.0.0.1", "port": port, "health_path": "/health",
	}, &out)
	return out, err
}

// DeleteCopy unregisters a copy.
func (a *API) DeleteCopy(ctx context.Context, id core.CopyID) error {
	return a.Do(ctx, http.MethodDelete, "/api/v1/copies?id="+url.QueryEscape(string(id)), nil, nil)
}

// PutRule adds or replaces a rule.
func (a *API) PutRule(ctx context.Context, r core.Rule) error {
	return a.Do(ctx, http.MethodPut, "/api/v1/rules", r, nil)
}

// DeleteRule removes a rule by its "METHOD /path" ID.
func (a *API) DeleteRule(ctx context.Context, id string) error {
	return a.Do(ctx, http.MethodDelete, "/api/v1/rules?id="+url.QueryEscape(id), nil, nil)
}

// CreateJoinToken returns a new single-use token.
func (a *API) CreateJoinToken(ctx context.Context) (JoinToken, error) {
	var out JoinToken
	err := a.Do(ctx, http.MethodPost, "/api/v1/join-tokens", struct{}{}, &out)
	return out, err
}

// CheckRemoval asks whether a node may be removed.
func (a *API) CheckRemoval(ctx context.Context, id core.NodeID) (RemovalCheck, error) {
	return get[RemovalCheck](ctx, a, "/api/v1/nodes/"+url.PathEscape(string(id))+"/removal-check")
}

// RemoveNode drains and removes a node.
func (a *API) RemoveNode(ctx context.Context, id core.NodeID) error {
	return a.Do(ctx, http.MethodDelete, "/api/v1/nodes/"+url.PathEscape(string(id)), nil, nil)
}

// ConfigYAML returns the node's config file with secrets masked.
func (a *API) ConfigYAML(ctx context.Context) ([]byte, error) {
	return a.Raw(ctx, http.MethodGet, "/api/v1/config", nil, nil)
}

// MeshRequests returns the recent requests of all nodes, as this node gathers them.
func (a *API) MeshRequests(ctx context.Context) (requestlog.Log, error) {
	return get[requestlog.Log](ctx, a, "/api/v1/mesh-requests")
}

// Requests returns the recent requests seen by the node, newest first.
func (a *API) Requests(ctx context.Context, limit int) ([]events.Event, error) {
	out, err := get[struct{ Events []events.Event }](ctx, a, "/api/v1/requests?limit="+strconv.Itoa(limit))
	return out.Events, err
}

// Events returns recent events of one type.
func (a *API) Events(ctx context.Context, t events.Type, limit int) ([]events.Event, error) {
	out, err := get[struct{ Events []events.Event }](ctx, a,
		"/api/v1/events?type="+string(t)+"&limit="+strconv.Itoa(limit))
	return out.Events, err
}

// Traffic returns the request counts of the whole mesh over the last 10 or 60
// seconds, as this node gathers them.
func (a *API) Traffic(ctx context.Context, window int) (traffic.Summary, error) {
	return get[traffic.Summary](ctx, a, "/api/v1/traffic?window="+strconv.Itoa(window))
}

// Idempotency returns the record counts and the unsettled records.
func (a *API) Idempotency(ctx context.Context) (Idempotency, error) {
	return get[Idempotency](ctx, a, "/api/v1/idempotency")
}

// ResolveCompleted settles an unknown record as completed with body.
func (a *API) ResolveCompleted(ctx context.Context, attempt string, status int, body json.RawMessage) error {
	return a.Do(ctx, http.MethodPost, "/api/v1/idempotency/resolve", map[string]any{
		"attempt_id": attempt, "outcome": "completed",
		"response": map[string]any{"status_code": status, "content_type": "application/json", "body": body},
	}, nil)
}

// ResolveNotDone settles an unknown record as not done.
func (a *API) ResolveNotDone(ctx context.Context, attempt string) error {
	return a.Do(ctx, http.MethodPost, "/api/v1/idempotency/resolve",
		map[string]any{"attempt_id": attempt, "outcome": "not_done"}, nil)
}

// SetFault replaces the fault rule for traffic from this node to peer.
func (a *API) SetFault(ctx context.Context, peer core.NodeID, r fault.Rule) error {
	return a.Do(ctx, http.MethodPut, "/api/v1/faults", map[string]any{"peer": peer, "rule": r}, nil)
}

// ClearFaults removes all fault rules of this node.
func (a *API) ClearFaults(ctx context.Context) error {
	return a.Do(ctx, http.MethodDelete, "/api/v1/faults", nil, nil)
}
