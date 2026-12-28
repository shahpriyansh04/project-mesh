// Package control serves the control API, the live feed, the login and the
// embedded dashboard. docs/CONTROL_API.md is its contract.
package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

// Cluster admits and removes nodes.
type Cluster interface {
	// CreateToken returns a new single-use join token.
	CreateToken(ctx context.Context) (token string, expiresAt time.Time, err error)
	// CheckRemoval returns nil if the node can be removed now. It wraps
	// core.ErrWouldBreakMajority or core.ErrConflict when it can not, and
	// core.ErrNodeUnknown when there is no such node.
	CheckRemoval(id core.NodeID) error
	// RemoveNode drains and removes the node, and returns when it is gone.
	RemoveNode(ctx context.Context, id core.NodeID) error
}

// Tasks is the task service of the node.
type Tasks interface {
	core.TaskService
	// StartNew is Start that also reports whether the task is new.
	StartNew(ctx context.Context, req core.StartTask) (task core.Task, created bool, err error)
}

// Resolver settles unknown idempotency records on behalf of an operator.
type Resolver interface {
	// Resolve wraps core.ErrConflict or core.ErrNotFound if attemptID is no
	// longer unknown. resp is set only when completed is true.
	Resolve(ctx context.Context, attemptID string, completed bool, resp *core.SavedResponse) error
}

// CheckStep is one request of an endpoint check.
type CheckStep struct {
	Method string
	Path   string // within the service
	// Body is the JSON value to send, byte for byte; empty for no body.
	Body json.RawMessage
}

// CheckFinding describes one step that behaved differently across copies.
type CheckFinding struct {
	Step   int    `json:"step"`
	Path   string `json:"path"`
	Detail string `json:"detail"`
}

// CheckResult is the verdict of an endpoint check.
type CheckResult struct {
	Consistent bool           `json:"consistent"`
	Findings   []CheckFinding `json:"findings"`
}

// EndpointCheckFunc sends the steps to the copies of service and compares them.
type EndpointCheckFunc func(ctx context.Context, service string, steps []CheckStep) (CheckResult, error)

// Traffic knows how many requests the mesh has handled.
type Traffic interface {
	// Collect returns the requests of the last window seconds on all nodes.
	Collect(ctx context.Context, window int) (traffic.Summary, error)
}

// RequestLog knows the recent requests of the mesh.
type RequestLog interface {
	// Collect returns up to limit recent requests of every node.
	Collect(ctx context.Context, limit int) requestlog.Log
}

// ConfigSource gives access to this node's configuration.
type ConfigSource interface {
	// ConfigYAML returns the configuration file. Server masks its secrets.
	ConfigYAML() ([]byte, error)
	// CheckRule wraps core.ErrInvalid if a hook of the rule is not allowed.
	CheckRule(r core.Rule) error
}

// Options holds everything a Server depends on. All fields are required unless
// stated otherwise.
type Options struct {
	NodeID    core.NodeID
	NodeName  string
	Version   string
	Listen    string // listen.control; decides whether a login is needed
	Advertise string // node.advertise; accepted as a Host
	// PasswordHash is a bcrypt hash. It is required unless Listen is a loopback
	// address. There it is asked for only by decisions on agent tasks and by
	// rule changes that weaken an approval.
	PasswordHash string
	TargetVoters int

	Consensus     core.Consensus
	Membership    core.Membership
	Store         *state.Store
	Client        *state.Client
	Events        *events.Bus
	Cluster       Cluster
	Resolver      Resolver
	CheckEndpoint EndpointCheckFunc
	Traffic       Traffic
	RequestLog    RequestLog
	Tasks         Tasks
	Config        ConfigSource
	// Faults is nil unless faults.enabled is set.
	Faults *fault.Switch

	Log *slog.Logger
	// Now is the clock for sessions and rate limits. Optional.
	Now func() time.Time
}

// Server implements the control API. Create it with New.
type Server struct {
	opts          Options
	loginRequired bool
	cookieName    string
	sessions      *sessions
	limiter       *limiter
	hashing       chan struct{} // bounds concurrent bcrypt work
	snapshots     snapshotCache
	handler       http.Handler

	mu      sync.Mutex
	closed  bool
	done    chan struct{}
	streams sync.WaitGroup
	open    int
}

// New checks the options and returns a Server.
func New(opts Options) (*Server, error) {
	if err := opts.validate(); err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	loopback := config.Config{Listen: config.Listen{Control: opts.Listen}}.ControlIsLoopback()
	if !loopback || opts.PasswordHash != "" {
		if _, err := bcrypt.Cost([]byte(opts.PasswordHash)); err != nil {
			if loopback {
				return nil, fmt.Errorf("control: the password hash is not a valid bcrypt hash: %w", err)
			}
			return nil, fmt.Errorf("control: a valid bcrypt password hash is required to listen on %s: %w", opts.Listen, err)
		}
	}
	// Cookies are shared between the ports of a host, so nodes that run side by
	// side need different names.
	sum := sha256.Sum256([]byte(opts.NodeID))
	s := &Server{
		opts:          opts,
		loginRequired: !loopback,
		cookieName:    "mesh_session_" + hex.EncodeToString(sum[:4]),
		sessions:      newSessions(opts.Now),
		limiter:       newLimiter(opts.Now),
		hashing:       make(chan struct{}, maxConcurrentHashing),
		done:          make(chan struct{}),
	}
	static, err := newStaticHandler()
	if err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	s.handler = s.guard(s.routes(static))
	return s, nil
}

func (o Options) validate() error {
	var missing []string
	for name, absent := range map[string]bool{
		"NodeID": o.NodeID == "", "Listen": o.Listen == "", "Consensus": o.Consensus == nil,
		"Membership": o.Membership == nil, "Store": o.Store == nil, "Client": o.Client == nil,
		"Events": o.Events == nil, "Cluster": o.Cluster == nil, "Resolver": o.Resolver == nil,
		"CheckEndpoint": o.CheckEndpoint == nil, "Traffic": o.Traffic == nil, "Tasks": o.Tasks == nil,
		"RequestLog": o.RequestLog == nil,
		"Config":     o.Config == nil, "Log": o.Log == nil,
	} {
		if absent {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return errors.New("missing options: " + strings.Join(missing, ", "))
	}
	return nil
}

// Handler returns the handler for listen.control. Removing a node can take
// longer than its 30 s drain, so the http.Server must not set a WriteTimeout
// below removeTimeout.
func (s *Server) Handler() http.Handler { return s.handler }

// Close ends all live feeds and returns once they are gone. http.Server does
// not track them, so call Close before its Shutdown.
func (s *Server) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.done)
	}
	s.mu.Unlock()
	s.streams.Wait()
	return nil
}

func (s *Server) routes(static http.Handler) http.Handler {
	mux := http.NewServeMux()
	for path, m := range map[string]methods{
		"/api/v1/login":                    {http.MethodPost: s.login},
		"/api/v1/session":                  {http.MethodGet: s.session},
		"/api/v1/logout":                   {http.MethodPost: s.private(s.logout)},
		"/api/v1/status":                   {http.MethodGet: s.private(s.getStatus)},
		"/api/v1/nodes":                    {http.MethodGet: s.private(s.getNodes)},
		"/api/v1/nodes/{id}":               {http.MethodDelete: s.private(s.deleteNode)},
		"/api/v1/nodes/{id}/removal-check": {http.MethodGet: s.private(s.removalCheck)},
		"/api/v1/join-tokens":              {http.MethodPost: s.private(s.createToken)},
		"/api/v1/services":                 {http.MethodGet: s.private(s.getServices), http.MethodPost: s.private(s.addCopy)},
		"/api/v1/traffic":                  {http.MethodGet: s.private(s.getTraffic)},
		"/api/v1/copies":                   {http.MethodDelete: s.private(s.deleteCopy)},
		"/api/v1/rules": {
			http.MethodGet: s.private(s.getRules), http.MethodPut: s.private(s.putRule),
			http.MethodDelete: s.private(s.deleteRule),
		},
		"/api/v1/config":                      {http.MethodGet: s.private(s.getConfig)},
		"/api/v1/requests":                    {http.MethodGet: s.private(s.getRequests)},
		"/api/v1/mesh-requests":               {http.MethodGet: s.private(s.getMeshRequests)},
		"/api/v1/events":                      {http.MethodGet: s.private(s.getEvents)},
		"/api/v1/idempotency":                 {http.MethodGet: s.private(s.getIdempotency)},
		"/api/v1/idempotency/resolve":         {http.MethodPost: s.private(s.resolveRecord)},
		"/api/v1/tasks":                       {http.MethodGet: s.private(s.getTasks), http.MethodPost: s.private(s.startTask)},
		"/api/v1/tasks/{id}":                  {http.MethodGet: s.private(s.getTask)},
		"/api/v1/tasks/{id}/cancel":           {http.MethodPost: s.private(s.cancelTask)},
		"/api/v1/tasks/{id}/steps/{n}/decide": {http.MethodPost: s.decision(s.decideStep)},
		"/api/v1/endpoint-checks":             {http.MethodPost: s.private(s.checkEndpoint)},
		"/api/v1/faults": {
			http.MethodGet: s.private(s.getFaults), http.MethodPut: s.private(s.putFault),
			http.MethodDelete: s.private(s.clearFaults),
		},
		"/api/v1/stream": {http.MethodGet: s.private(s.stream)},
	} {
		mux.Handle(path, s.api(m.serve))
	}
	mux.Handle("/api/", s.api(func(http.ResponseWriter, *http.Request) error {
		return &apiError{http.StatusNotFound, "not_found", "there is no such API endpoint"}
	}))
	mux.Handle("/", static)
	return mux
}

// apiFunc handles an API call. A returned error becomes the JSON answer.
type apiFunc func(w http.ResponseWriter, r *http.Request) error

// methods dispatches on the method, so that a wrong one gets a JSON answer.
type methods map[string]apiFunc

func (m methods) serve(w http.ResponseWriter, r *http.Request) error {
	method := r.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	if h, ok := m[method]; ok {
		return h(w, r)
	}
	for allowed := range m {
		w.Header().Add("Allow", allowed)
	}
	return &apiError{http.StatusMethodNotAllowed, "method_not_allowed", r.Method + " is not supported here"}
}

func (s *Server) api(h apiFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if err := h(w, r); err != nil {
			s.writeError(w, r, err)
		}
	})
}
