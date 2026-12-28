package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

const (
	commandTimeout = 10 * time.Second
	// removeTimeout covers the drain of up to 30 s and the changes around it.
	removeTimeout    = 90 * time.Second
	checkTimeout     = 2 * time.Minute
	maxCheckSteps    = 50
	defaultListLimit = 100
	maxListLimit     = 1000
)

func (s *Server) getStatus(w http.ResponseWriter, _ *http.Request) error {
	return writeJSON(w, http.StatusOK, s.statusView())
}

func (s *Server) getNodes(w http.ResponseWriter, _ *http.Request) error {
	return writeJSON(w, http.StatusOK, map[string]any{"nodes": s.nodeViews()})
}

func (s *Server) removalCheck(w http.ResponseWriter, r *http.Request) error {
	id := core.NodeID(r.PathValue("id"))
	if _, ok := s.opts.Store.Node(id); !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
	}
	err := s.opts.Cluster.CheckRemoval(id)
	reason := ""
	switch {
	case err == nil:
	case errors.Is(err, core.ErrWouldBreakMajority), errors.Is(err, core.ErrConflict), errors.Is(err, core.ErrNoLeader):
		e, _ := toAPIError(err)
		reason = e.message
	default:
		return err
	}
	return writeJSON(w, http.StatusOK, struct {
		Allowed bool   `json:"allowed"`
		Reason  string `json:"reason"`
	}{err == nil, reason})
}

// deleteNode goes on when the browser disconnects: stopping halfway would leave
// a node draining for good.
func (s *Server) deleteNode(w http.ResponseWriter, r *http.Request) error {
	id := core.NodeID(r.PathValue("id"))
	if _, ok := s.opts.Store.Node(id); !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, id)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), removeTimeout)
	defer cancel()
	if err := s.opts.Cluster.RemoveNode(ctx, id); err != nil {
		return err
	}
	return noContent(w)
}

func (s *Server) createToken(w http.ResponseWriter, r *http.Request) error {
	self, ok := s.opts.Store.Node(s.opts.NodeID)
	if !ok {
		return &apiError{http.StatusServiceUnavailable, "not_ready", "this node has not finished joining the cluster"}
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	token, expiresAt, err := s.opts.Cluster.CreateToken(ctx)
	if err != nil {
		return err
	}
	args := " join --server " + self.PeerAddr + " --token " + token + " --name NEW_NAME --advertise THIS_IP"
	return writeJSON(w, http.StatusOK, map[string]any{
		"token": token, "expires_at": expiresAt.UTC(), "server": self.PeerAddr,
		"commands": map[string]string{"macos": "./mesh" + args, "windows": `.\mesh.exe` + args, "linux": "./mesh" + args},
	})
}

func (s *Server) getServices(w http.ResponseWriter, _ *http.Request) error {
	return writeJSON(w, http.StatusOK, map[string]any{"services": s.serviceViews()})
}

func (s *Server) getTraffic(w http.ResponseWriter, r *http.Request) error {
	var window int
	switch r.URL.Query().Get("window") {
	case "10":
		window = 10
	case "", "60":
		window = 60
	default:
		return badRequest("window must be 10 or 60")
	}
	summary, err := s.opts.Traffic.Collect(r.Context(), window)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, summary)
}

func (s *Server) addCopy(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Service    string         `json:"service"`
		NodeID     core.NodeID    `json:"node_id"`
		Address    string         `json:"address"`
		Port       int            `json:"port"`
		HealthPath string         `json:"health_path"`
		Agent      core.AgentSpec `json:"agent"`
	}
	if err := readJSON(w, r, bodyLimit, &in); err != nil {
		return err
	}
	// The same defaults as in the config file.
	in.NodeID = cmp.Or(in.NodeID, s.opts.NodeID)
	in.Address = cmp.Or(in.Address, "127.0.0.1")
	in.HealthPath = cmp.Or(in.HealthPath, "/health")
	c := core.ServiceCopy{
		ID:      core.NewCopyID(in.NodeID, in.Service, in.Address, in.Port),
		Service: in.Service, NodeID: in.NodeID, Address: in.Address, Port: in.Port, HealthPath: in.HealthPath,
		Agent: withDefaults(in.Agent),
	}
	if err := c.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.opts.Client.PutCopy(ctx, c); err != nil {
		return err
	}
	// A follower may not have applied the change yet, so describe c itself.
	node, _ := s.opts.Store.Node(c.NodeID)
	view := s.copyViews([]core.ServiceCopy{c}, map[core.NodeID]core.Node{c.NodeID: node})[0]
	return writeJSON(w, http.StatusCreated, view)
}

func (s *Server) deleteCopy(w http.ResponseWriter, r *http.Request) error {
	id := r.URL.Query().Get("id")
	if id == "" {
		return badRequest("the id parameter is missing")
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.opts.Client.DeleteCopy(ctx, core.CopyID(id)); err != nil {
		return err
	}
	return noContent(w)
}

func (s *Server) getRules(w http.ResponseWriter, _ *http.Request) error {
	return writeJSON(w, http.StatusOK, map[string]any{"rules": s.opts.Store.Rules()})
}

func (s *Server) putRule(w http.ResponseWriter, r *http.Request) error {
	var rule core.Rule
	if err := readJSON(w, r, bodyLimit, &rule); err != nil {
		return err
	}
	if err := rule.Validate(); err != nil {
		return err
	}
	if err := s.opts.Config.CheckRule(rule); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.allowRuleChange(ctx, r, func(rules []core.Rule) []core.Rule { return withRule(rules, rule) }); err != nil {
		return err
	}
	if err := s.opts.Client.PutRule(ctx, rule); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, rule)
}

func (s *Server) deleteRule(w http.ResponseWriter, r *http.Request) error {
	id := r.URL.Query().Get("id")
	if id == "" {
		return badRequest("the id parameter is missing")
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	if err := s.allowRuleChange(ctx, r, func(rules []core.Rule) []core.Rule { return withoutRule(rules, id) }); err != nil {
		return err
	}
	if err := s.opts.Client.DeleteRule(ctx, id); err != nil {
		return err
	}
	return noContent(w)
}

func (s *Server) getConfig(w http.ResponseWriter, _ *http.Request) error {
	raw, err := s.opts.Config.ConfigYAML()
	if err != nil {
		return fmt.Errorf("read config: %w", err)
	}
	masked, err := maskConfig(raw)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "text/yaml; charset=utf-8")
	_, _ = w.Write(masked) // a failed write means that the client is gone
	return nil
}

func (s *Server) getRequests(w http.ResponseWriter, r *http.Request) error {
	return s.writeEvents(w, r, events.TypeRequest)
}

func (s *Server) getMeshRequests(w http.ResponseWriter, r *http.Request) error {
	limit, err := listLimit(r)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, s.opts.RequestLog.Collect(r.Context(), limit))
}

// feedTypes are the event types of GET /api/v1/events.
var feedTypes = []events.Type{
	events.TypeGossip, events.TypeRaft, events.TypeHealth, events.TypeIdempotency, events.TypeCluster,
}

func (s *Server) getEvents(w http.ResponseWriter, r *http.Request) error {
	t := events.Type(r.URL.Query().Get("type"))
	switch {
	case t == "":
		return s.writeEvents(w, r, feedTypes...)
	case t == events.TypeRequest, slices.Contains(feedTypes, t):
		return s.writeEvents(w, r, t)
	}
	return badRequest("unknown event type %q", t)
}

func (s *Server) writeEvents(w http.ResponseWriter, r *http.Request, types ...events.Type) error {
	limit, err := listLimit(r)
	if err != nil {
		return err
	}
	out := []events.Event{}
	for _, t := range types {
		out = append(out, s.opts.Events.Recent(t, limit)...)
	}
	slices.SortFunc(out, func(a, b events.Event) int { return cmp.Compare(b.Seq, a.Seq) })
	return writeJSON(w, http.StatusOK, map[string]any{"events": out[:min(limit, len(out))]})
}

func listLimit(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return defaultListLimit, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxListLimit {
		return 0, badRequest("limit must be between 1 and %d", maxListLimit)
	}
	return n, nil
}

func (s *Server) getIdempotency(w http.ResponseWriter, _ *http.Request) error {
	counts := map[core.RecordState]int{core.RecordInProgress: 0, core.RecordCompleted: 0, core.RecordUnknown: 0}
	for state, n := range s.opts.Store.RecordCounts() {
		counts[state] = n
	}
	return writeJSON(w, http.StatusOK, map[string]any{
		"counts": counts, "open": recordViews(s.opts.Store.OpenRecords()),
	})
}

func (s *Server) resolveRecord(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		AttemptID string `json:"attempt_id"`
		Outcome   string `json:"outcome"`
		Response  *struct {
			StatusCode  int             `json:"status_code"`
			ContentType string          `json:"content_type"`
			Body        json.RawMessage `json:"body"`
		} `json:"response"`
	}
	if err := readJSON(w, r, largeBodyLimit, &in); err != nil {
		return err
	}
	if in.AttemptID == "" {
		return badRequest("attempt_id is missing")
	}
	var saved *core.SavedResponse
	switch in.Outcome {
	case "completed":
		if in.Response == nil {
			return badRequest("a completed outcome needs the response that repeats will receive")
		}
		if in.Response.StatusCode < 200 || in.Response.StatusCode > 599 {
			return badRequest("status_code must be between 200 and 599")
		}
		saved = &core.SavedResponse{StatusCode: in.Response.StatusCode, Body: in.Response.Body}
		if ct := in.Response.ContentType; ct != "" {
			if _, _, err := mime.ParseMediaType(ct); err != nil {
				return badRequest("content_type is not a media type")
			}
			saved.Header = http.Header{"Content-Type": {ct}}
		}
	case "not_done":
		if in.Response != nil {
			return badRequest("a response belongs to a completed outcome only")
		}
	default:
		return badRequest(`outcome must be "completed" or "not_done"`)
	}
	ctx, cancel := context.WithTimeout(r.Context(), commandTimeout)
	defer cancel()
	err := s.opts.Resolver.Resolve(ctx, in.AttemptID, in.Outcome == "completed", saved)
	if errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrConflict) {
		return &apiError{http.StatusConflict, "conflict", "the outcome of this request is no longer unknown"}
	}
	if err != nil {
		return err
	}
	return noContent(w)
}

func (s *Server) checkEndpoint(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Service string `json:"service"`
		Steps   []struct {
			Method string          `json:"method"`
			Path   string          `json:"path"`
			Body   json.RawMessage `json:"body"`
		} `json:"steps"`
		ConfirmTestData bool `json:"confirm_test_data"`
	}
	if err := readJSON(w, r, largeBodyLimit, &in); err != nil {
		return err
	}
	if !in.ConfirmTestData {
		return &apiError{http.StatusBadRequest, "confirmation_required",
			"the check sends real requests; set confirm_test_data once the service uses test data"}
	}
	if len(in.Steps) == 0 || len(in.Steps) > maxCheckSteps {
		return badRequest("a check needs 1 to %d steps", maxCheckSteps)
	}
	steps := make([]CheckStep, 0, len(in.Steps))
	for i, st := range in.Steps {
		// A rule has the same demands on its method and mesh path.
		probe := core.Rule{Method: st.Method, Path: "/service" + st.Path, IdempotencyKey: core.KeyOptional}
		if !strings.HasPrefix(st.Path, "/") || strings.ContainsAny(st.Path, " \r\n") || probe.Validate() != nil {
			return badRequest("step %d needs a supported method and a path that starts with /", i+1)
		}
		steps = append(steps, CheckStep{Method: st.Method, Path: st.Path, Body: st.Body})
	}
	if len(s.opts.Store.CopiesOf(in.Service)) == 0 {
		return fmt.Errorf("%w: %q", core.ErrUnknownService, in.Service)
	}
	ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
	defer cancel()
	result, err := s.opts.CheckEndpoint(ctx, in.Service, steps)
	if err != nil {
		return err
	}
	if result.Findings == nil {
		result.Findings = []CheckFinding{}
	}
	return writeJSON(w, http.StatusOK, result)
}

var errFaultsDisabled = &apiError{http.StatusNotFound, "not_found", "the fault switch is disabled"}

func (s *Server) getFaults(w http.ResponseWriter, _ *http.Request) error {
	if s.opts.Faults == nil {
		return errFaultsDisabled
	}
	return writeJSON(w, http.StatusOK, map[string]any{"rules": s.opts.Faults.Rules()})
}

func (s *Server) putFault(w http.ResponseWriter, r *http.Request) error {
	if s.opts.Faults == nil {
		return errFaultsDisabled
	}
	var in struct {
		Peer core.NodeID `json:"peer"`
		Rule fault.Rule  `json:"rule"`
	}
	if err := readJSON(w, r, bodyLimit, &in); err != nil {
		return err
	}
	if in.Peer == s.opts.NodeID {
		return badRequest("a node has no link to itself")
	}
	if _, ok := s.opts.Store.Node(in.Peer); !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, in.Peer)
	}
	if err := s.opts.Faults.Set(in.Peer, in.Rule); err != nil {
		return err
	}
	return s.getFaults(w, r)
}

func (s *Server) clearFaults(w http.ResponseWriter, _ *http.Request) error {
	if s.opts.Faults == nil {
		return errFaultsDisabled
	}
	s.opts.Faults.Clear()
	return noContent(w)
}
