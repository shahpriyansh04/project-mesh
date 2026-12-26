// Package console is the terminal interface: a live view of the cluster, a
// one-time report and the questions of the guided setup. It sees a node only
// through the control API, as the dashboard does.
package console

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	callTimeout = 5 * time.Second
	// removeTimeout covers draining, which the node limits itself.
	removeTimeout = 2 * time.Minute
	maxAnswer     = 16 << 20
	// requestHistory is how many requests one poll asks for.
	requestHistory = 200
	eventHistory   = 100
)

var (
	// ErrNotRunning means that nothing answers at the control address.
	ErrNotRunning = errors.New("the node is not running")
	// ErrLoginRequired means that the node wants the dashboard password.
	ErrLoginRequired = errors.New("the node asks for the dashboard password")
	// ErrWrongPassword means that the node refused the password.
	ErrWrongPassword = errors.New("wrong password")
)

// Status is the node's own view of the consensus group.
type Status struct {
	NodeID        core.NodeID `json:"node_id"`
	Name          string      `json:"name"`
	Term          uint64      `json:"term"`
	LeaderID      core.NodeID `json:"leader_id"`
	HasLeader     bool        `json:"has_leader"`
	Voters        int         `json:"voters"`
	TargetVoters  int         `json:"target_voters"`
	EventsDropped uint64      `json:"events_dropped"`
}

// Node is a cluster member with its live state.
type Node struct {
	core.Node
	Liveness core.Liveness `json:"liveness"`
	Since    *time.Time    `json:"since"`
	RaftRole string        `json:"raft_role"`
	Self     bool          `json:"self"`
}

// Copy is a registered copy of a service.
type Copy struct {
	core.ServiceCopy
	NodeName string `json:"node_name"`
	Healthy  bool   `json:"healthy"`
	Routable bool   `json:"routable"`
}

// Service is a service with all its copies.
type Service struct {
	Name   string `json:"name"`
	Copies []Copy `json:"copies"`
}

// Snapshot is everything the views show about the cluster.
type Snapshot struct {
	Status   Status
	Nodes    []Node
	Services []Service
	// Unclear counts the requests whose outcome a person has to settle.
	Unclear  int
	Requests []events.Event // newest first
	Events   []events.Event // newest first
}

// Invite admits one new machine.
type Invite struct {
	Server    string    `json:"server"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// command joins the cluster. In a terminal it asks for the name and the
// address of the new machine.
func (i Invite) command(program string) string {
	return program + " join --server " + clean(i.Server) + " --token " + clean(i.Token)
}

// Client calls the control API of one node.
type Client struct {
	base string
	http *http.Client
}

// NewClient returns a client for the node whose configuration listens on
// address for the control API.
func NewClient(address string) (*Client, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("control address: %w", err)
	}
	// A node that listens on all addresses is reached on this machine.
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("create cookie jar: %w", err)
	}
	return &Client{
		base: "http://" + net.JoinHostPort(host, port),
		// The node is on this machine or its network: a proxy has no place here.
		http: &http.Client{Jar: jar, Transport: &http.Transport{}},
	}, nil
}

// URL is the address of the dashboard.
func (c *Client) URL() string { return c.base }

// Check reports whether the node runs and whether it lets this client in.
func (c *Client) Check(ctx context.Context) error {
	var session struct {
		Authenticated *bool `json:"authenticated"`
	}
	if err := c.call(ctx, http.MethodGet, "/session", nil, &session); err != nil {
		return err
	}
	if session.Authenticated == nil {
		return fmt.Errorf("something other than a mesh node answers at %s", c.base)
	}
	if !*session.Authenticated {
		return ErrLoginRequired
	}
	return nil
}

// Login opens a session with the dashboard password.
func (c *Client) Login(ctx context.Context, password string) error {
	return c.call(ctx, http.MethodPost, "/login", map[string]string{"password": password}, nil)
}

// Snapshot reads the state of the cluster.
func (c *Client) Snapshot(ctx context.Context) (Snapshot, error) {
	var s Snapshot
	var nodes struct{ Nodes []Node }
	var services struct{ Services []Service }
	var requests, happened struct{ Events []events.Event }
	var records struct {
		Open []struct {
			State        core.RecordState `json:"state"`
			RetryAllowed bool             `json:"retry_allowed"`
		}
	}
	for _, read := range []struct {
		path string
		into any
	}{
		{"/status", &s.Status}, {"/nodes", &nodes}, {"/services", &services}, {"/idempotency", &records},
		{"/requests?limit=" + strconv.Itoa(requestHistory), &requests},
		{"/events?limit=" + strconv.Itoa(eventHistory), &happened},
	} {
		if err := c.call(ctx, http.MethodGet, read.path, nil, read.into); err != nil {
			return Snapshot{}, err
		}
	}
	s.Nodes, s.Services = nodes.Nodes, services.Services
	for _, sv := range s.Services {
		slices.SortStableFunc(sv.Copies, func(a, b Copy) int { return cmp.Compare(a.NodeName, b.NodeName) })
	}
	s.Requests, s.Events = cleanEvents(requests.Events), cleanEvents(happened.Events)
	for _, r := range records.Open {
		if r.State == core.RecordUnknown && !r.RetryAllowed {
			s.Unclear++
		}
	}
	return s, nil
}

// Invite creates a single-use join token.
func (c *Client) Invite(ctx context.Context) (Invite, error) {
	var invite Invite
	err := c.call(ctx, http.MethodPost, "/join-tokens", struct{}{}, &invite)
	return invite, err
}

// CheckRemoval returns why the node may not be removed now, or nothing.
func (c *Client) CheckRemoval(ctx context.Context, id core.NodeID) (refusal string, err error) {
	var check struct {
		Allowed bool   `json:"allowed"`
		Reason  string `json:"reason"`
	}
	if err := c.call(ctx, http.MethodGet, "/nodes/"+url.PathEscape(string(id))+"/removal-check", nil, &check); err != nil {
		return "", err
	}
	if check.Allowed {
		return "", nil
	}
	return check.Reason, nil
}

// RemoveNode drains a node and removes it from the cluster.
func (c *Client) RemoveNode(ctx context.Context, id core.NodeID) error {
	return c.callFor(ctx, removeTimeout, http.MethodDelete, "/nodes/"+url.PathEscape(string(id)), nil, nil)
}

// AddCopy registers a copy that already runs.
func (c *Client) AddCopy(ctx context.Context, sc core.ServiceCopy) error {
	return c.call(ctx, http.MethodPost, "/services", map[string]any{
		"service": sc.Service, "node_id": sc.NodeID, "address": sc.Address, "port": sc.Port, "health_path": sc.HealthPath,
	}, nil)
}

// RemoveCopy unregisters a copy. The service itself keeps running.
func (c *Client) RemoveCopy(ctx context.Context, id core.CopyID) error {
	return c.call(ctx, http.MethodDelete, "/copies?id="+url.QueryEscape(string(id)), nil, nil)
}

func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	return c.callFor(ctx, callTimeout, method, path, in, out)
}

func (c *Client) callFor(ctx context.Context, limit time.Duration, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+"/api/v1"+path, body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		if op := (*net.OpError)(nil); errors.As(err, &op) && op.Op == "dial" {
			return fmt.Errorf("%w at %s", ErrNotRunning, c.base)
		}
		return fmt.Errorf("call the node: %w", err)
	}
	defer func() { _ = res.Body.Close() }() // the answer has been read
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxAnswer))
	if err != nil {
		return fmt.Errorf("read the node's answer: %w", err)
	}
	if res.StatusCode >= http.StatusBadRequest {
		return refusal(res.StatusCode, raw)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("unexpected answer from %s: %w", c.base, err)
	}
	return nil
}

func refusal(status int, raw []byte) error {
	var answer struct {
		Error struct{ Code, Message string }
	}
	_ = json.Unmarshal(raw, &answer) // anything else has no message, which is handled next
	switch answer.Error.Code {
	case "login_required":
		return ErrLoginRequired
	case "wrong_password":
		return ErrWrongPassword
	case "":
		return fmt.Errorf("the node answered %d %s", status, http.StatusText(status))
	}
	return errors.New(clean(answer.Error.Message))
}

func cleanEvents(list []events.Event) []events.Event {
	for i := range list {
		list[i].Message = clean(list[i].Message)
		if r := list[i].Request; r != nil {
			r.Method, r.Path, r.Service = clean(r.Method), clean(r.Path), clean(r.Service)
		}
	}
	return list
}

// clean removes control characters. Request paths come from any client, and an
// escape sequence in one must not reach the terminal.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) {
			return '\uFFFD'
		}
		return r
	}, s)
}
