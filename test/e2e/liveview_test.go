//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// message is one message of the live feed.
type message struct {
	Type     string                `json:"type"`
	Status   harness.Status        `json:"status"`
	Nodes    []harness.NodeInfo    `json:"nodes"`
	Services []harness.ServiceInfo `json:"services"`
	Event    events.Event          `json:"event"`
}

// F7: the feed shows nodes, leader, services and requests and is updated over
// one connection, which is what lets the page live without a reload. Bodies,
// keys and header values never appear.
func TestF7LiveView(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	n := m.Nodes[0]
	conn, resp, err := websocket.Dial(t.Context(), "ws://"+n.Config.Listen.Control+"/api/v1/stream", nil)
	must(t, err)
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(16 << 20)

	var seen strings.Builder // everything the feed has shown
	next := func() message {
		t.Helper()
		ctx, cancel := timeout(t, harness.Patience)
		defer cancel()
		_, raw, err := conn.Read(ctx)
		must(t, err)
		seen.Write(raw)
		var msg message
		must(t, json.Unmarshal(raw, &msg))
		return msg
	}
	until := func(what string, ok func(message) bool) {
		t.Helper()
		for deadline := time.Now().Add(harness.Patience); time.Now().Before(deadline); {
			if ok(next()) {
				return
			}
		}
		t.Fatalf("the feed never showed %s", what)
	}

	first := next()
	if first.Type != "snapshot" || len(first.Nodes) != 3 || !first.Status.HasLeader || first.Status.Term == 0 ||
		len(first.Services) != 1 || len(first.Services[0].Copies) != 3 {
		t.Fatalf("the feed must begin with a full snapshot, got %+v", first)
	}

	const secret = "s3cret-body-or-header"
	req := charge("s3cret-idempotency-key")
	req.Body, req.Header = []byte(secret), http.Header{"Authorization": {secret}}
	wantStatus(t, n.Send(t, req), 200)
	until("the request", func(msg message) bool {
		r := msg.Event.Request
		return msg.Type == "event" && r != nil && r.Service == "payments" && r.Status == 200 && r.Protected
	})

	registerCopy(t, m.Nodes[1], n, harness.NewService(t, "users", "users", m.ledger))
	until("the new service", func(msg message) bool {
		return slices.ContainsFunc(msg.Services, func(s harness.ServiceInfo) bool { return s.Name == "users" })
	})
	must(t, m.Nodes[2].Kill())
	until("the dead node", func(msg message) bool {
		return slices.ContainsFunc(msg.Nodes, func(info harness.NodeInfo) bool {
			return info.ID == m.Nodes[2].ID && info.Liveness == "dead"
		})
	})

	for _, path := range []string{
		"/api/v1/requests?limit=100", "/api/v1/events?type=raft&limit=100", "/api/v1/events?type=gossip&limit=100",
		"/api/v1/events?type=idempotency&limit=100", "/api/v1/idempotency",
	} {
		raw, err := n.API.Raw(t.Context(), "GET", path, nil, nil)
		must(t, err)
		seen.Write(raw)
	}
	seen.WriteString(n.Log())
	if strings.Contains(seen.String(), "s3cret") {
		t.Error("a body, a header value or a key appears in the feed, the API or the log")
	}
	for _, kind := range []events.Type{events.TypeRaft, events.TypeGossip} {
		if got, err := n.API.Events(t.Context(), kind, 10); err != nil || len(got) == 0 {
			t.Errorf("no %s events: %v", kind, err)
		}
	}
}

// F7: recent requests are listed newest first.
func TestF7RecentRequests(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 1})
	n := m.Nodes[0]
	for i := range 3 {
		wantStatus(t, n.Send(t, harness.Request{Method: "GET", Path: fmt.Sprintf("/payments/r%d?token=hidden", i)}), 200)
	}
	got, err := n.API.Requests(t.Context(), 3)
	must(t, err)
	if len(got) != 3 {
		t.Fatalf("got %d requests, want 3: %+v", len(got), got)
	}
	for i, e := range got {
		if e.Request == nil || !strings.HasSuffix(e.Request.Path, fmt.Sprintf("/r%d", 2-i)) || e.Request.Status != 200 {
			t.Errorf("entry %d is %+v", i, e.Request)
		}
	}
}

// F7: every machine lists the same requests, also those that entered through
// another one, and also after a machine was removed and joined again.
func TestF7RequestsAreTheSameEverywhere(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	send := func(tag string) {
		t.Helper()
		for i, n := range m.Nodes {
			wantStatus(t, n.Send(t, harness.Request{Method: "GET", Path: fmt.Sprintf("/payments/%s%d", tag, i)}), 200)
		}
	}
	wantEverywhere := func(tag string) {
		t.Helper()
		harness.Eventually(t, harness.Patience, "all nodes list the requests "+tag, func() error {
			var first []requestlog.Entry
			for i, n := range m.Nodes {
				got, err := n.API.MeshRequests(t.Context())
				if err != nil {
					return err
				}
				for j, entry := range m.Nodes {
					if !slices.ContainsFunc(got.Events, func(e requestlog.Entry) bool {
						return e.NodeID == entry.ID && strings.HasSuffix(e.Request.Path, fmt.Sprintf("/%s%d", tag, j))
					}) {
						return fmt.Errorf("%s does not list the request through %s: %+v", n.Name, entry.Name, got.Nodes)
					}
				}
				if i == 0 {
					first = got.Events
				} else if !reflect.DeepEqual(got.Events, first) {
					return fmt.Errorf("%s and %s list different requests", m.Nodes[0].Name, n.Name)
				}
			}
			return nil
		})
	}
	send("before")
	wantEverywhere("before")

	// The machine joins again under its old name and addresses, with an empty data_dir.
	back := m.Follower(t)
	rest, oldID := m.Others(back), back.ID
	must(t, rest[0].API.RemoveNode(t.Context(), oldID))
	must(t, back.Stop())
	must(t, os.RemoveAll(back.Config.Node.DataDir))
	token, err := rest[0].API.CreateJoinToken(t.Context())
	must(t, err)
	_, err = back.Join(t.Context(), token.Server, token.Token)
	must(t, err)
	must(t, back.Start())
	must(t, back.WaitReady(t.Context()))
	if back.ID == oldID {
		t.Fatal("the machine kept its old identity")
	}
	m.WaitRoutable(t, "payments", len(m.Nodes)) // knowing the leader is not enough to know the services
	send("after")
	wantEverywhere("after")
}

// The dashboard is part of the binary.
func TestF7DashboardIsServed(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	raw, err := c.Nodes[0].API.Raw(t.Context(), "GET", "/", nil, nil)
	must(t, err)
	if !strings.Contains(strings.ToLower(string(raw)), "<html") {
		t.Errorf("GET / returned %.200q", raw)
	}
}
