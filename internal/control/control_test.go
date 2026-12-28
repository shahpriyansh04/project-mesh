package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
	"github.com/shahpriyansh04/project-mesh/internal/requestlog"
	"github.com/shahpriyansh04/project-mesh/internal/state"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
)

const (
	loopback = "127.0.0.1:8081"
	public   = "0.0.0.0:8081"
	password = "correct horse"
	fullKey  = "customer-key-0001"
)

type fixture struct {
	*controltest.Mesh
	t      *testing.T
	server *control.Server
	url    string
	cookie *http.Cookie
}

// newFixture starts a server for a cluster of three voters n1 (self, leader),
// n2 and n3, with a payments copy on n1 and n2.
func newFixture(t *testing.T, listen string, change ...func(*control.Options)) *fixture {
	t.Helper()
	m, err := controltest.NewMesh(t.Context(), "n1", "laptop-a")
	must(t, err)
	for _, id := range []core.NodeID{"n2", "n3"} {
		must(t, m.AddNode(t.Context(), core.Node{ID: id, Name: "laptop-" + string(id), PeerAddr: "192.168.1.11:7443"}, true))
	}
	for i, id := range []core.NodeID{"n1", "n2"} {
		_, err := m.AddCopy(t.Context(), id, "payments", 9001+i, true)
		must(t, err)
	}
	key := core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: fullKey}
	must(t, m.AddUnknown(t.Context(), key, "attempt-1", "n3", "timeout"))

	opts := m.Options(listen)
	if listen == public {
		hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
		must(t, err)
		opts.PasswordHash = string(hash)
	}
	for _, f := range change {
		f(&opts)
	}
	s, err := control.New(opts)
	must(t, err)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		must(t, s.Close())
		ts.Close()
	})
	return &fixture{Mesh: m, t: t, server: s, url: ts.URL}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type answer struct {
	status int
	header http.Header
	body   []byte
}

func (a answer) code(t *testing.T) string {
	t.Helper()
	var e struct {
		Error struct{ Code, Message string }
	}
	must(t, json.Unmarshal(a.body, &e))
	if e.Error.Message == "" {
		t.Errorf("error without a message: %s", a.body)
	}
	return e.Error.Code
}

// call sends body as JSON unless it is a string, which is sent as it is.
func (f *fixture) call(method, path string, body any, change ...func(*http.Request)) answer {
	f.t.Helper()
	var r io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		r = strings.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		must(f.t, err)
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.url+path, r)
	must(f.t, err)
	if r != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if f.cookie != nil {
		req.AddCookie(f.cookie)
	}
	for _, c := range change {
		c(req)
	}
	resp, err := http.DefaultClient.Do(req)
	must(f.t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	must(f.t, err)
	return answer{resp.StatusCode, resp.Header, raw}
}

func (f *fixture) want(status int, method, path string, body any, change ...func(*http.Request)) answer {
	f.t.Helper()
	a := f.call(method, path, body, change...)
	if a.status != status {
		f.t.Fatalf("%s %s = %d %s, want %d", method, path, a.status, a.body, status)
	}
	return a
}

func get[T any](f *fixture, path string) T {
	f.t.Helper()
	var out T
	must(f.t, json.Unmarshal(f.want(http.StatusOK, "GET", path, nil).body, &out))
	return out
}

func TestStatusAndNodes(t *testing.T) {
	f := newFixture(t, loopback)
	must(t, f.AddNode(t.Context(), core.Node{ID: "n4", Name: "extra"}, false))
	must(t, f.Client.UpsertNode(t.Context(), core.Node{ID: "n5", Name: "newcomer"}))
	since := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	f.Membership.Set("n2", core.Suspected, since)

	status := get[map[string]any](f, "/api/v1/status")
	for key, want := range map[string]any{
		"node_id": "n1", "name": "laptop-a", "version": "0.1.0", "cluster_id": "c1f0e9d2-demo", "role": "leader",
		"term": 1.0, "leader_id": "n1", "has_leader": true, "voters": 3.0, "target_voters": 3.0,
		"events_dropped": 0.0, "faults_enabled": true, "snapshot_index": 0.0,
	} {
		if status[key] != want {
			t.Errorf("status %s = %v, want %v", key, status[key], want)
		}
	}

	type node struct {
		ID       string     `json:"id"`
		Liveness string     `json:"liveness"`
		Since    *time.Time `json:"since"`
		Role     string     `json:"raft_role"`
		Self     bool       `json:"self"`
	}
	nodes := map[string]node{}
	for _, n := range get[struct{ Nodes []node }](f, "/api/v1/nodes").Nodes {
		nodes[n.ID] = n
	}
	for id, want := range map[string]string{
		"n1": "alive leader true", "n2": "suspected voter false", "n3": "alive voter false",
		"n4": "alive nonvoter false", "n5": "dead none false",
	} {
		n := nodes[id]
		if got := fmt.Sprintf("%s %s %t", n.Liveness, n.Role, n.Self); got != want {
			t.Errorf("node %s = %q, want %q", id, got, want)
		}
	}
	if n := nodes["n2"]; n.Since == nil || !n.Since.Equal(since) {
		t.Errorf("n2 since = %v, want %v", n.Since, since)
	}
	if nodes["n5"].Since != nil {
		t.Error("a node gossip has never seen must have no since")
	}
}

func TestRemoveNode(t *testing.T) {
	f := newFixture(t, loopback)
	type check struct {
		Allowed bool
		Reason  string
	}
	if c := get[check](f, "/api/v1/nodes/n3/removal-check"); !c.Allowed || c.Reason != "" {
		t.Fatalf("removal check = %+v, want allowed", c)
	}
	f.Membership.Set("n2", core.Dead, time.Now())
	if c := get[check](f, "/api/v1/nodes/n3/removal-check"); c.Allowed || c.Reason == "" {
		t.Fatalf("removal check = %+v, want a refusal with a reason", c)
	}
	if code := f.want(http.StatusConflict, "DELETE", "/api/v1/nodes/n3", nil).code(t); code != "would_break_majority" {
		t.Fatalf("code = %s", code)
	}
	if _, ok := f.Store.Node("n3"); !ok {
		t.Fatal("a refused removal must keep the node")
	}
	f.want(http.StatusNoContent, "DELETE", "/api/v1/nodes/n2", nil)
	if _, ok := f.Store.Node("n2"); ok {
		t.Fatal("n2 is still registered")
	}
	f.want(http.StatusNotFound, "DELETE", "/api/v1/nodes/n2", nil)
	f.want(http.StatusNotFound, "GET", "/api/v1/nodes/n2/removal-check", nil)
}

func TestJoinToken(t *testing.T) {
	f := newFixture(t, loopback)
	a := f.want(http.StatusOK, "POST", "/api/v1/join-tokens", nil)
	var tok struct {
		Token     string
		ExpiresAt time.Time `json:"expires_at"`
		Server    string
		Commands  map[string]string
	}
	must(t, json.Unmarshal(a.body, &tok))
	if tok.Token == "" || tok.Server != "192.168.1.10:7443" || time.Until(tok.ExpiresAt) < time.Minute {
		t.Fatalf("token = %+v", tok)
	}
	args := " join --server 192.168.1.10:7443 --token " + tok.Token + " --name NEW_NAME --advertise THIS_IP"
	for os, want := range map[string]string{"macos": "./mesh" + args, "linux": "./mesh" + args, "windows": `.\mesh.exe` + args} {
		if tok.Commands[os] != want {
			t.Errorf("%s command = %q, want %q", os, tok.Commands[os], want)
		}
	}
}

type copyJSON struct {
	ID       string
	NodeName string `json:"node_name"`
	Address  string
	Port     int
	Health   string `json:"health_path"`
	Healthy  bool
	Routable bool
}

type servicesJSON struct {
	Services []struct {
		Name   string
		Copies []copyJSON
	}
}

func TestRoutable(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(f *fixture)
		n1, n2 bool
	}{
		{"both alive", func(*fixture) {}, true, true},
		{"one dead", func(f *fixture) { f.Membership.Set("n2", core.Dead, time.Now()) }, true, false},
		{"one suspected", func(f *fixture) { f.Membership.Set("n2", core.Suspected, time.Now()) }, true, false},
		{"only a suspected one left", func(f *fixture) {
			f.Membership.Set("n1", core.Dead, time.Now())
			f.Membership.Set("n2", core.Suspected, time.Now())
		}, false, true},
		{"one unhealthy", func(f *fixture) { f.Membership.PublishHealth("n1/payments/127.0.0.1:9001", false) }, false, true},
		{"one draining", func(f *fixture) { must(f.t, f.Client.SetDraining(f.t.Context(), "n1", true)) }, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, loopback)
			tt.setup(f)
			got := get[servicesJSON](f, "/api/v1/services").Services
			if len(got) != 1 || len(got[0].Copies) != 2 {
				t.Fatalf("services = %+v", got)
			}
			if c := got[0].Copies; c[0].Routable != tt.n1 || c[1].Routable != tt.n2 {
				t.Errorf("routable = %t, %t, want %t, %t", c[0].Routable, c[1].Routable, tt.n1, tt.n2)
			}
		})
	}
}

func TestTraffic(t *testing.T) {
	f := newFixture(t, loopback)
	clock := newClock()
	f.Traffic.Now = clock.now
	n1, n2, n3 := f.Traffic.Recorder("n1"), f.Traffic.Recorder("n2"), f.Traffic.Recorder("n3")
	const own, other = core.CopyID("n1/payments/127.0.0.1:9001"), core.CopyID("n2/payments/127.0.0.1:9002")
	n1.Ingress(time.Millisecond, false, true)
	n3.Ingress(time.Millisecond, false, false)
	for i := range 3 {
		n1.Sent(own, time.Millisecond, i == 0)
	}
	n2.Sent(own, time.Millisecond, false)
	clock.advance(20 * time.Second)
	f.Membership.Set("n3", core.Dead, time.Now())

	var got map[string]any
	must(t, json.Unmarshal(f.want(http.StatusOK, "GET", "/api/v1/traffic", nil).body, &got))
	roundEstimates(t, got)
	var want map[string]any
	must(t, json.Unmarshal([]byte(`{"window_seconds":60,
		"nodes":[{"node_id":"n1","reported":true,"covered_seconds":20,"last_report":"recently"},
			{"node_id":"n2","reported":true,"covered_seconds":20,"last_report":"recently"},
			{"node_id":"n3","reported":false,"covered_seconds":0,"last_report":null}],
		"ingress":{"requests":1,"per_second":0.05,"failed":0,"replayed":1,"p50_ms":1,"p95_ms":1},
		"entries":[{"node_id":"n1","requests":1,"per_second":0.05,"failed":0,"replayed":1,"p50_ms":1,"p95_ms":1},
			{"node_id":"n2","requests":0,"per_second":0,"failed":0,"replayed":0,"p50_ms":null,"p95_ms":null}],
		"copies":[{"copy_id":"`+string(own)+`","service":"payments","node_id":"n1",
				"requests":4,"per_second":0.2,"failed":1,"share":1,"p50_ms":1,"p95_ms":1},
			{"copy_id":"`+string(other)+`","service":"payments","node_id":"n2",
				"requests":0,"per_second":0,"failed":0,"share":0,"p50_ms":null,"p95_ms":null}],
		"links":[{"from":"n1","to":"n1","requests":3,"per_second":0.15,"failed":1},
			{"from":"n2","to":"n1","requests":1,"per_second":0.05,"failed":0}]}`), &want))
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}

	short := get[traffic.Summary](f, "/api/v1/traffic?window=10")
	if short.WindowSeconds != 10 || short.Ingress.Requests != 0 || short.Nodes[0].CoveredSeconds != 10 {
		t.Errorf("window of 10 s: %+v", short)
	}
	for _, query := range []string{"window=0", "window=30", "window=61", "window=-10", "window=ten", "window=10.0"} {
		if a := f.want(http.StatusBadRequest, "GET", "/api/v1/traffic?"+query, nil); a.code(t) != "invalid" {
			t.Errorf("%s: code %q", query, a.code(t))
		}
	}
	f.want(http.StatusMethodNotAllowed, "POST", "/api/v1/traffic", nil)
}

// roundEstimates checks the latencies of requests that took 1 ms and the times
// of reports, and replaces them by fixed values.
func roundEstimates(t *testing.T, v any) {
	t.Helper()
	switch v := v.(type) {
	case []any:
		for _, item := range v {
			roundEstimates(t, item)
		}
	case map[string]any:
		for key, item := range v {
			switch item := item.(type) {
			case float64:
				if key == "p50_ms" || key == "p95_ms" {
					if item < 0.9 || item > 1.1 {
						t.Errorf("%s = %v, want about 1", key, item)
					}
					v[key] = 1.0
				}
			case string:
				if at, err := time.Parse(time.RFC3339, item); key == "last_report" && err == nil && time.Since(at) < time.Minute {
					v[key] = "recently"
				}
			default:
				roundEstimates(t, item)
			}
		}
	}
}

func TestTrafficNeedsLogin(t *testing.T) {
	f := newFixture(t, public)
	f.want(http.StatusUnauthorized, "GET", "/api/v1/traffic", nil)
	f.login()
	f.want(http.StatusOK, "GET", "/api/v1/traffic", nil)
}

func TestAddAndRemoveCopy(t *testing.T) {
	f := newFixture(t, loopback)
	a := f.want(http.StatusCreated, "POST", "/api/v1/services",
		map[string]any{"service": "users", "node_id": "n2", "address": "127.0.0.1", "port": 9100, "health_path": "/ok"})
	var c copyJSON
	must(t, json.Unmarshal(a.body, &c))
	if c.ID != "n2/users/127.0.0.1:9100" || c.NodeName != "laptop-n2" || c.Health != "/ok" || c.Routable {
		t.Fatalf("copy = %+v", c)
	}
	if _, ok := f.Store.Copy("n2/users/127.0.0.1:9100"); !ok {
		t.Fatal("the copy is not registered")
	}
	must(t, json.Unmarshal(f.want(http.StatusCreated, "POST", "/api/v1/services", `{"service":"users","port":9101}`).body, &c))
	if c.NodeName != "laptop-a" || c.Address != "127.0.0.1" || c.Health != "/health" {
		t.Errorf("defaults = %+v", c)
	}
	f.want(http.StatusNoContent, "DELETE", "/api/v1/copies?id=n2%2Fusers%2F127.0.0.1%3A9100", nil)
	if _, ok := f.Store.Copy("n2/users/127.0.0.1:9100"); ok {
		t.Fatal("the copy is still registered")
	}
	f.want(http.StatusBadRequest, "DELETE", "/api/v1/copies", nil)
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", `{"service":"Bad Name","port":1}`)
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", `{"service":"users","port":0}`)
	f.want(http.StatusNotFound, "POST", "/api/v1/services", `{"service":"users","port":1,"node_id":"nope"}`)
}

func TestRules(t *testing.T) {
	f := newFixture(t, loopback)
	if a := f.want(http.StatusOK, "GET", "/api/v1/rules", nil); string(a.body) != `{"rules":[]}` {
		t.Fatalf("rules = %s", a.body)
	}
	rule := core.Rule{Method: "POST", Path: "/payments", IdempotencyKey: core.KeyRequired,
		Check: &core.Hook{Method: "GET", Target: "/payments/status?key={key}"}}
	f.want(http.StatusOK, "PUT", "/api/v1/rules", rule)
	got := get[struct{ Rules []core.Rule }](f, "/api/v1/rules").Rules
	if len(got) != 1 || got[0].ID() != "POST /payments" || *got[0].Check != *rule.Check {
		t.Fatalf("rules = %+v", got)
	}
	rule.Notify = &core.Hook{Method: "POST", Target: "https://hooks.example.com/x"}
	if a := f.want(http.StatusBadRequest, "PUT", "/api/v1/rules", rule); !strings.Contains(string(a.body), "allowed_hosts") {
		t.Errorf("a foreign hook host was refused for another reason: %s", a.body)
	}
	f.want(http.StatusBadRequest, "PUT", "/api/v1/rules", `{"method":"POST","path":"payments","idempotency_key":"required"}`)
	f.want(http.StatusNoContent, "DELETE", "/api/v1/rules?id=POST%20/payments", nil)
	if n := len(f.Store.Rules()); n != 0 {
		t.Fatalf("%d rules left", n)
	}
	f.want(http.StatusBadRequest, "DELETE", "/api/v1/rules", nil)
}

func TestRequestsAndEvents(t *testing.T) {
	f := newFixture(t, loopback)
	for i := range 3 {
		f.Events.PublishRequest(events.Request{Method: "GET", Service: "payments", Status: 200 + i})
	}
	f.Events.Publish(events.TypeRaft, "first")
	f.Events.Publish(events.TypeGossip, "second")
	type list struct{ Events []events.Event }
	if got := get[list](f, "/api/v1/requests?limit=2").Events; len(got) != 2 || got[0].Request.Status != 202 {
		t.Errorf("requests = %+v, want the newest two", got)
	}
	if got := get[list](f, "/api/v1/events?type=raft").Events; len(got) != 1 || got[0].Message != "first" {
		t.Errorf("raft events = %+v", got)
	}
	if got := get[list](f, "/api/v1/events").Events; len(got) != 2 || got[0].Message != "second" {
		t.Errorf("all events = %+v, want both without requests, newest first", got)
	}
	for _, q := range []string{"?type=nope", "?limit=0", "?limit=x", "?limit=1001"} {
		f.want(http.StatusBadRequest, "GET", "/api/v1/events"+q, nil)
	}
}

func TestMeshRequests(t *testing.T) {
	f := newFixture(t, loopback)
	f.Traffic.Recorder("n2") // n2 can be reached, n3 can not
	f.Traffic.Log("n2").PublishRequest(events.Request{Method: "GET", Service: "payments", Path: "/there", Status: 200})
	f.Events.PublishRequest(events.Request{Method: "GET", Service: "payments", Path: "/here", Status: 200})
	got := get[requestlog.Log](f, "/api/v1/mesh-requests")
	if len(got.Events) != 2 || got.Events[0].NodeID != "n1" || got.Events[1].NodeID != "n2" || got.Events[1].Request.Path != "/there" {
		t.Errorf("events = %+v, want those of both nodes", got.Events)
	}
	want := []requestlog.Coverage{{NodeID: "n1", Reported: true}, {NodeID: "n2", Reported: true}, {NodeID: "n3"}}
	if !slices.Equal(got.Nodes, want) {
		t.Errorf("nodes = %+v, want %+v", got.Nodes, want)
	}
	f.want(http.StatusBadRequest, "GET", "/api/v1/mesh-requests?limit=0", nil)
}

func TestIdempotency(t *testing.T) {
	f := newFixture(t, loopback)
	key := core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "abc"}
	_, err := f.Client.Begin(t.Context(), state.BeginParams{Key: key, Fingerprint: "f", AttemptID: "attempt-2", OwnerNode: "n1"})
	must(t, err)
	type view struct {
		Counts map[string]int
		Open   []struct {
			Key, State, Reason string
			AttemptID          string `json:"attempt_id"`
			RetryAllowed       bool   `json:"retry_allowed"`
		}
	}
	got := get[view](f, "/api/v1/idempotency")
	if got.Counts["unknown"] != 1 || got.Counts["in_progress"] != 1 || got.Counts["completed"] != 0 || len(got.Open) != 2 {
		t.Fatalf("idempotency = %+v", got)
	}
	if r := got.Open[0]; r.Key != "cust…" || r.State != "unknown" || r.Reason != "timeout" || r.AttemptID != "attempt-1" {
		t.Errorf("first record = %+v, want the unknown one with a masked key", r)
	}
	if k := got.Open[1].Key; k != "a…" {
		t.Errorf("a short key is shown as %q", k)
	}

	for name, body := range map[string]string{
		"no response":       `{"attempt_id":"attempt-1","outcome":"completed"}`,
		"bad status":        `{"attempt_id":"attempt-1","outcome":"completed","response":{"status_code":99}}`,
		"bad content type":  `{"attempt_id":"attempt-1","outcome":"completed","response":{"status_code":200,"content_type":"a b\r\nX: y"}}`,
		"bad outcome":       `{"attempt_id":"attempt-1","outcome":"maybe"}`,
		"needless response": `{"attempt_id":"attempt-1","outcome":"not_done","response":{"status_code":200}}`,
		"no attempt":        `{"outcome":"not_done"}`,
	} {
		if a := f.call("POST", "/api/v1/idempotency/resolve", body); a.status != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, a.status, a.body)
		}
	}
	resolve := `{"attempt_id":"attempt-1","outcome":"completed","response":{"status_code":201,"content_type":"application/json","body":{"id": "p1"}}}`
	f.want(http.StatusNoContent, "POST", "/api/v1/idempotency/resolve", resolve)
	key.Key = fullKey
	r, _ := f.Store.Record(key)
	if r.State != core.RecordCompleted || r.Response.StatusCode != http.StatusCreated || string(r.Response.Body) != `{"id": "p1"}` ||
		r.Response.Header.Get("Content-Type") != "application/json" {
		t.Errorf("record = %+v", r)
	}
	f.want(http.StatusConflict, "POST", "/api/v1/idempotency/resolve", resolve)
	f.want(http.StatusConflict, "POST", "/api/v1/idempotency/resolve", `{"attempt_id":"attempt-2","outcome":"not_done"}`)
}

func TestResolveNotDone(t *testing.T) {
	f := newFixture(t, loopback)
	f.want(http.StatusNoContent, "POST", "/api/v1/idempotency/resolve", `{"attempt_id":"attempt-1","outcome":"not_done"}`)
	if r := f.Store.OpenRecords(); len(r) != 1 || !r[0].RetryAllowed {
		t.Fatalf("records = %+v, want one that may be retried", r)
	}
}

func TestEndpointCheck(t *testing.T) {
	f := newFixture(t, loopback)
	var got []control.CheckStep
	f.CheckEndpoint = func(_ context.Context, service string, steps []control.CheckStep) (control.CheckResult, error) {
		got = steps
		if service != "payments" {
			return control.CheckResult{}, errors.New("wrong service")
		}
		return control.CheckResult{Consistent: true}, nil
	}
	a := f.want(http.StatusOK, "POST", "/api/v1/endpoint-checks",
		`{"service":"payments","steps":[{"method":"POST","path":"/cart?u=1","body":"x\"y"},{"method":"POST","path":"/cart","body":{"a": 1.0}},{"method":"GET","path":"/cart"}],"confirm_test_data":true}`)
	if string(a.body) != `{"consistent":true,"findings":[]}` {
		t.Errorf("answer = %s", a.body)
	}
	want := []control.CheckStep{
		{Method: "POST", Path: "/cart?u=1", Body: json.RawMessage(`"x\"y"`)},
		{Method: "POST", Path: "/cart", Body: json.RawMessage(`{"a": 1.0}`)}, {Method: "GET", Path: "/cart"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("steps = %s, want %s with untouched bodies", got, want)
	}
	f.CheckEndpoint = func(context.Context, string, []control.CheckStep) (control.CheckResult, error) {
		return control.CheckResult{Findings: []control.CheckFinding{{Step: 1, Path: "/cart", Detail: "differs"}}}, nil
	}
	a = f.want(http.StatusOK, "POST", "/api/v1/endpoint-checks",
		`{"service":"payments","steps":[{"method":"GET","path":"/cart"}],"confirm_test_data":true}`)
	if string(a.body) != `{"consistent":false,"findings":[{"step":1,"path":"/cart","detail":"differs"}]}` {
		t.Errorf("answer = %s", a.body)
	}
	a = f.want(http.StatusBadRequest, "POST", "/api/v1/endpoint-checks", `{"service":"payments","steps":[{"method":"GET","path":"/cart"}]}`)
	if a.code(t) != "confirmation_required" {
		t.Errorf("answer = %s", a.body)
	}
	f.want(http.StatusNotFound, "POST", "/api/v1/endpoint-checks",
		`{"service":"nope","steps":[{"method":"GET","path":"/"}],"confirm_test_data":true}`)
	for _, steps := range []string{`[]`, `[{"method":"BREW","path":"/"}]`, `[{"method":"GET","path":"cart"}]`} {
		f.want(http.StatusBadRequest, "POST", "/api/v1/endpoint-checks", `{"service":"payments","confirm_test_data":true,"steps":`+steps+`}`)
	}
}

func TestFaults(t *testing.T) {
	f := newFixture(t, loopback)
	f.want(http.StatusOK, "PUT", "/api/v1/faults", `{"peer":"n2","rule":{"block":true,"drop_rate":0.5,"delay_ms":10}}`)
	got := get[struct{ Rules map[string]fault.Rule }](f, "/api/v1/faults").Rules
	if want := (fault.Rule{Block: true, DropRate: 0.5, DelayMS: 10}); len(got) != 1 || got["n2"] != want {
		t.Fatalf("faults = %+v", got)
	}
	f.want(http.StatusBadRequest, "PUT", "/api/v1/faults", `{"peer":"n2","rule":{"drop_rate":2}}`)
	f.want(http.StatusBadRequest, "PUT", "/api/v1/faults", `{"peer":"n1","rule":{}}`)
	f.want(http.StatusNotFound, "PUT", "/api/v1/faults", `{"peer":"nope","rule":{}}`)
	f.want(http.StatusNoContent, "DELETE", "/api/v1/faults", nil)
	if n := len(f.Faults.Rules()); n != 0 {
		t.Fatalf("%d faults left", n)
	}

	off := newFixture(t, loopback, func(o *control.Options) { o.Faults = nil })
	for method, body := range map[string]any{"GET": nil, "PUT": `{"peer":"n2","rule":{}}`, "DELETE": nil} {
		off.want(http.StatusNotFound, method, "/api/v1/faults", body)
	}
	if get[map[string]any](off, "/api/v1/status")["faults_enabled"] != false {
		t.Error("faults_enabled must be false")
	}
}

func TestClusterErrors(t *testing.T) {
	tests := []struct {
		err    error
		status int
		code   string
	}{
		{fmt.Errorf("propose: %w", core.ErrNoLeader), http.StatusServiceUnavailable, "no_quorum"},
		{fmt.Errorf("propose: %w: %w", core.ErrCommitUnknown, context.DeadlineExceeded), http.StatusServiceUnavailable, "commit_unknown"},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{errors.New("disk /secret/path is full"), http.StatusInternalServerError, "internal"},
	}
	f := newFixture(t, loopback)
	for _, tt := range tests {
		f.Consensus.Fail(tt.err)
		for _, call := range []struct{ method, path, body string }{
			{"POST", "/api/v1/services", `{"service":"users","port":9100}`},
			{"DELETE", "/api/v1/copies?id=x", ""},
			{"PUT", "/api/v1/rules", `{"method":"POST","path":"/users","idempotency_key":"required"}`},
			{"DELETE", "/api/v1/rules?id=x", ""},
			{"POST", "/api/v1/join-tokens", ""},
			{"DELETE", "/api/v1/nodes/n2", ""},
		} {
			a := f.want(tt.status, call.method, call.path, call.body)
			if a.code(t) != tt.code || strings.Contains(string(a.body), "/secret") {
				t.Errorf("%s %s with %v = %s, want code %s", call.method, call.path, tt.err, a.body, tt.code)
			}
		}
	}
}

func TestBodyRules(t *testing.T) {
	f := newFixture(t, loopback)
	const valid = `{"service":"users","port":9100}`
	plain := func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }
	f.want(http.StatusUnsupportedMediaType, "POST", "/api/v1/services", valid, plain)
	f.want(http.StatusUnsupportedMediaType, "POST", "/api/v1/services", nil)
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", `{"service":"users","port":9100,"extra":1}`)
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", valid+valid)
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", valid+"]")
	f.want(http.StatusBadRequest, "POST", "/api/v1/services", `{`)
	f.want(http.StatusRequestEntityTooLarge, "POST", "/api/v1/services", `{"service":"`+strings.Repeat("a", 70<<10)+`"}`)
	f.want(http.StatusCreated, "POST", "/api/v1/services", valid,
		func(r *http.Request) { r.Header.Set("Content-Type", "application/json; charset=utf-8") })
}

func TestUnknownRoutes(t *testing.T) {
	f := newFixture(t, loopback)
	if code := f.want(http.StatusNotFound, "GET", "/api/v1/nope", nil).code(t); code != "not_found" {
		t.Errorf("code = %s", code)
	}
	a := f.want(http.StatusMethodNotAllowed, "POST", "/api/v1/status", nil)
	if a.header.Get("Allow") != "GET" || a.code(t) != "method_not_allowed" {
		t.Errorf("answer = %v %s", a.header, a.body)
	}
}

func TestConfigIsMasked(t *testing.T) {
	const hash = "$2a$10$abcdefghijklmnopqrstuuABCDEFGHIJKLMNOPQRSTUVWXYZ01234"
	f := newFixture(t, loopback)
	f.Config = []byte("# my node\nnode:\n  name: laptop-a # keep\n# old: " + hash + "\ndashboard:\n  password_hash: " + hash +
		"\nextra: &x plain-secret\nother:\n  password_hash: *x\nhook: GET https://user:pw@example.com/x\n")
	a := f.want(http.StatusOK, "GET", "/api/v1/config", nil)
	if ct := a.header.Get("Content-Type"); !strings.HasPrefix(ct, "text/yaml") {
		t.Errorf("content type = %s", ct)
	}
	body := string(a.body)
	for _, secret := range []string{hash, "plain-secret", "user:pw"} {
		if strings.Contains(body, secret) {
			t.Errorf("config shows %q:\n%s", secret, body)
		}
	}
	for _, kept := range []string{"# my node", "name: laptop-a # keep"} {
		if !strings.Contains(body, kept) {
			t.Errorf("config lost %q:\n%s", kept, body)
		}
	}
	f.Config = []byte("password_hash: [broken")
	if a := f.want(http.StatusInternalServerError, "GET", "/api/v1/config", nil); strings.Contains(string(a.body), "broken") {
		t.Errorf("the answer quotes the file: %s", a.body)
	}
}

// TestNoSecretsInAnswers reads everything that can be read.
func TestNoSecretsInAnswers(t *testing.T) {
	f := newFixture(t, public)
	f.login()
	f.Config = []byte("node:\n  name: laptop-a\n")
	must(t, f.Client.CreateToken(t.Context(), "stored-token-hash", time.Now().Add(time.Minute)))
	f.putWaiting()
	var all bytes.Buffer
	for _, path := range []string{
		"session", "status", "nodes", "nodes/n2/removal-check", "services", "traffic", "rules", "config",
		"requests", "mesh-requests", "events", "idempotency", "faults", "tasks", "tasks/t1",
	} {
		a := f.want(http.StatusOK, "GET", "/api/v1/"+path, nil)
		all.Write(a.body)
		if cc := a.header.Get("Cache-Control"); cc != "no-store" {
			t.Errorf("%s: Cache-Control = %q", path, cc)
		}
	}
	conn := f.dial()
	all.Write(conn.read())
	for _, secret := range []string{
		controltest.GossipKey, controltest.CAKey, "Z29zc2lwLWtleS10aGF0", "Y2EtcHJpdmF0ZS1rZXkt", // the keys in base64
		"stored-token-hash", fullKey, "fingerprint-", "$2a$", "owner_session", "session-secret",
	} {
		if strings.Contains(all.String(), secret) {
			t.Errorf("an answer contains %q", secret)
		}
	}
}

func TestStatic(t *testing.T) {
	f := newFixture(t, public) // static files need no login
	for _, path := range []string{"/", "/index.html", "/nodes", "/idempotency"} {
		a := f.want(http.StatusOK, "GET", path, nil)
		if !strings.HasPrefix(a.header.Get("Content-Type"), "text/html") || a.header.Get("Cache-Control") != "no-cache" {
			t.Errorf("%s: headers = %v", path, a.header)
		}
	}
	a := f.want(http.StatusOK, "GET", "/", nil)
	for header, want := range map[string]string{
		"X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
	} {
		if got := a.header.Get(header); got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
	csp := a.header.Get("Content-Security-Policy")
	if !strings.Contains(csp, "default-src 'none'") || strings.Contains(csp, "unsafe") {
		t.Errorf("CSP = %q", csp)
	}
	_, rest, ok := strings.Cut(string(a.body), `src="/assets/`)
	if !ok {
		t.Fatalf("the start page loads no script: %s", a.body)
	}
	script, _, _ := strings.Cut(rest, `"`)
	if cc := f.want(http.StatusOK, "GET", "/assets/"+script, nil).header.Get("Cache-Control"); !strings.Contains(cc, "immutable") {
		t.Errorf("Cache-Control of a hashed file = %q", cc)
	}
	f.want(http.StatusNotFound, "GET", "/assets/missing.js", nil)
	f.want(http.StatusMethodNotAllowed, "POST", "/", nil)
}

func TestNewChecksOptions(t *testing.T) {
	m, err := controltest.NewMesh(t.Context(), "n1", "laptop-a")
	must(t, err)
	if _, err := control.New(m.Options(public)); err == nil {
		t.Error("a public address without a password hash was accepted")
	}
	opts := m.Options(loopback)
	opts.Store = nil
	if _, err := control.New(opts); err == nil || !strings.Contains(err.Error(), "Store") {
		t.Errorf("missing store: err = %v", err)
	}
}
