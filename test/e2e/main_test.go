//go:build e2e

package e2e

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

func TestMain(m *testing.M) {
	code := m.Run()
	harness.RemoveBuilds()
	os.Exit(code)
}

// mesh is a cluster with one copy of the payments service per listed node. The
// copies share a ledger, as they would share a payment provider.
type mesh struct {
	*harness.Cluster
	ledger   *harness.Ledger
	payments []*harness.Service // copy i runs next to node copyOn[i]
}

type meshOptions struct {
	nodes     int   // 3 if zero
	copyOn    []int // nodes with a copy; all nodes if nil
	configure func(i int, c *config.Config)
}

func newMesh(t *testing.T, o meshOptions) *mesh {
	t.Helper()
	if o.nodes == 0 {
		o.nodes = 3
	}
	if o.copyOn == nil {
		for i := range o.nodes {
			o.copyOn = append(o.copyOn, i)
		}
	}
	m := &mesh{ledger: harness.NewLedger()}
	for _, node := range o.copyOn {
		m.payments = append(m.payments, harness.NewService(t, "payments", fmt.Sprintf("payments-%d", node+1), m.ledger))
	}
	m.Cluster = harness.NewCluster(t, harness.Options{Nodes: o.nodes, Configure: func(i int, c *config.Config) {
		if at := slices.Index(o.copyOn, i); at >= 0 {
			c.Services = append(c.Services, m.payments[at].Entry())
		}
		if o.configure != nil {
			o.configure(i, c)
		}
	}})
	m.WaitRoutable(t, "payments", len(o.copyOn))
	return m
}

// allCopies applies f to every payments copy.
func (m *mesh) allCopies(f func(*harness.Service)) {
	for _, s := range m.payments {
		f(s)
	}
}

// alerts returns the notifications for key from all copies.
func (m *mesh) alerts(key string) []harness.Alert {
	var out []harness.Alert
	m.allCopies(func(s *harness.Service) { out = append(out, s.Alerts(key)...) })
	return out
}

// putRule stores a rule and waits until all running nodes know it.
func (m *mesh) putRule(t *testing.T, r core.Rule) {
	t.Helper()
	if err := m.Running()[0].API.PutRule(t.Context(), r); err != nil {
		t.Fatalf("put rule %s: %v", r.ID(), err)
	}
	harness.Eventually(t, harness.Patience, "the rule reaches every node", func() error {
		for _, n := range m.Running() {
			if err := hasRule(t, n, r.ID()); err != nil {
				return err
			}
		}
		return nil
	})
}

func hasRule(t *testing.T, n *harness.Node, id string) error {
	rules, err := n.API.Rules(t.Context())
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(rules, func(r core.Rule) bool { return r.ID() == id }) {
		return fmt.Errorf("%s does not list the rule %q", n.Name, id)
	}
	return nil
}

// chargeRule protects POST /payments/charge with both hooks.
func chargeRule() core.Rule {
	return core.Rule{
		Method: "POST", Path: "/payments/charge", IdempotencyKey: core.KeyRequired,
		Check:  &core.Hook{Method: "GET", Target: "/payments/status?key={key}"},
		Notify: &core.Hook{Method: "POST", Target: "/payments/alert"},
	}
}

func charge(key string) harness.Request {
	return harness.Request{Path: "/payments/charge", Key: key, Body: []byte(`{"amount":10}`)}
}

func (m *mesh) wantExecutions(t *testing.T, key string, want int) {
	t.Helper()
	if got := m.ledger.Executions(key); len(got) != want {
		t.Errorf("the service ran key %q %d times, want %d: %+v", key, len(got), want, got)
	}
}

// served returns an error unless a request was answered with 200.
func served(resp harness.Response, err error) error {
	if err != nil {
		return err
	}
	if resp.Status != 200 {
		return fmt.Errorf("got %s", resp)
	}
	return nil
}

func wantStatus(t *testing.T, resp harness.Response, status int) {
	t.Helper()
	if resp.Status != status || resp.MeshError() != "" {
		t.Fatalf("got %s, want a service response with status %d", resp, status)
	}
}

func wantMeshError(t *testing.T, resp harness.Response, status int, code string) {
	t.Helper()
	if resp.Status != status || resp.MeshError() != code {
		t.Fatalf("got %s, want %d with code %q", resp, status, code)
	}
}

// waitReplay repeats req through n until the saved response comes back.
func waitReplay(t *testing.T, n *harness.Node, req harness.Request) harness.Response {
	t.Helper()
	var resp harness.Response
	harness.Eventually(t, harness.Patience, "a repeat receives the saved response", func() (err error) {
		if resp, err = n.Try(t.Context(), req); err != nil {
			return err
		}
		if !resp.Replayed() {
			return fmt.Errorf("got %s", resp)
		}
		return nil
	})
	return resp
}

func waitArrival(t *testing.T, l *harness.Ledger, key string) {
	t.Helper()
	harness.Eventually(t, harness.Patience, "the request reaches the service", func() error {
		if l.Arrivals(key) == 0 {
			return errors.New("it has not arrived")
		}
		return nil
	})
}

func waitDead(t *testing.T, observers []*harness.Node, dead *harness.Node) {
	t.Helper()
	harness.Eventually(t, harness.Patience, dead.Name+" is declared dead", func() error {
		for _, n := range observers {
			if err := n.CheckLiveness(t.Context(), dead.ID, core.Dead); err != nil {
				return err
			}
		}
		return nil
	})
}

func status(t *testing.T, n *harness.Node) harness.Status {
	t.Helper()
	st, err := n.API.Status(t.Context())
	if err != nil {
		t.Fatalf("status of %s: %v", n.Name, err)
	}
	return st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// async sends req in the background and returns where to wait for the answer.
func async(t *testing.T, n *harness.Node, req harness.Request) <-chan answer {
	out := make(chan answer, 1)
	go func() {
		resp, err := n.Try(t.Context(), req)
		out <- answer{resp, err}
	}()
	return out
}

type answer struct {
	resp harness.Response
	err  error
}
