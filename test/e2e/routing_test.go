//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

func unkeyed(method, tag string) harness.Request {
	return harness.Request{Method: method, Path: "/payments/charge?tag=" + tag}
}

// F4: an unhealthy copy stops receiving traffic and returns after recovery.
func TestF4HealthChecks(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	bad := m.payments[1]
	shunned := func(want int) {
		t.Helper()
		m.WaitRoutable(t, "payments", want)
		before := bad.Arrivals()
		for i := range 12 {
			wantStatus(t, m.Nodes[i%3].Send(t, unkeyed("POST", "x")), 200)
		}
		if got := bad.Arrivals() - before; (got > 0) != (want == 3) {
			t.Errorf("with %d routable copies the copy in question got %d requests", want, got)
		}
	}

	bad.SetHealthy(false)
	shunned(2)
	bad.SetHealthy(true)
	shunned(3)
	bad.Crash()
	shunned(2)
	must(t, bad.Start())
	shunned(3)
}

// F5: a service reaches another service on another node through its local node.
func TestF5ServiceToService(t *testing.T) {
	t.Parallel()
	ledger := harness.NewLedger()
	payments := harness.NewService(t, "payments", "payments", ledger)
	orders := harness.NewService(t, "orders", "orders", ledger)
	c := harness.NewCluster(t, harness.Options{Configure: harness.Services(map[int][]config.Service{
		0: {orders.Entry()}, 2: {payments.Entry()},
	})})
	c.WaitRoutable(t, "payments", 1)
	c.WaitRoutable(t, "orders", 1)
	client := &http.Client{Timeout: harness.Patience}
	orders.Handle("POST /place", func(w http.ResponseWriter, r *http.Request) {
		resp, err := harness.SendTo(r.Context(), client, c.Nodes[0].ProxyURL(), harness.Request{Path: "/payments/charge?tag=order"})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.WriteHeader(resp.Status)
		_, _ = w.Write(resp.Body)
	})
	for _, n := range c.Nodes {
		resp := n.Send(t, harness.Request{Path: "/orders/place"})
		wantStatus(t, resp, 200)
		if resp.Reply().Copy != "payments" {
			t.Errorf("through %s: got %s, want the answer of payments", n.Name, resp)
		}
	}
	if got := len(ledger.Executions("tag:order")); got != 3 {
		t.Errorf("payments ran %d times, want 3", got)
	}
}

// F5: details of a forwarded request, for a local and a remote copy.
func TestF5Passthrough(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 2, copyOn: []int{0}})
	s := m.payments[0]
	s.Handle("PUT /echo", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sum := sha256.Sum256(body)
		w.Header().Add("X-Multi", "one")
		w.Header().Add("X-Multi", "two")
		w.Header().Set("X-Got", r.Header.Get("X-Custom"))
		w.Header().Set("X-Sum", hex.EncodeToString(sum[:]))
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write(body)
	})
	big := bytes.Repeat([]byte("0123456789abcdef"), 5<<20/16)
	sum := sha256.Sum256(big)
	for i, n := range m.Nodes {
		t.Run([]string{"local", "remote"}[i], func(t *testing.T) {
			resp := n.Send(t, harness.Request{
				Method: "PUT", Path: "/payments/echo", Body: big, Header: http.Header{"X-Custom": {"v 1"}},
			})
			wantStatus(t, resp, http.StatusTeapot)
			if !bytes.Equal(resp.Body, big) || resp.Header.Get("X-Sum") != hex.EncodeToString(sum[:]) {
				t.Errorf("a 5 MB body changed on the way: got %d bytes back", len(resp.Body))
			}
			if got := resp.Header.Values("X-Multi"); len(got) != 2 || resp.Header.Get("X-Got") != "v 1" {
				t.Errorf("headers changed on the way: %v", resp.Header)
			}
			got := n.Send(t, harness.Request{Method: "GET", Path: "/payments/a%2Fb/c%20d?tag=1&q=x%26y&q=z"}).Reply()
			if got.Method != http.MethodGet || got.Path != "/a%2Fb/c%20d" || got.Query != "tag=1&q=x%26y&q=z" {
				t.Errorf("the service saw %s %s?%s", got.Method, got.Path, got.Query)
			}
			if resp := n.Send(t, harness.Request{Method: "HEAD", Path: "/payments/x?tag=head"}); resp.Status != 200 || len(resp.Body) != 0 {
				t.Errorf("HEAD: %s", resp)
			}
		})
	}
}

// F5: healthy copies take turns.
func TestF5RoundRobin(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	for _, n := range m.Nodes {
		counts := map[string]int{}
		for range 30 {
			resp := n.Send(t, unkeyed("GET", "rr"))
			wantStatus(t, resp, 200)
			counts[resp.Reply().Copy]++
		}
		for _, s := range m.payments {
			if counts[s.Copy] < 8 || counts[s.Copy] > 12 { // health checks and hooks do not take a turn
				t.Errorf("30 requests through %s were spread as %v, want about 10 each", n.Name, counts)
				break
			}
		}
	}
}

// F5: GET and HEAD are retried once on another copy, writes are not.
func TestF5Retries(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	broken := m.payments[0]
	broken.SetBehavior(harness.Behavior{Fault: harness.DropAfterActing})

	for i := range 9 {
		for _, method := range []string{"GET", "HEAD"} {
			tag := fmt.Sprintf("%s%d", method, i)
			wantStatus(t, m.Nodes[i%3].Send(t, unkeyed(method, tag)), 200)
			if got := m.ledger.Arrivals("tag:" + tag); got > 2 {
				t.Errorf("%s was sent %d times, want at most one retry", method, got)
			}
		}
	}

	failed := 0
	for i := range 18 {
		tag := fmt.Sprintf("post%d", i)
		resp := m.Nodes[i%3].Send(t, unkeyed("POST", tag))
		if resp.Status != 200 {
			wantMeshError(t, resp, 502, "upstream_error")
			failed++
		}
		if got := m.ledger.Arrivals("tag:" + tag); got != 1 {
			t.Errorf("a POST without a key was sent %d times", got)
		}
	}
	if failed == 0 {
		t.Error("no POST met the broken copy")
	}

	m.allCopies(func(s *harness.Service) { s.SetBehavior(harness.Behavior{Fault: harness.DropAfterActing}) })
	wantMeshError(t, m.Nodes[0].Send(t, unkeyed("GET", "all")), 502, "upstream_error")
	if got := m.ledger.Arrivals("tag:all"); got != 2 {
		t.Errorf("a GET that always fails was sent %d times, want 2", got)
	}
}

// F5: the errors of the proxy.
func TestF5Errors(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{nodes: 2, configure: func(_ int, c *config.Config) {
		c.Proxy.RequestTimeout = config.Duration(time.Second)
	}})
	n := m.Nodes[1]
	t.Run("timeout", func(t *testing.T) {
		m.allCopies(func(s *harness.Service) { s.SetBehavior(harness.Behavior{Before: 3 * time.Second}) })
		start := time.Now()
		wantMeshError(t, n.Send(t, unkeyed("POST", "slow")), 504, "timeout")
		if d := time.Since(start); d < 900*time.Millisecond {
			t.Errorf("the timeout came after %s, want 1s", d)
		}
	})
	t.Run("unknown service", func(t *testing.T) {
		wantMeshError(t, n.Send(t, harness.Request{Path: "/nobody/x"}), 404, "unknown_service")
	})
	t.Run("no healthy copy", func(t *testing.T) {
		m.allCopies(func(s *harness.Service) { s.SetHealthy(false) })
		m.WaitRoutable(t, "payments", 0)
		wantMeshError(t, n.Send(t, unkeyed("GET", "none")), 503, "no_healthy_copy")
		wantMeshError(t, n.Send(t, charge("none")), 503, "no_healthy_copy")
		m.allCopies(func(s *harness.Service) { s.SetHealthy(true); s.SetBehavior(harness.Behavior{}) })
		m.WaitRoutable(t, "payments", 2)
		wantStatus(t, n.Send(t, charge("none")), 200) // the key can be used again
		m.wantExecutions(t, "none", 1)
	})
}

// F12: with 20 services, every request reaches the service it names, from
// every node.
func TestF12TwentyServices(t *testing.T) {
	t.Parallel()
	const count = 20
	ledger := harness.NewLedger()
	entries := map[int][]config.Service{}
	name := func(i int) string { return fmt.Sprintf("service-%02d", i) }
	for i := range count {
		for _, node := range []int{i % 3, (i + 1) % 3} {
			s := harness.NewService(t, name(i), fmt.Sprintf("%s-on-%d", name(i), node), ledger)
			entries[node] = append(entries[node], s.Entry())
		}
	}
	c := harness.NewCluster(t, harness.Options{Configure: harness.Services(entries)})
	for i := range count {
		c.WaitRoutable(t, name(i), 2)
	}
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			for _, n := range c.Nodes {
				for _, key := range []string{"", fmt.Sprintf("%s-%s", name(i), n.Name)} {
					resp, err := n.Try(t.Context(), harness.Request{Path: "/" + name(i) + "/work", Key: key})
					if err != nil || resp.Status != 200 || resp.Reply().Service != name(i) || resp.Reply().Path != "/work" {
						t.Errorf("%s through %s: %s, %v", name(i), n.Name, resp, err)
					}
				}
			}
		})
	}
	wg.Wait()
}

// The recovery target of the PRD: under 5 s after one node fails. The leader is
// killed because that also costs an election. Not parallel, so that the
// machine is not busy with other clusters.
func TestRecoveryUnderFiveSeconds(t *testing.T) {
	m := newMesh(t, meshOptions{})
	victim := m.Leader(t)
	survivors := m.Others(victim)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var mu sync.Mutex
	lastFailure := map[string]time.Time{}
	detail := map[string]string{}
	served := map[string]int{}
	var wg sync.WaitGroup
	client := func(kind string, w int, request func(i int) harness.Request) {
		for i := 0; ctx.Err() == nil; i++ {
			resp, err := survivors[(i+w)%2].Try(ctx, request(i))
			mu.Lock()
			switch {
			case ctx.Err() != nil: // the end of the test, not a failure
			case err != nil || resp.Status != 200:
				lastFailure[kind], detail[kind] = time.Now(), fmt.Sprintf("%s, %v", resp, err)
			default:
				served[kind]++
			}
			mu.Unlock()
			time.Sleep(10 * time.Millisecond) // pace of the load
		}
	}
	for w := range 2 {
		wg.Go(func() { client("unkeyed", w, func(int) harness.Request { return unkeyed("GET", "load") }) })
		wg.Go(func() {
			client("keyed", w, func(i int) harness.Request { return charge(fmt.Sprintf("r-%d-%d", w, i)) })
		})
	}
	time.Sleep(time.Second) // load before the failure
	killed := time.Now()
	must(t, victim.Kill())
	time.Sleep(12 * time.Second) // long enough to see failures after the target
	cancel()
	wg.Wait()
	for _, kind := range []string{"unkeyed", "keyed"} {
		if served[kind] < 50 {
			t.Errorf("only %d %s requests were served", served[kind], kind)
		}
		recovery := max(0, lastFailure[kind].Sub(killed))
		t.Logf("%s requests recovered after %s", kind, recovery)
		if recovery > 5*time.Second {
			t.Errorf("%s requests still failed %s after the node was killed: %s", kind, recovery, detail[kind])
		}
	}
	if _, duplicates := m.ledger.Totals(); len(duplicates) > 1 { // the tag of the unkeyed load repeats
		t.Errorf("requests ran twice: %v", duplicates)
	}
}

// F10: a cart kept in the memory of each copy is reported, a shared one is not.
func TestF10EndpointCheck(t *testing.T) {
	t.Parallel()
	a := harness.NewService(t, "shop", "shop-a", harness.NewLedger())
	b := harness.NewService(t, "shop", "shop-b", harness.NewLedger())
	c := harness.NewCluster(t, harness.Options{Configure: harness.Services(map[int][]config.Service{
		0: {a.Entry()}, 1: {b.Entry()},
	})})
	c.WaitRoutable(t, "shop", 2)
	check := map[string]any{
		"service": "shop", "confirm_test_data": true,
		"steps": []map[string]any{
			{"method": "DELETE", "path": "/cart"},
			{"method": "POST", "path": "/cart/items", "body": json.RawMessage(`{"item":"apple"}`)},
			{"method": "GET", "path": "/cart"},
		},
	}
	run := func() (harness.EndpointReport, error) {
		var report harness.EndpointReport
		err := c.Nodes[2].API.Do(t.Context(), "POST", "/api/v1/endpoint-checks", check, &report)
		return report, err
	}

	shared := &harness.Cart{}
	a.AddCart(shared)
	b.AddCart(shared)
	if report, err := run(); err != nil || !report.Consistent || len(report.Findings) != 0 {
		t.Errorf("shared cart: %+v, %v", report, err)
	}

	a.AddCart(&harness.Cart{})
	b.AddCart(&harness.Cart{})
	report, err := run()
	must(t, err)
	if report.Consistent || len(report.Findings) == 0 || report.Findings[0].Step != 2 || report.Findings[0].Path != "/cart" {
		t.Errorf("the planted cart bug was not reported for step 2: %+v", report)
	}

	check["confirm_test_data"] = false
	if _, err := run(); harness.AsAPIError(err) == nil || harness.AsAPIError(err).Status != 400 {
		t.Errorf("a check without confirmation must be refused with 400, got %v", err)
	}
}
