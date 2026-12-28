// Command devserver runs the control API with fake data, for work on the
// dashboard without a cluster:
//
//	go run ./internal/control/devserver -nodes 3
//	cd web && npm run dev
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const configYAML = `# laptop-a, the first node
node:
  name: laptop-a
  data_dir: ./data
  advertise: 192.168.1.10
listen:
  proxy: 127.0.0.1:8080
  control: 127.0.0.1:8081
dashboard:
  password_hash: $2a$10$abcdefghijklmnopqrstuuABCDEFGHIJKLMNOPQRSTUVWXYZ01234
rules:
  POST /payments:
    idempotency_key: required
    on_unknown:
      check: GET /payments/status?key={key}
      notify: POST /alerts/payment-unknown
`

var serviceNames = []string{
	"payments", "orders", "users", "alerts", "cart", "catalog", "checkout", "delivery", "email", "exports",
	"feature-flags", "geocoder", "inventory", "invoices", "media", "notifications", "pricing", "ratings",
	"recommendations", "refunds", "search", "sessions", "tax", "warehouse",
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8081", "listen address")
	nodes := flag.Int("nodes", 3, "number of nodes")
	password := flag.String("password", "", "ask for this password, as on a non-loopback address")
	decisions := flag.String("decision-password", "", "ask for this password before a decision, as on a loopback address")
	empty := flag.Bool("empty", false, "a new cluster without services, rules or traffic")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, *addr, *nodes, *password, *decisions, *empty); err != nil {
		log.Print(err)
	}
}

func run(ctx context.Context, addr string, nodes int, password, decisions string, empty bool) error {
	mesh, err := controltest.NewMesh(ctx, "a41c09e27b", "laptop-a")
	if err != nil {
		return err
	}
	mesh.Config, mesh.DrainTime, mesh.CheckEndpoint = []byte(configYAML), 4*time.Second, checkEndpoint
	if !empty {
		if err := fill(ctx, mesh, nodes); err != nil {
			return err
		}
		startLoad(ctx, mesh)
		go traffic(ctx, mesh)
		go runTasks(ctx, mesh)
	}
	opts := mesh.Options(addr)
	opts.Log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	if password != "" {
		opts.Listen = "0.0.0.0:0"
	}
	if secret := cmp.Or(password, decisions); secret != "" {
		hash, err := bcrypt.GenerateFromPassword([]byte(secret), bcrypt.MinCost)
		if err != nil {
			return fmt.Errorf("hash password: %w", err)
		}
		opts.PasswordHash = string(hash)
	}
	server, err := control.New(opts)
	if err != nil {
		return fmt.Errorf("create control server: %w", err)
	}
	httpServer := &http.Server{Addr: addr, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second}
	stopped := context.AfterFunc(ctx, func() {
		_ = server.Close()     // always returns nil
		_ = httpServer.Close() // the process ends anyway
	})
	defer stopped()
	log.Printf("dashboard with fake data on http://%s", addr)
	if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

func nodeID(i int) core.NodeID { return core.NodeID(fmt.Sprintf("%010x", 0x5b2f190c+i*0x3a7d1191)) }

func fill(ctx context.Context, mesh *controltest.Mesh, nodes int) error {
	self := mesh.Consensus.Status().ID
	ids := []core.NodeID{self}
	voters := 3
	if nodes > 10 {
		voters = 5
	}
	for i := 1; i < nodes; i++ {
		name := fmt.Sprintf("node-%02d", i+1)
		if i < 3 {
			name = "laptop-" + string(rune('a'+i))
		}
		host := fmt.Sprintf("192.168.1.%d", 10+i)
		n := core.Node{
			ID: nodeID(i), Name: name, PeerAddr: host + ":7443", GossipAddr: host + ":7946",
			Version: "0.1.0", JoinedAt: time.Now().Add(-time.Duration(50-i) * time.Hour).UTC(),
		}
		if err := mesh.AddNode(ctx, n, i < voters); err != nil {
			return err
		}
		ids = append(ids, n.ID)
	}
	for i, id := range ids {
		mesh.Membership.Set(id, core.Alive, time.Now().Add(-time.Duration(i+2)*time.Hour))
	}
	if nodes > 2 {
		mesh.Membership.Set(ids[2], core.Dead, time.Now().Add(-94*time.Second))
	}
	if nodes > 10 {
		mesh.Membership.Set(ids[7], core.Suspected, time.Now().Add(-3*time.Second))
		mesh.Membership.Set(ids[23%nodes], core.Dead, time.Now().Add(-time.Hour))
	}
	mesh.Consensus.Update(func(st *core.RaftStatus) { st.Term, st.LastIndex, st.SnapshotIdx = 4, 18240, 16384 })
	if err := fillServices(ctx, mesh, ids); err != nil {
		return err
	}
	return fillTasks(ctx, mesh, ids)
}

func fillServices(ctx context.Context, mesh *controltest.Mesh, ids []core.NodeID) error {
	for i, name := range serviceNames {
		for c := range 1 + (i+1)%3 {
			healthy := name != "tax" && (name != "orders" || c > 0)
			if _, err := mesh.AddCopy(ctx, ids[(i+c)%len(ids)], name, 9001+i*10+c, healthy); err != nil {
				return err
			}
		}
	}
	rules := []core.Rule{
		{Method: "POST", Path: "/payments", IdempotencyKey: core.KeyRequired,
			Check:  &core.Hook{Method: "GET", Target: "/payments/status?key={key}"},
			Notify: &core.Hook{Method: "POST", Target: "/alerts/payment-unknown"}},
		{Method: "POST", Path: "/orders/*", IdempotencyKey: core.KeyOptional},
		{Method: "POST", Path: "/refunds", IdempotencyKey: core.KeyRequired,
			Notify: &core.Hook{Method: "POST", Target: "/alerts/refund-unknown"}},
	}
	for _, r := range rules {
		if err := mesh.Client.PutRule(ctx, r); err != nil {
			return fmt.Errorf("set rules: %w", err)
		}
	}
	dead := ids[min(2, len(ids)-1)]
	for i, r := range []struct{ service, path, key, reason string }{
		{"payments", "/", "pay-7f31c2", "the node handling the request died"},
		{"refunds", "/", "rf-20270104-118", "the service closed the connection before it answered"},
		{"orders", "/new", "9b1c7a4e-55d0", "the service did not answer in time"},
	} {
		key := core.RecordKey{Service: r.service, Method: "POST", Path: r.path, Key: r.key}
		if err := mesh.AddUnknown(ctx, key, fmt.Sprintf("attempt-%d", i), dead, r.reason); err != nil {
			return err
		}
	}
	return nil
}

// traffic publishes made-up events until ctx ends.
func traffic(ctx context.Context, mesh *controltest.Mesh) {
	mesh.Events.Publish(events.TypeGossip, "laptop-c is suspected: no answer to 3 probes")
	mesh.Events.Publish(events.TypeGossip, "laptop-c is dead")
	mesh.Events.Publish(events.TypeRaft, "laptop-a became leader in term 4")
	mesh.Events.Publish(events.TypeHealth, "orders on laptop-b (127.0.0.1:9011) failed 3 checks and left routing")
	mesh.Events.Publish(events.TypeIdempotency, "outcome of POST /payments is unknown; running the check hook")
	mesh.Events.Publish(events.TypeCluster, "laptop-b joined as a voter")
	copies := mesh.Store.Copies()
	for range 45 {
		mesh.Events.PublishRequest(request(mesh, copies))
	}
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			mesh.Events.PublishRequest(request(mesh, copies))
			if nodes := mesh.Store.Nodes(); len(nodes) > 1 {
				mesh.Traffic.Log(nodes[rand.IntN(len(nodes))].ID).PublishRequest(request(mesh, copies)) //nolint:gosec // made-up data
			}
			mesh.Consensus.Update(func(st *core.RaftStatus) {
				st.LastIndex++
				st.CommitIndex, st.AppliedIndex = st.LastIndex, st.LastIndex
			})
			if rand.IntN(20) == 0 { //nolint:gosec // made-up data
				mesh.Events.Publish(events.TypeRaft, "snapshot written up to index "+fmt.Sprint(mesh.Consensus.Status().LastIndex))
			}
		}
	}
}

func request(mesh *controltest.Mesh, copies []core.ServiceCopy) events.Request {
	c := copies[rand.IntN(len(copies))] //nolint:gosec // made-up data
	for mesh.Membership.Liveness(c.NodeID) != core.Alive {
		c = copies[rand.IntN(len(copies))] //nolint:gosec // made-up data
	}
	r := events.Request{Service: c.Service, Copy: c.ID, DurationMS: 1 + rand.ExpFloat64()*18, //nolint:gosec // made-up data
		Method: "GET", Path: "/" + c.Service + "/" + fmt.Sprint(rand.IntN(900)), Status: http.StatusOK} //nolint:gosec // made-up data
	switch n := rand.IntN(20); { //nolint:gosec // made-up data
	case n == 0:
		r.Status, r.Copy, r.DurationMS = http.StatusServiceUnavailable, "", 0.4
	case n == 1:
		r.Retried = true
	case n == 2:
		r.Status = http.StatusNotFound
	case n < 7:
		r.Method, r.Status, r.Protected, r.State = "POST", http.StatusCreated, true, core.RecordCompleted
	case n == 7:
		r.Method, r.Status, r.Protected, r.Replayed, r.State = "POST", http.StatusCreated, true, true, core.RecordCompleted
		r.Copy, r.DurationMS = "", 0.7
	case n == 8:
		r.Method, r.Status, r.Protected, r.State = "POST", http.StatusBadGateway, true, core.RecordUnknown
	}
	return r
}

func checkEndpoint(ctx context.Context, service string, _ []control.CheckStep) (control.CheckResult, error) {
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
		return control.CheckResult{}, fmt.Errorf("check %s: %w", service, ctx.Err())
	}
	if service != "cart" {
		return control.CheckResult{Consistent: true}, nil
	}
	return control.CheckResult{Findings: []control.CheckFinding{{
		Step: 1, Path: "/cart", Detail: "copy on laptop-b answered 200 {\"items\":[]}, a single copy answered 200 {\"items\":[\"book\"]}",
	}}}, nil
}
