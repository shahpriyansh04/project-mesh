package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// bench holds what the phases share.
type bench struct {
	opts    options
	k6      *k6 // nil if k6 is not installed
	nginx   string
	results *Results
	meta    func() Meta
}

// echo serves the service under test on count ports. It does next to nothing,
// so that the way to it dominates the measurement.
func echo(tb harness.TB, count int) []int {
	tb.Helper()
	reply, err := json.Marshal(map[string]string{"id": "p-1", "status": "accepted", "note": "a small reply of a typical JSON service"})
	if err != nil {
		tb.Fatalf("encode the reply: %v", err)
	}
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(reply) // the client may be gone
		})}
	tb.Cleanup(func() { _ = server.Close() }) // nothing depends on it any more
	var ports []int
	for range count {
		port, err := harness.FreePort()
		if err != nil {
			tb.Fatalf("%v", err)
		}
		var lc net.ListenConfig
		l, err := lc.Listen(tb.Context(), "tcp", local(port))
		if err != nil {
			tb.Fatalf("start the echo service: %v", err)
		}
		go func() { _ = server.Serve(l) }() // ends when the server is closed
		ports = append(ports, port)
	}
	return ports
}

func local(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

func entry(name string, port int) config.Service {
	return config.Service{Name: name, Address: "127.0.0.1", Port: port, HealthPath: "/health"}
}

// newCluster starts nodes with the default settings of the mesh.
func newCluster(tb harness.TB, nodes int, services map[int][]config.Service) *harness.Cluster {
	tb.Helper()
	return harness.NewCluster(tb, harness.Options{Nodes: nodes, Configure: func(i int, c *config.Config) {
		node, listen := c.Node, c.Listen
		*c = config.Default()
		c.Node, c.Listen, c.Services = node, listen, services[i]
	}})
}

func (b *bench) load(tb harness.TB, s loadSpec) Load {
	tb.Helper()
	l, err := b.k6.run(tb.Context(), s)
	if err != nil {
		tb.Fatalf("%v", err)
	}
	return l
}

// target is one way to reach the echo service.
type target struct {
	id, name string
	url      string
	keyed    bool
	mesh     bool
}

// targets starts a cluster with a copy of the service next to node 1 ("echo")
// and one next to node 2 ("far"), and Nginx if it is installed.
func (b *bench) targets(tb harness.TB) ([]target, *harness.Cluster) {
	tb.Helper()
	port := echo(tb, 1)[0]
	c := newCluster(tb, 3, map[int][]config.Service{0: {entry("echo", port)}, 1: {entry("far", port)}})
	c.WaitRoutable(tb, "echo", 1)
	c.WaitRoutable(tb, "far", 1)
	proxy := c.Nodes[0].ProxyURL()
	out := []target{{id: rowDirect, name: "Direct call", url: "http://" + local(port) + "/charge"}}
	if b.nginx != "" {
		out = append(out, target{id: rowNginx, name: "Nginx", url: startNginx(tb, b.nginx, port) + "/charge"})
	}
	return append(out,
		target{id: rowLocal, name: "Mesh, copy on the same node", url: proxy + "/echo/charge", mesh: true},
		target{id: rowRemote, name: "Mesh, copy on another node", url: proxy + "/far/charge", mesh: true},
		target{id: rowProtected, name: "Mesh, protected, copy on the same node", url: proxy + "/echo/charge", keyed: true, mesh: true},
	), c
}

func (b *bench) latency(tb harness.TB) {
	targets, _ := b.targets(tb)
	out := &Latency{Meta: b.meta(), Rate: b.opts.rate, Seconds: b.opts.duration.Seconds()}
	for _, t := range targets {
		out.Rows = append(out.Rows, LatencyRow{ID: t.id, Name: t.name})
	}
	for range b.opts.rounds { // rounds take turns, so that slow drifts hit all rows
		for i, t := range targets {
			l := b.load(tb, loadSpec{
				Targets: []string{t.url}, Method: http.MethodPost, Rate: b.opts.rate, Duration: b.opts.duration, Keyed: t.keyed,
			})
			tb.Logf("  %-40s p50 %.2f ms, p99 %.2f ms", t.name, l.P50, l.P99)
			out.Rows[i].Rounds = append(out.Rows[i].Rounds, l)
		}
	}
	b.results.Latency = out
}

func (b *bench) throughput(tb harness.TB) {
	targets, c := b.targets(tb)
	out := &Throughput{Meta: b.meta(), Clients: b.opts.vus, Seconds: b.opts.duration.Seconds()}
	for _, t := range targets {
		row := ThroughputRow{Name: t.name}
		usage := sample(tb.Context(), c.Nodes)
		row.Load = b.load(tb, loadSpec{
			Targets: []string{t.url}, Method: http.MethodPost, VUs: b.opts.vus, Duration: b.opts.duration, Keyed: t.keyed,
		})
		used, err := usage.stop(tb.Context())
		if err != nil {
			tb.Logf("  CPU and memory are not measured: %v", err)
		} else if t.mesh {
			row.Usage = used
		}
		tb.Logf("  %-40s %.0f requests/s, p99 %.2f ms", t.name, row.Load.RPS, row.Load.P99)
		out.Rows = append(out.Rows, row)
	}
	b.results.Throughput = out
}

const (
	loadBeforeKill = 4 * time.Second // includes the start of k6
	loadAfterKill  = 11 * time.Second
	recoveryRate   = 100
)

func (b *bench) recovery(tb harness.TB) {
	port := echo(tb, 1)[0]
	copies := map[int][]config.Service{}
	for i := range 3 {
		copies[i] = []config.Service{entry("echo", port)}
	}
	c := newCluster(tb, 3, copies)
	out := &Recovery{Meta: b.meta(), Rate: recoveryRate}
	for i := range b.opts.rounds {
		for _, keyed := range []bool{false, true} {
			c.WaitConverged(tb)
			c.WaitRoutable(tb, "echo", 3)
			trial, err := b.killLeader(tb, c, keyed, filepath.Join(b.k6.dir, fmt.Sprintf("recovery-%d-%t.json", i, keyed)))
			if err != nil {
				tb.Fatalf("%v", err)
			}
			tb.Logf("  %s: %.2f s, %d of %d requests failed", trial.Load, trial.Seconds, trial.Failed, trial.Total)
			out.Trials = append(out.Trials, trial)
		}
	}
	b.results.Recovery = out
}

// killLeader kills the leader while k6 sends requests to the other two nodes,
// then restarts it.
func (b *bench) killLeader(tb harness.TB, c *harness.Cluster, keyed bool, points string) (Trial, error) {
	leader := c.Leader(tb)
	spec := loadSpec{
		Method: http.MethodGet, Rate: recoveryRate, Duration: loadBeforeKill + loadAfterKill, Keyed: keyed, Points: points,
	}
	trial := Trial{Load: "unprotected GET"}
	if keyed {
		spec.Method, trial.Load = http.MethodPost, "protected POST"
	}
	for _, n := range c.Others(leader) {
		spec.Targets = append(spec.Targets, n.ProxyURL()+"/echo/charge")
	}
	type outcome struct {
		load Load
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		l, err := b.k6.run(tb.Context(), spec)
		done <- outcome{l, err}
	}()
	time.Sleep(loadBeforeKill)
	killed := time.Now()
	err := leader.Kill()
	got := <-done
	if err := errors.Join(err, got.err); err != nil {
		return Trial{}, err
	}
	leader.Restart(tb)

	file, err := os.Open(points) //nolint:gosec // written by k6 into our directory
	if err != nil {
		return Trial{}, fmt.Errorf("read k6 points: %w", err)
	}
	defer func() { _ = file.Close() }() // only read
	f, err := failuresSince(file, killed)
	if err != nil {
		return Trial{}, err
	}
	trial.Failed, trial.Total = f.Count, got.load.Requests
	if f.Count > 0 {
		trial.Seconds = f.Last.Sub(killed).Seconds()
		if f.End.Sub(f.Last) < time.Second {
			return Trial{}, fmt.Errorf("%s: requests still failed at the end of the load, %.1f s after the kill", trial.Load, trial.Seconds)
		}
	}
	return trial, nil
}

// memory returns the mean and maximum resident memory of the nodes.
func memory(ctx context.Context, tb harness.TB, nodes []*harness.Node) (mean, peak float64) {
	for _, n := range nodes {
		mb, err := rssMB(ctx, n.PID())
		if err != nil {
			tb.Logf("  memory is not measured: %v", err)
			return 0, 0
		}
		mean += mb / float64(len(nodes))
		peak = max(peak, mb)
	}
	return mean, peak
}

func (b *bench) scaleRow(tb harness.TB, c *harness.Cluster, services int, urls []string) ScaleRow {
	tb.Helper()
	spec := loadSpec{Targets: urls, Method: http.MethodPost, Rate: b.opts.rate, Duration: b.opts.duration}
	row := ScaleRow{Services: services, Nodes: len(c.Nodes), Unkeyed: b.load(tb, spec)}
	spec.Keyed = true
	protected := b.load(tb, spec)
	row.Protected = &protected
	row.MeanRSS, row.MaxRSS = memory(tb.Context(), tb, c.Nodes)
	tb.Logf("  %d services, %d nodes: p99 %.2f ms, protected %.2f ms, %.0f MB per node",
		services, len(c.Nodes), row.Unkeyed.P99, protected.P99, row.MeanRSS)
	return row
}

func (b *bench) serviceScale(tb harness.TB) {
	ports := echo(tb, slices.Max(b.opts.services))
	c := newCluster(tb, 3, nil)
	out := &Scale{Meta: b.meta(), Rate: b.opts.rate}
	var urls []string
	for _, count := range b.opts.services {
		for i := len(urls); i < count; i++ {
			name := fmt.Sprintf("service-%d", i+1)
			if _, err := c.Nodes[0].API.RegisterCopy(tb.Context(), c.Nodes[i%3].ID, name, ports[i]); err != nil {
				tb.Fatalf("register service %d: %v", i+1, err)
			}
			urls = append(urls, c.Nodes[0].ProxyURL()+"/"+name+"/charge")
		}
		waitAllRoutable(tb, c, count)
		out.Rows = append(out.Rows, b.scaleRow(tb, c, count, urls))
	}
	b.results.ServiceScale = out
}

// waitAllRoutable waits until every node can route to count services.
func waitAllRoutable(tb harness.TB, c *harness.Cluster, count int) {
	tb.Helper()
	harness.Eventually(tb, 2*harness.Patience, "all services are routable", func() error {
		for _, n := range c.Nodes {
			services, err := n.API.Services(tb.Context())
			if err != nil {
				return err
			}
			ready := 0
			for _, s := range services {
				if slices.ContainsFunc(s.Copies, func(c harness.CopyInfo) bool { return c.Routable }) {
					ready++
				}
			}
			if ready != count {
				return fmt.Errorf("%s can route to %d of %d services", n.Name, ready, count)
			}
		}
		return nil
	})
}

func (b *bench) nodeScale(tb harness.TB) {
	port := echo(tb, 1)[0]
	copies := map[int][]config.Service{}
	for i := range slices.Max(b.opts.nodes) {
		copies[i] = []config.Service{entry("echo", port)}
	}
	c := newCluster(tb, b.opts.nodes[0], copies)
	out := &Scale{Meta: b.meta(), Rate: b.opts.rate}
	for _, count := range b.opts.nodes {
		for len(c.Nodes) < count {
			c.AddNode(tb)
		}
		c.WaitConverged(tb)
		c.WaitRoutable(tb, "echo", count)
		var urls []string
		for _, n := range c.Nodes {
			urls = append(urls, n.ProxyURL()+"/echo/charge")
		}
		out.Rows = append(out.Rows, b.scaleRow(tb, c, 1, urls))
	}
	b.results.NodeScale = out
}
