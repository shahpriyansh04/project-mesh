package proxy

import (
	"io"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// BenchmarkLatency compares a direct call with calls through the mesh. Run it
// with: go test -run '^$' -bench Latency ./internal/proxy
func BenchmarkLatency(b *testing.B) {
	for _, tt := range []struct {
		name string
		node core.NodeID
	}{{"direct", ""}, {"local", nodeA}, {"remote", nodeB}} {
		b.Run(tt.name, func(b *testing.B) {
			m := newMesh(b, 30*time.Second)
			url := m.ingress.URL + "/users/"
			if tt.node == "" {
				id := m.add(nodeA, "users", text("ok"))
				c, _ := m.store.Copy(id)
				url = "http://" + c.HostPort() + "/"
			} else {
				m.add(tt.node, "users", text("ok"))
			}
			client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
			defer client.CloseIdleConnections()
			var mu sync.Mutex
			var all []time.Duration
			b.ReportAllocs()
			b.SetParallelism(4)
			b.RunParallel(func(pb *testing.PB) {
				var own []time.Duration
				for pb.Next() {
					start := time.Now()
					resp, err := client.Get(url)
					if err != nil {
						b.Error(err)
						return
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					own = append(own, time.Since(start))
				}
				mu.Lock()
				defer mu.Unlock()
				all = append(all, own...)
			})
			slices.Sort(all)
			b.ReportMetric(float64(all[len(all)/2].Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(all[len(all)*99/100].Microseconds())/1000, "p99-ms")
		})
	}
}
