//go:build e2e

package main

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestLoadGenerator checks k6 and Nginx as the benchmarks use them, without a mesh.
func TestLoadGenerator(t *testing.T) {
	k6Path, nginxPath := find("k6"), find("nginx")
	if k6Path == "" || nginxPath == "" {
		t.Skip("k6 and Nginx are needed")
	}
	generator, err := newK6(k6Path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	port := echo(t, 1)[0]
	for name, url := range map[string]string{
		"direct": "http://" + local(port), "nginx": startNginx(t, nginxPath, port),
	} {
		points := filepath.Join(t.TempDir(), "points.json")
		start := time.Now()
		got, err := generator.run(t.Context(), loadSpec{
			Targets: []string{url + "/charge"}, Method: http.MethodPost, Rate: 100, Duration: 2 * time.Second, Keyed: true, Points: points,
		})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.Requests < 150 || got.Failed != 0 || got.P50 <= 0 || got.P99 < got.P50 {
			t.Errorf("%s: %+v", name, got)
		}
		file, err := os.Open(points)
		if err != nil {
			t.Fatal(err)
		}
		f, err := failuresSince(file, start)
		_ = file.Close()
		if err != nil || f.Count != 0 || f.End.Before(start) {
			t.Errorf("%s: failures %+v, %v", name, f, err)
		}
	}
	unreachable, err := generator.run(t.Context(), loadSpec{
		Targets: []string{"http://127.0.0.1:1/"}, Method: http.MethodGet, VUs: 1, Duration: time.Second,
	})
	if err != nil || unreachable.Failed != unreachable.Requests {
		t.Errorf("an unreachable target: %+v, %v", unreachable, err)
	}
}
