package main

import (
	"bufio"
	"bytes"
	"context"
	_ "embed" // for the k6 script
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

//go:embed load.js
var loadScript []byte

// Load is what k6 measured during one run. Times are in milliseconds and do
// not include connection setup.
type Load struct {
	Requests int     `json:"requests"`
	Failed   int     `json:"failed"`
	RPS      float64 `json:"requests_per_second"`
	Mean     float64 `json:"mean_ms"`
	P50      float64 `json:"p50_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
}

// loadSpec describes one k6 run. Rate and VUs exclude each other: a fixed
// arrival rate measures latency, a fixed number of clients throughput.
type loadSpec struct {
	Targets  []string
	Method   string
	Rate     int
	VUs      int
	Duration time.Duration
	Keyed    bool
	// Points is an optional file for one JSON line per measurement.
	Points string
}

type k6 struct {
	path   string
	dir    string
	script string
	runs   int
}

func newK6(path, dir string) (*k6, error) {
	script := filepath.Join(dir, "load.js")
	if err := os.WriteFile(script, loadScript, 0o600); err != nil {
		return nil, fmt.Errorf("write the k6 script: %w", err)
	}
	return &k6{path: path, dir: dir, script: script}, nil
}

func (k *k6) run(ctx context.Context, s loadSpec) (Load, error) {
	k.runs++
	summary := filepath.Join(k.dir, fmt.Sprintf("summary-%d.json", k.runs))
	args := []string{"run", "--quiet", "--no-usage-report", "--log-output", "stderr", "--address", ""}
	if s.Points != "" {
		args = append(args, "--out", "json="+s.Points)
	}
	env := []string{
		"TARGETS=" + strings.Join(s.Targets, ","), "METHOD=" + s.Method,
		"DURATION=" + s.Duration.String(), "SUMMARY=" + summary,
	}
	if s.Rate > 0 {
		env = append(env, "RATE="+strconv.Itoa(s.Rate))
	} else {
		env = append(env, "VUS="+strconv.Itoa(s.VUs))
	}
	if s.Keyed {
		env = append(env, fmt.Sprintf("KEY_PREFIX=b%d-%d", time.Now().UnixNano(), k.runs))
	}
	ctx, cancel := context.WithTimeout(ctx, s.Duration+time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, k.path, append(args, k.script)...) //nolint:gosec // k6 as installed by the developer
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return Load{}, fmt.Errorf("run k6: %w: %s", err, tail(out.String()))
	}
	raw, err := os.ReadFile(summary) //nolint:gosec // written by k6 into our directory
	if err != nil {
		return Load{}, fmt.Errorf("read the k6 summary: %w", err)
	}
	return parseSummary(raw)
}

func tail(s string) string { return strings.TrimSpace(s[max(0, len(s)-1500):]) }

func parseSummary(raw []byte) (Load, error) {
	var m map[string]struct {
		Values map[string]float64 `json:"values"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return Load{}, fmt.Errorf("decode the k6 summary: %w", err)
	}
	reqs, duration := m["http_reqs"].Values, m["http_req_duration"].Values
	if reqs["count"] == 0 {
		return Load{}, errors.New("k6 made no requests")
	}
	return Load{
		Requests: int(reqs["count"]), RPS: reqs["rate"],
		// http_req_failed is a rate of the condition "failed", so its passes are the failures.
		Failed: int(m["http_req_failed"].Values["passes"]),
		Mean:   duration["avg"], P50: duration["med"], P99: duration["p(99)"], Max: duration["max"],
	}, nil
}

// failures is the time span of failed requests after an event.
type failures struct {
	Last  time.Time // zero if no request failed after the event
	Count int
	End   time.Time // last request of the run
}

// failuresSince reads the k6 points and finds the failed requests that ended
// after the event.
func failuresSince(r io.Reader, event time.Time) (failures, error) {
	var f failures
	lines := bufio.NewScanner(r)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		var p struct {
			Type   string `json:"type"`
			Metric string `json:"metric"`
			Data   struct {
				Time  time.Time `json:"time"`
				Value float64   `json:"value"`
			} `json:"data"`
		}
		if !bytes.Contains(lines.Bytes(), []byte(`"http_req_failed"`)) {
			continue
		}
		if err := json.Unmarshal(lines.Bytes(), &p); err != nil {
			return failures{}, fmt.Errorf("decode k6 point: %w", err)
		}
		if p.Type != "Point" {
			continue
		}
		if p.Data.Time.After(f.End) {
			f.End = p.Data.Time
		}
		if p.Data.Value > 0 && p.Data.Time.After(event) {
			f.Count++
			if p.Data.Time.After(f.Last) {
				f.Last = p.Data.Time
			}
		}
	}
	if err := lines.Err(); err != nil {
		return failures{}, fmt.Errorf("read k6 points: %w", err)
	}
	if f.End.IsZero() {
		return failures{}, errors.New("k6 recorded no requests")
	}
	return f, nil
}
