package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// Usage is what one process consumed during a load.
type Usage struct {
	Node       string  `json:"node"`
	Role       string  `json:"role"`
	CPUPercent float64 `json:"cpu_percent"` // 100 is one core
	PeakRSS    float64 `json:"peak_rss_mb"`
}

// errNoUsage is returned on Windows, which has no ps.
var errNoUsage = errors.New("CPU and memory are read with ps, which Windows does not have")

// cpuTime returns the processor time a process has used. ps rounds it to whole
// seconds on Linux, so /proc is read there.
func cpuTime(ctx context.Context, pid int) (time.Duration, error) {
	if runtime.GOOS == "linux" {
		raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
		if err != nil {
			return 0, fmt.Errorf("read CPU time: %w", err)
		}
		return parseProcStat(string(raw))
	}
	out, err := ps(ctx, "time=", pid)
	if err != nil {
		return 0, err
	}
	return parsePSTime(out)
}

// parseProcStat adds utime and stime, which follow the command name in
// parentheses. Linux reports them in 1/100 s on every platform Go supports.
func parseProcStat(stat string) (time.Duration, error) {
	_, rest, ok := strings.Cut(stat[max(0, strings.LastIndex(stat, ")")):], ") ")
	fields := strings.Fields(rest)
	if !ok || len(fields) < 13 {
		return 0, fmt.Errorf("unexpected /proc stat line %q", stat)
	}
	user, err1 := strconv.ParseInt(fields[11], 10, 64)
	system, err2 := strconv.ParseInt(fields[12], 10, 64)
	if err := errors.Join(err1, err2); err != nil {
		return 0, fmt.Errorf("read CPU time: %w", err)
	}
	return time.Duration(user+system) * 10 * time.Millisecond, nil
}

// parsePSTime reads "[[dd-]hh:]mm:ss[.cc]".
func parsePSTime(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	days, clock, ok := strings.Cut(s, "-")
	if !ok {
		days, clock = "0", s
	}
	d, err := strconv.Atoi(days)
	if err != nil {
		return 0, fmt.Errorf("read CPU time %q: %w", s, err)
	}
	total := float64(d) * 24
	parts := strings.Split(clock, ":")
	if len(parts) == 2 {
		parts = append([]string{"0"}, parts...)
	}
	if len(parts) != 3 {
		return 0, fmt.Errorf("read CPU time: unexpected format %q", s)
	}
	for i, p := range parts {
		v, err := strconv.ParseFloat(p, 64)
		if err != nil {
			return 0, fmt.Errorf("read CPU time %q: %w", s, err)
		}
		if i > 0 {
			total *= 60
		}
		total += v
	}
	return time.Duration(total * float64(time.Second)), nil
}

// rssMB returns the resident memory of a process in megabytes.
func rssMB(ctx context.Context, pid int) (float64, error) {
	out, err := ps(ctx, "rss=", pid)
	if err != nil {
		return 0, err
	}
	kb, err := strconv.ParseFloat(strings.TrimSpace(out), 64)
	if err != nil {
		return 0, fmt.Errorf("read memory: %w", err)
	}
	return kb / 1024, nil
}

func ps(ctx context.Context, field string, pid int) (string, error) {
	if runtime.GOOS == "windows" {
		return "", errNoUsage
	}
	out, err := exec.CommandContext(ctx, "ps", "-o", field, "-p", strconv.Itoa(pid)).Output() //nolint:gosec // fixed fields and our own process IDs
	if err != nil {
		return "", fmt.Errorf("ps -o %s: %w", field, err)
	}
	return string(out), nil
}

// sampler watches the nodes of a cluster while a load runs.
type sampler struct {
	nodes  []*harness.Node
	start  time.Time
	cpu    []time.Duration
	peak   []float64
	err    error
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func sample(ctx context.Context, nodes []*harness.Node) *sampler {
	s := &sampler{nodes: nodes, start: time.Now(), cpu: make([]time.Duration, len(nodes)), peak: make([]float64, len(nodes))}
	for i, n := range nodes {
		used, err := cpuTime(ctx, n.PID())
		if err != nil {
			s.err = err
		}
		s.cpu[i] = used
	}
	ctx, s.cancel = context.WithCancel(ctx)
	s.wg.Go(func() {
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			for i, n := range nodes {
				if mb, err := rssMB(ctx, n.PID()); err == nil {
					s.peak[i] = max(s.peak[i], mb)
				}
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
				return
			}
		}
	})
	return s
}

// stop ends the sampling and returns one entry per node.
func (s *sampler) stop(ctx context.Context) ([]Usage, error) {
	elapsed := time.Since(s.start)
	out := make([]Usage, len(s.nodes))
	for i, n := range s.nodes {
		used, err := cpuTime(ctx, n.PID())
		if err != nil {
			s.err = errors.Join(s.err, err)
			continue
		}
		role := ""
		if st, err := n.API.Status(ctx); err == nil {
			role = string(st.Role)
		}
		out[i] = Usage{Node: n.Name, Role: role, CPUPercent: 100 * float64(used-s.cpu[i]) / float64(elapsed)}
	}
	s.cancel()
	s.wg.Wait()
	for i := range out {
		if out[i].PeakRSS = s.peak[i]; s.peak[i] == 0 {
			s.err = errors.Join(s.err, fmt.Errorf("no memory sample of %s", s.nodes[i].Name))
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return out, nil
}
