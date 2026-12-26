package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/fault"
)

// Results is the content of results.json. A nil part has not been measured.
type Results struct {
	Machine      Machine            `json:"machine"`
	Latency      *Latency           `json:"latency,omitempty"`
	Throughput   *Throughput        `json:"throughput,omitempty"`
	Recovery     *Recovery          `json:"recovery,omitempty"`
	ServiceScale *Scale             `json:"service_scale,omitempty"`
	NodeScale    *Scale             `json:"node_scale,omitempty"`
	Faults       *fault.Summary     `json:"faults,omitempty"`
	Steps        *Steps             `json:"steps,omitempty"`
	Takeover     *Takeover          `json:"takeover,omitempty"`
	TaskFaults   *fault.TaskSummary `json:"task_faults,omitempty"`
	// Problems says why a part is missing, by phase.
	Problems map[string]string `json:"problems,omitempty"`
}

// Machine describes where everything ran.
type Machine struct {
	OS       string  `json:"os"`
	Arch     string  `json:"arch"`
	CPU      string  `json:"cpu"`
	Cores    int     `json:"cores"`
	MemoryGB float64 `json:"memory_gb"`
	Go       string  `json:"go"`
	K6       string  `json:"k6"`
	Nginx    string  `json:"nginx"`
}

// Meta says when and with which code a part was measured.
type Meta struct {
	MeasuredAt time.Time `json:"measured_at"`
	Commit     string    `json:"commit"`
}

// Latency compares ways to reach the same service at a fixed request rate.
type Latency struct {
	Meta
	Rate    int          `json:"requests_per_second"`
	Seconds float64      `json:"seconds_per_round"`
	Rows    []LatencyRow `json:"rows"`
}

// LatencyRow is one way to reach the service.
type LatencyRow struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Rounds []Load `json:"rounds"`
}

// Latency row IDs.
const (
	rowDirect    = "direct"
	rowNginx     = "nginx"
	rowLocal     = "mesh-local"
	rowRemote    = "mesh-remote"
	rowProtected = "mesh-protected"
)

// median returns the median of one value over the rounds.
func (r LatencyRow) median(value func(Load) float64) float64 {
	values := make([]float64, 0, len(r.Rounds))
	for _, l := range r.Rounds {
		values = append(values, value(l))
	}
	return median(values)
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(values))
	if n := len(s); n%2 == 0 {
		return (s[n/2-1] + s[n/2]) / 2
	}
	return s[len(s)/2]
}

func p50(l Load) float64 { return l.P50 }
func p99(l Load) float64 { return l.P99 }

// row returns a row by ID.
func (l *Latency) row(id string) (LatencyRow, bool) {
	if l == nil {
		return LatencyRow{}, false
	}
	i := slices.IndexFunc(l.Rows, func(r LatencyRow) bool { return r.ID == id && len(r.Rounds) > 0 })
	if i < 0 {
		return LatencyRow{}, false
	}
	return l.Rows[i], true
}

// addedP99 returns how much later the 99th percentile of a row is than that of
// the direct call.
func (l *Latency) addedP99(id string) (float64, bool) {
	row, ok := l.row(id)
	direct, okDirect := l.row(rowDirect)
	return row.median(p99) - direct.median(p99), ok && okDirect
}

// Throughput is measured with a fixed number of clients that never pause.
type Throughput struct {
	Meta
	Clients int             `json:"clients"`
	Seconds float64         `json:"seconds"`
	Rows    []ThroughputRow `json:"rows"`
}

// ThroughputRow is one way to reach the service. Usage is empty for rows that
// do not involve the mesh, or if it could not be read.
type ThroughputRow struct {
	Name  string  `json:"name"`
	Load  Load    `json:"load"`
	Usage []Usage `json:"usage,omitempty"`
}

// Recovery is measured by killing the leader under load.
type Recovery struct {
	Meta
	Rate   int     `json:"requests_per_second"`
	Trials []Trial `json:"trials"`
}

// Trial is one killed leader.
type Trial struct {
	Load string `json:"load"`
	// Seconds from the kill to the end of the last failed request; 0 if none failed.
	Seconds float64 `json:"recovery_seconds"`
	Failed  int     `json:"failed_requests"`
	Total   int     `json:"requests"`
}

// Steps compares the steps of an agent task with protected requests. One client
// sends both in turn, each after the answer to the one before.
type Steps struct {
	Meta
	PerRound int `json:"requests_per_round"`
	// Rows use the IDs of the latency rows, and rowStep.
	Rows []LatencyRow `json:"rows"`
}

const rowStep = "agent-step"

// added returns the median over the rounds of one value of a step, minus that
// of a protected request.
func (s *Steps) added(value func(Load) float64) (float64, bool) {
	if s == nil {
		return 0, false
	}
	rows := &Latency{Rows: s.Rows}
	step, ok := rows.row(rowStep)
	protected, okProtected := rows.row(rowProtected)
	return step.median(value) - protected.median(value), ok && okProtected
}

// Takeover is measured by killing the machine of an agent between two steps.
type Takeover struct {
	Meta
	Trials []TakeoverTrial `json:"trials"`
}

// TakeoverTrial is one killed machine.
type TakeoverTrial struct {
	Role    string  `json:"role"` // of the killed node in Raft
	Seconds float64 `json:"seconds"`
}

func (t *Takeover) worst() (float64, bool) {
	if t == nil || len(t.Trials) == 0 {
		return 0, false
	}
	worst := 0.0
	for _, trial := range t.Trials {
		worst = max(worst, trial.Seconds)
	}
	return worst, true
}

// Scale is latency and memory for growing numbers of services or nodes.
type Scale struct {
	Meta
	Rate int        `json:"requests_per_second"`
	Rows []ScaleRow `json:"rows"`
}

// ScaleRow is one cluster size.
type ScaleRow struct {
	Services  int   `json:"services"`
	Nodes     int   `json:"nodes"`
	Unkeyed   Load  `json:"unkeyed"`
	Protected *Load `json:"protected,omitempty"`
	// Memory in megabytes over all nodes; 0 if it could not be read.
	MeanRSS float64 `json:"mean_rss_mb"`
	MaxRSS  float64 `json:"max_rss_mb"`
}

// loadResults returns earlier results, so that phases can be run one by one.
// Results of another machine are dropped, because they must not be mixed.
func loadResults(path string, m Machine) (Results, error) {
	fresh := Results{Machine: m, Problems: map[string]string{}}
	raw, err := os.ReadFile(path) //nolint:gosec // the developer names the file
	if errors.Is(err, fs.ErrNotExist) {
		return fresh, nil
	}
	if err != nil {
		return Results{}, fmt.Errorf("read earlier results: %w", err)
	}
	var old Results
	if err := json.Unmarshal(raw, &old); err != nil {
		return Results{}, fmt.Errorf("decode earlier results %s: %w", path, err)
	}
	if old.Machine != m {
		return fresh, nil
	}
	if old.Problems == nil {
		old.Problems = map[string]string{}
	}
	return old, nil
}

func writeFile(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil { //nolint:gosec // published results
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

func (r Results) write(path string) error {
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode results: %w", err)
	}
	return writeFile(path, append(raw, '\n'))
}

// output runs a command and returns its trimmed output, or "" if it fails.
func output(ctx context.Context, name string, args ...string) string {
	if name == "" {
		return ""
	}
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput() //nolint:gosec // fixed commands
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func currentCommit(ctx context.Context) string {
	commit := output(ctx, "git", "rev-parse", "--short", "HEAD")
	if commit != "" && output(ctx, "git", "status", "--porcelain", "--untracked-files=no", "--", "*.go") != "" {
		commit += " with local changes"
	}
	return cmp.Or(commit, "unknown")
}

func describeMachine(ctx context.Context, k6Path, nginxPath string) Machine {
	m := Machine{
		OS: runtime.GOOS, Arch: runtime.GOARCH, Cores: runtime.NumCPU(), Go: runtime.Version(),
		K6: cmp.Or(firstLine(output(ctx, k6Path, "version")), "not installed"),
		Nginx: cmp.Or(strings.TrimPrefix(firstLine(output(ctx, nginxPath, "-v")), "nginx version: "),
			"not installed"),
	}
	switch runtime.GOOS {
	case "linux":
		cpu, _ := os.ReadFile("/proc/cpuinfo") // unknown is shown as such
		m.CPU = field(string(cpu), "model name")
		mem, _ := os.ReadFile("/proc/meminfo") // unknown is shown as such
		kb, _ := strconv.ParseFloat(strings.TrimSuffix(field(string(mem), "MemTotal"), " kB"), 64)
		m.MemoryGB = kb / (1 << 20)
	case "darwin":
		m.CPU = output(ctx, "sysctl", "-n", "machdep.cpu.brand_string")
		b, _ := strconv.ParseFloat(output(ctx, "sysctl", "-n", "hw.memsize"), 64)
		m.MemoryGB = b / (1 << 30)
	}
	m.CPU = cmp.Or(m.CPU, "unknown")
	m.MemoryGB = float64(int(m.MemoryGB*10+0.5)) / 10
	return m
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// field returns the value of the first "name : value" line.
func field(text, name string) string {
	for line := range strings.Lines(text) {
		if key, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(key) == name {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
