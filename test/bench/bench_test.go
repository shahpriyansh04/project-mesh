package main

import (
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/fault"
)

func sampleResults() Results {
	meta := Meta{MeasuredAt: time.Date(2027, 3, 7, 12, 0, 0, 0, time.UTC), Commit: "abc1234"}
	rounds := func(p50, p99 float64) []Load {
		return []Load{
			{Requests: 100, P50: p50, P99: p99}, {Requests: 100, P50: p50 + 1, P99: 500}, {Requests: 100, P50: p50 - 0.1, P99: p99 - 0.2},
		}
	}
	return Results{
		Machine: Machine{OS: "linux", Arch: "amd64", CPU: "Test CPU", Cores: 4, MemoryGB: 16, Go: "go1", K6: "k6 v1", Nginx: "nginx/1"},
		Latency: &Latency{Meta: meta, Rate: 200, Seconds: 8, Rows: []LatencyRow{
			{ID: rowDirect, Name: "Direct call", Rounds: rounds(0.2, 1)},
			{ID: rowLocal, Name: "Mesh, copy on the same node", Rounds: rounds(0.5, 3)},
			{ID: rowRemote, Name: "Mesh, copy on another node", Rounds: rounds(0.9, 5)},
			{ID: rowProtected, Name: "Mesh, protected", Rounds: rounds(4, 16)},
		}},
		Throughput: &Throughput{Meta: meta, Clients: 32, Seconds: 8, Rows: []ThroughputRow{
			{Name: "Nginx", Load: Load{Requests: 10, RPS: 20000}},
			{Name: "Mesh", Load: Load{Requests: 10, RPS: 9000}, Usage: []Usage{{Node: "node-1", Role: "leader", CPUPercent: 151, PeakRSS: 42}}},
		}},
		Recovery: &Recovery{Meta: meta, Rate: 100, Trials: []Trial{
			{Load: "unprotected GET", Total: 1500}, {Load: "protected POST", Seconds: 6.25, Failed: 90, Total: 1500},
		}},
		Faults: &fault.Summary{Runs: 100, Passed: 100, Linearizable: 100, Faults: map[string]int{"kill leader": 12}},
		Steps: &Steps{Meta: meta, PerRound: 500, Rows: []LatencyRow{
			{ID: rowProtected, Name: "Protected request", Rounds: rounds(2, 4)},
			{ID: rowStep, Name: "Step", Rounds: rounds(5, 9)},
		}},
		Takeover:   &Takeover{Meta: meta, Trials: []TakeoverTrial{{Role: "leader", Seconds: 8.5}, {Role: "follower", Seconds: 7}}},
		TaskFaults: &fault.TaskSummary{Runs: 20, Passed: 20, Tasks: 160, States: map[string]int{"waiting_outcome": 3}},
		Problems:   map[string]string{"services": "services: k6 crashed\nlong output"},
	}
}

func TestReport(t *testing.T) {
	got := report(sampleResults())
	for _, want := range []string{
		"one machine", "Test CPU, 4 cores",
		"| Recovery after one node fails | under 5 s | 6.2 s (worst trial) | **missed** |",
		"| Duplicate executions of keyed requests | 0 in 100 fault runs | 0 in 100 fault runs | met |",
		"| Added p99 latency, unprotected request | under 10 ms | 2.00 ms local, 4.00 ms remote | met |",
		"15.00 ms over a direct call, 13.00 ms over an unprotected request",
		"| Direct call | 0.20 ms | 1.00 ms |  |  | 0 of 300 |",
		"| Nginx | not measured | not measured | not measured | not measured |  |",
		"| Nginx | 20000 |",
		"| Mesh | node-1 | leader | 151 % | 42 MB |",
		"| 1 | unprotected GET | no failed request | 0 of 1500 |",
		"## Scale: services\n\nNot measured. services: k6 crashed\n\n",
		"## Scale: nodes\n\nNot measured.\n\n",
		"| kill leader | 12 |",
		"commit abc1234",
		"| Takeover after an agent’s machine dies | under 10 s | 8.5 s (worst trial) | met |",
		"| Repeated side effects of agent steps | 0 in 100 fault runs | 0 in 20 fault runs | met so far, fewer runs than the target |",
		"| Added p99 latency per step | report it | 5.00 ms over a protected request |",
		"| Step | 5.00 ms | 9.00 ms | 3.00 ms | 5.00 ms | 0 of 300 |",
		"| 2 | follower | 7 s |",
		"| waiting outcome | 3 |",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report misses %q", want)
		}
	}
	if t.Failed() {
		t.Log(got)
	}
}

// Without measurements the report must not contain a number that looks like one.
func TestReportWithoutMeasurements(t *testing.T) {
	got := report(Results{})
	if n := strings.Count(got, "| not measured |"); n != 7 {
		t.Errorf("%d targets are shown as not measured, want 7", n)
	}
	if n := strings.Count(got, "Not measured."); n != 10 {
		t.Errorf("%d sections are shown as not measured, want 10", n)
	}
	if strings.Contains(got, "0.00 ms") || strings.Contains(got, "| met") {
		t.Errorf("the report invents results:\n%s", got)
	}
}

func TestResultsAreKeptForTheSameMachineOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results", "results.json")
	want := sampleResults()
	if err := want.write(path); err != nil {
		t.Fatal(err)
	}
	got, err := loadResults(path, want.Machine)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, %v", got, err)
	}
	other := want.Machine
	other.CPU = "Another CPU"
	if got, err := loadResults(path, other); err != nil || got.Latency != nil || got.Machine != other {
		t.Errorf("results of another machine were kept: %+v, %v", got, err)
	}
	if got, err := loadResults(path+".missing", other); err != nil || got.Problems == nil {
		t.Errorf("a first run: %+v, %v", got, err)
	}
}

func TestParseSummary(t *testing.T) {
	got, err := parseSummary([]byte(`{
		"http_reqs": {"type":"counter","values":{"count":1200,"rate":199.5}},
		"http_req_failed": {"type":"rate","values":{"rate":0.01,"passes":12,"fails":1188}},
		"http_req_duration": {"type":"trend","values":{"avg":1.5,"med":1.2,"p(99)":4.5,"max":9}}}`))
	want := Load{Requests: 1200, Failed: 12, RPS: 199.5, Mean: 1.5, P50: 1.2, P99: 4.5, Max: 9}
	if err != nil || got != want {
		t.Errorf("got %+v, %v, want %+v", got, err, want)
	}
	if _, err := parseSummary([]byte(`{}`)); err == nil {
		t.Error("a summary without requests must be an error, not a row of zeros")
	}
}

func TestFailuresSince(t *testing.T) {
	kill := time.Date(2027, 3, 7, 12, 0, 4, 0, time.UTC)
	points := `{"type":"Metric","metric":"http_req_failed","data":{"name":"http_req_failed"}}
{"type":"Point","metric":"http_req_failed","data":{"time":"2027-03-07T12:00:01Z","value":1,"tags":{}}}
{"type":"Point","metric":"http_reqs","data":{"time":"2027-03-07T12:00:09Z","value":1,"tags":{}}}
{"type":"Point","metric":"http_req_failed","data":{"time":"2027-03-07T12:00:06.5+00:00","value":1,"tags":{}}}
{"type":"Point","metric":"http_req_failed","data":{"time":"2027-03-07T12:00:05Z","value":1,"tags":{}}}
{"type":"Point","metric":"http_req_failed","data":{"time":"2027-03-07T12:00:08Z","value":0,"tags":{}}}
`
	got, err := failuresSince(strings.NewReader(points), kill)
	if err != nil || got.Count != 2 || got.Last.Sub(kill) != 2500*time.Millisecond || got.End.Sub(kill) != 4*time.Second {
		t.Errorf("got %+v, %v", got, err)
	}
	if _, err := failuresSince(strings.NewReader(""), kill); err == nil {
		t.Error("a file without requests must be an error")
	}
}

func TestParseCPUTime(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"0:01.25": 1250 * time.Millisecond, "00:01:05": 65 * time.Second, "2-03:00:01": 51*time.Hour + time.Second,
	} {
		if got, err := parsePSTime(in); err != nil || got != want {
			t.Errorf("parsePSTime(%q) = %s, %v, want %s", in, got, err, want)
		}
	}
	got, err := parseProcStat("42 (odd) name) S 1 42 42 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 9 0 100 1 2")
	if err != nil || got != 3*time.Second {
		t.Errorf("parseProcStat = %s, %v, want 3s", got, err)
	}
	for _, in := range []string{"", "x:y", "1:2:3:4"} {
		if _, err := parsePSTime(in); err == nil {
			t.Errorf("parsePSTime(%q) must fail", in)
		}
	}
}

func TestUsageOfThisProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no ps")
	}
	if _, err := cpuTime(t.Context(), os.Getpid()); err != nil {
		t.Error(err)
	}
	if mb, err := rssMB(t.Context(), os.Getpid()); err != nil || mb < 1 || mb > 10000 {
		t.Errorf("memory %.1f MB, %v", mb, err)
	}
}

func TestParseFlags(t *testing.T) {
	o, err := parseFlags(nil)
	if err != nil || len(o.phases) != len(allPhases) || !reflect.DeepEqual(o.nodes, []int{3, 5, 7, 9}) {
		t.Errorf("defaults: %+v, %v", o, err)
	}
	for _, args := range [][]string{{"-phases", "latency,typo"}, {"-node-counts", "5,3"}, {"-rounds", "0"}, {"-service-counts", "x"}} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("%v must be refused", args)
		}
	}
}

func TestSamples(t *testing.T) {
	var s samples
	for i := range 101 {
		s.times = append(s.times, time.Duration(101-i)*time.Millisecond)
	}
	s.measure(func() bool { return false })
	s.times = s.times[:101] // the last one only counts as failed
	if got := s.load(); got.Requests != 101 || got.Failed != 1 || got.P50 != 51 || got.P99 != 100 || got.Max != 101 || got.Mean != 51 {
		t.Errorf("got %+v", got)
	}
	if got := (&samples{}).load(); got != (Load{}) {
		t.Errorf("without samples: %+v", got)
	}
}
