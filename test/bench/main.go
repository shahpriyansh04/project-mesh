// Command bench measures the mesh and writes results/results.json and
// docs/RESULTS.md:
//
//	go run ./test/bench
//	go run ./test/bench -phases latency,recovery
//	go run ./test/bench -phases report
//
// It needs k6, except for the phases "steps" and "takeover", and Nginx for the comparison. Whatever cannot be measured is
// reported as such. Earlier results of phases that are not run are kept if they
// come from the same machine. The fault runs are made by test/fault:
//
//	FAULT_RUNS=100 FAULT_SUMMARY=results/faults.json TASK_FAULT_RUNS=0 go test -tags e2e -timeout 60m ./test/fault
//	TASK_FAULT_RUNS=100 TASK_FAULT_SUMMARY=results/task-faults.json go test -tags e2e -run TestTaskFaultRuns -timeout 120m ./test/fault
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/fault"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

type options struct {
	phases                                              []string
	resultsPath, reportPath, faultsPath, taskFaultsPath string
	k6Path, nginxPath                                   string
	duration                                            time.Duration
	rounds, rate, vus                                   int
	services, nodes                                     []int
}

var allPhases = []string{"latency", "throughput", "recovery", "services", "nodes", "steps", "takeover", "faults"}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	harness.RemoveBuilds()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "bench:", err) // nowhere else to report it
		os.Exit(1)
	}
}

func parseFlags(args []string) (options, error) {
	var o options
	f := flag.NewFlagSet("bench", flag.ContinueOnError)
	phases := f.String("phases", strings.Join(allPhases, ","), "phases to run; \"report\" only writes the report again")
	f.StringVar(&o.resultsPath, "results", "results/results.json", "file with the raw results")
	f.StringVar(&o.reportPath, "report", "docs/RESULTS.md", "file with the tables")
	f.StringVar(&o.faultsPath, "faults", "results/faults.json", "summary written by test/fault")
	f.StringVar(&o.taskFaultsPath, "task-faults", "results/task-faults.json", "summary of the runs for agent tasks, written by test/fault")
	f.StringVar(&o.k6Path, "k6", "k6", "k6 binary")
	f.StringVar(&o.nginxPath, "nginx", "nginx", "Nginx binary")
	f.DurationVar(&o.duration, "duration", 8*time.Second, "length of one load")
	f.IntVar(&o.rounds, "rounds", 3, "repetitions of the latency, recovery, step and takeover measurements")
	f.IntVar(&o.rate, "rate", 200, "requests per second when latency is measured")
	f.IntVar(&o.vus, "clients", 32, "clients when throughput is measured")
	services := f.String("service-counts", "1,20,100,200", "numbers of services, growing")
	nodes := f.String("node-counts", "3,5,7,9", "numbers of nodes, growing")
	if err := f.Parse(args); err != nil {
		return options{}, fmt.Errorf("parse flags: %w", err)
	}
	o.phases = strings.Split(*phases, ",")
	for _, p := range o.phases {
		if p != "report" && !slices.Contains(allPhases, p) {
			return options{}, fmt.Errorf("unknown phase %q, choose from %s, report", p, strings.Join(allPhases, ", "))
		}
	}
	if o.duration < time.Second || o.rounds < 1 || o.rate < 1 || o.vus < 1 {
		return options{}, errors.New("-duration must be at least 1s; -rounds, -rate and -clients at least 1")
	}
	var err1, err2 error
	o.services, err1 = growing(*services)
	o.nodes, err2 = growing(*nodes)
	return o, errors.Join(err1, err2)
}

// growing parses a list of growing positive numbers.
func growing(s string) ([]int, error) {
	var out []int
	for part := range strings.SplitSeq(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 1 || (len(out) > 0 && n <= out[len(out)-1]) {
			return nil, fmt.Errorf("%q is not a list of growing numbers", s)
		}
		out = append(out, n)
	}
	return out, nil
}

// find returns the path of a binary, or "" if it is not installed. Debian
// installs Nginx outside of the PATH of ordinary users.
func find(name string) string {
	for _, candidate := range []string{name, filepath.Join("/usr/sbin", name)} {
		if path, err := exec.LookPath(candidate); err == nil {
			return path
		}
	}
	return ""
}

func run(ctx context.Context, args []string) error {
	opts, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	root, err := harness.ModuleRoot()
	if err != nil {
		return err
	}
	for _, p := range []*string{&opts.resultsPath, &opts.reportPath, &opts.faultsPath, &opts.taskFaultsPath} {
		if !filepath.IsAbs(*p) {
			*p = filepath.Join(root, *p)
		}
	}
	k6Path, nginxPath := find(opts.k6Path), find(opts.nginxPath)
	results, err := loadResults(opts.resultsPath, describeMachine(ctx, k6Path, nginxPath))
	if err != nil {
		return err
	}
	b := &bench{opts: opts, nginx: nginxPath, results: &results}
	commit := currentCommit(ctx)
	b.meta = func() Meta { return Meta{MeasuredAt: time.Now().UTC(), Commit: commit} }
	if k6Path != "" {
		dir, err := os.MkdirTemp("", "mesh-bench-")
		if err != nil {
			return fmt.Errorf("create a temporary directory: %w", err)
		}
		defer func() { _ = os.RemoveAll(dir) }() // leftovers in the temp dir are harmless
		if b.k6, err = newK6(k6Path, dir); err != nil {
			return err
		}
	}
	failed := b.runPhases(ctx)
	return errors.Join(failed,
		results.write(opts.resultsPath), writeFile(opts.reportPath, []byte(report(results))))
}

// runPhases runs the selected phases. A phase that fails loses its earlier
// result, so that the report never shows a number the current code did not give.
func (b *bench) runPhases(ctx context.Context) error {
	var errs []error
	for _, phase := range []struct {
		name  string
		k6    bool // it needs k6
		run   func(harness.TB)
		clear func()
	}{
		{"latency", true, b.latency, func() { b.results.Latency = nil }},
		{"throughput", true, b.throughput, func() { b.results.Throughput = nil }},
		{"recovery", true, b.recovery, func() { b.results.Recovery = nil }},
		{"services", true, b.serviceScale, func() { b.results.ServiceScale = nil }},
		{"nodes", true, b.nodeScale, func() { b.results.NodeScale = nil }},
		{"steps", false, b.steps, func() { b.results.Steps = nil }},
		{"takeover", false, b.takeover, func() { b.results.Takeover = nil }},
	} {
		if !slices.Contains(b.opts.phases, phase.name) || ctx.Err() != nil {
			continue
		}
		phase.clear()
		delete(b.results.Problems, phase.name)
		_, _ = fmt.Fprintf(os.Stderr, "%s ...\n", phase.name) // progress only
		err := errors.New("k6 is not installed")
		if b.k6 != nil || !phase.k6 {
			err = harness.RunStandalone(ctx, phase.name, os.Stderr, phase.run)
		}
		if err != nil {
			b.results.Problems[phase.name] = err.Error()
			errs = append(errs, err)
		}
	}
	if slices.Contains(b.opts.phases, "faults") {
		errs = append(errs, b.readFaults())
	}
	return errors.Join(errs...)
}

func (b *bench) readFaults() error {
	b.results.Faults, b.results.TaskFaults = nil, nil
	return errors.Join(
		readSummary(b, "faults", "FAULT_SUMMARY", b.opts.faultsPath, fault.ReadSummary, &b.results.Faults),
		readSummary(b, "task faults", "TASK_FAULT_SUMMARY", b.opts.taskFaultsPath, fault.ReadTaskSummary, &b.results.TaskFaults),
	)
}

// readSummary sets out to a summary of test/fault, or notes why there is none.
func readSummary[T any](b *bench, problem, variable, path string, read func(string) (T, error), out **T) error {
	delete(b.results.Problems, problem)
	summary, err := read(path)
	if errors.Is(err, fs.ErrNotExist) {
		b.results.Problems[problem] = "Run the fault tests with " + variable + " set, then this command with `-phases faults`."
		return nil
	}
	if err != nil {
		b.results.Problems[problem] = err.Error()
		return err
	}
	*out = &summary
	return nil
}
