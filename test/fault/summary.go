// Package fault runs a cluster under randomized faults and checks that no keyed
// request and no step of an agent task runs twice. The runs need real node processes, so they are behind a
// build tag:
//
//	FAULT_RUNS=100 go test -tags e2e -timeout 60m ./test/fault
//
// Environment:
//
//	FAULT_RUNS     number of runs (default 3; the target of the PRD is 100)
//	FAULT_SEED     seed of the first run; the others count up from it
//	FAULT_SECONDS  length of the load in each run (default 8)
//	FAULT_SUMMARY  file that receives a JSON summary, relative to the module root
//
// The runs for agent tasks are separate and take the same settings with a
// prefix: TASK_FAULT_RUNS, TASK_FAULT_SEED, TASK_FAULT_SECONDS (default 12) and
// TASK_FAULT_SUMMARY. Set the number of runs to 0 to leave out either kind.
//
// A seed fixes the plan of clients and faults. The interleaving still varies,
// so a failing seed may need several tries to fail again.
package fault

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"
)

// Summary adds up the results of all runs. The benchmark report reads it.
type Summary struct {
	StartedAt    time.Time `json:"started_at"`
	WallSeconds  float64   `json:"wall_seconds"`
	LoadSeconds  float64   `json:"load_seconds_per_run"`
	Runs         int       `json:"runs"`
	Passed       int       `json:"passed"`
	FirstSeed    uint64    `json:"first_seed"`
	FailedSeeds  []uint64  `json:"failed_seeds"`
	Operations   int       `json:"operations"`
	Keys         int       `json:"keys"`
	Executions   int       `json:"executions"`
	Duplicates   int       `json:"duplicate_executions"`
	Linearizable int       `json:"runs_with_linearizable_history"`
	// Unsettled counts keys whose outcome was still open at the end of a run.
	Unsettled int            `json:"unsettled_keys"`
	Answers   map[string]int `json:"answers"`
	Faults    map[string]int `json:"faults"`
}

// Write encodes the summary as JSON.
func (s Summary) Write(w io.Writer) error { return write(w, s) }

func write(w io.Writer, summary any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		return fmt.Errorf("write fault summary: %w", err)
	}
	return nil
}

// ReadSummary loads a summary written by Write.
func ReadSummary(path string) (Summary, error) { return read[Summary](path) }

func read[T any](path string) (T, error) {
	var s, none T
	raw, err := os.ReadFile(path) //nolint:gosec // the developer names the file
	if err != nil {
		return none, fmt.Errorf("read fault summary: %w", err)
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		return none, fmt.Errorf("decode fault summary %s: %w", path, err)
	}
	return s, nil
}
