// Package fault runs a cluster under randomized faults and checks that no keyed
// request runs twice. The runs need real node processes, so they are behind a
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
// A seed fixes the plan of clients and faults. The interleaving still varies,
// so a failing seed may need several tries to fail again.
package fault

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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

// Write stores the summary as JSON at path.
func (s Summary) Write(path string) error {
	raw, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("encode fault summary: %w", err)
	}
	err = os.MkdirAll(filepath.Dir(path), 0o750) //nolint:gosec // the developer names the file
	if err == nil {
		err = os.WriteFile(path, append(raw, '\n'), 0o600) //nolint:gosec // the developer names the file
	}
	if err != nil {
		return fmt.Errorf("write fault summary: %w", err)
	}
	return nil
}

// ReadSummary loads a summary written by Write.
func ReadSummary(path string) (Summary, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // the developer names the file
	if err != nil {
		return Summary{}, fmt.Errorf("read fault summary: %w", err)
	}
	var s Summary
	if err := json.Unmarshal(raw, &s); err != nil {
		return Summary{}, fmt.Errorf("decode fault summary %s: %w", path, err)
	}
	return s, nil
}
