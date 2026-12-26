package fault

import (
	"io"
	"time"
)

// TaskSummary adds up the results of the fault runs for agent tasks. The
// benchmark report reads it.
type TaskSummary struct {
	StartedAt   time.Time `json:"started_at"`
	WallSeconds float64   `json:"wall_seconds"`
	LoadSeconds float64   `json:"load_seconds_per_run"`
	Runs        int       `json:"runs"`
	Passed      int       `json:"passed"`
	FirstSeed   uint64    `json:"first_seed"`
	FailedSeeds []uint64  `json:"failed_seeds"`
	Tasks       int       `json:"tasks"`
	// Steps counts the finished steps, Executions what the tools did for them.
	Steps      int `json:"finished_steps"`
	Executions int `json:"executions"`
	// Duplicates counts repeated side effects, Repeats the allowed ones of
	// calls that are marked as repeatable.
	Duplicates int            `json:"duplicate_executions"`
	Repeats    int            `json:"allowed_repeats"`
	Takeovers  int            `json:"takeovers"`
	States     map[string]int `json:"states"` // of the tasks at the end
	Faults     map[string]int `json:"faults"`
}

// Write encodes the summary as JSON.
func (s TaskSummary) Write(w io.Writer) error { return write(w, s) }

// ReadTaskSummary loads a summary written by TaskSummary.Write.
func ReadTaskSummary(path string) (TaskSummary, error) { return read[TaskSummary](path) }
