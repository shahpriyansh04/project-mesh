package fault

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSummaryRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "summary.json")
	want := Summary{Runs: 3, Passed: 2, FailedSeeds: []uint64{7}, Faults: map[string]int{"kill leader": 4}}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(want.Write(file), file.Close()); err != nil {
		t.Fatal(err)
	}
	got, err := ReadSummary(path)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, %v, want %+v", got, err, want)
	}
	if _, err := ReadSummary(path + ".missing"); err == nil {
		t.Error("a missing file must be an error")
	}
}

func TestTaskSummaryRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "summary.json")
	want := TaskSummary{Runs: 3, Tasks: 18, Repeats: 2, States: map[string]int{"completed": 18}}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(want.Write(file), file.Close()); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadTaskSummary(path); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, %v, want %+v", got, err, want)
	}
}
