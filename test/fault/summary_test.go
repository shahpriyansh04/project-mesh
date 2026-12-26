package fault

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestSummaryRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new", "summary.json")
	want := Summary{Runs: 3, Passed: 2, FailedSeeds: []uint64{7}, Faults: map[string]int{"kill leader": 4}}
	if err := want.Write(path); err != nil {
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
