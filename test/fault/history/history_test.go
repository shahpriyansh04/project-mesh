package history

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// at builds an operation on key "k" that ran from call to ret milliseconds.
func at(call, ret int, kind Kind, opts ...func(*Op)) Op {
	op := Op{
		Key: "k", Fingerprint: "a", Kind: kind,
		Call: time.Duration(call) * time.Millisecond, Return: time.Duration(ret) * time.Millisecond,
	}
	if kind == Executed || kind == Replayed {
		op.Result = Result{Status: 200, ExecutionID: "x1"}
	}
	for _, o := range opts {
		o(&op)
	}
	return op
}

func result(status int, id string) func(*Op) {
	return func(o *Op) { o.Result = Result{Status: status, ExecutionID: id} }
}

func body(b string) func(*Op) { return func(o *Op) { o.Fingerprint = b } }

func TestCheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		notDone int
		legal   bool
		ops     []Op
	}{
		{"run and replay", 0, true, []Op{at(0, 10, Executed), at(20, 30, Replayed), at(40, 50, Replayed)}},
		{"repeat during the run", 0, true, []Op{at(0, 100, Executed), at(10, 20, InProgress), at(110, 120, Replayed)}},
		{"response returned before it is saved", 0, true, []Op{
			at(0, 10, Executed), at(20, 30, InProgress), at(40, 50, OutcomeUnknown), at(60, 70, Replayed),
		}},
		{"unknown, then completed by the hook", 0, true, []Op{
			at(0, 10, Ambiguous), at(20, 30, OutcomeUnknown), at(40, 50, Replayed, result(201, "x9")),
			at(60, 70, Replayed, result(201, "x9")),
		}},
		{"unknown, not done, then run", 1, true, []Op{
			at(0, 10, Ambiguous), at(20, 30, OutcomeUnknown), at(40, 50, Executed), at(60, 70, Replayed),
		}},
		{"key reused", 0, true, []Op{at(0, 10, Executed), at(20, 30, KeyReused, body("b")), at(40, 50, Replayed)}},
		{"concurrent bodies, either may win", 0, true, []Op{at(0, 50, KeyReused), at(0, 50, Executed, body("b"))}},
		{"unavailable, then run", 0, true, []Op{at(0, 10, Unavailable), at(20, 30, Executed)}},
		{"unavailable leaves a record for a while", 0, true, []Op{
			at(0, 10, Unavailable), at(20, 30, InProgress), at(40, 50, Executed, body("b")),
		}},
		{"lost request took effect later", 0, true, []Op{
			at(0, 10, Lost), at(20, 30, Unavailable), at(40, 50, Replayed),
		}},
		{"omitted body", 0, true, []Op{at(0, 10, Executed), at(20, 30, Replayed, result(200, ""))}},
		{"saved error of the service", 0, true, []Op{
			at(0, 10, Executed, result(500, "x1")), at(20, 30, Replayed, result(500, "x1")),
		}},

		{"second run", 0, false, []Op{at(0, 10, Executed), at(20, 30, Executed, result(200, "x2"))}},
		{"second run by a concurrent client", 0, false, []Op{at(0, 50, Executed), at(10, 40, Executed, result(200, "x2"))}},
		{"second run after an answered one despite a verdict", 1, false, []Op{
			at(0, 10, Executed), at(20, 30, Executed, result(200, "x2")),
		}},
		{"run after an ambiguous one without a verdict", 0, false, []Op{at(0, 10, Ambiguous), at(20, 30, Executed)}},
		{"one verdict allows one retry only", 1, false, []Op{
			at(0, 10, Ambiguous), at(20, 30, Ambiguous), at(40, 50, Executed),
		}},
		{"replay of another response", 0, false, []Op{at(0, 10, Executed), at(20, 30, Replayed, result(200, "x2"))}},
		{"replay with another status", 0, false, []Op{at(0, 10, Executed), at(20, 30, Replayed, result(500, "x1"))}},
		{"replays that differ", 0, false, []Op{
			at(0, 10, Ambiguous), at(20, 30, Replayed), at(40, 50, Replayed, result(200, "x2")),
		}},
		{"replay without a run", 0, false, []Op{at(0, 10, Replayed), at(20, 30, Executed)}},
		{"replay before the only request was sent", 0, false, []Op{at(0, 10, Unavailable), at(20, 30, Replayed)}},
		{"in progress without a request", 0, false, []Op{at(0, 10, InProgress), at(20, 30, Executed)}},
		{"in progress after the replay", 0, false, []Op{
			at(0, 10, Executed), at(20, 30, Replayed), at(40, 50, InProgress),
		}},
		{"key reused on a new key", 0, false, []Op{at(0, 10, KeyReused), at(20, 30, Executed)}},
		{"key reused for the same body", 0, false, []Op{at(0, 10, Executed), at(20, 30, KeyReused)}},
		{"replay for another body", 0, false, []Op{at(0, 10, Executed), at(20, 30, Replayed, body("b"))}},
		{"run with another body", 0, false, []Op{at(0, 10, Executed), at(20, 30, Executed, body("b"), result(200, "x2"))}},
		{"undocumented answer", 0, false, []Op{at(0, 10, Unexpected)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Check(tc.ops, map[string]int{"k": tc.notDone}, time.Minute)
			if got.OK() != tc.legal {
				t.Errorf("got %+v, want legal = %t", got, tc.legal)
			}
		})
	}
}

func TestCheckReportsOnlyTheBrokenKey(t *testing.T) {
	var ops []Op
	for i := range 50 {
		key := func(o *Op) { o.Key = fmt.Sprintf("k%02d", i) }
		ops = append(ops, at(0, 10, Executed, key), at(5, 30, Replayed, key))
	}
	ops[2*7+1].Kind = Executed
	got := Check(ops, nil, time.Minute)
	if got.Keys != 50 || !slices.Equal(got.Illegal, []string{"k07"}) {
		t.Errorf("got %+v, want only k07 to be illegal", got)
	}
}

// A key can collect many refusals while there is no majority. The checker must
// not blow up on them.
func TestCheckManyUnavailable(t *testing.T) {
	var ops []Op
	for i := range 40 {
		ops = append(ops, at(10*i, 10*i+15, Unavailable))
	}
	ops = append(ops, at(500, 510, Executed), at(520, 530, Replayed))
	if got := Check(ops, nil, 20*time.Second); !got.OK() {
		t.Errorf("got %+v", got)
	}
}

func TestClassify(t *testing.T) {
	mesh := func(status int, code string) harness.Response {
		return harness.Response{Status: status, Header: http.Header{harness.HeaderError: {code}}}
	}
	for _, tc := range []struct {
		name string
		resp harness.Response
		err  error
		want Kind
	}{
		{"service response", harness.Response{Status: 200}, nil, Executed},
		{"service error", harness.Response{Status: 503}, nil, Executed},
		{"replay", harness.Response{Status: 200, Header: http.Header{harness.HeaderReplay: {"true"}}}, nil, Replayed},
		{"in progress", mesh(409, "in_progress"), nil, InProgress},
		{"unknown", mesh(409, "outcome_unknown"), nil, OutcomeUnknown},
		{"reused", mesh(422, "key_reused"), nil, KeyReused},
		{"bad gateway", mesh(502, "outcome_unknown"), nil, Ambiguous},
		{"timeout", mesh(504, "outcome_unknown"), nil, Ambiguous},
		{"no quorum", mesh(503, "no_quorum"), nil, Unavailable},
		{"no key", mesh(400, "key_required"), nil, Refused},
		{"undocumented", mesh(500, "internal"), nil, Unexpected},
		{"undocumented conflict", mesh(409, "whatever"), nil, Unexpected},
		{"no response", harness.Response{}, errors.New("reset"), Lost},
	} {
		if got, _ := Classify(tc.resp, tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestRecorderSortsByCall(t *testing.T) {
	r := NewRecorder()
	r.Add(at(20, 30, Executed))
	r.Add(at(0, 40, InProgress))
	if ops := r.Ops(); len(ops) != 2 || ops[0].Kind != InProgress {
		t.Errorf("got %v", ops)
	}
}
