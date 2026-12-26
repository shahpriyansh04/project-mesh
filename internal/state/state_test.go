package state

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// direct applies commands straight to a store, twice each when repeat is set,
// as a forwarded proposal may be.
type direct struct {
	store  *Store
	repeat bool
}

func (d direct) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	out := d.store.Apply(0, cmd)
	if d.repeat {
		d.store.Apply(0, cmd)
	}
	return out, nil
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newFixture(repeat bool) (*Store, *Client, *clock) {
	s := NewStore()
	c := &clock{time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	return s, NewClient(direct{s, repeat}, c.now), c
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var testKey = core.RecordKey{Service: "payments", Method: "POST", Path: "/charge", Key: "k1"}

func begin(t *testing.T, c *Client, attempt, fingerprint string) BeginOutcome {
	t.Helper()
	res, err := c.Begin(t.Context(), BeginParams{
		Key: testKey, Fingerprint: fingerprint, AttemptID: attempt, OwnerNode: "n1", OwnerSession: "s1",
	})
	must(t, err)
	return res.Outcome
}

func TestRecordLifecycle(t *testing.T) {
	resp := core.SavedResponse{StatusCode: 201, Body: []byte("ok")}
	tests := []struct {
		name  string
		setup func(t *testing.T, c *Client)
		body  string
		want  BeginOutcome
	}{
		{"new key", func(*testing.T, *Client) {}, "f", BeginAcquired},
		{"in progress", func(t *testing.T, c *Client) { begin(t, c, "a1", "f") }, "f", BeginInProgress},
		{"other body", func(t *testing.T, c *Client) { begin(t, c, "a1", "f") }, "g", BeginMismatch},
		{"completed", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.Complete(t.Context(), testKey, "a1", resp))
		}, "f", BeginCompleted},
		{"unknown", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
		}, "f", BeginUnknown},
		{"not done allows a retry", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
			must(t, c.ResolveNotDone(t.Context(), testKey, "a1"))
		}, "f", BeginAcquired},
		{"only one retry", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
			must(t, c.ResolveNotDone(t.Context(), testKey, "a1"))
			begin(t, c, "a1b", "f")
		}, "f", BeginInProgress},
		{"late result of an unknown attempt", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.MarkUnknown(t.Context(), testKey, "a1", "owner dead"))
			must(t, c.Complete(t.Context(), testKey, "a1", resp))
		}, "f", BeginCompleted},
		{"aborted", func(t *testing.T, c *Client) {
			begin(t, c, "a1", "f")
			must(t, c.Abort(t.Context(), testKey, "a1"))
		}, "g", BeginAcquired},
	}
	for _, tt := range tests {
		for _, repeat := range []bool{false, true} {
			t.Run(tt.name, func(t *testing.T) {
				s, c, _ := newFixture(repeat)
				tt.setup(t, c)
				if got := begin(t, c, "a2", tt.body); got != tt.want {
					t.Errorf("outcome = %s, want %s (repeat=%v)", got, tt.want, repeat)
				}
				if tt.want == BeginCompleted && len(s.OpenRecords()) != 0 {
					t.Error("completed record is still listed as open")
				}
			})
		}
	}
}

func TestSupersededAttemptCannotWrite(t *testing.T) {
	_, c, _ := newFixture(false)
	begin(t, c, "a1", "f")
	must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
	must(t, c.ResolveNotDone(t.Context(), testKey, "a1"))
	begin(t, c, "a2", "f")
	for name, err := range map[string]error{
		"complete": c.Complete(t.Context(), testKey, "a1", core.SavedResponse{StatusCode: 200}),
		"unknown":  c.MarkUnknown(t.Context(), testKey, "a1", "x"),
		"abort":    c.Abort(t.Context(), testKey, "a1"),
	} {
		if !errors.Is(err, core.ErrConflict) {
			t.Errorf("%s by the old attempt: err = %v, want ErrConflict", name, err)
		}
	}
}

func TestHookPhaseNeverMovesBack(t *testing.T) {
	s, c, _ := newFixture(false)
	begin(t, c, "a1", "f")
	must(t, c.MarkUnknown(t.Context(), testKey, "a1", "timeout"))
	for _, phase := range []core.HookPhase{core.HookNotify, core.HookFinished, core.HookNotify, core.HookPending} {
		must(t, c.SetHookPhase(t.Context(), testKey, "a1", phase))
	}
	if r, _ := s.Record(testKey); r.HookPhase != core.HookFinished {
		t.Errorf("phase = %s after delayed duplicates, want finished", r.HookPhase)
	}
}

// A Begin that is applied twice can come back after its attempt is long over.
func TestDelayedDuplicateBeginDoesNotDisturbNewerRecord(t *testing.T) {
	for _, settle := range []string{"in progress", "completed", "unknown"} {
		t.Run(settle, func(t *testing.T) {
			s, c, _ := newFixture(false)
			begin(t, c, "a1", "f")
			must(t, c.Abort(t.Context(), testKey, "a1"))
			begin(t, c, "a2", "f")
			switch settle {
			case "completed":
				must(t, c.Complete(t.Context(), testKey, "a2", core.SavedResponse{StatusCode: 200}))
			case "unknown":
				must(t, c.MarkUnknown(t.Context(), testKey, "a2", "timeout"))
			}
			before, _ := s.Record(testKey)
			if got := begin(t, c, "a1", "f"); got == BeginAcquired {
				t.Error("the old attempt acquired the key")
			}
			if after, _ := s.Record(testKey); after.AttemptID != before.AttemptID || after.State != before.State {
				t.Errorf("record changed from %+v to %+v", before, after)
			}
		})
	}
}

func TestPurgeKeepsOpenRecords(t *testing.T) {
	s, c, clk := newFixture(false)
	begin(t, c, "a1", "f")
	clk.t = clk.t.Add(48 * time.Hour)
	n, err := c.PurgeCompleted(t.Context(), clk.t)
	must(t, err)
	if n != 0 || len(s.OpenRecords()) != 1 {
		t.Fatalf("purged %d, open %d; want 0 and 1", n, len(s.OpenRecords()))
	}
	must(t, c.Complete(t.Context(), testKey, "a1", core.SavedResponse{StatusCode: 200}))
	n, err = c.PurgeCompleted(t.Context(), clk.t.Add(time.Second))
	must(t, err)
	if _, ok := s.Record(testKey); n != 1 || ok {
		t.Fatalf("purged %d, record present %v; want 1 and false", n, ok)
	}
}

func TestTokenIsSingleUseAndExpires(t *testing.T) {
	_, c, clk := newFixture(false)
	must(t, c.CreateToken(t.Context(), "h1", clk.t.Add(10*time.Minute)))
	must(t, c.CreateToken(t.Context(), "h2", clk.t.Add(10*time.Minute)))
	check := func(hash string, id core.NodeID, want TokenVerdict) {
		t.Helper()
		got, err := c.ConsumeToken(t.Context(), hash, id, "pk-"+string(id))
		must(t, err)
		if got != want {
			t.Errorf("token %s for %s: %s, want %s", hash, id, got, want)
		}
	}
	check("nope", "n2", TokenUnknown)
	check("h1", "n2", TokenAccepted)
	check("h1", "n2", TokenAccepted)
	check("h1", "n3", TokenUsed)
	clk.t = clk.t.Add(10 * time.Minute)
	check("h2", "n3", TokenExpired)
}

func TestDeleteNode(t *testing.T) {
	s, c, _ := newFixture(false)
	must(t, c.UpsertNode(t.Context(), core.Node{ID: "n1", Name: "a"}))
	must(t, c.PutCopy(t.Context(), core.ServiceCopy{
		ID: core.NewCopyID("n1", "users", "127.0.0.1", 9000), Service: "users", NodeID: "n1",
		Address: "127.0.0.1", Port: 9000, HealthPath: "/health",
	}))
	begin(t, c, "a1", "f")
	must(t, c.DeleteNode(t.Context(), "n1"))
	if len(s.Copies()) != 0 || len(s.Nodes()) != 0 {
		t.Error("node or copies survived removal")
	}
	if r, _ := s.Record(testKey); r.State != core.RecordUnknown {
		t.Errorf("record of the removed node is %s, want unknown", r.State)
	}
	if err := c.UpsertNode(t.Context(), core.Node{ID: "n1", Name: "a"}); !errors.Is(err, core.ErrConflict) {
		t.Errorf("re-adding a removed node: %v, want ErrConflict", err)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s, c, clk := newFixture(false)
	must(t, c.InitCluster(t.Context(), Cluster{ID: "c1", CAKeyDER: []byte{1}}, core.Node{ID: "n1", Name: "a"}))
	must(t, c.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/payments", IdempotencyKey: core.KeyRequired}))
	must(t, c.CreateToken(t.Context(), "h1", clk.t.Add(time.Minute)))
	begin(t, c, "a1", "f")
	snap := s.Snapshot()
	must(t, c.Complete(t.Context(), testKey, "a1", core.SavedResponse{StatusCode: 200})) // after the capture

	var first, second bytes.Buffer
	if n, err := snap.WriteTo(&first); err != nil || n != int64(first.Len()) {
		t.Fatalf("WriteTo = %d, %v; wrote %d", n, err, first.Len())
	}
	restored := NewStore()
	must(t, restored.Restore(bytes.NewReader(first.Bytes())))
	if len(restored.OpenRecords()) != 1 {
		t.Error("snapshot does not show the state at capture time")
	}
	_, err := restored.Snapshot().WriteTo(&second)
	must(t, err)
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Error("snapshot changed across a restore")
	}
	if err := restored.Restore(bytes.NewReader([]byte("junk"))); err == nil || len(restored.Nodes()) != 1 {
		t.Error("a bad snapshot must fail and keep the old state")
	}
}

func TestMatchRule(t *testing.T) {
	s, c, _ := newFixture(false)
	for _, p := range []string{"/payments", "/payments/*", "/payments/v2/*", "/payments/v2/charge"} {
		must(t, c.PutRule(t.Context(), core.Rule{Method: "POST", Path: p, IdempotencyKey: core.KeyOptional}))
	}
	for path, want := range map[string]string{
		"/payments": "/payments", "/payments/": "/payments", "/payments/x": "/payments/*",
		"/payments/v2/x": "/payments/v2/*", "/payments/v2/charge": "/payments/v2/charge", "/paymentsx": "",
	} {
		got := ""
		if r := s.MatchRule("POST", path); r != nil {
			got = r.Path
		}
		if got != want {
			t.Errorf("MatchRule(%s) = %q, want %q", path, got, want)
		}
	}
	if s.MatchRule("GET", "/payments") != nil {
		t.Error("rule matched another method")
	}
}

func TestMalformedCommandIsRefused(t *testing.T) {
	s := NewStore()
	for _, cmd := range []string{"", "{}", `{"op":"nope"}`, `{"op":"put_rule","args":[]}`} {
		if got := s.Apply(1, []byte(cmd)); !bytes.Contains(got, []byte(`"code":"invalid"`)) {
			t.Errorf("Apply(%q) = %s", cmd, got)
		}
	}
}
