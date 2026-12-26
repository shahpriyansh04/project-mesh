package node

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

type localProposer struct{ store *state.Store }

func (p localProposer) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	return p.store.Apply(0, cmd), nil
}

const syncYAML = `node: {name: a} # comment
services:
  - {name: users, port: 9001}
rules:
  POST /users: {idempotency_key: required}
`

func newSync(t *testing.T, yaml string) (*configSync, *state.Client) {
	t.Helper()
	dir := t.TempDir()
	store := state.NewStore()
	client := state.NewClient(localProposer{store}, time.Now)
	if err := client.UpsertNode(t.Context(), core.Node{ID: "n1", Name: "a"}); err != nil {
		t.Fatal(err)
	}
	s := &configSync{
		path: filepath.Join(dir, "mesh.yaml"), markPath: filepath.Join(dir, "mark"),
		nodeID: "n1", store: store, client: client, poll: time.Second, log: slog.New(slog.DiscardHandler),
	}
	if err := os.WriteFile(s.path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return s, client
}

func (s *configSync) mustSync(t *testing.T) config.Config {
	t.Helper()
	if err := s.syncOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(s.path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSyncBothWays(t *testing.T) {
	s, client := newSync(t, syncYAML)
	if err := client.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/other", IdempotencyKey: core.KeyOptional}); err != nil {
		t.Fatal(err)
	}

	// First run: the file seeds the state, and the cluster's rule is kept.
	cfg := s.mustSync(t)
	if len(s.store.Copies()) != 1 || len(s.store.Rules()) != 2 || len(cfg.Rules) != 2 {
		t.Fatalf("after first sync: copies %v, rules %v", s.store.Copies(), s.store.Rules())
	}

	// A change made through the API reaches the file.
	if err := client.DeleteRule(t.Context(), "POST /other"); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteCopy(t.Context(), s.store.Copies()[0].ID); err != nil {
		t.Fatal(err)
	}
	if cfg = s.mustSync(t); len(cfg.Rules) != 1 || len(cfg.Services) != 0 {
		t.Fatalf("API change did not reach the file: %+v", cfg)
	}

	// An edit of the file reaches the state, including a deletion.
	raw, err := os.ReadFile(s.path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "# comment") {
		t.Error("comment was lost")
	}
	if err := os.WriteFile(s.path, []byte("node: {name: a}\nservices: [{name: carts, port: 9009}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.mustSync(t)
	if len(s.store.Rules()) != 0 || len(s.store.CopiesOf("carts")) != 1 {
		t.Fatalf("file edit did not reach the state: %v %v", s.store.Rules(), s.store.Copies())
	}
}

func TestSyncLeavesInvalidFileAlone(t *testing.T) {
	s, _ := newSync(t, syncYAML)
	s.mustSync(t)
	const broken = "node: {name: a}\nservices: [{name: BAD}]\n"
	if err := os.WriteFile(s.path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.syncOnce(t.Context()); err == nil {
		t.Fatal("want an error for an invalid file")
	}
	if raw, _ := os.ReadFile(s.path); string(raw) != broken || len(s.store.Copies()) != 1 {
		t.Error("an invalid file must change neither the state nor itself")
	}
}

// A crash after the file was written, but before the agreement was recorded,
// must not turn settings that came from the cluster into an edit of the file.
func TestSyncAfterCrashDoesNotRestoreDeletedRule(t *testing.T) {
	s, client := newSync(t, "node: {name: a}\n")
	s.mustSync(t)
	if err := client.PutRule(t.Context(), core.Rule{Method: "POST", Path: "/x", IdempotencyKey: core.KeyRequired}); err != nil {
		t.Fatal(err)
	}
	before, _, err := s.readMark()
	if err != nil {
		t.Fatal(err)
	}
	s.mustSync(t)
	// Rebuild what the crash leaves behind: the new file and the interim mark.
	after, _, err := s.readMark()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.writeMark(syncMark{Agreed: before.Agreed, Writing: &after.Agreed}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteRule(t.Context(), "POST /x"); err != nil {
		t.Fatal(err)
	}
	if cfg := s.mustSync(t); len(s.store.Rules()) != 0 || len(cfg.Rules) != 0 {
		t.Errorf("the deleted rule came back: %v, file %v", s.store.Rules(), cfg.Rules)
	}
}

// A rule whose hook this node does not allow must neither block the services
// nor be deleted when somebody later edits this node's file.
func TestSyncWithRuleThisNodeRefuses(t *testing.T) {
	s, client := newSync(t, syncYAML)
	s.mustSync(t)
	foreign := core.Rule{
		Method: "POST", Path: "/pay", IdempotencyKey: core.KeyRequired,
		Notify: &core.Hook{Method: "POST", Target: "http://pager.example/x"},
	}
	if err := client.PutRule(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteCopy(t.Context(), s.store.Copies()[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := s.syncOnce(t.Context()); err == nil {
		t.Error("the refused rule was not reported")
	}
	cfg, err := config.Load(s.path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Services) != 0 || len(cfg.Rules) != 1 {
		t.Fatalf("services were not synchronized: %+v", cfg)
	}
	edited := "node: {name: a}\nrules: {POST /new: {}}\n" // replaces POST /users
	if err := os.WriteFile(s.path, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = s.syncOnce(t.Context()) // still reports the refused rule
	var ids []string
	for _, r := range s.store.Rules() {
		ids = append(ids, r.ID())
	}
	if want := "POST /new,POST /pay"; strings.Join(ids, ",") != want {
		t.Errorf("rules = %v, want %s", ids, want)
	}
}
