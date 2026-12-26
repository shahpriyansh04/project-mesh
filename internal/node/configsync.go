package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// configSync keeps the services and rules sections of the YAML file equal to
// the replicated state, in both directions. It remembers what file and state
// last agreed on; whichever side differs from that has been edited. If both
// were edited, the file wins, because a person touched it on purpose.
type configSync struct {
	path     string // the YAML file
	markPath string // remembers the agreed content
	nodeID   core.NodeID
	store    *state.Store
	client   *state.Client
	poll     time.Duration
	log      *slog.Logger

	lastWarning string
}

// syncMark holds the hashes of the content both sides last agreed on.
type syncMark struct {
	Services string `json:"services"`
	Rules    string `json:"rules"`
}

func hashServices(copies []core.ServiceCopy) string {
	copies = slices.Clone(copies)
	slices.SortFunc(copies, func(a, b core.ServiceCopy) int { return compareStrings(a.ID, b.ID) })
	return hashJSON(copies)
}

func hashRules(rules []core.Rule) string {
	rules = slices.Clone(rules)
	slices.SortFunc(rules, func(a, b core.Rule) int { return compareStrings(a.ID(), b.ID()) })
	return hashJSON(rules)
}

func compareStrings[S ~string](a, b S) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func hashJSON[T any](items []T) string {
	if len(items) == 0 {
		return "empty"
	}
	raw, err := json.Marshal(items)
	if err != nil { // unreachable: plain structs of strings and ints
		panic(fmt.Sprintf("hash config section: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Run synchronizes until ctx ends. Problems are logged once and retried.
func (s *configSync) Run(ctx context.Context) error {
	changed, stop := s.store.Watch()
	defer stop()
	ticker := time.NewTicker(s.poll)
	defer ticker.Stop()
	for {
		if err := s.syncOnce(ctx); err != nil && ctx.Err() == nil {
			if msg := err.Error(); msg != s.lastWarning {
				s.log.Warn("config file is not in sync; will retry", "path", s.path, "error", err)
				s.lastWarning = msg
			}
		} else {
			s.lastWarning = ""
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		case <-ticker.C:
		}
	}
}

func (s *configSync) syncOnce(ctx context.Context) error {
	// Without this node's registration the state cannot be complete yet.
	if _, ok := s.store.Node(s.nodeID); !ok {
		return nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return fmt.Errorf("read config: %w", err)
	}
	cfg, err := config.Parse(raw)
	if err != nil {
		return fmt.Errorf("config file was edited but is not valid: %w", err)
	}
	rules, err := cfg.CoreRules()
	if err != nil {
		return fmt.Errorf("config rules: %w", err)
	}
	mark, known, err := s.readMark()
	if err != nil {
		return err
	}
	copies := cfg.CoreCopies(s.nodeID)
	if err := s.push(ctx, copies, rules, mark, known); err != nil {
		return err
	}
	return s.pull(raw, copies, rules, mark)
}

// push proposes the sections that were edited in the file. On the first run
// rules are merged, so that a joining node cannot wipe the cluster's rules.
func (s *configSync) push(ctx context.Context, copies []core.ServiceCopy, rules []core.Rule, mark syncMark, known bool) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if h := hashServices(copies); h != mark.Services && h != hashServices(s.ownCopies()) {
		if err := s.client.RegisterCopies(ctx, s.nodeID, copies); err != nil {
			return fmt.Errorf("register services: %w", err)
		}
	}
	h := hashRules(rules)
	if h == mark.Rules || h == hashRules(s.store.Rules()) {
		return nil
	}
	if known {
		if err := s.client.ReplaceRules(ctx, rules); err != nil {
			return fmt.Errorf("replace rules: %w", err)
		}
		return nil
	}
	for _, r := range rules {
		if err := s.client.PutRule(ctx, r); err != nil {
			return fmt.Errorf("add rule %s: %w", r.ID(), err)
		}
	}
	return nil
}

// pull rewrites the file if the state differs from it. The file is written
// before the mark: after a crash in between, the same content is pushed again.
func (s *configSync) pull(raw []byte, copies []core.ServiceCopy, rules []core.Rule, old syncMark) error {
	own, stateRules := s.ownCopies(), s.store.Rules()
	mark := syncMark{Services: hashServices(own), Rules: hashRules(stateRules)}
	if mark.Services != hashServices(copies) || mark.Rules != hashRules(rules) {
		out, err := config.Rewrite(raw, own, stateRules)
		if err != nil {
			return fmt.Errorf("update config: %w", err)
		}
		if _, err := config.Parse(out); err != nil {
			// For example a hook host that only another node's file allows.
			return fmt.Errorf("cluster settings do not fit this node's file: %w", err)
		}
		if err := config.WriteFileAtomic(s.path, out); err != nil {
			return fmt.Errorf("update config: %w", err)
		}
	}
	if mark == old {
		return nil
	}
	enc, err := json.Marshal(mark)
	if err != nil {
		return fmt.Errorf("encode sync mark: %w", err)
	}
	if err := config.WriteFileAtomic(s.markPath, enc); err != nil {
		return fmt.Errorf("save sync mark: %w", err)
	}
	return nil
}

func (s *configSync) ownCopies() []core.ServiceCopy {
	return slices.DeleteFunc(s.store.Copies(), func(c core.ServiceCopy) bool { return c.NodeID != s.nodeID })
}

func (s *configSync) readMark() (mark syncMark, known bool, err error) {
	raw, err := os.ReadFile(s.markPath)
	if errors.Is(err, fs.ErrNotExist) {
		return syncMark{Services: "none", Rules: "none"}, false, nil
	}
	if err != nil {
		return mark, false, fmt.Errorf("read sync mark: %w", err)
	}
	if err := json.Unmarshal(raw, &mark); err != nil {
		return mark, false, fmt.Errorf("read sync mark: %w", err)
	}
	return mark, true, nil
}
