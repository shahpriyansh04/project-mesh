package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"reflect"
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

// sections is the content of both synchronized sections.
type sections struct {
	Services []core.ServiceCopy `json:"services"`
	Rules    []core.Rule        `json:"rules"`
}

// syncMark holds the content both sides last agreed on.
type syncMark struct {
	Agreed sections `json:"agreed"`
	// Writing is what Run was about to write to the file. After a crash the
	// file may hold it, and that must not be mistaken for an edit.
	Writing *sections `json:"writing,omitempty"`
}

func sameServices(a, b []core.ServiceCopy) bool { return maps.Equal(byID(a), byID(b)) }

func byID(copies []core.ServiceCopy) map[core.CopyID]core.ServiceCopy {
	out := make(map[core.CopyID]core.ServiceCopy, len(copies))
	for _, c := range copies {
		out[c.ID] = c
	}
	return out
}

func sameRules(a, b []core.Rule) bool {
	changed, removed := diffRules(a, b)
	return len(changed)+len(removed) == 0
}

// diffRules returns the rules of now that are new or different, and the IDs of
// those that are gone.
func diffRules(before, now []core.Rule) (changed []core.Rule, removed []string) {
	old := make(map[string]core.Rule, len(before))
	for _, r := range before {
		old[r.ID()] = r
	}
	for _, r := range now {
		if prev, ok := old[r.ID()]; !ok || !reflect.DeepEqual(prev, r) {
			changed = append(changed, r)
		}
		delete(old, r.ID())
	}
	return changed, slices.Sorted(maps.Keys(old))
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
	file := sections{Services: cfg.CoreCopies(s.nodeID), Rules: rules}
	if err := s.push(ctx, file, mark, known); err != nil {
		return err
	}
	return s.pull(raw, cfg, file, mark, known)
}

// push proposes what was edited in the file since both sides agreed. Rules are
// compared one by one, so an edit never undoes a change to another rule that
// this file has not seen. On the first run every rule counts as new.
func (s *configSync) push(ctx context.Context, file sections, mark syncMark, known bool) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	edited := !known || !sameServices(file.Services, mark.Agreed.Services)
	if mark.Writing != nil && sameServices(file.Services, mark.Writing.Services) {
		edited = false
	}
	if edited && !sameServices(file.Services, s.ownCopies()) {
		if err := s.client.RegisterCopies(ctx, s.nodeID, file.Services); err != nil {
			return fmt.Errorf("register services: %w", err)
		}
	}
	if mark.Writing != nil && sameRules(file.Rules, mark.Writing.Rules) {
		return nil
	}
	changed, removed := diffRules(mark.Agreed.Rules, file.Rules)
	for _, r := range changed {
		if err := s.client.PutRule(ctx, r); err != nil {
			return fmt.Errorf("add rule %s: %w", r.ID(), err)
		}
	}
	for _, id := range removed {
		if err := s.client.DeleteRule(ctx, id); err != nil {
			return fmt.Errorf("remove rule %s: %w", id, err)
		}
	}
	return nil
}

// pull rewrites the file if the state differs from it. Rules that this node's
// file does not allow are left out of sync, without holding up the services.
func (s *configSync) pull(raw []byte, cfg config.Config, file sections, mark syncMark, known bool) error {
	next := sections{Services: s.ownCopies(), Rules: s.store.Rules()}
	agreed := next
	var refused error
	for _, r := range next.Rules {
		if err := cfg.CheckHooks(r); err != nil {
			refused = fmt.Errorf("the cluster's rules do not fit this node's file: %w", err)
			next.Rules, agreed.Rules = file.Rules, file.Rules
			break
		}
	}
	if sameServices(next.Services, file.Services) && sameRules(next.Rules, file.Rules) {
		if known && mark.Writing == nil && sameServices(agreed.Services, mark.Agreed.Services) && sameRules(agreed.Rules, mark.Agreed.Rules) {
			return refused
		}
		return errors.Join(s.writeMark(syncMark{Agreed: agreed}), refused)
	}
	out, err := config.Rewrite(raw, next.Services, next.Rules)
	if err != nil {
		return fmt.Errorf("update config: %w", err)
	}
	if err := s.writeMark(syncMark{Agreed: mark.Agreed, Writing: &next}); err != nil {
		return err
	}
	if err := config.WriteFileAtomic(s.path, out); err != nil {
		return fmt.Errorf("update config: %w", err)
	}
	return errors.Join(s.writeMark(syncMark{Agreed: agreed}), refused)
}

func (s *configSync) writeMark(mark syncMark) error {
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
		return syncMark{}, false, nil
	}
	if err != nil {
		return mark, false, fmt.Errorf("read sync mark: %w", err)
	}
	if err := json.Unmarshal(raw, &mark); err != nil {
		return mark, false, fmt.Errorf("read sync mark: %w", err)
	}
	return mark, true, nil
}
