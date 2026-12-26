// Package fault is the built-in fault switch used by tests. It affects traffic
// this node sends to a peer, on both gossip and gRPC. To cut a link fully, set
// the rule on both ends.
package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// ErrInjected is returned for traffic the switch dropped.
var ErrInjected = errors.New("injected network fault")

// Rule describes the faults on the link to one peer.
type Rule struct {
	Block    bool    `json:"block"`
	DropRate float64 `json:"drop_rate"` // 0 to 1
	DelayMS  int     `json:"delay_ms"`
}

// Validate checks the ranges of r.
func (r Rule) Validate() error {
	if r.DropRate < 0 || r.DropRate > 1 || r.DelayMS < 0 || r.DelayMS > 60_000 {
		return fmt.Errorf("%w: drop_rate must be 0-1 and delay_ms 0-60000", core.ErrInvalid)
	}
	return nil
}

// Switch holds the active rules. The zero rule set lets everything through.
// It is safe for concurrent use.
type Switch struct {
	mu    sync.RWMutex
	rules map[core.NodeID]Rule
}

// NewSwitch returns a switch without rules.
func NewSwitch() *Switch { return &Switch{rules: map[core.NodeID]Rule{}} }

// Set replaces the rule for peer.
func (s *Switch) Set(peer core.NodeID, r Rule) error {
	if err := r.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules[peer] = r
	return nil
}

// Clear removes every rule.
func (s *Switch) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.rules)
}

// Rules returns a copy of the active rules.
func (s *Switch) Rules() map[core.NodeID]Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.rules)
}

// Decide says what happens to one message to peer. Use it where waiting is not
// possible; otherwise use Wait.
func (s *Switch) Decide(peer core.NodeID) (drop bool, delay time.Duration) {
	s.mu.RLock()
	r, ok := s.rules[peer]
	s.mu.RUnlock()
	if !ok {
		return false, 0
	}
	drop = r.Block || (r.DropRate > 0 && rand.Float64() < r.DropRate) //nolint:gosec // test-only randomness
	return drop, time.Duration(r.DelayMS) * time.Millisecond
}

// Wait applies the rule for peer to one message: it sleeps for the delay and
// returns ErrInjected if the message is lost.
func (s *Switch) Wait(ctx context.Context, peer core.NodeID) error {
	drop, delay := s.Decide(peer)
	if delay > 0 {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return fmt.Errorf("delayed message to %s: %w", peer, ctx.Err())
		}
	}
	if drop {
		return fmt.Errorf("%w: message to %s", ErrInjected, peer)
	}
	return nil
}
