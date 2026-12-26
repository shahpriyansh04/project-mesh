package control

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

// allowRuleChange asks for a login where a decision would need one and the
// change lets agent tasks send a request that needed approval before.
func (s *Server) allowRuleChange(ctx context.Context, r *http.Request, change func([]core.Rule) []core.Rule) error {
	if !s.passwordSet() || s.currentSession(r) != nil {
		return nil
	}
	// The local rules may be behind, and are missing right after a start.
	if err := s.opts.Consensus.Barrier(ctx); err != nil {
		return fmt.Errorf("read the rules: %w: %w", core.ErrNoLeader, err)
	}
	if rules := s.opts.Store.Rules(); weakensApproval(rules, change(rules)) {
		return &apiError{http.StatusUnauthorized, "login_required",
			"log in first: with this change, agent tasks could send a request without the approval that it needs now"}
	}
	return nil
}

func withRule(rules []core.Rule, rule core.Rule) []core.Rule {
	return append(withoutRule(rules, rule.ID()), rule)
}

func withoutRule(rules []core.Rule, id string) []core.Rule {
	return slices.DeleteFunc(slices.Clone(rules), func(r core.Rule) bool { return r.ID() == id })
}

// weakensApproval reports whether a rule with approval is gone or has lost it,
// or whether some request needs approval under the rules before but not after.
func weakensApproval(before, after []core.Rule) bool {
	for _, old := range before {
		if needsApproval(&old) && !slices.ContainsFunc(after, func(r core.Rule) bool { return r.ID() == old.ID() && needsApproval(&r) }) {
			return true
		}
	}
	all := slices.Concat(before, after)
	longest := 0
	for _, r := range all {
		longest = max(longest, len(r.Path))
	}
	for _, r := range all {
		for _, path := range samplePaths(r, longest) {
			if needsApproval(state.MatchRule(before, r.Method, path)) && !needsApproval(state.MatchRule(after, r.Method, path)) {
				return true
			}
		}
	}
	return false
}

func needsApproval(r *core.Rule) bool { return r != nil && r.Approval == core.ApprovalRequired }

// samplePaths returns the paths of an exact rule, or a path below a wildcard
// that is too long for any other rule to name. Together the samples of all rules
// stand for every path: each one is covered by the same rules as some sample.
func samplePaths(r core.Rule, longest int) []string {
	if prefix, ok := strings.CutSuffix(r.Path, "/*"); ok {
		return []string{prefix + "/" + strings.Repeat("x", longest+1)}
	}
	exact := strings.TrimSuffix(r.Path, "/")
	return []string{exact, exact + "/"}
}
