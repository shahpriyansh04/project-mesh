package state

import "github.com/shahpriyansh04/project-mesh/internal/core"

// MatchRule returns the one of rules that governs a mesh path, or nil. It picks
// like Store.MatchRule, for rules that are not in the store.
func MatchRule(rules []core.Rule, method, path string) *core.Rule {
	var best *core.Rule
	for _, r := range rules {
		if r.Matches(method, path) && (best == nil || moreSpecific(r, *best)) {
			best = &r
		}
	}
	return best
}
