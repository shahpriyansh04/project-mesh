package state

import (
	"iter"
	"maps"
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// MatchRule returns the one of rules that governs a mesh path, or nil. It picks
// like Store.MatchRule, for rules that are not in the store.
func MatchRule(rules []core.Rule, method, path string) *core.Rule {
	return mostSpecific(slices.Values(rules), method, path)
}

func (d *data) matchRule(method, path string) *core.Rule {
	return mostSpecific(maps.Values(d.rules), method, path)
}

// mostSpecific returns the matching rule that goes before all others: an exact
// path before a wildcard, then the longer path.
func mostSpecific(rules iter.Seq[core.Rule], method, path string) *core.Rule {
	var best *core.Rule
	for r := range rules {
		if r.Matches(method, path) && (best == nil || moreSpecific(r, *best)) {
			best = &r
		}
	}
	return best
}

func moreSpecific(a, b core.Rule) bool {
	aWild, bWild := strings.HasSuffix(a.Path, "/*"), strings.HasSuffix(b.Path, "/*")
	if aWild != bWild {
		return bWild
	}
	if len(a.Path) != len(b.Path) {
		return len(a.Path) > len(b.Path)
	}
	return a.Path < b.Path
}
