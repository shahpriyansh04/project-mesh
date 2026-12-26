package state

import (
	"iter"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func (d *data) matchRule(method, path string) *core.Rule {
	return mostSpecific(maps.Values(d.rules), method, path)
}

// NeedsApproval reports whether a step with this request must be approved under
// rules. A HEAD is held to the rule for GET as well, because many services run
// the same code for both.
func NeedsApproval(rules []core.Rule, method, path string) bool {
	return needsApproval(slices.Values(rules), method, path)
}

func needsApproval(rules iter.Seq[core.Rule], method, path string) bool {
	if r := mostSpecific(rules, method, path); r != nil && r.Approval == core.ApprovalRequired {
		return true
	}
	return method == http.MethodHead && needsApproval(rules, http.MethodGet, path)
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
