package control

import (
	"strings"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// parseRules reads "METHOD /path" separated by commas. A final "!" stands for
// a rule with approval.
func parseRules(text string) []core.Rule {
	var rules []core.Rule
	for item := range strings.SplitSeq(text, ",") {
		id, approval := strings.CutSuffix(strings.TrimSpace(item), "!")
		method, path, ok := strings.Cut(id, " ")
		if !ok {
			continue
		}
		r := core.Rule{Method: method, Path: path, IdempotencyKey: core.KeyRequired}
		if approval {
			r.Approval = core.ApprovalRequired
		}
		rules = append(rules, r)
	}
	return rules
}

func TestWeakensApproval(t *testing.T) {
	for _, tt := range []struct {
		name, before, put, remove string
		want                      bool
	}{
		{"remove approval rule", "POST /a!", "", "POST /a", true},
		{"remove approval rule that another one covers", "POST /a/b!, POST /a/*!", "", "POST /a/b", true},
		{"replace by plain rule", "POST /a!", "POST /a", "", true},
		{"same approval rule again", "POST /a!", "POST /a!", "", false},
		{"first approval rule", "", "POST /a!", "", false},
		{"approval for a plain rule", "POST /a", "POST /a!", "", false},

		{"exact shadows wildcard", "POST /a/*!", "POST /a/b", "", true},
		{"exact with a slash shadows wildcard", "POST /a/*!", "POST /a/b/", "", true},
		{"deep exact shadows wildcard", "POST /a/*!", "POST /a/b/c", "", true},
		{"longer wildcard shadows wildcard", "POST /a/*!", "POST /a/b/*", "", true},
		{"slash variant shadows exact", "POST /a!", "POST /a/", "", true},
		{"stricter rule below wildcard", "POST /a/*!", "POST /a/b!", "", false},
		{"plain wildcard above", "POST /a/b/*!", "POST /a/*", "", false},
		{"plain wildcard over exact", "POST /a/b!", "POST /a/*", "", false},
		{"plain wildcard beside exact", "POST /a!", "POST /a/*", "", false},
		{"other method", "POST /a/*!", "GET /a/b", "", false},
		{"other service", "POST /a/*!", "POST /b/c", "", false},
		{"name with the same start", "POST /a/*!", "POST /ab", "", false},
		{"plain rule that shadowed before", "POST /a/*!, POST /a/b", "POST /a/b", "", false},
		{"below a plain rule that shadowed before", "POST /a/*!, POST /a/b/*", "POST /a/b/c", "", false},
		{"between approval and approval", "POST /a/*!, POST /a/b/c/*!", "POST /a/b/*", "", true},

		{"approval below goes, plain above governs", "POST /a/b!, POST /a/*", "", "POST /a/b", true},
		{"remove plain rule above approval", "POST /a/*, POST /a/b!", "", "POST /a/*", false},
		{"remove plain rule that shadows", "POST /a/*!, POST /a/b", "", "POST /a/b", false},
		{"remove unknown rule", "POST /a!", "", "POST /b", false},
		{"plain rules only", "POST /a", "POST /a/b", "POST /a", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := parseRules(tt.before)
			after := withoutRule(before, tt.remove)
			for _, r := range parseRules(tt.put) {
				after = withRule(after, r)
			}
			if got := weakensApproval(before, after); got != tt.want {
				t.Errorf("weakensApproval = %t, want %t", got, tt.want)
			}
		})
	}
}
