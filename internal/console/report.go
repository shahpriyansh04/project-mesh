package console

import (
	"cmp"
	"fmt"
	"io"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
)

// Report writes the state of the cluster once. Colors are left out when w is
// not a terminal.
func Report(w io.Writer, s Snapshot, now time.Time, dark bool) error {
	t, h := newTheme(dark), assess(s)
	var b strings.Builder
	line := func(parts ...string) { b.WriteString(strings.TrimRight(strings.Join(parts, ""), " ") + "\n") }
	line(t.symbol(h.tone), " ", t.strong.Render(h.headline))
	line("  ", h.detail)
	for _, f := range h.findings {
		line("  ", t.symbol(f.tone), " ", f.title, ". ", t.soft.Render(f.detail))
	}
	const name, state, host = 24, 28, 26
	line()
	line(t.soft.Render(pad("  MACHINE", name+2) + pad("STATE", state) + "ADDRESS"))
	nodes := map[string]Node{}
	for _, n := range s.Nodes {
		nodes[string(n.ID)] = n
		of, text := nodeState(n, now)
		line("  ", pad(n.Name, name), pad(t.symbol(of)+" "+text, state), clean(n.PeerAddr))
	}
	if len(s.Services) > 0 {
		line()
		line(t.soft.Render(pad("  SERVICE", name+2) + pad("STATE", state) + pad("ADDRESS", host) + "RUNS ON"))
	}
	for _, sv := range s.Services {
		for _, c := range sv.Copies {
			of, text := copyState(c, nodes[string(c.NodeID)])
			line("  ", pad(sv.Name, name), pad(t.symbol(of)+" "+text, state), pad(address(c), host), cmp.Or(c.NodeName, string(c.NodeID)))
		}
	}
	if _, err := lipgloss.Fprint(w, b.String()); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}
