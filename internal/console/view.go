package console

import (
	"cmp"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	margin        = 2
	panelFrame    = 9 // lines around an open form
	maxFindings   = 3
	tallRow       = 3
	nameWidth     = 24
	figureWidth   = 11
	minChartWidth = 16
)

var tabNames = [tabCount]string{"Machines", "Services", "Requests", "Events"}

func (m *model) View() tea.View {
	v := tea.NewView(m.render())
	v.AltScreen = true
	v.WindowTitle = "Project Mesh"
	if m.snapshot != nil {
		v.WindowTitle = m.snapshot.Status.Name + ": " + m.health.headline
	}
	return v
}

func (m *model) render() string {
	width := m.lineWidth()
	head := m.header(width)
	foot := []string{"", m.footer(width)}
	if m.notice.text != "" {
		style := m.theme.accent
		if m.notice.bad {
			style = m.theme.bad
		}
		foot = append([]string{"", style.Render(m.notice.text)}, foot[1:]...)
	}
	room := max(1, m.height-len(head)-len(foot))
	body := m.body(width, room)
	body = body[:min(len(body), room)]
	for len(body) < room {
		body = append(body, "")
	}
	lines := append(append(head, body...), foot...)
	for i, line := range lines {
		lines[i] = strings.Repeat(" ", margin) + ansi.Truncate(line, width, "…")
	}
	return strings.Join(lines, "\n")
}

func (m *model) lineWidth() int { return max(20, m.width-2*margin) }

// between puts right at the end of the line.
func between(left, right string, width int) string {
	gap := width - ansi.StringWidth(left) - ansi.StringWidth(right)
	if gap < 1 {
		return left
	}
	return left + strings.Repeat(" ", gap) + right
}

func (m *model) header(width int) []string {
	t := m.theme
	brand := t.request.Render("◆ ") + t.strong.Render("Project Mesh")
	if m.snapshot == nil {
		state := "Connecting to " + m.client.URL()
		if m.lost != nil {
			state = sentence(m.lost) + " Trying again."
		}
		return []string{"", brand, "", t.soft.Render(state)}
	}
	s := *m.snapshot
	live := t.symbol(toneOK) + t.soft.Render(" live, from "+s.Status.Name)
	if m.lost != nil {
		live = t.symbol(toneBad) + t.bad.Render(" not live, trying again")
	}
	lines := []string{"", between(brand, live, width), ""}
	lines = append(lines, t.symbol(m.health.tone)+" "+t.strong.Render(m.health.headline))
	if m.panel != nil {
		return append(lines, t.rule.Render(strings.Repeat("─", width)))
	}
	for _, line := range strings.Split(ansi.Wordwrap(m.health.detail, width-2, ""), "\n") {
		lines = append(lines, "  "+t.soft.Render(line))
	}
	// A single problem is already in the headline; its remedy still helps.
	if len(m.health.findings) > 0 {
		lines = append(lines, "")
	}
	for i, f := range m.health.findings {
		if i == maxFindings && len(m.health.findings) > maxFindings+1 {
			lines = append(lines, t.soft.Render(fmt.Sprintf("  and %d more", len(m.health.findings)-i)))
			break
		}
		lines = append(lines, "  "+t.symbol(f.tone)+" "+f.title+"  "+t.soft.Render(f.detail))
	}
	return append(lines, "", m.readings(s, width), "", m.tabs(), t.rule.Render(strings.Repeat("─", width)))
}

func (m *model) readings(s Snapshot, width int) string {
	t, q := m.theme, quorumOf(s)
	f := figuresOf(m.traffic.where(func(events.Request) bool { return true }), m.traffic.span(m.now()))
	leader := "none"
	if s.Status.HasLeader {
		leader = cmp.Or(m.node(s.Status.LeaderID).Name, string(s.Status.LeaderID))
	}
	parts := []string{
		t.soft.Render("voting ") + fmt.Sprintf("%d of %d", q.up, q.voters),
		t.soft.Render("leader ") + leader,
		t.soft.Render("requests ") + strconv.Itoa(f.perMinute) + t.soft.Render(" a minute"),
	}
	if f.count > 0 {
		parts = append(parts, t.soft.Render("typical ")+millis(f.median), t.soft.Render("failed ")+percent(f.failedShare))
	}
	line := strings.Join(parts, t.rule.Render("  │  "))
	if ansi.StringWidth(line) > width {
		line = strings.Join(parts, "  ")
	}
	return line
}

func (m *model) tabs() string {
	names := make([]string, tabCount)
	for i, name := range tabNames {
		style := m.theme.soft
		if tab(i) == m.tab {
			style = m.theme.tab
		}
		names[i] = style.Render(name)
	}
	return strings.Join(names, "   ")
}

func (m *model) footer(width int) string {
	type hint struct{ key, does string }
	var hints []hint
	switch {
	case m.panel != nil && m.panel.invite != nil:
		hints = []hint{{"c", "copy for macOS and Linux"}, {"w", "copy for Windows"}, {"esc", "close"}}
	case m.panel != nil && m.panel.yesNo:
		hints = []hint{{"←→", "choose"}, {"enter", "confirm"}, {"esc", "cancel"}}
	case m.panel != nil:
		hints = []hint{{"enter", "next"}, {"shift+tab", "back"}, {"esc", "cancel"}}
	default:
		hints = []hint{{"tab", "switch"}, {"↑↓", "select"}, {"a", "add machine"}, {"s", "add service"}}
		if m.tab == tabMachines || m.tab == tabServices {
			hints = append(hints, hint{"x", "remove"})
		}
		quit := "quit"
		if m.exited != nil {
			quit = "quit and stop this node"
		}
		hints = append(hints, hint{"q", quit})
	}
	parts := make([]string, len(hints))
	for i, h := range hints {
		parts[i] = m.theme.accent.Render(h.key) + " " + m.theme.soft.Render(h.does)
	}
	return between(strings.Join(parts, "  "), m.theme.soft.Render(m.client.URL()), width)
}

func (m *model) body(width, room int) []string {
	switch {
	case m.snapshot == nil:
		return nil
	case m.panel != nil && m.panel.invite != nil:
		return m.inviteLines(width)
	case m.panel != nil:
		lines := strings.Split(m.panel.form.View(), "\n")
		if m.panel.title != "" {
			lines = append([]string{m.theme.strong.Render(m.panel.title), ""}, lines...)
		}
		return lines
	}
	switch m.tab {
	case tabServices:
		return m.serviceLines(width, room)
	case tabRequests:
		return m.requestLines(width, room)
	case tabEvents:
		return m.eventLines(room)
	case tabMachines, tabCount:
	}
	return m.machineLines(width, room)
}

func (m *model) inviteLines(width int) []string {
	t, p := m.theme, m.panel
	if names := m.joined(p); len(names) > 0 {
		return []string{t.symbol(toneOK) + " " + t.strong.Render(listed(names)+" joined"), "", t.soft.Render("Press enter to go on.")}
	}
	lines := []string{t.strong.Render(p.title), ""}
	left := p.invite.ExpiresAt.Sub(m.now())
	if left <= 0 {
		return append(lines, t.symbol(toneBad)+" The token has expired. Press esc, then a for a new one.")
	}
	lines = append(lines, "Run this on the new machine. It asks for a name and starts there.", "")
	for _, system := range []struct{ name, program string }{{"macOS and Linux", unixProgram}, {"Windows", windowsProgram}} {
		lines = append(lines, t.soft.Render(system.name))
		command := ansi.Hardwrap(p.invite.command(system.program), width-2, true)
		for _, line := range strings.Split(command, "\n") {
			lines = append(lines, "  "+t.accent.Render(line))
		}
		lines = append(lines, "")
	}
	return append(lines, t.symbol(toneIdle)+t.soft.Render(" Waiting for the machine to join. The command works once, for another "+age(left)+"."))
}

// visible returns the first row to show so that the selected one is in view.
func visible(selected, total, room int) (first, last int) {
	room = max(1, room)
	first = max(0, min(selected-room/2, total-room))
	return first, min(total, first+room)
}

func (m *model) pointer(selected bool) string {
	if selected {
		return m.theme.selected.Render("› ")
	}
	return "  "
}

func pad(s string, width int) string {
	s = ansi.Truncate(s, width-1, "…")
	return s + strings.Repeat(" ", width-ansi.StringWidth(s))
}

func padLeft(s string, width int) string {
	return strings.Repeat(" ", max(0, width-ansi.StringWidth(s))) + s
}

func (m *model) machineLines(width, room int) []string {
	t, nodes := m.theme, m.snapshot.Nodes
	const around = 2 // the titles and the note
	height, gap := 1, false
	if len(nodes)*tallRow+around <= room {
		height, gap = tallRow, len(nodes)*(tallRow+1)-1+around <= room
	}
	figureCount := 3
	chart := width - margin - nameWidth - figureCount*figureWidth
	if chart < minChartWidth {
		figureCount = 1
		chart = max(0, width-margin-nameWidth-figureWidth)
	}
	title := "LAST MINUTE, SLOW IS UP"
	if len(title) >= chart {
		title = "LAST MINUTE"
	}
	titles := pad("  MACHINE", margin+nameWidth) + pad(title, max(1, chart))
	for _, title := range []string{"PER MIN", "95% UNDER", "FAILED"}[:figureCount] {
		titles += padLeft(title, figureWidth)
	}
	lines := []string{t.soft.Render(titles)}
	first, last := visible(m.cursor[tabMachines], len(nodes), (room-around)/height)
	for i := first; i < last; i++ {
		lines = append(lines, m.machineRow(nodes[i], i == m.cursor[tabMachines], chart, height, figureCount)...)
		if gap && i < last-1 {
			lines = append(lines, "")
		}
	}
	note := "Each dot is a request that entered through " + m.snapshot.Status.Name
	if m.snapshot.Status.EventsDropped > 0 {
		note += ", sampled"
	}
	if last-first < len(nodes) {
		note = fmt.Sprintf("%d to %d of %d. ", first+1, last, len(nodes)) + note
	}
	return append(lines, t.soft.Render("  "+note))
}

func (m *model) machineRow(n Node, selected bool, chart, height, figureCount int) []string {
	t := m.theme
	entries := m.requestsOf(n.ID)
	name := n.Name
	if selected {
		name = t.selected.Render(name)
	}
	of, state := nodeState(n, m.now())
	left := []string{m.pointer(selected) + t.symbol(of) + " " + name}
	if height > 1 {
		host, _, _ := strings.Cut(n.PeerAddr, ":")
		if h, _, err := net.SplitHostPort(n.PeerAddr); err == nil {
			host = h
		}
		left = append(left, "    "+t.tone(of).Render(state), "    "+t.soft.Render(clean(host)))
	}
	f := figuresOf(entries, m.traffic.span(m.now()))
	values := []string{strconv.Itoa(f.perMinute), "–", "–"}
	if f.count > 0 {
		values[1], values[2] = millis(f.p95), percent(f.failedShare)
	}
	figures := ""
	for i, v := range values[:figureCount] {
		style := t.ink
		if i == 2 && f.failedShare > 0 {
			style = t.bad
		}
		figures += padLeft(style.Render(v), figureWidth)
	}
	lines := t.chart(n, entries, m.now(), chart, height)
	for i := range lines {
		lines[i] = pad(left[i], margin+nameWidth) + lines[i]
		if i == height/2 {
			lines[i] += figures
		}
	}
	return lines
}

func nodeState(n Node, now time.Time) (tone, string) {
	since := ""
	if n.Since != nil {
		since = age(now.Sub(*n.Since))
	}
	switch {
	case n.Liveness == core.Dead && since == "":
		return toneBad, "never seen"
	case n.Liveness == core.Dead:
		return toneBad, "down for " + since
	case n.Liveness == core.Suspected:
		return toneWarn, "slow to answer, " + since
	case n.Draining:
		return toneWarn, "leaving"
	case n.RaftRole == "leader":
		return toneOK, "leader, up " + since
	}
	return toneOK, "up " + since
}

func address(c Copy) string { return clean(net.JoinHostPort(c.Address, strconv.Itoa(c.Port))) }

func (m *model) serviceLines(width, room int) []string {
	t, copies := m.theme, m.copies()
	if len(copies) == 0 {
		return []string{"", "  No services yet. Start one, then press " + t.accent.Render("s") + " to add its address."}
	}
	const service, machine, where = 22, 20, 24
	state := max(18, width-margin-service-machine-where-figureWidth)
	lines := []string{t.soft.Render(pad("  SERVICE", margin+service) + pad("RUNS ON", machine) + pad("STATE", state) +
		pad("ADDRESS", where) + padLeft("TYPICAL", figureWidth))}
	first, last := visible(m.cursor[tabServices], len(copies), room-1)
	for i := first; i < last; i++ {
		c := copies[i]
		selected := i == m.cursor[tabServices]
		name := c.Service
		// The name stands at the first copy only, so that groups are visible.
		if i > first && copies[i-1].Service == c.Service && !selected {
			name = ""
		}
		if selected {
			name = t.selected.Render(name)
		}
		of, text := copyState(c, m.node(c.NodeID))
		f := figuresOf(m.traffic.where(func(r events.Request) bool { return r.Copy == c.ID }), window)
		typical := "–"
		if f.count > 0 {
			typical = millis(f.median)
		}
		lines = append(lines, m.pointer(selected)+pad(name, service)+pad(cmp.Or(c.NodeName, string(c.NodeID)), machine)+
			pad(t.symbol(of)+" "+text, state)+pad(t.soft.Render(address(c)), where)+padLeft(typical, figureWidth))
	}
	return lines
}

func (m *model) requestLines(width, room int) []string {
	t, list := m.theme, m.snapshot.Requests
	if len(list) == 0 {
		return []string{"", "  No requests yet. They show up here when they enter through " + m.snapshot.Status.Name + "."}
	}
	const clock, status, took, ran = 10, 8, 10, 18
	path := max(20, width-margin-clock-status-took-ran-18)
	lines := []string{t.soft.Render(pad("  TIME", margin+clock) + pad("STATUS", status) + pad("REQUEST", path) + padLeft("TOOK", took) +
		"  " + pad("RAN ON", ran) + "MARKS")}
	first, last := visible(m.cursor[tabRequests], len(list), room-1)
	for i := first; i < last; i++ {
		r := *list[i].Request
		style := t.ink
		if failed(r) {
			style = t.bad
		}
		marks := ""
		for _, mark := range []struct {
			on   bool
			text string
		}{{r.Protected, "protected"}, {r.Replayed, "replayed"}, {r.Retried, "retried"}} {
			if mark.on {
				marks += mark.text + " "
			}
		}
		code := strconv.Itoa(r.Status)
		if failed(r) {
			code = "✕ " + code
		}
		lines = append(lines, m.pointer(i == m.cursor[tabRequests])+pad(t.soft.Render(list[i].Time.Local().Format(time.TimeOnly)), clock)+
			pad(style.Render(code), status)+pad(r.Method+" "+r.Path, path)+padLeft(millis(r.DurationMS), took)+
			"  "+pad(cmp.Or(m.node(nodeOf(r)).Name, "no copy"), ran)+t.protected.Render(strings.TrimSpace(marks)))
	}
	return lines
}

func (m *model) eventLines(room int) []string {
	t, list := m.theme, m.snapshot.Events
	if len(list) == 0 {
		return []string{"", "  Nothing has happened yet."}
	}
	var lines []string
	first, last := visible(m.cursor[tabEvents], len(list), room)
	for i := first; i < last; i++ {
		lines = append(lines, m.pointer(i == m.cursor[tabEvents])+t.soft.Render(pad(list[i].Time.Local().Format(time.TimeOnly), 10)+
			pad(string(list[i].Type), 13))+list[i].Message)
	}
	return lines
}
