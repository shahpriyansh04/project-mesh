package console

import (
	"math"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

// A Braille character holds 2 by 4 dots.
const (
	brailleBase = '\u2800'
	dotColumns  = 2
	dotRows     = 4
)

var brailleDots = [dotRows][dotColumns]rune{{0x01, 0x08}, {0x02, 0x10}, {0x04, 0x20}, {0x40, 0x80}}

type mark int

const (
	markNone mark = iota
	markRequest
	markProtected
	markFailed // the highest wins when requests share a character
)

// chart draws every request of the last minute as a dot: time runs to the
// right, slow is up, from 0.1 ms to 1 s on a logarithmic scale.
func (t theme) chart(node Node, entries []events.Event, now time.Time, width, height int) []string {
	cells := make([][]rune, height)
	marks := make([][]mark, height)
	for y := range cells {
		cells[y], marks[y] = make([]rune, width), make([]mark, width)
	}
	for _, e := range entries {
		x := int((1 - now.Sub(e.Time).Seconds()/window.Seconds()) * float64(width*dotColumns))
		if x < 0 || width == 0 {
			continue
		}
		x = min(x, width*dotColumns-1)
		share := (math.Log10(min(1000, max(0.1, e.Request.DurationMS))) + 1) / 4
		y := int(math.Round((1 - share) * float64(height*dotRows-1)))
		cx, cy := x/dotColumns, y/dotRows
		cells[cy][cx] |= brailleDots[y%dotRows][x%dotColumns]
		m := markRequest
		switch {
		case failed(*e.Request):
			m = markFailed
		case e.Request.Protected:
			m = markProtected
		}
		marks[cy][cx] = max(marks[cy][cx], m)
	}
	quiet, note, style := t.quiet(node, now, width)
	if len(note) > width-quiet-2 {
		note, _, _ = strings.Cut(note, " since")
	}
	lines := make([]string, height)
	for y := range lines {
		lines[y] = t.chartRow(cells[y][:quiet], marks[y][:quiet])
		if quiet < width {
			text := ""
			if y == height/2 {
				text = ansi.Truncate(note, max(0, width-quiet-2), "")
			}
			lines[y] += style.Render("┊ " + text)
			lines[y] += strings.Repeat(" ", max(0, width-ansi.StringWidth(lines[y])))
			lines[y] = ansi.Truncate(lines[y], width, "")
		}
	}
	return lines
}

// quiet finds the column at which a machine stopped answering.
func (t theme) quiet(node Node, now time.Time, width int) (column int, note string, style lipgloss.Style) {
	if node.Liveness == core.Alive || node.Since == nil {
		return width, "", t.soft
	}
	column = int((1 - now.Sub(*node.Since).Seconds()/window.Seconds()) * float64(width))
	since := node.Since.Local().Format(time.TimeOnly)
	if node.Liveness == core.Dead {
		return min(width, max(0, column)), "no answer since " + since, t.bad
	}
	return min(width, max(0, column)), "slow to answer since " + since, t.warn
}

// chartRow joins neighbors of one color, to keep the output small.
func (t theme) chartRow(cells []rune, marks []mark) string {
	var b strings.Builder
	for start := 0; start < len(cells); {
		end := start + 1
		for end < len(cells) && marks[end] == marks[start] {
			end++
		}
		if marks[start] == markNone {
			b.WriteString(strings.Repeat(" ", end-start))
			start = end
			continue
		}
		var run strings.Builder
		for _, c := range cells[start:end] {
			run.WriteRune(brailleBase + c)
		}
		b.WriteString(t.marks(marks[start]).Render(run.String()))
		start = end
	}
	return b.String()
}
