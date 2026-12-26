package console

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

// window is the time that the figures and the charts cover.
const window = time.Minute

// traffic keeps the requests of the last minute, newest first.
type traffic struct {
	entries []events.Event
	from    time.Time // nothing before this time is known
}

// add merges the newest requests. A gap between two polls, or a restart of the
// node, makes the older ones useless for a rate.
func (t *traffic) add(newest []events.Event, now time.Time) {
	last := uint64(0)
	if len(t.entries) > 0 {
		last = t.entries[0].Seq
	}
	fresh := newest
	if i := slices.IndexFunc(newest, func(e events.Event) bool { return e.Seq <= last }); i >= 0 {
		fresh = newest[:i]
	}
	restarted := len(newest) > 0 && newest[0].Seq < last
	missed := len(fresh) == len(newest) && len(newest) >= requestHistory
	switch {
	case restarted || missed:
		t.entries, t.from = slices.Clone(newest), newest[len(newest)-1].Time
		if restarted && !missed {
			t.from = time.Time{}
		}
	default:
		t.entries = append(slices.Clone(fresh), t.entries...)
	}
	if i := slices.IndexFunc(t.entries, func(e events.Event) bool { return now.Sub(e.Time) > window }); i >= 0 {
		t.entries = t.entries[:i]
	}
}

func (t *traffic) span(now time.Time) time.Duration {
	return min(window, max(time.Second, now.Sub(t.from)))
}

// where returns the entries that keep allows.
func (t *traffic) where(keep func(events.Request) bool) []events.Event {
	var out []events.Event
	for _, e := range t.entries {
		if e.Request != nil && keep(*e.Request) {
			out = append(out, e)
		}
	}
	return out
}

func failed(r events.Request) bool { return r.Status >= http.StatusInternalServerError }

// nodeOf reads the node from a copy ID. It is empty if no copy answered.
func nodeOf(r events.Request) core.NodeID {
	id, _, _ := strings.Cut(string(r.Copy), "/")
	return core.NodeID(id)
}

type figures struct {
	count, perMinute int
	median, p95      float64 // milliseconds
	failedShare      float64
}

func figuresOf(entries []events.Event, span time.Duration) figures {
	f := figures{count: len(entries)}
	if f.count == 0 {
		return f
	}
	durations := make([]float64, 0, f.count)
	bad := 0
	for _, e := range entries {
		durations = append(durations, e.Request.DurationMS)
		if failed(*e.Request) {
			bad++
		}
	}
	slices.Sort(durations)
	at := func(q float64) float64 { return durations[min(f.count-1, int(q*float64(f.count)))] }
	f.perMinute = int(float64(f.count)*window.Seconds()/span.Seconds() + 0.5)
	f.median, f.p95, f.failedShare = at(0.5), at(0.95), float64(bad)/float64(f.count)
	return f
}

func millis(ms float64) string {
	switch {
	case ms >= 1000:
		return fmt.Sprintf("%.2f s", ms/1000)
	case ms < 10:
		return fmt.Sprintf("%.1f ms", ms)
	}
	return fmt.Sprintf("%.0f ms", ms)
}

func percent(share float64) string {
	if p := share * 100; p > 0 && p < 10 {
		return fmt.Sprintf("%.1f%%", p)
	}
	return fmt.Sprintf("%.0f%%", share*100)
}

func age(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%d s", max(0, int(d.Seconds())))
	case d < time.Hour:
		return fmt.Sprintf("%d min", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%d h", int(d.Hours()))
	}
	return fmt.Sprintf("%d d", int(d.Hours()/24))
}
