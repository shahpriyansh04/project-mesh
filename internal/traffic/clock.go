package traffic

import (
	"sync/atomic"
	"time"
)

// clockJump is how far the wall clock may move ahead of the monotonic clock
// before the machine counts as having slept.
const clockJump = 2 * time.Second

// clock numbers the seconds since a start. Moving the wall clock back does not
// disturb it. A monotonic clock may stand still while a laptop sleeps, so what
// was counted before could look recent afterwards. When the wall clock has
// leapt ahead, the clock therefore starts over beyond everything counted.
type clock struct {
	now   func() time.Time
	start time.Time
	epoch atomic.Pointer[epoch]
}

type epoch struct {
	skew time.Duration // of the wall clock against the monotonic one
	add  int64         // seconds left out so far
	from int64         // the first second that is covered from its beginning
}

func newClock(now func() time.Time) *clock {
	c := &clock{now: now, start: now()}
	c.epoch.Store(&epoch{})
	return c
}

// read returns the current second and the first one that is fully covered.
func (c *clock) read() (number, from int64) {
	t := c.now()
	passed := max(0, t.Sub(c.start))
	return c.at(passed, t.Round(0).Sub(c.start.Round(0)))
}

// at is read for the time passed on the monotonic and on the wall clock.
func (c *clock) at(passed, wall time.Duration) (number, from int64) {
	for {
		e, skew := c.epoch.Load(), wall-passed
		number = int64(passed/time.Second) + e.add
		if (skew - e.skew).Abs() <= clockJump {
			return number, e.from
		}
		next := &epoch{skew: skew, add: e.add, from: e.from}
		if skew > e.skew {
			next.add += slots
			next.from = number + slots + 1
		}
		c.epoch.CompareAndSwap(e, next)
	}
}
