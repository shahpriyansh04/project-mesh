package traffic

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// fakeClock starts on a full second.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Date(2027, 1, 4, 10, 0, 0, 0, time.UTC)} }

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func copyRequests(r *meshv1.ReportResponse, id core.CopyID) uint64 {
	for _, c := range r.GetCopies() {
		if c.GetCopyId() == string(id) {
			return c.GetSeries().GetRequests()
		}
	}
	return 0
}

func TestWindowSlides(t *testing.T) {
	clock := newFakeClock()
	r := NewRecorder(clock.now)
	// Second n gets n requests.
	for n := range 100 {
		for range n {
			r.Ingress(time.Millisecond, n%2 == 0, n%10 == 0)
			r.Sent("a", time.Millisecond, true)
		}
		for _, window := range []int{1, 10, 60} {
			got := r.Report(window)
			var want, failed, replayed uint64
			for s := max(0, n-window); s < n; s++ { // the current second is left out
				want += uint64(s)
				if s%2 == 0 {
					failed += uint64(s)
				}
				if s%10 == 0 {
					replayed += uint64(s)
				}
			}
			in := got.GetIngress()
			if in.GetRequests() != want || in.GetFailed() != failed || got.GetReplayed() != replayed ||
				copyRequests(got, "a") != want || int(got.GetCoveredSeconds()) != min(n, window) {
				t.Fatalf("second %d, window %d: got %v, want %d requests, %d failed, %d replayed", n, window, got, want, failed, replayed)
			}
		}
		clock.advance(time.Second)
	}
	clock.advance(2 * time.Minute)
	if got := r.Report(60); got.GetIngress().GetRequests() != 0 || len(got.GetCopies()) != 0 || got.GetCoveredSeconds() != 60 {
		t.Errorf("after two quiet minutes: %v", got)
	}
}

func TestClockJumps(t *testing.T) {
	c := newClock(newFakeClock().now)
	step := func(what string, passed, wall time.Duration, wantNumber, wantFrom int64) {
		t.Helper()
		for range 2 { // a second look changes nothing
			if number, from := c.at(passed, wall); number != wantNumber || from != wantFrom {
				t.Errorf("%s: second %d covered from %d, want %d and %d", what, number, from, wantNumber, wantFrom)
			}
		}
	}
	const hour = time.Hour
	step("start", 0, 0, 0, 0)
	step("running", 10*time.Second, 10*time.Second, 10, 0)
	step("small correction", 11*time.Second, 12*time.Second, 11, 0)
	step("wall clock set back", 12*time.Second, 12*time.Second-hour, 12, 0)
	step("running on", 20*time.Second, 20*time.Second-hour, 20, 0)
	step("slept for an hour", 21*time.Second, 21*time.Second, 21+slots, 22+slots)
	step("awake", 25*time.Second, 25*time.Second, 25+slots, 22+slots)
}

// Clocks that drift apart, or that NTP slews, are no sleep. A sleep is noticed
// all the same, whether the clock is read often or hardly ever.
func TestClockDrift(t *testing.T) {
	const ppm = 1e-6
	for _, tt := range []struct {
		name  string
		drift float64
		every time.Duration
	}{
		{"none", 0, time.Second},
		{"wall clock fast", 20 * ppm, 5 * time.Second},
		{"wall clock slow", -20 * ppm, 5 * time.Second},
		{"slewed", 500 * ppm, 5 * time.Second},
		{"slewed back", -500 * ppm, 5 * time.Second},
		{"read once an hour", 20 * ppm, time.Hour},
		{"read once a day", 20 * ppm, 24 * time.Hour},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newClock(newFakeClock().now)
			var passed, slept time.Duration
			read := func() (int64, int64) {
				return c.at(passed, passed+time.Duration(float64(passed)*tt.drift)+slept)
			}
			for passed = 0; passed <= 30*24*time.Hour; passed += tt.every {
				if number, from := read(); number != int64(passed/time.Second) || from != 0 {
					t.Fatalf("after %s: second %d covered from %d, though nothing happened", passed, number, from)
				}
			}
			for i := range int64(3) {
				before, _ := read()
				passed += time.Second
				slept += 5 * time.Second
				if number, from := read(); number != before+1+slots || from != number+1 {
					t.Errorf("sleep %d: second %d covered from %d after second %d", i, number, from, before)
				}
			}
			passed += tt.every
			slept += 5 * time.Second
			before := c.epoch.Load().add
			if read(); c.epoch.Load().add != before+slots {
				t.Error("a sleep between two readings was missed")
			}
		})
	}
}

func TestSleepEndsTheWindow(t *testing.T) {
	r := NewRecorder(time.Now)
	r.Ingress(time.Millisecond, false, false)
	r.Sent("a", time.Millisecond, false)
	// The same as a leap of the wall clock, seen from the next reading.
	r.clock.epoch.Store(&epoch{skew: -time.Hour})
	r.Sent("a", time.Millisecond, false)
	got := r.Report(60)
	if got.GetCoveredSeconds() != 0 || got.GetIngress().GetRequests() != 0 || len(got.GetCopies()) != 0 {
		t.Errorf("counts from before the sleep are shown as recent: %v", got)
	}
}

func TestConcurrentCounting(t *testing.T) {
	clock := newFakeClock()
	r := NewRecorder(clock.now)
	const workers, each, copies = 8, 5000, 5
	registered := map[core.CopyID]bool{}
	for i := range copies {
		registered[core.CopyID(fmt.Sprint(i))] = true
	}
	stop := make(chan struct{})
	var reader, writers sync.WaitGroup
	reader.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				if _, err := checkReport(r.Report(60), 60, registered); err != nil {
					t.Errorf("a report contradicts itself: %v", err)
				}
			}
		}
	})
	for w := range workers {
		writers.Go(func() {
			for i := range each {
				r.Ingress(time.Duration(i)*time.Microsecond, i%10 == 0, false)
				r.Sent(core.CopyID(fmt.Sprint((w+i)%copies)), time.Millisecond, false)
				if i%500 == 0 {
					clock.advance(100 * time.Millisecond)
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	reader.Wait()
	clock.advance(time.Second)
	got := r.Report(60)
	if in := got.GetIngress(); in.GetRequests() != workers*each || in.GetFailed() != workers*each/10 {
		t.Errorf("ingress = %d, %d failed, want %d, %d", in.GetRequests(), in.GetFailed(), workers*each, workers*each/10)
	}
	for i := range copies {
		if n := copyRequests(got, core.CopyID(fmt.Sprint(i))); n != workers*each/copies {
			t.Errorf("copy %d has %d requests, want %d", i, n, workers*each/copies)
		}
	}
}

// Every request arrives at a moment when the series of its copy may just be
// dropped as idle.
func TestIdleCopiesAreDroppedWithoutLoss(t *testing.T) {
	clock := newFakeClock()
	r := NewRecorder(clock.now)
	const workers = 8
	for round := range 200 {
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() { r.Sent("a", time.Millisecond, false) })
			wg.Go(func() { r.Sent(core.CopyID(fmt.Sprint("other-", round)), time.Millisecond, false) })
		}
		wg.Go(func() { r.Report(60) })
		wg.Wait()
		if n := len(*r.copies.Load()); n > 3 { // these two, and one that Report has not seen idle yet
			t.Fatalf("round %d: %d series are kept", round, n)
		}
		clock.advance(time.Second)
		if n := copyRequests(r.Report(60), "a"); n != workers {
			t.Fatalf("round %d: %d requests were counted, want %d", round, n, workers)
		}
		clock.advance((maxWindow + 1) * time.Second)
	}
}

func TestCountingDoesNotAllocate(t *testing.T) {
	r := NewRecorder(time.Now)
	r.Sent("a", 0, false)
	if n := testing.AllocsPerRun(1000, func() {
		r.Ingress(time.Millisecond, false, false)
		r.Sent("a", time.Millisecond, true)
	}); n != 0 {
		t.Errorf("counting a request allocates %v times", n)
	}
}

func TestQuantiles(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for name, next := range map[string]func() float64{
		"constant":    func() float64 { return 7.3 },
		"uniform":     func() float64 { return 1 + 200*random.Float64() },
		"exponential": func() float64 { return 0.05 + 20*random.ExpFloat64() },
		"two groups":  func() float64 { return []float64{0.3, 0.3, 0.3, 5000}[random.IntN(4)] },
	} {
		clock := newFakeClock()
		r := NewRecorder(clock.now)
		all := make([]float64, 9999)
		for i := range all {
			all[i] = next()
			r.Ingress(time.Duration(all[i]*float64(time.Millisecond)), false, false)
		}
		clock.advance(time.Second)
		slices.Sort(all)
		report, err := checkReport(r.Report(60), 60, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []float64{0.5, 0.95} {
			got, want := *quantileMS(&report.ingress.latency, q), all[int(math.Ceil(q*float64(len(all))))-1]
			if math.Abs(got-want) > 0.1*want {
				t.Errorf("%s: quantile %v = %v ms, want %v within 10 %%", name, q, got, want)
			}
		}
	}
	if quantileMS(new([latencyBuckets]uint64), 0.5) != nil {
		t.Error("there is a quantile without requests")
	}
}

func TestExtremeLatencies(t *testing.T) {
	for d, want := range map[time.Duration]int{
		-time.Second: 0, 0: 0, firstBound: 0, firstBound + 1: 1, 24 * time.Hour: latencyBuckets - 1,
	} {
		if got := latencyBucket(d); got != want {
			t.Errorf("%s is in bucket %d, want %d", d, got, want)
		}
	}
	// Other versions add up the same buckets.
	if latencyBounds[4] != 20*time.Microsecond || latencyBounds[40] != 10240*time.Microsecond {
		t.Errorf("the bounds have changed: %v", latencyBounds)
	}
}

func BenchmarkSent(b *testing.B) {
	r := NewRecorder(time.Now)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.Sent("node/service/127.0.0.1:9001", time.Millisecond, false)
		}
	})
}
