// Package health checks the copies registered to this node and announces which
// of them can take traffic.
package health

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// firstRetry is the initial pause between checks of a copy that has never
	// been healthy. It doubles up to the configured interval.
	firstRetry = 100 * time.Millisecond
	// settle limits how often a burst of state changes is looked at. Every
	// idempotency record changes the state, and copies rarely do.
	settle = 50 * time.Millisecond
)

// Publisher announces the health of a copy. core.Membership satisfies it.
type Publisher interface {
	PublishHealth(id core.CopyID, healthy bool)
}

// Options holds what a Checker needs. All fields are required.
type Options struct {
	NodeID    core.NodeID
	Store     *state.Store
	Publisher Publisher
	Config    config.Health
	Events    *events.Bus
	Logger    *slog.Logger
}

// Checker runs the health checks of one node.
type Checker struct {
	opts   Options
	client *http.Client
}

// New returns a checker. Call Run to start it.
func New(opts Options) *Checker {
	return &Checker{opts: opts, client: &http.Client{
		Timeout: opts.Config.Timeout.Std(),
		// A new connection each time also proves that the service accepts one.
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

type watched struct {
	copied core.ServiceCopy
	cancel context.CancelFunc
	done   chan struct{}
}

// Run checks every copy registered to this node until ctx ends. Each copy has
// its own goroutine, so a slow one delays no other. It returns ctx.Err() after
// all checks have stopped.
func (c *Checker) Run(ctx context.Context) error {
	changed, stopWatching := c.opts.Store.Watch()
	defer stopWatching()
	var wg sync.WaitGroup
	defer wg.Wait()

	running := map[core.CopyID]watched{}
	for {
		c.reconcile(ctx, &wg, running)
		if !pause(ctx, settle) {
			return ctx.Err()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// reconcile starts and stops checks so that they match the registered copies.
func (c *Checker) reconcile(ctx context.Context, wg *sync.WaitGroup, running map[core.CopyID]watched) {
	want := map[core.CopyID]core.ServiceCopy{}
	for _, sc := range c.opts.Store.Copies() {
		if sc.NodeID == c.opts.NodeID {
			want[sc.ID] = sc
		}
	}
	for id, w := range running {
		if want[id] == w.copied {
			continue // unchanged
		}
		w.cancel()
		<-w.done // a late result must not follow the announcement below
		delete(running, id)
		c.opts.Publisher.PublishHealth(id, false)
	}
	for id, sc := range want {
		if _, ok := running[id]; ok {
			continue
		}
		checkCtx, cancel := context.WithCancel(ctx)
		w := watched{copied: sc, cancel: cancel, done: make(chan struct{})}
		running[id] = w
		c.opts.Publisher.PublishHealth(id, false)
		wg.Go(func() {
			defer close(w.done)
			defer cancel()
			c.watch(checkCtx, sc)
		})
	}
}

// watch checks one copy until ctx ends.
func (c *Checker) watch(ctx context.Context, sc core.ServiceCopy) {
	interval := c.opts.Config.Interval.Std()
	// Spreads the checks of copies that were registered together.
	spread := time.Duration(rand.Int64N(int64(interval))) //nolint:gosec // jitter needs no secrecy

	healthy, everHealthy := false, false
	streak := 0 // consecutive results that disagree with healthy
	retry := min(firstRetry, interval)
	for {
		start := time.Now()
		err := c.check(ctx, sc)
		if ctx.Err() != nil {
			return
		}
		if (err == nil) == healthy {
			streak = 0
		} else {
			streak++
		}
		if streak >= c.threshold(healthy, everHealthy) {
			healthy, streak = !healthy, 0
			c.announce(sc, healthy, err)
		}

		wait := interval - time.Since(start)
		switch {
		case !everHealthy && !healthy:
			wait = retry
			retry = min(2*retry, interval)
		case !everHealthy:
			everHealthy = true
			wait = spread
		}
		if !pause(ctx, wait) {
			return
		}
	}
}

// threshold returns how many results in a row change the current verdict. One
// success is enough for a copy that never failed after working.
func (c *Checker) threshold(healthy, everHealthy bool) int {
	switch {
	case healthy:
		return c.opts.Config.FailureThreshold
	case everHealthy:
		return c.opts.Config.SuccessThreshold
	default:
		return 1
	}
}

func (c *Checker) announce(sc core.ServiceCopy, healthy bool, cause error) {
	c.opts.Publisher.PublishHealth(sc.ID, healthy)
	if healthy {
		c.opts.Logger.Info("copy is healthy", "copy", sc.ID)
		c.opts.Events.Publish(events.TypeHealth, fmt.Sprintf("%s at %s is healthy", sc.Service, sc.HostPort()))
		return
	}
	c.opts.Logger.Warn("copy is unhealthy", "copy", sc.ID, "error", cause)
	c.opts.Events.Publish(events.TypeHealth, fmt.Sprintf("%s at %s is unhealthy", sc.Service, sc.HostPort()))
}

// check returns nil if the copy answered with a 2xx status in time.
func (c *Checker) check(ctx context.Context, sc core.ServiceCopy) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+sc.HostPort()+sc.HealthPath, nil)
	if err != nil {
		return fmt.Errorf("build the health check: %w", err)
	}
	req.Header.Set("User-Agent", "mesh-health-check")
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("health check: %w", err)
	}
	defer func() { _ = resp.Body.Close() }() // only the status matters
	// Lets a service finish its reply instead of seeing a reset.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("health check: status %s", strings.TrimSpace(resp.Status))
	}
	return nil
}

// pause waits for d and reports whether ctx is still active.
func pause(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
