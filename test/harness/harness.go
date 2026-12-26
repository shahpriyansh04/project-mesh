// Package harness runs real mesh nodes as separate processes on loopback, next
// to in-process test services whose side effects are counted. The end-to-end
// tests, the fault runs and the benchmarks are built on it.
//
// Environment:
//
//	MESH_BIN             use this binary instead of building ./cmd/mesh
//	MESH_RACE=1          build the binary with the race detector
//	MESH_TEST_CLUSTERS   clusters that may run at the same time (default 3)
//	MESH_TEST_ARTIFACTS  directory that receives node logs of failed tests
package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// Patience is the deadline for anything that should happen "soon". It is long
// because it only costs time when a test fails.
const Patience = 45 * time.Second

const pollInterval = 50 * time.Millisecond

// TB is the part of testing.TB the harness needs, so that programs other than
// tests can use it through RunStandalone.
type TB interface {
	Helper()
	Name() string
	Context() context.Context
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
	Failed() bool
	Cleanup(func())
	TempDir() string
}

// Eventually polls check until it returns nil. It fails the test with the last
// error once the deadline has passed.
func Eventually(tb TB, timeout time.Duration, what string, check func() error) {
	tb.Helper()
	if err := Poll(tb.Context(), timeout, check); err != nil {
		tb.Fatalf("%s: not within %s: %v", what, timeout, err)
	}
}

// Consistently fails the test if check returns an error at any time within d.
func Consistently(tb TB, d time.Duration, what string, check func() error) {
	tb.Helper()
	for deadline := time.Now().Add(d); time.Now().Before(deadline); sleep(tb.Context().Done(), pollInterval) {
		if err := check(); err != nil {
			tb.Fatalf("%s: %v", what, err)
		}
	}
}

// Poll calls check until it returns nil, the timeout passes or ctx ends. It
// returns the last error of check.
func Poll(ctx context.Context, timeout time.Duration, check func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := check()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		if !sleep(ctx.Done(), pollInterval) {
			return errors.Join(err, ctx.Err())
		}
	}
}

// sleep waits for d and reports false if done was closed first.
func sleep(done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-done:
		return false
	}
}

// RunStandalone runs f with a TB outside of "go test". Cleanups run before it
// returns. The error describes the failures reported by f.
func RunStandalone(ctx context.Context, name string, log io.Writer, f func(TB)) error {
	ctx, cancel := context.WithCancel(ctx)
	s := &standalone{ctx: ctx, name: name, log: log}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f(s)
	}()
	<-done
	cancel()
	s.runCleanups()
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.errs...)
}

type standalone struct {
	ctx  context.Context
	name string
	log  io.Writer

	mu       sync.Mutex
	errs     []error
	cleanups []func()
}

func (s *standalone) Helper()                  {}
func (s *standalone) Name() string             { return s.name }
func (s *standalone) Context() context.Context { return s.ctx }

func (s *standalone) Logf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.log, format+"\n", args...) // a progress message, nothing depends on it
}

func (s *standalone) Errorf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, fmt.Errorf("%s: "+format, append([]any{s.name}, args...)...))
}

func (s *standalone) Fatalf(format string, args ...any) {
	s.Errorf(format, args...)
	runtime.Goexit()
}

func (s *standalone) Failed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.errs) > 0
}

func (s *standalone) Cleanup(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanups = append(s.cleanups, f)
}

func (s *standalone) runCleanups() {
	for {
		s.mu.Lock()
		n := len(s.cleanups)
		if n == 0 {
			s.mu.Unlock()
			return
		}
		f := s.cleanups[n-1]
		s.cleanups = s.cleanups[:n-1]
		s.mu.Unlock()
		f()
	}
}

func (s *standalone) TempDir() string {
	dir, err := os.MkdirTemp("", "mesh-standalone-")
	if err != nil {
		s.Fatalf("create a temporary directory: %v", err)
	}
	s.Cleanup(func() { _ = os.RemoveAll(dir) }) // leftovers in the temp dir are harmless
	return dir
}

// slots limits how many clusters run at once, across parallel tests.
var slots = sync.OnceValue(func() chan struct{} {
	n, err := strconv.Atoi(os.Getenv("MESH_TEST_CLUSTERS"))
	if err != nil || n < 1 {
		n = 3
	}
	return make(chan struct{}, n)
})

func takeSlot(tb TB) {
	s := slots()
	s <- struct{}{}
	tb.Cleanup(func() { <-s })
}

// ModuleRoot returns the directory of go.mod above the working directory.
func ModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("find the module root: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("find the module root: no go.mod above the working directory")
		}
		dir = parent
	}
}
