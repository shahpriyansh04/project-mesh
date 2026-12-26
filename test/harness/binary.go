package harness

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// Version is the version the harness builds into the binary.
const Version = "0.1.0"

// builds caches the binaries of this process by version.
type builds struct {
	mu   sync.Mutex
	dir  string
	done map[string]string
}

var built = builds{done: map[string]string{}}

// Binary returns the mesh binary under test: MESH_BIN if set, otherwise a
// build of ./cmd/mesh made once per process.
func Binary() (string, error) {
	if p := os.Getenv("MESH_BIN"); p != "" {
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", fmt.Errorf("resolve MESH_BIN: %w", err)
		}
		if _, err := os.Stat(abs); err != nil { //nolint:gosec // the developer chooses the binary
			return "", fmt.Errorf("MESH_BIN: %w", err)
		}
		return abs, nil
	}
	return BuildVersion(Version)
}

// BuildVersion builds ./cmd/mesh so that it reports the given version.
func BuildVersion(version string) (string, error) {
	built.mu.Lock()
	defer built.mu.Unlock()
	if p, ok := built.done[version]; ok {
		return p, nil
	}
	root, err := ModuleRoot()
	if err != nil {
		return "", err
	}
	if built.dir == "" {
		if built.dir, err = os.MkdirTemp("", "mesh-bin-"); err != nil {
			return "", fmt.Errorf("create the build directory: %w", err)
		}
	}
	out := filepath.Join(built.dir, "mesh-"+version)
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	args := []string{"build", "-ldflags", "-X main.version=" + version, "-o", out}
	if os.Getenv("MESH_RACE") == "1" {
		args = append(args, "-race")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", append(args, "./cmd/mesh")...) //nolint:gosec // fixed command
	cmd.Dir = root
	if msg, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build ./cmd/mesh: %w\n%s", err, msg)
	}
	built.done[version] = out
	return out, nil
}

// RemoveBuilds deletes the binaries built by this process. Call it once, after
// all tests.
func RemoveBuilds() {
	built.mu.Lock()
	defer built.mu.Unlock()
	if built.dir != "" {
		_ = os.RemoveAll(built.dir) // leftovers in the temp dir are harmless
	}
	built.dir = ""
	clear(built.done)
}
