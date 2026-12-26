package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const commandTimeout = 40 * time.Second

// Node is one mesh node: a config file, a data directory and, while it runs, a
// process.
type Node struct {
	Name       string
	ID         core.NodeID // set once the node has run
	ConfigPath string
	Config     config.Config // as written at creation; the node may rewrite the file
	API        *API

	binary  string
	logPath string
	http    *http.Client

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{} // closed when cmd has ended
}

// NewLooseNode prepares a node that belongs to no cluster yet. The test runs
// the subcommands itself.
func NewLooseNode(tb TB, name string, configure func(*config.Config)) *Node {
	tb.Helper()
	binary, err := Binary()
	if err != nil {
		tb.Fatalf("%v", err)
	}
	return newNode(tb, binary, filepath.Join(tb.TempDir(), name), name, configure)
}

// newNode writes the config of a node with its own ports and directory.
func newNode(tb TB, binary, dir, name string, configure func(*config.Config)) *Node {
	tb.Helper()
	c := FastConfig()
	c.Node = config.Node{Name: name, DataDir: filepath.Join(dir, "data"), Advertise: "127.0.0.1"}
	c.Listen = config.Listen{
		Proxy: loopback(mustPort(tb)), Control: loopback(mustPort(tb)),
		Peer: loopback(mustPort(tb)), Gossip: loopback(mustPort(tb)),
	}
	if configure != nil {
		configure(&c)
	}
	n := &Node{
		Name: name, Config: c, ConfigPath: filepath.Join(dir, "mesh.yaml"),
		API: NewAPI(c.Listen.Control), binary: binary,
		logPath: filepath.Join(dir, "node.log"), http: newHTTPClient(Patience),
	}
	raw, err := yaml.Marshal(c)
	if err == nil {
		err = os.MkdirAll(dir, 0o700)
	}
	if err == nil {
		err = os.WriteFile(n.ConfigPath, raw, 0o600)
	}
	if err != nil {
		tb.Fatalf("write the config of %s: %v", name, err)
	}
	tb.Cleanup(func() {
		_ = n.Kill() // the process may have ended already
		if tb.Failed() {
			n.dumpLog(tb)
		}
	})
	return n
}

// FastConfig returns the default configuration with shorter health and hook
// intervals, so that tests do not wait for them, and the fault switch enabled.
// Raft and gossip keep the timings of the PRD.
func FastConfig() config.Config {
	c := config.Default()
	c.Health.Interval = config.Duration(300 * time.Millisecond)
	c.Hooks.InitialBackoff = config.Duration(300 * time.Millisecond)
	c.Hooks.MaxBackoff = config.Duration(3 * time.Second)
	c.Hooks.Timeout = config.Duration(2 * time.Second)
	c.Proxy.RequestTimeout = config.Duration(5 * time.Second)
	c.Faults.Enabled = true
	return c
}

// Command runs a mesh subcommand to its end and returns its output. The node's
// config file is passed as --config.
func (n *Node) Command(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	args = append(args, "--config", n.ConfigPath)
	cmd := exec.CommandContext(ctx, n.binary, args...) //nolint:gosec // the binary under test
	dieWithParent(cmd)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("mesh %s: %w: %s", args[0], err, bytes.TrimSpace(out.Bytes()))
	}
	return out.String(), nil
}

// Join obtains an identity from the cluster behind server.
func (n *Node) Join(ctx context.Context, server, token string) (string, error) {
	return n.Command(ctx, "join", "--no-run", "--server", server, "--token", token)
}

// SetBinary replaces the binary the node runs.
func (n *Node) SetBinary(path string) { n.binary = path }

// Start runs the node in the background. Use WaitReady to wait for it.
func (n *Node) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.runningLocked() {
		return nil
	}
	log, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open the log of %s: %w", n.Name, err)
	}
	defer func() { _ = log.Close() }() // the child has its own descriptor
	_, _ = fmt.Fprintf(log, "--- start %s\n", time.Now().UTC().Format(time.RFC3339Nano))
	// The process outlives this call on purpose; Stop and Kill end it.
	cmd := exec.CommandContext(context.Background(), n.binary, "run", "--config", n.ConfigPath) //nolint:gosec // the binary under test
	dieWithParent(cmd)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", n.Name, err)
	}
	exited := make(chan struct{})
	n.cmd, n.exited = cmd, exited
	go func() {
		_ = cmd.Wait() // the exit code of a killed node says nothing
		close(exited)
	}()
	return nil
}

func (n *Node) runningLocked() bool {
	if n.cmd == nil {
		return false
	}
	select {
	case <-n.exited:
		return false
	default:
		return true
	}
}

// Running reports whether the node's process exists.
func (n *Node) Running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.runningLocked()
}

// PID returns the process ID, or 0 if the node does not run.
func (n *Node) PID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.runningLocked() {
		return 0
	}
	return n.cmd.Process.Pid
}

// Stop interrupts the node as Ctrl-C does and waits for it to end. Windows has
// no interrupt for other processes, so the node is killed there.
func (n *Node) Stop() error {
	return n.end(func(p *os.Process) error {
		if p.Signal(os.Interrupt) != nil {
			return p.Kill()
		}
		return nil
	})
}

// Kill ends the node without warning.
func (n *Node) Kill() error { return n.end((*os.Process).Kill) }

func (n *Node) end(signal func(*os.Process) error) error {
	n.mu.Lock()
	cmd, exited, running := n.cmd, n.exited, n.runningLocked()
	n.mu.Unlock()
	if !running {
		return nil
	}
	if err := signal(cmd.Process); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("end %s: %w", n.Name, err)
	}
	select {
	case <-exited:
		return nil
	case <-time.After(Patience):
		_ = cmd.Process.Kill() // last resort, the error below reports the hang
		<-exited
		return fmt.Errorf("%s did not end within %s after the interrupt", n.Name, Patience)
	}
}

// WaitReady waits until the node knows a leader and learns its ID.
func (n *Node) WaitReady(ctx context.Context) error {
	err := Poll(ctx, Patience, func() error {
		if !n.Running() {
			return fmt.Errorf("%s has exited", n.Name)
		}
		st, err := n.API.Status(ctx)
		if err != nil {
			return err
		}
		if !st.HasLeader {
			return fmt.Errorf("%s knows no leader", n.Name)
		}
		n.ID = st.NodeID
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s is not ready: %w", n.Name, err)
	}
	return nil
}

// ProxyURL is the address services and clients call.
func (n *Node) ProxyURL() string { return "http://" + n.Config.Listen.Proxy }

// Log returns what the node has printed since it was created.
func (n *Node) Log() string {
	raw, err := os.ReadFile(n.logPath)
	if err != nil {
		return ""
	}
	return string(raw)
}

const dumpedLogBytes = 16 << 10

// dumpLog prints the end of the log and keeps all of it in MESH_TEST_ARTIFACTS.
func (n *Node) dumpLog(tb TB) {
	log := n.Log()
	tb.Logf("=== last output of %s (%s)\n%s", n.Name, n.ID, log[max(0, len(log)-dumpedLogBytes):])
	dir := os.Getenv("MESH_TEST_ARTIFACTS")
	if dir == "" {
		return
	}
	name := filepath.Join(dir, filepath.Base(tb.Name())+"-"+n.Name+".log")
	err := os.MkdirAll(dir, 0o700) //nolint:gosec // the developer chooses the directory
	if err := errors.Join(err, copyFile(name, n.logPath)); err != nil {
		tb.Logf("keep the log of %s: %v", n.Name, err)
	}
}

func copyFile(dst, src string) error {
	in, err := os.Open(src) //nolint:gosec // a log written by the harness
	if err != nil {
		return fmt.Errorf("copy log: %w", err)
	}
	defer func() { _ = in.Close() }() // only read
	out, err := os.Create(dst)        //nolint:gosec // the directory is chosen by the developer
	if err != nil {
		return fmt.Errorf("copy log: %w", err)
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}
