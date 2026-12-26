package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"charm.land/lipgloss/v2"
	"golang.org/x/term"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/console"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

const (
	startLimit   = 20 * time.Second
	startRetry   = 100 * time.Millisecond
	loginTries   = 3
	logName      = "mesh.log"
	passwordHint = "The one whose hash is in this machine's config file."
)

func isTerminal(stream any) bool {
	f, ok := stream.(*os.File)
	return ok && term.IsTerminal(int(f.Fd())) && os.Getenv("TERM") != "dumb"
}

// terminal finds out about the background once, before any question.
func terminal(in io.Reader, out io.Writer) console.Terminal {
	t := console.Terminal{In: in, Out: out, Dark: true}
	inFile, okIn := in.(*os.File)
	outFile, okOut := out.(*os.File)
	if okIn && okOut {
		t.Dark = lipgloss.HasDarkBackground(inFile, outFile)
	}
	return t
}

// askMissing completes the options of init and join with questions.
func askMissing(ctx context.Context, command string, o options, t console.Terminal) (options, error) {
	if command == "join" && (o.server == "" || o.token == "") {
		ticket, err := t.AskTicket(ctx)
		if err != nil {
			return o, err
		}
		o.server, o.token = ticket.Server, ticket.Token
	}
	if _, err := os.Stat(o.config); !errors.Is(err, fs.ErrNotExist) {
		return o, nil // an existing file has both, and any other error shows when it is read
	}
	machine, err := t.AskMachine(ctx, console.Machine{Name: o.name, Advertise: o.advertise})
	o.name, o.advertise = machine.Name, machine.Advertise
	return o, err
}

// home does what this machine needs next: set it up, start its node, or show
// the node that runs.
func home(ctx context.Context, o options, stdin io.Reader, stdout io.Writer) error {
	t := terminal(stdin, stdout)
	member, err := isMember(o.config)
	if err != nil {
		return err
	}
	if !member {
		if err := setUp(ctx, o, t); err != nil {
			return err
		}
	}
	cfg, err := config.Load(o.config)
	if err != nil {
		return err
	}
	client, err := console.NewClient(cfg.Listen.Control)
	if err != nil {
		return err
	}
	if err := client.Check(ctx); !errors.Is(err, console.ErrNotRunning) {
		return attach(ctx, client, err, t, nil)
	}
	if member {
		start, err := t.AskStart(ctx, cfg.Node.Name)
		if err != nil || !start {
			return err
		}
	}
	return startAndWatch(ctx, o, cfg, client, t)
}

// isMember reports whether the machine of a config file belongs to a cluster.
func isMember(path string) (bool, error) {
	cfg, err := config.Load(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = identity.Load(cfg.Node.DataDir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// setUp creates or joins a cluster by asking.
func setUp(ctx context.Context, o options, t console.Terminal) error {
	join, err := t.AskJoin(ctx)
	if err != nil {
		return err
	}
	command := "init"
	if join {
		command, o.noRun = "join", true
	}
	if o, err = askMissing(ctx, command, o, t); err != nil {
		return err
	}
	if err := ensureConfig(o, t.Out); err != nil {
		return err
	}
	cfg, err := config.Load(o.config)
	if err != nil {
		return err
	}
	return execute(ctx, command, o, cfg, t.In, io.Discard, io.Discard)
}

// startAndWatch runs the node in this process, with the live view on top. The
// view needs the terminal, so the node logs to a file.
func startAndWatch(ctx context.Context, o options, cfg config.Config, client *console.Client, t console.Terminal) (err error) {
	path := filepath.Join(cfg.Node.DataDir, logName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // the operator chooses the data directory
	if err != nil {
		return fmt.Errorf("open log file: %w", err)
	}
	log := slog.New(slog.NewTextHandler(file, &slog.HandlerOptions{Level: o.logLevel}))
	nodeCtx, stop := context.WithCancel(ctx)
	exited, done := make(chan error, 1), make(chan struct{})
	var nodeErr error
	go func() {
		defer close(done)
		nodeErr = runNode(nodeCtx, cfg, o, log)
		exited <- nodeErr
	}()
	defer func() {
		_, _ = fmt.Fprintln(t.Out, "Stopping this node…") // the node stops either way
		stop()
		<-done
		_ = file.Close() // the log is a convenience
		if nodeErr != nil && err == nil {
			err = nodeErr
		}
		if err != nil {
			err = fmt.Errorf("%w (log: %s)", err, path)
		}
	}()
	_, _ = fmt.Fprintf(t.Out, "Starting %s…\n", cfg.Node.Name) // only information
	ready, err := waitReady(ctx, client, exited)
	if err != nil {
		return err
	}
	return attach(ctx, client, ready, t, exited)
}

// waitReady waits until the node answers. The first result is that of the last
// check, which may ask for a login.
func waitReady(ctx context.Context, client *console.Client, exited <-chan error) (answer, err error) {
	ctx, cancel := context.WithTimeout(ctx, startLimit)
	defer cancel()
	for {
		answer = client.Check(ctx)
		if !errors.Is(answer, console.ErrNotRunning) {
			return answer, nil
		}
		select {
		case err := <-exited:
			if err == nil {
				err = errors.New("the node stopped while it was starting")
			}
			return nil, err
		case <-ctx.Done():
			return nil, fmt.Errorf("the node did not start within %s", startLimit)
		case <-time.After(startRetry):
		}
	}
}

// attach logs in if checked says so, and shows the live view.
func attach(ctx context.Context, client *console.Client, checked error, t console.Terminal, exited <-chan error) error {
	if err := logIn(ctx, client, checked, t); err != nil {
		return err
	}
	return console.Run(ctx, console.Options{Client: client, In: t.In, Out: t.Out, Exited: exited})
}

func logIn(ctx context.Context, client *console.Client, checked error, t console.Terminal) error {
	if !errors.Is(checked, console.ErrLoginRequired) {
		return checked
	}
	hint := passwordHint
	for range loginTries {
		password, err := t.AskPassword(ctx, hint)
		if err != nil {
			return err
		}
		if err = client.Login(ctx, password); !errors.Is(err, console.ErrWrongPassword) {
			return err
		}
		hint = "That password is wrong. Try again."
	}
	return console.ErrWrongPassword
}

func watch(ctx context.Context, cfg config.Config, stdin io.Reader, stdout io.Writer) error {
	if !isTerminal(stdin) || !isTerminal(stdout) {
		return errors.New("the live view needs a terminal; use \"mesh status\" instead")
	}
	client, err := console.NewClient(cfg.Listen.Control)
	if err != nil {
		return err
	}
	return attach(ctx, client, client.Check(ctx), terminal(stdin, stdout), nil)
}

func status(ctx context.Context, cfg config.Config, stdin io.Reader, stdout io.Writer) error {
	client, err := console.NewClient(cfg.Listen.Control)
	if err != nil {
		return err
	}
	checked, dark := client.Check(ctx), true
	if isTerminal(stdin) && isTerminal(stdout) {
		t := terminal(stdin, stdout)
		dark, checked = t.Dark, logIn(ctx, client, checked, t)
	}
	if checked != nil {
		return checked
	}
	snapshot, err := client.Snapshot(ctx)
	if err != nil {
		return err
	}
	return console.Report(stdout, snapshot, time.Now(), dark)
}

// askAndHash asks for a password without showing it. The hash alone goes to
// standard output.
func askAndHash(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) error {
	password, err := terminal(stdin, stderr).AskNewPassword(ctx)
	if err != nil {
		return err
	}
	return printHash(password, stdout)
}
