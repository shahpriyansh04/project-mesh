// Command mesh runs a Project Mesh node.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/console"
	"github.com/shahpriyansh04/project-mesh/internal/node"
)

// version is set by the build with -ldflags "-X main.version=...".
var version = "0.1.0"

const usage = `Project Mesh, a small service mesh.

Usage:
  mesh [--config FILE]
      In a terminal: set this machine up if needed, start its node and show the
      live view.
  mesh watch [--config FILE]
      Show the live view of a node that already runs.
  mesh status [--config FILE]
      Print the health of the cluster, its machines and services once.
  mesh init [--config FILE] [--name NAME] [--advertise HOST]
      Create a cluster with this machine as its first node.
  mesh join --server HOST:PORT --token TOKEN [--config FILE] [--name NAME] [--advertise HOST] [--no-run]
      Join a cluster and run the node. The dashboard creates the token.
  mesh run [--config FILE] [--log-level LEVEL]
      Run a node that has been initialized or has joined.
  mesh check-config [--config FILE]
      Check a config file.
  mesh hash-password
      Ask for a dashboard password, or read it from standard input, and print
      its hash.
  mesh version
      Print the version.

--name and --advertise create the config file if it does not exist. In a
terminal, mesh asks for what is missing.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		if errors.Is(err, console.ErrCanceled) {
			fmt.Fprintln(os.Stderr, "Stopped. Nothing else was changed.")
			return
		}
		fmt.Fprintln(os.Stderr, "mesh:", err)
		stop()
		os.Exit(1) //nolint:gocritic // stop has just been called by hand
	}
}

type options struct {
	config, name, advertise string
	server, token           string
	noRun                   bool
	logLevel                slog.Level
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if isTerminal(stdin) && isTerminal(stdout) && (len(args) == 0 || args[0] == "-config" || strings.HasPrefix(args[0], "--config")) {
		opts, err := parseFlags("", args, stderr)
		if err != nil {
			return err
		}
		return home(ctx, opts, stdin, stdout)
	}
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, usage)
		return errors.New("no command given")
	}
	command := args[0]
	switch command {
	case "version", "--version":
		_, err := fmt.Fprintln(stdout, version)
		return err
	case "help", "-h", "--help":
		_, err := io.WriteString(stdout, usage)
		return err
	case "hash-password":
		// The questions go to stderr, so that the hash can go to a file.
		if isTerminal(stdin) && isTerminal(stderr) {
			return askAndHash(ctx, stdin, stdout, stderr)
		}
		return hashPassword(stdin, stdout)
	case "init", "join", "run", "check-config", "watch", "status":
	default:
		return fmt.Errorf("unknown command %q; see \"mesh help\"", command)
	}
	opts, err := parseFlags(command, args[1:], stderr)
	if err != nil {
		return err
	}
	if command == "init" || command == "join" {
		if opts, err = prepare(ctx, command, opts, stdin, stdout); err != nil {
			return err
		}
	}
	cfg, err := config.Load(opts.config)
	if err != nil {
		return err
	}
	return execute(ctx, command, opts, cfg, stdin, stdout, stderr)
}

// prepare completes the options of init and join, and creates the config file.
func prepare(ctx context.Context, command string, o options, stdin io.Reader, stdout io.Writer) (options, error) {
	if isTerminal(stdin) && isTerminal(stdout) {
		var err error
		if o, err = askMissing(ctx, command, o, terminal(stdin, stdout)); err != nil {
			return o, err
		}
	}
	if command == "join" && (o.server == "" || o.token == "") {
		return o, errors.New("join needs --server and --token")
	}
	return o, ensureConfig(o, stdout)
}

// execute runs a command that has its options and its config.
func execute(ctx context.Context, command string, opts options, cfg config.Config, stdin io.Reader, stdout, stderr io.Writer) error {
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: opts.logLevel}))
	switch command {
	case "watch":
		return watch(ctx, cfg, stdin, stdout)
	case "status":
		return status(ctx, cfg, stdin, stdout)
	case "check-config":
		_, err := fmt.Fprintln(stdout, "config is valid")
		return err
	case "init":
		if err := node.Init(ctx, cfg, version, log); err != nil {
			return fmt.Errorf("create cluster: %w", err)
		}
		_, err := fmt.Fprintf(stdout, "Cluster created. Start this node with: mesh run --config %s\n", opts.config)
		return err
	case "join":
		if err := join(ctx, cfg, opts, stdout); err != nil || opts.noRun {
			return err
		}
	}
	return runNode(ctx, cfg, opts, log)
}

func parseFlags(command string, args []string, stderr io.Writer) (options, error) {
	var o options
	fl := flag.NewFlagSet(strings.TrimSpace("mesh "+command), flag.ContinueOnError)
	fl.SetOutput(stderr)
	fl.StringVar(&o.config, "config", "mesh.yaml", "config file")
	fl.TextVar(&o.logLevel, "log-level", slog.LevelInfo, "debug, info, warn or error")
	if command == "init" || command == "join" {
		fl.StringVar(&o.name, "name", "", "node name, used when the config file is created")
		fl.StringVar(&o.advertise, "advertise", "", "address of this machine for other nodes, used when the config file is created")
	}
	if command == "join" {
		fl.StringVar(&o.server, "server", "", "peer address of any member, host:port")
		fl.StringVar(&o.token, "token", "", "join token")
		fl.BoolVar(&o.noRun, "no-run", false, "only join, do not run the node")
	}
	if err := fl.Parse(args); err != nil {
		return o, err
	}
	if fl.NArg() > 0 {
		return o, fmt.Errorf("unexpected argument %q", fl.Arg(0))
	}
	return o, nil
}

// ensureConfig writes a minimal config file if there is none.
func ensureConfig(o options, stdout io.Writer) error {
	_, err := os.Stat(o.config)
	if err == nil {
		if o.name != "" || o.advertise != "" {
			_, err = fmt.Fprintf(stdout, "Using the existing %s; --name and --advertise are ignored.\n", o.config)
		}
		return err
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("check config: %w", err)
	}
	if o.name == "" || o.advertise == "" {
		return fmt.Errorf("%s does not exist; create it, or pass --name and --advertise", o.config)
	}
	raw := fmt.Appendf(nil, "node:\n  name: %q\n  advertise: %q\n", o.name, o.advertise)
	if _, err := config.Parse(raw); err != nil {
		return err
	}
	return config.WriteFileAtomic(o.config, raw)
}

func join(ctx context.Context, cfg config.Config, o options, stdout io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := node.Join(ctx, cfg, version, o.server, o.token); err != nil {
		return err
	}
	_, err := fmt.Fprintln(stdout, "Joined the cluster.")
	return err
}

func runNode(ctx context.Context, cfg config.Config, o options, log *slog.Logger) error {
	n, err := node.New(o.config, cfg, version, log) //nolint:contextcheck // New starts nothing that ctx could end; Run gets it
	if err != nil {
		return err
	}
	return n.Run(ctx)
}

func hashPassword(stdin io.Reader, stdout io.Writer) error {
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read password: %w", err)
	}
	return printHash(strings.TrimRight(line, "\r\n"), stdout)
}

func printHash(password string, stdout io.Writer) error {
	if len(password) < 8 {
		return errors.New("the password needs at least 8 characters")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	_, err = fmt.Fprintln(stdout, string(hash))
	return err
}
