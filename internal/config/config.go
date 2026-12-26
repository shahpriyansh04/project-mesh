// Package config loads, validates and rewrites the node's YAML file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Duration is a time.Duration written as "300ms" or "2s" in YAML.
type Duration time.Duration

// Std converts to a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %q is not a duration like \"2s\"", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }

// Config is the whole YAML file. Load fills every omitted field with its default.
type Config struct {
	Node        Node            `yaml:"node"`
	Listen      Listen          `yaml:"listen"`
	Raft        Raft            `yaml:"raft"`
	Gossip      Gossip          `yaml:"gossip"`
	Health      Health          `yaml:"health"`
	Proxy       Proxy           `yaml:"proxy"`
	Idempotency Idempotency     `yaml:"idempotency"`
	Hooks       Hooks           `yaml:"hooks"`
	Dashboard   Dashboard       `yaml:"dashboard"`
	Faults      Faults          `yaml:"faults"`
	Services    []Service       `yaml:"services"`
	Rules       map[string]Rule `yaml:"rules"` // keyed by "METHOD /path"
}

// Node identifies this machine.
type Node struct {
	Name    string `yaml:"name"`
	DataDir string `yaml:"data_dir"`
	// Advertise is the host or IP other nodes use to reach this one.
	Advertise string `yaml:"advertise"`
}

// Listen holds the four listen addresses.
type Listen struct {
	Proxy   string `yaml:"proxy"`
	Control string `yaml:"control"` // dashboard and control API
	Peer    string `yaml:"peer"`    // gRPC between nodes
	Gossip  string `yaml:"gossip"`  // TCP and UDP
}

// Raft tunes consensus.
type Raft struct {
	Voters             int      `yaml:"voters"` // 3 or 5
	HeartbeatInterval  Duration `yaml:"heartbeat_interval"`
	ElectionTimeoutMin Duration `yaml:"election_timeout_min"`
	ElectionTimeoutMax Duration `yaml:"election_timeout_max"`
	SnapshotThreshold  uint64   `yaml:"snapshot_threshold"` // log entries between snapshots
}

// Gossip tunes failure detection.
type Gossip struct {
	ProbeInterval  Duration `yaml:"probe_interval"`
	ProbeTimeout   Duration `yaml:"probe_timeout"`
	SuspicionMult  int      `yaml:"suspicion_mult"`
	GossipInterval Duration `yaml:"gossip_interval"`
}

// Health tunes service health checks.
type Health struct {
	Interval         Duration `yaml:"interval"`
	Timeout          Duration `yaml:"timeout"`
	FailureThreshold int      `yaml:"failure_threshold"`
	SuccessThreshold int      `yaml:"success_threshold"`
}

// Proxy tunes request handling.
type Proxy struct {
	RequestTimeout Duration `yaml:"request_timeout"`
	// MaxProtectedBody limits the request body of keyed requests, which is
	// buffered to hash it.
	MaxProtectedBody int64 `yaml:"max_protected_body"`
}

// Idempotency tunes duplicate protection.
type Idempotency struct {
	Retention       Duration `yaml:"retention"`
	MaxResponseBody int      `yaml:"max_response_body"`
}

// Hooks tunes the failure hooks.
type Hooks struct {
	MaxAttempts    int      `yaml:"max_attempts"`
	InitialBackoff Duration `yaml:"initial_backoff"`
	MaxBackoff     Duration `yaml:"max_backoff"`
	Timeout        Duration `yaml:"timeout"`
	// AllowedHosts lists the "host" or "host:port" values that absolute hook
	// URLs may use.
	AllowedHosts []string `yaml:"allowed_hosts"`
}

// Dashboard configures access to the control API.
type Dashboard struct {
	// PasswordHash is a bcrypt hash. It is required unless listen.control is a
	// loopback address.
	PasswordHash string `yaml:"password_hash"`
}

// Faults enables the fault-injection API. Never enable it outside of tests.
type Faults struct {
	Enabled bool `yaml:"enabled"`
}

// Service is a copy that already runs and is reachable from this node.
type Service struct {
	Name       string `yaml:"name"`
	Address    string `yaml:"address"`
	Port       int    `yaml:"port"`
	HealthPath string `yaml:"health_path"`
	// Agent is set when the service runs agent tasks.
	Agent *Agent `yaml:"agent,omitempty"`
}

// Agent holds the limits of an agent's tasks. Omitted steps and running time
// take the defaults of core; omitted tokens are unlimited.
type Agent struct {
	MaxSteps   int      `yaml:"max_steps,omitempty"`
	MaxTokens  int      `yaml:"max_tokens,omitempty"`
	MaxRuntime Duration `yaml:"max_runtime,omitempty"`
}

// Rule is an endpoint rule in its YAML form.
type Rule struct {
	IdempotencyKey core.KeyPolicy `yaml:"idempotency_key"`
	// Timeout replaces proxy.request_timeout; 0 keeps it.
	Timeout    Duration            `yaml:"timeout,omitempty"`
	Repeatable bool                `yaml:"repeatable,omitempty"`
	Approval   core.ApprovalPolicy `yaml:"approval,omitempty"`
	OnUnknown  *OnUnknown          `yaml:"on_unknown,omitempty"`
}

// OnUnknown lists the hooks of a rule as "METHOD target".
type OnUnknown struct {
	Check  string `yaml:"check,omitempty"`
	Notify string `yaml:"notify,omitempty"`
}

// Default returns the configuration used for omitted fields.
func Default() Config {
	return Config{
		Node: Node{DataDir: "./data", Advertise: "127.0.0.1"},
		Listen: Listen{
			Proxy: "127.0.0.1:8080", Control: "127.0.0.1:8081",
			Peer: "0.0.0.0:7443", Gossip: "0.0.0.0:7946",
		},
		Raft: Raft{
			Voters:             3,
			HeartbeatInterval:  Duration(100 * time.Millisecond),
			ElectionTimeoutMin: Duration(300 * time.Millisecond),
			ElectionTimeoutMax: Duration(600 * time.Millisecond),
			SnapshotThreshold:  8192,
		},
		Gossip: Gossip{
			ProbeInterval:  Duration(500 * time.Millisecond),
			ProbeTimeout:   Duration(250 * time.Millisecond),
			SuspicionMult:  3,
			GossipInterval: Duration(100 * time.Millisecond),
		},
		Health: Health{
			Interval: Duration(2 * time.Second), Timeout: Duration(time.Second),
			FailureThreshold: 3, SuccessThreshold: 2,
		},
		Proxy: Proxy{RequestTimeout: Duration(30 * time.Second), MaxProtectedBody: 10 << 20},
		Idempotency: Idempotency{
			Retention: Duration(24 * time.Hour), MaxResponseBody: 1 << 20,
		},
		Hooks: Hooks{
			MaxAttempts: 5, InitialBackoff: Duration(time.Second),
			MaxBackoff: Duration(30 * time.Second), Timeout: Duration(5 * time.Second),
		},
	}
}

// Load reads and validates the file at path.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // the operator chooses the config path
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	c, err := Parse(raw)
	if err != nil {
		return Config{}, fmt.Errorf("config %s: %w", path, err)
	}
	return c, nil
}

// Parse decodes YAML over the defaults and validates it. Unknown fields are errors.
func Parse(raw []byte) (Config, error) {
	c := Default()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	for i := range c.Services {
		if c.Services[i].Address == "" {
			c.Services[i].Address = "127.0.0.1"
		}
		if c.Services[i].HealthPath == "" {
			c.Services[i].HealthPath = "/health"
		}
	}
	for id, r := range c.Rules {
		if r.IdempotencyKey == "" {
			r.IdempotencyKey = core.KeyOptional
			c.Rules[id] = r
		}
	}
	return c, c.Validate()
}

// Validate reports every problem it finds, joined into one error.
func (c Config) Validate() error {
	return errors.Join(c.validateNode(), c.validateListen(), c.validateTuning(), c.validateServices())
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{core.ErrInvalid}, args...)...)
}

func (c Config) validateNode() error {
	var errs []error
	if err := core.ValidateName(c.Node.Name); err != nil {
		errs = append(errs, fmt.Errorf("node.name: %w", err))
	}
	if c.Node.DataDir == "" {
		errs = append(errs, invalid("node.data_dir is empty"))
	}
	if c.Node.Advertise == "" {
		errs = append(errs, invalid("node.advertise is empty"))
	} else if ip := net.ParseIP(c.Node.Advertise); ip != nil && ip.IsUnspecified() {
		errs = append(errs, invalid("node.advertise must be an address other nodes can reach, not %s", ip))
	}
	return errors.Join(errs...)
}

func (c Config) validateListen() error {
	var errs []error
	for _, l := range []struct{ name, addr string }{
		{"proxy", c.Listen.Proxy}, {"control", c.Listen.Control},
		{"peer", c.Listen.Peer}, {"gossip", c.Listen.Gossip},
	} {
		if _, _, err := SplitAddr(l.addr); err != nil {
			errs = append(errs, invalid("listen.%s: %s", l.name, err))
		}
	}
	if !c.ControlIsLoopback() && c.Dashboard.PasswordHash == "" {
		errs = append(errs, invalid("dashboard.password_hash is required when listen.control is not a loopback address"))
	}
	return errors.Join(errs...)
}

func (c Config) validateTuning() error {
	var errs []error
	if c.Raft.Voters != 3 && c.Raft.Voters != 5 {
		errs = append(errs, invalid("raft.voters must be 3 or 5"))
	}
	if c.Raft.ElectionTimeoutMin < 2*c.Raft.HeartbeatInterval {
		errs = append(errs, invalid("raft.election_timeout_min must be at least twice raft.heartbeat_interval"))
	}
	if c.Raft.ElectionTimeoutMax <= c.Raft.ElectionTimeoutMin {
		errs = append(errs, invalid("raft.election_timeout_max must be above raft.election_timeout_min"))
	}
	for _, f := range []struct {
		name  string
		value int64
	}{
		{"raft.heartbeat_interval", int64(c.Raft.HeartbeatInterval)},
		{"raft.snapshot_threshold", int64(min(c.Raft.SnapshotThreshold, 1<<62))},
		{"gossip.probe_interval", int64(c.Gossip.ProbeInterval)},
		{"gossip.probe_timeout", int64(c.Gossip.ProbeTimeout)},
		{"gossip.gossip_interval", int64(c.Gossip.GossipInterval)},
		{"gossip.suspicion_mult", int64(c.Gossip.SuspicionMult)},
		{"health.interval", int64(c.Health.Interval)},
		{"health.timeout", int64(c.Health.Timeout)},
		{"health.failure_threshold", int64(c.Health.FailureThreshold)},
		{"health.success_threshold", int64(c.Health.SuccessThreshold)},
		{"proxy.request_timeout", int64(c.Proxy.RequestTimeout)},
		{"proxy.max_protected_body", c.Proxy.MaxProtectedBody},
		{"idempotency.retention", int64(c.Idempotency.Retention)},
		{"hooks.max_attempts", int64(c.Hooks.MaxAttempts)},
		{"hooks.initial_backoff", int64(c.Hooks.InitialBackoff)},
		{"hooks.max_backoff", int64(c.Hooks.MaxBackoff)},
		{"hooks.timeout", int64(c.Hooks.Timeout)},
	} {
		if f.value < 1 {
			errs = append(errs, invalid("%s must be positive", f.name))
		}
	}
	if c.Idempotency.MaxResponseBody < 0 || c.Idempotency.MaxResponseBody > 4<<20 {
		errs = append(errs, invalid("idempotency.max_response_body must be between 0 and 4194304"))
	}
	return errors.Join(errs...)
}

func (c Config) validateServices() error {
	var errs []error
	for _, s := range c.Services {
		if s.Agent != nil && s.Agent.MaxRuntime.Std()%time.Second != 0 {
			errs = append(errs, invalid("services: service %s: agent max_runtime must be in whole seconds", s.Name))
		}
	}
	seen := map[core.CopyID]bool{}
	for _, sc := range c.CoreCopies("") {
		if err := sc.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("services: %w", err))
		}
		if seen[sc.ID] {
			errs = append(errs, invalid("services: %s at %s is listed twice", sc.Service, sc.HostPort()))
		}
		seen[sc.ID] = true
	}
	if _, err := c.CoreRules(); err != nil {
		errs = append(errs, fmt.Errorf("rules: %w", err))
	}
	return errors.Join(errs...)
}

// SplitAddr splits "host:port" and checks the port.
func SplitAddr(addr string) (host string, port int, err error) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("%q must be host:port", addr)
	}
	port, err = strconv.Atoi(p)
	if err != nil || port < 0 || port > 65535 {
		return "", 0, fmt.Errorf("%q has a bad port", addr)
	}
	return host, port, nil
}

// ControlIsLoopback reports whether the control API is reachable only locally.
func (c Config) ControlIsLoopback() bool {
	host, _, err := net.SplitHostPort(c.Listen.Control)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func (s Service) toCore(id core.NodeID) core.ServiceCopy {
	return core.ServiceCopy{
		ID: core.NewCopyID(id, s.Name, s.Address, s.Port), Service: s.Name, NodeID: id,
		Address: s.Address, Port: s.Port, HealthPath: s.HealthPath, Agent: s.Agent.toCore(),
	}
}

func serviceFromCore(c core.ServiceCopy) Service {
	out := Service{Name: c.Service, Address: c.Address, Port: c.Port, HealthPath: c.HealthPath}
	if c.Agent.Enabled {
		out.Agent = &Agent{
			MaxSteps: c.Agent.MaxSteps, MaxTokens: c.Agent.MaxTokens,
			MaxRuntime: Duration(time.Duration(c.Agent.MaxRuntimeSeconds) * time.Second),
		}
	}
	return out
}

func (a *Agent) toCore() core.AgentSpec {
	if a == nil {
		return core.AgentSpec{}
	}
	out := core.AgentSpec{
		Enabled: true, MaxSteps: a.MaxSteps, MaxTokens: a.MaxTokens,
		MaxRuntimeSeconds: int(a.MaxRuntime.Std() / time.Second),
	}
	if a.MaxSteps == 0 {
		out.MaxSteps = core.DefaultTaskSteps
	}
	if a.MaxRuntime == 0 {
		out.MaxRuntimeSeconds = int(core.DefaultTaskRuntime / time.Second)
	}
	return out
}

// CoreCopies returns the configured services as copies owned by node.
func (c Config) CoreCopies(id core.NodeID) []core.ServiceCopy {
	out := make([]core.ServiceCopy, 0, len(c.Services))
	for _, s := range c.Services {
		out = append(out, s.toCore(id))
	}
	return out
}

// CoreRules returns the validated rules ordered by ID.
func (c Config) CoreRules() ([]core.Rule, error) {
	out := make([]core.Rule, 0, len(c.Rules))
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(c.Rules)) {
		r, err := c.Rules[id].toCore(id)
		if err == nil {
			err = c.CheckHooks(r)
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out = append(out, r)
	}
	return out, errors.Join(errs...)
}

// CheckHooks reports an error if a hook of r targets a host outside
// hooks.allowed_hosts.
func (c Config) CheckHooks(r core.Rule) error {
	for _, h := range []*core.Hook{r.Check, r.Notify} {
		if h == nil || !h.IsAbsolute() {
			continue
		}
		u, err := url.Parse(strings.ReplaceAll(h.Target, "{key}", "key"))
		if err != nil {
			return fmt.Errorf("%w: rule %q: %w", core.ErrInvalid, r.ID(), err)
		}
		if !slices.Contains(c.Hooks.AllowedHosts, u.Host) && !slices.Contains(c.Hooks.AllowedHosts, u.Hostname()) {
			return fmt.Errorf("%w: rule %q: hook host %s is not in hooks.allowed_hosts", core.ErrInvalid, r.ID(), u.Host)
		}
	}
	return nil
}

func (r Rule) toCore(id string) (core.Rule, error) {
	method, path, _ := strings.Cut(id, " ")
	out := core.Rule{
		Method: method, Path: path, IdempotencyKey: r.IdempotencyKey,
		TimeoutMS: r.Timeout.Std().Milliseconds(), Repeatable: r.Repeatable, Approval: r.Approval,
	}
	if r.Timeout < 0 || r.Timeout.Std()%time.Millisecond != 0 {
		return out, invalid("rule %q: timeout must be positive and in whole milliseconds", id)
	}
	if r.OnUnknown != nil {
		var err error
		if r.OnUnknown.Check != "" {
			if out.Check, err = core.ParseHook(r.OnUnknown.Check); err != nil {
				return out, fmt.Errorf("rule %q: %w", id, err)
			}
		}
		if r.OnUnknown.Notify != "" {
			if out.Notify, err = core.ParseHook(r.OnUnknown.Notify); err != nil {
				return out, fmt.Errorf("rule %q: %w", id, err)
			}
		}
	}
	return out, out.Validate()
}

func ruleFromCore(r core.Rule) Rule {
	out := Rule{
		IdempotencyKey: r.IdempotencyKey, Timeout: Duration(time.Duration(r.TimeoutMS) * time.Millisecond),
		Repeatable: r.Repeatable, Approval: r.Approval,
	}
	if r.Check != nil || r.Notify != nil {
		out.OnUnknown = &OnUnknown{}
		if r.Check != nil {
			out.OnUnknown.Check = r.Check.String()
		}
		if r.Notify != nil {
			out.OnUnknown.Notify = r.Notify.String()
		}
	}
	return out
}
