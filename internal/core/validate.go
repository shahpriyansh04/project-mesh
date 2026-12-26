package core

import (
	"fmt"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

var (
	namePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	methods     = []string{
		http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions,
	}
)

// ValidateName checks a node or service name: lower-case letters, digits and
// inner hyphens, at most 63 characters.
func ValidateName(name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("%w: name %q must be 1-63 lower-case letters, digits or inner hyphens", ErrInvalid, name)
	}
	return nil
}

// Validate checks the user-supplied fields of a copy.
func (c ServiceCopy) Validate() error {
	if err := ValidateName(c.Service); err != nil {
		return err
	}
	if c.Address == "" || strings.ContainsAny(c.Address, "/ ") {
		return fmt.Errorf("%w: service %s: bad address %q", ErrInvalid, c.Service, c.Address)
	}
	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("%w: service %s: port %d is out of range", ErrInvalid, c.Service, c.Port)
	}
	if !strings.HasPrefix(c.HealthPath, "/") {
		return fmt.Errorf("%w: service %s: health path must start with /", ErrInvalid, c.Service)
	}
	if err := c.Agent.validate(); err != nil {
		return fmt.Errorf("service %s: %w", c.Service, err)
	}
	return nil
}

func (a AgentSpec) validate() error {
	switch {
	case !a.Enabled && a != AgentSpec{}:
		return fmt.Errorf("%w: limits are set but the service is not an agent", ErrInvalid)
	case !a.Enabled:
		return nil
	case a.MaxSteps < 1 || a.MaxSteps > MaxTaskSteps:
		return fmt.Errorf("%w: agent max_steps must be between 1 and %d", ErrInvalid, MaxTaskSteps)
	case a.MaxTokens < 0:
		return fmt.Errorf("%w: agent max_tokens must not be negative", ErrInvalid)
	case a.MaxRuntimeSeconds < 1:
		return fmt.Errorf("%w: agent max_runtime must be at least 1 s", ErrInvalid)
	case int64(a.MaxRuntimeSeconds) > int64(math.MaxInt64/time.Second):
		return fmt.Errorf("%w: agent max_runtime is too long", ErrInvalid) // it would overflow time.Duration
	}
	return nil
}

// ID returns the rule's identity, "METHOD /path".
func (r Rule) ID() string { return r.Method + " " + r.Path }

// Validate checks a rule. Whether an absolute hook URL is allowed is up to the
// config, not to this method.
func (r Rule) Validate() error {
	if !slices.Contains(methods, r.Method) {
		return fmt.Errorf("%w: rule %q: unsupported method", ErrInvalid, r.ID())
	}
	segments := strings.Split(r.Path, "/")
	if len(segments) < 2 || segments[0] != "" || ValidateName(segments[1]) != nil {
		return fmt.Errorf("%w: rule %q: path must start with /<service>", ErrInvalid, r.ID())
	}
	if strings.Contains(strings.TrimSuffix(r.Path, "/*"), "*") {
		return fmt.Errorf("%w: rule %q: * is allowed only as a final /*", ErrInvalid, r.ID())
	}
	if r.IdempotencyKey != KeyOptional && r.IdempotencyKey != KeyRequired {
		return fmt.Errorf("%w: rule %q: idempotency_key must be optional or required", ErrInvalid, r.ID())
	}
	if r.TimeoutMS < 0 || r.TimeoutMS > MaxRuleTimeout.Milliseconds() {
		return fmt.Errorf("%w: rule %q: timeout must be at most %s", ErrInvalid, r.ID(), MaxRuleTimeout)
	}
	if r.Approval != ApprovalNone && r.Approval != ApprovalRequired {
		return fmt.Errorf("%w: rule %q: approval must be required or left out", ErrInvalid, r.ID())
	}
	for _, h := range []*Hook{r.Check, r.Notify} {
		if h == nil {
			continue
		}
		if err := h.Validate(); err != nil {
			return fmt.Errorf("rule %q: %w", r.ID(), err)
		}
	}
	return nil
}

// Matches reports whether the rule covers method and the mesh path. A trailing
// slash is not significant.
func (r Rule) Matches(method, path string) bool {
	if r.Method != method {
		return false
	}
	if prefix, ok := strings.CutSuffix(r.Path, "/*"); ok {
		return strings.HasPrefix(path, prefix+"/") && len(path) > len(prefix)+1
	}
	return strings.TrimSuffix(r.Path, "/") == strings.TrimSuffix(path, "/")
}

// ParseHook parses "METHOD target".
func ParseHook(s string) (*Hook, error) {
	method, target, ok := strings.Cut(strings.TrimSpace(s), " ")
	if !ok {
		return nil, fmt.Errorf("%w: hook %q must be \"METHOD target\"", ErrInvalid, s)
	}
	h := &Hook{Method: method, Target: strings.TrimSpace(target)}
	return h, h.Validate()
}

// String formats the hook the way ParseHook reads it.
func (h Hook) String() string { return h.Method + " " + h.Target }

// IsAbsolute reports whether the hook targets a URL outside the mesh.
func (h Hook) IsAbsolute() bool { return !strings.HasPrefix(h.Target, "/") }

// Validate checks the method and target of a hook.
func (h Hook) Validate() error {
	if !slices.Contains(methods, h.Method) {
		return fmt.Errorf("%w: hook %q: unsupported method", ErrInvalid, h.String())
	}
	u, err := url.Parse(strings.ReplaceAll(h.Target, "{key}", "key"))
	if err != nil {
		return fmt.Errorf("%w: hook %q: %w", ErrInvalid, h.String(), err)
	}
	if h.IsAbsolute() && ((u.Scheme != "http" && u.Scheme != "https") || u.Host == "") {
		return fmt.Errorf("%w: hook %q: target must be a mesh path or an http(s) URL", ErrInvalid, h.String())
	}
	return nil
}
