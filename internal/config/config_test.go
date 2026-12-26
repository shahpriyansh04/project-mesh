package config

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const sample = `# my laptop
node:
  name: laptop-a # keep me
services:
  - name: payments
    port: 9003
rules:
  POST /payments:
    idempotency_key: required
    on_unknown:
      check: GET /payments/status?key={key}
      notify: POST /alerts/payment-unknown
`

func TestParseAppliesDefaults(t *testing.T) {
	c, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	copies := c.CoreCopies("n1")
	if copies[0].HealthPath != "/health" || copies[0].HostPort() != "127.0.0.1:9003" {
		t.Errorf("copy = %+v", copies[0])
	}
	rules, err := c.CoreRules()
	if err != nil || rules[0].Check.Target != "/payments/status?key={key}" {
		t.Errorf("rules = %+v, %v", rules, err)
	}
}

func TestParseRejects(t *testing.T) {
	for name, yaml := range map[string]string{
		"unknown field":         "node: {name: a}\nnope: 1",
		"bad name":              "node: {name: A_b}",
		"four voters":           "node: {name: a}\nraft: {voters: 4}",
		"remote without login":  "node: {name: a}\nlisten: {control: \"0.0.0.0:8081\"}",
		"bad duration":          "node: {name: a}\nhealth: {interval: 2}",
		"unlisted hook host":    "node: {name: a}\nrules: {POST /p: {on_unknown: {check: GET http://evil.test/x}}}",
		"service listed twice":  "node: {name: a}\nservices: [{name: x, port: 1}, {name: x, port: 1}]",
		"rule without a method": "node: {name: a}\nrules: {/p: {}}",
	} {
		if _, err := Parse([]byte(yaml)); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestRewriteKeepsTheRest(t *testing.T) {
	c, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	rules, _ := c.CoreRules()
	out, err := Rewrite([]byte(sample), []core.ServiceCopy{{Service: "users", Address: "127.0.0.1", Port: 9001, HealthPath: "/up"}}, rules)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "# keep me") || !strings.Contains(string(out), "# my laptop") {
		t.Errorf("comments were lost:\n%s", out)
	}
	back, err := Parse(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Services) != 1 || back.Services[0].Name != "users" || back.Rules["POST /payments"].OnUnknown == nil {
		t.Errorf("round trip lost data: %+v", back)
	}
}

const agentSample = `node: {name: laptop-a}
proxy: {request_timeout: 20s}
services:
  - {name: trip, port: 9401, agent: {max_steps: 30, max_tokens: 20000, max_runtime: 90m}}
  - {name: plain, port: 9402, agent: {}}
  - {name: tool, port: 9403}
rules:
  POST /bookings:
    idempotency_key: required
    approval: required
    on_unknown: {check: "GET /bookings/status?key={key}"}
  POST /model/*: {timeout: 5m, repeatable: true}
  GET /fast: {timeout: 1500ms}
`

func TestAgentsAndRuleOptions(t *testing.T) {
	c, err := Parse([]byte(agentSample))
	if err != nil {
		t.Fatal(err)
	}
	copies := c.CoreCopies("n1")
	for i, want := range []core.AgentSpec{
		{Enabled: true, MaxSteps: 30, MaxTokens: 20000, MaxRuntimeSeconds: 5400},
		{Enabled: true, MaxSteps: core.DefaultTaskSteps, MaxRuntimeSeconds: 3600},
		{},
	} {
		if copies[i].Agent != want {
			t.Errorf("%s: agent = %+v, want %+v", copies[i].Service, copies[i].Agent, want)
		}
	}
	rules, err := c.CoreRules()
	if err != nil {
		t.Fatal(err)
	}
	want := []core.Rule{
		{Method: "GET", Path: "/fast", IdempotencyKey: core.KeyOptional, TimeoutMS: 1500},
		{
			Method: "POST", Path: "/bookings", IdempotencyKey: core.KeyRequired, Approval: core.ApprovalRequired,
			Check: &core.Hook{Method: "GET", Target: "/bookings/status?key={key}"},
		},
		{Method: "POST", Path: "/model/*", IdempotencyKey: core.KeyOptional, TimeoutMS: 300_000, Repeatable: true},
	}
	if !reflect.DeepEqual(rules, want) {
		t.Errorf("rules = %+v, want %+v", rules, want)
	}

	// The node compares file and state, so a rewrite must not change anything.
	out, err := Rewrite([]byte(agentSample), copies, rules)
	if err != nil {
		t.Fatal(err)
	}
	back, err := Parse(out)
	if err != nil {
		t.Fatalf("%v in\n%s", err, out)
	}
	if got := back.CoreCopies("n1"); !reflect.DeepEqual(got, copies) {
		t.Errorf("copies after a rewrite = %+v, want %+v", got, copies)
	}
	if got, _ := back.CoreRules(); !reflect.DeepEqual(got, want) {
		t.Errorf("rules after a rewrite = %+v, want %+v", got, want)
	}
}

func TestAgentsAndRuleOptionsAreValidated(t *testing.T) {
	for _, tt := range []struct{ service, rule, message string }{
		{"agent: {max_step: 1}", "", "max_step"},
		{"agent: {max_steps: 1001}", "", "service x: invalid input: agent max_steps"},
		{"agent: {max_steps: -1}", "", "agent max_steps"},
		{"agent: {max_tokens: -1}", "", "agent max_tokens"},
		{"agent: {max_runtime: -1s}", "", "agent max_runtime"},
		{"agent: {max_runtime: 1500ms}", "", "whole seconds"},
		{"agent: {max_runtime: 60}", "", "is not a duration"},
		{"agent: true", "", "true"},
		{"", "timeout: 11m", "at most 10m"},
		{"", "timeout: -1s", "must be positive"},
		{"", "timeout: 10us", "whole milliseconds"},
		{"", "timeout: 30", "is not a duration"},
		{"", "repeatable: often", "often"},
		{"", "approval: maybe", "approval must be required"},
	} {
		_, err := Parse([]byte("node: {name: a}\nservices: [{name: x, port: 1, " + tt.service + "}]\nrules: {POST /p: {" + tt.rule + "}}"))
		if !errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), tt.message) {
			t.Errorf("%s%s: err = %v, want ErrInvalid with %q", tt.service, tt.rule, err, tt.message)
		}
	}
}
