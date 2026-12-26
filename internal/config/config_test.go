package config

import (
	"errors"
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
