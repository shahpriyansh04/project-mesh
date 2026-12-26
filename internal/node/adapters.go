package node

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/endpointcheck"
	"github.com/shahpriyansh04/project-mesh/internal/idempotency"
)

// configFile implements control.ConfigSource.
type configFile struct{ path string }

func (f configFile) ConfigYAML() ([]byte, error) {
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return raw, nil
}

// CheckRule reads the file again, because hooks.allowed_hosts may have changed.
func (f configFile) CheckRule(r core.Rule) error {
	cfg, err := config.Load(f.path)
	if err != nil {
		return err
	}
	return cfg.CheckHooks(r)
}

// operator implements control.Resolver.
type operator struct{ resolver *idempotency.Resolver }

func (o operator) Resolve(ctx context.Context, attemptID string, completed bool, resp *core.SavedResponse) error {
	outcome := idempotency.OutcomeNotDone
	if completed {
		outcome = idempotency.OutcomeCompleted
	}
	return o.resolver.Resolve(ctx, attemptID, outcome, resp)
}

func checkEndpoint(checker *endpointcheck.Checker) control.EndpointCheckFunc {
	return func(ctx context.Context, service string, steps []control.CheckStep) (control.CheckResult, error) {
		// The control API has already asked for the confirmation.
		req := endpointcheck.Request{Service: service, ConfirmTestData: true}
		for _, s := range steps {
			req.Steps = append(req.Steps, endpointcheck.Step{Method: s.Method, Path: s.Path, Body: json.RawMessage(s.Body)})
		}
		report, err := checker.Run(ctx, req)
		if err != nil {
			return control.CheckResult{}, fmt.Errorf("endpoint check: %w", err)
		}
		out := control.CheckResult{Consistent: report.Consistent, Findings: []control.CheckFinding{}}
		for _, f := range report.Findings {
			out.Findings = append(out.Findings, control.CheckFinding(f))
		}
		return out, nil
	}
}
