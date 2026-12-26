// Package endpointcheck finds endpoints that behave differently depending on
// which copy of a service answers, such as a cart kept in one copy's memory.
//
// It sends real requests, so it must run against test data only. Every request
// carries the header "Mesh-Endpoint-Check: true" and a session ID that is new
// for each run, in "Mesh-Check-Session" and "X-Session-Id". The text
// "{session}" in a step's path or body is replaced by the same ID, and cookies
// are kept within a run.
package endpointcheck

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	maxSteps    = 50
	maxBody     = 1 << 20
	stepTimeout = 10 * time.Second
	placeholder = "{session}"
)

// Caller reaches specific copies. *proxy.Dispatcher satisfies it.
type Caller interface {
	// Routable returns the copies that can take traffic now, ordered by ID.
	Routable(service string) []core.ServiceCopy
	// DispatchTo sends one request to the named copy.
	DispatchTo(ctx context.Context, id core.CopyID, req *http.Request) (*http.Response, error)
}

// Step is one request of the sequence. Path is relative to the service and may
// have a query.
type Step struct {
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body,omitempty"`
}

// Request describes a check, in the form the control API receives it.
type Request struct {
	Service string `json:"service"`
	Steps   []Step `json:"steps"`
	// ConfirmTestData must be true: the caller knows that the steps are executed.
	ConfirmTestData bool `json:"confirm_test_data"`
}

// Finding is a step that behaves differently when its predecessors ran on
// other copies. Detail names fields and statuses, never values.
type Finding struct {
	Step   int    `json:"step"`
	Path   string `json:"path"`
	Detail string `json:"detail"`
}

// Report is the result of a check.
type Report struct {
	Consistent bool      `json:"consistent"`
	Findings   []Finding `json:"findings"`
}

// Checker runs endpoint checks. It is safe for concurrent use.
type Checker struct{ caller Caller }

// New returns a checker that sends its requests through caller.
func New(caller Caller) *Checker { return &Checker{caller: caller} }

// Run executes the steps twice on a single copy, to learn which fields change
// from run to run, and then spread across copies. It returns an error wrapping
// core.ErrInvalid for a bad request, core.ErrNoHealthyCopy when no copy is
// routable, and core.ErrConflict when there is only one.
func (c *Checker) Run(ctx context.Context, req Request) (Report, error) {
	if err := req.validate(); err != nil {
		return Report{}, err
	}
	copies := c.caller.Routable(req.Service)
	switch len(copies) {
	case 0:
		return Report{}, fmt.Errorf("endpoint check of %s: %w", req.Service, core.ErrNoHealthyCopy)
	case 1:
		return Report{}, fmt.Errorf("%w: %s has one routable copy and the check needs two", core.ErrConflict, req.Service)
	}

	single := func(int) core.CopyID { return copies[0].ID }
	want, err := c.run(ctx, req.Steps, single)
	if err != nil {
		return Report{}, err
	}
	again, err := c.run(ctx, req.Steps, single)
	if err != nil {
		return Report{}, err
	}
	found := map[int]string{}
	// Read the step number in base n. Pass k sends a step to the copy named by
	// digit k, counted from the last. Two steps differ in some digit, so some
	// pass runs them on different copies, whatever their distance.
	n := len(copies)
	for span := 1; span < max(2, len(req.Steps)); span *= n {
		got, err := c.run(ctx, req.Steps, func(step int) core.CopyID { return copies[step/span%n].ID })
		if err != nil {
			return Report{}, err
		}
		for i := range req.Steps {
			if _, known := found[i]; known {
				continue
			}
			if detail := compare(want[i], again[i], got[i]); detail != "" {
				found[i] = detail
			}
		}
	}

	report := Report{Consistent: len(found) == 0, Findings: []Finding{}}
	for i, step := range req.Steps {
		if detail, ok := found[i]; ok {
			report.Findings = append(report.Findings, Finding{Step: i, Path: step.Path, Detail: detail})
		}
	}
	return report, nil
}

func (r Request) validate() error {
	if err := core.ValidateName(r.Service); err != nil {
		return err
	}
	if !r.ConfirmTestData {
		return fmt.Errorf("%w: confirm_test_data must be true, because the steps are really executed", core.ErrInvalid)
	}
	if len(r.Steps) == 0 || len(r.Steps) > maxSteps {
		return fmt.Errorf("%w: a check needs 1 to %d steps", core.ErrInvalid, maxSteps)
	}
	methods := []string{
		http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete,
	}
	for i, s := range r.Steps {
		if !slices.Contains(methods, s.Method) {
			return fmt.Errorf("%w: step %d: unsupported method %q", core.ErrInvalid, i, s.Method)
		}
		if !strings.HasPrefix(s.Path, "/") {
			return fmt.Errorf("%w: step %d: path must start with /", core.ErrInvalid, i)
		}
		if _, err := url.ParseRequestURI(s.Path); err != nil {
			return fmt.Errorf("%w: step %d: path cannot be parsed", core.ErrInvalid, i)
		}
	}
	return nil
}

// answer is the comparable part of a response.
type answer struct {
	status int
	isJSON bool
	value  any    // decoded body if isJSON
	raw    []byte // body otherwise
}

// run executes the steps in one new session, each on the copy choose names.
func (c *Checker) run(ctx context.Context, steps []Step, choose func(step int) core.CopyID) ([]answer, error) {
	session := "check-" + rand.Text()
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("create a cookie jar: %w", err)
	}
	answers := make([]answer, len(steps))
	for i, step := range steps {
		answers[i], err = c.call(ctx, choose(i), step, session, jar)
		if err != nil {
			return nil, fmt.Errorf("endpoint check step %d: %w", i, err)
		}
	}
	return answers, nil
}

func (c *Checker) call(ctx context.Context, id core.CopyID, step Step, session string, jar http.CookieJar) (answer, error) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	// The host only gives cookies a common origin; DispatchTo ignores it.
	target := "http://check.invalid" + strings.ReplaceAll(step.Path, placeholder, session)
	body := bytes.ReplaceAll(step.Body, []byte(placeholder), []byte(session))
	req, err := http.NewRequestWithContext(ctx, step.Method, target, bytes.NewReader(body))
	if err != nil {
		return answer{}, fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Mesh-Endpoint-Check", "true")
	req.Header.Set("Mesh-Check-Session", session)
	req.Header.Set("X-Session-Id", session)
	for _, cookie := range jar.Cookies(req.URL) {
		req.AddCookie(cookie)
	}
	origin := req.URL
	resp, err := c.caller.DispatchTo(ctx, id, req)
	if err != nil {
		return answer{}, err
	}
	defer func() { _ = resp.Body.Close() }() // read errors are reported below
	jar.SetCookies(origin, resp.Cookies())

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return answer{}, fmt.Errorf("read the response of %s: %w", id, err)
	}
	if len(raw) > maxBody {
		return answer{}, fmt.Errorf("%w: the response of %s is over %d bytes", core.ErrInvalid, id, maxBody)
	}
	return parse(resp.StatusCode, raw), nil
}

func parse(status int, raw []byte) answer {
	a := answer{status: status, raw: raw}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // large IDs must not lose digits
	if dec.Decode(&a.value) != nil {
		a.value = nil
		return a
	}
	_, err := dec.Token()
	a.isJSON = errors.Is(err, io.EOF)
	return a
}

// compare describes how got differs from want, or returns "". Parts that
// already differ between want and again, two runs on one copy, are ignored.
func compare(want, again, got answer) string {
	if want.status != again.status {
		return "" // the step is not repeatable even on one copy
	}
	if want.status != got.status {
		return fmt.Sprintf("status %d on a single copy, but %d when steps run on different copies", want.status, got.status)
	}
	if !want.isJSON || !again.isJSON || !got.isJSON {
		if bytes.Equal(want.raw, again.raw) && !bytes.Equal(want.raw, got.raw) {
			return "the body differs when steps run on different copies"
		}
		return ""
	}
	volatile := map[string]bool{}
	diff("", want.value, again.value, nil, func(path string) { volatile[path] = true })
	var changed []string
	diff("", want.value, got.value, volatile, func(path string) { changed = append(changed, path) })
	if len(changed) == 0 {
		return ""
	}
	const shown = 5
	more := ""
	if len(changed) > shown {
		more = fmt.Sprintf(" and %d more", len(changed)-shown)
		changed = changed[:shown]
	}
	return "different when steps run on different copies: " + strings.Join(changed, ", ") + more
}

// diff reports the paths at which a and b differ, except below skipped ones.
// Arrays of different length are reported as a whole.
func diff(path string, a, b any, skip map[string]bool, report func(path string)) {
	if skip[label(path)] {
		return
	}
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok {
			break
		}
		keys := make([]string, 0, len(av))
		for k := range av {
			keys = append(keys, k)
		}
		for k := range bv {
			if _, ok := av[k]; !ok {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			x, inA := av[k]
			y, inB := bv[k]
			child := path + "." + k
			if inA && inB {
				diff(child, x, y, skip, report)
			} else if !skip[label(child)] {
				report(label(child))
			}
		}
		return
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			break
		}
		for i := range av {
			diff(fmt.Sprintf("%s[%d]", path, i), av[i], bv[i], skip, report)
		}
		return
	default:
		// Scalars are comparable; b may still be a container.
		switch b.(type) {
		case map[string]any, []any:
		default:
			if a == b {
				return
			}
		}
	}
	report(label(path))
}

func label(path string) string {
	if path == "" {
		return "body"
	}
	return strings.TrimPrefix(path, ".")
}
