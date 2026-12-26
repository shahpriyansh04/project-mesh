package tasks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	// maxCapture limits how much of an answer is held to count its tokens and
	// save it. It is the largest max_response_body.
	maxCapture = 4 << 20
	// maxContentType limits the content type that is saved with an answer.
	maxContentType = 255
	// maxStepTokens keeps a nonsensical usage field from overflowing the sum.
	maxStepTokens = 1 << 40
)

// stepHash identifies the exact request of a step.
func stepHash(r core.StepRequest) string {
	h := sha256.New()
	for _, field := range []string{
		"step/1", string(r.Kind), r.Service, r.Method, r.Path, r.ContentType, string(r.Body), r.Name,
	} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		_, _ = h.Write(size[:]) // a hash never fails
		_, _ = io.WriteString(h, field)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// finished is the saved answer to a step.
type finished struct {
	step     core.Step
	replayed bool
}

// runStep carries out one step, or returns the saved answer. ctx ends when the
// agent leaves. That stops the waiting, but not a call that was made.
//
// Every round begins with a committed command, so a task that was stopped or
// moved while the step waited is noticed before anything is sent.
func (m *Manager) runStep(ctx context.Context, start state.StepStart) (finished, *apiError) {
	for try := 0; ; try++ {
		if try > 0 && !m.wait(ctx, try) {
			return finished{}, errStopping
		}
		res, fail := m.beginStep(ctx, start)
		if fail != nil {
			return finished{}, fail
		}
		if res.Verdict == state.StepFinished {
			return finished{*res.Step, res.Replayed}, nil
		}
		if res.Verdict == state.StepPaused {
			m.publishID(start.TaskID, fmt.Sprintf("step %d waits for a person", start.Number))
		}
		if res.Verdict != state.StepGo {
			return finished{}, verdictError(res.Verdict)
		}
		ans := m.call(ctx, start.TaskID, start.Number, *start.Request)
		switch ans.code {
		case "":
			return m.finishStep(ctx, start, ans)
		case "in_progress", "outcome_unknown", codeCutOff:
			if fail := m.awaitRecord(ctx, start); fail != nil {
				return finished{}, fail
			}
		case "no_quorum", "draining", "no_healthy_copy":
			return finished{}, &apiError{http.StatusServiceUnavailable, ans.code, "the call was not sent; repeat the step"}
		case "unknown_service":
			// It was registered when the step was saved, so it may come back.
			return finished{}, &apiError{http.StatusServiceUnavailable, "no_healthy_copy", "the service is no longer registered; repeat the step"}
		default:
			m.opts.Logger.Error("the call of a step was refused", "task", start.TaskID, "step", start.Number, "code", ans.code)
			return finished{}, &apiError{http.StatusInternalServerError, "internal", "the call was refused by the mesh"}
		}
	}
}

// wait pauses between rounds. It returns false if the agent or the node leaves.
func (m *Manager) wait(ctx context.Context, try int) bool {
	t := time.NewTimer(backoff(try-1, retryMin, retryMax))
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
	case <-m.stopping:
	}
	return false
}

func (m *Manager) beginStep(ctx context.Context, start state.StepStart) (state.BeginStepResult, *apiError) {
	if m.isStopping() || ctx.Err() != nil {
		return state.BeginStepResult{}, errStopping
	}
	if t, ok := m.opts.Store.TaskStatus(start.TaskID); ok && start.Number <= t.Steps {
		start.Request, start.Value = nil, nil // the state has them; only the hash is compared
	}
	ctx, cancel := context.WithTimeout(ctx, proposeTimeout)
	defer cancel()
	res, err := m.opts.Client.BeginStep(ctx, start)
	switch {
	case err == nil:
		return res, nil
	case undecided(err):
		return res, errNoQuorum
	default:
		return res, m.commandError(err)
	}
}

// codeCutOff stands for an answer that broke off after its start.
const codeCutOff = "cut_off"

// callAnswer is what came of the call of a step.
type callAnswer struct {
	code     string // error code of the mesh, or "" for an answer of the service
	saved    core.SavedResponse
	tokens   int
	replayed bool // the answer to an earlier attempt
}

// call sends the request of a step through the Protector, which sends it only
// if no other attempt ran or may still run. It returns once the call has ended,
// even if the agent has left.
func (m *Manager) call(ctx context.Context, taskID string, number int, req core.StepRequest) (ans callAnswer) {
	path, escaped, query, err := state.SplitStepPath(req.Path)
	if err != nil {
		return callAnswer{code: "bad_request"} // cannot be: it was checked before it was saved
	}
	header := http.Header{}
	if req.ContentType != "" {
		header.Set("Content-Type", req.ContentType)
	}
	mesh := "/" + req.Service
	r := (&http.Request{
		Method: req.Method, URL: &url.URL{Path: mesh + path, RawPath: mesh + escaped, RawQuery: query},
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: header,
		Body: io.NopCloser(bytes.NewReader(req.Body)), ContentLength: int64(len(req.Body)),
	}).WithContext(context.WithoutCancel(ctx))
	w := &capture{header: http.Header{}}
	defer func() {
		// An answer that was too large to be buffered broke off. Its outcome is
		// saved without the body, so the record tells how to go on.
		if p := recover(); p != nil {
			if err, ok := p.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
				panic(p)
			}
			ans = callAnswer{code: codeCutOff}
		}
	}()
	m.opts.Protector.ServeProtected(w, r, core.ProtectedRequest{
		Service: req.Service, Path: path, Key: core.StepKey(taskID, number),
		Rule: m.opts.Store.MatchRule(req.Method, mesh+path),
	})
	return w.answer()
}

// capture is an http.ResponseWriter that keeps an answer in memory.
type capture struct {
	header   http.Header
	status   int
	body     []byte
	overflow bool
}

func (c *capture) Header() http.Header { return c.header }

func (c *capture) WriteHeader(status int) {
	if c.status == 0 && status >= http.StatusOK {
		c.status = status
	}
}

// Write drops what is too much. An error would look like a client that left.
func (c *capture) Write(p []byte) (int, error) {
	c.WriteHeader(http.StatusOK)
	if len(c.body)+len(p) > maxCapture {
		c.overflow, c.body = true, nil
	}
	if !c.overflow {
		c.body = append(c.body, p...)
	}
	return len(p), nil
}

func (c *capture) answer() callAnswer {
	if code := c.header.Get(headerError); code != "" {
		return callAnswer{code: code}
	}
	ans := callAnswer{
		saved:    core.SavedResponse{StatusCode: c.status},
		replayed: c.header.Get("Mesh-Idempotent-Replay") != "",
	}
	contentType := c.header.Get("Content-Type")
	if contentType != "" && len(contentType) <= maxContentType {
		ans.saved.Header = http.Header{"Content-Type": {contentType}}
	}
	omitted := c.overflow || c.header.Get("Mesh-Body-Omitted") != ""
	if !omitted && c.status < http.StatusMultipleChoices {
		ans.tokens = usage(contentType, c.body)
	}
	ans.saved.Body = c.body
	if omitted || len(c.body) > core.MaxStepResult {
		ans.saved = withoutBody(ans.saved)
	}
	return ans
}

// withoutBody does what the state machine does with an answer that is too large.
func withoutBody(r core.SavedResponse) core.SavedResponse {
	return core.SavedResponse{StatusCode: r.StatusCode, BodyOmitted: true}
}

// usage returns the tokens that a model server says it used.
func usage(contentType string, body []byte) int {
	if media, _, err := mime.ParseMediaType(contentType); err != nil || media != "application/json" {
		return 0
	}
	var reply struct {
		Usage struct {
			Total      float64 `json:"total_tokens"`
			Prompt     float64 `json:"prompt_tokens"`
			Completion float64 `json:"completion_tokens"`
			Input      float64 `json:"input_tokens"`
			Output     float64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &reply) != nil {
		return 0
	}
	u := reply.Usage
	for _, n := range []float64{u.Total, u.Prompt + u.Completion, u.Input + u.Output} {
		if n > 0 {
			return int(min(n, maxStepTokens))
		}
	}
	return 0
}

// finishStep commits an answer. The agent gets it only afterwards. If that
// fails, the record still has the answer for whoever asks for the step next.
func (m *Manager) finishStep(ctx context.Context, start state.StepStart, ans callAnswer) (finished, *apiError) {
	var res state.FinishStepResult
	err := m.persist(context.WithoutCancel(ctx), func(ctx context.Context) (err error) {
		res, err = m.opts.Client.FinishStep(ctx, start.TaskID, start.Turn, start.Number, ans.saved, ans.tokens)
		return err
	})
	switch {
	case undecided(err):
		return finished{}, errNoQuorum
	case err != nil:
		return finished{}, m.commandError(err)
	case res.Verdict != state.StepFinished:
		return finished{}, verdictError(res.Verdict)
	case res.Earlier != nil:
		return finished{*res.Earlier, true}, nil
	}
	saved := ans.saved
	if res.BodyOmitted {
		saved = withoutBody(saved)
	}
	return finished{core.Step{
		Request: core.StepRequest{Kind: core.StepCall}, State: core.StepDone, Response: &saved,
	}, ans.replayed}, nil
}

// awaitRecord waits until another round can bring the step further: the
// earlier attempt has an answer, may be repeated, or is gone, or the turn is
// over. It lets the task wait for a person if only that can settle the outcome.
func (m *Manager) awaitRecord(ctx context.Context, start state.StepStart) *apiError {
	changed, unwatch := m.opts.Store.Watch()
	defer unwatch()
	// The record that was just answered from may not have arrived here yet.
	if err := m.barrier(ctx); err != nil {
		return errNoQuorum
	}
	key := state.StepRecordKey(start.TaskID, core.Step{Number: start.Number, Request: *start.Request})
	for try := 1; ; {
		t, ok := m.opts.Store.TaskStatus(start.TaskID)
		if !ok || t.Turn != start.Turn || t.State != core.TaskRunning ||
			t.Last.Number != start.Number || t.Last.State != core.StepStarted {
			return nil
		}
		rec, ok := m.opts.Store.Record(key)
		switch {
		case !ok || rec.State == core.RecordCompleted || rec.RetryAllowed:
			return nil
		case rec.State == core.RecordUnknown && rec.HookPhase != core.HookPending:
			committed, fail := m.pause(ctx, start)
			if committed {
				return fail
			}
			if !m.wait(ctx, try) {
				return errStopping
			}
			try++
			continue
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return errStopping
		case <-m.stopping:
			return errStopping
		}
	}
}

// pause proposes once to let the task wait for a person. It returns true if
// that is decided: without an error if the outcome was settled in the meantime.
func (m *Manager) pause(ctx context.Context, start state.StepStart) (bool, *apiError) {
	ctx, cancel := context.WithTimeout(ctx, proposeTimeout)
	defer cancel()
	verdict, err := m.opts.Client.PauseOutcome(ctx, start.TaskID, start.Turn, start.Number)
	switch {
	case undecided(err):
		return false, nil
	case err != nil:
		return true, m.commandError(err)
	case verdict == state.StepGo:
		return true, nil
	}
	m.publishID(start.TaskID, fmt.Sprintf("the outcome of step %d is unknown", start.Number))
	return true, verdictError(verdict)
}

func (m *Manager) isStopping() bool {
	select {
	case <-m.stopping:
		return true
	default:
		return false
	}
}
