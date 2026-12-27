package tasks

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	headerError = "Mesh-Error"
	// maxRequest limits a request to the API. Text of the largest size can take
	// six times the room in JSON.
	maxRequest = 6*core.MaxStepResult + 64<<10
	maxKeyLen  = 255
	maxName    = 255
)

var methods = []string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	http.MethodPatch, http.MethodDelete, http.MethodOptions,
}

// apiError is an answer that is not a result.
type apiError struct {
	status        int
	code, message string
}

var (
	errNoQuorum = &apiError{http.StatusServiceUnavailable, "no_quorum", "no majority of nodes confirmed the change; repeat the request"}
	errStopping = &apiError{http.StatusServiceUnavailable, "draining", "this node is stopping"}
	errBadToken = &apiError{http.StatusUnauthorized, "bad_token", "the token does not belong to this task"}
	errNotFound = &apiError{http.StatusNotFound, "not_found", "there is no such task"}
	errBodySize = &apiError{
		http.StatusRequestEntityTooLarge, "body_too_large",
		fmt.Sprintf("inputs, values and request bodies are limited to %d KB", core.MaxStepResult>>10),
	}
)

func badRequest(format string, args ...any) *apiError {
	return &apiError{http.StatusBadRequest, "bad_request", fmt.Sprintf(format, args...)}
}

func verdictError(v state.StepVerdict) *apiError {
	switch v {
	case state.StepPaused:
		return &apiError{http.StatusConflict, "task_paused", "the task waits for a person; end the run with {\"paused\":true}"}
	case state.StepStopped:
		return &apiError{http.StatusConflict, "task_stopped", "the task has ended; end the run"}
	case state.StepNotOwner:
		return &apiError{http.StatusConflict, "not_owner", "this turn is over; end the run"}
	case state.StepMismatch:
		return &apiError{http.StatusUnprocessableEntity, "step_mismatch", "the step differs from the saved one, so the task has failed"}
	default:
		return &apiError{http.StatusInternalServerError, "internal", "unexpected state of the step"}
	}
}

// commandError translates the refusal of a command.
func (m *Manager) commandError(err error) *apiError {
	switch {
	case errors.Is(err, errTooLarge):
		return errBodySize
	case errors.Is(err, core.ErrInvalid):
		return badRequest("%s", err)
	case errors.Is(err, core.ErrUnknownService):
		return &apiError{http.StatusNotFound, "unknown_service", err.Error()}
	case errors.Is(err, core.ErrNotFound):
		return errNotFound
	case errors.Is(err, core.ErrConflict):
		return &apiError{http.StatusConflict, "conflict", err.Error()}
	case undecided(err):
		return errNoQuorum
	default:
		m.opts.Logger.Error("task command failed", "err", err)
		return &apiError{http.StatusInternalServerError, "internal", "the change could not be saved"}
	}
}

func (e *apiError) write(w http.ResponseWriter) {
	type detail struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	w.Header().Set(headerError, e.code)
	writeJSON(w, e.status, map[string]detail{"error": {e.code, e.message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // fails only if the client is gone
}

// Handler serves the paths below /_mesh/tasks on the proxy.
func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /_mesh/tasks", m.serveStart)
	mux.HandleFunc("GET /_mesh/tasks/{id}", m.serveGet)
	mux.HandleFunc("POST /_mesh/tasks/{id}/steps/{n}", m.serveStep)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		(&apiError{http.StatusNotFound, "not_found", "there is nothing at this path"}).write(w)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.ready(r.Context()) != nil {
			errNoQuorum.write(w)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (m *Manager) serveStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Agent  string          `json:"agent"`
		Input  json.RawMessage `json:"input"`
		Limits core.TaskLimits `json:"limits"`
	}
	fail := readJSON(w, r, &body)
	keys := r.Header.Values("Idempotency-Key")
	if fail == nil && (len(keys) > 1 || (len(keys) == 1 && !validKey(keys[0]))) {
		fail = &apiError{http.StatusBadRequest, "bad_key", "Idempotency-Key must be sent once, with 1 to 255 printable ASCII characters"}
	}
	if fail != nil {
		fail.write(w)
		return
	}
	req := core.StartTask{Agent: body.Agent, Input: body.Input, Limits: body.Limits}
	if len(keys) == 1 {
		req.Key = keys[0]
	}
	task, created, err := m.StartNew(r.Context(), req)
	if err != nil {
		m.commandError(err).write(w)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, task)
}

func validKey(key string) bool {
	return key != "" && len(key) <= maxKeyLen && !strings.ContainsFunc(key, func(r rune) bool { return r < ' ' || r > '~' })
}

func (m *Manager) serveGet(w http.ResponseWriter, r *http.Request) {
	t, fail := m.find(r.Context(), r.PathValue("id"), 0)
	if fail != nil {
		fail.write(w)
		return
	}
	writeJSON(w, http.StatusOK, map[string]core.Task{"task": t.Task})
}

// find returns a task that has reached the given turn, if there is one. If the
// local state does not show it, it may only be behind.
func (m *Manager) find(ctx context.Context, id string, turn uint64) (state.TaskStatus, *apiError) {
	t, ok := m.opts.Store.TaskStatus(id)
	if !ok || t.Turn < turn {
		if m.barrier(ctx) != nil {
			return t, errNoQuorum
		}
		if t, ok = m.opts.Store.TaskStatus(id); !ok {
			return t, errNotFound
		}
	}
	return t, nil
}

func (m *Manager) serveStep(w http.ResponseWriter, r *http.Request) {
	turn, fail := m.authorize(r)
	if fail != nil {
		fail.write(w)
		return
	}
	number, err := strconv.Atoi(r.PathValue("n"))
	if err != nil || number < 1 {
		badRequest("steps are numbered from 1").write(w)
		return
	}
	var body stepBody
	if fail = readJSON(w, r, &body); fail != nil {
		fail.write(w)
		return
	}
	req, value, fail := body.request(m.opts.MaxBody)
	if fail != nil {
		fail.write(w)
		return
	}
	done, fail := m.runStep(r.Context(), state.StepStart{
		TaskID: r.PathValue("id"), Turn: turn, Number: number, Hash: stepHash(req), Request: &req, Value: value,
	})
	if fail != nil {
		fail.write(w)
		return
	}
	writeJSON(w, http.StatusOK, newStepReply(done))
}

// authorize returns the turn that the token of a request belongs to.
func (m *Manager) authorize(r *http.Request) (uint64, *apiError) {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	number, _, _ := strings.Cut(token, ".")
	turn, err := strconv.ParseUint(number, 10, 64)
	if !strings.EqualFold(scheme, "Bearer") || err != nil || turn == 0 {
		return 0, errBadToken
	}
	t, fail := m.find(r.Context(), r.PathValue("id"), turn)
	switch {
	case fail != nil:
		return 0, fail
	case turn < t.Turn:
		return 0, verdictError(state.StepNotOwner)
	case turn > t.Turn || subtle.ConstantTimeCompare([]byte(token), []byte(t.Token)) != 1:
		return 0, errBadToken
	}
	return turn, nil
}

// readJSON reads the only JSON value of a request. The content type is
// demanded because a web page cannot send it to another site without asking.
func readJSON(w http.ResponseWriter, r *http.Request, into any) *apiError {
	if media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || media != "application/json" {
		return badRequest("the content type must be application/json")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequest))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return errBodySize
	case err != nil:
		return badRequest("the request could not be read")
	case !utf8.Valid(raw):
		return badRequest("the request must be UTF-8")
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return badRequest("the request is not the expected JSON") // err may quote it
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return badRequest("the request has more than one JSON value")
	}
	return nil
}

// stepBody is the request for a step: a call or a value.
type stepBody struct {
	Call  *callBody  `json:"call"`
	Value *valueBody `json:"value"`
}

type callBody struct {
	Service     string  `json:"service"`
	Method      string  `json:"method"`
	Path        string  `json:"path"`
	ContentType string  `json:"content_type"`
	Body        *string `json:"body"`
	BodyBase64  *string `json:"body_base64"`
}

type valueBody struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

// request checks everything that does not depend on the state, so that nothing
// is saved that could never be sent.
func (b stepBody) request(maxBody int64) (core.StepRequest, json.RawMessage, *apiError) {
	if (b.Call == nil) == (b.Value == nil) {
		return core.StepRequest{}, nil, badRequest("a step is either a call or a value")
	}
	if b.Value != nil {
		return b.Value.request()
	}
	req, fail := b.Call.request()
	if fail == nil && int64(len(req.Body)) > min(core.MaxStepResult, maxBody) {
		fail = errBodySize
	}
	return req, nil, fail
}

func (v valueBody) request() (core.StepRequest, json.RawMessage, *apiError) {
	req := core.StepRequest{Kind: core.StepValue, Name: v.Name}
	if v.Value == nil || len(v.Name) > maxName {
		return req, nil, badRequest("a value step needs a value, and a name of at most %d bytes", maxName)
	}
	value, err := compact(v.Value)
	if err != nil {
		return req, nil, badRequest("the value is %s", err)
	}
	if len(value) > core.MaxStepResult {
		return req, nil, errBodySize
	}
	return req, value, nil
}

func (c callBody) request() (core.StepRequest, *apiError) {
	req := core.StepRequest{
		Kind: core.StepCall, Service: c.Service, Method: c.Method, Path: c.Path, ContentType: c.ContentType,
	}
	switch {
	case c.Body != nil && c.BodyBase64 != nil:
		return req, badRequest("body and body_base64 exclude each other")
	case c.Body != nil:
		req.Body = []byte(*c.Body)
	case c.BodyBase64 != nil:
		var err error
		if req.Body, err = base64.StdEncoding.DecodeString(*c.BodyBase64); err != nil {
			return req, badRequest("body_base64 is not valid base64")
		}
	}
	if len(req.Body) == 0 {
		req.Body = nil
	} else if req.ContentType == "" {
		req.ContentType = "application/json"
	}
	if err := core.ValidateName(req.Service); err != nil {
		return req, badRequest("%s", err)
	}
	if !slices.Contains(methods, req.Method) {
		return req, badRequest("the method must be one of %s", strings.Join(methods, ", "))
	}
	if len(req.ContentType) > maxContentType || strings.ContainsFunc(req.ContentType, func(r rune) bool { return r < ' ' || r > '~' }) {
		return req, badRequest("content_type must be printable ASCII of at most %d characters", maxContentType)
	}
	if _, _, _, err := state.SplitStepPath(req.Path); err != nil {
		return req, badRequest("%s", err)
	}
	return req, nil
}

// stepReply is the answer to a finished step.
type stepReply struct {
	Status   string          `json:"status"`
	Replayed *bool           `json:"replayed,omitempty"`
	Response *replyResponse  `json:"response,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
}

type replyResponse struct {
	StatusCode  int     `json:"status_code"`
	ContentType string  `json:"content_type"`
	Body        *string `json:"body,omitempty"`
	BodyBase64  []byte  `json:"body_base64,omitempty"`
	BodyOmitted bool    `json:"body_omitted,omitempty"`
}

func newStepReply(f finished) stepReply {
	if f.step.State == core.StepRefused {
		return stepReply{Status: "refused"}
	}
	out := stepReply{Status: "done", Replayed: &f.replayed, Value: f.step.Value}
	saved := f.step.Response
	if saved == nil {
		return out
	}
	out.Response = &replyResponse{
		StatusCode: saved.StatusCode, ContentType: saved.Header.Get("Content-Type"), BodyOmitted: saved.BodyOmitted,
	}
	switch {
	case saved.BodyOmitted:
	case utf8.Valid(saved.Body):
		text := string(saved.Body)
		out.Response.Body = &text
	default:
		out.Response.BodyBase64 = saved.Body
	}
	return out
}
