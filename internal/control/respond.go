package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	bodyLimit = 64 << 10
	// largeBodyLimit applies where a request carries the body of another one.
	// It leaves room for escaping a saved response of the default 1 MiB.
	largeBodyLimit = 2 << 20
)

// apiError is an answer with a status, a stable code and a readable message.
type apiError struct {
	status  int
	code    string
	message string
}

func (e *apiError) Error() string { return e.message }

func badRequest(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "invalid", fmt.Sprintf(format, args...)}
}

// errorTable maps sentinel errors to answers; the first match wins. An empty
// message means that the error's own text is meant for the operator.
var errorTable = []struct {
	err     error
	status  int
	code    string
	message string
}{
	{core.ErrWouldBreakMajority, http.StatusConflict, "would_break_majority", ""},
	{core.ErrCommitUnknown, http.StatusServiceUnavailable, "commit_unknown", "The change may or may not have been saved. Check the current state before you repeat it."},
	{core.ErrNoLeader, http.StatusServiceUnavailable, "no_quorum", "The cluster has no leader or no majority right now. Try again when it is back."},
	{core.ErrNotLeader, http.StatusServiceUnavailable, "no_quorum", "The leader changed during the call. Try again."},
	{core.ErrInvalid, http.StatusBadRequest, "invalid", ""},
	{core.ErrNodeUnknown, http.StatusNotFound, "node_unknown", ""},
	{core.ErrUnknownService, http.StatusNotFound, "unknown_service", ""},
	{core.ErrNotFound, http.StatusNotFound, "not_found", ""},
	{core.ErrConflict, http.StatusConflict, "conflict", ""},
	{core.ErrDraining, http.StatusServiceUnavailable, "draining", ""},
	{core.ErrNoHealthyCopy, http.StatusServiceUnavailable, "no_healthy_copy", ""},
	{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout", "The cluster did not answer in time. Check the current state before you repeat the call."},
}

func toAPIError(err error) (*apiError, bool) {
	if e, ok := errors.AsType[*apiError](err); ok {
		return e, true
	}
	for _, row := range errorTable {
		if errors.Is(err, row.err) {
			message := row.message
			if message == "" {
				message = strings.TrimPrefix(err.Error(), core.ErrInvalid.Error()+": ")
			}
			return &apiError{row.status, row.code, message}, true
		}
	}
	return &apiError{http.StatusInternalServerError, "internal", "The node could not handle the call. Its log has the details."}, false
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	e, known := toAPIError(err)
	if !known && r.Context().Err() == nil {
		s.opts.Log.Error("control API call failed", "method", r.Method, "path", r.URL.Path, "err", err)
	}
	type body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	// A failed write means that the client is gone.
	_ = writeJSON(w, e.status, map[string]body{"error": {e.code, e.message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode response: %w", err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw) // a failed write means that the client is gone
	return nil
}

func noContent(w http.ResponseWriter) error {
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// readJSON decodes exactly one JSON value without unknown fields.
func readJSON(w http.ResponseWriter, r *http.Request, limit int64, out any) error {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return &apiError{http.StatusUnsupportedMediaType, "unsupported_media_type", "the body must be application/json"}
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	err = dec.Decode(out)
	if err == nil {
		if _, err = dec.Token(); errors.Is(err, io.EOF) {
			return nil
		}
		if err == nil {
			err = errors.New("more than one JSON value")
		}
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &apiError{http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("the body is over %d bytes", limit)}
	}
	return badRequest("malformed JSON body: %v", err)
}

// payload is a request or response body inside a JSON document. A string
// stands for its content and any other value for its own JSON text.
type payload string

// UnmarshalJSON implements json.Unmarshaler.
func (p *payload) UnmarshalJSON(raw []byte) error {
	raw = bytes.TrimSpace(raw)
	switch {
	case bytes.Equal(raw, []byte("null")):
		return nil
	case len(raw) > 0 && raw[0] == '"':
		return json.Unmarshal(raw, (*string)(p))
	}
	*p = payload(raw)
	return nil
}
