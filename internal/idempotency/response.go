package idempotency

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	headerError       = "Mesh-Error"
	headerReplay      = "Mesh-Idempotent-Replay"
	headerBodyOmitted = "Mesh-Body-Omitted"

	codeOutcomeUnknown = "outcome_unknown"
)

// meshError is an answer of the mesh itself, not of a service.
type meshError struct {
	status        int
	code, message string
}

var errNoQuorum = meshError{
	http.StatusServiceUnavailable, "no_quorum",
	"the request was not sent because it could not be recorded on a majority of nodes",
}

func (e *meshError) write(w http.ResponseWriter) {
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	body.Error.Code, body.Error.Message = e.code, e.message
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(headerError, e.code)
	w.WriteHeader(e.status)
	_ = json.NewEncoder(w).Encode(body) // fails only if the client is gone
}

func notSentError(err error) *meshError {
	switch {
	case errors.Is(err, core.ErrUnknownService):
		return &meshError{http.StatusNotFound, "unknown_service", "the service is not registered"}
	case errors.Is(err, core.ErrDraining):
		return &meshError{http.StatusServiceUnavailable, "draining", "the node is leaving; the request was not sent"}
	default:
		return &meshError{http.StatusServiceUnavailable, "no_healthy_copy", "no copy of the service could be reached; the request was not sent"}
	}
}

// oneShotBody hides from net/http that the body could be sent again.
// http.Transport silently repeats a request that carries an Idempotency-Key
// when its body is nil, http.NoBody or has a GetBody function.
type oneShotBody struct{ r io.Reader }

func (b oneShotBody) Read(p []byte) (int, error) { return b.r.Read(p) }
func (oneShotBody) Close() error                 { return nil }

// outbound builds the request for the dispatcher.
func outbound(r *http.Request, req core.ProtectedRequest, body []byte) *http.Request {
	u := &url.URL{Path: req.Path, RawQuery: r.URL.RawQuery}
	if raw, ok := strings.CutPrefix(r.URL.RawPath, "/"+req.Service); ok {
		u.RawPath = raw // ignored by EscapedPath unless it encodes Path
	}
	header := r.Header.Clone()
	if header == nil {
		header = http.Header{}
	}
	dropHopByHop(header)
	header.Set("Idempotency-Key", req.Key) // a caller inside the mesh passes it in req only
	header.Del("Expect")                   // the body is already here
	return &http.Request{
		Method: r.Method, URL: u, Host: r.Host, Header: header, RemoteAddr: r.RemoteAddr,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Body: oneShotBody{bytes.NewReader(body)}, ContentLength: int64(len(body)),
	}
}

func dropHopByHop(h http.Header) {
	for _, line := range h["Connection"] {
		for name := range strings.SplitSeq(line, ",") {
			h.Del(textproto.TrimString(name))
		}
	}
	for _, name := range []string{
		"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade",
	} {
		h.Del(name)
	}
}

// endToEnd returns the headers of a service response that concern the client.
// Date is left to the server that answers, and the mesh's own markers cannot be
// set by a service. Set-Cookie stays: a repeat exists to deliver a response
// that got lost, and whoever sends it had to know the whole original request.
func endToEnd(h http.Header) http.Header {
	out := h.Clone()
	if out == nil {
		out = http.Header{}
	}
	dropHopByHop(out)
	for _, name := range []string{"Date", headerError, headerReplay, headerBodyOmitted} {
		out.Del(name)
	}
	return out
}

// bodyAllowed reports whether a response may have a body on the wire.
func bodyAllowed(method string, status int) bool {
	return method != http.MethodHead && status != http.StatusNoContent && status != http.StatusNotModified
}

// readStart reads the body up to one byte over the limit.
func readStart(resp *http.Response, method string, limit int) ([]byte, error) {
	start, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(start) <= limit && int64(len(start)) < resp.ContentLength && bodyAllowed(method, resp.StatusCode) {
		return nil, io.ErrUnexpectedEOF
	}
	return start, nil
}

func newSavedResponse(method string, status int, header http.Header, body []byte, limit int) core.SavedResponse {
	saved := core.SavedResponse{StatusCode: status, Header: header.Clone(), Body: body}
	if len(body) > limit {
		return withoutBody(saved)
	}
	if bodyAllowed(method, status) {
		saved.Header.Del("Content-Length") // follows from the body
	}
	return saved
}

func withoutBody(s core.SavedResponse) core.SavedResponse {
	s.Header = s.Header.Clone()
	s.Header.Del("Content-Length")
	s.Header.Del("Content-Encoding")
	s.Body, s.BodyOmitted = nil, true
	return s
}

func copyHeader(dst, src http.Header) {
	for name, values := range src {
		dst[name] = append([]string(nil), values...)
	}
}

func replay(w http.ResponseWriter, method string, s core.SavedResponse) {
	w.Header().Set(headerReplay, "true")
	if s.BodyOmitted {
		w.Header().Set(headerBodyOmitted, "true")
		s = withoutBody(s) // the state machine drops old bodies, but not their headers
	}
	writeSaved(w, method, s)
}

func writeSaved(w http.ResponseWriter, method string, s core.SavedResponse) {
	copyHeader(w.Header(), s.Header)
	allowed := bodyAllowed(method, s.StatusCode)
	if allowed {
		w.Header().Set("Content-Length", strconv.Itoa(len(s.Body)))
	}
	w.WriteHeader(s.StatusCode)
	if allowed {
		_, _ = w.Write(s.Body) // fails only if the client is gone
	}
}
