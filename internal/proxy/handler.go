package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

// statusClientGone is logged, never sent, when the client left before an answer.
const statusClientGone = 499

// internalPrefix starts the paths served by the mesh itself. No service can
// have this name.
const internalPrefix = "/_mesh/"

// HandlerOptions holds what a Handler needs. All fields but Internal are
// required.
type HandlerOptions struct {
	Dispatcher *Dispatcher
	Protector  core.Protector
	// Internal serves the paths below /_mesh/. It receives the client's request
	// unchanged. Without it they are answered with 404.
	Internal http.Handler
	// Ready reports whether this node has seen the whole service list since its
	// start. Until then an unknown service is answered with 503, not 404.
	// Without it the node counts as ready.
	Ready  func() bool
	Config config.Proxy
	Events *events.Bus
	Logger *slog.Logger
}

// Handler is the ingress. It serves http://<proxy>/<service>/<path>.
type Handler struct{ opts HandlerOptions }

var _ http.Handler = (*Handler)(nil)

// NewHandler returns the ingress handler.
func NewHandler(opts HandlerOptions) *Handler { return &Handler{opts: opts} }

// NewServer returns an HTTP server for h with limits against idle and slow
// clients. It has no write timeout: the request timeout covers the response.
func NewServer(h *Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		ErrorLog:          slog.NewLogLogger(h.opts.Logger.Handler(), slog.LevelDebug),
	}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d := h.opts.Dispatcher
	d.ingress.Add(1) // before the draining check, so that a drain cannot miss it
	defer d.ingress.Add(-1)

	start := time.Now()
	rec := &statusRecorder{ResponseWriter: w}
	event := events.Request{Method: r.Method}
	defer func() {
		event.Status = rec.status
		if event.Status == 0 {
			event.Status = statusClientGone
		}
		took := time.Since(start)
		event.DurationMS = float64(took.Microseconds()) / 1000
		d.opts.Traffic.Ingress(took, event.Status >= http.StatusInternalServerError, event.Replayed)
		h.opts.Events.PublishRequest(event)
	}()
	h.serve(rec, r, &event)
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request, event *events.Request) {
	service, in := inbound(r)
	path := in.URL.Path // decoded and relative to the service
	event.Service, event.Path = service, path
	store := h.opts.Dispatcher.opts.Store

	if self, ok := store.Node(h.opts.Dispatcher.opts.NodeID); ok && self.Draining {
		writeError(w, http.StatusServiceUnavailable, "draining", "this node is leaving the mesh")
		return
	}
	if strings.HasPrefix(r.URL.Path, internalPrefix) {
		if h.opts.Internal == nil {
			writeError(w, http.StatusNotFound, "not_found", "there is nothing at this path")
			return
		}
		h.opts.Internal.ServeHTTP(w, r)
		return
	}
	if wantsUpgrade(r.Header) {
		writeError(w, http.StatusNotImplemented, "upgrade_unsupported", "protocol upgrades are not supported")
		return
	}
	key, err := idempotencyKey(r.Header)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_key", err.Error())
		return
	}
	// The decoded path is matched, so that an escaped spelling of an endpoint
	// cannot avoid its rule.
	rule := store.MatchRule(r.Method, "/"+service+path)
	required := rule != nil && rule.IdempotencyKey == core.KeyRequired
	if (key != "" || required) && len(store.CopiesOf(service)) == 0 {
		h.writeUnknownService(w, service)
		return
	}
	switch {
	case key != "":
		event.Protected = true
		in.URL = r.URL // the protector takes the escaped path from the mesh URL
		res := h.opts.Protector.ServeProtected(w, in, core.ProtectedRequest{
			Service: service, Path: path, Key: key, Rule: rule,
		})
		event.Copy, event.Replayed, event.State = res.Copy, res.Replay, res.State
	case required:
		writeError(w, http.StatusBadRequest, "key_required", "this endpoint requires an "+headerKey+" header")
	default:
		h.serveUnprotected(w, in, service, h.timeout(rule), event)
	}
}

// inbound splits the mesh path and returns a copy of r whose URL is relative to
// the service, with forwarding headers set. The path is not normalized in any
// way; URL.EscapedPath still returns what the client sent.
func inbound(r *http.Request) (string, *http.Request) {
	split := func(path string) (string, string) {
		service, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		return service, "/" + rest
	}
	// Service names have no escapes, so both forms split at the same slash
	// whenever the service exists.
	service, path := split(r.URL.Path)
	u := &url.URL{Path: path, RawQuery: r.URL.RawQuery, ForceQuery: r.URL.ForceQuery}
	if r.URL.RawPath != "" {
		service, u.RawPath = split(r.URL.RawPath)
	}
	in := r.WithContext(r.Context())
	in.URL = u
	in.Header = r.Header.Clone()
	removeHopByHop(in.Header)
	addForwarded(in.Header, r)
	if r.ContentLength == 0 {
		in.Body = http.NoBody
	}
	return service, in
}

func (h *Handler) timeout(rule *core.Rule) time.Duration {
	if rule != nil && rule.TimeoutMS > 0 {
		return time.Duration(rule.TimeoutMS) * time.Millisecond
	}
	return h.opts.Config.RequestTimeout.Std()
}

func (h *Handler) serveUnprotected(
	w http.ResponseWriter, r *http.Request, service string, timeout time.Duration, event *events.Request,
) {
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	var body *ingressBody
	if hasBody(r) {
		ctl := http.NewResponseController(w)
		// Without this the server discards the rest of the request body when
		// the response starts. It fails only on test recorders.
		_ = ctl.EnableFullDuplex()
		body = &ingressBody{src: r.Body, ctl: ctl}
		r.Body = body
		defer func() { _ = body.Close() }() // always nil
		defer context.AfterFunc(ctx, body.interrupt)()
	}

	resp, err := h.dispatch(ctx, r, service, event)
	if err != nil {
		if clientGone(ctx) || body.failed() {
			panic(http.ErrAbortHandler) // nobody is left to read an answer
		}
		h.opts.Logger.Warn("request failed", "service", service, "method", r.Method, "copy", event.Copy, "error", err)
		h.writeFailure(w, service, err)
		return
	}
	defer func() { _ = resp.Body.Close() }() // read errors are handled below
	if err := writeResponse(w, resp); err != nil {
		if !clientGone(ctx) {
			h.opts.Logger.Warn("response cut off", "service", service, "method", r.Method, "copy", event.Copy, "error", err)
		}
		// Closing the connection is the only way to tell the client.
		panic(http.ErrAbortHandler)
	}
}

// clientGone reports that the request's context ended because the client left.
// The context of the original request does not tell: net/http also cancels it
// when ingressBody interrupts a read after the timeout.
func clientGone(ctx context.Context) bool { return errors.Is(ctx.Err(), context.Canceled) }

// dispatch sends the request, and once more to another copy if it is a GET or
// HEAD that failed before a response arrived.
func (h *Handler) dispatch(ctx context.Context, r *http.Request, service string, event *events.Request) (*http.Response, error) {
	req := core.DispatchRequest{Service: service, Request: r}
	resp, first, err := h.opts.Dispatcher.Dispatch(ctx, req)
	event.Copy = first
	safe := (r.Method == http.MethodGet || r.Method == http.MethodHead) && !hasBody(r)
	if err == nil || first == "" || !safe || ctx.Err() != nil {
		return resp, err
	}
	req.Exclude = []core.CopyID{first}
	resp, second, retryErr := h.opts.Dispatcher.Dispatch(ctx, req)
	if second == "" {
		return nil, err // there is no other copy, so the first failure counts
	}
	event.Copy, event.Retried = second, true
	return resp, retryErr
}

func writeResponse(w http.ResponseWriter, resp *http.Response) error {
	header := w.Header()
	for name, values := range resp.Header {
		header[name] = values
	}
	if _, ok := header["Content-Type"]; !ok {
		header["Content-Type"] = nil // keeps net/http from guessing one
	}
	w.WriteHeader(resp.StatusCode)

	// A stream of unknown length may pause, so what has arrived must go out.
	flush := func() error { return nil }
	if resp.ContentLength < 0 || strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		flush = http.NewResponseController(w).Flush
	}
	if err := flush(); err != nil {
		return fmt.Errorf("flush the response head: %w", err)
	}
	return copyChunks(resp.Body, func(chunk []byte) error {
		if _, err := w.Write(chunk); err != nil {
			return err
		}
		return flush()
	})
}

func (h *Handler) writeFailure(w http.ResponseWriter, service string, err error) {
	switch {
	case errors.Is(err, core.ErrUnknownService):
		h.writeUnknownService(w, service)
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "timeout", "the service did not answer in time")
	case errors.Is(err, core.ErrNotSent):
		writeError(w, http.StatusServiceUnavailable, "no_healthy_copy", "no copy of the service could take the request")
	default:
		writeError(w, http.StatusBadGateway, "upstream_error", "the service failed while handling the request")
	}
}

func (h *Handler) writeUnknownService(w http.ResponseWriter, service string) {
	if h.opts.Ready != nil && !h.opts.Ready() {
		writeError(w, http.StatusServiceUnavailable, "no_quorum", "this node has just started and does not know all services yet")
		return
	}
	writeError(w, http.StatusNotFound, "unknown_service", fmt.Sprintf("service %q is not registered", service))
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	type detail struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(headerError, code)
	w.WriteHeader(status)
	// The status is out, and a client that left needs no report.
	_ = json.NewEncoder(w).Encode(map[string]detail{"error": {code, message}})
}

// statusRecorder remembers the status for the request log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 && status >= 200 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

// Unwrap supports http.ResponseController.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
