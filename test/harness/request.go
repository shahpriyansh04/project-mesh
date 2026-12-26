package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Header names of the mesh's HTTP interface.
const (
	HeaderKey     = "Idempotency-Key"
	HeaderError   = "Mesh-Error"
	HeaderReplay  = "Mesh-Idempotent-Replay"
	HeaderOmitted = "Mesh-Body-Omitted"
)

// newHTTPClient returns a client that opens a connection per request. Go's
// transport silently resends a request with an Idempotency-Key when a reused
// connection breaks, which would hide a repeat from the recorded history.
func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Request is a call to a service through a node.
type Request struct {
	Method string // POST if empty
	Path   string // mesh path with an optional query: "/payments/charge?tag=1"
	Key    string // Idempotency-Key, omitted if empty
	Body   []byte
	Header http.Header
}

// Response is a complete response of the proxy.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// MeshError returns the code of an error made by the mesh, or "".
func (r Response) MeshError() string { return r.Header.Get(HeaderError) }

// Replayed reports whether the response was a saved one.
func (r Response) Replayed() bool { return r.Header.Get(HeaderReplay) == "true" }

// Reply decodes the answer of a test Service. It is zero for other bodies.
func (r Response) Reply() Reply {
	var out Reply
	if json.Unmarshal(r.Body, &out) != nil {
		return Reply{}
	}
	return out
}

// String describes the response in failure messages.
func (r Response) String() string {
	return fmt.Sprintf("%d %s=%q replay=%t body=%.200q", r.Status, HeaderError, r.MeshError(), r.Replayed(), r.Body)
}

// Try sends req through the node's proxy listener. The error is set if no
// complete response arrived.
func (n *Node) Try(ctx context.Context, req Request) (Response, error) {
	return SendTo(ctx, n.http, n.ProxyURL(), req)
}

// Send is Try for tests that expect a response.
func (n *Node) Send(tb TB, req Request) Response {
	tb.Helper()
	resp, err := n.Try(tb.Context(), req)
	if err != nil {
		tb.Fatalf("%s %s through %s: %v", req.method(), req.Path, n.Name, err)
	}
	return resp
}

func (r Request) method() string {
	if r.Method == "" {
		return http.MethodPost
	}
	return r.Method
}

// SendTo sends req to the server at base.
func SendTo(ctx context.Context, client *http.Client, base string, req Request) (Response, error) {
	hr, err := http.NewRequestWithContext(ctx, req.method(), base+req.Path, bytes.NewReader(req.Body))
	if err != nil {
		return Response{}, fmt.Errorf("build request: %w", err)
	}
	for name, values := range req.Header {
		hr.Header[name] = values
	}
	if req.Key != "" {
		hr.Header.Set(HeaderKey, req.Key)
	}
	resp, err := client.Do(hr)
	if err != nil {
		return Response{}, fmt.Errorf("send request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }() // read completely or failed already
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return Response{}, fmt.Errorf("read response: %w", err)
	}
	return Response{Status: resp.StatusCode, Header: resp.Header, Body: body}, nil
}
