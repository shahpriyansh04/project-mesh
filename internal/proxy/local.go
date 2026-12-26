package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	dialTimeout = 3 * time.Second
	// idleConnTimeout is below the 5 s after which Node.js closes idle
	// connections, so requests rarely meet a connection that is being closed.
	idleConnTimeout      = 4 * time.Second
	maxIdleConnsPerHost  = 256
	maxResponseHeaderLen = 1 << 20
)

// errSealed is returned for writes after a request was declared not sent.
var errSealed = errors.New("connection abandoned before use")

// errTooLate is returned for the first write of a request after its StartBy.
var errTooLate = errors.New("the time to start the request has passed")

// localCaller calls copies registered to this node.
//
// http.Transport silently repeats a request whose reused connection breaks if
// its body is nil, http.NoBody or has GetBody, and its method is safe or it
// carries an (X-)Idempotency-Key. The service may already have seen it, so no
// request may qualify:
//   - GetBody is never set, so requests with a body are safe.
//   - GET and HEAD without a body get an emptyBody.
//   - Others without a body, whose framing that would change, go through
//     single, which never reuses a connection.
type localCaller struct {
	pooled *http.Transport
	single *http.Transport
}

func newLocalCaller() *localCaller {
	dialer := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
	base := &http.Transport{
		Proxy: nil, // HTTP_PROXY must not divert traffic to services
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &trackedConn{Conn: c}, nil
		},
		DisableCompression:     true, // bodies are passed on as they are
		MaxIdleConnsPerHost:    maxIdleConnsPerHost,
		IdleConnTimeout:        idleConnTimeout,
		MaxResponseHeaderBytes: maxResponseHeaderLen,
	}
	single := base.Clone()
	single.DisableKeepAlives = true
	return &localCaller{pooled: base, single: single}
}

func (l *localCaller) close() { l.pooled.CloseIdleConnections() }

func (l *localCaller) call(ctx context.Context, target core.ServiceCopy, req *http.Request, startBy time.Time) (*http.Response, error) {
	sent := &sentTracker{startBy: startBy}
	out := outbound(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: sent.gotConn}), target, req)
	transport := l.pooled
	if mustNotReuse(out) {
		transport = l.single
	}
	resp, err := transport.RoundTrip(out)
	doing := "call " + string(target.ID)
	if err != nil {
		if sent.nothing() {
			return nil, notSentError(ctx, doing, err)
		}
		return nil, ambiguousError(ctx, doing, err)
	}
	if err := checkStatus(resp.StatusCode); err != nil {
		_ = resp.Body.Close() // the response is refused anyway
		return nil, fmt.Errorf("%s: %w", doing, err)
	}
	cleanResponseHeader(resp.Header)
	return resp, nil
}

// outbound builds the request sent to a service without touching req.
func outbound(ctx context.Context, target core.ServiceCopy, req *http.Request) *http.Request {
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	path := req.URL.Path
	if path == "" {
		path = "/"
	}
	header := req.Header.Clone()
	if header == nil {
		header = http.Header{}
	}
	removeHopByHop(header)
	if _, ok := header["User-Agent"]; !ok {
		header["User-Agent"] = []string{""} // keeps net/http from adding its own
	}
	out := &http.Request{
		Method: method,
		URL: &url.URL{
			Scheme: "http", Host: target.HostPort(),
			Path: path, RawPath: req.URL.RawPath,
			RawQuery: req.URL.RawQuery, ForceQuery: req.URL.ForceQuery,
		},
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header:        header,
		Body:          req.Body,
		ContentLength: req.ContentLength,
	}
	if !hasBody(out) && (out.Method == http.MethodGet || out.Method == http.MethodHead) {
		out.Body, out.ContentLength = emptyBody{}, 0
		// Tells net/http not to look for a body to send in chunks. With the
		// length unknown to it, it writes no header about the body at all.
		out.TransferEncoding = []string{"identity"}
	}
	return out.WithContext(ctx)
}

// emptyBody is a body that net/http does not recognize as empty, which keeps it
// from repeating the request.
type emptyBody struct{}

func (emptyBody) Read([]byte) (int, error) { return 0, io.EOF }
func (emptyBody) Close() error             { return nil }

// mustNotReuse reports that net/http could repeat r on its own.
func mustNotReuse(r *http.Request) bool {
	if hasBody(r) {
		return false
	}
	_, key := r.Header["Idempotency-Key"]
	_, xKey := r.Header["X-Idempotency-Key"]
	return key || xKey || r.Method == http.MethodOptions || r.Method == http.MethodTrace
}

// trackedConn knows whether bytes were handed to the kernel. HTTP/1.1 gives a
// connection to one request at a time, so the count tells whether that request
// can have reached the service.
type trackedConn struct {
	net.Conn
	mu     sync.Mutex
	writes uint64
	sealed bool
	// startBy limits the write that follows the first mark writes.
	startBy time.Time
	mark    uint64
}

func (c *trackedConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.sealed {
		c.mu.Unlock()
		return 0, errSealed
	}
	if c.writes == c.mark && tooLate(c.startBy) {
		c.sealed = true
		c.mu.Unlock()
		return 0, errTooLate
	}
	c.writes++
	c.mu.Unlock()
	return c.Conn.Write(p)
}

// begin assigns the connection to a request that must start by the given time,
// and returns the number of earlier writes.
func (c *trackedConn) begin(startBy time.Time) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.startBy, c.mark = startBy, c.writes
	return c.writes
}

func (c *trackedConn) writeCount() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

// sealUnused bars all writes and returns true if none happened since mark.
func (c *trackedConn) sealUnused(mark uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writes != mark {
		return false
	}
	c.sealed = true
	return true
}

// sentTracker follows one request over the connections it was given.
type sentTracker struct {
	startBy time.Time

	mu   sync.Mutex
	conn *trackedConn
	mark uint64
	sent bool
}

func (t *sentTracker) gotConn(info httptrace.GotConnInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn != nil && t.conn.writeCount() != t.mark {
		t.sent = true
	}
	c, ok := info.Conn.(*trackedConn)
	if !ok {
		t.sent = true // cannot tell, so assume the worst
		return
	}
	t.conn, t.mark = c, c.begin(t.startBy)
}

// nothing reports that no byte was sent, and makes sure that none will be.
// Call it only after the request failed.
func (t *sentTracker) nothing() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.sent && (t.conn == nil || t.conn.sealUnused(t.mark))
}
