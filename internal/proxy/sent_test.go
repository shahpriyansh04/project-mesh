package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// droppingServer answers requests for /warm and keeps the connection open. It
// reads any other request completely and then closes the connection.
type droppingServer struct {
	addr     string
	seen     atomic.Int32 // requests other than /warm
	accepted atomic.Int32

	mu  sync.Mutex
	raw bytes.Buffer // everything received
}

// Write records received bytes.
func (s *droppingServer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.raw.Write(p)
}

func (s *droppingServer) received() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.raw.String()
}

func newDroppingServer(t *testing.T) *droppingServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	s := &droppingServer{addr: ln.Addr().String()}
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.accepted.Add(1)
			wg.Go(func() {
				defer context.AfterFunc(ctx, func() { c.Close() })()
				s.serve(c)
			})
		}
	})
	t.Cleanup(func() {
		ln.Close()
		stop()
		wg.Wait()
	})
	return s
}

func (s *droppingServer) serve(c net.Conn) {
	defer c.Close()
	br := bufio.NewReader(io.TeeReader(c, s))
	for {
		r, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path != "/warm" {
			s.seen.Add(1)
			return
		}
		_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
	}
}

func TestBrokenReusedConnectionNeverRepeatsARequest(t *testing.T) {
	tests := []struct {
		name, method, body string
		key                bool
	}{
		{"keyed POST", "POST", "x", true},
		{"keyed POST without a body", "POST", "", true},
		{"keyed DELETE without a body", "DELETE", "", true},
		{"keyed GET", "GET", "", true},
		{"GET", "GET", "", false},
		{"HEAD", "HEAD", "", false},
		{"POST", "POST", "x", false},
		{"POST without a body", "POST", "", false},
		{"OPTIONS", "OPTIONS", "", false},
	}
	for _, node := range []core.NodeID{nodeA, nodeB} {
		for _, tt := range tests {
			t.Run(string(node)+" "+tt.name, func(t *testing.T) {
				m := newMesh(t, 10*time.Second)
				s := newDroppingServer(t)
				m.register(node, "pay", s.addr)
				if r := m.do("GET", "/pay/warm", nil); r.status != 200 {
					t.Fatalf("warm-up got %d", r.status)
				}
				var headers []string
				if tt.key {
					headers = []string{"Idempotency-Key", "k", "X-Idempotency-Key", "k"}
				}
				r := m.do(tt.method, "/pay/charge", strings.NewReader(tt.body), headers...)
				if r.status != 502 {
					t.Errorf("got %d, want an ambiguous failure (502)", r.status)
				}
				if n := s.seen.Load(); n != 1 {
					t.Errorf("the service saw the request %d times, want 1", n)
				}
			})
		}
	}

	// Shows that the test would notice: this is what net/http does by itself.
	t.Run("plain transport repeats", func(t *testing.T) {
		s := newDroppingServer(t)
		tr := &http.Transport{}
		defer tr.CloseIdleConnections()
		for _, path := range []string{"/warm", "/charge"} {
			r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+s.addr+path, nil)
			must(t, err)
			r.Header.Set("Idempotency-Key", "k")
			if resp, err := tr.RoundTrip(r); err == nil {
				resp.Body.Close()
			}
		}
		if n := s.seen.Load(); n != 2 {
			t.Errorf("net/http sent the request %d times; its behavior changed, review localCaller", n)
		}
	})
}

// TestReadsReachServicesTwiceAtMost counts the mesh's own retry together with
// anything net/http might add on reused connections.
func TestReadsReachServicesTwiceAtMost(t *testing.T) {
	for _, node := range bothNodes {
		m := newMesh(t, 10*time.Second)
		servers := []*droppingServer{newDroppingServer(t), newDroppingServer(t), newDroppingServer(t)}
		for _, s := range servers {
			m.register(node, "pay", s.addr)
		}
		for range servers {
			m.do("GET", "/pay/warm", nil)
		}
		if r := m.do("GET", "/pay/x", nil); r.status != 502 {
			t.Errorf("%s: got %d, want 502", node, r.status)
		}
		var total int32
		for _, s := range servers {
			n := s.seen.Load()
			if n > 1 {
				t.Errorf("%s: one copy saw the request %d times", node, n)
			}
			total += n
		}
		if total != 2 {
			t.Errorf("%s: services saw the request %d times, want 2", node, total)
		}
	}
}

func TestReadsHaveNoBodyHeadersAndReuseConnections(t *testing.T) {
	for _, node := range bothNodes {
		m := newMesh(t, 10*time.Second)
		s := newDroppingServer(t)
		m.register(node, "pay", s.addr)
		for _, method := range []string{"GET", "HEAD", "GET", "HEAD"} {
			if r := m.do(method, "/pay/warm", nil); r.status != 200 {
				t.Fatalf("%s: got %d", method, r.status)
			}
		}
		raw := strings.ToLower(s.received())
		if strings.Count(raw, "/warm http/1.1") != 4 {
			t.Errorf("%s: unexpected requests: %q", node, raw)
		}
		for _, header := range []string{"transfer-encoding", "content-length", "connection:"} {
			if strings.Contains(raw, header) {
				t.Errorf("%s: the service received %s: %q", node, header, raw)
			}
		}
		if n := s.accepted.Load(); n != 1 {
			t.Errorf("%s: 4 sequential reads opened %d connections", node, n)
		}
	}
}

func TestWritesReuseConnections(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	s := newDroppingServer(t)
	m.register(nodeA, "pay", s.addr)
	for range 10 {
		m.do("POST", "/pay/warm", strings.NewReader("x"), "Idempotency-Key", "k")
	}
	if n := s.accepted.Load(); n > 3 {
		t.Errorf("10 sequential requests opened %d connections", n)
	}
}

func TestSentTracker(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	go func() { _, _ = io.Copy(io.Discard, server) }()
	c := &trackedConn{Conn: client}
	defer c.Close()
	_, err := c.Write([]byte("earlier request"))
	must(t, err)
	mark := c.writeCount()
	if !c.sealUnused(mark) {
		t.Fatal("an unused connection was reported as used")
	}
	if _, err := c.Write([]byte("late")); !errors.Is(err, errSealed) {
		t.Errorf("write after sealing: %v", err)
	}
	if c.sealUnused(mark - 1) {
		t.Error("a used connection was reported as unused")
	}
}

func dispatch(ctx context.Context, t *testing.T, m *mesh) error {
	t.Helper()
	resp, id, err := m.a.Dispatch(ctx, core.DispatchRequest{
		Service: "pay", Request: httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader("x")),
	})
	if err == nil {
		resp.Body.Close()
	}
	if id == "" {
		t.Error("the chosen copy is missing")
	}
	return err
}

// scriptedPeer answers every Forward call with fn.
type scriptedPeer struct {
	meshv1.UnimplementedForwardServiceServer
	fn func(grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error
}

func (p scriptedPeer) Forward(s grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error {
	return p.fn(s)
}

func TestRemoteFailuresAreClassified(t *testing.T) {
	failure := func(f *meshv1.ForwardFailure) func(m *mesh) {
		return func(m *mesh) {
			m.serveForward(nodeC, scriptedPeer{fn: func(s grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error {
				return s.Send(&meshv1.ForwardResponse{Payload: &meshv1.ForwardResponse_Failure{Failure: f}})
			}})
		}
	}
	tests := []struct {
		name             string
		setup            func(m *mesh)
		notSent, timeout bool
	}{
		{"no connection to the node", func(*mesh) {}, true, false},
		{"node refuses connections", func(m *mesh) {
			m.serveForward(nodeC, scriptedPeer{}).Stop()
		}, true, false},
		{"node reports not sent", failure(&meshv1.ForwardFailure{NotSent: true}), true, false},
		{"node reports a timeout", failure(&meshv1.ForwardFailure{Timeout: true}), false, true},
		{"node reports a failure after sending", failure(&meshv1.ForwardFailure{}), false, false},
		{"node does not own the copy", func(m *mesh) { m.serveForward(nodeC, NewForwardServer(m.b)) }, true, false},
		{"stream ends without an answer", func(m *mesh) {
			m.serveForward(nodeC, scriptedPeer{fn: func(grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error {
				return nil
			}})
		}, false, false},
		{"node dies after receiving the head", func(m *mesh) {
			got := make(chan struct{})
			srv := m.serveForward(nodeC, scriptedPeer{fn: func(s grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]) error {
				_, _ = s.Recv()
				close(got)
				<-s.Context().Done()
				return s.Context().Err()
			}})
			go func() {
				<-got
				srv.Stop()
			}()
		}, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			m.addDown(nodeC, "pay")
			tt.setup(m)
			err := dispatch(t.Context(), t, m)
			if err == nil {
				t.Fatal("no error")
			}
			if got := errors.Is(err, core.ErrNotSent); got != tt.notSent {
				t.Errorf("not sent = %v, want %v: %v", got, tt.notSent, err)
			}
			if got := errors.Is(err, context.DeadlineExceeded); got != tt.timeout {
				t.Errorf("timeout = %v, want %v: %v", got, tt.timeout, err)
			}
		})
	}
}

func TestDeadlineAfterSendingIsAmbiguous(t *testing.T) {
	for _, node := range []core.NodeID{nodeA, nodeB} {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			canceled := make(chan struct{})
			m.add(node, "pay", func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				close(canceled)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			err := dispatch(ctx, t, m)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, core.ErrNotSent) {
				t.Errorf("got %v", err)
			}
			<-canceled // the deadline also ends the call to the service
		})
	}
}

func TestDialFailureIsNotATimeout(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	m.addDown(nodeA, "pay")
	err := dispatch(t.Context(), t, m)
	if !errors.Is(err, core.ErrNotSent) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
	// net's own dial timeout matches context.DeadlineExceeded.
	err = notSentError(t.Context(), "dial", context.DeadlineExceeded)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a dial timeout looks like the request's deadline: %v", err)
	}
}

func TestHTTPProxyVariableIsIgnored(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("http_proxy", "http://127.0.0.1:1")
	if l := newLocalCaller(); l.pooled.Proxy != nil || l.single.Proxy != nil {
		t.Error("the environment can divert requests to services")
	}
}
