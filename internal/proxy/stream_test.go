package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

var bothNodes = []core.NodeID{nodeA, nodeB}

func TestRequestIsPassedOnUnchanged(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			var got *http.Request
			var body []byte
			id := m.add(node, "users", func(w http.ResponseWriter, r *http.Request) {
				got = r
				body, _ = io.ReadAll(r.Body)
				h := w.Header()
				h.Set("Connection", "X-Internal")
				h.Set("X-Internal", "hidden")
				h.Set("Mesh-Error", "forged")
				h.Add("Set-Cookie", "a=1")
				h.Add("Set-Cookie", "b=2")
				h.Set("X-Latin", "caf\xe9")
				h["Content-Type"] = nil
				w.WriteHeader(http.StatusTeapot)
				_, _ = io.WriteString(w, "<html>")
			})
			const uri = "/a%2Fb//c/../%E2%82%AC;v=1/?q=%20+x&q=&raw"
			r := m.do("PUT", "/users"+uri, strings.NewReader("hello"),
				"Connection", "X-Secret, keep-alive", "X-Secret", "hidden", "Te", "trailers", "Proxy-Authorization", "hidden",
				"X-Forwarded-For", "10.0.0.1", "X-Latin", "caf\xe9", "X-Multi", "1", "X-Multi", "2",
				"Accept-Encoding", "br", "User-Agent", "")
			if got.RequestURI != uri {
				t.Errorf("request URI %q, want %q", got.RequestURI, uri)
			}
			if got.Method != http.MethodPut || string(body) != "hello" || got.ContentLength != 5 {
				t.Errorf("got %s with %d bytes %q", got.Method, got.ContentLength, body)
			}
			for name, want := range map[string][]string{
				"X-Secret": nil, "Te": nil, "Proxy-Authorization": nil, "Upgrade": nil, "User-Agent": nil,
				"X-Forwarded-For": {"10.0.0.1, 127.0.0.1"}, "X-Forwarded-Proto": {"http"},
				"X-Forwarded-Host": {m.ingress.Listener.Addr().String()},
				"X-Latin":          {"caf\xe9"}, "X-Multi": {"1", "2"}, "Accept-Encoding": {"br"},
			} {
				if !slices.Equal(got.Header[name], want) {
					t.Errorf("request header %s = %q, want %q", name, got.Header[name], want)
				}
			}
			if r.status != http.StatusTeapot || r.body != "<html>" {
				t.Errorf("got %d %q", r.status, r.body)
			}
			for name, want := range map[string][]string{
				"X-Internal": nil, "Mesh-Error": nil, "Content-Type": nil, "Set-Cookie": {"a=1", "b=2"},
				"X-Latin": {"caf\xe9"}, "Content-Length": {"6"}, "Mesh-Served-By": {string(node) + "/users"},
			} {
				if !slices.Equal(r.header[name], want) {
					t.Errorf("response header %s = %q, want %q", name, r.header[name], want)
				}
			}
			if !strings.HasPrefix(string(id), string(node)) {
				t.Errorf("copy %s is not on %s", id, node)
			}
		})
	}
}

func TestShortPathsAndEmptyBodies(t *testing.T) {
	for _, node := range bothNodes {
		m := newMesh(t, 10*time.Second)
		m.add(node, "users", func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, "%s %s %d %v", r.Method, r.RequestURI, r.ContentLength, r.TransferEncoding)
		})
		for _, tt := range []struct{ method, path, want string }{
			{"GET", "/users", "GET / 0 []"},
			{"GET", "/users?x=1", "GET /?x=1 0 []"},
			{"POST", "/users/", "POST / 0 []"},
			{"DELETE", "/users/1", "DELETE /1 0 []"},
		} {
			if r := m.do(tt.method, tt.path, nil); r.body != tt.want {
				t.Errorf("%s: %s %s: service saw %q, want %q", node, tt.method, tt.path, r.body, tt.want)
			}
		}
	}
}

func TestHeadKeepsContentLength(t *testing.T) {
	for _, node := range bothNodes {
		m := newMesh(t, 10*time.Second)
		m.add(node, "users", func(w http.ResponseWriter, _ *http.Request) { w.Header().Set("Content-Length", "1234") })
		if r := m.do("HEAD", "/users/", nil); r.header.Get("Content-Length") != "1234" || r.body != "" {
			t.Errorf("%s: length %q, body %q", node, r.header.Get("Content-Length"), r.body)
		}
	}
}

// TestLargeBodiesStreamBothWays sends more than any buffer holds and reads the
// echo while still sending. It hangs if either direction is buffered.
func TestLargeBodiesStreamBothWays(t *testing.T) {
	const size = 48 << 20
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 60*time.Second)
			m.add(node, "echo", func(w http.ResponseWriter, r *http.Request) {
				must(t, http.NewResponseController(w).EnableFullDuplex())
				w.WriteHeader(http.StatusOK)
				_, _ = io.Copy(w, r.Body)
			})
			sent, received := sha256.New(), sha256.New()
			body := io.TeeReader(io.LimitReader(&pattern{}, size), sent)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, m.ingress.URL+"/echo/", body)
			must(t, err)
			resp, err := m.ingress.Client().Do(req)
			must(t, err)
			defer resp.Body.Close()
			n, err := io.Copy(received, resp.Body)
			must(t, err)
			if n != size || !bytes.Equal(sent.Sum(nil), received.Sum(nil)) {
				t.Errorf("echoed %d bytes %s, want %d bytes %s", n,
					hex.EncodeToString(received.Sum(nil)[:4]), size, hex.EncodeToString(sent.Sum(nil)[:4]))
			}
		})
	}
}

// pattern is an endless source whose bytes depend on their position.
type pattern struct{ n uint32 }

func (p *pattern) Read(b []byte) (int, error) {
	for i := range b {
		p.n = p.n*1664525 + 1013904223
		b[i] = byte(p.n >> 24)
	}
	return len(b), nil
}

func TestEventStreamIsFlushed(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 20*time.Second)
			next := make(chan string)
			m.add(node, "feed", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				ctl := http.NewResponseController(w)
				_ = ctl.Flush()
				for s := range next {
					_, _ = io.WriteString(w, s)
					_ = ctl.Flush()
				}
			})
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, m.ingress.URL+"/feed/", nil)
			must(t, err)
			resp, err := m.ingress.Client().Do(req) // returns before any data exists
			must(t, err)
			defer resp.Body.Close()
			lines := bufio.NewReader(resp.Body)
			for i := range 3 {
				want := fmt.Sprintf("data: %d\n", i)
				next <- want
				if got, err := lines.ReadString('\n'); err != nil || got != want {
					t.Fatalf("got %q, %v", got, err)
				}
			}
			close(next)
		})
	}
}

func TestClientDisconnectCancelsTheService(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 30*time.Second)
			started, canceled := make(chan struct{}), make(chan struct{})
			m.add(node, "users", func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				close(started)
				<-r.Context().Done()
				close(canceled)
			})
			ctx, cancel := context.WithCancel(t.Context())
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.ingress.URL+"/users/", strings.NewReader("x"))
			must(t, err)
			done := make(chan error, 1)
			go func() {
				resp, err := m.ingress.Client().Do(req)
				if err == nil {
					resp.Body.Close()
				}
				done <- err
			}()
			<-started
			cancel()
			<-canceled
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("client got %v", err)
			}
			if e := m.lastEvent(1); e.Status != statusClientGone {
				t.Errorf("logged status %d, want %d", e.Status, statusClientGone)
			}
		})
	}
}

// TestCutOffRequestBodyIsNotComplete checks that a service never takes a
// partial upload for a whole one.
func TestCutOffRequestBodyIsNotComplete(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 30*time.Second)
			started, result := make(chan struct{}), make(chan error, 1)
			m.add(node, "users", func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadFull(r.Body, make([]byte, 5))
				close(started)
				_, err := io.Copy(io.Discard, r.Body)
				result <- err
			})
			c, err := net.Dial("tcp", m.ingress.Listener.Addr().String())
			must(t, err)
			_, err = io.WriteString(c, "POST /users/ HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n")
			must(t, err)
			<-started
			must(t, c.Close())
			if err := <-result; err == nil {
				t.Error("the service saw a complete body")
			}
			eventually(t, "no requests in flight", func() bool { return m.a.InFlight()+m.b.InFlight() == 0 })
		})
	}
}

// TestCutOffResponseIsNotComplete checks the other direction.
func TestCutOffResponseIsNotComplete(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 30*time.Second)
			m.add(node, "users", func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "partial")
				_ = http.NewResponseController(w).Flush()
				panic(http.ErrAbortHandler)
			})
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, m.ingress.URL+"/users/", nil)
			must(t, err)
			resp, err := m.ingress.Client().Do(req)
			must(t, err)
			defer resp.Body.Close()
			if body, err := io.ReadAll(resp.Body); err == nil {
				t.Errorf("the client saw a complete response %q", body)
			}
		})
	}
}

// TestStalledUploadDoesNotOutliveItsRequest covers a client that stops sending:
// both a timeout and an early answer must end the request.
func TestStalledUploadDoesNotOutliveItsRequest(t *testing.T) {
	for _, node := range bothNodes {
		for _, tt := range []struct {
			name    string
			timeout time.Duration
			handler http.HandlerFunc
			want    string
		}{
			{"timeout", 200 * time.Millisecond, func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
			}, "504"},
			{"early answer", 30 * time.Second, func(w http.ResponseWriter, _ *http.Request) {
				_ = http.NewResponseController(w).EnableFullDuplex()
				w.Header().Set("Content-Length", "0")
				w.Header().Set("Connection", "close")
				w.WriteHeader(http.StatusRequestEntityTooLarge)
			}, "413"},
		} {
			t.Run(string(node)+" "+tt.name, func(t *testing.T) {
				m := newMesh(t, tt.timeout)
				m.add(node, "users", tt.handler)
				c, err := net.Dial("tcp", m.ingress.Listener.Addr().String())
				must(t, err)
				defer c.Close()
				must(t, c.SetDeadline(time.Now().Add(15*time.Second)))
				_, err = io.WriteString(c, "POST /users/ HTTP/1.1\r\nHost: x\r\nContent-Length: 1000000\r\n\r\nhello")
				must(t, err)
				status, err := bufio.NewReader(c).ReadString('\n')
				if err != nil || !strings.Contains(status, tt.want) {
					t.Errorf("got %q, %v, want %s", status, err, tt.want)
				}
				eventually(t, "no requests in flight", func() bool { return m.a.InFlight()+m.b.InFlight() == 0 })
			})
		}
	}
}
