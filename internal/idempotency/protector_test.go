package idempotency

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func fails(err error) func(context.Context, core.DispatchRequest) (*http.Response, error) {
	return func(context.Context, core.DispatchRequest) (*http.Response, error) { return nil, err }
}

func hangs(ctx context.Context, _ core.DispatchRequest) (*http.Response, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func brokenBody(start string) func(context.Context, core.DispatchRequest) (*http.Response, error) {
	return func(context.Context, core.DispatchRequest) (*http.Response, error) {
		resp := response(200, "")
		resp.ContentLength = -1
		resp.Body = io.NopCloser(io.MultiReader(strings.NewReader(start), iotest.ErrReader(errors.New("reset"))))
		return resp, nil
	}
}

// The first table of "Duplicate protection" in ARCHITECTURE.md, and what the
// repeat then receives.
func TestAttemptOutcomes(t *testing.T) {
	answer := func(status int) func(context.Context, core.DispatchRequest) (*http.Response, error) {
		return func(context.Context, core.DispatchRequest) (*http.Response, error) { return response(status, "x"), nil }
	}
	notSent := func(err error) error { return fmt.Errorf("%w: %w", core.ErrNotSent, err) }
	tests := []struct {
		name         string
		dispatch     func(context.Context, core.DispatchRequest) (*http.Response, error)
		status       int
		code         string
		state        core.RecordState // "" when the record is gone
		repeat       int
		repeatIsSent bool
	}{
		{"success", answer(201), 201, "", core.RecordCompleted, 201, false},
		{"service error", answer(500), 500, "", core.RecordCompleted, 500, false},
		{"redirect", answer(302), 302, "", core.RecordCompleted, 302, false},
		{"no healthy copy", fails(notSent(core.ErrNoHealthyCopy)), 503, "no_healthy_copy", "", 503, true},
		{"failed dial", fails(notSent(errors.New("refused"))), 503, "no_healthy_copy", "", 503, true},
		{"dial timeout", fails(notSent(context.DeadlineExceeded)), 503, "no_healthy_copy", "", 503, true},
		{"unknown service", fails(notSent(core.ErrUnknownService)), 404, "unknown_service", "", 404, true},
		{"draining", fails(notSent(core.ErrDraining)), 503, "draining", "", 503, true},
		{"timeout", hangs, 504, "outcome_unknown", core.RecordUnknown, 409, false},
		{"connection lost", fails(io.ErrUnexpectedEOF), 502, "outcome_unknown", core.RecordUnknown, 409, false},
		{"response breaks off", brokenBody("par"), 502, "outcome_unknown", core.RecordUnknown, 409, false},
		{"protocol switch", answer(101), 502, "outcome_unknown", core.RecordUnknown, 409, false},
		{"response too short", func(context.Context, core.DispatchRequest) (*http.Response, error) {
			resp := response(200, "abc")
			resp.ContentLength = 10
			return resp, nil
		}, 502, "outcome_unknown", core.RecordUnknown, 409, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				c.dispatch = tt.dispatch
				p := c.protector("n1", "s1")
				w, res := send(p, charge("b"))
				wantAnswer(t, w, tt.status, tt.code)
				rec, _ := c.record()
				if rec.State != tt.state || res.State != tt.state || res.Copy != "copy" || res.Replay {
					t.Errorf("record %q, result %+v, want state %q", rec.State, res, tt.state)
				}
				w, res = send(c.protector("n2", "s1"), charge("b"))
				if w.Code != tt.repeat || (c.sentCount() == 2) != tt.repeatIsSent {
					t.Errorf("repeat: status %d, %d dispatches", w.Code, c.sentCount())
				}
				if completed := tt.state == core.RecordCompleted; res.Replay != completed || (w.Header().Get(headerReplay) == "true") != completed {
					t.Errorf("repeat: result %+v, headers %v", res, w.Header())
				}
			})
		})
	}
}

// The second table: what a repeat finds.
func TestRepeats(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		p1, p2 := c.protector("n1", "s1"), c.protector("n2", "s1")
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) {
			time.Sleep(time.Second)
			return nil, io.ErrUnexpectedEOF
		}
		var first sync.WaitGroup
		first.Go(func() { send(p1, charge("b")) })
		synctest.Wait()
		w, res := send(p2, charge("b"))
		wantAnswer(t, w, 409, "in_progress")
		if res.State != core.RecordInProgress {
			t.Errorf("result %+v", res)
		}
		w, _ = send(p2, charge("other"))
		wantAnswer(t, w, 422, "key_reused")
		first.Wait()
		w, _ = send(p2, charge("b"))
		wantAnswer(t, w, 409, "outcome_unknown")

		rec, _ := c.record()
		if err := c.client("n1").ResolveNotDone(context.Background(), rec.Key, rec.AttemptID); err != nil {
			t.Fatal(err)
		}
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) { return response(201, "x"), nil }
		w, _ = send(p2, charge("b"))
		wantAnswer(t, w, 201, "")
		w, _ = send(p1, charge("b"))
		wantAnswer(t, w, 201, "")
		q := charge("b")
		q.URL.RawQuery = "a=1"
		w, _ = send(p1, q)
		wantAnswer(t, w, 422, "key_reused")
		if c.sentCount() != 2 {
			t.Errorf("%d dispatches, want 2", c.sentCount())
		}
	})
}

func TestBeginFailures(t *testing.T) {
	tests := []struct {
		name  string
		fault fault
	}{
		{"no leader", fault{kind: noLeader}},
		{"unknown, not applied", fault{kind: lost}},
		{"unknown, applied", fault{kind: applied}},
		{"unknown, applied after the abort", fault{kind: late, delay: 3 * time.Second}},
		{"unknown, applied after a minute", fault{kind: late, delay: time.Minute}},
		{"unexpected error", fault{kind: refuse}},
		{"acquired, but answered too late", fault{kind: slowReply, delay: beginWindow}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				p := c.protector("n1", "s1")
				c.setFault(once("begin_record", tt.fault))
				w, _ := send(p, charge("b"))
				wantAnswer(t, w, 503, "no_quorum")
				pass(tt.fault.delay + 5*time.Second)
				if rec, ok := c.record(); ok || c.sentCount() != 0 {
					t.Fatalf("record left: %v (%s); %d dispatches, want none", ok, rec.State, c.sentCount())
				}
				w, _ = send(p, charge("b"))
				wantAnswer(t, w, 201, "")
			})
		})
	}
}

// The leader may give an attempt up before its owner learns that it was
// acquired. The owner must not send it, and can say that it was not done.
func TestAttemptGivenUpBeforeItWasSent(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		p := c.protector("n1", "s1")
		c.setFault(func(op string) fault {
			if op != "begin_record" {
				return fault{}
			}
			time.AfterFunc(time.Second, func() {
				rec, _ := c.record()
				_ = c.client("n2").MarkUnknown(context.Background(), rec.Key, rec.AttemptID, "gone")
			})
			return fault{kind: slowReply, delay: beginWindow}
		})
		w, _ := send(p, charge("b"))
		wantAnswer(t, w, 503, "no_quorum")
		if rec := c.wantState(core.RecordUnknown); !rec.RetryAllowed || c.sentCount() != 0 {
			t.Errorf("retry allowed %v, %d dispatches; want true, 0", rec.RetryAllowed, c.sentCount())
		}
	})
}

func TestSavingIsRetriedInTheBackground(t *testing.T) {
	tests := []struct {
		name     string
		op       string
		dispatch func(context.Context, core.DispatchRequest) (*http.Response, error)
		status   int
		want     core.RecordState
	}{
		{"complete", "complete_record", nil, 201, core.RecordCompleted},
		{"unknown", "mark_unknown", fails(io.EOF), 502, core.RecordUnknown},
		{"abort", "abort_record", fails(core.ErrNotSent), 503, ""},
	}
	for _, tt := range tests {
		for _, kind := range []faultKind{noLeader, lost, applied, late, refuse} {
			t.Run(fmt.Sprint(tt.name, kind), func(t *testing.T) {
				bubble(t, func(t *testing.T, c *cluster) {
					if tt.dispatch != nil {
						c.dispatch = tt.dispatch
					}
					c.setFault(failOp(tt.op, fault{kind, time.Minute}))
					p := c.protector("n1", "s1")
					w, _ := send(p, charge("b"))
					if w.Code != tt.status {
						t.Errorf("status %d, want %d", w.Code, tt.status)
					}
					pass(20 * time.Second)
					c.setFault(failOp("", fault{}))
					if err := p.Close(context.Background()); err != nil {
						t.Fatal(err)
					}
					c.wantState(tt.want)
					if c.sentCount() != 1 {
						t.Errorf("%d dispatches, want 1", c.sentCount())
					}
				})
			})
		}
	}
}

func TestUnsavedOutcomesAreBounded(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		p := c.protector("n1", "s1")
		c.setFault(failOp("complete_record", fault{kind: noLeader}))
		for i := range maxUnsaved {
			w := httptest.NewRecorder()
			p.ServeProtected(w, charge("b"), core.ProtectedRequest{Service: "payments", Path: "/charge", Key: fmt.Sprint("x", i)})
		}
		w, _ := send(p, charge("b"))
		wantAnswer(t, w, 503, "no_quorum")
		c.setFault(failOp("", fault{}))
		pass(20 * time.Second)
		w, _ = send(p, charge("b"))
		wantAnswer(t, w, 201, "")
		if p.unsaved != 0 || p.unsavedBytes != 0 {
			t.Errorf("%d outcomes with %d bytes still counted", p.unsaved, p.unsavedBytes)
		}
	})
}

func TestResponseTooLargeToSave(t *testing.T) {
	big := strings.Repeat("x", testLimit+1)
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) {
			resp := response(200, big)
			resp.Header.Set("Content-Length", fmt.Sprint(len(big)))
			resp.Header.Set("ETag", "e")
			return resp, nil
		}
		p := c.protector("n1", "s1")
		w, _ := send(p, charge("b"))
		if w.Code != 200 || w.Body.String() != big || w.Header().Get(headerBodyOmitted) != "" {
			t.Errorf("first answer: %d, %d bytes, %v", w.Code, w.Body.Len(), w.Header())
		}
		w, _ = send(p, charge("b"))
		if w.Code != 200 || w.Body.Len() != 0 || w.Header().Get(headerBodyOmitted) != "true" ||
			w.Header().Get(headerReplay) != "true" || w.Header().Get("ETag") != "e" || w.Header().Get("Content-Length") != "0" {
			t.Errorf("replay: %d, %d bytes, %v", w.Code, w.Body.Len(), w.Header())
		}
	})
	t.Run("breaks off", func(t *testing.T) {
		bubble(t, func(t *testing.T, c *cluster) {
			c.dispatch = brokenBody(big)
			p := c.protector("n1", "s1")
			func() {
				defer func() {
					if got := recover(); got != http.ErrAbortHandler { //nolint:errorlint // a panic value, compared like net/http does
						t.Errorf("recovered %v, want ErrAbortHandler", got)
					}
				}()
				send(p, charge("b"))
			}()
			c.wantState(core.RecordCompleted)
		})
	})
}

func TestClientDisconnectDoesNotCancel(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(ctx context.Context, _ core.DispatchRequest) (*http.Response, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return response(201, "x"), nil
			}
		}
		p := c.protector("n1", "s1")
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		send(p, charge("b").WithContext(ctx))
		c.wantState(core.RecordCompleted)
	})
}

func TestPanicDoesNotLeaveRecordInProgress(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) { panic("boom") }
		p := c.protector("n1", "s1")
		func() {
			defer func() {
				if recover() == nil {
					t.Error("the panic was swallowed")
				}
			}()
			send(p, charge("b"))
		}()
		if err := p.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		c.wantState(core.RecordUnknown)
	})
}

// The node's own state may show a record in progress long after its outcome was
// saved. That says nothing about whether the request was sent.
func TestLaggingReplicaDoesNotAllowARetry(t *testing.T) {
	for name, dispatch := range map[string]func(context.Context, core.DispatchRequest) (*http.Response, error){
		"timeout": hangs, "connection lost": fails(io.EOF),
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T, c *cluster) {
				c.lag = func() time.Duration { return 3 * time.Second }
				c.dispatch = dispatch
				p1, p2 := c.protector("n1", "s1"), c.protector("n2", "s1")
				send(p1, charge("b"))
				for range 10 {
					pass(time.Second)
					if rec := c.wantState(core.RecordUnknown); rec.RetryAllowed {
						t.Fatal("a retry is allowed without a verdict")
					}
				}
				w, _ := send(p2, charge("b"))
				wantAnswer(t, w, 409, "outcome_unknown")
				if c.sentCount() != 1 {
					t.Errorf("%d dispatches, want 1", c.sentCount())
				}
			})
		})
	}
}

func TestNotSentLogIsBounded(t *testing.T) {
	l := notSentLog{ids: map[string]struct{}{}}
	for i := range 2*maxNotSent + 1 {
		l.add(fmt.Sprint(i))
	}
	_, first := l.ids[fmt.Sprint(maxNotSent)]
	_, second := l.ids[fmt.Sprint(maxNotSent+1)]
	if len(l.ids) != maxNotSent || len(l.ring) != maxNotSent || first || !second {
		t.Errorf("%d ids, %d in the ring, wrong ones kept: %v %v", len(l.ids), len(l.ring), first, second)
	}
}

func TestDispatchHasAStartLimit(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		asked := time.Now()
		c.setFault(once("begin_record", fault{kind: slowReply, delay: 3 * time.Second}))
		c.dispatch = func(_ context.Context, req core.DispatchRequest) (*http.Response, error) {
			if left := req.StartBy.Sub(asked); left != beginWindow {
				t.Errorf("limit is %v after asking, want %v", left, beginWindow)
			}
			return response(201, "x"), nil
		}
		w, _ := send(c.protector("n1", "s1"), charge("b"))
		wantAnswer(t, w, 201, "")
	})
	if beginWindow >= orphanGrace {
		t.Error("a request can start after its check hook ran")
	}
}

func TestReplayAfterTheBodyWasDropped(t *testing.T) {
	w := httptest.NewRecorder()
	replay(w, http.MethodPost, core.SavedResponse{
		StatusCode: 200, Header: http.Header{"Content-Encoding": {"gzip"}, "Etag": {"e"}}, BodyOmitted: true,
	})
	if h := w.Header(); h.Get(headerBodyOmitted) != "true" || h.Get("Content-Encoding") != "" || h.Get("ETag") != "e" {
		t.Errorf("headers %v", h)
	}
}

func TestBadRequests(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		p := c.protector("n1", "s1")
		w, _ := send(p, charge(strings.Repeat("x", 101)))
		wantAnswer(t, w, 413, "body_too_large")
		w, _ = send(p, httptest.NewRequest(http.MethodPost, "/payments/charge", iotest.ErrReader(io.ErrUnexpectedEOF)))
		wantAnswer(t, w, 400, "bad_request")
		for _, key := range []string{"", "\xff"} {
			w = httptest.NewRecorder()
			p.ServeProtected(w, charge("b"), core.ProtectedRequest{Service: "payments", Path: "/charge", Key: key})
			wantAnswer(t, w, 400, "bad_key")
		}
		w, _ = send(p, charge(strings.Repeat("x", 100)))
		wantAnswer(t, w, 201, "")
		if c.sentCount() != 1 {
			t.Errorf("%d dispatches, want 1", c.sentCount())
		}
	})
}

func TestHeadersAndTarget(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(_ context.Context, req core.DispatchRequest) (*http.Response, error) {
			body, _ := io.ReadAll(req.Request.Body)
			h := req.Request.Header
			if string(body) != "b" || h.Get("X-App") != "1" || h.Get("Connection") != "" || h.Get("X-Hop") != "" {
				t.Errorf("outbound body %q, headers %v", body, h)
			}
			resp := response(200, "x")
			resp.Header = http.Header{
				"Connection": {"X-Internal"}, "X-Internal": {"1"}, "Keep-Alive": {"1"}, "Date": {"old"},
				"Set-Cookie": {"a=1", "b=2"}, "Mesh-Idempotent-Replay": {"true"}, "Location": {"/x"},
			}
			return resp, nil
		}
		p := c.protector("n1", "s1")
		r := httptest.NewRequest(http.MethodPost, "/payments/a%2Fb?q=1", strings.NewReader("b"))
		r.Header = http.Header{"Connection": {"x-hop, close"}, "X-Hop": {"1"}, "X-App": {"1"}, "Expect": {"100-continue"}}
		first, _ := send(p, r)
		if first.Header().Get(headerReplay) != "" {
			t.Error("a service can pretend to be a replay")
		}
		again := httptest.NewRequest(http.MethodPost, "/payments/a%2Fb?q=1", strings.NewReader("b"))
		second, _ := send(p, again)
		for _, h := range []http.Header{first.Header(), second.Header()} {
			if len(h["Set-Cookie"]) != 2 || h.Get("Location") != "/x" {
				t.Errorf("end-to-end headers missing: %v", h)
			}
			if h.Get("X-Internal") != "" || h.Get("Connection") != "" || h.Get("Keep-Alive") != "" || h.Get("Date") != "" {
				t.Errorf("hop-by-hop headers kept: %v", h)
			}
		}
		if want := "POST payments /a%2Fb?q=1"; len(c.sent) != 1 || c.sent[0] != want {
			t.Errorf("sent %v, want %s", c.sent, want)
		}
	})
}

func TestHeadKeepsContentLength(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Length": {"10"}}, Body: http.NoBody, ContentLength: 10,
			}, nil
		}
		p := c.protector("n1", "s1")
		for range 2 {
			w, _ := send(p, httptest.NewRequest(http.MethodHead, "/payments/charge", nil))
			if w.Code != 200 || w.Header().Get("Content-Length") != "10" {
				t.Errorf("answer %d %v", w.Code, w.Header())
			}
		}
	})
}

func TestConcurrentDuplicates(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		c.dispatch = func(context.Context, core.DispatchRequest) (*http.Response, error) {
			time.Sleep(time.Millisecond)
			return response(201, "x"), nil
		}
		ps := []*Protector{c.protector("n1", "s1"), c.protector("n2", "s1")}
		codes := make(chan int, 100)
		var wg sync.WaitGroup
		for i := range 100 {
			wg.Go(func() {
				w, _ := send(ps[i%2], charge("b"))
				codes <- w.Code
			})
		}
		wg.Wait()
		close(codes)
		count := map[int]int{}
		for code := range codes {
			count[code]++
		}
		if c.sentCount() != 1 || count[201] < 1 || count[201]+count[409] != 100 {
			t.Errorf("%d dispatches, answers %v", c.sentCount(), count)
		}
	})
}

func TestRestartedNodeGivesUpItsOldAttempts(t *testing.T) {
	bubble(t, func(t *testing.T, c *cluster) {
		old := c.protector("n1", "s1")
		c.dispatch = hangs
		done := make(chan struct{})
		go func() { defer close(done); send(old, charge("b")) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := old.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want a deadline error", err)
		}
		w, _ := send(old, charge("b"))
		wantAnswer(t, w, 503, "draining")
		c.wantState(core.RecordInProgress)

		c.protector("n2", "s1") // another node must not touch the record
		pass(3 * time.Second)
		c.wantState(core.RecordInProgress)
		c.protector("n1", "s2")
		pass(3 * time.Second)
		if rec := c.wantState(core.RecordUnknown); rec.Reason != reasonRestarted {
			t.Errorf("reason %q", rec.Reason)
		}
		<-done
	})
}

// roundTripper dispatches through a real http.Transport.
type roundTripper struct {
	transport *http.Transport
	addr      string
}

func (d roundTripper) Dispatch(ctx context.Context, req core.DispatchRequest) (*http.Response, core.CopyID, error) {
	out := req.Request.Clone(ctx)
	out.URL = &url.URL{Scheme: "http", Host: d.addr, Path: out.URL.Path, RawQuery: out.URL.RawQuery}
	resp, err := d.transport.RoundTrip(out)
	return resp, "copy", err
}

// http.Transport repeats a request with an Idempotency-Key by itself when a
// kept-alive connection breaks. That would be a second execution.
func TestTransportDoesNotRepeat(t *testing.T) {
	var mu sync.Mutex
	runs := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		runs[r.URL.Path]++
		mu.Unlock()
		if r.URL.Path == "/warm" {
			return
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.(*net.TCPConn).SetLinger(0)
		_ = conn.Close()
	}))
	defer srv.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()

	c := newCluster(t)
	p := c.protector("n1", "s1")
	p.opts.Dispatcher = roundTripper{transport, srv.Listener.Addr().String()}
	for _, tt := range []struct{ method, path, body string }{
		{"POST", "/empty", ""}, {"POST", "/body", "b"}, {"GET", "/get", ""}, {"DELETE", "/delete", ""},
	} {
		for _, path := range []string{"/warm", tt.path} {
			r := httptest.NewRequest(tt.method, "/payments"+path, bytes.NewReader([]byte(tt.body)))
			r.Header.Set("Idempotency-Key", tt.path)
			p.ServeProtected(httptest.NewRecorder(), r, core.ProtectedRequest{Service: "payments", Path: path, Key: tt.path})
		}
		mu.Lock()
		if runs[tt.path] != 1 {
			t.Errorf("%s %s ran %d times, want once", tt.method, tt.path, runs[tt.path])
		}
		mu.Unlock()
	}
}

// The time limit of the rule holds for the attempt and is on record, so that
// the leader waits for it.
func TestRuleTimeout(t *testing.T) {
	for _, limit := range []time.Duration{2 * time.Second, 10 * time.Minute} {
		bubble(t, func(t *testing.T, c *cluster) {
			c.dispatch = hangs
			c.lead("n1", nil)
			p := c.protector("n2", "s1")
			start := time.Now()
			w := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.ServeProtected(w, charge("b"), core.ProtectedRequest{
					Service: "payments", Path: "/charge", Key: "k1", Rule: &core.Rule{TimeoutMS: limit.Milliseconds()},
				})
			}()
			pass(limit - time.Millisecond)
			if rec := c.wantState(core.RecordInProgress); rec.TimeoutMS != limit.Milliseconds() {
				t.Errorf("the record has a time limit of %d ms, want %v", rec.TimeoutMS, limit)
			}
			<-done
			if took := time.Since(start); took != limit {
				t.Errorf("gave up after %v, want %v", took, limit)
			}
			wantAnswer(t, w, 504, codeOutcomeUnknown)
		})
	}
	bubble(t, func(t *testing.T, c *cluster) {
		send(c.protector("n1", "s1"), charge("b")) // without a rule
		if rec := c.wantState(core.RecordCompleted); rec.TimeoutMS != testTimeout.Milliseconds() {
			t.Errorf("the record has a time limit of %d ms, want %v", rec.TimeoutMS, testTimeout)
		}
	})
}

// memoryWriter has only the methods of http.ResponseWriter.
type memoryWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (w *memoryWriter) Header() http.Header         { return w.header }
func (w *memoryWriter) WriteHeader(status int)      { w.status = status }
func (w *memoryWriter) Write(p []byte) (int, error) { return w.body.Write(p) }

// Steps of agent tasks come from inside the mesh, not from an HTTP server.
func TestRequestFromInsideTheMesh(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.RequestURI()+" "+r.Header.Get("Idempotency-Key")+" "+string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, r.URL.Query().Get("reply"))
	}))
	defer srv.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	c := newCluster(t)
	p := c.protector("n1", "s1")
	p.opts.Dispatcher = roundTripper{transport, srv.Listener.Addr().String()}

	serve := func(method, target, body, key string) (*memoryWriter, core.ProtectedResult) {
		u, err := url.Parse(target)
		if err != nil {
			t.Fatal(err)
		}
		r := &http.Request{Method: method, URL: u}
		if body != "" {
			r.Body = io.NopCloser(strings.NewReader(body))
		}
		w := &memoryWriter{header: http.Header{}}
		return w, p.ServeProtected(w, r, core.ProtectedRequest{
			Service: "payments", Path: strings.TrimPrefix(u.Path, "/payments"), Key: key,
		})
	}
	large := strings.Repeat("x", 10*testLimit)
	for i, tt := range []struct{ method, target, body, reply string }{
		{"POST", "/payments/charge?reply=ok", "b", "ok"},
		{"GET", "/payments/none", "", ""},
		{"DELETE", "/payments/one", "", ""},
		{"POST", "/payments/large?reply=" + large, "b", large},
	} {
		key := core.StepKey("t", i+1)
		for _, repeat := range []bool{false, true} {
			w, res := serve(tt.method, tt.target, tt.body, key)
			want := tt.reply
			if repeat && want == large {
				want = "" // it was too large to save
			}
			if w.status != http.StatusCreated || w.body.String() != want || res.Replay != repeat || res.State != core.RecordCompleted {
				t.Errorf("%s %.30s: status %d, %d bytes, result %+v", tt.method, tt.target, w.status, w.body.Len(), res)
			}
		}
		call := tt.method + " " + strings.TrimPrefix(tt.target, "/payments") + " " + key + " " + tt.body
		mu.Lock()
		if len(seen) != i+1 || seen[i] != call {
			t.Errorf("the service saw %.200q, want one more call %.80q", seen, call)
		}
		mu.Unlock()
	}
	w, _ := serve("POST", "/payments/charge?reply=ok", "other", core.StepKey("t", 1))
	if w.status != 422 || w.header.Get(headerError) != "key_reused" {
		t.Errorf("another body got %d %v", w.status, w.header)
	}
}
