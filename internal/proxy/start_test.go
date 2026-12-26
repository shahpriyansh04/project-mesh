package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

type (
	forwardServerStream = grpc.BidiStreamingServer[meshv1.ForwardRequest, meshv1.ForwardResponse]
)

func dispatchBy(t *testing.T, m *mesh, method string, startBy time.Time) error {
	t.Helper()
	resp, _, err := m.a.Dispatch(t.Context(), core.DispatchRequest{
		Service: "pay", StartBy: startBy, Request: httptest.NewRequest(method, "/charge", strings.NewReader("")),
	})
	if err == nil {
		resp.Body.Close()
	}
	return err
}

func TestStartLimit(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name    string
		startBy time.Time
		sent    bool
	}{
		{"none", time.Time{}, true},
		{"ahead", now.Add(time.Minute), true},
		{"passed", now.Add(-time.Millisecond), false},
		{"passed, without a monotonic reading", now.Add(-time.Millisecond).Round(0), false},
	}
	for _, node := range bothNodes {
		for _, tt := range tests {
			t.Run(string(node)+" "+tt.name, func(t *testing.T) {
				m := newMesh(t, 10*time.Second)
				var seen atomic.Int32
				m.add(node, "pay", func(http.ResponseWriter, *http.Request) { seen.Add(1) })
				// The first round uses a new connection, the second an idle one.
				for i := range int32(2) {
					before := i * 2
					must(t, dispatchBy(t, m, http.MethodGet, time.Time{}))
					err := dispatchBy(t, m, http.MethodGet, tt.startBy)
					if tt.sent != (err == nil) || !tt.sent && !errors.Is(err, core.ErrNotSent) {
						t.Errorf("err = %v, want sent = %v", err, tt.sent)
					}
					if tt.sent && seen.Load() != before+2 || !tt.sent && seen.Load() != i+1 {
						t.Errorf("round %d: the service saw %d requests", i, seen.Load())
					}
				}
			})
		}
	}
}

// slowDial makes connecting to services take d.
func slowDial(d *Dispatcher, delay time.Duration) {
	for _, tr := range []*http.Transport{d.local.pooled, d.local.single} {
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dial(ctx, network, addr)
			time.Sleep(delay)
			return c, err
		}
	}
}

func TestStartLimitCoversDialing(t *testing.T) {
	for _, node := range bothNodes {
		t.Run(string(node), func(t *testing.T) {
			m := newMesh(t, 10*time.Second)
			var seen atomic.Int32
			m.add(node, "pay", func(http.ResponseWriter, *http.Request) { seen.Add(1) })
			slowDial(m.a, 200*time.Millisecond)
			slowDial(m.b, 200*time.Millisecond)
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				if err := dispatchBy(t, m, method, time.Now().Add(100*time.Millisecond)); !errors.Is(err, core.ErrNotSent) {
					t.Errorf("%s: err = %v, want ErrNotSent", method, err)
				}
			}
			if seen.Load() != 0 {
				t.Errorf("the service saw %d late requests", seen.Load())
			}
		})
	}
}

// A connection keeps no limit from the request that used it before.
func TestStartLimitBelongsToOneRequest(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	go func() { _, _ = io.Copy(io.Discard, server) }()
	c := &trackedConn{Conn: client}
	defer c.Close()
	write := func() error { _, err := c.Write([]byte("x")); return err }

	c.begin(time.Now().Add(20 * time.Millisecond))
	must(t, write())
	time.Sleep(30 * time.Millisecond) // lets the limit pass
	must(t, write())                  // the rest of a request that has started
	c.begin(time.Time{})
	must(t, write())
	mark := c.begin(time.Now())
	if err := write(); !errors.Is(err, errTooLate) {
		t.Errorf("late write: %v", err)
	}
	if !c.sealUnused(mark) {
		t.Error("the refused write counts as sent")
	}
}

// delayedHead hands the first message of the client over late, as a stalled
// connection or a sleeping machine would.
type delayedHead struct {
	forwardServerStream
	delay time.Duration
}

func (s *delayedHead) Recv() (*meshv1.ForwardRequest, error) {
	msg, err := s.forwardServerStream.Recv()
	time.Sleep(s.delay)
	s.delay = 0
	return msg, err
}

func TestStartLimitCoversDelayOnTheWay(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	var seen atomic.Int32
	m.add(nodeB, "pay", func(http.ResponseWriter, *http.Request) { seen.Add(1) })
	b := NewForwardServer(m.b)
	m.serveForward(nodeB, scriptedPeer{fn: func(s forwardServerStream) error {
		return b.Forward(&delayedHead{s, 300 * time.Millisecond})
	}})
	if err := dispatchBy(t, m, http.MethodPost, time.Now().Add(200*time.Millisecond)); !errors.Is(err, core.ErrNotSent) {
		t.Errorf("err = %v, want ErrNotSent", err)
	}
	if seen.Load() != 0 {
		t.Error("the service saw a request that was delayed beyond its limit")
	}
	must(t, dispatchBy(t, m, http.MethodPost, time.Now().Add(5*time.Second)))
}

func TestPeerThatDoesNotAnswerInTime(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	m.addDown(nodeC, "pay")
	head := make(chan error, 1)
	m.serveForward(nodeC, scriptedPeer{fn: func(s forwardServerStream) error {
		_, err := s.Recv() // without sending a header
		head <- err
		return err
	}})
	err := dispatchBy(t, m, http.MethodPost, time.Now().Add(100*time.Millisecond))
	if !errors.Is(err, core.ErrNotSent) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want ErrNotSent and no timeout", err)
	}
	if <-head == nil {
		t.Error("the peer received the request")
	}
}

// Without the early header the limit counts from the head message.
func TestStartLimitOfAPlainSender(t *testing.T) {
	m := newMesh(t, 10*time.Second)
	var seen atomic.Int32
	id := m.add(nodeB, "pay", func(http.ResponseWriter, *http.Request) { seen.Add(1) })
	slowDial(m.b, 50*time.Millisecond)
	for _, tt := range []struct {
		within int64
		sent   bool
	}{{1, false}, {5000, true}, {0, true}} {
		m.b.local.close()
		stream, err := meshv1.NewForwardServiceClient(m.peers[nodeB]).Forward(metadata.NewOutgoingContext(t.Context(), nil))
		must(t, err)
		must(t, stream.Send(&meshv1.ForwardRequest{Payload: &meshv1.ForwardRequest_Head{Head: &meshv1.ForwardRequestHead{
			CopyId: string(id), Method: "GET", Path: "/", StartWithinMs: tt.within,
		}}}))
		must(t, stream.CloseSend())
		msg, err := stream.Recv()
		must(t, err)
		if sent := msg.GetHead() != nil; sent != tt.sent || !sent && !msg.GetFailure().GetNotSent() {
			t.Errorf("within %d ms: %v", tt.within, msg)
		}
	}
}
