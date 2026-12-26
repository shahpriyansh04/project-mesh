package control_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const deadline = 10 * time.Second

type feed struct {
	t    *testing.T
	conn *websocket.Conn
}

func (f *fixture) dial() *feed {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), deadline)
	defer cancel()
	header := http.Header{}
	if f.cookie != nil {
		header.Set("Cookie", f.cookie.Name+"="+f.cookie.Value)
	}
	conn, _, err := websocket.Dial(ctx, f.url+"/api/v1/stream", &websocket.DialOptions{HTTPHeader: header})
	must(f.t, err)
	conn.SetReadLimit(1 << 20)
	f.t.Cleanup(func() { _ = conn.CloseNow() })
	return &feed{f.t, conn}
}

func (f *feed) next() ([]byte, error) {
	ctx, cancel := context.WithTimeout(f.t.Context(), deadline)
	defer cancel()
	_, raw, err := f.conn.Read(ctx)
	return raw, err
}

func (f *feed) read() []byte {
	f.t.Helper()
	raw, err := f.next()
	must(f.t, err)
	return raw
}

type message struct {
	Type   string
	Status struct{ Term uint64 }
	Nodes  []struct {
		ID       core.NodeID
		Liveness core.Liveness
	}
	Services []struct{ Name string }
	Event    events.Event
}

func (f *feed) message() message {
	f.t.Helper()
	var m message
	must(f.t, json.Unmarshal(f.read(), &m))
	return m
}

func TestStream(t *testing.T) {
	t.Parallel()
	f := newFixture(t, loopback)
	ws := f.dial()
	first := ws.message()
	if first.Type != "snapshot" || len(first.Nodes) != 3 || len(first.Services) != 1 {
		t.Fatalf("first message = %+v", first)
	}

	f.Events.Publish(events.TypeRaft, "hello")
	if m := ws.message(); m.Type != "event" || m.Event.Message != "hello" {
		t.Fatalf("message = %+v, want the event", m)
	}

	f.Membership.Set("n2", core.Dead, time.Now())
	m := ws.message()
	if m.Type != "snapshot" {
		t.Fatalf("message = %+v, want a snapshot", m)
	}
	for _, n := range m.Nodes {
		if n.ID == "n2" && n.Liveness != core.Dead {
			t.Errorf("n2 is %s in the new snapshot", n.Liveness)
		}
	}
}

func TestStreamPacing(t *testing.T) {
	t.Parallel()
	f := newFixture(t, loopback)
	ws := f.dial()
	ws.message()
	start := time.Now()
	if m := ws.message(); m.Type != "snapshot" {
		t.Fatalf("message = %+v", m)
	}
	if d := time.Since(start); d < 2*time.Second || d > 7*time.Second {
		t.Errorf("an unchanged snapshot was repeated after %s, want about 5s", d)
	}

	// Constant change must not lead to more than two snapshots a second.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			f.Consensus.Update(func(st *core.RaftStatus) { st.Term++ })
			time.Sleep(time.Millisecond)
		}
	}()
	ws.message()
	start = time.Now()
	for range 3 {
		ws.message()
	}
	if d := time.Since(start); d < time.Second {
		t.Errorf("three snapshots within %s", d)
	}
}

func TestStreamRefusesForeignOrigin(t *testing.T) {
	f := newFixture(t, loopback)
	_, resp, err := websocket.Dial(t.Context(), f.url+"/api/v1/stream",
		&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {"http://evil.example"}}})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("resp = %v, err = %v, want 403", resp, err)
	}
	f.want(http.StatusUpgradeRequired, "GET", "/api/v1/stream", nil)
}

// closeStatus reads until the server ends the feed.
func (f *feed) closeStatus() websocket.StatusCode {
	f.t.Helper()
	for {
		if _, err := f.next(); err != nil {
			return websocket.CloseStatus(err)
		}
	}
}

func TestStreamEndsWithSession(t *testing.T) {
	t.Parallel()
	t.Run("logout", func(t *testing.T) {
		f := newFixture(t, public)
		f.login()
		ws := f.dial()
		ws.message()
		f.want(http.StatusNoContent, "POST", "/api/v1/logout", nil)
		if got := ws.closeStatus(); got != websocket.StatusPolicyViolation {
			t.Errorf("close status = %v", got)
		}
	})
	t.Run("expiry", func(t *testing.T) {
		c := newClock()
		f := newFixture(t, public, c.use)
		f.login()
		c.advance(12*time.Hour - 300*time.Millisecond)
		ws := f.dial()
		if got := ws.closeStatus(); got != websocket.StatusPolicyViolation {
			t.Errorf("close status = %v", got)
		}
	})
}

func TestCloseEndsStreams(t *testing.T) {
	f := newFixture(t, loopback)
	ws := f.dial()
	ws.message()
	closed := make(chan error, 1)
	go func() { closed <- f.server.Close() }()
	if got := ws.closeStatus(); got != websocket.StatusGoingAway {
		t.Errorf("close status = %v", got)
	}
	select {
	case err := <-closed:
		must(t, err)
	case <-time.After(deadline):
		t.Fatal("Close did not return")
	}
	f.want(http.StatusServiceUnavailable, "GET", "/api/v1/stream", nil)
}

// TestSlowClientIsDropped fills the connection of a client that never reads.
func TestSlowClientIsDropped(t *testing.T) {
	t.Parallel()
	f := newFixture(t, loopback)
	f.dial()
	end := time.Now().Add(3 * deadline)
	for f.server.OpenStreams() > 0 {
		if time.Now().After(end) {
			t.Fatal("the slow client is still connected")
		}
		// Large events fill the socket buffers quickly.
		f.Events.Publish(events.TypeRaft, strings.Repeat("y", 1<<20))
		time.Sleep(20 * time.Millisecond)
	}
}
