package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

const (
	snapshotInterval  = 500 * time.Millisecond
	heartbeatInterval = 5 * time.Second
	writeTimeout      = 5 * time.Second // a client slower than this is dropped
	eventBuffer       = 256
	maxStreams        = 64
)

// snapshotCache lets all feeds share the work of building a snapshot.
type snapshotCache struct {
	mu    sync.Mutex
	built time.Time
	raw   []byte
}

func (s *Server) snapshot() ([]byte, error) {
	c := &s.snapshots
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.raw != nil && time.Since(c.built) < snapshotInterval/2 {
		return c.raw, nil
	}
	tasks, counts := s.listTasks(maxFeedTasks)
	raw, err := json.Marshal(struct {
		Type       string                 `json:"type"`
		Status     statusView             `json:"status"`
		Nodes      []nodeView             `json:"nodes"`
		Services   []serviceView          `json:"services"`
		Tasks      []listedTask           `json:"tasks"`
		TaskCounts map[core.TaskState]int `json:"task_counts"`
	}{"snapshot", s.statusView(), s.nodeViews(), s.serviceViews(), tasks, counts})
	if err != nil {
		return nil, fmt.Errorf("encode snapshot: %w", err)
	}
	c.built, c.raw = time.Now(), raw
	return raw, nil
}

// enterStream counts a feed, so that Close can wait for it.
func (s *Server) enterStream() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.open >= maxStreams {
		return &apiError{http.StatusServiceUnavailable, "too_many_streams", "this node serves no more live feeds right now"}
	}
	s.open++
	s.streams.Add(1)
	return nil
}

func (s *Server) leaveStream() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open--
	s.streams.Done()
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) error {
	if err := s.enterStream(); err != nil {
		return err
	}
	defer s.leaveStream()
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return nil // Accept has already answered the request
	}
	defer func() { _ = conn.CloseNow() }() // fails if already closed

	// CloseRead ends ctx when the client leaves or, against the contract, sends.
	ctx := conn.CloseRead(r.Context())
	feed, unsubscribe := s.opts.Events.Subscribe(eventBuffer)
	defer unsubscribe()

	var sessionEnded chan struct{}
	var expired <-chan time.Time
	if se, ok := r.Context().Value(sessionKey{}).(*session); ok {
		sessionEnded = se.done
		timer := time.NewTimer(se.expires.Sub(s.opts.Now()))
		defer timer.Stop()
		expired = timer.C
	}
	err = s.pump(ctx, conn, feed, sessionEnded, expired)
	if err != nil && ctx.Err() == nil {
		s.opts.Log.Debug("live feed ended", "err", err)
	}
	return nil
}

func (s *Server) pump(
	ctx context.Context, conn *websocket.Conn, feed <-chan events.Event,
	sessionEnded <-chan struct{}, expired <-chan time.Time,
) error {
	var sent []byte
	var sentAt time.Time
	sendSnapshot := func() error {
		raw, err := s.snapshot()
		if err != nil {
			return err
		}
		if bytes.Equal(raw, sent) && time.Since(sentAt) < heartbeatInterval-snapshotInterval/2 {
			return nil
		}
		sent, sentAt = raw, time.Now()
		return write(ctx, conn, raw)
	}
	if err := sendSnapshot(); err != nil {
		return err
	}
	ticker := time.NewTicker(snapshotInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return conn.Close(websocket.StatusGoingAway, "the node is shutting down")
		case <-sessionEnded:
			return conn.Close(websocket.StatusPolicyViolation, "the session has ended")
		case <-expired:
			return conn.Close(websocket.StatusPolicyViolation, "the session has expired")
		case <-ticker.C:
			if err := sendSnapshot(); err != nil {
				return err
			}
		case e := <-feed:
			raw, err := json.Marshal(struct {
				Type  string       `json:"type"`
				Event events.Event `json:"event"`
			}{"event", e})
			if err != nil {
				return fmt.Errorf("encode event: %w", err)
			}
			if err := write(ctx, conn, raw); err != nil {
				return err
			}
		}
	}
}

func write(ctx context.Context, conn *websocket.Conn, raw []byte) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
		return fmt.Errorf("send to the live feed: %w", err)
	}
	return nil
}
