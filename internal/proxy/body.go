package proxy

import (
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

// drainGrace is how long a client may keep sending a body that is no longer
// wanted. It lets a small rest arrive, so that the connection survives.
const drainGrace = 250 * time.Millisecond

// ingressBody is a client's request body that can be closed while another
// goroutine is blocked reading it. The body of net/http cannot: its Close waits
// for the read.
type ingressBody struct {
	src io.Reader
	ctl *http.ResponseController

	mu     sync.Mutex
	done   bool // read to the end
	closed bool
	broken bool // the client failed to send all of it
}

// Read implements io.Reader.
func (b *ingressBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return 0, http.ErrBodyReadAfterClose
	}
	n, err := b.src.Read(p)
	if err != nil {
		b.mu.Lock()
		b.done = errors.Is(err, io.EOF)
		b.broken = !b.done && !b.closed
		b.mu.Unlock()
	}
	return n, err
}

// Close implements io.Closer. It never blocks.
func (b *ingressBody) Close() error {
	b.stop(drainGrace)
	return nil
}

func (b *ingressBody) interrupt() { b.stop(0) }

func (b *ingressBody) stop(grace time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.done {
		return
	}
	b.closed = true
	// The server resets the deadline before the next request. Setting it fails
	// only on test recorders, whose bodies never block.
	_ = b.ctl.SetReadDeadline(time.Now().Add(grace))
}

func (b *ingressBody) failed() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.broken
}
