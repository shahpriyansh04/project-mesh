package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"time"
)

// Ports come from below the ephemeral ranges of Linux and macOS, so that a
// stopped node's port is not taken by an outgoing connection before it
// restarts. A process claims a whole block by listening on its first port,
// which keeps test processes that run side by side apart.
const (
	firstPort  = 12000
	blockSize  = 200
	blockCount = 100
)

type portPool struct {
	mu     sync.Mutex
	claims []net.Listener // held until the process ends
	next   int
	end    int
}

var ports portPool

// FreePort returns a loopback port that is free for TCP and UDP and is handed
// out once per process.
func FreePort() (int, error) { return ports.take() }

func (p *portPool) take() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for range blockCount {
		for p.next < p.end {
			port := p.next
			p.next++
			if bindable(port) {
				return port, nil
			}
		}
		if err := p.claimBlock(); err != nil {
			return 0, err
		}
	}
	return 0, errors.New("no free ports for tests")
}

func (p *portPool) claimBlock() error {
	start := rand.IntN(blockCount) //nolint:gosec // spreads processes over the blocks, no secret
	for i := range blockCount {
		base := firstPort + (start+i)%blockCount*blockSize
		l, err := listenTCP(base)
		if err != nil {
			continue
		}
		p.claims = append(p.claims, l)
		p.next, p.end = base+1, base+blockSize
		return nil
	}
	return errors.New("every port block for tests is in use")
}

func loopback(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

func listenTCP(port int) (net.Listener, error) {
	var lc net.ListenConfig
	l, err := lc.Listen(context.Background(), "tcp", loopback(port))
	if err != nil {
		return nil, fmt.Errorf("listen on port %d: %w", port, err)
	}
	return l, nil
}

// listenOwned listens on a port from FreePort. A child process that is just
// being started may still hold a copy of the socket that probed the port, so
// a port in use is tried again for a moment.
func listenOwned(port int) (l net.Listener, err error) {
	err = retryInUse(func() (err error) {
		l, err = listenTCP(port)
		return err
	})
	return l, err
}

// retryInUse calls listen until it succeeds or a moment has passed.
func retryInUse(listen func() error) error {
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := listen()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func bindable(port int) bool {
	l, err := listenTCP(port)
	if err != nil {
		return false
	}
	_ = l.Close() // only probed
	var lc net.ListenConfig
	u, err := lc.ListenPacket(context.Background(), "udp", loopback(port))
	if err != nil {
		return false
	}
	_ = u.Close() // only probed
	return true
}

func mustPort(tb TB) int {
	tb.Helper()
	port, err := FreePort()
	if err != nil {
		tb.Fatalf("%v", err)
	}
	return port
}
