package membership

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

// transport is memberlist's network transport behind the fault switch.
type transport struct {
	*memberlist.NetTransport
	fault *fault.Switch
	// lookup names the node behind a gossip address.
	lookup func(addr string) (core.NodeID, bool)

	advertiseIP   net.IP
	advertisePort int

	// ctx ends pending dials on shutdown. memberlist's transport interface
	// passes no context.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	closed  bool
	delayed map[*time.Timer]struct{}
	wg      sync.WaitGroup // delayed packets being written
}

var _ memberlist.NodeAwareTransport = (*transport)(nil)

// newTransport binds TCP and UDP to the same port of listenAddr.
func newTransport(ctx context.Context, listenAddr, advertiseAddr string, sw *fault.Switch, lookup func(string) (core.NodeID, bool), logger *log.Logger) (*transport, error) {
	bindIP, bindPort, err := resolve(ctx, listenAddr)
	if err != nil {
		return nil, fmt.Errorf("gossip listen address: %w", err)
	}
	advIP, advPort := bindIP, 0
	if advertiseAddr != "" {
		if advIP, advPort, err = resolve(ctx, advertiseAddr); err != nil {
			return nil, fmt.Errorf("gossip advertise address: %w", err)
		}
	}
	if advIP.IsUnspecified() {
		return nil, fmt.Errorf("%w: gossip needs an advertise address when it listens on %s", core.ErrInvalid, listenAddr)
	}
	// With port 0 the system picks a free TCP port, whose UDP twin may be taken.
	attempts := 1
	if bindPort == 0 {
		attempts = 10
	}
	var nt *memberlist.NetTransport
	for range attempts {
		nt, err = memberlist.NewNetTransport(&memberlist.NetTransportConfig{
			BindAddrs: []string{bindIP.String()}, BindPort: bindPort, Logger: logger,
		})
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, fmt.Errorf("listen for gossip on %s: %w", listenAddr, err)
	}
	if advPort == 0 {
		advPort = nt.GetAutoBindPort()
	}
	t := &transport{
		NetTransport: nt, fault: sw, lookup: lookup,
		advertiseIP: advIP, advertisePort: advPort, delayed: map[*time.Timer]struct{}{},
	}
	t.ctx, t.cancel = context.WithCancel(context.WithoutCancel(ctx))
	return t, nil
}

// resolve turns host:port into an IP address and a port, preferring IPv4.
func resolve(ctx context.Context, addr string) (net.IP, int, error) {
	host, service, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "tcp", service)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	if host == "" {
		return net.IPv4zero, port, nil
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host)
	if err != nil {
		return nil, 0, fmt.Errorf("resolve %s: %w", host, err)
	}
	for _, ip := range ips {
		if v4 := ip.To4(); v4 != nil {
			return v4, port, nil
		}
	}
	if len(ips) == 0 {
		return nil, 0, fmt.Errorf("resolve %s: no address", host)
	}
	return ips[0], port, nil
}

func (t *transport) advertised() string {
	return (&net.TCPAddr{IP: t.advertiseIP, Port: t.advertisePort}).String()
}

func (t *transport) node(a memberlist.Address) (core.NodeID, bool) {
	if a.Name != "" {
		return core.NodeID(a.Name), true
	}
	return t.lookup(a.Addr)
}

// FinalAdvertiseAddr implements memberlist.Transport.
func (t *transport) FinalAdvertiseAddr(string, int) (net.IP, int, error) {
	return t.advertiseIP, t.advertisePort, nil
}

// WriteTo implements memberlist.Transport.
func (t *transport) WriteTo(b []byte, addr string) (time.Time, error) {
	return t.WriteToAddress(b, memberlist.Address{Addr: addr})
}

// WriteToAddress implements memberlist.NodeAwareTransport. A dropped packet
// looks sent, as it does with UDP.
func (t *transport) WriteToAddress(b []byte, a memberlist.Address) (time.Time, error) {
	id, known := t.node(a)
	if !known {
		return t.NetTransport.WriteToAddress(b, a)
	}
	drop, delay := t.fault.Decide(id)
	switch {
	case drop:
		return time.Now(), nil
	case delay > 0:
		t.writeLater(bytes.Clone(b), a, delay)
		return time.Now(), nil
	default:
		return t.NetTransport.WriteToAddress(b, a)
	}
}

func (t *transport) writeLater(b []byte, a memberlist.Address, delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return
		}
		delete(t.delayed, timer)
		t.wg.Add(1)
		t.mu.Unlock()
		defer t.wg.Done()
		_, _ = t.NetTransport.WriteToAddress(b, a) // UDP promises no delivery
	})
	t.delayed[timer] = struct{}{}
}

// DialTimeout implements memberlist.Transport.
func (t *transport) DialTimeout(addr string, timeout time.Duration) (net.Conn, error) {
	return t.DialAddressTimeout(memberlist.Address{Addr: addr}, timeout)
}

// DialAddressTimeout implements memberlist.NodeAwareTransport. The fault rule
// applies once per stream, because each stream carries one exchange.
func (t *transport) DialAddressTimeout(a memberlist.Address, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(t.ctx, timeout)
	defer cancel()
	if id, known := t.node(a); known {
		if err := t.fault.Wait(ctx, id); err != nil {
			return nil, err
		}
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", a.Addr)
}

// Shutdown implements memberlist.Transport.
func (t *transport) Shutdown() error {
	t.cancel()
	t.mu.Lock()
	t.closed = true
	for timer := range t.delayed {
		timer.Stop()
	}
	clear(t.delayed)
	t.mu.Unlock()
	t.wg.Wait()
	return t.NetTransport.Shutdown()
}
