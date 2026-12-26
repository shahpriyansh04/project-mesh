package rpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

// ErrUnreachable means no connection to a node could be made.
var ErrUnreachable = errors.New("node is not reachable")

// DialJoin connects to a member at addr without a client certificate. It
// returns only after the member has proven that it belongs to the cluster that
// issued the token, so the caller may then send the token. The error wraps
// identity.ErrWrongCA or ErrUnreachable. The caller closes the connection.
func DialJoin(ctx context.Context, addr string, token identity.Token) (*grpc.ClientConn, error) {
	var mu sync.Mutex
	var cause error
	record := func(err error) error {
		mu.Lock()
		defer mu.Unlock()
		cause = err
		return err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		// The CA is unknown until the server presents it. verifyPinned does
		// the whole verification, starting from the hash in the token.
		InsecureSkipVerify: true, //nolint:gosec // replaced by VerifyConnection
		VerifyConnection:   func(cs tls.ConnectionState) error { return record(verifyPinned(cs, token)) },
	}
	conn, err := grpc.NewClient("passthrough:///"+addr, append(dialOptions(cfg),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			return c, record(err)
		}))...)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", addr, err)
	}
	conn.Connect()
	for {
		switch s := conn.GetState(); s {
		case connectivity.Ready:
			return conn, nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			_ = conn.Close() // the connection has failed already
			mu.Lock()
			defer mu.Unlock()
			return nil, joinDialError(addr, cause)
		default:
			if !conn.WaitForStateChange(ctx, s) {
				_ = conn.Close() // giving up on it
				return nil, joinDialError(addr, ctx.Err())
			}
		}
	}
}

func joinDialError(addr string, cause error) error {
	switch {
	case cause == nil:
		return fmt.Errorf("%w: %s does not answer like a mesh node", ErrUnreachable, addr)
	case errors.Is(cause, identity.ErrWrongCA):
		return fmt.Errorf("connect to %s: %w", addr, cause)
	default:
		return fmt.Errorf("%w: %s: %w", ErrUnreachable, addr, cause)
	}
}

func verifyPinned(cs tls.ConnectionState, token identity.Token) error {
	certs := cs.PeerCertificates
	ca := certs[len(certs)-1] // the server sends its chain up to the CA
	if err := token.CheckCA(ca.Raw); err != nil {
		return err
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := certs[0].Verify(x509.VerifyOptions{Roots: roots}); err != nil {
		return fmt.Errorf("%w: %w", identity.ErrWrongCA, err)
	}
	return nil
}
