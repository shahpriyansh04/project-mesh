package cluster

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Reasons to refuse a join. Their texts are shown to the user.
var (
	ErrTokenExpired    = errors.New("the join token has expired; create a new one")
	ErrTokenUsed       = errors.New("the join token was already used by another node; create a new one")
	ErrTokenUnknown    = errors.New("the join token is not valid for this cluster")
	ErrVersionMismatch = errors.New("the mesh versions do not match")
	ErrNameTaken       = errors.New("the node name is already taken")
	ErrTooManyFailures = errors.New("too many failed joins; wait a minute and try again")
	ErrNodeRemoved     = errors.New("this node ID was removed from the cluster and cannot return")
)

// wireErrors maps errors to status codes. The message always contains the text
// of the error, which tells errors with the same code apart. Specific errors
// come first.
var wireErrors = []struct {
	err  error
	code codes.Code
}{
	{ErrTokenExpired, codes.PermissionDenied},
	{ErrTokenUsed, codes.PermissionDenied},
	{ErrTokenUnknown, codes.PermissionDenied},
	{ErrNodeRemoved, codes.PermissionDenied},
	{ErrTooManyFailures, codes.ResourceExhausted},
	{ErrVersionMismatch, codes.FailedPrecondition},
	{ErrNameTaken, codes.AlreadyExists},
	{core.ErrWouldBreakMajority, codes.FailedPrecondition},
	{core.ErrNodeUnknown, codes.NotFound},
	{core.ErrInvalid, codes.InvalidArgument},
	{core.ErrConflict, codes.AlreadyExists},
	{core.ErrNoLeader, codes.Unavailable},
	{core.ErrNotLeader, codes.Unavailable},
	{core.ErrCommitUnknown, codes.Unavailable},
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	for _, w := range wireErrors {
		if errors.Is(err, w.err) {
			return status.Error(w.code, err.Error())
		}
	}
	if st, ok := status.FromError(err); ok {
		return status.Error(st.Code(), err.Error())
	}
	return status.Error(status.FromContextError(err).Code(), err.Error())
}

// remoteError restores the sentinel of an error that crossed the network.
type remoteError struct {
	message string
	kind    error
}

func (e *remoteError) Error() string { return e.message }
func (e *remoteError) Unwrap() error { return e.kind }

func fromStatus(err error) error {
	st, ok := status.FromError(err)
	if !ok || err == nil {
		return err
	}
	for _, w := range wireErrors {
		if st.Code() == w.code && strings.Contains(st.Message(), w.err.Error()) {
			return &remoteError{st.Message(), w.err}
		}
	}
	return err
}

// retryable reports whether the same request may succeed on another try or on
// another leader.
func retryable(err error) bool {
	return errors.Is(err, core.ErrNoLeader) || errors.Is(err, core.ErrNotLeader) ||
		errors.Is(err, core.ErrCommitUnknown) || status.Code(err) == codes.Unavailable
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
