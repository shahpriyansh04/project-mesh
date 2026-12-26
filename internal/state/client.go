package state

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Proposer is the part of core.Consensus that Client needs.
type Proposer interface {
	Propose(ctx context.Context, cmd []byte) ([]byte, error)
}

// Client proposes typed commands. Besides the errors of core.Consensus.Propose
// its methods return core.ErrInvalid, ErrNotFound, ErrNodeUnknown or
// ErrConflict when the committed command was refused.
type Client struct {
	proposer Proposer
	now      func() time.Time
}

// NewClient returns a client that stamps commands with now (time.Now in production).
func NewClient(p Proposer, now func() time.Time) *Client {
	return &Client{proposer: p, now: func() time.Time { return now().UTC() }}
}

func (c *Client) do(ctx context.Context, cmd command, out any) error {
	args, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("encode %s: %w", cmd.op(), err)
	}
	raw, err := json.Marshal(envelope{Op: cmd.op(), Args: args})
	if err != nil {
		return fmt.Errorf("encode %s: %w", cmd.op(), err)
	}
	reply, err := c.proposer.Propose(ctx, raw)
	if err != nil {
		return fmt.Errorf("propose %s: %w", cmd.op(), err)
	}
	var res result
	if err := json.Unmarshal(reply, &res); err != nil {
		return fmt.Errorf("decode %s result: %w", cmd.op(), err)
	}
	if res.Code != "" {
		for _, ec := range errorCodes {
			if ec.code == res.Code {
				return &commandError{message: res.Message, kind: ec.err}
			}
		}
		return fmt.Errorf("%s: %s", cmd.op(), res.Message)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(res.Value, out); err != nil {
		return fmt.Errorf("decode %s result: %w", cmd.op(), err)
	}
	return nil
}

// commandError restores the sentinel of an error that crossed the network.
type commandError struct {
	message string
	kind    error
}

func (e *commandError) Error() string { return e.message }
func (e *commandError) Unwrap() error { return e.kind }

// InitCluster records the cluster identity and its first node.
func (c *Client) InitCluster(ctx context.Context, cl Cluster, first core.Node) error {
	return c.do(ctx, initCluster{cl, first}, nil)
}

// UpsertNode registers a node or updates its addresses and version. The
// original join time and draining flag are kept.
func (c *Client) UpsertNode(ctx context.Context, n core.Node) error {
	return c.do(ctx, upsertNode{n}, nil)
}

// SetDraining starts or cancels draining.
func (c *Client) SetDraining(ctx context.Context, id core.NodeID, draining bool) error {
	return c.do(ctx, setDraining{id, draining}, nil)
}

// DeleteNode unregisters a node with its copies and bars its ID for good.
func (c *Client) DeleteNode(ctx context.Context, id core.NodeID) error {
	return c.do(ctx, deleteNode{id, c.now()}, nil)
}

// RegisterCopies replaces all copies that belong to a node.
func (c *Client) RegisterCopies(ctx context.Context, id core.NodeID, copies []core.ServiceCopy) error {
	return c.do(ctx, registerCopies{id, copies}, nil)
}

// PutCopy adds or updates one copy.
func (c *Client) PutCopy(ctx context.Context, sc core.ServiceCopy) error {
	return c.do(ctx, putCopy{sc}, nil)
}

// DeleteCopy removes one copy. Removing an absent copy succeeds.
func (c *Client) DeleteCopy(ctx context.Context, id core.CopyID) error {
	return c.do(ctx, deleteCopy{id}, nil)
}

// PutRule adds or replaces the rule with the same method and path.
func (c *Client) PutRule(ctx context.Context, r core.Rule) error {
	return c.do(ctx, putRule{r}, nil)
}

// DeleteRule removes the rule with the given core.Rule.ID.
func (c *Client) DeleteRule(ctx context.Context, id string) error {
	return c.do(ctx, deleteRule{id}, nil)
}

// ReplaceRules replaces the whole rule set.
func (c *Client) ReplaceRules(ctx context.Context, rules []core.Rule) error {
	return c.do(ctx, replaceRules{rules}, nil)
}

// CreateToken stores the hash of a new join token.
func (c *Client) CreateToken(ctx context.Context, hash string, expiresAt time.Time) error {
	return c.do(ctx, createToken{hash, expiresAt.UTC(), c.now()}, nil)
}

// ConsumeToken uses up a token for node. The same node and key may repeat it.
func (c *Client) ConsumeToken(ctx context.Context, hash string, id core.NodeID, keyHash string) (TokenVerdict, error) {
	var v TokenVerdict
	if err := c.do(ctx, consumeToken{hash, id, keyHash, c.now()}, &v); err != nil {
		return "", err
	}
	if !v.valid() {
		return "", fmt.Errorf("unexpected token verdict %q", v)
	}
	return v, nil
}

// BeginParams describes a new attempt.
type BeginParams struct {
	Key          core.RecordKey
	Fingerprint  string
	AttemptID    string // unique per attempt, never reused
	OwnerNode    core.NodeID
	OwnerSession string
}

// Begin claims the key. Only BeginAcquired permits executing the request.
func (c *Client) Begin(ctx context.Context, p BeginParams) (BeginResult, error) {
	var res BeginResult
	err := c.do(ctx, beginRecord{p.Key, p.Fingerprint, p.AttemptID, p.OwnerNode, p.OwnerSession, c.now()}, &res)
	return res, err
}

// Complete saves the response of an attempt.
func (c *Client) Complete(ctx context.Context, key core.RecordKey, attemptID string, resp core.SavedResponse) error {
	return c.do(ctx, completeRecord{key, attemptID, resp, c.now()}, nil)
}

// MarkUnknown records that an attempt ended without a known outcome. It has no
// effect on a record that is already completed or unknown.
func (c *Client) MarkUnknown(ctx context.Context, key core.RecordKey, attemptID, reason string) error {
	return c.do(ctx, markUnknown{key, attemptID, reason, c.now()}, nil)
}

// Abort forgets an attempt that certainly never reached the service.
func (c *Client) Abort(ctx context.Context, key core.RecordKey, attemptID string) error {
	return c.do(ctx, abortRecord{key, attemptID}, nil)
}

// ResolveCompleted settles an unknown record with its response.
func (c *Client) ResolveCompleted(ctx context.Context, key core.RecordKey, attemptID string, resp core.SavedResponse) error {
	return c.do(ctx, resolveRecord{key, attemptID, &resp, c.now()}, nil)
}

// ResolveNotDone allows one retry of an unknown record.
func (c *Client) ResolveNotDone(ctx context.Context, key core.RecordKey, attemptID string) error {
	return c.do(ctx, resolveRecord{key, attemptID, nil, c.now()}, nil)
}

// SetHookPhase advances the hook work of an unknown record.
func (c *Client) SetHookPhase(ctx context.Context, key core.RecordKey, attemptID string, phase core.HookPhase) error {
	return c.do(ctx, setHookPhase{key, attemptID, phase, c.now()}, nil)
}

// PurgeCompleted drops completed records last updated before the cutoff.
func (c *Client) PurgeCompleted(ctx context.Context, before time.Time) (int, error) {
	var n int
	err := c.do(ctx, purgeCompleted{before.UTC()}, &n)
	return n, err
}
