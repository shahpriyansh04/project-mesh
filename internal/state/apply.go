package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// command is a mutation of the replicated state. apply validates first and
// changes d only when it returns no error. It must be deterministic and must
// tolerate being applied twice.
type command interface {
	op() string
	apply(d *data) (any, error)
}

type envelope struct {
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args"`
}

type result struct {
	Code    string          `json:"code,omitempty"`
	Message string          `json:"message,omitempty"`
	Value   json.RawMessage `json:"value,omitempty"`
}

// decoders maps an op to a function that decodes its arguments.
var decoders = map[string]func(json.RawMessage) (command, error){}

func register[C command]() {
	var zero C
	decoders[zero.op()] = func(raw json.RawMessage) (command, error) {
		var c C
		err := json.Unmarshal(raw, &c)
		return c, err
	}
}

func init() {
	register[initCluster]()
	register[upsertNode]()
	register[setDraining]()
	register[deleteNode]()
	register[registerCopies]()
	register[putCopy]()
	register[deleteCopy]()
	register[putRule]()
	register[deleteRule]()
	register[createToken]()
	register[consumeToken]()
	register[beginRecord]()
	register[completeRecord]()
	register[markUnknown]()
	register[abortRecord]()
	register[resolveRecord]()
	register[setHookPhase]()
	register[purgeCompleted]()
	register[createTask]()
	register[assignTask]()
	register[beginStep]()
	register[finishStep]()
	register[pauseOutcome]()
	register[resumeTask]()
	register[endTurn]()
	register[cancelTask]()
	register[decideStep]()
	register[purgeTasks]()
}

// errorCodes maps the sentinel errors a command may return to stable codes.
var errorCodes = []struct {
	code string
	err  error
}{
	{"invalid", core.ErrInvalid},
	{"node_unknown", core.ErrNodeUnknown},
	{"unknown_service", core.ErrUnknownService},
	{"not_found", core.ErrNotFound},
	{"conflict", core.ErrConflict},
}

// Apply implements core.StateMachine.
func (s *Store) Apply(_ uint64, cmd []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, err := s.d.applyBytes(cmd)
	if err == nil {
		s.notifyLocked()
	}
	return encodeResult(value, err)
}

func (d *data) applyBytes(raw []byte) (any, error) {
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: malformed command: %w", core.ErrInvalid, err)
	}
	decode, ok := decoders[env.Op]
	if !ok {
		return nil, fmt.Errorf("%w: unknown command %q", core.ErrInvalid, env.Op)
	}
	c, err := decode(env.Args)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed %s command: %w", core.ErrInvalid, env.Op, err)
	}
	return c.apply(d)
}

// marshal is json.Marshal without the escapes for HTML. JSON that is passed
// through, such as the input of a task, is made compact but otherwise keeps its
// bytes. Commands, results and snapshots all use this form, so that replicas
// compare and measure the same bytes.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func encodeResult(value any, err error) []byte {
	var res result
	if err != nil {
		res.Code, res.Message = "internal", err.Error()
		for _, ec := range errorCodes {
			if errors.Is(err, ec.err) {
				res.Code = ec.code
				break
			}
		}
	} else if value != nil {
		raw, mErr := marshal(value)
		if mErr != nil {
			res.Code, res.Message = "internal", mErr.Error()
		}
		res.Value = raw
	}
	out, mErr := marshal(res)
	if mErr != nil { // unreachable: result holds only strings and valid JSON
		return []byte(`{"code":"internal","message":"encode result"}`)
	}
	return out
}

type initCluster struct {
	Cluster Cluster   `json:"cluster"`
	Node    core.Node `json:"node"`
}

func (initCluster) op() string { return "init_cluster" }

func (c initCluster) apply(d *data) (any, error) {
	if d.cluster != nil {
		if d.cluster.ID == c.Cluster.ID {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: cluster is already initialized", core.ErrConflict)
	}
	d.cluster = &c.Cluster
	d.nodes[c.Node.ID] = c.Node
	return nil, nil
}

type upsertNode struct {
	Node core.Node `json:"node"`
}

func (upsertNode) op() string { return "upsert_node" }

func (c upsertNode) apply(d *data) (any, error) {
	if c.Node.ID == "" {
		return nil, fmt.Errorf("%w: node without an ID", core.ErrInvalid)
	}
	if _, gone := d.removed[c.Node.ID]; gone {
		return nil, fmt.Errorf("%w: node %s was removed", core.ErrConflict, c.Node.ID)
	}
	for _, other := range d.nodes {
		if other.ID != c.Node.ID && other.Name == c.Node.Name {
			return nil, fmt.Errorf("%w: node name %q is taken", core.ErrConflict, c.Node.Name)
		}
	}
	if old, ok := d.nodes[c.Node.ID]; ok {
		c.Node.JoinedAt, c.Node.Draining = old.JoinedAt, old.Draining
	}
	d.nodes[c.Node.ID] = c.Node
	return nil, nil
}

type setDraining struct {
	NodeID   core.NodeID `json:"node_id"`
	Draining bool        `json:"draining"`
}

func (setDraining) op() string { return "set_draining" }

func (c setDraining) apply(d *data) (any, error) {
	n, ok := d.nodes[c.NodeID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", core.ErrNodeUnknown, c.NodeID)
	}
	n.Draining = c.Draining
	d.nodes[c.NodeID] = n
	return nil, nil
}

type deleteNode struct {
	NodeID core.NodeID `json:"node_id"`
	Now    time.Time   `json:"now"`
}

func (deleteNode) op() string { return "delete_node" }

func (c deleteNode) apply(d *data) (any, error) {
	if _, gone := d.removed[c.NodeID]; gone {
		return nil, nil
	}
	if _, ok := d.nodes[c.NodeID]; !ok {
		return nil, fmt.Errorf("%w: %s", core.ErrNodeUnknown, c.NodeID)
	}
	delete(d.nodes, c.NodeID)
	d.removed[c.NodeID] = struct{}{}
	for id, copied := range d.copies {
		if copied.NodeID == c.NodeID {
			delete(d.copies, id)
		}
	}
	// The node can no longer report how its running requests ended.
	for key := range d.open {
		r := *d.records[key]
		if r.State == core.RecordInProgress && r.OwnerNode == c.NodeID {
			d.putRecord(asUnknown(r, "the node handling the request was removed", c.Now))
		}
	}
	return nil, nil
}

type registerCopies struct {
	NodeID core.NodeID        `json:"node_id"`
	Copies []core.ServiceCopy `json:"copies"`
}

func (registerCopies) op() string { return "register_copies" }

func (c registerCopies) apply(d *data) (any, error) {
	for _, sc := range c.Copies {
		if err := d.checkCopy(sc); err != nil {
			return nil, err
		}
		if sc.NodeID != c.NodeID {
			return nil, fmt.Errorf("%w: copy %s belongs to another node", core.ErrInvalid, sc.ID)
		}
	}
	for id, sc := range d.copies {
		if sc.NodeID == c.NodeID {
			delete(d.copies, id)
		}
	}
	for _, sc := range c.Copies {
		d.copies[sc.ID] = sc
	}
	return nil, nil
}

func (d *data) checkCopy(sc core.ServiceCopy) error {
	if err := sc.Validate(); err != nil {
		return err
	}
	if sc.ID != core.NewCopyID(sc.NodeID, sc.Service, sc.Address, sc.Port) {
		return fmt.Errorf("%w: copy ID %q does not match its fields", core.ErrInvalid, sc.ID)
	}
	if _, ok := d.nodes[sc.NodeID]; !ok {
		return fmt.Errorf("%w: %s", core.ErrNodeUnknown, sc.NodeID)
	}
	return nil
}

type putCopy struct {
	Copy core.ServiceCopy `json:"copy"`
}

func (putCopy) op() string { return "put_copy" }

func (c putCopy) apply(d *data) (any, error) {
	if err := d.checkCopy(c.Copy); err != nil {
		return nil, err
	}
	d.copies[c.Copy.ID] = c.Copy
	return nil, nil
}

type deleteCopy struct {
	ID core.CopyID `json:"id"`
}

func (deleteCopy) op() string { return "delete_copy" }

func (c deleteCopy) apply(d *data) (any, error) {
	delete(d.copies, c.ID)
	return nil, nil
}

type putRule struct {
	Rule core.Rule `json:"rule"`
}

func (putRule) op() string { return "put_rule" }

func (c putRule) apply(d *data) (any, error) {
	if err := c.Rule.Validate(); err != nil {
		return nil, err
	}
	d.rules[c.Rule.ID()] = c.Rule
	return nil, nil
}

type deleteRule struct {
	ID string `json:"id"`
}

func (deleteRule) op() string { return "delete_rule" }

func (c deleteRule) apply(d *data) (any, error) {
	delete(d.rules, c.ID)
	return nil, nil
}

type createToken struct {
	Hash      string    `json:"hash"`
	ExpiresAt time.Time `json:"expires_at"`
	Now       time.Time `json:"now"`
}

func (createToken) op() string { return "create_token" }

func (c createToken) apply(d *data) (any, error) {
	for hash, t := range d.tokens {
		if t.ExpiresAt.Before(c.Now) {
			delete(d.tokens, hash)
		}
	}
	if _, ok := d.tokens[c.Hash]; !ok {
		d.tokens[c.Hash] = Token{Hash: c.Hash, ExpiresAt: c.ExpiresAt}
	}
	return nil, nil
}

type consumeToken struct {
	Hash    string      `json:"hash"`
	NodeID  core.NodeID `json:"node_id"`
	KeyHash string      `json:"key_hash"`
	Now     time.Time   `json:"now"`
}

func (consumeToken) op() string { return "consume_token" }

func (c consumeToken) apply(d *data) (any, error) {
	t, ok := d.tokens[c.Hash]
	switch {
	case !ok:
		return TokenUnknown, nil
	case t.UsedBy == c.NodeID && t.KeyHash == c.KeyHash && t.UsedBy != "":
		return TokenAccepted, nil // the same node repeats an interrupted join
	case t.UsedBy != "":
		return TokenUsed, nil
	case !c.Now.Before(t.ExpiresAt):
		return TokenExpired, nil
	}
	t.UsedBy, t.KeyHash = c.NodeID, c.KeyHash
	d.tokens[c.Hash] = t
	return TokenAccepted, nil
}

// TokenVerdict is the result of presenting a join token.
type TokenVerdict string

// Token verdicts.
const (
	TokenAccepted TokenVerdict = "accepted"
	TokenUnknown  TokenVerdict = "unknown"
	TokenUsed     TokenVerdict = "used"
	TokenExpired  TokenVerdict = "expired"
)

func (t TokenVerdict) valid() bool {
	return slices.Contains([]TokenVerdict{TokenAccepted, TokenUnknown, TokenUsed, TokenExpired}, t)
}
