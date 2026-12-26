package membership

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/hashicorp/memberlist"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

type kind string

const (
	kindHealth  kind = "health"  // a copy's health changed; sent by its node
	kindSuspect kind = "suspect" // a probe of Node failed
	kindRefute  kind = "refute"  // Node answers after all
)

// message is one broadcast. It concerns one process (Session) of one node.
type message struct {
	Kind kind `json:"k"`
	// Node is left out on the wire if Copy implies it.
	Node    core.NodeID `json:"n,omitempty"`
	Session string      `json:"s"`
	// Seq orders health changes. In suspect and refute messages it is the
	// suspicion round: a refutation ends all rounds below its own.
	Seq     uint64      `json:"q"`
	Copy    core.CopyID `json:"c,omitempty"`
	Healthy bool        `json:"h,omitempty"`
}

// fullState is exchanged by push/pull. It repairs lost broadcasts.
type fullState struct {
	Health  []healthState  `json:"health"`
	Members []suspectState `json:"members"`
}

type healthState struct {
	Node    core.NodeID `json:"n"`
	Session string      `json:"s"`
	Copies  []copyState `json:"c"`
}

type copyState struct {
	ID      core.CopyID `json:"c"`
	Seq     uint64      `json:"q"`
	Healthy bool        `json:"h"`
}

type suspectState struct {
	Node      core.NodeID `json:"n"`
	Session   string      `json:"s"`
	Round     uint64      `json:"r"`
	Suspected bool        `json:"x"`
}

// broadcast implements memberlist.NamedBroadcast. A message replaces a queued
// older one about the same subject.
type broadcast struct {
	name string
	raw  []byte
}

var _ memberlist.NamedBroadcast = broadcast{}

func newBroadcast(m message) (broadcast, error) {
	name := string(m.Node) + " liveness"
	if m.Kind == kindHealth {
		name = string(m.Copy)
		m.Node = ""
	}
	raw, err := json.Marshal(m)
	return broadcast{name, raw}, err
}

func decodeMessage(raw []byte) (message, error) {
	var m message
	if err := json.Unmarshal(raw, &m); err != nil {
		return message{}, fmt.Errorf("decode gossip message: %w", err)
	}
	if m.Kind == kindHealth {
		m.Node = owner(m.Copy)
	}
	return m, nil
}

// valid reports whether m may be applied. Everything that comes from the
// network passes through here.
func (m message) valid() bool {
	return validID(string(m.Node)) && validID(m.Session) && m.Seq <= maxSeq && len(m.Copy) <= maxCopyLength &&
		(m.Kind != kindHealth || owner(m.Copy) == m.Node)
}

func validID(s string) bool { return s != "" && len(s) <= maxIDLength && !strings.Contains(s, "/") }

func (b broadcast) Name() string    { return b.name }
func (b broadcast) Message() []byte { return b.raw }
func (b broadcast) Finished()       {}

// Invalidates is required by the interface; the queue compares names instead.
func (b broadcast) Invalidates(other memberlist.Broadcast) bool {
	o, ok := other.(broadcast)
	return ok && o.name == b.name
}
