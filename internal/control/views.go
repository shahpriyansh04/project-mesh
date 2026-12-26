package control

import (
	"cmp"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

type statusView struct {
	NodeID        core.NodeID   `json:"node_id"`
	Name          string        `json:"name"`
	Version       string        `json:"version"`
	ClusterID     string        `json:"cluster_id"`
	Role          core.RaftRole `json:"role"`
	Term          uint64        `json:"term"`
	LeaderID      core.NodeID   `json:"leader_id"`
	HasLeader     bool          `json:"has_leader"`
	CommitIndex   uint64        `json:"commit_index"`
	AppliedIndex  uint64        `json:"applied_index"`
	LastIndex     uint64        `json:"last_index"`
	SnapshotIndex uint64        `json:"snapshot_index"`
	Voters        int           `json:"voters"`
	TargetVoters  int           `json:"target_voters"`
	EventsDropped uint64        `json:"events_dropped"`
	FaultsEnabled bool          `json:"faults_enabled"`
}

func (s *Server) statusView() statusView {
	raft := s.opts.Consensus.Status()
	cluster, _ := s.opts.Store.Cluster() // empty before the first join completes
	v := statusView{
		NodeID: s.opts.NodeID, Name: s.opts.NodeName, Version: s.opts.Version, ClusterID: cluster.ID,
		Role: raft.Role, Term: raft.Term, LeaderID: raft.LeaderID, HasLeader: raft.LeaderID != "",
		CommitIndex: raft.CommitIndex, AppliedIndex: raft.AppliedIndex,
		LastIndex: raft.LastIndex, SnapshotIndex: raft.SnapshotIdx,
		TargetVoters: s.opts.TargetVoters, EventsDropped: s.opts.Events.Dropped(),
		FaultsEnabled: s.opts.Faults != nil,
	}
	for _, server := range raft.Servers {
		if server.Voter {
			v.Voters++
		}
	}
	return v
}

type nodeView struct {
	core.Node
	Liveness core.Liveness `json:"liveness"`
	Since    *time.Time    `json:"since"` // null for a node gossip has never seen
	RaftRole string        `json:"raft_role"`
	Self     bool          `json:"self"`
}

func (s *Server) nodeViews() []nodeView {
	raft := s.opts.Consensus.Status()
	roles := make(map[core.NodeID]string, len(raft.Servers))
	for _, server := range raft.Servers {
		roles[server.ID] = "nonvoter"
		if server.Voter {
			roles[server.ID] = "voter"
		}
	}
	if raft.LeaderID != "" {
		roles[raft.LeaderID] = "leader"
	}
	since := map[core.NodeID]time.Time{}
	for _, m := range s.opts.Membership.Members() {
		since[m.ID] = m.Since.UTC()
	}
	nodes := s.opts.Store.Nodes()
	views := make([]nodeView, 0, len(nodes))
	for _, n := range nodes {
		v := nodeView{
			Node: n, Liveness: s.opts.Membership.Liveness(n.ID),
			RaftRole: cmp.Or(roles[n.ID], "none"), Self: n.ID == s.opts.NodeID,
		}
		if t, ok := since[n.ID]; ok && !t.IsZero() {
			v.Since = &t
		}
		views = append(views, v)
	}
	slices.SortStableFunc(views, func(a, b nodeView) int { return cmp.Compare(a.Name, b.Name) })
	return views
}

type copyView struct {
	core.ServiceCopy
	NodeName string `json:"node_name"`
	Healthy  bool   `json:"healthy"`
	Routable bool   `json:"routable"`
}

type serviceView struct {
	Name   string     `json:"name"`
	Copies []copyView `json:"copies"`
}

func (s *Server) serviceViews() []serviceView {
	nodes := map[core.NodeID]core.Node{}
	for _, n := range s.opts.Store.Nodes() {
		nodes[n.ID] = n
	}
	byName := map[string][]core.ServiceCopy{}
	for _, c := range s.opts.Store.Copies() {
		byName[c.Service] = append(byName[c.Service], c)
	}
	views := make([]serviceView, 0, len(byName))
	for name, copies := range byName {
		views = append(views, serviceView{name, s.copyViews(copies, nodes)})
	}
	slices.SortFunc(views, func(a, b serviceView) int { return cmp.Compare(a.Name, b.Name) })
	return views
}

// copyViews describes all copies of one service. Whether a copy on a suspected
// node is routable depends on the others: it is used only if no better is left.
func (s *Server) copyViews(copies []core.ServiceCopy, nodes map[core.NodeID]core.Node) []copyView {
	views := make([]copyView, 0, len(copies))
	var suspected []int
	preferred := false
	for i, c := range copies {
		n := nodes[c.NodeID]
		v := copyView{ServiceCopy: c, NodeName: n.Name, Healthy: s.opts.Membership.Healthy(c.ID)}
		if v.Healthy && !n.Draining {
			switch s.opts.Membership.Liveness(c.NodeID) {
			case core.Alive:
				v.Routable, preferred = true, true
			case core.Suspected:
				suspected = append(suspected, i)
			case core.Dead:
			}
		}
		views = append(views, v)
	}
	for _, i := range suspected {
		views[i].Routable = !preferred
	}
	return views
}

type recordView struct {
	Service      string           `json:"service"`
	Method       string           `json:"method"`
	Path         string           `json:"path"`
	Key          string           `json:"key"`
	State        core.RecordState `json:"state"`
	AttemptID    string           `json:"attempt_id"`
	OwnerNode    core.NodeID      `json:"owner_node"`
	Reason       string           `json:"reason"`
	HookPhase    core.HookPhase   `json:"hook_phase"`
	RetryAllowed bool             `json:"retry_allowed"`
	CreatedAt    time.Time        `json:"created_at"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

// maxOpenRecords limits one answer. Unknown records come first, because only
// they need an operator.
const maxOpenRecords = 1000

func recordViews(records []core.Record) []recordView {
	slices.SortStableFunc(records, func(a, b core.Record) int {
		return cmp.Compare(recordRank(a), recordRank(b))
	})
	records = records[:min(len(records), maxOpenRecords)]
	views := make([]recordView, 0, len(records))
	for _, r := range records {
		views = append(views, recordView{
			Service: r.Key.Service, Method: r.Key.Method, Path: r.Key.Path, Key: maskKey(r.Key.Key),
			State: r.State, AttemptID: r.AttemptID, OwnerNode: r.OwnerNode, Reason: r.Reason,
			HookPhase: r.HookPhase, RetryAllowed: r.RetryAllowed, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
		})
	}
	return views
}

func recordRank(r core.Record) int {
	switch {
	case r.State == core.RecordUnknown && !r.RetryAllowed:
		return 0
	case r.State == core.RecordUnknown:
		return 1
	}
	return 2
}

// maskKey shows the first 4 characters, but never more than half of a key.
func maskKey(key string) string {
	runes := []rune(key)
	return string(runes[:min(4, len(runes)/2)]) + "…"
}
