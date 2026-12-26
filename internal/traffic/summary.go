package traffic

import (
	"cmp"
	"slices"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

// Summary is the traffic of the whole mesh, as GET /api/v1/traffic returns it.
// The counts of nodes that did not report are left out everywhere.
type Summary struct {
	WindowSeconds int            `json:"window_seconds"`
	Nodes         []NodeCoverage `json:"nodes"`
	Ingress       EntryCounts    `json:"ingress"`
	Entries       []Entry        `json:"entries"`
	Copies        []Copy         `json:"copies"`
	Links         []Link         `json:"links"`
}

// NodeCoverage says whether and for how long the counts of a node are included.
type NodeCoverage struct {
	NodeID         core.NodeID `json:"node_id"`
	Reported       bool        `json:"reported"`
	CoveredSeconds int         `json:"covered_seconds"`
	LastReport     *time.Time  `json:"last_report"` // null if it never answered this node
}

// Rate is a number of requests, in total and per second.
type Rate struct {
	Requests  uint64  `json:"requests"`
	PerSecond float64 `json:"per_second"`
	Failed    uint64  `json:"failed"`
}

// Latency holds estimates that are null without requests.
type Latency struct {
	P50 *float64 `json:"p50_ms"`
	P95 *float64 `json:"p95_ms"`
}

// EntryCounts describes requests from clients.
type EntryCounts struct {
	Rate
	Replayed uint64 `json:"replayed"`
	Latency
}

// Entry describes the requests that entered through one node.
type Entry struct {
	NodeID core.NodeID `json:"node_id"`
	EntryCounts
}

// Copy describes the requests sent to a copy by all nodes.
type Copy struct {
	CopyID  core.CopyID `json:"copy_id"`
	Service string      `json:"service"`
	NodeID  core.NodeID `json:"node_id"`
	Rate
	Share *float64 `json:"share"` // of the requests to the service, or null if there were none
	Latency
}

// Link describes the requests that one node sent to the copies on another.
type Link struct {
	From core.NodeID `json:"from"`
	To   core.NodeID `json:"to"`
	Rate
}

// counts is what one or more nodes have counted for the same thing.
type counts struct {
	requests, failed uint64
	latency          [latencyBuckets]uint64
}

func (r *Rate) add(c counts, seconds int) {
	if c.requests == 0 {
		return // also when seconds is 0
	}
	r.Requests += c.requests
	r.Failed += c.failed
	r.PerSecond += float64(c.requests) / float64(seconds)
}

func addLatency(sum *[latencyBuckets]uint64, c counts) {
	for i, n := range c.latency {
		sum[i] += n
	}
}

func newLatency(buckets *[latencyBuckets]uint64) Latency {
	return Latency{P50: quantileMS(buckets, 0.50), P95: quantileMS(buckets, 0.95)}
}

// summarize merges the reports, one per node or nil if it did not report.
func summarize(window int, nodes []core.Node, copies []core.ServiceCopy, reports []*report) Summary {
	out := Summary{
		WindowSeconds: window, Nodes: make([]NodeCoverage, 0, len(nodes)),
		Entries: []Entry{}, Copies: make([]Copy, 0, len(copies)), Links: []Link{},
	}
	var latency [latencyBuckets]uint64
	for i, n := range nodes {
		r := reports[i]
		if r == nil {
			out.Nodes = append(out.Nodes, NodeCoverage{NodeID: n.ID})
			continue
		}
		out.Nodes = append(out.Nodes, NodeCoverage{NodeID: n.ID, Reported: true, CoveredSeconds: r.covered})
		entry := Entry{NodeID: n.ID, EntryCounts: EntryCounts{Replayed: r.replayed, Latency: newLatency(&r.ingress.latency)}}
		entry.add(r.ingress, r.covered)
		out.Entries = append(out.Entries, entry)
		out.Ingress.add(r.ingress, r.covered)
		out.Ingress.Replayed += r.replayed
		addLatency(&latency, r.ingress)
	}
	out.Ingress.Latency = newLatency(&latency)
	out.addCopies(nodes, copies, reports)
	return out
}

// addCopies fills in what was sent to the registered copies. Others are
// ignored: they were removed, or a peer made them up.
func (s *Summary) addCopies(nodes []core.Node, copies []core.ServiceCopy, reports []*report) {
	type pair struct{ from, to core.NodeID }
	links := map[pair]*Rate{}
	perService := map[string]uint64{}
	for _, c := range copies {
		view := Copy{CopyID: c.ID, Service: c.Service, NodeID: c.NodeID}
		var latency [latencyBuckets]uint64
		for i, r := range reports {
			if r == nil || r.copies[c.ID].requests == 0 {
				continue
			}
			sent := r.copies[c.ID]
			view.add(sent, r.covered)
			addLatency(&latency, sent)
			link := pair{nodes[i].ID, c.NodeID}
			if links[link] == nil {
				links[link] = &Rate{}
			}
			links[link].add(sent, r.covered)
		}
		view.Latency = newLatency(&latency)
		perService[c.Service] += view.Requests
		s.Copies = append(s.Copies, view)
	}
	for i := range s.Copies {
		c := &s.Copies[i]
		if total := perService[c.Service]; total > 0 {
			share := float64(c.Requests) / float64(total)
			c.Share = &share
		}
	}
	for link, rate := range links {
		s.Links = append(s.Links, Link{From: link.from, To: link.to, Rate: *rate})
	}
	slices.SortFunc(s.Links, func(a, b Link) int {
		return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})
}
