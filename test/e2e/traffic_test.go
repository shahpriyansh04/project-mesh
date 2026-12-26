//go:build e2e

package e2e

import (
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/traffic"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

// tally is a number of requests and how many of them failed.
type tally struct{ requests, failed uint64 }

// trafficCounts are the exact numbers in a summary.
type trafficCounts struct {
	all      tally
	replayed uint64
	entries  map[core.NodeID]tally
	copies   map[core.NodeID]tally  // each node has one copy at most
	senders  map[core.NodeID]uint64 // what each node sent to copies
	links    int
}

func newTrafficCounts() trafficCounts {
	return trafficCounts{entries: map[core.NodeID]tally{}, copies: map[core.NodeID]tally{}, senders: map[core.NodeID]uint64{}}
}

func countsOf(s traffic.Summary) trafficCounts {
	c := newTrafficCounts()
	c.all, c.replayed, c.links = tally{s.Ingress.Requests, s.Ingress.Failed}, s.Ingress.Replayed, len(s.Links)
	for _, e := range s.Entries {
		c.entries[e.NodeID] = tally{e.Requests, e.Failed}
	}
	for _, e := range s.Copies {
		c.copies[e.NodeID] = tally{e.Requests, e.Failed}
	}
	for _, e := range s.Links {
		c.senders[e.From] += e.Requests
	}
	return c
}

// sendMany sends count requests through n and returns what the clients saw.
func sendMany(t *testing.T, n *harness.Node, count int) tally {
	t.Helper()
	const workers = 10
	var failed atomic.Uint64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range count / workers {
				resp, err := n.Try(t.Context(), unkeyed("POST", "load"))
				if err != nil || resp.MeshError() != "" {
					t.Errorf("through %s: %s, %v", n.Name, resp, err)
				}
				if resp.Status >= 500 {
					failed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	return tally{uint64(count), failed.Load()}
}

// F7: every node can show exact request counts of the whole mesh, far beyond
// what the sampled feed shows, and leaves out the counts of a node that is gone.
func TestF7Traffic(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.payments[2].SetBehavior(harness.Behavior{Status: 500})

	sent := []int{300, 150, 60}
	if sent[0] <= 2*events.DefaultOptions().PerSecond {
		t.Fatal("the test must exceed the sampling rate")
	}
	want := newTrafficCounts()
	for i, n := range m.Nodes {
		entry := sendMany(t, n, sent[i])
		want.senders[n.ID] = entry.requests
		if i == 0 { // a repeat is a request, but the service does not run again
			for _, replay := range []bool{false, true} {
				resp := n.Send(t, charge("repeated"))
				if resp.Replayed() != replay {
					t.Fatalf("got %s, want replay = %t", resp, replay)
				}
				entry.requests++
				if resp.Status >= 500 {
					entry.failed++
				}
			}
			want.senders[n.ID]++
			want.replayed = 1
		}
		want.entries[n.ID] = entry
		want.all.requests += entry.requests
		want.all.failed += entry.failed
	}
	for i, n := range m.Nodes {
		want.copies[n.ID] = tally{requests: uint64(m.payments[i].Arrivals())}
	}
	arrived := uint64(m.payments[2].Arrivals())
	want.copies[m.Nodes[2].ID] = tally{arrived, arrived}
	want.links = 9 // every node sends to every node, itself included

	for _, observer := range m.Nodes[1:] {
		harness.Eventually(t, harness.Patience, observer.Name+" shows the exact counts", func() error {
			s, err := observer.API.Traffic(t.Context(), 60)
			if err != nil {
				return err
			}
			for _, n := range s.Nodes {
				if !n.Reported || n.LastReport == nil || n.CoveredSeconds == 0 {
					return fmt.Errorf("%s has not reported", n.NodeID)
				}
			}
			if got := countsOf(s); !reflect.DeepEqual(got, want) {
				return fmt.Errorf("got %+v, want %+v", got, want)
			}
			return nil
		})
	}

	dead, observer := m.Nodes[0], m.Nodes[1]
	must(t, dead.Kill())
	waitDead(t, m.Others(dead), dead)
	m.WaitRoutable(t, "payments", 2)
	sendMany(t, m.Nodes[2], 100)
	harness.Eventually(t, harness.Patience, "the others still count", func() error {
		s, err := observer.API.Traffic(t.Context(), 10)
		if err != nil {
			return err
		}
		for _, n := range s.Nodes {
			if n.Reported != (n.NodeID != dead.ID) || n.LastReport == nil {
				return fmt.Errorf("node %s: reported %t, last report %v", n.NodeID, n.Reported, n.LastReport)
			}
		}
		got := countsOf(s)
		if _, ok := got.entries[dead.ID]; ok || len(got.entries) != 2 {
			return fmt.Errorf("entries = %v", got.entries)
		}
		if _, ok := got.senders[dead.ID]; ok {
			return fmt.Errorf("the dead node still sends: %v", got.senders)
		}
		if n := got.entries[m.Nodes[2].ID].requests; n < 100 {
			return fmt.Errorf("%d of 100 new requests are counted", n)
		}
		return nil
	})
}
