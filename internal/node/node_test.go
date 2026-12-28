package node

import (
	"fmt"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
)

func TestSomePeersIsLimitedAndLeavesNobodyOut(t *testing.T) {
	const all, limit = 20, 3
	seen := map[core.NodeID]bool{}
	for range 1000 {
		var peers []identity.Peer
		for i := range all {
			peers = append(peers, identity.Peer{ID: core.NodeID(fmt.Sprint(i))})
		}
		got := somePeers(peers, limit)
		if len(got) != limit {
			t.Fatalf("got %d peers, want %d", len(got), limit)
		}
		for _, p := range got {
			seen[p.ID] = true
		}
	}
	if len(seen) != all {
		t.Errorf("only %d of %d peers were ever chosen", len(seen), all)
	}
	if got := somePeers([]identity.Peer{{ID: "a"}}, limit); len(got) != 1 {
		t.Errorf("got %d of 1 peer", len(got))
	}
}
