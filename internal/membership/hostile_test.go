package membership

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/fault"
)

var badMessages = []string{
	`{"k":"health","s":"","q":1,"c":"ghost/x/1:1"}`, // crashed a node
	`{"k":"health","s":"s","q":1,"c":"ghost/x/1:1","h":true}`,
	`{"k":"health","s":"","q":1,"c":"b/x/1:1","h":true}`,
	`{"k":"health","s":"b1","q":18446744073709551615,"c":"b/x/1:1","h":true}`,
	`{"k":"health","s":"b1","q":1,"c":""}`,
	`{"k":"health","s":"b1","q":1,"c":"/x/1:1"}`,
	`{"k":"suspect","n":"","s":"","q":1}`,
	`{"k":"suspect","n":"ghost","s":"","q":1}`,
	`{"k":"suspect","n":"a","s":"a1","q":18446744073709551615}`,
	`{"k":"refute","n":"b","s":"","q":1}`,
	`{"k":"","n":"b","s":"b1"}`, `{}`, `null`, `[]`, `{"q":-1}`, ``, "\x00",
}

// offline returns node a, which knows b and is driven by calls to its delegate.
func offline() (*Gossip, *delegate) {
	g, err := New(Options{
		ID: "a", Name: "a", Session: "a1", Key: make([]byte, 32), Config: config.Default().Gossip,
		Removed: func(core.NodeID) bool { return false }, Resolve: func(string) (core.NodeID, bool) { return "", false },
		Seeds: func() []string { return nil }, Fault: fault.NewSwitch(), Events: events.NewBus(events.DefaultOptions()),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		panic(err)
	}
	g.transport = &transport{advertiseIP: net.IPv4(127, 0, 0, 1), advertisePort: 1}
	d := &delegate{g}
	hear(d, "b", `{"s":"b1","n":"b"}`)
	return g, d
}

// hear does what memberlist does with an alive message.
func hear(d *delegate, id, metadata string) {
	n := &memberlist.Node{Name: id, Addr: net.IPv4(127, 0, 0, 1), Port: 2, Meta: []byte(metadata)}
	if d.NotifyAlive(n) == nil {
		d.NotifyJoin(n)
		d.NotifyPingComplete(n, time.Millisecond, nil)
	}
}

func TestHostileMessagesOverTheWire(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("a", "a1", "127.0.0.1:0"), c.start("b", "b1", "127.0.0.1:0")
	eventually(t, 10*time.Second, "both alive", func() bool { return a.sees("b", core.Alive) && b.sees("a", core.Alive) })
	for _, m := range b.list.Members() {
		if m.Name != "a" {
			continue
		}
		for _, raw := range badMessages {
			if err := b.list.SendReliable(m, []byte(raw)); err != nil {
				t.Fatal(err)
			}
		}
	}
	id := copyID("b", 1)
	b.PublishHealth(id, true)
	eventually(t, 10*time.Second, "a still works", func() bool { return a.Healthy(id) && a.sees("b", core.Alive) })
	if len(a.Members()) != 2 {
		t.Errorf("members = %+v", a.Members())
	}
}

func TestMemoryIsBounded(t *testing.T) {
	g, d := offline()
	long := strings.Repeat("x", 1000)
	for i := range maxNodeCopies + 100 {
		d.NotifyMsg(fmt.Appendf(nil, `{"k":"health","s":"b1","q":1,"c":"b/x/1:%d"}`, i))
		d.NotifyMsg(fmt.Appendf(nil, `{"k":"health","s":"s%d","q":1,"c":"b/x/1:1"}`, i))
		d.NotifyMsg(fmt.Appendf(nil, `{"k":"health","s":"s","q":1,"c":"ghost%d/x/1:1"}`, i))
	}
	d.NotifyMsg(fmt.Appendf(nil, `{"k":"health","s":"%s","q":1,"c":"b/x/1:1"}`, long))
	if n := g.health.total; n > maxNodeCopies+maxSessions || len(g.health.nodes) != 1 || len(g.health.nodes["b"]) > maxSessions {
		t.Errorf("%d copies of %d nodes", n, len(g.health.nodes))
	}
	for i := range maxMembers + 100 {
		hear(d, fmt.Sprint("n", i), `{"s":"s","n":"n"}`)
	}
	hear(d, long, `{"s":"s","n":"n"}`)
	hear(d, "c", `{"s":"s","n":"`+long+`"}`)
	hear(d, "c", `{"s":"`+long+`","n":"c"}`)
	hear(d, "c", `{"s":"","n":"c"}`)
	if len(g.members) != maxMembers || g.members["c"] != nil {
		t.Errorf("%d members", len(g.members))
	}
}

func FuzzGossipInput(f *testing.F) {
	for _, m := range badMessages {
		f.Add([]byte(m), []byte(`{"health":[{"n":"ghost","s":"","c":[{"c":"ghost/x/1:1","q":1}]}]}`), "ghost", []byte(`{}`))
	}
	f.Add([]byte(`{"k":"suspect","n":"b","s":"b1","q":3}`), []byte(`{"members":[{"n":"b","s":"b1","r":4,"x":true},{"n":"a","s":"a1","r":4,"x":true}]}`), "b", []byte(`{"s":"b2","n":"b"}`))
	f.Add([]byte(`{"k":"health","s":"b2","q":3,"c":"b/x/1:1","h":true}`), []byte(`{"health":[{"n":"b","s":"b1","c":[{"c":"b/x/1:1","q":9,"h":true}]}]}`), "c", []byte(`{"s":"c1","n":"c"}`))
	f.Add([]byte(`{"k":"refute","n":"b","s":"b1","q":3}`), []byte(`null`), "", []byte(`null`))
	f.Fuzz(func(t *testing.T, msg, state []byte, id string, metadata []byte) {
		g, d := offline()
		for range 2 {
			d.NotifyMsg(msg)
			d.MergeRemoteState(state, true)
			hear(d, id, string(metadata))
		}
		d.NotifyLeave(&memberlist.Node{Name: id})
		g.expire(time.Now().Add(time.Hour))
		if st := d.LocalState(false); !json.Valid(st) {
			t.Errorf("invalid state %q", st)
		}
		if g.Liveness("a") != core.Alive || g.Healthy("a/x/1:1") {
			t.Error("another node changed what this one says about itself")
		}
		for node, sessions := range g.health.nodes {
			if g.members[node] == nil || len(sessions) > maxSessions {
				t.Errorf("health of %q: %d sessions", node, len(sessions))
			}
		}
	})
}
