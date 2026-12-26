package events

import (
	"testing"
	"time"
)

func TestSamplingHistoryAndSlowSubscriber(t *testing.T) {
	now := time.Unix(100, 0)
	b := NewBus(Options{History: 2, PerSecond: 3, Now: func() time.Time { return now }})
	ch, stop := b.Subscribe(1)
	for range 5 {
		b.Publish(TypeRaft, "x")
	}
	if got := b.Recent(TypeRaft, 10); len(got) != 2 || got[0].Seq != 3 {
		t.Fatalf("recent = %+v, want events 3 and 2", got)
	}
	if e := <-ch; e.Seq != 1 {
		t.Errorf("first delivered = %d, want 1", e.Seq)
	}
	if b.Dropped() != 4 { // two sampled out, two not taken by the subscriber
		t.Errorf("dropped = %d, want 4", b.Dropped())
	}
	now = now.Add(time.Second)
	stop()
	b.Publish(TypeRaft, "y")
	if len(ch) != 0 || b.Recent(TypeRaft, 1)[0].Message != "y" {
		t.Error("a new window must accept events and a stopped subscriber must get none")
	}
}
