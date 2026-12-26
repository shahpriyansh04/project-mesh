package fault

import (
	"context"
	"errors"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func TestSwitch(t *testing.T) {
	s := NewSwitch()
	if err := s.Wait(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("b", Rule{Block: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Wait(t.Context(), "b"); !errors.Is(err, ErrInjected) {
		t.Errorf("blocked peer: %v", err)
	}
	if err := s.Wait(t.Context(), "c"); err != nil {
		t.Errorf("other peer: %v", err)
	}
	if err := s.Set("b", Rule{DelayMS: 60_000}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Wait(ctx, "b"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled delay: %v", err)
	}
	s.Clear()
	if err := s.Wait(t.Context(), "b"); err != nil {
		t.Errorf("after Clear: %v", err)
	}
	if err := s.Set("b", Rule{DropRate: 2}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("bad rate: %v", err)
	}
}
