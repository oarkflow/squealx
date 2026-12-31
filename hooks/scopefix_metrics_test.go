package hooks

import (
	"context"
	"errors"
	"testing"
	"time"
)

// (h) InFlight must not leak when a later Before hook denies, must not go
// negative when an earlier hook denies (so this hook's Before never ran but
// its OnError is invoked as compensation), and terminal callbacks are
// idempotent.
func TestScopefixMetricsInFlightBalanced(t *testing.T) {
	t.Run("later before hook denies", func(t *testing.T) {
		h := NewMetrics(0)
		ctx, query, args, err := h.Before(context.Background(), "SELECT 1")
		if err != nil {
			t.Fatal(err)
		}
		if got := h.Snapshot().InFlight; got != 1 {
			t.Fatalf("expected InFlight 1 after Before, got %d", got)
		}
		// A later Before hook denies; error hooks run as compensation.
		denyErr := errors.New("denied by scope hook")
		if err := h.OnError(ctx, denyErr, query, args...); err != denyErr {
			t.Fatalf("expected deny error passthrough, got %v", err)
		}
		snap := h.Snapshot()
		if snap.InFlight != 0 || snap.Queries != 1 || snap.Errors != 1 {
			t.Fatalf("expected balanced snapshot, got %+v", snap)
		}
	})

	t.Run("earlier before hook denies", func(t *testing.T) {
		h := NewMetrics(0)
		// This hook's Before never ran; OnError compensation must be a no-op.
		_ = h.OnError(context.Background(), errors.New("denied earlier"), "SELECT 1")
		snap := h.Snapshot()
		if snap.InFlight != 0 || snap.Queries != 0 || snap.Errors != 0 {
			t.Fatalf("expected untouched snapshot, got %+v", snap)
		}
	})

	t.Run("double terminal callback counts once", func(t *testing.T) {
		h := NewMetrics(time.Nanosecond)
		ctx, _, _, _ := h.Before(context.Background(), "SELECT 1")
		_, _, _, _ = h.After(ctx, "SELECT 1")
		_ = h.OnError(ctx, errors.New("late error"), "SELECT 1")
		_, _, _, _ = h.After(ctx, "SELECT 1")
		snap := h.Snapshot()
		if snap.InFlight != 0 || snap.Queries != 1 || snap.Errors != 0 {
			t.Fatalf("expected single recording, got %+v", snap)
		}
	})

	t.Run("after without before is no-op", func(t *testing.T) {
		h := NewMetrics(0)
		_, _, _, _ = h.After(context.Background(), "SELECT 1")
		snap := h.Snapshot()
		if snap.InFlight != 0 || snap.Queries != 0 {
			t.Fatalf("expected untouched snapshot, got %+v", snap)
		}
	})
}
