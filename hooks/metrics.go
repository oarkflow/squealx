package hooks

import (
	"context"
	"sync/atomic"
	"time"
)

type metricsStartKey struct{ hook *MetricsHook }

// metricsCall is the per-query state Before stores in the context. The done
// flag makes After/OnError idempotent and, crucially, makes them no-ops when
// this hook's Before never ran for the query (for example when an earlier
// Before hook denied the query and the error hooks are then invoked as
// compensation). Without that guard InFlight leaks upward when a later
// Before hook denies, and goes negative when an earlier one does.
type metricsCall struct {
	started time.Time
	done    atomic.Bool
}

type MetricsSnapshot struct {
	Queries      uint64
	Errors       uint64
	SlowQueries  uint64
	InFlight     int64
	TotalLatency time.Duration
	MaxLatency   time.Duration
}

// MetricsHook provides dependency-free, lock-free query counters suitable for
// direct export to Prometheus/OpenTelemetry adapters.
type MetricsHook struct {
	slowThreshold time.Duration
	queries       atomic.Uint64
	errors        atomic.Uint64
	slow          atomic.Uint64
	inFlight      atomic.Int64
	totalNanos    atomic.Uint64
	maxNanos      atomic.Uint64
}

func NewMetrics(slowThreshold time.Duration) *MetricsHook {
	return &MetricsHook{slowThreshold: slowThreshold}
}

func (h *MetricsHook) Before(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	h.inFlight.Add(1)
	return context.WithValue(ctx, metricsStartKey{hook: h}, &metricsCall{started: time.Now()}), query, args, nil
}

func (h *MetricsHook) record(ctx context.Context, failed bool) {
	if ctx == nil {
		return
	}
	call, ok := ctx.Value(metricsStartKey{hook: h}).(*metricsCall)
	if !ok || call == nil {
		// Before never ran for this query (an earlier Before hook denied it,
		// or After/OnError was called standalone): nothing was counted as
		// in-flight, so nothing may be decremented or recorded.
		return
	}
	if call.done.Swap(true) {
		// Already recorded via After or OnError; a second terminal callback
		// for the same query must not double-count or drive InFlight negative.
		return
	}
	h.inFlight.Add(-1)
	h.queries.Add(1)
	if failed {
		h.errors.Add(1)
	}
	elapsed := time.Since(call.started)
	nanos := uint64(elapsed)
	h.totalNanos.Add(nanos)
	for current := h.maxNanos.Load(); nanos > current; current = h.maxNanos.Load() {
		if h.maxNanos.CompareAndSwap(current, nanos) {
			break
		}
	}
	if h.slowThreshold > 0 && elapsed >= h.slowThreshold {
		h.slow.Add(1)
	}
}

func (h *MetricsHook) After(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	h.record(ctx, false)
	return ctx, query, args, nil
}

func (h *MetricsHook) OnError(ctx context.Context, err error, query string, args ...any) error {
	h.record(ctx, true)
	return err
}

func (h *MetricsHook) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Queries: h.queries.Load(), Errors: h.errors.Load(), SlowQueries: h.slow.Load(),
		InFlight: h.inFlight.Load(), TotalLatency: time.Duration(h.totalNanos.Load()),
		MaxLatency: time.Duration(h.maxNanos.Load()),
	}
}
