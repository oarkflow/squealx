package dbresolver

import (
	"context"
	"time"

	"github.com/oarkflow/squealx"
)

// dbState is the per-database health and circuit-breaker state. All fields
// except breaker are guarded by dbResolver.mu; breaker is internally
// synchronized.
type dbState struct {
	failures       int
	unhealthyUntil time.Time
	lastError      error
	breaker        *squealx.CircuitBreaker
}

func (s *dbState) healthyAt(now time.Time) bool {
	if s == nil {
		return true
	}
	if !s.unhealthyUntil.IsZero() && now.Before(s.unhealthyUntil) {
		return false
	}
	return s.breaker == nil || s.breaker.Available()
}

// DBHealthStatus is a point-in-time snapshot of one registered database.
type DBHealthStatus struct {
	ID                  string
	Healthy             bool
	ConsecutiveFailures int
	// UnhealthyUntil is when an evicted database becomes eligible again;
	// zero when it is not evicted.
	UnhealthyUntil time.Time
	LastError      error
	// Circuit is the per-database breaker snapshot; meaningful only when
	// CircuitEnabled is true.
	Circuit        squealx.CircuitBreakerStats
	CircuitEnabled bool
}

// HealthStatus returns a snapshot for every registered database, masters
// first, then replicas, then other read/fallback databases.
func (r *dbResolver) HealthStatus() []DBHealthStatus {
	now := time.Now()
	r.mu.RLock()
	ids := make([]string, 0, len(r.dbs))
	seen := make(map[string]struct{}, len(r.dbs))
	for _, group := range [][]string{r.masters, r.replicas, r.readDBs} {
		for _, id := range group {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	for id := range r.dbs {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	statuses := make([]DBHealthStatus, 0, len(ids))
	for _, id := range ids {
		status := DBHealthStatus{ID: id, Healthy: true}
		if state := r.states[id]; state != nil {
			status.Healthy = state.healthyAt(now)
			status.ConsecutiveFailures = state.failures
			status.UnhealthyUntil = state.unhealthyUntil
			status.LastError = state.lastError
			if state.breaker != nil {
				status.CircuitEnabled = true
				status.Circuit = state.breaker.Stats()
			}
		}
		statuses = append(statuses, status)
	}
	r.mu.RUnlock()
	return statuses
}

// markFailure records a connection failure against a database, evicting it
// for the configured cooldown once the failure threshold is reached.
func (r *dbResolver) markFailure(id string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.stateLocked(id)
	state.failures++
	state.lastError = err
	if state.failures >= r.health.FailureThreshold {
		state.unhealthyUntil = time.Now().Add(r.health.Cooldown)
	}
}

// markSuccess clears a database's failure state after a successful routed
// operation or health ping.
func (r *dbResolver) markSuccess(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.stateLocked(id)
	state.failures = 0
	state.unhealthyUntil = time.Time{}
	state.lastError = nil
}

func (r *dbResolver) stateLocked(id string) *dbState {
	state, ok := r.states[id]
	if !ok {
		state = &dbState{}
		if !r.health.DisableCircuitBreaker {
			state.breaker = squealx.NewCircuitBreaker(r.health.CircuitBreaker)
		}
		r.states[id] = state
	}
	return state
}

func (r *dbResolver) breakerFor(id string) *squealx.CircuitBreaker {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if state := r.states[id]; state != nil {
		return state.breaker
	}
	return nil
}

// startHealthChecker launches the background ping loop when configured. It
// is stopped by Close; there is at most one goroutine per resolver.
func (r *dbResolver) startHealthChecker() {
	if r.health.CheckInterval <= 0 {
		return
	}
	r.stopHealth = make(chan struct{})
	r.healthWG.Add(1)
	go func() {
		defer r.healthWG.Done()
		ticker := time.NewTicker(r.health.CheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-r.stopHealth:
				return
			case <-ticker.C:
				r.checkHealthOnce()
			}
		}
	}()
}

func (r *dbResolver) checkHealthOnce() {
	for _, db := range r.snapshotDBs() {
		if r.closed.Load() {
			return
		}
		if db.SQLDB == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), r.health.CheckTimeout)
		err := db.PingContext(ctx)
		cancel()
		if err != nil {
			if isDBConnectionError(err) || ctx.Err() != nil {
				r.markFailure(db.ID, err)
			}
			continue
		}
		r.markSuccess(db.ID)
		if breaker := r.breakerFor(db.ID); breaker != nil {
			// A successful ping is direct evidence of recovery; do not make
			// traffic wait out the breaker's open timeout as well.
			breaker.Reset()
		}
	}
}

type stickyReadsKey struct{}

// WithStickyReads returns a context whose reads are served by the primary
// (read-your-writes) for the given duration, covering replica replication
// lag after a write in the same request. A non-positive duration means
// sticky for the context's whole lifetime. Sticky reads intentionally
// override the WriteOnly policy's replica-only reads; if the primary fails
// with a connection error, the read still fails over to healthy replicas
// rather than failing outright.
func WithStickyReads(ctx context.Context, window time.Duration) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	var until time.Time
	if window > 0 {
		until = time.Now().Add(window)
	}
	return context.WithValue(ctx, stickyReadsKey{}, until)
}

// WithPrimaryReads is WithStickyReads for the context's whole lifetime.
func WithPrimaryReads(ctx context.Context) context.Context {
	return WithStickyReads(ctx, 0)
}

func (r *dbResolver) stickyActive(ctx context.Context) bool {
	if ctx != nil {
		if until, ok := ctx.Value(stickyReadsKey{}).(time.Time); ok {
			if until.IsZero() || time.Now().Before(until) {
				return true
			}
		}
	}
	if r.stickyWindow > 0 {
		if last := r.lastWrite.Load(); last > 0 {
			return time.Since(time.Unix(0, last)) < r.stickyWindow
		}
	}
	return false
}

func (r *dbResolver) noteWrite() {
	r.lastWrite.Store(time.Now().UnixNano())
}
