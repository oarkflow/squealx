package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Fake driver for resilience tests: per-DSN behavior with counters.
type resolverFixBehavior struct {
	mu        sync.Mutex
	execErr   error
	execFails int // fail this many execs, then succeed; -1 = always fail
	pingBlock chan struct{}

	execs     atomic.Int32
	begins    atomic.Int32
	commits   atomic.Int32
	rollbacks atomic.Int32
	opens     atomic.Int32
}

var (
	resolverFixRegistry sync.Map
	resolverFixOnce     sync.Once
	resolverFixSeq      atomic.Uint64
)

type resolverFixDriver struct{}

func (resolverFixDriver) Open(name string) (driver.Conn, error) {
	behavior, ok := resolverFixRegistry.Load(name)
	if !ok {
		return nil, fmt.Errorf("unknown fake database %q", name)
	}
	b := behavior.(*resolverFixBehavior)
	b.opens.Add(1)
	return &resolverFixConn{behavior: b}, nil
}

type resolverFixConn struct{ behavior *resolverFixBehavior }

func (c *resolverFixConn) Prepare(string) (driver.Stmt, error) {
	return &resolverFixStmt{behavior: c.behavior}, nil
}
func (c *resolverFixConn) Close() error { return nil }
func (c *resolverFixConn) Begin() (driver.Tx, error) {
	c.behavior.begins.Add(1)
	return &resolverFixTx{behavior: c.behavior}, nil
}
func (c *resolverFixConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c.Begin()
}
func (c *resolverFixConn) Ping(ctx context.Context) error {
	c.behavior.mu.Lock()
	block := c.behavior.pingBlock
	c.behavior.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (c *resolverFixConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return c.behavior.exec()
}
func (c *resolverFixConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &resolverFixRows{}, nil
}

func (b *resolverFixBehavior) exec() (driver.Result, error) {
	b.execs.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.execFails != 0 {
		if b.execFails > 0 {
			b.execFails--
		}
		return nil, b.execErr
	}
	return resolverFixResult{}, nil
}

type resolverFixStmt struct{ behavior *resolverFixBehavior }

func (s *resolverFixStmt) Close() error  { return nil }
func (s *resolverFixStmt) NumInput() int { return -1 }
func (s *resolverFixStmt) Exec([]driver.Value) (driver.Result, error) {
	return s.behavior.exec()
}
func (s *resolverFixStmt) Query([]driver.Value) (driver.Rows, error) {
	return &resolverFixRows{}, nil
}

type resolverFixTx struct{ behavior *resolverFixBehavior }

func (tx *resolverFixTx) Commit() error {
	tx.behavior.commits.Add(1)
	return nil
}
func (tx *resolverFixTx) Rollback() error {
	tx.behavior.rollbacks.Add(1)
	return nil
}

type resolverFixResult struct{}

func (resolverFixResult) LastInsertId() (int64, error) { return 1, nil }
func (resolverFixResult) RowsAffected() (int64, error) { return 1, nil }

type resolverFixRows struct{ done bool }

func (r *resolverFixRows) Columns() []string { return []string{"v"} }
func (r *resolverFixRows) Close() error      { return nil }
func (r *resolverFixRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(1)
	return nil
}

var errResolverFixConnReset = errors.New("read tcp: connection reset by peer")

func newResolverFixDB(t *testing.T) (*DB, *resolverFixBehavior) {
	t.Helper()
	resolverFixOnce.Do(func() { sql.Register("squealx-resolverfix-fake", resolverFixDriver{}) })
	behavior := &resolverFixBehavior{}
	key := fmt.Sprintf("db-%d", resolverFixSeq.Add(1))
	resolverFixRegistry.Store(key, behavior)
	db, err := Open("squealx-resolverfix-fake", key, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, behavior
}

func TestExecRetryContextDoesNotReplayWriteByDefault(t *testing.T) {
	db, behavior := newResolverFixDB(t)
	behavior.execErr = errResolverFixConnReset
	behavior.execFails = -1
	_, err := db.ExecRetryContext(context.Background(),
		RetryPolicy{MaxAttempts: 5, InitialBackoff: time.Millisecond},
		"INSERT INTO t VALUES (1)")
	if err == nil {
		t.Fatal("expected error")
	}
	if got := behavior.execs.Load(); got != 1 {
		t.Fatalf("ambiguous write replayed %d times, want exactly 1 attempt without idempotent opt-in", got)
	}
	if errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("single-attempt error wrapped as exhausted: %v", err)
	}
}

func TestExecRetryContextIdempotentOptInRetries(t *testing.T) {
	db, behavior := newResolverFixDB(t)
	behavior.execErr = errResolverFixConnReset
	behavior.execFails = 2
	_, err := db.ExecRetryContext(context.Background(),
		RetryPolicy{MaxAttempts: 5, InitialBackoff: time.Millisecond, Idempotent: true},
		"INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING")
	if err != nil {
		t.Fatal(err)
	}
	if got := behavior.execs.Load(); got != 3 {
		t.Fatalf("execs = %d, want 3 (2 failures + success)", got)
	}

	db2, behavior2 := newResolverFixDB(t)
	behavior2.execErr = errResolverFixConnReset
	behavior2.execFails = 1
	if _, err := db2.ExecIdempotentRetryContext(context.Background(),
		RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond},
		"INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"); err != nil {
		t.Fatal(err)
	}
	if got := behavior2.execs.Load(); got != 2 {
		t.Fatalf("ExecIdempotentRetryContext execs = %d, want 2", got)
	}
}

func TestRetryExhaustedOnlyWhenAttemptsExhausted(t *testing.T) {
	permanent := errors.New("syntax error")
	err := Retry(context.Background(), RetryPolicy{MaxAttempts: 3}, func(context.Context) error {
		return permanent
	})
	if !errors.Is(err, permanent) || errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("non-retryable error = %v, want permanent unwrapped", err)
	}
	err = Retry(context.Background(), RetryPolicy{MaxAttempts: 2, InitialBackoff: time.Millisecond},
		func(context.Context) error { return errResolverFixConnReset })
	if !errors.Is(err, ErrRetryExhausted) || !errors.Is(err, errResolverFixConnReset) {
		t.Fatalf("exhausted error = %v, want ErrRetryExhausted wrapping cause", err)
	}
}

func TestRetryPanicPropagates(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("panic was swallowed/retried")
		}
	}()
	_ = Retry(context.Background(), RetryPolicy{MaxAttempts: 3}, func(context.Context) error {
		panic("boom")
	})
}

func TestTransactionRetryContextPanicRollsBack(t *testing.T) {
	db, behavior := newResolverFixDB(t)
	defer func() {
		if recover() == nil {
			t.Fatal("panic was swallowed")
		}
		if behavior.rollbacks.Load() != 1 {
			t.Fatalf("rollbacks = %d, want 1 after panic", behavior.rollbacks.Load())
		}
		if behavior.commits.Load() != 0 {
			t.Fatal("panicked transaction committed")
		}
	}()
	_ = db.TransactionRetryContext(context.Background(), RetryPolicy{MaxAttempts: 3}, nil,
		func(tx *Tx) error { panic("boom") })
}

func TestCircuitBreakerNonTransientIsNeutral(t *testing.T) {
	breaker := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		OpenTimeout:      time.Minute,
	})
	syntax := errors.New("syntax error near SELECT")
	for i := 0; i < 5; i++ {
		_ = breaker.Do(context.Background(), func(context.Context) error { return syntax })
	}
	stats := breaker.Stats()
	if stats.State != CircuitClosed || stats.TotalFailure != 0 || stats.TotalSuccess != 0 || stats.TotalNeutral != 5 {
		t.Fatalf("non-transient errors moved breaker: %+v", stats)
	}
	// A neutral error must not reset consecutive failures either.
	_ = breaker.Do(context.Background(), func(context.Context) error { return errResolverFixConnReset })
	_ = breaker.Do(context.Background(), func(context.Context) error { return syntax })
	_ = breaker.Do(context.Background(), func(context.Context) error { return errResolverFixConnReset })
	if stats := breaker.Stats(); stats.State != CircuitOpen {
		t.Fatalf("state = %v, want open after 2 transient failures around a neutral", stats.State)
	}
}

func TestCircuitBreakerHalfOpenProbeLease(t *testing.T) {
	breaker := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		OpenTimeout:      10 * time.Millisecond,
		ProbeTimeout:     30 * time.Millisecond,
	})
	_ = breaker.Do(context.Background(), func(context.Context) error { return errResolverFixConnReset })
	time.Sleep(15 * time.Millisecond)
	stuck, err := breaker.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := breaker.Acquire(); !errors.Is(err, ErrHalfOpenBusy) {
		t.Fatalf("second probe = %v, want ErrHalfOpenBusy", err)
	}
	// Lease expires: a new probe is admitted and the stuck probe's late
	// failure must not reopen the breaker after the new probe succeeds.
	time.Sleep(40 * time.Millisecond)
	probe, err := breaker.Acquire()
	if err != nil {
		t.Fatalf("probe after lease expiry = %v", err)
	}
	probe.Done(nil)
	if stats := breaker.Stats(); stats.State != CircuitClosed {
		t.Fatalf("state = %v, want closed", stats.State)
	}
	stuck.Done(errResolverFixConnReset)
	if stats := breaker.Stats(); stats.State != CircuitClosed || stats.TotalFailure != 1 {
		t.Fatalf("stale probe moved breaker: %+v", stats)
	}
}

func TestCircuitBreakerPanicReleasesProbe(t *testing.T) {
	breaker := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 1,
		OpenTimeout:      time.Millisecond,
		ProbeTimeout:     time.Minute,
	})
	_ = breaker.Do(context.Background(), func(context.Context) error { return errResolverFixConnReset })
	time.Sleep(2 * time.Millisecond)
	func() {
		defer func() { _ = recover() }()
		_ = breaker.Do(context.Background(), func(context.Context) error { panic("boom") })
	}()
	if err := breaker.Do(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("probe slot not released after panic: %v", err)
	}
}

func TestWarmPoolRejectsAboveMaxOpen(t *testing.T) {
	db, _ := newResolverFixDB(t)
	db.SetMaxOpenConns(2)
	done := make(chan error, 1)
	go func() { done <- db.WarmPool(context.Background(), 5) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrInvalidPool) {
			t.Fatalf("WarmPool above cap = %v, want ErrInvalidPool", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WarmPool hung instead of rejecting n > MaxOpenConns")
	}
	if err := db.WarmPool(context.Background(), -1); !errors.Is(err, ErrInvalidPool) {
		t.Fatalf("WarmPool negative = %v, want ErrInvalidPool", err)
	}
}

func TestApplyPoolConfigWarmTimeout(t *testing.T) {
	db, behavior := newResolverFixDB(t)
	behavior.mu.Lock()
	behavior.pingBlock = make(chan struct{})
	behavior.mu.Unlock()
	// Warming acquires connections; make connection setup block via ping is
	// not on that path, so instead verify the timeout context reaches
	// WarmPool by using an already-cancelled context variant.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := db.ApplyPoolConfigContext(ctx, PoolConfig{WarmConnections: 1}); err == nil {
		t.Fatal("expected warm-up to respect cancelled context")
	}
	close(behavior.pingBlock)
	if err := db.ApplyPoolConfig(PoolConfig{WarmConnections: 2, WarmTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().Idle; got != 2 {
		t.Fatalf("idle = %d, want 2 warmed", got)
	}
}

func TestPartialPoolConfigMergesWithDefaults(t *testing.T) {
	db, _ := newResolverFixDB(t)
	if err := db.ApplyPoolConfig(PoolConfig{MaxOpenConns: 7}); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaxOpenConnections; got != 7 {
		t.Fatalf("max open = %d, want 7", got)
	}
	merged := (PoolConfig{MaxOpenConns: 7}).Merged()
	if merged.MaxIdleConns != 7 { // default 10 clamped to open cap
		t.Fatalf("merged idle = %d, want clamped default 7 (not unlimited)", merged.MaxIdleConns)
	}
	if merged.ConnMaxLifetime != 30*time.Minute || merged.ConnMaxIdleTime != 5*time.Minute {
		t.Fatalf("merged lifetimes reset: %+v", merged)
	}
	// Single-field config must validate (no idle>open surprise).
	if err := (PoolConfig{MaxOpenConns: 3}).Validate(); err != nil {
		t.Fatal(err)
	}
	// Warm above the merged default cap is rejected even with no explicit cap.
	if err := (PoolConfig{WarmConnections: 100}).Validate(); !errors.Is(err, ErrInvalidPool) {
		t.Fatalf("warm above default cap = %v, want ErrInvalidPool", err)
	}
	// Explicit unlimited only via sentinel.
	if err := db.ApplyPoolConfig(PoolConfig{MaxOpenConns: PoolUnlimited}); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().MaxOpenConnections; got != 0 {
		t.Fatalf("unlimited max open = %d, want 0 (database/sql spelling)", got)
	}
	if err := (PoolConfig{MaxOpenConns: -2}).Validate(); !errors.Is(err, ErrInvalidPool) {
		t.Fatalf("invalid negative = %v, want ErrInvalidPool", err)
	}
}

func TestConfigPoolConfigSingleFieldMerges(t *testing.T) {
	pool, err := Config{MaxOpenCons: 9}.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	if pool.MaxOpenConns != 9 || pool.MaxIdleConns != 9 ||
		pool.ConnMaxLifetime != 30*time.Minute || pool.ConnMaxIdleTime != 5*time.Minute {
		t.Fatalf("single-field Config pool = %+v, want defaults merged", pool)
	}
	pool, err = Config{}.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	if pool != DefaultPoolConfig() {
		t.Fatalf("empty Config pool = %+v, want defaults", pool)
	}
	pool, err = Config{MaxOpenCons: -1, MaxLifetime: -1}.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	if pool.MaxOpenConns != PoolUnlimited || pool.ConnMaxLifetime != PoolNoExpiry {
		t.Fatalf("sentinel Config pool = %+v", pool)
	}
}
