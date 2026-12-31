package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrCircuitOpen    = errors.New("squealx: circuit breaker is open")
	ErrHalfOpenBusy   = errors.New("squealx: circuit breaker probe is already running")
	ErrInvalidPool    = errors.New("squealx: invalid pool configuration")
	ErrRetryExhausted = errors.New("squealx: retry attempts exhausted")
)

// RetryPolicy controls explicit retries.
//
// Idempotent is the replay-safety opt-in for writes: ExecRetryContext makes
// exactly one attempt unless Idempotent is true, because a write that fails
// with a connection error may already have been applied by the server
// (ambiguous outcome) and replaying it can duplicate rows or double-apply
// increments. Set Idempotent only when the statement is naturally idempotent
// (for example an upsert keyed by a unique constraint) or carries an
// idempotency key the schema enforces. Read retries (GetRetryContext,
// SelectRetryContext) and the generic Retry helper are unaffected: Retry's
// caller explicitly supplies the function and is responsible for its replay
// safety.
//
// A panic in the retried function is never recovered or retried by Retry: it
// propagates to the caller immediately (after any cleanup the specific
// helper documents, such as transaction rollback).
type RetryPolicy struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
	Jitter         float64
	RetryIf        func(error) bool
	// Idempotent declares that replaying the write is safe. It only gates
	// ExecRetryContext; see the type documentation.
	Idempotent bool
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     250 * time.Millisecond,
		Multiplier:     2,
		Jitter:         0.20,
		RetryIf:        IsTransientDBError,
	}
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 1
	}
	if p.InitialBackoff < 0 {
		p.InitialBackoff = 0
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.MaxBackoff < p.InitialBackoff {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.Multiplier < 1 {
		p.Multiplier = 1
	}
	if p.Jitter < 0 {
		p.Jitter = 0
	}
	if p.Jitter > 1 {
		p.Jitter = 1
	}
	if p.RetryIf == nil {
		p.RetryIf = IsTransientDBError
	}
	return p
}

var retryJitterState atomic.Uint64

func init() {
	retryJitterState.Store(uint64(time.Now().UnixNano()) | 1)
}

func nextRetryUnit() float64 {
	x := retryJitterState.Add(0x9e3779b97f4a7c15)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return float64(x>>11) / float64(uint64(1)<<53)
}

func retryDelay(p RetryPolicy, attempt int) time.Duration {
	if p.InitialBackoff <= 0 {
		return 0
	}
	factor := math.Pow(p.Multiplier, float64(attempt-1))
	d := float64(p.InitialBackoff) * factor
	if d > float64(p.MaxBackoff) {
		d = float64(p.MaxBackoff)
	}
	if p.Jitter > 0 {
		d *= 1 + ((nextRetryUnit()*2)-1)*p.Jitter
	}
	if d < 0 {
		return 0
	}
	return time.Duration(d)
}

// Retry executes fn synchronously until it succeeds, the policy rejects the
// error, the context ends, or MaxAttempts is reached. ErrRetryExhausted wraps
// the final error only when every attempt was used and the final error was
// still retryable; a non-retryable error is returned unwrapped after the
// attempt that produced it, and context cancellation returns the context
// error. A panic in fn propagates immediately and is not retried.
func Retry(ctx context.Context, policy RetryPolicy, fn func(context.Context) error) error {
	if fn == nil {
		return errors.New("squealx: nil retry function")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	policy = policy.normalized()
	var last error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		last = fn(ctx)
		if last == nil {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !policy.RetryIf(last) {
			// Not retryable: attempts were not exhausted, so do not claim
			// they were. Return the error as-is.
			return last
		}
		if attempt == policy.MaxAttempts {
			if policy.MaxAttempts == 1 {
				// No retry ever happened; do not claim exhaustion.
				return last
			}
			break
		}
		delay := retryDelay(policy, attempt)
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				// If the timer expired concurrently, its value may already have
				// been consumed. Drain only when immediately available so
				// cancellation never blocks waiting on a timer send.
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("%w: %w", ErrRetryExhausted, last)
}

// IsTransientDBError recognizes transport failures, bad pooled connections,
// serialization failures, deadlocks, and common driver error messages.
func IsTransientDBError(err error) bool {
	var noRetry interface{ NonRetryable() bool }
	if errors.As(err, &noRetry) && noRetry.NonRetryable() {
		return false
	}
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var stateErr interface{ SQLState() string }
	if errors.As(err, &stateErr) {
		state := stateErr.SQLState()
		if len(state) >= 2 && (state[:2] == "08" || state[:2] == "40") {
			return true
		}
	}
	message := strings.ToLower(err.Error())
	for _, marker := range [...]string{
		"bad connection", "broken pipe", "connection closed", "connection refused",
		"connection reset", "deadlock", "driver: bad connection", "invalid connection",
		"lock wait timeout", "serialization failure", "server closed the connection",
		"too many connections", "unexpected eof",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

// ExecRetryContext executes a write, retrying transient failures only when
// policy.Idempotent is true. Without that explicit opt-in it makes exactly
// one attempt regardless of policy.MaxAttempts: a connection failure during a
// write is ambiguous (the server may have applied it), so replaying by
// default can silently duplicate the write. See RetryPolicy.
func (db *DB) ExecRetryContext(ctx context.Context, policy RetryPolicy, query string, args ...any) (sql.Result, error) {
	if !policy.Idempotent {
		policy.MaxAttempts = 1
	}
	var result sql.Result
	err := Retry(ctx, policy, func(ctx context.Context) error {
		var err error
		result, err = db.ExecContext(ctx, query, args...)
		return err
	})
	return result, err
}

// ExecIdempotentRetryContext is ExecRetryContext with the idempotency opt-in
// made explicit at the call site. Only use it for statements whose replay is
// safe (unique-key upserts, idempotency-key inserts, absolute-value updates).
func (db *DB) ExecIdempotentRetryContext(ctx context.Context, policy RetryPolicy, query string, args ...any) (sql.Result, error) {
	policy.Idempotent = true
	return db.ExecRetryContext(ctx, policy, query, args...)
}

func (db *DB) GetRetryContext(ctx context.Context, policy RetryPolicy, dest any, query string, args ...any) error {
	return Retry(ctx, policy, func(ctx context.Context) error {
		return db.GetContext(ctx, dest, query, args...)
	})
}

func (db *DB) SelectRetryContext(ctx context.Context, policy RetryPolicy, dest any, query string, args ...any) error {
	return Retry(ctx, policy, func(ctx context.Context) error {
		return db.SelectContext(ctx, dest, query, args...)
	})
}

// TransactionRetryContext retries only failures returned before commit. Commit
// errors are returned directly because the commit outcome can be ambiguous.
// Because the whole transaction is replayed, fn must be replayable: it must
// not perform external side effects (sending mail, charging cards) that a
// second attempt would repeat. If fn panics, the transaction is rolled back
// and the panic propagates; it is not retried.
func (db *DB) TransactionRetryContext(ctx context.Context, policy RetryPolicy, opts *sql.TxOptions, fn func(*Tx) error) error {
	if fn == nil {
		return errors.New("squealx: nil transaction function")
	}
	return Retry(ctx, policy, func(ctx context.Context) (err error) {
		tx, err := db.BeginTxx(ctx, opts)
		if err != nil {
			return err
		}
		defer func() {
			if panicValue := recover(); panicValue != nil {
				_ = tx.Rollback()
				panic(panicValue)
			}
		}()
		if err = fn(tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			// Prevent replay after an ambiguous commit result.
			return nonRetryableError{err}
		}
		return nil
	})
}

type nonRetryableError struct{ error }

func (e nonRetryableError) Unwrap() error      { return e.error }
func (e nonRetryableError) NonRetryable() bool { return true }

// BreakerState is the observable circuit state.
type BreakerState uint8

const (
	CircuitClosed BreakerState = iota
	CircuitOpen
	CircuitHalfOpen
)

// CircuitBreakerConfig configures a CircuitBreaker. Zero fields take the
// defaults noted per field.
type CircuitBreakerConfig struct {
	// FailureThreshold is the number of consecutive failures that opens the
	// breaker. Default 5.
	FailureThreshold uint32
	// SuccessThreshold is the number of consecutive half-open probe successes
	// that closes the breaker. Default 1.
	SuccessThreshold uint32
	// OpenTimeout is how long the breaker stays open before admitting a
	// half-open probe. Default 30s.
	OpenTimeout time.Duration
	// ProbeTimeout is the half-open probe lease: if a probe has not reported
	// within this duration, another probe is admitted and the stuck probe's
	// late result is ignored, so one hung call cannot block recovery
	// forever. Default: OpenTimeout.
	ProbeTimeout time.Duration
	// IsFailure classifies errors. An error for which IsFailure returns false
	// (a syntax error, a constraint violation, context cancellation) is
	// neutral: it is neither a success nor a failure and does not move the
	// breaker in either direction. Default IsTransientDBError.
	IsFailure func(error) bool
}

type CircuitBreakerStats struct {
	State              BreakerState
	ConsecutiveFailure uint32
	ConsecutiveSuccess uint32
	TotalSuccess       uint64
	TotalFailure       uint64
	// TotalNeutral counts errors classified as neither success nor failure.
	TotalNeutral uint64
	Rejected     uint64
	OpenedAt     time.Time
}

// CircuitBreaker is concurrency-safe. Only one probe is admitted while the
// breaker is half-open, avoiding a recovery thundering herd; the probe holds
// a lease (ProbeTimeout) so a stuck probe cannot block recovery forever.
type CircuitBreaker struct {
	mu                  sync.Mutex
	config              CircuitBreakerConfig
	state               BreakerState
	failures            uint32
	successes           uint32
	totalSuccess        uint64
	totalFailure        uint64
	totalNeutral        uint64
	rejected            uint64
	openedAt            time.Time
	halfOpenProbeActive bool
	probeStartedAt      time.Time
	probeGeneration     uint64
}

func NewCircuitBreaker(config CircuitBreakerConfig) *CircuitBreaker {
	if config.FailureThreshold == 0 {
		config.FailureThreshold = 5
	}
	if config.SuccessThreshold == 0 {
		config.SuccessThreshold = 1
	}
	if config.OpenTimeout <= 0 {
		config.OpenTimeout = 30 * time.Second
	}
	if config.ProbeTimeout <= 0 {
		config.ProbeTimeout = config.OpenTimeout
	}
	if config.IsFailure == nil {
		config.IsFailure = IsTransientDBError
	}
	return &CircuitBreaker{config: config}
}

// CircuitLease is one admitted call through a CircuitBreaker. Done must be
// called exactly once with the call's error (nil for success); extra calls
// are ignored. A lease whose probe slot was reclaimed after ProbeTimeout
// reports into the void: its result no longer moves the breaker.
type CircuitLease struct {
	breaker    *CircuitBreaker
	generation uint64
	probe      bool
	done       atomic.Bool
}

// Done records the admitted call's outcome. A nil error is a success; an
// error the breaker's IsFailure classifier accepts is a failure; any other
// error (including context cancellation) is neutral.
func (l *CircuitLease) Done(err error) {
	if l == nil || l.breaker == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.breaker.record(l, err, time.Now())
}

// Acquire admits one call, or returns ErrCircuitOpen / ErrHalfOpenBusy
// without admitting it. It is the building block for callers (such as
// dbresolver) that select among several breakers before running an
// operation; most callers should use Do.
func (b *CircuitBreaker) Acquire() (*CircuitLease, error) {
	if b == nil {
		return nil, errors.New("squealx: nil circuit breaker")
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == CircuitOpen {
		if now.Sub(b.openedAt) < b.config.OpenTimeout {
			b.rejected++
			return nil, ErrCircuitOpen
		}
		b.state = CircuitHalfOpen
		b.halfOpenProbeActive = false
		b.successes = 0
	}
	if b.state == CircuitHalfOpen {
		if b.halfOpenProbeActive && now.Sub(b.probeStartedAt) < b.config.ProbeTimeout {
			b.rejected++
			return nil, ErrHalfOpenBusy
		}
		// Take (or reclaim, after lease expiry) the single probe slot. The
		// generation bump makes any previous probe's late Done a no-op.
		b.halfOpenProbeActive = true
		b.probeStartedAt = now
		b.probeGeneration++
		return &CircuitLease{breaker: b, generation: b.probeGeneration, probe: true}, nil
	}
	return &CircuitLease{breaker: b}, nil
}

// Available reports whether Acquire would currently admit a call, without
// consuming the half-open probe slot. It is a selection hint for load
// balancers; Acquire remains the authority.
func (b *CircuitBreaker) Available() bool {
	if b == nil {
		return false
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case CircuitClosed:
		return true
	case CircuitOpen:
		return now.Sub(b.openedAt) >= b.config.OpenTimeout
	default: // half-open
		return !b.halfOpenProbeActive || now.Sub(b.probeStartedAt) >= b.config.ProbeTimeout
	}
}

func (b *CircuitBreaker) record(lease *CircuitLease, err error, now time.Time) {
	neutral := err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
	failure := false
	if err != nil && !neutral {
		// IsFailure is caller-supplied code. Run it before locking so slow or
		// re-entrant classifiers cannot block breaker state access.
		failure = b.config.IsFailure(err)
		// A non-transient error (syntax, constraint, ...) says nothing about
		// backend health: neutral, neither success nor failure.
		neutral = !failure
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if lease.probe {
		if lease.generation != b.probeGeneration {
			return // Stale probe whose lease was reclaimed; ignore its result.
		}
		b.halfOpenProbeActive = false
	}
	if neutral {
		b.totalNeutral++
		return
	}
	if err == nil {
		b.totalSuccess++
		b.failures = 0
		b.successes++
		if b.state == CircuitHalfOpen && b.successes >= b.config.SuccessThreshold {
			b.state = CircuitClosed
			b.successes = 0
		}
		return
	}
	b.totalFailure++
	b.successes = 0
	b.failures++
	if b.state == CircuitHalfOpen || b.failures >= b.config.FailureThreshold {
		b.state = CircuitOpen
		b.openedAt = now
		b.failures = 0
		b.halfOpenProbeActive = false
	}
}

// Do runs fn if the breaker admits it and records the outcome. A panic in fn
// releases the half-open probe slot (as a neutral result) and propagates.
func (b *CircuitBreaker) Do(ctx context.Context, fn func(context.Context) error) error {
	if b == nil {
		return errors.New("squealx: nil circuit breaker")
	}
	if fn == nil {
		return errors.New("squealx: nil circuit function")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	lease, err := b.Acquire()
	if err != nil {
		return err
	}
	defer func() {
		if panicValue := recover(); panicValue != nil {
			lease.Done(context.Canceled) // Neutral: release the probe slot.
			panic(panicValue)
		}
	}()
	err = fn(ctx)
	lease.Done(err)
	return err
}

func (b *CircuitBreaker) Reset() {
	b.mu.Lock()
	b.state = CircuitClosed
	b.failures = 0
	b.successes = 0
	b.openedAt = time.Time{}
	b.halfOpenProbeActive = false
	b.probeGeneration++
	b.mu.Unlock()
}

func (b *CircuitBreaker) Stats() CircuitBreakerStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return CircuitBreakerStats{
		State: b.state, ConsecutiveFailure: b.failures, ConsecutiveSuccess: b.successes,
		TotalSuccess: b.totalSuccess, TotalFailure: b.totalFailure, TotalNeutral: b.totalNeutral,
		Rejected: b.rejected, OpenedAt: b.openedAt,
	}
}

// Sentinels for explicitly opting out of a pool limit. A zero field in
// PoolConfig means "keep the DefaultPoolConfig value", never "unlimited":
// partial configs merge with the defaults, so setting one field can never
// silently reset the others to database/sql's unbounded behavior. Unlimited
// or disabled limits are available only through these explicit sentinels.
const (
	// PoolUnlimited, as MaxOpenConns, removes the open-connection cap.
	PoolUnlimited = -1
	// PoolNoIdle, as MaxIdleConns, retains no idle connections.
	PoolNoIdle = -1
	// PoolNoExpiry, as ConnMaxLifetime or ConnMaxIdleTime, disables that
	// age limit. Any negative duration has the same effect.
	PoolNoExpiry = -time.Nanosecond
)

// DefaultWarmTimeout bounds connection warm-up when ApplyPoolConfig (or
// ApplyPoolConfigContext with a deadline-free context and no WarmTimeout)
// warms the pool, so an unreachable database cannot hang startup forever.
const DefaultWarmTimeout = 10 * time.Second

// PoolConfig centralizes database/sql pool controls with validation.
//
// Zero fields merge with DefaultPoolConfig when the config is validated or
// applied: PoolConfig{MaxOpenConns: 5} keeps the default idle limit and age
// limits instead of resetting them to unlimited. Use PoolUnlimited,
// PoolNoIdle, or PoolNoExpiry to opt out of a limit explicitly.
type PoolConfig struct {
	// MaxOpenConns caps open connections. Zero keeps the default (50);
	// PoolUnlimited removes the cap.
	MaxOpenConns int
	// MaxIdleConns caps retained idle connections. Zero keeps the default
	// (10, clamped to MaxOpenConns when that is smaller); PoolNoIdle
	// retains none.
	MaxIdleConns int
	// ConnMaxLifetime recycles connections older than this. Zero keeps the
	// default (30m); PoolNoExpiry disables recycling.
	ConnMaxLifetime time.Duration
	// ConnMaxIdleTime closes connections idle longer than this. Zero keeps
	// the default (5m); PoolNoExpiry disables it.
	ConnMaxIdleTime time.Duration
	// WarmConnections eagerly establishes this many connections when applied
	// (see WarmPool), instead of leaving database/sql to open them lazily on
	// first use. Zero (the default) disables warm-up.
	WarmConnections int
	// WarmTimeout bounds warm-up during ApplyPoolConfig. Zero uses
	// DefaultWarmTimeout; a negative value is invalid.
	WarmTimeout time.Duration
}

// DefaultPoolConfig returns squealx's conservative out-of-the-box pool
// settings, applied automatically by Open/Connect: a bounded number of open
// connections, a matching idle pool, and connection age limits so stale
// connections get recycled. These are deliberately conservative defaults
// meant to avoid unbounded connection growth under load; override them with
// ApplyPoolConfig, OpenWithPoolConfig, or the individual SetMax*/SetConnMax*
// setters for workload-specific tuning.
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		MaxOpenConns:    50,
		MaxIdleConns:    10,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
	}
}

// Merged returns the effective configuration: every zero field replaced by
// its DefaultPoolConfig value, with the default idle limit clamped to a
// smaller explicit MaxOpenConns. Explicit sentinels are preserved.
func (c PoolConfig) Merged() PoolConfig {
	defaults := DefaultPoolConfig()
	if c.MaxOpenConns == 0 {
		c.MaxOpenConns = defaults.MaxOpenConns
	}
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = defaults.MaxIdleConns
		if c.MaxOpenConns > 0 && c.MaxIdleConns > c.MaxOpenConns {
			c.MaxIdleConns = c.MaxOpenConns
		}
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = defaults.ConnMaxLifetime
	}
	if c.ConnMaxIdleTime == 0 {
		c.ConnMaxIdleTime = defaults.ConnMaxIdleTime
	}
	return c
}

// Validate checks the merged configuration. Explicitly contradictory values
// (idle above open, warm above open) are rejected; values left at zero take
// defaults and cannot contradict an explicit field.
func (c PoolConfig) Validate() error {
	if c.MaxOpenConns < PoolUnlimited || c.MaxIdleConns < PoolNoIdle ||
		c.WarmConnections < 0 || c.WarmTimeout < 0 {
		return ErrInvalidPool
	}
	merged := c.Merged()
	if merged.MaxOpenConns > 0 && merged.MaxIdleConns > merged.MaxOpenConns {
		return fmt.Errorf("%w: max idle connections (%d) exceed max open connections (%d)", ErrInvalidPool, merged.MaxIdleConns, merged.MaxOpenConns)
	}
	if merged.MaxOpenConns > 0 && merged.WarmConnections > merged.MaxOpenConns {
		return fmt.Errorf("%w: warm connections (%d) exceed max open connections (%d)", ErrInvalidPool, merged.WarmConnections, merged.MaxOpenConns)
	}
	return nil
}

// ApplyPoolConfig sets connection-pool limits (merging zero fields with
// DefaultPoolConfig) and, if config.WarmConnections is set, eagerly warms
// that many connections (see WarmPool) bounded by config.WarmTimeout or
// DefaultWarmTimeout.
func (db *DB) ApplyPoolConfig(config PoolConfig) error {
	return db.ApplyPoolConfigContext(context.Background(), config)
}

// ApplyPoolConfigContext is ApplyPoolConfig with a caller context for the
// warm-up phase. If the context has no deadline, WarmTimeout (or
// DefaultWarmTimeout) still bounds warm-up.
func (db *DB) ApplyPoolConfigContext(ctx context.Context, config PoolConfig) error {
	if db == nil || db.SQLDB == nil {
		return errors.New("squealx: nil database")
	}
	if err := config.Validate(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	merged := config.Merged()
	// Translate sentinels to database/sql's spelling: a non-positive
	// SetMaxOpenConns means unlimited, SetMaxIdleConns means retain none,
	// and a non-positive age limit means no expiry.
	maxOpen := merged.MaxOpenConns
	if maxOpen == PoolUnlimited {
		maxOpen = 0
	}
	maxIdle := merged.MaxIdleConns
	if maxIdle == PoolNoIdle {
		maxIdle = 0
	}
	lifetime := merged.ConnMaxLifetime
	if lifetime < 0 {
		lifetime = 0
	}
	idleTime := merged.ConnMaxIdleTime
	if idleTime < 0 {
		idleTime = 0
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(lifetime)
	db.SetConnMaxIdleTime(idleTime)
	if merged.WarmConnections > 0 {
		warmCtx := ctx
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			timeout := merged.WarmTimeout
			if timeout <= 0 {
				timeout = DefaultWarmTimeout
			}
			var cancel context.CancelFunc
			warmCtx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		return db.WarmPool(warmCtx, merged.WarmConnections)
	}
	return nil
}

// WarmPool eagerly establishes up to n connections to the database by
// acquiring and immediately releasing them, so the first n callers don't pay
// per-connection setup latency (DNS, TCP/TLS handshake, auth) on their first
// query. database/sql only opens connections lazily on first use by default;
// this is squealx's equivalent of HikariCP's minimumIdle warm-up. It returns
// the first error encountered (e.g. the database being unreachable);
// connections already warmed remain open and idle in the pool regardless.
//
// Warming more connections than the pool's MaxOpenConns (when a cap is set)
// is rejected with ErrInvalidPool instead of blocking forever waiting for
// slots that can never be granted; the context bounds the wait otherwise.
func (db *DB) WarmPool(ctx context.Context, n int) error {
	if db == nil || db.SQLDB == nil {
		return errors.New("squealx: nil database")
	}
	if n < 0 {
		return fmt.Errorf("%w: warm connections (%d) is negative", ErrInvalidPool, n)
	}
	if n == 0 {
		return nil
	}
	if maxOpen := db.Stats().MaxOpenConnections; maxOpen > 0 && n > maxOpen {
		return fmt.Errorf("%w: warm connections (%d) exceed max open connections (%d)", ErrInvalidPool, n, maxOpen)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Every connection is acquired before any is released, so warming
	// actually forces n distinct connections to be opened: releasing each
	// one as soon as it's acquired would let a later goroutine reuse an
	// already-warmed connection from the idle pool instead of opening its
	// own, undercounting how many connections end up established.
	conns := make([]SQLConn, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := db.SQLDB.Conn(ctx)
			if err != nil {
				errs[i] = err
				return
			}
			conns[i] = conn
		}(i)
	}
	wg.Wait()

	var firstErr error
	for i, err := range errs {
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if conns[i] == nil {
			continue
		}
		if closeErr := conns[i].Close(); closeErr != nil && firstErr == nil {
			firstErr = closeErr
		}
	}
	return firstErr
}

// OpenWithPoolConfig opens a database and applies its connection-pool limits
// before returning it. Invalid pool settings are rejected before sql.Open is
// called, and the handle is closed if applying the settings fails.
func OpenWithPoolConfig(driverName, dataSourceName, id string, config PoolConfig) (*DB, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	db, err := Open(driverName, dataSourceName, id)
	if err != nil {
		return nil, err
	}
	if err := db.ApplyPoolConfig(config); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// ConnectWithPoolConfig opens a database, applies its pool limits, and verifies
// connectivity with a context-aware ping. The handle is closed if the ping
// fails.
func ConnectWithPoolConfig(ctx context.Context, driverName, dataSourceName, id string, config PoolConfig) (*DB, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	db, err := OpenWithPoolConfig(driverName, dataSourceName, id, config)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// ConnectExistWithPoolConfig wraps an existing *sql.DB, applies pool limits,
// and verifies connectivity with a context-aware ping. The raw handle remains
// open if validation fails; it is closed if the ping fails, matching
// ConnectExist's ownership behavior after connection verification begins.
func ConnectExistWithPoolConfig(ctx context.Context, driverName string, raw *sql.DB, id string, config PoolConfig) (*DB, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, errors.New("squealx: nil database")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	db := OpenExist(driverName, raw)
	db.ID = id
	if err := db.ApplyPoolConfig(config); err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

type PoolHealth struct {
	Healthy bool
	// Saturated is true when every configured open-connection slot is in use.
	// It is always false when MaxOpenConnections is unlimited (zero).
	Saturated bool
	// Utilization is InUse / MaxOpenConnections, or zero for an unlimited pool.
	Utilization float64
	Latency     time.Duration
	Stats       sql.DBStats
	Error       error
}

// PoolSnapshot is a non-blocking view of database/sql pool pressure. It does
// not ping the database or acquire a connection.
type PoolSnapshot struct {
	Saturated   bool
	Utilization float64
	Stats       sql.DBStats
}

// PoolSnapshot reports connection-pool pressure without using a pool slot.
// A zero snapshot is returned for a nil DB wrapper.
func (db *DB) PoolSnapshot() PoolSnapshot {
	if db == nil || db.SQLDB == nil {
		return PoolSnapshot{}
	}
	return poolSnapshotFromStats(db.Stats())
}

func poolSnapshotFromStats(stats sql.DBStats) PoolSnapshot {
	snapshot := PoolSnapshot{Stats: stats}
	if max := stats.MaxOpenConnections; max > 0 {
		snapshot.Utilization = float64(stats.InUse) / float64(max)
		snapshot.Saturated = stats.InUse >= max
	}
	return snapshot
}

func (db *DB) HealthContext(ctx context.Context) PoolHealth {
	if ctx == nil {
		ctx = context.Background()
	}
	health := PoolHealth{}
	if db == nil || db.SQLDB == nil {
		health.Error = errors.New("squealx: nil database")
		return health
	}
	started := time.Now()
	health.Error = db.PingContext(ctx)
	health.Latency = time.Since(started)
	// Capture after PingContext so waits or connection churn caused by the
	// health check itself are reflected in the returned snapshot.
	snapshot := poolSnapshotFromStats(db.Stats())
	health.Stats = snapshot.Stats
	health.Utilization = snapshot.Utilization
	health.Saturated = snapshot.Saturated
	health.Healthy = health.Error == nil
	return health
}
