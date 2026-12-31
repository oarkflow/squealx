package dbresolver

import (
	"time"

	"github.com/oarkflow/squealx"
)

// HealthConfig controls failure eviction, background health checking, and
// the per-database circuit breakers wired into resolver selection.
//
// Eviction is on-failure by default: when an operation fails with a
// connection error, the database accumulates a consecutive failure; at
// FailureThreshold it is evicted from selection for Cooldown, after which it
// becomes eligible again (a success, or a background ping success, clears
// the eviction immediately). Reads fail over to another healthy replica
// first and to the primary only when no replica can serve them.
type HealthConfig struct {
	// FailureThreshold is the number of consecutive connection failures
	// that evicts a database. Zero uses the default of 1: a connection
	// failure is a strong signal, and failover already covers the request
	// that discovered it.
	FailureThreshold int
	// Cooldown is how long an evicted database stays out of selection.
	// Zero uses the default of 30s.
	Cooldown time.Duration
	// CheckInterval, when positive, starts a background goroutine that
	// pings every registered database on this interval, evicting failures
	// and reinstating recovered databases before traffic discovers them.
	// The goroutine stops on Close. Zero (the default) disables background
	// checking; on-failure eviction still applies.
	CheckInterval time.Duration
	// CheckTimeout bounds each background ping. Zero uses 5s.
	CheckTimeout time.Duration
	// CircuitBreaker configures the per-database circuit breaker consulted
	// during selection and recorded on every routed operation. The zero
	// value uses squealx.NewCircuitBreaker's defaults. Only connection /
	// transient errors count as breaker failures; other errors are neutral.
	CircuitBreaker squealx.CircuitBreakerConfig
	// DisableCircuitBreaker turns the per-database breakers off, leaving
	// health eviction as the only selection gate.
	DisableCircuitBreaker bool
}

func (c HealthConfig) normalized() HealthConfig {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 1
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 30 * time.Second
	}
	if c.CheckTimeout <= 0 {
		c.CheckTimeout = 5 * time.Second
	}
	return c
}

// Options is the config for dbResolver.
type Options struct {
	masterDBs       []*squealx.DB
	replicaDBs      []*squealx.DB
	defaultDB       *squealx.DB
	loadBalancer    LoadBalancer
	fileLoader      *squealx.FileLoader
	readWritePolicy ReadWritePolicy
	health          HealthConfig
	multiMaster     bool
	stickyWindow    time.Duration
}

// OptionFunc is a function that configures a Options.
type OptionFunc func(*Options)

// WithReplicaDBs sets the replica (read) databases. Replicas serve reads;
// they never receive writes.
func WithReplicaDBs(dbs ...*squealx.DB) OptionFunc {
	return func(opt *Options) { opt.replicaDBs = dbs }
}

// WithMasterDBs sets the primary databases.
//
// Write routing is single-primary by default: writes always go to the first
// master, and additional masters are standbys that receive no writes. This
// avoids split-brain writes to several primaries that may not replicate to
// each other. Pass WithMultiMaster(true) only for a genuine multi-primary
// topology (for example Galera or bidirectional replication) where any
// master may accept any write; writes are then load-balanced across healthy
// masters, but a write that fails after being sent is still never replayed
// to another master, because its outcome is ambiguous.
func WithMasterDBs(dbs ...*squealx.DB) OptionFunc {
	return func(opt *Options) { opt.masterDBs = dbs }
}

// WithMultiMaster explicitly opts in to load-balancing writes across all
// masters. See WithMasterDBs for the split-brain warning. The default is
// false: single-primary writes to the first master.
func WithMultiMaster(enabled bool) OptionFunc {
	return func(opt *Options) { opt.multiMaster = enabled }
}

// WithDefaultDB sets the fallback database. The default is consulted only
// when no candidate is healthy (or no candidate exists in the requested
// set): the load balancer chooses among healthy candidates first, so a
// default never pins all traffic to one database. UseDefault returns it
// directly. A default that is neither master nor replica is registered as
// fallback-only and receives no routed traffic while candidates are healthy.
func WithDefaultDB(db *squealx.DB) OptionFunc {
	return func(opt *Options) { opt.defaultDB = db }
}

// WithReadWritePolicy sets how masters participate in reads and writes:
//
//   - ReadWrite (default): masters accept writes and serve reads as the
//     last resort after replicas.
//   - WriteOnly: masters accept writes only. Reads use replicas, and read
//     failover never falls through to a master, except for explicit sticky /
//     read-your-writes contexts and an explicitly configured default
//     fallback database.
//   - ReadOnly: masters serve reads (after replicas) and writes are
//     rejected with ErrReadOnly.
func WithReadWritePolicy(policy ReadWritePolicy) OptionFunc {
	return func(opt *Options) { opt.readWritePolicy = policy }
}

// WithLoadBalancer sets the load balancer used to pick among healthy
// candidates. The default is random selection.
func WithLoadBalancer(loadBalancer LoadBalancer) OptionFunc {
	return func(opt *Options) { opt.loadBalancer = loadBalancer }
}

// WithFileLoader sets the query file loader.
func WithFileLoader(fileLoader *squealx.FileLoader) OptionFunc {
	return func(opt *Options) { opt.fileLoader = fileLoader }
}

// WithHealthConfig sets failure-eviction, background health-check, and
// per-database circuit-breaker behavior. See HealthConfig.
func WithHealthConfig(config HealthConfig) OptionFunc {
	return func(opt *Options) { opt.health = config }
}

// WithStickyReadWindow enables read-your-writes stickiness: for the given
// duration after any successful write routed through this resolver, reads
// are served by the primary instead of replicas, covering typical replica
// replication lag. The window is resolver-wide; for per-request stickiness
// use WithStickyReads on the context instead. Zero disables it.
func WithStickyReadWindow(window time.Duration) OptionFunc {
	return func(opt *Options) { opt.stickyWindow = window }
}
