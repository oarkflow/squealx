package dbresolver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/squealx"
)

// Sentinel errors returned by the resolver. Match them with errors.Is.
var (
	// ErrNoPrimaryDB is returned by New when no master (and no default to
	// promote) is configured.
	ErrNoPrimaryDB = errors.New("dbresolver: no primary database")
	// ErrInvalidReadWritePolicy is returned by New for an unknown policy.
	ErrInvalidReadWritePolicy = errors.New("dbresolver: invalid read/write policy")
	// ErrNoDBToRead is returned when no candidate database exists for a read.
	ErrNoDBToRead = errors.New("dbresolver: no database to read")
	// ErrNoHealthyDB is returned when candidates exist but every one is
	// evicted or circuit-broken and no default fallback is available. It
	// wraps ErrNoDBToRead for read selection.
	ErrNoHealthyDB = errors.New("dbresolver: no healthy database")
	// ErrReadOnly is returned for writes under the ReadOnly policy.
	ErrReadOnly = errors.New("dbresolver: resolver is read-only")
	// ErrDuplicateDB is returned when a different database is registered
	// under an ID that is already taken.
	ErrDuplicateDB = errors.New("dbresolver: duplicate database id")
	// ErrEmptyDBID is returned when registering a database with no ID.
	ErrEmptyDBID = errors.New("dbresolver: database id is empty")
	// ErrNilDB is returned when registering a nil database.
	ErrNilDB = errors.New("dbresolver: database is nil")
	// ErrDBNotFound is returned by Use for an unregistered ID.
	ErrDBNotFound = errors.New("dbresolver: database not found")
	// ErrNoDefaultDB is returned by UseDefault when no default is set.
	ErrNoDefaultDB = errors.New("dbresolver: no default database set")
	// ErrResolverClosed is returned by registration after Close.
	ErrResolverClosed = errors.New("dbresolver: resolver is closed")
)

// Unexported aliases kept for in-package callers/tests.
var (
	errNoPrimaryDB            = ErrNoPrimaryDB
	errInvalidReadWritePolicy = ErrInvalidReadWritePolicy
	errNoDBToRead             = ErrNoDBToRead
)

// ReadWritePolicy is the read/write policy for the primary databases. See
// WithReadWritePolicy for the semantics of each value.
type ReadWritePolicy string

// ReadWritePolicies.
const (
	ReadWrite ReadWritePolicy = "read-write"
	ReadOnly  ReadWritePolicy = "read-only"
	WriteOnly ReadWritePolicy = "write-only"
)

var validReadWritePolicies = map[ReadWritePolicy]struct{}{
	ReadWrite: {},
	WriteOnly: {},
	ReadOnly:  {},
}

// Config is the config of primary databases.
type Config struct {
	DBs             []*squealx.DB
	DefaultDB       *squealx.DB
	ReadWritePolicy ReadWritePolicy
}

// DBResolver chooses one of databases and then executes a query.
// This supposed to be aligned with sqlx.DB.
// Some functions which must select from multiple database are only available for the primary DBResolver
// or the first primary DBResolver (if using multi-primary). For example, `DriverName()`, `Unsafe()`.
type DBResolver interface {
	Begin() (squealx.SQLTx, error)
	BeginTx(ctx context.Context, opts *sql.TxOptions) (squealx.SQLTx, error)
	BeginTxx(ctx context.Context, opts *sql.TxOptions) (*squealx.Tx, error)
	Beginx() (*squealx.Tx, error)
	BindNamed(query string, arg any) (string, []any, error)
	Close() error
	Use(db string) (*squealx.DB, error)
	Register(db *squealx.DB, useAsDefault bool)
	RegisterMaster(db *squealx.DB, useAsDefault bool)
	RegisterReplica(db *squealx.DB)
	RegisterRead(db *squealx.DB)
	// Error-returning registration variants. The Register* methods above
	// keep their historical signatures and silently ignore the same
	// errors; prefer these so duplicate/empty IDs are not lost.
	RegisterDB(db *squealx.DB, useAsDefault bool) error
	RegisterMasterDB(db *squealx.DB, useAsDefault bool) error
	RegisterReplicaDB(db *squealx.DB) error
	RegisterReadDB(db *squealx.DB) error
	HealthStatus() []DBHealthStatus
	GetDB(ctx context.Context, dbs []string) *squealx.DB
	ResolveDB(ctx context.Context, dbs []string) (*squealx.DB, error)
	Conn(ctx context.Context) (squealx.SQLConn, error)
	Connx(ctx context.Context) (*squealx.Conn, error)
	Driver() driver.Driver
	DriverName() string

	ExecWithReturn(query string, args any) error
	LazyExec(query string) func(args ...any) (sql.Result, error)
	LazyExecWithReturn(query string) func(args any) error
	LazySelect(query string) func(dest any, args ...any) error

	Exec(query string, args ...any) (sql.Result, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	Get(dest any, query string, args ...any) error
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	MapperFunc(mf func(string) string)
	MustBegin() *squealx.Tx
	MustBeginTx(ctx context.Context, opts *sql.TxOptions) *squealx.Tx
	MustExec(query string, args ...any) sql.Result
	MustExecContext(ctx context.Context, query string, args ...any) sql.Result
	NamedExec(query string, arg any) (sql.Result, error)
	NamedExecContext(ctx context.Context, query string, arg any) (sql.Result, error)
	NamedQuery(query string, arg any) (*squealx.Rows, error)
	NamedQueryContext(ctx context.Context, query string, arg any) (*squealx.Rows, error)
	Ping() error
	PingContext(ctx context.Context) error
	Prepare(query string) (Stmt, error)
	PrepareContext(ctx context.Context, query string) (Stmt, error)
	PrepareNamed(query string) (NamedStmt, error)
	PrepareNamedContext(ctx context.Context, query string) (NamedStmt, error)
	Preparex(query string) (Stmt, error)
	PreparexContext(ctx context.Context, query string) (Stmt, error)
	Query(query string, args ...any) (squealx.SQLRows, error)
	QueryContext(ctx context.Context, query string, args ...any) (squealx.SQLRows, error)
	QueryRow(query string, args ...any) squealx.SQLRow
	QueryRowContext(ctx context.Context, query string, args ...any) squealx.SQLRow
	QueryRowx(query string, args ...any) *squealx.Row
	QueryRowxContext(ctx context.Context, query string, args ...any) *squealx.Row
	Queryx(query string, args ...any) (*squealx.Rows, error)
	QueryxContext(ctx context.Context, query string, args ...any) (*squealx.Rows, error)
	Rebind(query string) string
	Select(dest any, query string, args ...any) error
	NamedSelect(dest any, query string, args any) error
	NamedGet(dest any, query string, args any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	SetConnMaxIdleTime(d time.Duration)
	SetConnMaxLifetime(d time.Duration)
	SetMaxIdleConns(n int)
	SetMaxOpenConns(n int)
	Stats() sql.DBStats
	Unsafe() *squealx.DB
	MasterDBs() []*squealx.DB
	ReplicaDBs() []*squealx.DB
	ReadDBs() []*squealx.DB
	LoadBalancer() LoadBalancer
	GetQuery(string) *squealx.Query
	Paginate(query string, result any, paging squealx.Paging, params ...map[string]any) squealx.PaginatedResponse
	SetDefaultDB(db string)
	UseDefault() (*squealx.DB, error)
	UseBefore(hooks ...squealx.Hook)
	WithHooks(hooks ...any)
	UseAfter(hooks ...squealx.Hook)
	UseOnError(onError ...squealx.ErrorHook)
}

type dbResolver struct {
	masters      []string
	replicas     []string
	readDBs      []string
	dbs          map[string]*squealx.DB
	states       map[string]*dbState
	defaultDB    string
	policy       ReadWritePolicy
	loadBalancer LoadBalancer
	queryLoader  *squealx.FileLoader
	health       HealthConfig
	multiMaster  bool
	stickyWindow time.Duration
	lastWrite    atomic.Int64
	closed       atomic.Bool
	closeOnce    sync.Once
	stopHealth   chan struct{}
	healthWG     sync.WaitGroup
	mu           sync.RWMutex
}

var _ DBResolver = (*dbResolver)(nil)

func appendUnique(ids []string, id string) []string {
	for _, existing := range ids {
		if existing == id {
			return ids
		}
	}
	return append(ids, id)
}

func (r *dbResolver) snapshotDBs() []*squealx.DB {
	r.mu.RLock()
	defer r.mu.RUnlock()
	dbs := make([]*squealx.DB, 0, len(r.dbs))
	for _, db := range r.dbs {
		if db != nil {
			dbs = append(dbs, db)
		}
	}
	return dbs
}

// New creates a new DBResolver and returns it.
//
// A master is required (a lone default database is promoted to master).
// Nil databases, empty IDs, and two different databases sharing one ID are
// rejected. Reads are load-balanced across healthy replicas, failing over
// to another healthy replica and only then to the primary; writes go to the
// single first master unless WithMultiMaster(true) opts in to multi-primary
// writes. The default database is a fallback for when no candidate is
// healthy, never a pin. See WithReadWritePolicy, WithHealthConfig, and
// WithStickyReadWindow for the remaining semantics.
func New(opts ...OptionFunc) (DBResolver, error) {
	options := &Options{}
	for _, opt := range opts {
		opt(options)
	}
	if options.loadBalancer == nil {
		options.loadBalancer = NewRandomLoadBalancer()
	}
	if len(options.masterDBs) == 0 && options.defaultDB != nil {
		options.masterDBs = append(options.masterDBs, options.defaultDB)
	}
	if len(options.masterDBs) == 0 {
		return nil, ErrNoPrimaryDB
	}
	if options.readWritePolicy == "" {
		options.readWritePolicy = ReadWrite
	}
	if _, ok := validReadWritePolicies[options.readWritePolicy]; !ok {
		return nil, ErrInvalidReadWritePolicy
	}

	r := &dbResolver{
		dbs:          make(map[string]*squealx.DB),
		states:       make(map[string]*dbState),
		loadBalancer: options.loadBalancer,
		queryLoader:  options.fileLoader,
		policy:       options.readWritePolicy,
		health:       options.health.normalized(),
		multiMaster:  options.multiMaster,
		stickyWindow: options.stickyWindow,
	}
	register := func(db *squealx.DB) error {
		if db == nil {
			return ErrNilDB
		}
		if db.ID == "" {
			return ErrEmptyDBID
		}
		if existing, ok := r.dbs[db.ID]; ok {
			if existing != db {
				return fmt.Errorf("%w: %q", ErrDuplicateDB, db.ID)
			}
			return nil
		}
		r.dbs[db.ID] = db
		r.stateLocked(db.ID)
		return nil
	}
	for _, db := range options.masterDBs {
		if err := register(db); err != nil {
			return nil, err
		}
		r.masters = appendUnique(r.masters, db.ID)
	}
	for _, db := range options.replicaDBs {
		if err := register(db); err != nil {
			return nil, err
		}
		r.replicas = appendUnique(r.replicas, db.ID)
		r.readDBs = appendUnique(r.readDBs, db.ID)
	}
	if r.policy != WriteOnly {
		for _, id := range r.masters {
			r.readDBs = appendUnique(r.readDBs, id)
		}
	}
	if options.defaultDB != nil {
		if err := register(options.defaultDB); err != nil {
			return nil, err
		}
		r.defaultDB = options.defaultDB.ID
	}
	r.startHealthChecker()
	return r, nil
}

func MustNew(opts ...OptionFunc) DBResolver {
	db, err := New(opts...)
	if err != nil {
		panic(err)
	}
	return db
}

func (r *dbResolver) dbsFor(ids []string) []*squealx.DB {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var dbs []*squealx.DB
	for _, id := range ids {
		if db, ok := r.dbs[id]; ok {
			dbs = append(dbs, db)
		}
	}
	return dbs
}

func (r *dbResolver) MasterDBs() []*squealx.DB {
	r.mu.RLock()
	ids := append([]string(nil), r.masters...)
	r.mu.RUnlock()
	return r.dbsFor(ids)
}

func (r *dbResolver) ReplicaDBs() []*squealx.DB {
	r.mu.RLock()
	ids := append([]string(nil), r.replicas...)
	r.mu.RUnlock()
	return r.dbsFor(ids)
}

func (r *dbResolver) ReadDBs() []*squealx.DB {
	r.mu.RLock()
	ids := append([]string(nil), r.readDBs...)
	r.mu.RUnlock()
	return r.dbsFor(ids)
}

func (r *dbResolver) WithHooks(hooks ...any) {
	for _, db := range r.snapshotDBs() {
		db.Use(hooks...)
	}
}

func (r *dbResolver) UseBefore(hooks ...squealx.Hook) {
	for _, db := range r.snapshotDBs() {
		db.UseBefore(hooks...)
	}
}

func (r *dbResolver) UseAfter(hooks ...squealx.Hook) {
	for _, db := range r.snapshotDBs() {
		db.UseAfter(hooks...)
	}
}

func (r *dbResolver) UseOnError(onError ...squealx.ErrorHook) {
	for _, db := range r.snapshotDBs() {
		db.UseOnError(onError...)
	}
}

func (r *dbResolver) LoadBalancer() LoadBalancer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.loadBalancer
}

func (r *dbResolver) roleIDs() (masters, reads []string) {
	r.mu.RLock()
	masters = append([]string(nil), r.masters...)
	reads = append([]string(nil), r.readDBs...)
	r.mu.RUnlock()
	return masters, reads
}

func (r *dbResolver) firstMaster() *squealx.DB {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.masters) == 0 {
		return nil
	}
	return r.dbs[r.masters[0]]
}

// orderedCandidates returns the failover sequence for a candidate ID set:
// healthy candidates first (load-balancer choice first, the rest in
// registration order), evicted/circuit-broken candidates excluded. When no
// candidate is healthy, the default database is the sole fallback if it
// belongs to the set; otherwise ErrNoHealthyDB (wrapping ErrNoDBToRead) is
// returned. An empty/unknown candidate set yields ErrNoDBToRead.
func (r *dbResolver) orderedCandidates(ctx context.Context, candidates []string) ([]*squealx.DB, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := time.Now()
	r.mu.RLock()
	valid := make([]string, 0, len(candidates))
	seen := make(map[string]struct{}, len(candidates))
	for _, id := range candidates {
		if _, dup := seen[id]; dup {
			continue
		}
		if _, ok := r.dbs[id]; ok {
			valid = append(valid, id)
			seen[id] = struct{}{}
		}
	}
	if len(valid) == 0 {
		r.mu.RUnlock()
		return nil, ErrNoDBToRead
	}
	healthy := make([]string, 0, len(valid))
	for _, id := range valid {
		if r.states[id].healthyAt(now) {
			healthy = append(healthy, id)
		}
	}
	if len(healthy) == 0 {
		if r.defaultDB != "" {
			if _, ok := seen[r.defaultDB]; ok {
				db := r.dbs[r.defaultDB]
				r.mu.RUnlock()
				return []*squealx.DB{db}, nil
			}
		}
		r.mu.RUnlock()
		return nil, fmt.Errorf("%w: %w", ErrNoHealthyDB, ErrNoDBToRead)
	}
	// The load balancer is caller-supplied code; run it without holding the
	// resolver lock so it may safely inspect the resolver.
	healthyCopy := append([]string(nil), healthy...)
	r.mu.RUnlock()
	chosen := r.loadBalancer.Select(ctx, healthyCopy)
	r.mu.RLock()
	defer r.mu.RUnlock()
	ordered := make([]*squealx.DB, 0, len(healthy))
	if db, ok := r.dbs[chosen]; ok {
		for _, id := range healthy {
			if id == chosen {
				ordered = append(ordered, db)
				break
			}
		}
	}
	for _, id := range healthy {
		if id != chosen {
			ordered = append(ordered, r.dbs[id])
		}
	}
	return ordered, nil
}

// attempt runs op against one database under its circuit breaker, recording
// health. admitted=false means the breaker rejected the call before op ran
// (safe to try another database, even for writes).
func attempt[T any](r *dbResolver, db *squealx.DB, op func(*squealx.DB) (T, error)) (value T, err error, admitted bool) {
	var lease *squealx.CircuitLease
	if breaker := r.breakerFor(db.ID); breaker != nil {
		lease, err = breaker.Acquire()
		if err != nil {
			return value, err, false
		}
	}
	value, err = op(db)
	if lease != nil {
		lease.Done(err)
	}
	switch {
	case err == nil:
		r.markSuccess(db.ID)
	case isDBConnectionError(err):
		r.markFailure(db.ID, err)
	}
	return value, err, true
}

// executeRead runs a read with failover: healthy replicas (and other
// non-master read databases) first, then — policy permitting — the primary.
// Sticky contexts read the primary first and fail over to replicas. Only
// connection errors fail over; a query error is returned as-is. Note that
// for Query/Queryx the connection error must surface before rows are
// returned; errors during row iteration cannot fail over.
func executeRead[T any](r *dbResolver, ctx context.Context, filter func(*squealx.DB) bool, op func(*squealx.DB) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	masters, reads := r.roleIDs()
	masterSet := make(map[string]struct{}, len(masters))
	for _, id := range masters {
		masterSet[id] = struct{}{}
	}
	var replicaTier, masterTier []string
	for _, id := range reads {
		if _, isMaster := masterSet[id]; isMaster {
			masterTier = append(masterTier, id)
		} else {
			replicaTier = append(replicaTier, id)
		}
	}
	// Masters not in the read set (WriteOnly) join the master tier only for
	// sticky reads; ordinary failover must not read a write-only primary.
	sticky := r.stickyActive(ctx)
	if sticky {
		masterTier = masters
	}
	tiers := [][]string{replicaTier, masterTier}
	if sticky {
		tiers = [][]string{masterTier, replicaTier}
	} else if r.policy == WriteOnly {
		tiers = [][]string{replicaTier}
	}

	var lastErr error
	tried := make(map[string]struct{})
	for _, tier := range tiers {
		if len(tier) == 0 {
			continue
		}
		ordered, err := r.orderedCandidates(ctx, tier)
		if err != nil {
			if lastErr == nil {
				lastErr = err
			}
			continue
		}
		for _, db := range ordered {
			if _, dup := tried[db.ID]; dup {
				continue
			}
			if filter != nil && !filter(db) {
				continue
			}
			tried[db.ID] = struct{}{}
			value, err, admitted := attempt(r, db, op)
			if err == nil {
				return value, nil
			}
			lastErr = err
			if admitted && !isDBConnectionError(err) {
				return zero, err
			}
		}
	}
	// Final fallback: an explicitly configured default database that no tier
	// could serve from (including a fallback-only default in no tier). This
	// is the one case where the default receives routed reads.
	if lastErr != nil {
		r.mu.RLock()
		defaultDB := r.dbs[r.defaultDB]
		r.mu.RUnlock()
		if defaultDB != nil {
			if _, dup := tried[defaultDB.ID]; !dup && (filter == nil || filter(defaultDB)) {
				value, err, admitted := attempt(r, defaultDB, op)
				if err == nil {
					return value, nil
				}
				if admitted && !isDBConnectionError(err) {
					return zero, err
				}
				lastErr = err
			}
		}
		return zero, lastErr
	}
	return zero, ErrNoDBToRead
}

func readWithFailover[T any](r *dbResolver, ctx context.Context, op func(*squealx.DB) (T, error)) (T, error) {
	return executeRead(r, ctx, nil, op)
}

// executeWrite runs a write against the single primary (or, with
// multi-master opt-in, a load-balanced healthy master). A write that was
// sent and failed is never replayed to another master — its outcome is
// ambiguous. Failover happens only when a circuit breaker rejects the call
// before it runs. Successful writes arm the sticky-read window.
func executeWrite[T any](r *dbResolver, ctx context.Context, filter func(*squealx.DB) bool, op func(*squealx.DB) (T, error)) (T, error) {
	return executeWriteMode(r, ctx, filter, true, op)
}

// executeWriteMode is executeWrite with control over arming the sticky-read
// window (Begin/Conn do not themselves write).
func executeWriteMode[T any](r *dbResolver, ctx context.Context, filter func(*squealx.DB) bool, note bool, op func(*squealx.DB) (T, error)) (T, error) {
	var zero T
	if r.policy == ReadOnly {
		return zero, ErrReadOnly
	}
	if ctx == nil {
		ctx = context.Background()
	}
	masters, _ := r.roleIDs()
	if len(masters) == 0 {
		return zero, ErrNoPrimaryDB
	}
	candidates := masters[:1]
	if r.multiMaster {
		candidates = masters
	}
	ordered, err := r.orderedCandidates(ctx, candidates)
	if err != nil {
		// No healthy master and no default fallback: still attempt the
		// primary rather than refusing writes outright; its breaker (in
		// attempt) remains the gate.
		if primary := r.firstMaster(); primary != nil && (filter == nil || filter(primary)) {
			ordered = []*squealx.DB{primary}
		} else {
			return zero, err
		}
	}
	var lastErr error
	for _, db := range ordered {
		if filter != nil && !filter(db) {
			continue
		}
		value, err, admitted := attempt(r, db, op)
		if err == nil {
			if note {
				r.noteWrite()
			}
			return value, nil
		}
		lastErr = err
		if admitted {
			return zero, err
		}
		// Breaker rejected before execution: safe to try the next master
		// (multi-master only; single-primary has no next).
	}
	if lastErr != nil {
		return zero, lastErr
	}
	return zero, ErrNoPrimaryDB
}

func (r *dbResolver) resolveWrite(ctx context.Context) (*squealx.DB, error) {
	if r.policy == ReadOnly {
		return nil, ErrReadOnly
	}
	masters, _ := r.roleIDs()
	if len(masters) == 0 {
		return nil, ErrNoPrimaryDB
	}
	candidates := masters[:1]
	if r.multiMaster {
		candidates = masters
	}
	ordered, err := r.orderedCandidates(ctx, candidates)
	if err != nil {
		if primary := r.firstMaster(); primary != nil {
			return primary, nil
		}
		return nil, err
	}
	return ordered[0], nil
}

func (r *dbResolver) resolveRead(ctx context.Context) (*squealx.DB, error) {
	_, reads := r.roleIDs()
	ordered, err := r.orderedCandidates(ctx, reads)
	if err != nil {
		return nil, err
	}
	return ordered[0], nil
}

func (r *dbResolver) GetDB(ctx context.Context, dbs []string) *squealx.DB {
	db, _ := r.ResolveDB(ctx, dbs)
	return db
}

// ResolveDB selects a database from the candidate IDs without panicking:
// the load balancer chooses among healthy candidates; the default database
// is used only as a fallback when no candidate is healthy, and only when it
// belongs to the candidate set, so a default replica can never receive a
// write by accident.
func (r *dbResolver) ResolveDB(ctx context.Context, candidates []string) (*squealx.DB, error) {
	ordered, err := r.orderedCandidates(ctx, candidates)
	if err != nil {
		return nil, err
	}
	return ordered[0], nil
}

// SetDefaultDB sets the fallback database by ID. An unknown ID is ignored;
// an empty ID clears the default.
func (r *dbResolver) SetDefaultDB(db string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if db == "" {
		r.defaultDB = ""
		return
	}
	if _, exists := r.dbs[db]; exists {
		r.defaultDB = db
	}
}

func (r *dbResolver) UseDefault() (*squealx.DB, error) {
	r.mu.RLock()
	defaultDB := r.defaultDB
	r.mu.RUnlock()
	if defaultDB == "" {
		return nil, ErrNoDefaultDB
	}
	return r.Use(defaultDB)
}

func (r *dbResolver) Use(db string) (*squealx.DB, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if found, exists := r.dbs[db]; exists {
		return found, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrDBNotFound, db)
}

func (r *dbResolver) getDB(id string) (*squealx.DB, error) {
	if id == "" {
		return nil, ErrEmptyDBID
	}
	return r.Use(id)
}

// registerLocked validates and records a database. Re-registering the same
// *squealx.DB under its own ID is a no-op; a different database under a
// taken ID is ErrDuplicateDB.
func (r *dbResolver) registerLocked(db *squealx.DB) error {
	if r.closed.Load() {
		return ErrResolverClosed
	}
	if db == nil {
		return ErrNilDB
	}
	if db.ID == "" {
		return ErrEmptyDBID
	}
	if existing, ok := r.dbs[db.ID]; ok {
		if existing != db {
			return fmt.Errorf("%w: %q", ErrDuplicateDB, db.ID)
		}
		return nil
	}
	r.dbs[db.ID] = db
	r.stateLocked(db.ID)
	return nil
}

// RegisterDB registers a database without a read/write role (usable via Use
// and as a default fallback). See RegisterMasterDB/RegisterReplicaDB for
// routed roles.
func (r *dbResolver) RegisterDB(db *squealx.DB, useAsDefault bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.registerLocked(db); err != nil {
		return err
	}
	if useAsDefault {
		r.defaultDB = db.ID
	}
	return nil
}

// RegisterMasterDB registers a primary. Under the default single-primary
// routing, masters after the first are standbys for writes (they still
// serve reads unless the policy is WriteOnly).
func (r *dbResolver) RegisterMasterDB(db *squealx.DB, useAsDefault bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.registerLocked(db); err != nil {
		return err
	}
	r.masters = appendUnique(r.masters, db.ID)
	if r.policy != WriteOnly {
		r.readDBs = appendUnique(r.readDBs, db.ID)
	}
	if useAsDefault {
		r.defaultDB = db.ID
	}
	return nil
}

// RegisterReplicaDB registers a replica and adds it to the read set, so it
// immediately participates in read load-balancing and failover.
func (r *dbResolver) RegisterReplicaDB(db *squealx.DB) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.registerLocked(db); err != nil {
		return err
	}
	r.replicas = appendUnique(r.replicas, db.ID)
	r.readDBs = appendUnique(r.readDBs, db.ID)
	return nil
}

// RegisterReadDB registers a database in the read set without marking it a
// replica.
func (r *dbResolver) RegisterReadDB(db *squealx.DB) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.registerLocked(db); err != nil {
		return err
	}
	r.readDBs = appendUnique(r.readDBs, db.ID)
	return nil
}

// Register is RegisterDB with the historical signature; errors (nil,
// empty or duplicate ID, closed resolver) are silently ignored. Prefer
// RegisterDB.
func (r *dbResolver) Register(db *squealx.DB, useAsDefault bool) {
	_ = r.RegisterDB(db, useAsDefault)
}

// RegisterMaster is RegisterMasterDB with the historical signature; errors
// are silently ignored. Prefer RegisterMasterDB.
func (r *dbResolver) RegisterMaster(db *squealx.DB, useAsDefault bool) {
	_ = r.RegisterMasterDB(db, useAsDefault)
}

// RegisterReplica is RegisterReplicaDB with the historical signature; the
// replica joins the read set. Errors are silently ignored; prefer
// RegisterReplicaDB.
func (r *dbResolver) RegisterReplica(db *squealx.DB) {
	_ = r.RegisterReplicaDB(db)
}

// RegisterRead is RegisterReadDB with the historical signature; errors are
// silently ignored. Prefer RegisterReadDB.
func (r *dbResolver) RegisterRead(db *squealx.DB) {
	_ = r.RegisterReadDB(db)
}

// resetSliceDest truncates a *slice destination before a failover retry so
// rows scanned by the failed attempt are not duplicated.
func resetSliceDest(dest any) {
	v := reflect.ValueOf(dest)
	if v.Kind() == reflect.Pointer && !v.IsNil() && v.Elem().Kind() == reflect.Slice {
		v.Elem().SetLen(0)
	}
}

// Begin chooses a primary database and starts a transaction.
func (r *dbResolver) Begin() (squealx.SQLTx, error) {
	return executeWriteMode(r, context.Background(), nil, false, func(db *squealx.DB) (squealx.SQLTx, error) {
		return db.Begin()
	})
}

// BeginTx chooses a primary database and starts a transaction.
func (r *dbResolver) BeginTx(ctx context.Context, opts *sql.TxOptions) (squealx.SQLTx, error) {
	return executeWriteMode(r, ctx, nil, false, func(db *squealx.DB) (squealx.SQLTx, error) {
		return db.BeginTx(ctx, opts)
	})
}

// BeginTxx chooses a primary database and begins a transaction.
func (r *dbResolver) BeginTxx(ctx context.Context, opts *sql.TxOptions) (*squealx.Tx, error) {
	return executeWriteMode(r, ctx, nil, false, func(db *squealx.DB) (*squealx.Tx, error) {
		return db.BeginTxx(ctx, opts)
	})
}

// Beginx chooses a primary database and begins a transaction.
func (r *dbResolver) Beginx() (*squealx.Tx, error) {
	return executeWriteMode(r, context.Background(), nil, false, func(db *squealx.DB) (*squealx.Tx, error) {
		return db.Beginx()
	})
}

// BindNamed binds a query using the primary's bindvar type.
func (r *dbResolver) BindNamed(query string, arg any) (string, []any, error) {
	db := r.firstMaster()
	if db == nil {
		return "", nil, ErrNoPrimaryDB
	}
	return db.BindNamed(query, arg)
}

func (r *dbResolver) Paginate(query string, result any, paging squealx.Paging, params ...map[string]any) squealx.PaginatedResponse {
	query = r.GetQueryString(query)
	pages, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (*squealx.Pagination, error) {
		p := &squealx.Param{DB: db, Query: query, Paging: &paging}
		if len(params) > 0 {
			p.Param = params[0]
		}
		return squealx.Pages(p, result)
	})
	if err != nil {
		return squealx.PaginatedResponse{Error: err}
	}
	return squealx.PaginatedResponse{Items: result, Pagination: pages}
}

// Close stops the background health checker (if any) and closes all
// registered databases. It is idempotent: later calls return nil.
func (r *dbResolver) Close() error {
	var err error
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		if r.stopHealth != nil {
			close(r.stopHealth)
			r.healthWG.Wait()
		}
		var errs []error
		for _, db := range r.snapshotDBs() {
			if db.SQLDB == nil {
				continue
			}
			if closeErr := db.Close(); closeErr != nil {
				errs = append(errs, closeErr)
			}
		}
		err = errors.Join(errs...)
	})
	return err
}

// Conn chooses a primary database and returns a connection.
func (r *dbResolver) Conn(ctx context.Context) (squealx.SQLConn, error) {
	return executeWriteMode(r, ctx, nil, false, func(db *squealx.DB) (squealx.SQLConn, error) {
		return db.Conn(ctx)
	})
}

// Connx chooses a primary database and returns a connection.
func (r *dbResolver) Connx(ctx context.Context) (*squealx.Conn, error) {
	return executeWriteMode(r, ctx, nil, false, func(db *squealx.DB) (*squealx.Conn, error) {
		return db.Connx(ctx)
	})
}

// Driver returns the primary's driver, or nil when there is no primary.
func (r *dbResolver) Driver() driver.Driver {
	db := r.firstMaster()
	if db == nil || db.SQLDB == nil {
		return nil
	}
	return db.Driver()
}

// DriverName returns the primary's driver name, or "" when there is none.
func (r *dbResolver) DriverName() string {
	db := r.firstMaster()
	if db == nil {
		return ""
	}
	return db.DriverName()
}

func (r *dbResolver) GetQuery(query string) *squealx.Query {
	if r.queryLoader != nil {
		return r.queryLoader.GetQuery(query)
	}
	return nil
}

func (r *dbResolver) GetQueryString(query string) string {
	q := r.GetQuery(query)
	if q == nil {
		return query
	}
	return q.Query
}

// Exec chooses a primary database and executes a query without returning rows.
func (r *dbResolver) Exec(query string, args ...any) (sql.Result, error) {
	query = r.GetQueryString(query)
	if squealx.IsNamedQuery(query) && len(args) > 0 {
		return r.NamedExec(query, args[0])
	}
	return executeWrite(r, context.Background(), nil, func(db *squealx.DB) (sql.Result, error) {
		return db.Exec(query, args...)
	})
}

// ExecContext chooses a primary database and executes a query.
func (r *dbResolver) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	query = r.GetQueryString(query)
	if squealx.IsNamedQuery(query) && len(args) > 0 {
		return r.NamedExecContext(ctx, query, args[0])
	}
	return executeWrite(r, ctx, nil, func(db *squealx.DB) (sql.Result, error) {
		return db.ExecContext(ctx, query, args...)
	})
}

// Get chooses a readable database and scans one row, failing over on
// connection errors (replica to replica to primary).
func (r *dbResolver) Get(dest any, query string, args ...any) error {
	query = r.GetQueryString(query)
	_, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (struct{}, error) {
		return struct{}{}, db.Get(dest, query, args...)
	})
	return err
}

// GetContext is Get with a context; a sticky context reads the primary.
func (r *dbResolver) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	query = r.GetQueryString(query)
	_, err := readWithFailover(r, ctx, func(db *squealx.DB) (struct{}, error) {
		return struct{}{}, db.GetContext(ctx, dest, query, args...)
	})
	return err
}

// MapperFunc sets the mapper function for all databases.
func (r *dbResolver) MapperFunc(mf func(string) string) {
	for _, db := range r.snapshotDBs() {
		db.MapperFunc(mf)
	}
}

// MustBegin starts a transaction on the primary or panics.
func (r *dbResolver) MustBegin() *squealx.Tx {
	tx, err := r.Beginx()
	if err != nil {
		panic(err)
	}
	return tx
}

// MustBeginTx starts a transaction on the primary or panics.
func (r *dbResolver) MustBeginTx(ctx context.Context, opts *sql.TxOptions) *squealx.Tx {
	tx, err := r.BeginTxx(ctx, opts)
	if err != nil {
		panic(err)
	}
	return tx
}

// MustExec executes on the primary or panics.
func (r *dbResolver) MustExec(query string, args ...any) sql.Result {
	result, err := r.Exec(query, args...)
	if err != nil {
		panic(err)
	}
	return result
}

// MustExecContext executes on the primary or panics.
func (r *dbResolver) MustExecContext(ctx context.Context, query string, args ...any) sql.Result {
	result, err := r.ExecContext(ctx, query, args...)
	if err != nil {
		panic(err)
	}
	return result
}

// NamedExec chooses a primary database and executes a named query.
func (r *dbResolver) NamedExec(query string, arg any) (sql.Result, error) {
	query = r.GetQueryString(query)
	return executeWrite(r, context.Background(), nil, func(db *squealx.DB) (sql.Result, error) {
		return db.NamedExec(query, arg)
	})
}

// NamedExecContext chooses a primary database and executes a named query.
func (r *dbResolver) NamedExecContext(ctx context.Context, query string, arg any) (sql.Result, error) {
	query = r.GetQueryString(query)
	return executeWrite(r, ctx, nil, func(db *squealx.DB) (sql.Result, error) {
		return db.NamedExecContext(ctx, query, arg)
	})
}

// NamedQuery chooses a readable database and executes a named query.
func (r *dbResolver) NamedQuery(query string, arg any) (*squealx.Rows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, context.Background(), func(db *squealx.DB) (*squealx.Rows, error) {
		return db.NamedQuery(query, arg)
	})
}

// NamedQueryContext chooses a readable database and executes a named query.
func (r *dbResolver) NamedQueryContext(ctx context.Context, query string, arg any) (*squealx.Rows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, ctx, func(db *squealx.DB) (*squealx.Rows, error) {
		return db.NamedQueryContext(ctx, query, arg)
	})
}

// Ping pings all databases, recording health, and joins any errors.
func (r *dbResolver) Ping() error {
	return r.PingContext(context.Background())
}

// PingContext pings all databases, recording health, and joins any errors.
func (r *dbResolver) PingContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for _, db := range r.snapshotDBs() {
		if db.SQLDB == nil {
			errs = append(errs, fmt.Errorf("%w: %q", ErrNilDB, db.ID))
			continue
		}
		if err := db.PingContext(ctx); err != nil {
			if isDBConnectionError(err) {
				r.markFailure(db.ID, err)
			}
			errs = append(errs, err)
		} else {
			r.markSuccess(db.ID)
		}
	}
	return errors.Join(errs...)
}

// prepareAll prepares query once per unique database across masters and
// read databases. On any failure every already-prepared statement is closed
// before returning the joined error, so partial prepares never leak.
func prepareAll[T any](r *dbResolver, query string, prepare func(*squealx.DB) (T, error), closeStmt func(T) error) (masters, reads []string, masterStmts, replicaStmts map[*squealx.DB]T, err error) {
	masters, reads = r.roleIDs()
	query = r.GetQueryString(query)
	masterStmts = make(map[*squealx.DB]T, len(masters))
	replicaStmts = make(map[*squealx.DB]T, len(reads))
	prepared := make(map[string]T)
	var errs []error
	prepareFor := func(id string) (T, bool) {
		var zero T
		if stmt, ok := prepared[id]; ok {
			return stmt, true
		}
		db, dbErr := r.getDB(id)
		if dbErr != nil {
			errs = append(errs, dbErr)
			return zero, false
		}
		stmt, prepErr := prepare(db)
		if prepErr != nil {
			if isDBConnectionError(prepErr) {
				r.markFailure(id, prepErr)
			}
			errs = append(errs, prepErr)
			return zero, false
		}
		prepared[id] = stmt
		return stmt, true
	}
	for _, id := range masters {
		if stmt, ok := prepareFor(id); ok {
			db, _ := r.getDB(id)
			masterStmts[db] = stmt
		}
	}
	for _, id := range reads {
		if stmt, ok := prepareFor(id); ok {
			db, _ := r.getDB(id)
			replicaStmts[db] = stmt
		}
	}
	if len(errs) > 0 {
		for _, stmt := range prepared {
			if closeErr := closeStmt(stmt); closeErr != nil {
				errs = append(errs, closeErr)
			}
		}
		return nil, nil, nil, nil, errors.Join(errs...)
	}
	return masters, reads, masterStmts, replicaStmts, nil
}

func (r *dbResolver) prepareStmt(ctx context.Context, query string) (Stmt, error) {
	prepare := func(db *squealx.DB) (*squealx.Stmt, error) {
		if ctx != nil {
			return db.PreparexContext(ctx, query)
		}
		return db.Preparex(query)
	}
	masters, reads, masterStmts, replicaStmts, err := prepareAll(r, query, prepare, func(s *squealx.Stmt) error { return s.Close() })
	if err != nil {
		return nil, err
	}
	return &stmt{masters: masters, readReplicas: reads, masterStmts: masterStmts, replicaStmts: replicaStmts, db: r}, nil
}

func (r *dbResolver) prepareNamedStmt(ctx context.Context, query string) (NamedStmt, error) {
	prepare := func(db *squealx.DB) (*squealx.NamedStmt, error) {
		if ctx != nil {
			return db.PrepareNamedContext(ctx, query)
		}
		return db.PrepareNamed(query)
	}
	masters, reads, masterStmts, replicaStmts, err := prepareAll(r, query, prepare, func(s *squealx.NamedStmt) error { return s.Close() })
	if err != nil {
		return nil, err
	}
	return &namedStmt{masters: masters, readReplicas: reads, masterStmts: masterStmts, replicaStmts: replicaStmts, db: r}, nil
}

// Prepare prepares the query on every master and read database. If any
// prepare fails, the statements already prepared are closed.
func (r *dbResolver) Prepare(query string) (Stmt, error) {
	return r.prepareStmt(nil, query)
}

// PrepareContext is Prepare with a context.
func (r *dbResolver) PrepareContext(ctx context.Context, query string) (Stmt, error) {
	return r.prepareStmt(ctx, query)
}

// PrepareNamed prepares a named query on every master and read database,
// closing already-prepared statements on partial failure.
func (r *dbResolver) PrepareNamed(query string) (NamedStmt, error) {
	return r.prepareNamedStmt(nil, query)
}

// PrepareNamedContext is PrepareNamed with a context.
func (r *dbResolver) PrepareNamedContext(ctx context.Context, query string) (NamedStmt, error) {
	return r.prepareNamedStmt(ctx, query)
}

// Preparex is Prepare (sqlx naming).
func (r *dbResolver) Preparex(query string) (Stmt, error) {
	return r.prepareStmt(nil, query)
}

// PreparexContext is PrepareContext (sqlx naming).
func (r *dbResolver) PreparexContext(ctx context.Context, query string) (Stmt, error) {
	return r.prepareStmt(ctx, query)
}

// Query chooses a readable database and executes the query with failover.
func (r *dbResolver) Query(query string, args ...any) (squealx.SQLRows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, context.Background(), func(db *squealx.DB) (squealx.SQLRows, error) {
		return db.Query(query, args...)
	})
}

// QueryContext chooses a readable database and executes the query.
func (r *dbResolver) QueryContext(ctx context.Context, query string, args ...any) (squealx.SQLRows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, ctx, func(db *squealx.DB) (squealx.SQLRows, error) {
		return db.QueryContext(ctx, query, args...)
	})
}

// QueryRow chooses a readable database and returns a row. It never returns
// nil: selection/failover failures come back as an error row.
func (r *dbResolver) QueryRow(query string, args ...any) squealx.SQLRow {
	return r.QueryRowx(query, args...)
}

// QueryRowContext is QueryRow with a context; never nil.
func (r *dbResolver) QueryRowContext(ctx context.Context, query string, args ...any) squealx.SQLRow {
	return r.QueryRowxContext(ctx, query, args...)
}

// QueryRowx chooses a readable database and returns a row; never nil.
func (r *dbResolver) QueryRowx(query string, args ...any) *squealx.Row {
	query = r.GetQueryString(query)
	row, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (*squealx.Row, error) {
		row := db.QueryRowx(query, args...)
		if row == nil {
			return nil, ErrNoDBToRead
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// QueryRowxContext is QueryRowx with a context; never nil.
func (r *dbResolver) QueryRowxContext(ctx context.Context, query string, args ...any) *squealx.Row {
	query = r.GetQueryString(query)
	row, err := readWithFailover(r, ctx, func(db *squealx.DB) (*squealx.Row, error) {
		row := db.QueryRowxContext(ctx, query, args...)
		if row == nil {
			return nil, ErrNoDBToRead
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// Queryx chooses a readable database and executes the query with failover.
func (r *dbResolver) Queryx(query string, args ...any) (*squealx.Rows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, context.Background(), func(db *squealx.DB) (*squealx.Rows, error) {
		return db.Queryx(query, args...)
	})
}

// QueryxContext chooses a readable database and executes the query.
func (r *dbResolver) QueryxContext(ctx context.Context, query string, args ...any) (*squealx.Rows, error) {
	query = r.GetQueryString(query)
	return readWithFailover(r, ctx, func(db *squealx.DB) (*squealx.Rows, error) {
		return db.QueryxContext(ctx, query, args...)
	})
}

// Rebind transforms a query using the primary's bindvar type.
func (r *dbResolver) Rebind(query string) string {
	query = r.GetQueryString(query)
	db := r.firstMaster()
	if db == nil {
		return query
	}
	return db.Rebind(query)
}

// Select chooses a readable database and scans all rows, failing over on
// connection errors. The destination slice is truncated before a retry so
// partially scanned rows are not duplicated.
func (r *dbResolver) Select(dest any, query string, args ...any) error {
	query = r.GetQueryString(query)
	attempts := 0
	_, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, db.Select(dest, query, args...)
	})
	return err
}

func (r *dbResolver) ExecWithReturn(query string, args any) error {
	query = r.GetQueryString(query)
	_, err := executeWrite(r, context.Background(), nil, func(db *squealx.DB) (struct{}, error) {
		return struct{}{}, db.ExecWithReturn(query, args)
	})
	return err
}

func (r *dbResolver) LazyExec(query string) func(args ...any) (sql.Result, error) {
	return func(args ...any) (sql.Result, error) {
		return r.Exec(query, args...)
	}
}

func (r *dbResolver) LazyExecWithReturn(query string) func(args any) error {
	return func(args any) error {
		return r.ExecWithReturn(query, args)
	}
}

func (r *dbResolver) LazySelect(query string) func(dest any, args ...any) error {
	return func(dest any, args ...any) error {
		return r.Select(dest, query, args...)
	}
}

// NamedSelect chooses a readable database and scans all rows.
func (r *dbResolver) NamedSelect(dest any, query string, args any) error {
	query = r.GetQueryString(query)
	attempts := 0
	_, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, db.NamedSelect(dest, query, args)
	})
	return err
}

// NamedGet chooses a readable database and scans one row.
func (r *dbResolver) NamedGet(dest any, query string, args any) error {
	query = r.GetQueryString(query)
	_, err := readWithFailover(r, context.Background(), func(db *squealx.DB) (struct{}, error) {
		return struct{}{}, db.NamedGet(dest, query, args)
	})
	return err
}

// SelectContext chooses a readable database and scans all rows.
func (r *dbResolver) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	query = r.GetQueryString(query)
	attempts := 0
	_, err := readWithFailover(r, ctx, func(db *squealx.DB) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, db.SmartSelectContext(ctx, dest, query, args...)
	})
	return err
}

// NamedSelectContext chooses a readable database and scans all rows.
func (r *dbResolver) NamedSelectContext(ctx context.Context, dest any, query string, args ...any) error {
	if len(args) == 0 {
		return errors.New("dbresolver: named select requires arguments")
	}
	query = r.GetQueryString(query)
	attempts := 0
	_, err := readWithFailover(r, ctx, func(db *squealx.DB) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, db.SmartSelectContext(ctx, dest, query, args[0])
	})
	return err
}

// SetConnMaxIdleTime sets the limit on all databases.
func (r *dbResolver) SetConnMaxIdleTime(d time.Duration) {
	for _, db := range r.snapshotDBs() {
		if db.SQLDB != nil {
			db.SetConnMaxIdleTime(d)
		}
	}
}

// SetConnMaxLifetime sets the limit on all databases.
func (r *dbResolver) SetConnMaxLifetime(d time.Duration) {
	for _, db := range r.snapshotDBs() {
		if db.SQLDB != nil {
			db.SetConnMaxLifetime(d)
		}
	}
}

// SetMaxIdleConns sets the limit on all databases.
func (r *dbResolver) SetMaxIdleConns(n int) {
	for _, db := range r.snapshotDBs() {
		if db.SQLDB != nil {
			db.SetMaxIdleConns(n)
		}
	}
}

// SetMaxOpenConns sets the limit on all databases.
func (r *dbResolver) SetMaxOpenConns(n int) {
	for _, db := range r.snapshotDBs() {
		if db.SQLDB != nil {
			db.SetMaxOpenConns(n)
		}
	}
}

// Stats returns the primary's pool statistics.
func (r *dbResolver) Stats() sql.DBStats {
	db := r.firstMaster()
	if db == nil || db.SQLDB == nil {
		return sql.DBStats{}
	}
	return db.Stats()
}

// Unsafe returns an unsafe view of the primary, or nil with no primary.
func (r *dbResolver) Unsafe() *squealx.DB {
	db := r.firstMaster()
	if db == nil {
		return nil
	}
	return db.Unsafe()
}
