package dbresolver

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

	"github.com/oarkflow/squealx"
)

// Fake driver: behavior is selected by DSN key so each resolver database can
// fail independently and count how often it was used.
type fakeBehavior struct {
	value int64

	mu         sync.Mutex
	pingErr    error
	execErr    error
	queryErr   error
	prepareErr error

	execs      atomic.Int32
	queries    atomic.Int32
	pings      atomic.Int32
	prepares   atomic.Int32
	stmtCloses atomic.Int32
	begins     atomic.Int32
	commits    atomic.Int32
	rollbacks  atomic.Int32
}

func (b *fakeBehavior) setErrs(ping, exec, query, prepare error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pingErr, b.execErr, b.queryErr, b.prepareErr = ping, exec, query, prepare
}

func (b *fakeBehavior) errs() (ping, exec, query, prepare error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pingErr, b.execErr, b.queryErr, b.prepareErr
}

var (
	fakeRegistry   sync.Map // string -> *fakeBehavior
	fakeDriverOnce sync.Once
	fakeSeq        atomic.Uint64
)

type fakeDriver struct{}

func (fakeDriver) Open(name string) (driver.Conn, error) {
	behavior, ok := fakeRegistry.Load(name)
	if !ok {
		return nil, fmt.Errorf("unknown fake database %q", name)
	}
	return &fakeConn{behavior: behavior.(*fakeBehavior)}, nil
}

type fakeConn struct{ behavior *fakeBehavior }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	c.behavior.prepares.Add(1)
	if _, _, _, err := c.behavior.errs(); err != nil {
		return nil, err
	}
	return &fakeStmt{behavior: c.behavior}, nil
}

func (c *fakeConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return c.Prepare("")
}

func (c *fakeConn) Close() error { return nil }

func (c *fakeConn) Begin() (driver.Tx, error) {
	c.behavior.begins.Add(1)
	return &fakeTx{behavior: c.behavior}, nil
}

func (c *fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c.Begin()
}

func (c *fakeConn) Ping(context.Context) error {
	c.behavior.pings.Add(1)
	pingErr, _, _, _ := c.behavior.errs()
	return pingErr
}

func (c *fakeConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.behavior.execs.Add(1)
	if _, err, _, _ := c.behavior.errs(); err != nil {
		return nil, err
	}
	return fakeResult{}, nil
}

func (c *fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.behavior.queries.Add(1)
	if _, _, err, _ := c.behavior.errs(); err != nil {
		return nil, err
	}
	return &fakeRows{value: c.behavior.value}, nil
}

type fakeStmt struct{ behavior *fakeBehavior }

func (s *fakeStmt) Close() error {
	s.behavior.stmtCloses.Add(1)
	return nil
}

func (s *fakeStmt) NumInput() int { return -1 }

func (s *fakeStmt) Exec([]driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), nil)
}

func (s *fakeStmt) ExecContext(context.Context, []driver.NamedValue) (driver.Result, error) {
	s.behavior.execs.Add(1)
	if _, err, _, _ := s.behavior.errs(); err != nil {
		return nil, err
	}
	return fakeResult{}, nil
}

func (s *fakeStmt) Query([]driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), nil)
}

func (s *fakeStmt) QueryContext(context.Context, []driver.NamedValue) (driver.Rows, error) {
	s.behavior.queries.Add(1)
	if _, _, err, _ := s.behavior.errs(); err != nil {
		return nil, err
	}
	return &fakeRows{value: s.behavior.value}, nil
}

type fakeTx struct{ behavior *fakeBehavior }

func (tx *fakeTx) Commit() error {
	tx.behavior.commits.Add(1)
	return nil
}

func (tx *fakeTx) Rollback() error {
	tx.behavior.rollbacks.Add(1)
	return nil
}

type fakeResult struct{}

func (fakeResult) LastInsertId() (int64, error) { return 1, nil }
func (fakeResult) RowsAffected() (int64, error) { return 1, nil }

type fakeRows struct {
	value int64
	done  bool
}

func (r *fakeRows) Columns() []string { return []string{"v"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.value
	return nil
}

var errConnReset = errors.New("read tcp: connection reset by peer")

func newFakeDB(t *testing.T, id string, value int64) (*squealx.DB, *fakeBehavior) {
	t.Helper()
	fakeDriverOnce.Do(func() { sql.Register("squealx-resolver-fake", fakeDriver{}) })
	behavior := &fakeBehavior{value: value}
	key := fmt.Sprintf("%s-%d", id, fakeSeq.Add(1))
	fakeRegistry.Store(key, behavior)
	db, err := squealx.Open("squealx-resolver-fake", key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, behavior
}

func roundRobin() OptionFunc { return WithLoadBalancer(NewRoundRobinLoadBalancer()) }

func TestResolverRegisterReplicaServesReads(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, replicaBehavior := newFakeDB(t, "replica", 2)
	r, err := New(WithMasterDBs(master), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.RegisterReplica(replica)
	if got := len(r.ReadDBs()); got != 2 {
		t.Fatalf("ReadDBs = %d, want 2 (master+replica)", got)
	}
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	if value != 2 || replicaBehavior.queries.Load() != 1 {
		t.Fatalf("read served value=%d replicaQueries=%d, want replica value 2", value, replicaBehavior.queries.Load())
	}
}

func TestResolverDefaultIsFallbackOnly(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replicaA, behaviorA := newFakeDB(t, "replica-a", 2)
	replicaB, behaviorB := newFakeDB(t, "replica-b", 3)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replicaA, replicaB),
		WithDefaultDB(replicaA), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	seen := map[int]bool{}
	for i := 0; i < 4; i++ {
		var value int
		if err := r.Get(&value, "SELECT v FROM t"); err != nil {
			t.Fatal(err)
		}
		seen[value] = true
	}
	if !seen[2] || !seen[3] {
		t.Fatalf("default pinned reads: values=%v a=%d b=%d", seen, behaviorA.queries.Load(), behaviorB.queries.Load())
	}
}

func TestResolverFailoverReplicaToReplicaToPrimaryAndEviction(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	dead, deadBehavior := newFakeDB(t, "dead", 2)
	alive, aliveBehavior := newFakeDB(t, "alive", 3)
	deadBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(dead, alive), roundRobin(),
		WithHealthConfig(HealthConfig{Cooldown: time.Minute}))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	if value != 3 {
		t.Fatalf("failover value = %d, want alive replica 3 (not primary)", value)
	}
	if masterBehavior.queries.Load() != 0 {
		t.Fatal("primary was queried before healthy replica")
	}
	// Dead replica is evicted: next reads must not retry it.
	deadQueries := deadBehavior.queries.Load()
	for i := 0; i < 3; i++ {
		if err := r.Get(&value, "SELECT v FROM t"); err != nil {
			t.Fatal(err)
		}
	}
	if deadBehavior.queries.Load() != deadQueries {
		t.Fatalf("evicted replica retried: queries %d -> %d", deadQueries, deadBehavior.queries.Load())
	}
	if aliveBehavior.queries.Load() == 0 {
		t.Fatal("alive replica never used")
	}
	// Health snapshot shows the eviction.
	for _, status := range r.HealthStatus() {
		if status.ID == "dead" && (status.Healthy || status.UnhealthyUntil.IsZero()) {
			t.Fatalf("dead status = %+v, want evicted", status)
		}
	}
	// Now kill the alive replica too: failover reaches the primary.
	aliveBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	if err := r.Get(&value, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	if value != 1 {
		t.Fatalf("primary failover value = %d, want 1", value)
	}
}

func TestResolverCooldownExpiryReinstates(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, behavior := newFakeDB(t, "replica", 2)
	behavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithHealthConfig(HealthConfig{Cooldown: 20 * time.Millisecond, DisableCircuitBreaker: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 1 {
		t.Fatalf("first Get value=%d err=%v, want primary failover", value, err)
	}
	behavior.setErrs(nil, nil, nil, nil)
	time.Sleep(30 * time.Millisecond)
	if err := r.Get(&value, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	if value != 2 {
		t.Fatalf("after cooldown value = %d, want replica 2", value)
	}
}

func TestResolverBackgroundHealthChecker(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, behavior := newFakeDB(t, "replica", 2)
	behavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithHealthConfig(HealthConfig{Cooldown: time.Minute, CheckInterval: 10 * time.Millisecond, CheckTimeout: time.Second}))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		evicted := false
		for _, status := range r.HealthStatus() {
			if status.ID == "replica" && !status.Healthy {
				evicted = true
			}
		}
		if evicted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background checker never evicted failing replica")
		}
		time.Sleep(5 * time.Millisecond)
	}
	behavior.setErrs(nil, nil, nil, nil)
	deadline = time.Now().Add(2 * time.Second)
	for {
		healthy := false
		for _, status := range r.HealthStatus() {
			if status.ID == "replica" && status.Healthy {
				healthy = true
			}
		}
		if healthy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background checker never reinstated recovered replica")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil (idempotent)", err)
	}
	pings := behavior.pings.Load()
	time.Sleep(50 * time.Millisecond)
	if behavior.pings.Load() != pings {
		t.Fatal("health checker kept running after Close")
	}
	if err := r.RegisterReplicaDB(replica); !errors.Is(err, ErrResolverClosed) {
		t.Fatalf("register after Close = %v, want ErrResolverClosed", err)
	}
}

func TestResolverCircuitBreakerSelection(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, behavior := newFakeDB(t, "replica", 2)
	behavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithHealthConfig(HealthConfig{
			FailureThreshold: 100, // health eviction must not be what saves us
			Cooldown:         time.Minute,
			CircuitBreaker:   squealx.CircuitBreakerConfig{FailureThreshold: 2, OpenTimeout: time.Minute},
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	for i := 0; i < 2; i++ {
		if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 1 {
			t.Fatalf("Get %d value=%d err=%v, want primary failover", i, value, err)
		}
	}
	queries := behavior.queries.Load()
	if err := r.Get(&value, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	if behavior.queries.Load() != queries {
		t.Fatal("open circuit breaker still routed to replica")
	}
	for _, status := range r.HealthStatus() {
		if status.ID == "replica" {
			if !status.CircuitEnabled || status.Circuit.State != squealx.CircuitOpen {
				t.Fatalf("replica circuit = %+v, want open", status.Circuit)
			}
		}
	}
}

func TestResolverStickyReads(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, _ := newFakeDB(t, "replica", 2)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithReadWritePolicy(WriteOnly))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.GetContext(context.Background(), &value, "SELECT v FROM t"); err != nil || value != 2 {
		t.Fatalf("plain read value=%d err=%v, want replica", value, err)
	}
	// Sticky context reads the primary even under WriteOnly.
	ctx := WithStickyReads(context.Background(), time.Minute)
	if err := r.GetContext(ctx, &value, "SELECT v FROM t"); err != nil || value != 1 {
		t.Fatalf("sticky read value=%d err=%v, want primary", value, err)
	}
	ctx = WithPrimaryReads(context.Background())
	if err := r.GetContext(ctx, &value, "SELECT v FROM t"); err != nil || value != 1 {
		t.Fatalf("primary read value=%d err=%v, want primary", value, err)
	}
}

func TestResolverStickyWindowAfterWrite(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	replica, _ := newFakeDB(t, "replica", 2)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithStickyReadWindow(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 2 {
		t.Fatalf("pre-write read value=%d err=%v, want replica", value, err)
	}
	if _, err := r.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 1 {
		t.Fatalf("post-write read value=%d err=%v, want primary (read-your-writes)", value, err)
	}
}

func TestResolverWriteRoutingSinglePrimaryAndMultiMaster(t *testing.T) {
	masterA, behaviorA := newFakeDB(t, "master-a", 1)
	masterB, behaviorB := newFakeDB(t, "master-b", 2)
	r, err := New(WithMasterDBs(masterA, masterB), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Exec("INSERT INTO t VALUES (1)"); err != nil {
			t.Fatal(err)
		}
	}
	if behaviorA.execs.Load() != 4 || behaviorB.execs.Load() != 0 {
		t.Fatalf("single-primary writes split: a=%d b=%d", behaviorA.execs.Load(), behaviorB.execs.Load())
	}
	_ = r.Close()

	masterA2, behaviorA2 := newFakeDB(t, "master-a", 1)
	masterB2, behaviorB2 := newFakeDB(t, "master-b", 2)
	r2, err := New(WithMasterDBs(masterA2, masterB2), roundRobin(), WithMultiMaster(true))
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	for i := 0; i < 4; i++ {
		if _, err := r2.Exec("INSERT INTO t VALUES (1)"); err != nil {
			t.Fatal(err)
		}
	}
	if behaviorA2.execs.Load() == 0 || behaviorB2.execs.Load() == 0 {
		t.Fatalf("multi-master writes not balanced: a=%d b=%d", behaviorA2.execs.Load(), behaviorB2.execs.Load())
	}
	// A failed write is never replayed to the other master.
	behaviorA2.setErrs(nil, errConnReset, nil, nil)
	behaviorB2.setErrs(nil, errConnReset, nil, nil)
	before := behaviorA2.execs.Load() + behaviorB2.execs.Load()
	if _, err := r2.Exec("INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("expected write error")
	}
	if got := behaviorA2.execs.Load() + behaviorB2.execs.Load(); got != before+1 {
		t.Fatalf("write replayed: execs %d -> %d, want exactly one attempt", before, got)
	}
}

func TestResolverReadOnlyPolicy(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	r, err := New(WithMasterDBs(master), WithReadWritePolicy(ReadOnly))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 1 {
		t.Fatalf("ReadOnly read value=%d err=%v, want master read", value, err)
	}
	if _, err := r.Exec("INSERT INTO t VALUES (1)"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly Exec = %v, want ErrReadOnly", err)
	}
	stmt, err := r.Prepare("SELECT v FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if _, err := stmt.Exec(); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ReadOnly stmt Exec = %v, want ErrReadOnly", err)
	}
	if err := stmt.Get(&value); err != nil || value != 1 {
		t.Fatalf("ReadOnly stmt Get value=%d err=%v", value, err)
	}
}

func TestResolverWriteOnlyNoPrimaryFailover(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	replica, replicaBehavior := newFakeDB(t, "replica", 2)
	replicaBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica),
		WithReadWritePolicy(WriteOnly), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); !errors.Is(err, errConnReset) {
		t.Fatalf("WriteOnly Get = %v, want connection error (no primary failover)", err)
	}
	if masterBehavior.queries.Load() != 0 {
		t.Fatal("write-only primary served a read")
	}
	row := r.QueryRow("SELECT v FROM t")
	if row == nil {
		t.Fatal("QueryRow returned nil")
	}
	if err := row.Scan(&value); err == nil {
		t.Fatal("QueryRow Scan should fail")
	}
}

func TestResolverRegistrationErrors(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	other, _ := newFakeDB(t, "master", 9) // same ID, different DB
	r, err := New(WithMasterDBs(master))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := r.RegisterReplicaDB(other); !errors.Is(err, ErrDuplicateDB) {
		t.Fatalf("duplicate = %v, want ErrDuplicateDB", err)
	}
	if err := r.RegisterReplicaDB(master); err != nil {
		t.Fatalf("re-register same DB = %v, want nil", err)
	}
	if err := r.RegisterReplicaDB(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("nil = %v, want ErrNilDB", err)
	}
	if err := r.RegisterReplicaDB(&squealx.DB{}); !errors.Is(err, ErrEmptyDBID) {
		t.Fatalf("empty id = %v, want ErrEmptyDBID", err)
	}
	// Old signatures stay panic-free and ignore the same errors.
	r.RegisterReplica(other)
	r.RegisterReplica(nil)
	r.Register(&squealx.DB{}, true)
	if _, err := r.Use("missing"); !errors.Is(err, ErrDBNotFound) {
		t.Fatalf("Use missing = %v, want ErrDBNotFound", err)
	}
	if _, err := New(WithMasterDBs(master, other)); !errors.Is(err, ErrDuplicateDB) {
		t.Fatalf("New duplicate = %v, want ErrDuplicateDB", err)
	}
	if _, err := New(WithMasterDBs(&squealx.DB{})); !errors.Is(err, ErrEmptyDBID) {
		t.Fatalf("New empty id = %v, want ErrEmptyDBID", err)
	}
	if _, err := New(WithMasterDBs(master), WithReadWritePolicy("bogus")); !errors.Is(err, ErrInvalidReadWritePolicy) {
		t.Fatalf("New policy = %v, want ErrInvalidReadWritePolicy", err)
	}
}

func TestResolverPreparePartialFailureClosesPrepared(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	replica, replicaBehavior := newFakeDB(t, "replica", 2)
	replicaBehavior.setErrs(nil, nil, nil, errors.New("prepare boom"))
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Prepare("SELECT v FROM t"); err == nil {
		t.Fatal("expected prepare error")
	}
	if masterBehavior.stmtCloses.Load() != 1 {
		t.Fatalf("already-prepared master stmt closes = %d, want 1 (no leak)", masterBehavior.stmtCloses.Load())
	}
	if _, err := r.PrepareNamed("SELECT v FROM t WHERE v = :v"); err == nil {
		t.Fatal("expected named prepare error")
	}
	if masterBehavior.stmtCloses.Load() != 2 {
		t.Fatalf("named partial failure closes = %d, want 2", masterBehavior.stmtCloses.Load())
	}
}

func TestResolverStmtFailoverAndErrorRows(t *testing.T) {
	master, _ := newFakeDB(t, "master", 1)
	dead, deadBehavior := newFakeDB(t, "dead", 2)
	alive, _ := newFakeDB(t, "alive", 3)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(dead, alive), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	stmt, err := r.Prepare("SELECT v FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	deadBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	var value int
	if err := stmt.Get(&value); err != nil || value != 3 {
		t.Fatalf("stmt failover value=%d err=%v, want alive replica 3", value, err)
	}
	row := stmt.QueryRow()
	if row == nil {
		t.Fatal("stmt QueryRow returned nil")
	}
	if err := row.Scan(&value); err != nil || value != 3 {
		t.Fatalf("stmt QueryRow value=%d err=%v", value, err)
	}
	if _, err := stmt.Exec(); err != nil {
		t.Fatal(err)
	}
	// Named statement failover.
	named, err := r.PrepareNamed("SELECT v FROM t WHERE v = :v")
	if err != nil {
		t.Fatal(err)
	}
	defer named.Close()
	if err := named.Get(&value, map[string]any{"v": 1}); err != nil || value != 3 {
		t.Fatalf("named stmt value=%d err=%v, want 3", value, err)
	}
	if row := named.QueryRow(map[string]any{"v": 1}); row == nil {
		t.Fatal("named QueryRow returned nil")
	} else if err := row.Scan(&value); err != nil {
		t.Fatal(err)
	}
}

func TestResolverQueryRowNeverNil(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	replica, replicaBehavior := newFakeDB(t, "replica", 2)
	masterBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	replicaBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, row := range []squealx.SQLRow{r.QueryRow("SELECT v FROM t"), r.QueryRowContext(context.Background(), "SELECT v FROM t")} {
		if row == nil {
			t.Fatal("QueryRow returned nil")
		}
		var value int
		if err := row.Scan(&value); err == nil {
			t.Fatal("expected scan error")
		}
	}
	if row := r.QueryRowx("SELECT v FROM t"); row == nil || row.Err() == nil {
		t.Fatalf("QueryRowx = %v, want non-nil error row", row)
	}
}

func TestResolverGeneralOperations(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	replica, _ := newFakeDB(t, "replica", 2)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica), roundRobin(),
		WithDefaultDB(master))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got := len(r.MasterDBs()); got != 1 {
		t.Fatalf("MasterDBs = %d", got)
	}
	if got := len(r.ReplicaDBs()); got != 1 {
		t.Fatalf("ReplicaDBs = %d", got)
	}
	if db, err := r.UseDefault(); err != nil || db != master {
		t.Fatalf("UseDefault = %v, %v", db, err)
	}
	if r.DriverName() == "" || r.Driver() == nil {
		t.Fatal("driver metadata missing")
	}
	if r.Rebind("SELECT ?") == "" {
		t.Fatal("Rebind empty")
	}
	if _, _, err := r.BindNamed("SELECT :v", map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err := r.Ping(); err != nil {
		t.Fatal(err)
	}
	r.SetMaxOpenConns(5)
	r.SetMaxIdleConns(2)
	r.SetConnMaxLifetime(time.Minute)
	r.SetConnMaxIdleTime(time.Minute)
	if stats := r.Stats(); stats.MaxOpenConnections != 5 {
		t.Fatalf("Stats max open = %d, want 5", stats.MaxOpenConnections)
	}
	if r.Unsafe() == nil {
		t.Fatal("Unsafe nil")
	}
	r.MapperFunc(func(s string) string { return s })
	var values []int
	if err := r.Select(&values, "SELECT v FROM t"); err != nil || len(values) != 1 {
		t.Fatalf("Select values=%v err=%v", values, err)
	}
	if err := r.SelectContext(context.Background(), &values, "SELECT v FROM t"); err != nil {
		t.Fatal(err)
	}
	rows, err := r.Queryx("SELECT v FROM t")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	rows2, err := r.Query("SELECT v FROM t")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows2.Close()
	if _, err := r.NamedExec("INSERT INTO t VALUES (:v)", map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err := r.ExecWithReturn("INSERT INTO t VALUES (?)", 1); err != nil {
		// ExecWithReturn may require RETURNING support in the driver; only
		// require that it routed to the master.
		if masterBehavior.execs.Load() == 0 {
			t.Fatalf("ExecWithReturn err=%v and master never executed", err)
		}
	}
	if _, err := r.LazyExec("INSERT INTO t VALUES (?)")(1); err != nil {
		t.Fatal(err)
	}
	tx, err := r.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if masterBehavior.begins.Load() == 0 || masterBehavior.rollbacks.Load() == 0 {
		t.Fatal("transaction did not run on master")
	}
	conn, err := r.Connx(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	r.MustExec("INSERT INTO t VALUES (1)")
}

func TestResolverDefaultFallbackOnlyDatabase(t *testing.T) {
	master, masterBehavior := newFakeDB(t, "master", 1)
	replica, replicaBehavior := newFakeDB(t, "replica", 2)
	fallback, _ := newFakeDB(t, "fallback", 9)
	r, err := New(WithMasterDBs(master), WithReplicaDBs(replica),
		WithDefaultDB(fallback), WithReadWritePolicy(WriteOnly), roundRobin())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var value int
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 2 {
		t.Fatalf("healthy read value=%d err=%v, want replica (default untouched)", value, err)
	}
	replicaBehavior.setErrs(errConnReset, nil, errConnReset, nil)
	if err := r.Get(&value, "SELECT v FROM t"); err != nil || value != 9 {
		t.Fatalf("fallback read value=%d err=%v, want default fallback 9", value, err)
	}
	if masterBehavior.queries.Load() != 0 {
		t.Fatal("write-only master served read despite default fallback")
	}
}
