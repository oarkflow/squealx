package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// repofix fake driver: every query returns one (id,name,age) row; execs succeed.
type repofixDriver struct {
	queries atomic.Int64
	mu      sync.Mutex
	seen    []repofixSeen
}

type repofixSeen struct {
	query string
	args  []driver.Value
}

func (d *repofixDriver) record(query string, args []driver.Value) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen = append(d.seen, repofixSeen{query, append([]driver.Value(nil), args...)})
}

func (d *repofixDriver) snapshot() []repofixSeen {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]repofixSeen(nil), d.seen...)
}

func (d *repofixDriver) Open(string) (driver.Conn, error) { return repofixConn{d}, nil }

type repofixConn struct{ d *repofixDriver }

func (c repofixConn) Prepare(q string) (driver.Stmt, error) { return repofixStmt{c.d, q}, nil }
func (repofixConn) Close() error                            { return nil }
func (repofixConn) Begin() (driver.Tx, error)               { return repofixTx{}, nil }

type repofixTx struct{}

func (repofixTx) Commit() error   { return nil }
func (repofixTx) Rollback() error { return nil }

type repofixStmt struct {
	d *repofixDriver
	q string
}

func (repofixStmt) Close() error  { return nil }
func (repofixStmt) NumInput() int { return -1 }
func (s repofixStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.d.record(s.q, args)
	return driver.RowsAffected(1), nil
}
func (s repofixStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.d.record(s.q, args)
	s.d.queries.Add(1)
	if strings.Contains(strings.ToLower(s.q), "count(*)") {
		return &repofixRows{countOnly: true}, nil
	}
	return &repofixRows{}, nil
}

type repofixRows struct {
	done      bool
	countOnly bool
}

func (r *repofixRows) Columns() []string {
	if r.countOnly {
		return []string{"count"}
	}
	return []string{"id", "name", "age"}
}
func (*repofixRows) Close() error { return nil }
func (r *repofixRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(7)
	if r.countOnly {
		return nil
	}
	dest[1] = "alice"
	dest[2] = int64(30)
	return nil
}

var repofixDriverSeq atomic.Uint64

func repofixDB(tb testing.TB) *DB {
	db, _ := repofixDBWithDriver(tb)
	return db
}

func repofixDBWithDriver(tb testing.TB) (*DB, *repofixDriver) {
	tb.Helper()
	name := fmt.Sprintf("squealx-repofix-%d", repofixDriverSeq.Add(1))
	drv := &repofixDriver{}
	sql.Register(name, drv)
	raw, err := sql.Open(name, "")
	if err != nil {
		tb.Fatal(err)
	}
	db := NewDb(raw, "sqlite", "repofix")
	tb.Cleanup(func() { _ = db.Close() })
	return db, drv
}

type repofixUser struct {
	ID   int    `db:"id" json:"id"`
	Name string `db:"name" json:"name"`
	Age  int    `db:"age" json:"age"`
}

func BenchmarkRepofixRepoFirst(b *testing.B) {
	repo := New[repofixUser](repofixDB(b), "users", "id")
	ctx := context.Background()
	cond := map[string]any{"id": 7, "name": "alice"}
	if _, err := repo.First(ctx, cond); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := repo.First(ctx, cond); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRepofixRepoCreate(b *testing.B) {
	repo := New[repofixUser](repofixDB(b), "users", "id")
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		u := &repofixUser{ID: 7, Name: "alice", Age: 30}
		if err := repo.Create(ctx, u); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRepofixBuildWhere(b *testing.B) {
	cond := map[string]any{"id": 7, "name": "alice", "age": 30, "org_id": 3}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := buildWhereClause(cond); err != nil {
			b.Fatal(err)
		}
	}
}
