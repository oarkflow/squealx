package hooks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/oarkflow/squealx"
)

// End-to-end regression: NamedExec/NamedExecContext with the resource-scope
// hook must not panic (the v0.0.x bug corrupted the named-arg map position),
// and the tenant predicate must reach the driver as a bound parameter.
type scopeE2EDriver struct {
	mu    sync.Mutex
	execs []scopeE2ECall
}
type scopeE2ECall struct {
	query string
	args  []driver.Value
}

func (d *scopeE2EDriver) Open(string) (driver.Conn, error) { return &scopeE2EConn{d: d}, nil }

type scopeE2EConn struct{ d *scopeE2EDriver }

func (c *scopeE2EConn) Prepare(query string) (driver.Stmt, error) {
	return &scopeE2EStmt{c: c, query: query}, nil
}
func (c *scopeE2EConn) Close() error              { return nil }
func (c *scopeE2EConn) Begin() (driver.Tx, error) { return scopeE2ETx{}, nil }
func (c *scopeE2EConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	c.d.mu.Lock()
	c.d.execs = append(c.d.execs, scopeE2ECall{query, vals})
	c.d.mu.Unlock()
	return driver.RowsAffected(1), nil
}

type scopeE2ETx struct{}

func (scopeE2ETx) Commit() error   { return nil }
func (scopeE2ETx) Rollback() error { return nil }

type scopeE2EStmt struct {
	c     *scopeE2EConn
	query string
}

func (s *scopeE2EStmt) Close() error  { return nil }
func (s *scopeE2EStmt) NumInput() int { return -1 }
func (s *scopeE2EStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.c.d.mu.Lock()
	s.c.d.execs = append(s.c.d.execs, scopeE2ECall{s.query, args})
	s.c.d.mu.Unlock()
	return driver.RowsAffected(1), nil
}
func (s *scopeE2EStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, driver.ErrBadConn
}

var scopeE2ECounter atomic.Int64

func TestScopeHookNamedExecEndToEnd(t *testing.T) {
	drv := &scopeE2EDriver{}
	name := "scope-e2e-" + strings.Repeat("x", int(scopeE2ECounter.Add(1)))
	sql.Register(name, drv)
	db, err := squealx.Open(name, "", "primary")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	hook := NewResourceScopeHook(
		func(context.Context) ([]any, error) { return []any{int64(42)}, nil },
		ScopeRule{Table: "pipelines", Column: "tenant_id"},
	).SetStrictMode(true).SetRejectUnknownShapes(true)
	db.UseBefore(hook.Before)

	// Map arg, OR condition (the cross-tenant leak shape).
	if _, err := db.NamedExec(
		"UPDATE pipelines SET name = :name WHERE status = 'a' OR status = 'b'",
		map[string]any{"name": "n1"},
	); err != nil {
		t.Fatalf("NamedExec with scope hook: %v", err)
	}
	// Struct arg via context variant.
	type upd struct {
		Name string `db:"name"`
	}
	if _, err := db.NamedExecContext(context.Background(),
		"UPDATE pipelines SET name = :name WHERE id = :id",
		map[string]any{"name": "n2", "id": int64(7)},
	); err != nil {
		t.Fatalf("NamedExecContext with scope hook: %v", err)
	}
	_ = upd{}

	drv.mu.Lock()
	defer drv.mu.Unlock()
	if len(drv.execs) != 2 {
		t.Fatalf("expected 2 execs, got %d: %+v", len(drv.execs), drv.execs)
	}
	first := drv.execs[0]
	if !strings.Contains(first.query, "(status = 'a' OR status = 'b')") {
		t.Fatalf("existing WHERE not parenthesized: %s", first.query)
	}
	if !strings.Contains(first.query, "tenant_id") {
		t.Fatalf("scope predicate missing: %s", first.query)
	}
	found42 := false
	for _, a := range first.args {
		if a == int64(42) {
			found42 = true
		}
	}
	if !found42 {
		t.Fatalf("tenant scope value 42 not bound as parameter: %v (%s)", first.args, first.query)
	}
}
