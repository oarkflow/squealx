package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// --- recording fake driver -------------------------------------------------

type namedfixDriver struct {
	mu      sync.Mutex
	execs   []namedfixCall
	queries []namedfixCall
}
type namedfixCall struct {
	query string
	args  []driver.Value
}

func (d *namedfixDriver) Open(string) (driver.Conn, error) { return &namedfixConn{d: d}, nil }

type namedfixConn struct{ d *namedfixDriver }

func (c *namedfixConn) Prepare(query string) (driver.Stmt, error) {
	return &namedfixStmt{c: c, query: query}, nil
}
func (c *namedfixConn) Close() error { return nil }
func (c *namedfixConn) Begin() (driver.Tx, error) {
	return namedfixTx{}, nil
}
func (c *namedfixConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return namedfixTx{}, nil
}
func (c *namedfixConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.d.mu.Lock()
	c.d.execs = append(c.d.execs, namedfixCall{query, namedValues(args)})
	c.d.mu.Unlock()
	return driver.RowsAffected(1), nil
}
func (c *namedfixConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.d.mu.Lock()
	c.d.queries = append(c.d.queries, namedfixCall{query, namedValues(args)})
	c.d.mu.Unlock()
	return &namedfixRows{}, nil
}

func namedValues(args []driver.NamedValue) []driver.Value {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

type namedfixTx struct{}

func (namedfixTx) Commit() error   { return nil }
func (namedfixTx) Rollback() error { return nil }

type namedfixStmt struct {
	c     *namedfixConn
	query string
}

func (s *namedfixStmt) Close() error  { return nil }
func (s *namedfixStmt) NumInput() int { return -1 }
func (s *namedfixStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.c.d.mu.Lock()
	s.c.d.execs = append(s.c.d.execs, namedfixCall{s.query, args})
	s.c.d.mu.Unlock()
	return driver.RowsAffected(1), nil
}
func (s *namedfixStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.c.d.mu.Lock()
	s.c.d.queries = append(s.c.d.queries, namedfixCall{s.query, args})
	s.c.d.mu.Unlock()
	return &namedfixRows{}, nil
}

type namedfixRows struct{ done bool }

func (*namedfixRows) Columns() []string { return []string{"id"} }
func (*namedfixRows) Close() error      { return nil }
func (r *namedfixRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(7)
	return nil
}

var namedfixDriverSeq atomic.Uint64

func namedfixDB(t *testing.T) (*DB, *namedfixDriver) {
	t.Helper()
	drv := &namedfixDriver{}
	name := fmt.Sprintf("squealx-namedfix-test-%d", namedfixDriverSeq.Add(1))
	sql.Register(name, drv)
	db, err := Open(name, "", "namedfix")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, drv
}

// --- compileNamedQuery -----------------------------------------------------

func TestNamedfixCompileLexical(t *testing.T) {
	cases := []struct {
		query string
		bound string
		names []string
	}{
		{"SELECT $$ :no $$, :yes", "SELECT $$ :no $$, ?", []string{"yes"}},
		{"SELECT $body$ :no $body$, :yes", "SELECT $body$ :no $body$, ?", []string{"yes"}},
		{"SELECT $1, :yes", "SELECT $1, ?", []string{"yes"}},
		{"SELECT /* outer /* inner :no */ still :no */ :yes", "SELECT /* outer /* inner :no */ still :no */ ?", []string{"yes"}},
		{`SELECT E'it\'s :no', :yes`, `SELECT E'it\'s :no', ?`, []string{"yes"}},
		{`SELECT E'\\', :yes`, `SELECT E'\\', ?`, []string{"yes"}},
		{"SELECT `col:name`, :yes", "SELECT `col:name`, ?", []string{"yes"}},
		{"SELECT [col:name], :yes", "SELECT [col:name], ?", []string{"yes"}},
		{"SELECT arr[:idx]", "SELECT arr[?]", []string{"idx"}},
		{"SELECT:x'y:y'", "SELECT?'y:y'", []string{"x"}},
		{"SELECT :name.", "SELECT ?.", []string{"name"}},
		{"SELECT :a.b, :a..b", "SELECT ?, ?..b", []string{"a.b", "a"}},
		{"SELECT :a::int, x:=:b, y::text", "SELECT ?::int, x:=?, y::text", []string{"a", "b"}},
		{"SELECT '#> :no', :yes -- :no\n", "SELECT '#> :no', ? -- :no\n", []string{"yes"}},
	}
	for _, tc := range cases {
		bound, names, err := compileNamedQuery(tc.query, QUESTION)
		if err != nil || bound != tc.bound || !reflect.DeepEqual(names, tc.names) {
			t.Errorf("compile(%q) = (%q, %v, %v), want (%q, %v)", tc.query, bound, names, err, tc.bound, tc.names)
		}
	}
}

func TestNamedfixNamedArgValidation(t *testing.T) {
	for _, arg := range []any{nil, 42, "x", true, 1.5, []byte("x"), (*struct{ A int })(nil), map[int]any{1: 2}} {
		if _, _, err := Named("SELECT :a", arg); err == nil {
			t.Errorf("Named with %T: expected error, got nil", arg)
		}
	}
	// map[string]string and named map types bind.
	type namedMap map[string]any
	q, args, err := Named("SELECT :a, :b", map[string]string{"a": "1", "b": "2"})
	if err != nil || q != "SELECT ?, ?" || !reflect.DeepEqual(args, []any{"1", "2"}) {
		t.Fatalf("map[string]string: %q %v %v", q, args, err)
	}
	if _, args, err = Named("SELECT :a", namedMap{"a": 9}); err != nil || args[0] != 9 {
		t.Fatalf("named map type: %v %v", args, err)
	}
}

// --- Named IN --------------------------------------------------------------

func TestNamedfixNamedIn(t *testing.T) {
	// Map arg, repeated placeholder, literal untouched.
	db, drv := namedfixDB(t)
	rows, err := db.NamedQuery(
		"SELECT ':ids' AS lit FROM t WHERE id IN (:ids) OR parent IN (:ids) AND x = :x",
		map[string]any{"ids": []int{1, 2}, "x": 3})
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	got := drv.queries[0]
	wantQ := "SELECT ':ids' AS lit FROM t WHERE id IN (?,?) OR parent IN (?,?) AND x = ?"
	if got.query != wantQ || !reflect.DeepEqual(got.args, []driver.Value{int64(1), int64(2), int64(1), int64(2), int64(3)}) {
		t.Fatalf("map IN: %q %v", got.query, got.args)
	}

	// Struct arg IN expansion.
	type filter struct {
		IDs []int `db:"ids"`
		X   int   `db:"x"`
	}
	rows, err = db.NamedQuery("SELECT * FROM t WHERE id IN (:ids) AND x = :x", filter{IDs: []int{4, 5}, X: 6})
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	got = drv.queries[1]
	if got.query != "SELECT * FROM t WHERE id IN (?,?) AND x = ?" ||
		!reflect.DeepEqual(got.args, []driver.Value{int64(4), int64(5), int64(6)}) {
		t.Fatalf("struct IN: %q %v", got.query, got.args)
	}

	// Empty slice, direct form, comma list of placeholders.
	q, arg, _ := prepareNamedInQueryMapper("SELECT * FROM t WHERE id IN (:ids)", map[string]any{"ids": []int{}}, mapper())
	if q != "SELECT * FROM t WHERE id IN (SELECT NULL WHERE 1=0)" {
		t.Fatalf("empty IN: %q (%v)", q, arg)
	}
	bound, args, err := bindNamedQuery(QUESTION, "SELECT * FROM t WHERE id IN :ids", map[string]any{"ids": []int{1, 2}}, mapper())
	if err != nil || bound != "SELECT * FROM t WHERE id IN (?,?)" || len(args) != 2 {
		t.Fatalf("direct IN: %q %v %v", bound, args, err)
	}
	bound, args, err = bindNamedQuery(QUESTION, "SELECT * FROM t WHERE id IN (:a, :b)",
		map[string]any{"a": []int{1, 2}, "b": []int{3}}, mapper())
	if err != nil || bound != "SELECT * FROM t WHERE id IN (?,?, ?)" || len(args) != 3 {
		t.Fatalf("comma IN: %q %v %v", bound, args, err)
	}
	// IN inside a comment/string is not rewritten.
	bound, _, err = bindNamedQuery(QUESTION, "SELECT * FROM t /* id IN (:ids) */ WHERE x = :x",
		map[string]any{"ids": []int{1}, "x": 2}, mapper())
	if err != nil || !strings.Contains(bound, "/* id IN (:ids) */") {
		t.Fatalf("comment IN rewritten: %q %v", bound, err)
	}
}

// --- bindArray -------------------------------------------------------------

func TestNamedfixBindArray(t *testing.T) {
	type row struct {
		Name string `db:"name"`
		N    int    `db:"n"`
	}
	rows := []row{{"a", 1}, {"b", 2}}
	// Literal parens inside the tuple and a repeated param outside VALUES.
	bound, args, err := bindNamedMapper(QUESTION,
		"INSERT INTO t (name, n, note) VALUES (:name, :n, '(x)') ON CONFLICT DO UPDATE SET n = :n",
		rows, mapper())
	if err != nil {
		t.Fatal(err)
	}
	want := "INSERT INTO t (name, n, note) VALUES (?, ?, '(x)'),(?, ?, '(x)') ON CONFLICT DO UPDATE SET n = ?"
	if bound != want {
		t.Fatalf("bound:\n got %q\nwant %q", bound, want)
	}
	if !reflect.DeepEqual(args, []any{"a", 1, "b", 2, 1}) {
		t.Fatalf("args %v", args)
	}
	// Param before VALUES binds once from the first element, in order.
	bound, args, err = bindNamedMapper(DOLLAR,
		"INSERT INTO t (n) SELECT :n WHERE EXISTS (SELECT 1) UNION ALL SELECT :n",
		rows, mapper())
	if err == nil {
		t.Fatalf("slice without VALUES should error, got %q %v", bound, args)
	}
	if _, _, err := bindNamedMapper(QUESTION, "UPDATE t SET n = :n", rows, mapper()); err == nil {
		t.Fatal("slice UPDATE without VALUES should error")
	}
	// Single element needs no VALUES tuple.
	bound, args, err = bindNamedMapper(QUESTION, "UPDATE t SET n = :n", rows[:1], mapper())
	if err != nil || bound != "UPDATE t SET n = ?" || !reflect.DeepEqual(args, []any{1}) {
		t.Fatalf("single: %q %v %v", bound, args, err)
	}
}

// --- Rebind / In JSON operators --------------------------------------------

func TestNamedfixRebindAndInJSONOperators(t *testing.T) {
	q := "SELECT * FROM t WHERE data ? 'key' AND tags ?| array['a'] AND meta ?& array['b'] AND doc @? '$.x' AND id = ? AND name = ?"
	want := "SELECT * FROM t WHERE data ? 'key' AND tags ?| array['a'] AND meta ?& array['b'] AND doc @? '$.x' AND id = $1 AND name = $2"
	if got := Rebind(DOLLAR, q); got != want {
		t.Fatalf("Rebind:\n got %q\nwant %q", got, want)
	}
	if got := Rebind(DOLLAR, "SELECT '?' AS lit, ? /* ? */"); got != "SELECT '?' AS lit, $1 /* ? */" {
		t.Fatalf("Rebind literals: %q", got)
	}
	if got := Rebind(AT, "SELECT * FROM t WHERE a = ? AND b = ?"); got != "SELECT * FROM t WHERE a = @p1 AND b = @p2" {
		t.Fatalf("Rebind AT fast path: %q", got)
	}
	if got := Rebind(DOLLAR, "SELECT a ?? b, ?"); got != "SELECT a ? b, $1" {
		t.Fatalf("Rebind ??: %q", got)
	}
	bound, args, err := In("SELECT * FROM t WHERE data ? 'k' AND id IN (?) AND x = ?",
		[]int{1, 2}, 9)
	if err != nil || bound != "SELECT * FROM t WHERE data ? 'k' AND id IN (?, ?) AND x = ?" || len(args) != 3 {
		t.Fatalf("In JSON: %q %v %v", bound, args, err)
	}
}

// --- LimitQuery / WithReturning --------------------------------------------

func TestNamedfixLimitAndReturning(t *testing.T) {
	cases := []struct{ driver, query, want string }{
		{"", "SELECT * FROM users LIMIT 20 OFFSET 5", "SELECT * FROM users LIMIT 1 OFFSET 5"},
		{"", "SELECT * FROM users OFFSET 5", "SELECT * FROM users LIMIT 1 OFFSET 5"},
		{"", "SELECT * FROM users FOR UPDATE", "SELECT * FROM users LIMIT 1 FOR UPDATE"},
		{"", "SELECT * FROM users LIMIT 20 FOR UPDATE OF users NOWAIT", "SELECT * FROM users LIMIT 1 FOR UPDATE OF users NOWAIT"},
		{"", "SELECT * FROM users OFFSET 5 FOR SHARE", "SELECT * FROM users LIMIT 1 OFFSET 5 FOR SHARE"},
		{"mysql", "SELECT * FROM users LIMIT 5, 20", "SELECT * FROM users LIMIT 1 OFFSET 5"},
		{"", "SELECT * FROM users LIMIT ?", "SELECT * FROM users LIMIT ?"},
		{"", "SELECT * FROM users OFFSET 5 ROWS FETCH FIRST 20 ROWS ONLY", "SELECT * FROM users OFFSET 5 ROWS FETCH FIRST 1 ROWS ONLY"},
		{"oracle", "SELECT * FROM users OFFSET 5 ROWS", "SELECT * FROM users OFFSET 5 ROWS FETCH FIRST 1 ROWS ONLY"},
		{"oracle", "SELECT * FROM users FOR UPDATE", "SELECT * FROM users FETCH FIRST 1 ROWS ONLY FOR UPDATE"},
		{"mssql", "SELECT id FROM users ORDER BY id OFFSET 5 ROWS", "SELECT id FROM users ORDER BY id OFFSET 5 ROWS FETCH NEXT 1 ROWS ONLY"},
	}
	for _, tc := range cases {
		if got := LimitQueryForDriver(tc.driver, tc.query); got != tc.want {
			t.Errorf("Limit(%s, %q) = %q, want %q", tc.driver, tc.query, got, tc.want)
		}
	}
	if got := WithReturning("UPDATE users SET active=true RETURNING id, email"); got != "UPDATE users SET active=true RETURNING id, email" {
		t.Errorf("WithReturning preserve: %q", got)
	}
	if got := WithReturning("INSERT INTO logs(note) VALUES ('returning id')"); got != "INSERT INTO logs(note) VALUES ('returning id') RETURNING *" {
		t.Errorf("WithReturning append: %q", got)
	}
}

// --- ReplacePlaceholders ---------------------------------------------------

func TestNamedfixReplacePlaceholders(t *testing.T) {
	cases := map[string]string{
		"SELECT * FROM t WHERE id = @id":                      "SELECT * FROM t WHERE id = :id",
		"SELECT @var := 1, @other":                            "SELECT @var := 1, :other",
		"SET @var = 1, @other = 2":                            "SET @var = 1, @other = 2",
		"UPDATE t SET x = @x, y = @y":                         "UPDATE t SET x = :x, y = :y",
		"SELECT @@global.sql_mode, @@session.tx_isolation":    "SELECT @@global.sql_mode, @@session.tx_isolation",
		"SELECT $$ @no $$, $tag$ @no $tag$, @yes":             "SELECT $$ @no $$, $tag$ @no $tag$, :yes",
		"SELECT '@no', /* @no /* @no */ @no */ @yes -- @no\n": "SELECT '@no', /* @no /* @no */ @no */ :yes -- @no\n",
		"SELECT * FROM t WHERE a @> @b AND c <@ @d":           "SELECT * FROM t WHERE a @> :b AND c <@ :d",
		"SELECT @a.b, @c.":                                    "SELECT :a.b, :c.",
	}
	for in, want := range cases {
		if got := ReplacePlaceholders(in); got != want {
			t.Errorf("ReplacePlaceholders(%q) = %q, want %q", in, got, want)
		}
	}
}

// --- Template opt-in -------------------------------------------------------

func TestNamedfixTemplateOptIn(t *testing.T) {
	defer EnableTemplateRendering(false)
	EnableTemplateRendering(false)
	q, err := SanitizeQuery("SELECT {{ missing }}", map[string]any{})
	if err != nil || q != "SELECT {{ missing }}" {
		t.Fatalf("default must pass through literally: %q %v", q, err)
	}
	// Per-call opt-in.
	q, err = SanitizeQueryWithOptions("SELECT {{x}}", []SanitizeOption{WithTemplateRendering(true)}, map[string]any{"x": 42})
	if err != nil || !strings.Contains(q, "42") {
		t.Fatalf("per-call render: %q %v", q, err)
	}
	// Explicit render.
	q, err = RenderTemplateQuery("SELECT {{x}}", map[string]any{"x": 7})
	if err != nil || !strings.Contains(q, "7") {
		t.Fatalf("RenderTemplateQuery: %q %v", q, err)
	}
	if _, err := RenderTemplateQuery("SELECT {{ missing }}", map[string]any{}); err == nil {
		t.Fatal("RenderTemplateQuery missing key should error")
	}
	// Process-wide opt-in, and per-call opt-out overriding it.
	EnableTemplateRendering(true)
	if _, err := SanitizeQuery("SELECT {{ missing }}", map[string]any{}); err == nil {
		t.Fatal("enabled template rendering should error on missing key")
	}
	q, err = SanitizeQueryWithOptions("SELECT {{ missing }}", []SanitizeOption{WithTemplateRendering(false)}, map[string]any{})
	if err != nil || q != "SELECT {{ missing }}" {
		t.Fatalf("per-call opt-out: %q %v", q, err)
	}
}

// --- SafeQuery -------------------------------------------------------------

func TestNamedfixSafeQuery(t *testing.T) {
	defer SetSafeQueryEnabled(false)
	defer func() { EnableSafeQuery = false }()
	SetSafeQueryEnabled(true)

	// Recursive checks through map/struct/slice arguments.
	type arg struct{ Name string }
	for _, a := range []any{
		map[string]any{"x": "a OR 1=1"},
		map[string]any{"x": []any{map[string]any{"y": "a UNION SELECT b"}}},
		arg{Name: "x; DROP TABLE t"},
		[]string{"ok", "sleep(5)"},
		[]byte("a OR 1=1"),
	} {
		if err := SafeQuery("SELECT * FROM t WHERE x = ?", a); err == nil {
			t.Errorf("SafeQuery(%#v): expected error", a)
		}
	}
	// Cyclic structures terminate.
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	if err := SafeQuery("SELECT 1", cyclic); err != nil {
		t.Fatalf("cyclic arg: %v", err)
	}
	// #>/#- are operators: legitimate use passes, and text after them is
	// still checked (the old comment-strip bypass).
	if err := SafeQuery("SELECT data #> '{a}', data #- '{b}' FROM t WHERE id = ?", 1); err != nil {
		t.Fatalf("JSON operators flagged: %v", err)
	}
	if err := SafeQuery("SELECT data #- '{a}' FROM t WHERE x = 1 OR 1=1"); err == nil {
		t.Fatal("#- bypass: injection after operator not detected")
	}
	if got := string(RemoveSQLComments([]byte("SELECT data #> '{a}' /* x /* y */ z */ FROM t # comment\nWHERE id = 1"))); strings.Contains(got, "comment") || !strings.Contains(got, "#>") || strings.Contains(got, "z */") {
		t.Fatalf("RemoveSQLComments: %q", got)
	}
	// Off by default via the atomic switch; legacy var still honoured.
	SetSafeQueryEnabled(false)
	if err := SafeQuery("DROP TABLE t"); err != nil {
		t.Fatalf("disabled SafeQuery: %v", err)
	}
	EnableSafeQuery = true
	if err := SafeQuery("DROP TABLE t"); err == nil {
		t.Fatal("legacy EnableSafeQuery not honoured")
	}
	EnableSafeQuery = false
}

// --- Hook contract ---------------------------------------------------------

func TestNamedfixHookScopeNamedInjection(t *testing.T) {
	db, drv := namedfixDB(t)
	calls := 0
	db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		calls++
		m, ok := args[0].(map[string]any)
		if !ok {
			return ctx, query, args, fmt.Errorf("args[0] is %T, want map", args[0])
		}
		copy := make(map[string]any, len(m)+1)
		for k, v := range m {
			copy[k] = v
		}
		copy["__squealx_scope_0"] = 99
		return ctx, query + " AND tenant_id = :__squealx_scope_0", []any{copy}, nil
	})
	original := map[string]any{"id": 5}
	if _, err := db.NamedExec("UPDATE t SET x = 1 WHERE id = :id", original); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("hook ran %d times, want exactly 1", calls)
	}
	if _, mutated := original["__squealx_scope_0"]; mutated {
		t.Fatal("caller map mutated")
	}
	got := drv.execs[0]
	if got.query != "UPDATE t SET x = 1 WHERE id = ? AND tenant_id = ?" ||
		!reflect.DeepEqual(got.args, []driver.Value{int64(5), int64(99)}) {
		t.Fatalf("exec: %q %v", got.query, got.args)
	}
}

func TestNamedfixHookPositionalInsertion(t *testing.T) {
	db, drv := namedfixDB(t)
	// Legacy-style hook inserting a positional arg before the named map.
	db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		return ctx, "UPDATE t SET x = 1 WHERE tenant_id = ? AND id = :id",
			[]any{99, args[0]}, nil
	})
	if _, err := db.NamedExec("UPDATE t SET x = 1 WHERE id = :id", map[string]any{"id": 5}); err != nil {
		t.Fatal(err)
	}
	got := drv.execs[0]
	if !reflect.DeepEqual(got.args, []driver.Value{int64(99), int64(5)}) {
		t.Fatalf("args %v", got.args)
	}

	// Extra positional args with no '?' placeholder are an error, not a
	// silently corrupted bind.
	db2, _ := namedfixDB(t)
	db2.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		return ctx, query, []any{args[0], 99}, nil
	})
	if _, err := db2.NamedExec("UPDATE t SET x = 1 WHERE id = :id", map[string]any{"id": 5}); err == nil {
		t.Fatal("expected positional-count error")
	}
	// Hook replacing the named arg with a scalar errors, never panics.
	db3, _ := namedfixDB(t)
	db3.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		return ctx, query, []any{42}, nil
	})
	if _, err := db3.NamedExec("UPDATE t SET x = 1 WHERE id = :id", map[string]any{"id": 5}); err == nil {
		t.Fatal("expected scalar named arg error")
	}
	if _, err := db3.NamedExec("UPDATE t SET x = 1 WHERE id = :id", nil); err == nil {
		t.Fatal("NamedExec nil arg should error")
	}
}

func TestNamedfixTxNamedAndQueryRowDeny(t *testing.T) {
	db, drv := namedfixDB(t)
	deny := errors.New("scope denied")
	db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		if strings.Contains(query, "secret") {
			return ctx, query, args, deny
		}
		if m, ok := args[0].(map[string]any); ok {
			copy := make(map[string]any, len(m)+1)
			for k, v := range m {
				copy[k] = v
			}
			copy["__squealx_scope_0"] = 3
			return ctx, query + " AND tenant_id = :__squealx_scope_0", []any{copy}, nil
		}
		return ctx, query, args, nil
	})
	tx, err := db.BeginTxx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.NamedExec("UPDATE t SET x = 1 WHERE id = :id", map[string]any{"id": 1}); err != nil {
		t.Fatal(err)
	}
	if got := drv.execs[0]; !reflect.DeepEqual(got.args, []driver.Value{int64(1), int64(3)}) {
		t.Fatalf("tx named exec args %v", got.args)
	}
	row := tx.QueryRowContext(context.Background(), "SELECT * FROM secret")
	if row == nil {
		t.Fatal("Tx.QueryRowContext returned nil Row on hook deny")
	}
	var id int
	if err := row.Scan(&id); !errors.Is(err, deny) {
		t.Fatalf("Tx.QueryRowContext scan err = %v, want deny", err)
	}
	rowx := tx.QueryRowxContext(context.Background(), "SELECT * FROM secret")
	if rowx == nil || !errors.Is(rowx.Err(), deny) {
		t.Fatalf("Tx.QueryRowxContext = %v", rowx)
	}
}

func TestNamedfixMustExecPanics(t *testing.T) {
	db, _ := namedfixDB(t)
	defer SetSafeQueryEnabled(false)
	SetSafeQueryEnabled(true)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("MustExec should panic on sanitize error")
			}
		}()
		db.MustExec("DROP TABLE t")
	}()
	SetSafeQueryEnabled(false)
	db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		return ctx, query, args, errors.New("denied")
	})
	for _, fn := range []func(){
		func() { db.MustExec("UPDATE t SET x = ?", 1) },
		func() { db.MustInExec("UPDATE t SET x = 1 WHERE id IN (?)", []int{1}) },
		func() { db.MustExecContext(context.Background(), "UPDATE t SET x = ?", 1) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("Must* should panic on hook deny")
				}
			}()
			fn()
		}()
	}
}

func TestNamedfixNamedStmtUnsafeDoesNotMutate(t *testing.T) {
	orig := &NamedStmt{Stmt: &Stmt{}}
	unsafe := orig.Unsafe()
	if orig.Stmt.unsafe || !unsafe.Stmt.unsafe {
		t.Fatal("Unsafe mutated the original statement")
	}
	if _, err := orig.Exec(nil); err == nil {
		t.Fatal("NamedStmt.Exec(nil) should error")
	}
	if row := orig.QueryRow(42); row == nil || row.Err() == nil {
		t.Fatal("NamedStmt.QueryRow(scalar) should return error row")
	}
}

func TestNamedfixBindArrayBeforeValuesAndHybridDollar(t *testing.T) {
	type row struct {
		N int `db:"n"`
	}
	bound, args, err := bindNamedMapper(QUESTION,
		"WITH x AS (SELECT :n AS m) INSERT INTO t (n) VALUES (:n)",
		[]row{{1}, {2}}, mapper())
	if err != nil || bound != "WITH x AS (SELECT ? AS m) INSERT INTO t (n) VALUES (?),(?)" ||
		!reflect.DeepEqual(args, []any{1, 1, 2}) {
		t.Fatalf("before VALUES: %q %v %v", bound, args, err)
	}
	// Positional hook args merge in placeholder order and renumber for $n.
	bound, args, err = bindNamedWithPositional(DOLLAR,
		"UPDATE t SET x = :x WHERE tenant_id = ? AND id = :id",
		map[string]any{"x": 1, "id": 2}, []any{99}, mapper())
	if err != nil || bound != "UPDATE t SET x = $1 WHERE tenant_id = $2 AND id = $3" ||
		!reflect.DeepEqual(args, []any{1, 99, 2}) {
		t.Fatalf("hybrid dollar: %q %v %v", bound, args, err)
	}
}

func TestNamedfixContextHookAndPrepareNamedAt(t *testing.T) {
	db, drv := namedfixDB(t)
	calls := 0
	db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
		calls++
		if m, ok := args[0].(map[string]any); ok {
			copy := make(map[string]any, len(m)+1)
			for k, v := range m {
				copy[k] = v
			}
			copy["__squealx_scope_0"] = 8
			return ctx, query + " AND tenant_id = :__squealx_scope_0", []any{copy}, nil
		}
		return ctx, query, args, nil
	})
	rows, err := db.NamedQueryContext(context.Background(),
		"SELECT id FROM t WHERE id = :id", map[string]any{"id": 4})
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if calls != 1 || !reflect.DeepEqual(drv.queries[0].args, []driver.Value{int64(4), int64(8)}) {
		t.Fatalf("context hook calls=%d args=%v", calls, drv.queries[0].args)
	}
	stmt, err := db.PrepareNamed("UPDATE t SET x = @x WHERE id = @id")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if !reflect.DeepEqual(stmt.Params, []string{"x", "id"}) {
		t.Fatalf("PrepareNamed @ params %v", stmt.Params)
	}
	if _, err := stmt.Exec(map[string]any{"x": 1, "id": 2}); err != nil {
		t.Fatal(err)
	}
}
