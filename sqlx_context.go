package squealx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
)

// ConnectContext to a database and verify with a ping.
func ConnectContext(ctx context.Context, driverName, dataSourceName, id string) (*DB, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	db, err := Open(driverName, dataSourceName, id)
	if err != nil {
		return nil, err
	}
	if err = db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// QueryerContext is an interface used by GetContext and SelectContext
type QueryerContext interface {
	QueryContext(ctx context.Context, query string, args ...any) (SQLRows, error)
	QueryxContext(ctx context.Context, query string, args ...any) (*Rows, error)
	QueryRowxContext(ctx context.Context, query string, args ...any) *Row
}

// PreparerContext is an interface used by PreparexContext.
type PreparerContext interface {
	PrepareContext(ctx context.Context, query string) (SQLStmt, error)
}

// ExecerContext is an interface used by MustExecContext and LoadFileContext
type ExecerContext interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// ExtContext is a union interface which can bind, query, and exec, with Context
// used by NamedQueryContext and NamedExecContext.
type ExtContext interface {
	binder
	QueryerContext
	ExecerContext
}

// SelectContext executes a query using the provided Queryer, and StructScans
// each row into dest, which must be a slice.  If the slice elements are
// scannable, then the result set must have only one column.  Otherwise,
// StructScan is used. The *sql.Rows are closed automatically.
// Any placeholder parameters are replaced with supplied args.
func SelectContext(ctx context.Context, q QueryerContext, dest any, query string, args ...any) error {
	rows, err := q.QueryxContext(ctx, query, args...)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanAllAndCloseContext(ctx, rows, dest, false)
}

// PreparexContext prepares a statement.
//
// The provided context is used for the preparation of the statement, not for
// the execution of the statement.
func PreparexContext(ctx context.Context, p PreparerContext, query string) (*Stmt, error) {
	s, err := p.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &Stmt{SQLStmt: s, unsafe: isUnsafe(p), Mapper: mapperFor(p)}, err
}

// GetContext does a QueryRow using the provided Queryer, and scans the
// resulting row to dest.  If dest is scannable, the result must only have one
// column. Otherwise, StructScan is used.  Get will return sql.ErrNoRows like
// row.Scan would. Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func GetContext(ctx context.Context, q QueryerContext, dest any, query string, args ...any) error {
	r := q.QueryRowxContext(ctx, query, args...)
	return r.scanAny(dest, false)
}

// LoadFileContext exec's every statement in a file (as a single call to Exec).
// LoadFileContext may return a nil *sql.Result if errors are encountered
// locating or reading the file at path.  LoadFile reads the entire file into
// memory, so it is not suitable for loading large data dumps, but can be useful
// for initializing schemas or loading indexes.
//
// FIXME: this does not really work with multi-statement files for mattn/go-sqlite3
// or the go-mysql-driver/mysql drivers;  pq seems to be an exception here.  Detecting
// this by requiring something with DriverName() and then attempting to split the
// queries will be difficult to get right, and its current driver-specific behavior
// is deemed at least not complex in its incorrectness.
func LoadFileContext(ctx context.Context, e ExecerContext, path string) (*sql.Result, error) {
	realpath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	contents, err := os.ReadFile(realpath)
	if err != nil {
		return nil, err
	}
	res, err := e.ExecContext(ctx, string(contents))
	return &res, err
}

// MustExecContext execs the query using e and panics if there was an error.
// Any placeholder parameters are replaced with supplied args.
func MustExecContext(ctx context.Context, e ExecerContext, query string, args ...any) sql.Result {
	res, err := e.ExecContext(ctx, query, args...)
	if err != nil {
		panic(err)
	}
	return res
}

// PrepareNamedContext returns an sqlx.NamedStmt
func (db *DB) PrepareNamedContext(ctx context.Context, query string) (*NamedStmt, error) {
	return prepareNamedContext(ctx, db, query)
}

// NamedQueryContext using this DB. Before-hooks run once at the named
// stage; see the hook contract in named.go.
func (db *DB) NamedQueryContext(ctx context.Context, query string, arg any) (*Rows, error) {
	return executeNamed(ctx, db, db.driverName, db.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := db.cachedQuery(ctx, q, args)
			return wrapRows(rows, err, db.Mapper, db.unsafe)
		})
}

// NamedExecContext using this DB. Before-hooks run once at the named stage;
// see the hook contract in named.go.
func (db *DB) NamedExecContext(ctx context.Context, query string, arg any) (sql.Result, error) {
	return executeNamed(ctx, db, db.driverName, db.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (sql.Result, error) {
			return db.cachedExec(ctx, q, args)
		})
}

// NamedSelectContext using this DB.
func (db *DB) NamedSelectContext(ctx context.Context, dest any, query string, arg any) error {
	sanitized, err := SanitizeQuery(query, arg)
	if err != nil {
		return err
	}
	if !IsNamedQuery(sanitized) {
		return db.SelectContext(ctx, dest, sanitized, arg)
	}
	rows, err := db.namedQuerySanitized(ctx, sanitized, arg, true)
	if err != nil {
		return err
	}
	return scanAllAndCloseContext(ctx, rows, dest, false)
}

// NamedGetContext using this DB.
func (db *DB) NamedGetContext(ctx context.Context, dest any, query string, arg any) error {
	rows, err := db.NamedQueryContext(ctx, query, arg)
	if err != nil {
		return err
	}
	row := &Row{rows: rows, unsafe: db.unsafe, Mapper: db.Mapper}
	return row.scanAny(dest, false)
}

func (db *DB) QueryContext(ctx context.Context, query string, args ...any) (SQLRows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (SQLRows, error) {
		return db.cachedQuery(ctx, query, args)
	}
	return handleTwo(fn, db, ctx, query, args...)
}

func (db *DB) QueryRowContext(ctx context.Context, query string, args ...any) SQLRow {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := db.cachedQuery(ctx, query, args)
		return &Row{rows: rows, err: err, unsafe: db.unsafe, Mapper: db.Mapper}, err
	}
	row, hookErr := handleTwo(fn, db, ctx, query, args...)
	if hookErr != nil {
		if row != nil {
			hookErr = joinCloseError(hookErr, closeIfPossible(row.rows))
		}
		return &Row{err: hookErr, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	if row == nil {
		return &Row{err: errors.New("squealx: query row returned no row wrapper"), unsafe: db.unsafe, Mapper: db.Mapper}
	}
	return row
}

func (db *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return db.cachedExec(ctx, query, args)
	}
	return handleTwo(fn, db, ctx, query, args...)
}

// SelectContext using this DB.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	return SelectContext(ctx, db, dest, query, args...)
}

// GetContext using this DB.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (db *DB) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	return GetContext(ctx, db, dest, query, args...)
}

// PreparexContext returns an sqlx.Stmt instead of a sql.Stmt.
//
// The provided context is used for the preparation of the statement, not for
// the execution of the statement.
func (db *DB) PreparexContext(ctx context.Context, query string) (*Stmt, error) {
	return PreparexContext(ctx, db, query)
}

// QueryxContext queries the database and returns an *sqlx.Rows.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) QueryxContext(ctx context.Context, query string, args ...any) (*Rows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (*Rows, error) {
		r, err := db.cachedQuery(ctx, query, args)
		return wrapRows(r, err, db.Mapper, db.unsafe)
	}
	return handleTwo(fn, db, ctx, query, args...)
}

// QueryRowxContext queries the database and returns an *sqlx.Row.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) QueryRowxContext(ctx context.Context, query string, args ...any) *Row {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := db.cachedQuery(ctx, query, args)
		return &Row{rows: rows, err: err, unsafe: db.unsafe, Mapper: db.Mapper}, err
	}
	row, hookErr := handleTwo(fn, db, ctx, query, args...)
	if hookErr != nil {
		if row != nil {
			hookErr = joinCloseError(hookErr, closeIfPossible(row.rows))
		}
		return &Row{err: hookErr, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	if row == nil {
		return &Row{err: errors.New("squealx: query row returned no row wrapper"), unsafe: db.unsafe, Mapper: db.Mapper}
	}
	return row
}

// TransactionTx txWrapper use sql.Tx
func (db *DB) TransactionTx(ctx context.Context, opts *sql.TxOptions, fn func(tx SQLTx) error) error {
	tx, err := db.SQLDB.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	// Roll back on panic so the connection/locks are not leaked; the panic
	// itself propagates to the caller.
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()
	if err = fn(tx); err == nil {
		return tx.Commit()
	}
	if _err := tx.Rollback(); _err == nil {
		return err
	} else {
		return fmt.Errorf("rollBack err: %w original err:%w", _err, err)
	}
}

// TransactionTxx txWrapper use sqlx.Tx
func (db *DB) TransactionTxx(ctx context.Context, opts *sql.TxOptions, fn func(tx *Tx) error) error {
	txx, err := db.BeginTxx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = txx.Rollback()
			panic(p)
		}
	}()
	if err = fn(txx); err == nil {
		return txx.Commit()
	}
	if _err := txx.Rollback(); _err == nil {
		return err
	} else {
		return fmt.Errorf("rollBack err: %w original err:%w", _err, err)
	}
}

// MustBeginTx starts a transaction, and panics on error.  Returns an *sqlx.Tx instead
// of an *sql.Tx.
//
// The provided context is used until the transaction is committed or rolled
// back. If the context is canceled, the sql package will roll back the
// transaction. Tx.Commit will return an error if the context provided to
// MustBeginContext is canceled.
func (db *DB) MustBeginTx(ctx context.Context, opts *sql.TxOptions) *Tx {
	tx, err := db.BeginTxx(ctx, opts)
	if err != nil {
		panic(err)
	}
	return tx
}

// MustExecContext (panic) runs MustExec using this database. It panics on
// any error, including sanitize and hook errors.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) MustExecContext(ctx context.Context, query string, args ...any) sql.Result {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		panic(err)
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return db.cachedExec(ctx, query, args)
	}
	res, err := handleTwo(fn, db, ctx, query, args...)
	if err != nil {
		panic(err)
	}
	return res
}

// BeginTxx begins a transaction and returns an *sqlx.Tx instead of an
// *sql.Tx.
//
// The provided context is used until the transaction is committed or rolled
// back. If the context is canceled, the sql package will roll back the
// transaction. Tx.Commit will return an error if the context provided to
// BeginxContext is canceled.
func (db *DB) BeginTxx(ctx context.Context, opts *sql.TxOptions) (*Tx, error) {
	tx, err := db.SQLDB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	hooks := db.hooks.snapshot()
	return &Tx{SQLTx: tx, driverName: db.driverName, unsafe: db.unsafe, Mapper: db.Mapper, beforeHooks: hooks.before, afterHooks: hooks.after, onError: hooks.onErr, hookCtx: ctx}, nil
}

// Connx returns an *sqlx.Conn instead of an *sql.Conn.
func (db *DB) Connx(ctx context.Context) (*Conn, error) {
	conn, err := db.SQLDB.Conn(ctx)
	if err != nil {
		return nil, err
	}

	return &Conn{SQLConn: conn, driverName: db.driverName, unsafe: db.unsafe, Mapper: db.Mapper}, nil
}

// BeginTxx begins a transaction and returns an *sqlx.Tx instead of an
// *sql.Tx.
//
// The provided context is used until the transaction is committed or rolled
// back. If the context is canceled, the sql package will roll back the
// transaction. Tx.Commit will return an error if the context provided to
// BeginxContext is canceled.
func (c *Conn) BeginTxx(ctx context.Context, opts *sql.TxOptions) (*Tx, error) {
	tx, err := c.SQLConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &Tx{SQLTx: tx, driverName: c.driverName, unsafe: c.unsafe, Mapper: c.Mapper, hookCtx: ctx}, err
}

// With starts a transaction and do the give handle.
//
// The provided context is used until the transaction is committed or rolled back.
// If the context is canceled, the sql package will roll back
// the transaction. Tx.Commit will return an error if the context provided to
// BeginTx is canceled.
//
// The provided TxOptions is optional and may be nil if defaults should be used.
// If a non-default isolation level is used that the driver doesn't support,
// an error will be returned.
func (c *Conn) With(handle func(tx SQLTx) error) error {
	tx, err := c.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// WithTx starts a transaction and do the give handle.
//
// The provided context is used until the transaction is committed or rolled back.
// If the context is canceled, the sql package will roll back
// the transaction. Tx.Commit will return an error if the context provided to
// BeginTx is canceled.
//
// The provided TxOptions is optional and may be nil if defaults should be used.
// If a non-default isolation level is used that the driver doesn't support,
// an error will be returned.
func (c *Conn) WithTx(ctx context.Context, opts *sql.TxOptions, handle func(tx SQLTx) error) error {
	tx, err := c.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Withx begins a transaction and returns an *sqlx.Tx instead of an
// *sql.Tx and do the give handle.
//
// The provided context is used until the transaction is committed or rolled
// back. If the context is canceled, the sql package will roll back the
// transaction. Tx.Commit will return an error if the context provided to
// BeginxContext is canceled.
func (c *Conn) Withx(handle func(tx *Tx) error) error {
	tx, err := c.BeginTxx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// WithTxx begins a transaction and returns an *sqlx.Tx instead of an
// *sql.Tx and do the give handle.
//
// The provided context is used until the transaction is committed or rolled
// back. If the context is canceled, the sql package will roll back the
// transaction. Tx.Commit will return an error if the context provided to
// BeginxContext is canceled.
func (c *Conn) WithTxx(ctx context.Context, opts *sql.TxOptions, handle func(tx *Tx) error) error {
	tx, err := c.BeginTxx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// SelectContext using this Conn.
// Any placeholder parameters are replaced with supplied args.
func (c *Conn) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return SelectContext(ctx, c, dest, query, args...)
}

// NamedQueryContext within a transaction. Before-hooks run once at the
// named stage; see the hook contract in named.go.
func (tx *Tx) NamedQueryContext(ctx context.Context, query string, arg any) (*Rows, error) {
	return executeNamed(ctx, tx, tx.driverName, tx.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := tx.SQLTx.QueryContext(ctx, q, args...)
			return wrapRows(rows, err, tx.Mapper, tx.unsafe)
		})
}

// NamedSelectContext within a transaction.
func (tx *Tx) NamedSelectContext(ctx context.Context, dest any, query string, arg any) error {
	sanitized, err := SanitizeQuery(query, arg)
	if err != nil {
		return err
	}
	if !IsNamedQuery(sanitized) {
		return tx.SelectContext(ctx, dest, sanitized, arg)
	}
	rows, err := tx.namedQuerySanitized(ctx, sanitized, arg, true)
	if err != nil {
		return err
	}
	return scanAllAndCloseContext(ctx, rows, dest, false)
}

// NamedGetContext within a transaction.
func (tx *Tx) NamedGetContext(ctx context.Context, dest any, query string, arg any) error {
	rows, err := tx.NamedQueryContext(ctx, query, arg)
	if err != nil {
		return err
	}
	row := &Row{rows: rows, unsafe: tx.unsafe, Mapper: tx.Mapper}
	return row.scanAny(dest, false)
}

// GetContext using this Conn.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (c *Conn) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return GetContext(ctx, c, dest, query, args...)
}

// PreparexContext returns an sqlx.Stmt instead of a sql.Stmt.
//
// The provided context is used for the preparation of the statement, not for
// the execution of the statement.
func (c *Conn) PreparexContext(ctx context.Context, query string) (*Stmt, error) {
	return PreparexContext(ctx, c, query)
}

// QueryxContext queries the database and returns an *sqlx.Rows.
// Any placeholder parameters are replaced with supplied args.
func (c *Conn) QueryxContext(ctx context.Context, query string, args ...any) (*Rows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	r, err := c.SQLConn.QueryContext(ctx, query, args...)
	return wrapRows(r, err, c.Mapper, c.unsafe)
}

// QueryRowxContext queries the database and returns an *sqlx.Row.
// Any placeholder parameters are replaced with supplied args.
func (c *Conn) QueryRowxContext(ctx context.Context, query string, args ...any) *Row {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: c.unsafe, Mapper: c.Mapper}
	}
	rows, err := c.SQLConn.QueryContext(ctx, query, args...)
	return &Row{rows: rows, err: err, unsafe: c.unsafe, Mapper: c.Mapper}
}

// Rebind a query within a Conn's bindvar type.
func (c *Conn) Rebind(query string) string {
	return Rebind(BindType(c.driverName), query)
}

// StmtxContext returns a version of the prepared statement which runs within a
// transaction. Provided stmt can be either *sql.Stmt or *sqlx.Stmt.
func (tx *Tx) StmtxContext(ctx context.Context, stmt any) *Stmt {
	var s SQLStmt
	switch v := stmt.(type) {
	case Stmt:
		s = v.SQLStmt
	case *Stmt:
		s = v.SQLStmt
	case *sql.Stmt:
		s = &sqlStmtWrapper{stmt: v}
	default:
		panic(fmt.Sprintf("non-statement type %v passed to Stmtx", reflect.ValueOf(stmt).Type()))
	}
	return &Stmt{SQLStmt: tx.StmtContext(ctx, s), Mapper: tx.Mapper}
}

// NamedStmtContext returns a version of the prepared statement which runs
// within a transaction.
func (tx *Tx) NamedStmtContext(ctx context.Context, stmt *NamedStmt) *NamedStmt {
	return &NamedStmt{
		QueryString: stmt.QueryString,
		Params:      stmt.Params,
		Stmt:        tx.StmtxContext(ctx, stmt.Stmt),
	}
}

// PreparexContext returns an sqlx.Stmt instead of a sql.Stmt.
//
// The provided context is used for the preparation of the statement, not for
// the execution of the statement.
func (tx *Tx) PreparexContext(ctx context.Context, query string) (*Stmt, error) {
	return PreparexContext(ctx, tx, query)
}

// PrepareNamedContext returns an sqlx.NamedStmt
func (tx *Tx) PrepareNamedContext(ctx context.Context, query string) (*NamedStmt, error) {
	return prepareNamedContext(ctx, tx, query)
}

// MustExecContext runs MustExecContext within a transaction.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) MustExecContext(ctx context.Context, query string, args ...any) sql.Result {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		panic(err)
	}
	return MustExecContext(ctx, tx, query, args...)
}

// QueryxContext within a transaction and context.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) QueryxContext(ctx context.Context, query string, args ...any) (*Rows, error) {
	r, err := tx.QueryContext(ctx, query, args...)
	return wrapRows(r, err, tx.Mapper, tx.unsafe)
}

// SelectContext within a transaction and context.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return SelectContext(ctx, tx, dest, query, args...)
}

// GetContext within a transaction and context.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (tx *Tx) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return GetContext(ctx, tx, dest, query, args...)
}

// QueryRowxContext within a transaction and context.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) QueryRowxContext(ctx context.Context, query string, args ...any) *Row {
	row, _ := tx.QueryRowContext(ctx, query, args...).(*Row)
	if row == nil {
		return &Row{err: errors.New("squealx: transaction query row returned no row wrapper"), unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	return row
}

func (tx *Tx) QueryContext(ctx context.Context, query string, args ...any) (SQLRows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (SQLRows, error) {
		return tx.SQLTx.QueryContext(ctx, query, args...)
	}
	return handleTwoTx(fn, tx, ctx, query, args...)
}

func (tx *Tx) QueryRowContext(ctx context.Context, query string, args ...any) SQLRow {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := tx.SQLTx.QueryContext(ctx, query, args...)
		return &Row{rows: rows, err: err, unsafe: tx.unsafe, Mapper: tx.Mapper}, err
	}
	row, hookErr := handleTwoTx(fn, tx, ctx, query, args...)
	if hookErr != nil {
		if row != nil {
			hookErr = joinCloseError(hookErr, closeIfPossible(row.rows))
		}
		return &Row{err: hookErr, unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	if row == nil {
		return &Row{err: errors.New("squealx: transaction query row returned no row wrapper"), unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	return row
}

func (tx *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return tx.SQLTx.ExecContext(ctx, query, args...)
	}
	return handleTwoTx(fn, tx, ctx, query, args...)
}

// NamedExecContext using this Tx.
// Any named placeholder parameters are replaced with fields from arg.
// NamedExecContext within a transaction. Before-hooks run once at the
// named stage; see the hook contract in named.go.
func (tx *Tx) NamedExecContext(ctx context.Context, query string, arg any) (sql.Result, error) {
	return executeNamed(ctx, tx, tx.driverName, tx.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (sql.Result, error) {
			return tx.SQLTx.ExecContext(ctx, q, args...)
		})
}

// SelectContext using the prepared statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) SelectContext(ctx context.Context, dest any, args ...any) error {
	return SelectContext(ctx, &qStmt{s}, dest, "", args...)
}

// GetContext using the prepared statement.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (s *Stmt) GetContext(ctx context.Context, dest any, args ...any) error {
	return GetContext(ctx, &qStmt{s}, dest, "", args...)
}

// MustExecContext (panic) using this statement.  Note that the query portion of
// the error output will be blank, as Stmt does not expose its query.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) MustExecContext(ctx context.Context, args ...any) sql.Result {
	return MustExecContext(ctx, &qStmt{s}, "", args...)
}

// QueryRowxContext using this statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) QueryRowxContext(ctx context.Context, args ...any) *Row {
	qs := &qStmt{s}
	return qs.QueryRowxContext(ctx, "", args...)
}

// QueryxContext using this statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) QueryxContext(ctx context.Context, args ...any) (*Rows, error) {
	qs := &qStmt{s}
	return qs.QueryxContext(ctx, "", args...)
}

func (q *qStmt) QueryContext(ctx context.Context, query string, args ...any) (SQLRows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	return q.SQLStmt.QueryContext(ctx, args...)
}

func (q *qStmt) QueryxContext(ctx context.Context, query string, args ...any) (*Rows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	r, err := q.Stmt.QueryContext(ctx, args...)
	return wrapRows(r, err, q.Stmt.Mapper, q.Stmt.unsafe)
}

func (q *qStmt) QueryRowxContext(ctx context.Context, query string, args ...any) *Row {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: q.Stmt.unsafe, Mapper: q.Stmt.Mapper}
	}
	rows, err := q.Stmt.QueryContext(ctx, args...)
	return &Row{rows: rows, err: err, unsafe: q.Stmt.unsafe, Mapper: q.Stmt.Mapper}
}

func (q *qStmt) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	return q.Stmt.ExecContext(ctx, args...)
}

// SmartSelectContext is the context-aware counterpart of DB.Select's smart
// dispatch. It supports positional, named, and IN-expanded queries for both
// single values and slices without dropping cancellation or deadlines.
func (db *DB) SmartSelectContext(ctx context.Context, dest any, query string, arguments ...any) error {
	if db == nil {
		return errors.New("SelectContext: nil DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	value := reflect.ValueOf(dest)
	if !value.IsValid() || value.Kind() != reflect.Ptr || value.IsNil() {
		return errors.New("SelectContext: destination must be a non-nil pointer")
	}
	args := arguments
	sanitized, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	isSlice := value.Elem().Kind() == reflect.Slice
	if IsNamedQuery(sanitized) && len(args) > 0 {
		rows, err := db.NamedQueryContext(ctx, sanitized, args[0])
		if err != nil {
			return err
		}
		if isSlice {
			return scanAllAndCloseContext(ctx, rows, dest, false)
		}
		row := &Row{rows: rows, unsafe: db.unsafe, Mapper: db.Mapper}
		return row.scanAny(dest, false)
	}
	if inMatches(sanitized) {
		expanded, params, err := db.In(sanitized, args...)
		if err != nil {
			return err
		}
		if isSlice {
			return SelectContext(ctx, db, dest, expanded, params...)
		}
		return GetContext(ctx, db, dest, expanded, params...)
	}
	if isSlice {
		return SelectContext(ctx, db, dest, sanitized, args...)
	}
	return GetContext(ctx, db, dest, sanitized, args...)
}

// SelectTypedContext returns a concrete typed result while preserving context
// cancellation and smart named/IN dispatch.
func SelectTypedContext[T any](ctx context.Context, db *DB, query string, args ...any) (T, error) {
	var zero T
	if db == nil {
		return zero, errors.New("SelectTypedContext: nil DB")
	}
	typ := reflect.TypeOf((*T)(nil)).Elem()
	if typ.Kind() == reflect.Interface {
		return zero, fmt.Errorf("SelectTypedContext: interface result type %s is ambiguous", typ)
	}
	if typ.Kind() != reflect.Slice {
		query = LimitQueryForDriver(db.DriverName(), query)
	}
	if typ.Kind() == reflect.Ptr {
		value := reflect.New(typ.Elem()).Interface().(T)
		err := db.SmartSelectContext(ctx, value, query, args...)
		return value, err
	}
	var value T
	err := db.SmartSelectContext(ctx, &value, query, args...)
	return value, err
}
