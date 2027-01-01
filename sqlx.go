package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/squealx/json"

	"github.com/oarkflow/date"

	"github.com/oarkflow/squealx/reflectx"
	"github.com/oarkflow/squealx/utils/sqlstr"
	"github.com/oarkflow/squealx/utils/xstrings"
)

// Although the NameMapper is convenient, in practice it should not
// be relied on except for application code.  If you are writing a library
// that uses sqlx, you should be aware that the name mappings you expect
// can be overridden by your user's application.

// NameMapper is used to map column names to struct field names.  By default,
// it uses strings.ToLower to lowercase struct field names.  It can be set
// to whatever you want, but it is encouraged to be set before sqlx is used
// as name-to-field mappings are cached after first use on a type.
var NameMapper = xstrings.ToSnakeCase

type mapperCacheEntry struct {
	nameMapper reflect.Value
	mapper     *reflectx.Mapper
}

// sharedMapper is initialized lazily so importers can customize NameMapper
// before the first scan. Steady-state lookups use an atomic read.
var sharedMapper atomic.Pointer[mapperCacheEntry]
var mapperMu sync.Mutex

// mapper returns a valid mapper using the configured NameMapper func.
func mapper() *reflectx.Mapper {
	nameMapper := reflect.ValueOf(NameMapper)
	if entry := sharedMapper.Load(); entry != nil && entry.nameMapper == nameMapper {
		return entry.mapper
	}
	mapperMu.Lock()
	defer mapperMu.Unlock()
	nameMapper = reflect.ValueOf(NameMapper)
	if entry := sharedMapper.Load(); entry != nil && entry.nameMapper == nameMapper {
		return entry.mapper
	}
	entry := &mapperCacheEntry{
		nameMapper: nameMapper,
		mapper:     reflectx.NewMapperFunc("db", NameMapper),
	}
	sharedMapper.Store(entry)
	return entry.mapper
}

// isScannable takes the reflect.Type and the actual dest value and returns
// whether or not it's Scannable.  Something is scannable if:
//   - it is not a struct, slice, or map
//   - it implements sql.Scanner
//   - it has no exported fields
func isScannable(t reflect.Type) bool {
	if reflect.PtrTo(t).Implements(_scannerInterface) {
		return true
	}
	if t.Kind() != reflect.Struct && t.Kind() != reflect.Slice && t.Kind() != reflect.Map {
		return true
	}

	// For structs, check exported fields
	if t.Kind() == reflect.Struct {
		return len(mapper().TypeMap(t).Index) == 0
	}

	// For slices and maps, return false to use field traversal with nullSafe
	return false
}

// ColScanner is an interface used by MapScan and SliceScan
type ColScanner interface {
	Columns() ([]string, error)
	ColumnTypes() ([]*sql.ColumnType, error)
	Scan(dest ...any) error
	Err() error
}

// Queryer is an interface used by Get and Select
type Queryer interface {
	Query(query string, args ...any) (SQLRows, error)
	Queryx(query string, args ...any) (*Rows, error)
	QueryRowx(query string, args ...any) *Row
}

// Execer is an interface used by MustExec and LoadFile
type Execer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

// QueryIn is an interface used by InGet and InSelect
type QueryIn interface {
	Queryer
	In(query string, args ...any) (string, []any, error)
}

// ExecIn is an interface used by MustInExec and InExec
type ExecIn interface {
	Execer
	In(query string, args ...any) (string, []any, error)
}

// Binder is an interface for something which can bind queries (Tx, DB)
type binder interface {
	DriverName() string
	Rebind(string) string
	BindNamed(string, any) (string, []any, error)
}

// Ext is a union interface which can bind, query, and exec, used by
// NamedQuery and NamedExec.
type Ext interface {
	binder
	Queryer
	Execer
}

// Preparer is an interface used by Preparex.
type Preparer interface {
	Prepare(query string) (SQLStmt, error)
}

// determine if any of our extensions are unsafe
func isUnsafe(i any) bool {
	switch v := i.(type) {
	case Row:
		return v.unsafe
	case *Row:
		return v.unsafe
	case Rows:
		return v.unsafe
	case *Rows:
		return v.unsafe
	case NamedStmt:
		return v.Stmt.unsafe
	case *NamedStmt:
		return v.Stmt.unsafe
	case Stmt:
		return v.unsafe
	case *Stmt:
		return v.unsafe
	case qStmt:
		return v.unsafe
	case *qStmt:
		return v.unsafe
	case DB:
		return v.unsafe
	case *DB:
		return v.unsafe
	case Tx:
		return v.unsafe
	case *Tx:
		return v.unsafe
	case sql.Rows, *sql.Rows:
		return false
	default:
		return false
	}
}

func mapperFor(i any) *reflectx.Mapper {
	switch i := i.(type) {
	case DB:
		return i.Mapper
	case *DB:
		return i.Mapper
	case Tx:
		return i.Mapper
	case *Tx:
		return i.Mapper
	default:
		return mapper()
	}
}

var _scannerInterface = reflect.TypeOf((*sql.Scanner)(nil)).Elem()

func wrapRows(raw SQLRows, err error, mapper *reflectx.Mapper, unsafe bool) (*Rows, error) {
	if err != nil {
		if !isNilRows(raw) {
			err = joinCloseError(err, raw.Close())
		}
		return nil, err
	}
	if isNilRows(raw) {
		return nil, errors.New("squealx: query returned nil rows")
	}
	return &Rows{SQLRows: raw, Mapper: mapper, unsafe: unsafe}, nil
}

// Row is a reimplementation of sql.Row in order to gain access to the underlying
// sql.Rows.Columns() data, necessary for StructScan.
type Row struct {
	err    error
	unsafe bool
	rows   SQLRows
	Mapper *reflectx.Mapper
}

// Scan is a fixed implementation of sql.Row.Scan, which does not discard the
// underlying error from the internal rows object if it exists.
func (r *Row) Scan(dest ...any) (returnErr error) {
	if r.err != nil {
		return joinCloseError(r.err, r.closeRows())
	}
	if isNilRows(r.rows) {
		r.rows = nil
		return sql.ErrNoRows
	}

	// TODO(bradfitz): for now we need to defensively clone all
	// []byte that the driver returned (not permitting
	// *RawBytes in Rows.Scan), since we're about to close
	// the Rows in our defer, when we return from this function.
	// the contract with the driver.Next(...) interface is that it
	// can return slices into read-only temporary memory that's
	// only valid until the next Scan/Close.  But the TODO is that
	// for a lot of drivers, this copy will be unnecessary.  We
	// should provide an optional interface for drivers to
	// implement to say, "don't worry, the []bytes that I return
	// from Next will not be modified again." (for instance, if
	// they were obtained from the network anyway) But for now we
	// don't care.
	defer func() {
		returnErr = joinCloseError(returnErr, r.closeRows())
	}()
	for _, dp := range dest {
		if _, ok := dp.(*sql.RawBytes); ok {
			return errors.New("sql: RawBytes isn't allowed on Row.Scan")
		}
	}

	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	err := r.rows.Scan(dest...)
	if err != nil {
		return err
	}
	return nil
}

func (r *Row) closeRows() error {
	if r == nil || isNilRows(r.rows) {
		if r != nil {
			r.rows = nil
		}
		return nil
	}
	rows := r.rows
	r.rows = nil
	return rows.Close()
}

// Columns returns the underlying sql.Rows.Columns(), or the deferred error usually
// returned by Row.Scan()
func (r *Row) Columns() ([]string, error) {
	if r == nil {
		return nil, errors.New("squealx: nil row")
	}
	if r.err != nil {
		return nil, r.err
	}
	if isNilRows(r.rows) {
		return nil, sql.ErrNoRows
	}
	return r.rows.Columns()
}

// ColumnTypes returns the underlying sql.Rows.ColumnTypes(), or the deferred error
func (r *Row) ColumnTypes() ([]*sql.ColumnType, error) {
	if r == nil {
		return nil, errors.New("squealx: nil row")
	}
	if r.err != nil {
		return nil, r.err
	}
	if isNilRows(r.rows) {
		return nil, sql.ErrNoRows
	}
	return r.rows.ColumnTypes()
}

// Err returns the error encountered while scanning.
func (r *Row) Err() error {
	if r == nil {
		return errors.New("squealx: nil row")
	}
	return r.err
}

// NewErrorRow creates a Row that returns err from Scan/Err. It is useful for
// wrappers such as database resolvers whose QueryRow-shaped APIs cannot return
// a separate error value.
func NewErrorRow(err error) *Row {
	if err == nil {
		err = errors.New("squealx: unknown row error")
	}
	return &Row{err: err, Mapper: mapper()}
}

// DB is a wrapper around sql.DB which keeps track of the driverName upon Open,
// used mostly to automatically bind named queries using the right bindvars.
type DB struct {
	SQLDB
	ID         string
	driverName string
	dbName     string
	unsafe     bool
	Mapper     *reflectx.Mapper
	hooks      *hookStore
	// stmtCache is nil (disabled) by default; see EnableStatementCache.
	stmtCache atomic.Pointer[stmtCache]
}

// NewDb returns a new sqlx DB wrapper for a pre-existing *sql.DB.  The
// driverName of the original database is required for named query support.
func NewDb(db *sql.DB, driverName, id string) *DB {
	return &DB{SQLDB: WrapSQLDB(db), driverName: driverName, Mapper: mapper(), ID: id, hooks: newHookStore()}
}

// NewSQLDb returns a new sqlx DB wrapper for a pre-existing SQLDB.  The
// driverName of the original database is required for named query support.
func NewSQLDb(db SQLDB, driverName, id string) *DB {
	return &DB{SQLDB: db, driverName: driverName, Mapper: mapper(), ID: id, hooks: newHookStore()}
}

// Close closes any cached prepared statements (see EnableStatementCache),
// then the underlying database connection.
func (db *DB) Close() error {
	cacheErr := db.DisableStatementCache()
	return joinCloseError(cacheErr, db.SQLDB.Close())
}

// OpenExist uses already opened connection instead of creating new one.
func OpenExist(driverName string, raw *sql.DB) *DB {
	return &DB{SQLDB: WrapSQLDB(raw), driverName: driverName, Mapper: mapper(), hooks: newHookStore()}
}

func (db *DB) GetDBName() (string, error) {
	if db.dbName != "" {
		return db.dbName, nil
	}
	// Query to get the current database name
	var dbName, query string
	switch strings.ToLower(db.driverName) {
	case "pgx", "postgres", "postgresql":
		query = "SELECT current_database()"
	case "mysql":
		query = "SELECT DATABASE()"
	case "mssql", "sqlserver":
		query = "SELECT DB_NAME()"
	case "sqlite", "sqlite3":
		// SQLite has no database name in the server sense. The second column
		// returned by PRAGMA database_list is the logical schema name (usually
		// "main"), which is the useful value for metadata queries.
		query = "SELECT name FROM pragma_database_list WHERE seq = 0"
	default:
		return "", fmt.Errorf("squealx: database name lookup is unsupported for driver %q", db.driverName)
	}
	err := db.QueryRow(query).Scan(&dbName)
	if err != nil {
		return "", err
	}
	db.dbName = dbName
	return dbName, nil
}

func (db *DB) handleBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	// runBeforeHooks compensates a Before denial by invoking error hooks
	// exactly once, keeping metrics in-flight accounting balanced.
	return db.hooks.snapshot().runBeforeHooks(ctx, query, args...)
}

func (db *DB) handleAfterHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	var err error
	for _, hook := range db.hooks.snapshot().after {
		ctx, query, args, err = invokeHook("after", hook, ctx, query, args...)
		if err != nil {
			return ctx, query, args, err
		}
	}
	return ctx, query, args, nil
}

func (db *DB) handleErrorHooks(ctx context.Context, err error, query string, args ...any) error {
	current := err
	for _, hook := range db.hooks.snapshot().onErr {
		if next := invokeErrorHook(hook, ctx, current, query, args...); next != nil {
			current = next
		}
	}
	return current
}

func (db *DB) Use(hooks ...any) {
	for _, hook := range hooks {
		if h, ok := hook.(BeforeHook); ok {
			db.UseBefore(h.Before)
		}

		if h, ok := hook.(AfterHook); ok {
			db.UseAfter(h.After)
		}

		if h, ok := hook.(ErrorerHook); ok {
			db.UseOnError(h.OnError)
		}
	}
}

func (db *DB) UseBefore(hooks ...Hook) {
	if db.hooks == nil {
		db.hooks = newHookStore()
	}
	db.hooks.addBefore(hooks...)
}

func (db *DB) UseAfter(hooks ...Hook) {
	if db.hooks == nil {
		db.hooks = newHookStore()
	}
	db.hooks.addAfter(hooks...)
}

func (db *DB) UseOnError(onError ...ErrorHook) {
	if db.hooks == nil {
		db.hooks = newHookStore()
	}
	db.hooks.addError(onError...)
}

func handleTwo[T any](fn func(query string, args []any) (T, error), db *DB, ctx context.Context, query string, args ...any) (T, error) {
	var t T
	if db.hooks.empty() {
		return fn(query, args)
	}
	ctx = withDriverName(ctx, db.driverName)
	ctx2, query, args, err := db.handleBeforeHooks(ctx, query, args...)
	if err != nil {
		return t, err
	}
	data, err := fn(query, args)
	if err != nil {
		return data, db.handleErrorHooks(ctx2, err, query, args...)
	}
	_, _, _, err = db.handleAfterHooks(ctx2, query, args...)
	if err != nil {
		err = joinCloseError(err, closeIfPossible(data))
		return data, err
	}
	return data, nil
}

func (db *DB) Query(query string, args ...any) (SQLRows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (SQLRows, error) {
		return db.cachedQuery(context.Background(), query, args)
	}
	return handleTwo(fn, db, context.Background(), query, args...)
}

func (db *DB) QueryRow(query string, args ...any) SQLRow {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := db.cachedQuery(context.Background(), query, args)
		return &Row{rows: rows, err: err, unsafe: db.unsafe, Mapper: db.Mapper}, err
	}
	row, hookErr := handleTwo(fn, db, context.Background(), query, args...)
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

func (db *DB) Exec(query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return db.cachedExec(context.Background(), query, args)
	}
	return handleTwo(fn, db, context.Background(), query, args...)
}

// DriverName returns the driverName passed to the Open function for this DB.
func (db *DB) DriverName() string {
	return db.driverName
}

// Driver returns the driverName passed to the Open function for this DB.
func (db *DB) Driver() driver.Driver {
	return db.SQLDB.Driver()
}

func (db *DB) SetConnMaxLifetime(d time.Duration) {
	db.SQLDB.SetConnMaxLifetime(d)
}

func (db *DB) SetConnMaxIdleTime(d time.Duration) {
	db.SQLDB.SetConnMaxIdleTime(d)
}

func (db *DB) SetMaxIdleConns(n int) {
	db.SQLDB.SetMaxIdleConns(n)
}

func (db *DB) SetMaxOpenConns(n int) {
	db.SQLDB.SetMaxOpenConns(n)
}

func (db *DB) Stats() sql.DBStats {
	return db.SQLDB.Stats()
}

// Open is like sql.Open, but returns an *sqlx.DB and applies squealx's
// conservative default connection-pool limits (see DefaultPoolConfig) instead
// of leaving database/sql's unbounded defaults in place. Call ApplyPoolConfig,
// or the individual SetMax*/SetConnMax* setters, afterward to override them.
func Open(driverName, dataSourceName, id string) (*DB, error) {
	sqlDB, err := sql.Open(driverName, dataSourceName)
	if err != nil {
		return nil, err
	}
	db := &DB{SQLDB: WrapSQLDB(sqlDB), driverName: driverName, Mapper: mapper(), ID: id, hooks: newHookStore()}
	_ = db.ApplyPoolConfig(DefaultPoolConfig())
	return db, nil
}

// MustOpen is the same as sql.Open, but returns an *sqlx.DB instead and panics on error.
func MustOpen(driverName, dataSourceName, id string) *DB {
	db, err := Open(driverName, dataSourceName, id)
	if err != nil {
		panic(err)
	}
	return db
}

// MapperFunc sets a new mapper for this db using the default sqlx struct tag
// and the provided mapper function.
func (db *DB) MapperFunc(mf func(string) string) {
	db.Mapper = reflectx.NewMapperFunc("db", mf)
}

// Rebind transforms a query from QUESTION to the DB driver's bindvar type.
func (db *DB) Rebind(query string) string {
	return Rebind(BindType(db.driverName), query)
}

// Unsafe returns a version of DB which will silently succeed to scan when
// columns in the SQL result have no fields in the destination struct.
// sqlx.Stmt and sqlx.Tx which are created from this DB will inherit its
// safety behavior.
func (db *DB) Unsafe() *DB {
	return &DB{
		SQLDB:      db.SQLDB,
		ID:         db.ID,
		driverName: db.driverName,
		dbName:     db.dbName,
		unsafe:     true,
		Mapper:     db.Mapper,
		hooks:      db.hooks,
	}
}

// BindNamed binds a query using the DB driver's bindvar type, expanding
// slice-valued IN placeholders as NamedExec/NamedQuery do.
func (db *DB) BindNamed(query string, arg any) (string, []any, error) {
	return bindNamedQuery(BindType(db.driverName), query, arg, db.Mapper)
}

// NamedQuery using this DB. Before-hooks run once at the named stage; see
// the hook contract in named.go.
func (db *DB) NamedQuery(query string, arg any) (*Rows, error) {
	return executeNamed(context.Background(), db, db.driverName, db.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := db.cachedQuery(ctx, q, args)
			return wrapRows(rows, err, db.Mapper, db.unsafe)
		})
}

// NamedSelect using this DB.
func (db *DB) NamedSelect(dest any, query string, arg any) error {
	sanitized, err := SanitizeQuery(query, arg)
	if err != nil {
		return err
	}
	if !IsNamedQuery(sanitized) {
		return db.Select(dest, sanitized, arg)
	}
	rows, err := db.namedQuerySanitized(context.Background(), sanitized, arg, true)
	if err != nil {
		return err
	}
	return scanAllAndClose(rows, dest, false)
}

// NamedExec using this DB. Before-hooks run once at the named stage; see
// the hook contract in named.go.
func (db *DB) NamedExec(query string, arg any) (sql.Result, error) {
	return executeNamed(context.Background(), db, db.driverName, db.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (sql.Result, error) {
			return db.cachedExec(ctx, q, args)
		})
}

// NamedGet using this DB.
func (db *DB) NamedGet(dest any, query string, arg any) error {
	rows, err := db.NamedQuery(query, arg)
	if err != nil {
		return err
	}
	row := &Row{rows: rows, unsafe: db.unsafe, Mapper: db.Mapper}
	return row.scanAny(dest, false)
}

// Select using this DB.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) Select(dest any, query string, arguments ...any) error {
	if dest == nil {
		return errors.New("Select: destination must be a non-nil pointer")
	}
	var args []any
	if len(arguments) > 0 && arguments[0] != nil {
		switch ag := arguments[0].(type) {
		case map[string]any:
			if len(ag) > 0 {
				args = arguments
			}
		case map[string]string:
			if len(ag) > 0 {
				args = arguments
			}
		default:
			args = arguments
		}
	}
	sanitized, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	t := reflect.TypeOf(dest)
	if t == nil || t.Kind() != reflect.Ptr {
		return errors.New("Select: must pass a pointer to slice or struct")
	}
	if reflect.ValueOf(dest).IsNil() {
		return errors.New("Select: destination must be a non-nil pointer")
	}

	if t.Elem().Kind() != reflect.Slice {
		if IsNamedQuery(sanitized) && len(args) > 0 {
			return db.NamedGet(dest, sanitized, args[0])
		}
		if inMatches(sanitized) {
			return db.InGet(dest, sanitized, args...)
		}
		return Get(db, dest, sanitized, args...)
	}

	if IsNamedQuery(sanitized) && len(args) > 0 {
		return db.NamedSelect(dest, sanitized, args[0])
	}
	if inMatches(sanitized) {
		return db.InSelect(dest, sanitized, args...)
	}
	return Select(db, dest, sanitized, args...)
}

// ExecWithReturn executes INSERT/UPDATE/DELETE, returning the full row via args.
// - If driver supports RETURNING, uses one statement with RETURNING *.
// - Otherwise, falls back:
//   - DELETE: SELECT before deleting.
//   - INSERT: NamedExec + LastInsertId + SELECT by PK.
//   - UPDATE: NamedExec + SELECT by PK.
//
// query: SQL with named (":field") or "?" placeholders.
// args: pointer to a struct or map[string]any for binding inputs and receiving outputs.
func (db *DB) ExecWithReturn(query string, args any) error {
	return db.ExecWithReturnContext(context.Background(), query, args)
}

// ExecWithReturnContext is the context-aware write-and-fetch variant. Drivers
// with native RETURNING support perform one atomic round trip. Other drivers
// execute the write and then fetch by the discovered primary key.
func (db *DB) ExecWithReturnContext(ctx context.Context, query string, args any) error {
	if db == nil {
		return errors.New("squealx: nil DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sanitizedSQL, err := SanitizeQuery(query, args)
	if err != nil {
		return err
	}
	v := reflect.ValueOf(args)
	if !v.IsValid() || v.Kind() != reflect.Ptr || v.IsNil() {
		return fmt.Errorf("args must be a non-nil pointer to struct or map, got %T", args)
	}
	value := v.Elem().Interface()
	upper := strings.ToUpper(strings.TrimSpace(sanitizedSQL))
	isInsert := strings.HasPrefix(upper, "INSERT")
	isUpdate := strings.HasPrefix(upper, "UPDATE")
	isDelete := strings.HasPrefix(upper, "DELETE")
	if driverSupportsReturning(db.driverName) && (isInsert || isUpdate || isDelete) {
		return db.SmartSelectContext(ctx, args, WithReturning(sanitizedSQL), value)
	}

	tables := sqlstr.TableNames(sanitizedSQL)
	if len(tables) == 0 {
		_, err := db.NamedExecContext(ctx, sanitizedSQL, args)
		return err
	}
	table := tables[0]
	dbName, nameErr := db.GetDBName()
	if nameErr != nil {
		return fmt.Errorf("resolve database metadata: %w", nameErr)
	}
	fields, err := db.GetTableFields(table, dbName)
	if err != nil {
		return fmt.Errorf("resolve table metadata for %s: %w", table, err)
	}
	primaryKey := ""
	for _, field := range fields {
		if field.Key == "PRI" {
			primaryKey = field.Name
			break
		}
	}

	// DELETE fallback must capture the row before it is removed. Native
	// RETURNING-capable drivers never enter this path.
	if isDelete && primaryKey != "" {
		pkValue, err := db.extractPK(primaryKey, args)
		if err != nil {
			return err
		}
		if err := db.fetchByPKContext(ctx, table, primaryKey, pkValue, args); err != nil {
			return fmt.Errorf("delete fallback select: %w", err)
		}
	}

	result, err := db.NamedExecContext(ctx, sanitizedSQL, args)
	if err != nil {
		return err
	}
	if primaryKey == "" || isDelete {
		return nil
	}

	var pkValue any
	if isInsert {
		// A generated key takes precedence over a zero or stale destination
		// field. Drivers without generated IDs fall back to the supplied key.
		generated, generatedErr := result.LastInsertId()
		if generatedErr == nil && generated != 0 {
			pkValue = generated
		} else {
			pkValue, err = db.extractPK(primaryKey, args)
			if err != nil && generatedErr != nil {
				err = errors.Join(err, generatedErr)
			}
		}
	} else if isUpdate {
		pkValue, err = db.extractPK(primaryKey, args)
	}
	if err != nil {
		return fmt.Errorf("write succeeded but primary key %q could not be resolved: %w", primaryKey, err)
	}
	return db.fetchByPKContext(ctx, table, primaryKey, pkValue, args)
}

func driverSupportsReturning(driverName string) bool {
	switch strings.ToLower(driverName) {
	case "postgres", "pgx", "cockroach", "sqlite", "sqlite3":
		return true
	default:
		return false
	}
}

func (db *DB) fetchByPKContext(ctx context.Context, table, primaryKey string, pkValue any, dest any) error {
	if err := validateIdentifier(table); err != nil {
		return err
	}
	if err := validateIdentifier(primaryKey); err != nil {
		return err
	}
	query := fmt.Sprintf("SELECT * FROM %s WHERE %s = :squealx_primary_key", table, primaryKey)
	return db.SmartSelectContext(ctx, dest, query, map[string]any{"squealx_primary_key": pkValue})
}

// extractPK retrieves a primary-key value without coercing UUID/string keys to
// int64. Struct db tags are honored and map key matching is case-insensitive.
func (db *DB) extractPK(primaryKey string, args any) (any, error) {
	value := reflect.ValueOf(args)
	if !value.IsValid() || value.Kind() != reflect.Ptr || value.IsNil() {
		return nil, fmt.Errorf("extractPK: args must be a non-nil pointer, got %T", args)
	}
	value = value.Elem()
	for value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface {
		if value.IsNil() {
			return nil, fmt.Errorf("extractPK: nil value")
		}
		value = value.Elem()
	}
	switch value.Kind() {
	case reflect.Map:
		for _, key := range value.MapKeys() {
			if key.Kind() == reflect.String && strings.EqualFold(key.String(), primaryKey) {
				item := value.MapIndex(key)
				if item.IsValid() {
					return item.Interface(), nil
				}
			}
		}
	case reflect.Struct:
		typeOf := value.Type()
		for i := 0; i < typeOf.NumField(); i++ {
			fieldType := typeOf.Field(i)
			column := strings.Split(fieldType.Tag.Get("db"), ",")[0]
			if column == "" {
				column = fieldType.Name
			}
			if strings.EqualFold(column, primaryKey) || strings.EqualFold(fieldType.Name, primaryKey) {
				field := value.Field(i)
				if field.CanInterface() {
					return field.Interface(), nil
				}
			}
		}
	default:
		return nil, fmt.Errorf("extractPK: unsupported kind %s", value.Kind())
	}
	return nil, fmt.Errorf("extractPK: primary key %q not found", primaryKey)
}

func (db *DB) LazyExec(query string) func(args ...any) (sql.Result, error) {
	return func(args ...any) (sql.Result, error) {
		query, err := SanitizeQuery(query, args...)
		if err != nil {
			return nil, err
		}
		return db.Exec(query, args...)
	}
}

func (db *DB) LazyExecWithReturn(query string) func(args any) error {
	return func(args any) error {
		query, err := SanitizeQuery(query, args)
		if err != nil {
			return err
		}
		return db.ExecWithReturn(query, args)
	}
}

func (db *DB) LazySelect(query string) func(dest any, args ...any) error {
	return func(dest any, args ...any) error {
		query, err := SanitizeQuery(query, args...)
		if err != nil {
			return err
		}
		return db.Select(dest, query, args...)
	}
}

func LazySelect[T any](db *DB, query string) func(args ...any) (T, error) {
	return func(args ...any) (T, error) {
		var t T
		query, err := SanitizeQuery(query, args...)
		if err != nil {
			return t, err
		}
		return SelectTyped[T](db, query, args...)
	}
}

func SelectTyped[T any](db *DB, query string, args ...any) (T, error) {
	var zero T
	typ := reflect.TypeOf((*T)(nil)).Elem()
	if typ.Kind() == reflect.Interface {
		return zero, fmt.Errorf("SelectTyped: interface result type %s is ambiguous; use a concrete scalar, struct, map, pointer, or slice", typ)
	}
	if typ.Kind() != reflect.Slice {
		query = LimitQueryForDriver(db.DriverName(), query)
	}
	if typ.Kind() == reflect.Ptr {
		value := reflect.New(typ.Elem()).Interface().(T)
		err := db.Select(value, query, args...)
		return value, err
	}
	var value T
	err := db.Select(&value, query, args...)
	return value, err
}

func LazySelectEach[T any](db *DB, callback func(row T) error, query string) func(args ...any) error {
	return func(args ...any) error {
		return SelectEach(db, callback, query, args...)
	}
}

func SelectEach[T any](db *DB, callback func(row T) error, query string, args ...any) error {
	return SelectEachContext(context.Background(), db, callback, query, args...)
}

// SelectEachContext streams query rows to callback and cancels the underlying
// query when ctx is canceled. The callback runs synchronously on the caller's
// goroutine; returning an error stops iteration and closes the rows.
func SelectEachContext[T any](ctx context.Context, db *DB, callback func(row T) error, query string, args ...any) error {
	if db == nil {
		return errors.New("squealx: nil DB")
	}
	if callback == nil {
		return errors.New("squealx: nil SelectEach callback")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if IsNamedQuery(query) && len(args) > 0 {
		rows, err := db.NamedQueryContext(ctx, query, args[0])
		if err != nil {
			return closeRowsOnError(rows, err)
		}
		return scanEachAndClose(rows, callback)
	}
	if inMatches(query) {
		newQuery, params, err := db.In(query, args...)
		if err != nil {
			return err
		}
		rows, err := db.QueryxContext(ctx, newQuery, params...)
		if err != nil {
			return closeRowsOnError(rows, err)
		}
		return scanEachAndClose(rows, callback)
	}
	rows, err := db.QueryxContext(ctx, query, args...)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanEachAndClose(rows, callback)
}

func scanEachAndClose[T any](rows *Rows, callback func(T) error) (err error) {
	if rows == nil {
		return errors.New("squealx: nil rows")
	}
	defer func() {
		err = joinCloseError(err, rows.Close())
	}()
	return ScanEach(rows, false, callback)
}

// Get using this DB.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (db *DB) Get(dest any, query string, args ...any) error {
	if inMatches(query) {
		return InGet(db, dest, query, args...)
	}
	return Get(db, dest, query, args...)
}

// MustBegin starts a transaction, and panics on error.  Returns an *sqlx.Tx instead
// of an *sql.Tx.
func (db *DB) MustBegin() *Tx {
	tx, err := db.Beginx()
	if err != nil {
		panic(err)
	}
	return tx
}

// Beginx begins a transaction and returns an *sqlx.Tx instead of an *sql.Tx.
func (db *DB) Beginx() (*Tx, error) {
	tx, err := db.SQLDB.Begin()
	if err != nil {
		return nil, err
	}
	hooks := db.hooks.snapshot()
	return &Tx{SQLTx: tx, driverName: db.driverName, unsafe: db.unsafe, Mapper: db.Mapper, beforeHooks: hooks.before, afterHooks: hooks.after, onError: hooks.onErr, hookCtx: context.Background()}, nil
}

// Begin starts a transaction and do the given handle. The default isolation level
// is dependent on the driver.
//
// With uses context.Background internally; to specify the context, use
// With Tx.
func (db *DB) With(handle func(tx SQLTx) error) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// BeginTx starts a transaction and do the given handle.
//
// The provided context is used until the transaction is committed or rolled back.
// If the context is canceled, the sql package will roll back
// the transaction. Tx.Commit will return an error if the context provided to
// BeginTx is canceled.
//
// The provided TxOptions is optional and may be nil if defaults should be used.
// If a non-default isolation level is used that the driver doesn't support,
// an error will be returned.
func (db *DB) WithTx(ctx context.Context, opts *sql.TxOptions, handle func(tx SQLTx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Withx begins a transaction and returns an *sqlx.Tx instead of an *sql.Tx and do the given handle.
func (db *DB) Withx(handle func(tx *Tx) error) error {
	tx, err := db.Beginx()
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
func (db *DB) WithTxx(ctx context.Context, opts *sql.TxOptions, handle func(tx *Tx) error) error {
	tx, err := db.BeginTxx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = handle(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// In expands slice values in args, returning the modified query string
// and a new arg list that can be executed by a database. The `query` should
// use the `?` bindVar.  The return value uses had rebinded bindvar type.
func (db *DB) In(query string, args ...any) (string, []any, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return "", nil, err
	}
	q, params, err := In(query, args...)
	if err != nil {
		return "", nil, err
	}
	return db.Rebind(q), params, nil
}

// InExec executes a query without returning any rows for in.
// The args are for any placeholder parameters in the query.
//
// InExec uses context.Background internally; to specify the context, use
// ExecContext.
func (db *DB) InExec(query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return InExec(db, query, args...)
	}
	return handleTwo(fn, db, context.Background(), query, args...)
}

// InSelect using this DB but for in.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) InSelect(dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return InSelect(db, dest, query, args...)
}

// InGet using this DB but for in.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (db *DB) InGet(dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	return InGet(db, dest, query, args...)
}

// Queryx queries the database and returns an *sqlx.Rows.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) Queryx(query string, args ...any) (*Rows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (*Rows, error) {
		r, err := db.cachedQuery(context.Background(), query, args)
		return wrapRows(r, err, db.Mapper, db.unsafe)
	}
	return handleTwo(fn, db, context.Background(), query, args...)
}

// QueryRowx queries the database and returns an *sqlx.Row.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) QueryRowx(query string, args ...any) *Row {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: db.unsafe, Mapper: db.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := db.cachedQuery(context.Background(), query, args)
		return &Row{rows: rows, err: err, unsafe: db.unsafe, Mapper: db.Mapper}, err
	}
	row, hookErr := handleTwo(fn, db, context.Background(), query, args...)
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

// MustExec (panic) runs MustExec using this database. It panics on any
// error, including sanitize and hook errors.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) MustExec(query string, args ...any) sql.Result {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		panic(err)
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return db.cachedExec(context.Background(), query, args)
	}
	res, err := handleTwo(fn, db, context.Background(), query, args...)
	if err != nil {
		panic(err)
	}
	return res
}

// MustInExec (panic) runs MustExec using this database for in. It panics on
// any error, including sanitize, expansion and hook errors.
// Any placeholder parameters are replaced with supplied args.
func (db *DB) MustInExec(query string, args ...any) sql.Result {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		panic(err)
	}
	expanded, params, err := In(query, args...)
	if err != nil {
		panic(err)
	}
	expanded = db.Rebind(expanded)
	fn := func(query string, args []any) (sql.Result, error) {
		return db.cachedExec(context.Background(), query, args)
	}
	res, err := handleTwo(fn, db, context.Background(), expanded, params...)
	if err != nil {
		panic(err)
	}
	return res
}

// Preparex returns an sqlx.Stmt instead of a sql.Stmt
func (db *DB) Preparex(query string) (*Stmt, error) {
	return Preparex(db, query)
}

// PrepareNamed returns an sqlx.NamedStmt
func (db *DB) PrepareNamed(query string) (*NamedStmt, error) {
	return prepareNamed(db, query)
}

// Conn is a wrapper around sql.Conn with extra functionality
type Conn struct {
	SQLConn
	driverName string
	unsafe     bool
	Mapper     *reflectx.Mapper
}

// Tx is an sqlx wrapper around sql.Tx with extra functionality
type Tx struct {
	SQLTx
	driverName  string
	unsafe      bool
	Mapper      *reflectx.Mapper
	beforeHooks []Hook
	afterHooks  []Hook
	onError     []ErrorHook
	hookCtx     context.Context
}

// DriverName returns the driverName used by the DB which began this transaction.
func (tx *Tx) DriverName() string {
	return tx.driverName
}

// Rebind a query within a transaction's bindvar type.
func (tx *Tx) Rebind(query string) string {
	return Rebind(BindType(tx.driverName), query)
}

// Unsafe returns a version of Tx which will silently succeed to scan when
// columns in the SQL result have no fields in the destination struct.
func (tx *Tx) Unsafe() *Tx {
	return &Tx{SQLTx: tx.SQLTx, driverName: tx.driverName, unsafe: true, Mapper: tx.Mapper, beforeHooks: tx.beforeHooks, afterHooks: tx.afterHooks, onError: tx.onError, hookCtx: tx.hookCtx}
}

func (tx *Tx) baseContext() context.Context {
	if tx.hookCtx != nil {
		return tx.hookCtx
	}
	return context.Background()
}

func (tx *Tx) handleBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	return runBeforeHookList(tx.beforeHooks, tx.onError, ctx, query, args...)
}

func (tx *Tx) handleAfterHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
	var err error
	for _, hook := range tx.afterHooks {
		ctx, query, args, err = invokeHook("after", hook, ctx, query, args...)
		if err != nil {
			return ctx, query, args, err
		}
	}
	return ctx, query, args, nil
}

func (tx *Tx) handleErrorHooks(ctx context.Context, err error, query string, args ...any) error {
	current := err
	for _, hook := range tx.onError {
		if next := invokeErrorHook(hook, ctx, current, query, args...); next != nil {
			current = next
		}
	}
	return current
}

func handleTwoTx[T any](fn func(query string, args []any) (T, error), tx *Tx, ctx context.Context, query string, args ...any) (T, error) {
	var t T
	if len(tx.beforeHooks) == 0 && len(tx.afterHooks) == 0 && len(tx.onError) == 0 {
		return fn(query, args)
	}
	ctx = withDriverName(ctx, tx.driverName)
	ctx2, query, args, err := tx.handleBeforeHooks(ctx, query, args...)
	if err != nil {
		return t, err
	}
	data, err := fn(query, args)
	if err != nil {
		return data, tx.handleErrorHooks(ctx2, err, query, args...)
	}
	_, _, _, err = tx.handleAfterHooks(ctx2, query, args...)
	if err != nil {
		err = joinCloseError(err, closeIfPossible(data))
		return data, err
	}
	return data, nil
}

func (tx *Tx) Query(query string, args ...any) (SQLRows, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (SQLRows, error) {
		return tx.SQLTx.Query(query, args...)
	}
	return handleTwoTx(fn, tx, tx.baseContext(), query, args...)
}

func (tx *Tx) QueryRow(query string, args ...any) SQLRow {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return &Row{rows: nil, err: err, unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	fn := func(query string, args []any) (*Row, error) {
		rows, err := tx.SQLTx.Query(query, args...)
		return &Row{rows: rows, err: err, unsafe: tx.unsafe, Mapper: tx.Mapper}, err
	}
	row, hookErr := handleTwoTx(fn, tx, tx.baseContext(), query, args...)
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

func (tx *Tx) Exec(query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	fn := func(query string, args []any) (sql.Result, error) {
		return tx.SQLTx.Exec(query, args...)
	}
	return handleTwoTx(fn, tx, tx.baseContext(), query, args...)
}

// BindNamed binds a query within a transaction's bindvar type, expanding
// slice-valued IN placeholders as NamedExec/NamedQuery do.
func (tx *Tx) BindNamed(query string, arg any) (string, []any, error) {
	return bindNamedQuery(BindType(tx.driverName), query, arg, tx.Mapper)
}

// NamedQuery within a transaction. Before-hooks run once at the named
// stage; see the hook contract in named.go.
func (tx *Tx) NamedQuery(query string, arg any) (*Rows, error) {
	return executeNamed(tx.baseContext(), tx, tx.driverName, tx.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := tx.SQLTx.QueryContext(ctx, q, args...)
			return wrapRows(rows, err, tx.Mapper, tx.unsafe)
		})
}

// NamedGet within a transaction.
func (tx *Tx) NamedGet(dest any, query string, arg any) error {
	rows, err := tx.NamedQuery(query, arg)
	if err != nil {
		return err
	}
	row := &Row{rows: rows, unsafe: tx.unsafe, Mapper: tx.Mapper}
	return row.scanAny(dest, false)
}

func (tx *Tx) NamedSelect(dest any, query string, arg any) error {
	sanitized, err := SanitizeQuery(query, arg)
	if err != nil {
		return err
	}
	if !IsNamedQuery(sanitized) {
		return tx.Select(dest, sanitized, arg)
	}
	rows, err := tx.namedQuerySanitized(tx.baseContext(), sanitized, arg, true)
	if err != nil {
		return err
	}
	return scanAllAndClose(rows, dest, false)
}

// NamedExec a named query within a transaction. Before-hooks run once at
// the named stage; see the hook contract in named.go.
func (tx *Tx) NamedExec(query string, arg any) (sql.Result, error) {
	return executeNamed(tx.baseContext(), tx, tx.driverName, tx.Mapper, query, arg,
		func(ctx context.Context, q string, args []any) (sql.Result, error) {
			return tx.SQLTx.ExecContext(ctx, q, args...)
		})
}

// In expands slice values in args, returning the modified query string
// and a new arg list that can be executed by a database. The `query` should
// use the `?` bindVar.  The return value uses had rebinded bindvar type.
func (tx *Tx) In(query string, args ...any) (string, []any, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return "", nil, err
	}
	q, params, err := In(query, args...)
	if err != nil {
		return "", nil, err
	}
	return tx.Rebind(q), params, nil
}

// InExec executes a query that doesn't return rows for in.
// For example: an INSERT and UPDATE.
//
// Exec uses context.Background internally; to specify the context, use
// ExecContext.
func (tx *Tx) InExec(query string, args ...any) (sql.Result, error) {
	return InExec(tx, query, args...)
}

// InSelect within a transaction for in.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) InSelect(dest any, query string, args ...any) error {
	return InSelect(tx, dest, query, args...)
}

// Get within a transaction for in.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (tx *Tx) InGet(dest any, query string, args ...any) error {
	return InGet(tx, dest, query, args...)
}

// Select within a transaction.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) Select(dest any, query string, args ...any) error {
	return Select(tx, dest, query, args...)
}

// Queryx within a transaction.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) Queryx(query string, args ...any) (*Rows, error) {
	r, err := tx.Query(query, args...)
	return wrapRows(r, err, tx.Mapper, tx.unsafe)
}

// QueryRowx within a transaction.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) QueryRowx(query string, args ...any) *Row {
	row, _ := tx.QueryRow(query, args...).(*Row)
	if row == nil {
		return &Row{err: errors.New("squealx: transaction query row returned no row wrapper"), unsafe: tx.unsafe, Mapper: tx.Mapper}
	}
	return row
}

// Get within a transaction.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (tx *Tx) Get(dest any, query string, args ...any) error {
	return Get(tx, dest, query, args...)
}

// MustExec runs MustExec within a transaction.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) MustExec(query string, args ...any) sql.Result {
	return MustExec(tx, query, args...)
}

// MustInExec runs MustExec within a transaction for in.
// Any placeholder parameters are replaced with supplied args.
func (tx *Tx) MustInExec(query string, args ...any) sql.Result {
	return MustInExec(tx, query, args...)
}

// Preparex  a statement within a transaction.
func (tx *Tx) Preparex(query string) (*Stmt, error) {
	return Preparex(tx, query)
}

// Stmtx returns a version of the prepared statement which runs within a transaction.  Provided
// stmt can be either *sql.Stmt or *sqlx.Stmt.
func (tx *Tx) Stmtx(stmt any) *Stmt {
	var s SQLStmt
	switch v := stmt.(type) {
	case SQLStmt:
		s = v
	case Stmt:
		s = v.SQLStmt
	case *Stmt:
		s = v.SQLStmt
	case *sql.Stmt:
		s = &sqlStmtWrapper{stmt: v}
	default:
		panic(fmt.Sprintf("non-statement type %v passed to Stmtx", reflect.ValueOf(stmt).Type()))
	}
	return &Stmt{SQLStmt: tx.Stmt(s), Mapper: tx.Mapper}
}

// NamedStmt returns a version of the prepared statement which runs within a transaction.
func (tx *Tx) NamedStmt(stmt *NamedStmt) *NamedStmt {
	return &NamedStmt{
		QueryString: stmt.QueryString,
		Params:      stmt.Params,
		Stmt:        tx.Stmtx(stmt.Stmt),
	}
}

// PrepareNamed returns an sqlx.NamedStmt
func (tx *Tx) PrepareNamed(query string) (*NamedStmt, error) {
	return prepareNamed(tx, query)
}

// Stmt is an sqlx wrapper around sql.Stmt with extra functionality
type Stmt struct {
	SQLStmt
	unsafe   bool
	borrowed bool
	Mapper   *reflectx.Mapper
}

// Close closes an owned prepared statement. Cached statements are shared by
// their loader, so closing a borrowed handle must not invalidate other users.
func (s *Stmt) Close() error {
	if s == nil || s.borrowed {
		return nil
	}
	return s.SQLStmt.Close()
}

// Unsafe returns a version of Stmt which will silently succeed to scan when
// columns in the SQL result have no fields in the destination struct.
func (s *Stmt) Unsafe() *Stmt {
	return &Stmt{SQLStmt: s.SQLStmt, unsafe: true, borrowed: s.borrowed, Mapper: s.Mapper}
}

// Select using the prepared statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) Select(dest any, args ...any) error {
	return Select(&qStmt{s}, dest, "", args...)
}

// Get using the prepared statement.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func (s *Stmt) Get(dest any, args ...any) error {
	return Get(&qStmt{s}, dest, "", args...)
}

// MustExec (panic) using this statement.  Note that the query portion of the error
// output will be blank, as Stmt does not expose its query.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) MustExec(args ...any) sql.Result {
	return MustExec(&qStmt{s}, "", args...)
}

// QueryRowx using this statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) QueryRowx(args ...any) *Row {
	qs := &qStmt{s}
	return qs.QueryRowx("", args...)
}

// Queryx using this statement.
// Any placeholder parameters are replaced with supplied args.
func (s *Stmt) Queryx(args ...any) (*Rows, error) {
	qs := &qStmt{s}
	return qs.Queryx("", args...)
}

// qStmt is an unexposed wrapper which lets you use a Stmt as a Queryer & Execer by
// implementing those interfaces and ignoring the `query` argument.
type qStmt struct{ *Stmt }

func (q *qStmt) Query(query string, args ...any) (SQLRows, error) {
	return q.Stmt.Query(args...)
}

func (q *qStmt) Queryx(query string, args ...any) (*Rows, error) {
	r, err := q.Stmt.Query(args...)
	return wrapRows(r, err, q.Stmt.Mapper, q.Stmt.unsafe)
}

func (q *qStmt) QueryRowx(query string, args ...any) *Row {
	rows, err := q.Stmt.Query(args...)
	return &Row{rows: rows, err: err, unsafe: q.Stmt.unsafe, Mapper: q.Stmt.Mapper}
}

func (q *qStmt) Exec(query string, args ...any) (sql.Result, error) {
	return q.Stmt.Exec(args...)
}

// Rows is a wrapper around sql.Rows which caches costly reflect operations
// during a looped StructScan
type Rows struct {
	SQLRows
	unsafe bool
	Mapper *reflectx.Mapper
	close  sync.Once
	err    error
	// these fields cache memory use for a rows during iteration w/ structScan
	started bool
	fields  [][]int
	values  []any
	octx    *reflectx.ObjectContext
}

// Close closes the underlying result set once and releases the cached scan
// plan. The embedded SQLRows remains available for its normal post-close
// behavior, such as Err and repeated Next calls.
func (r *Rows) Close() error {
	if r == nil {
		return nil
	}
	r.close.Do(func() {
		r.releaseScanCache()
		if !isNilRows(r.SQLRows) {
			r.err = r.SQLRows.Close()
		}
	})
	return r.err
}

func (r *Rows) releaseScanCache() {
	r.started = false
	r.fields = nil
	clear(r.values)
	r.values = nil
	r.octx = nil
}

// Next advances the underlying rows. At EOF or on a read error it releases
// the cached StructScan plan, even when the caller does not explicitly Close.
func (r *Rows) Next() bool {
	if r == nil {
		return false
	}
	if isNilRows(r.SQLRows) {
		r.releaseScanCache()
		return false
	}
	if r.SQLRows.Next() {
		return true
	}
	r.releaseScanCache()
	return false
}

// SliceScan using this Rows.
func (r *Rows) SliceScan() ([]any, error) {
	return SliceScan(r)
}

// MapScan using this Rows.
func (r *Rows) MapScan(dest map[string]any) error {
	return MapScan(r, dest)
}

// prepareValues prepare values slice
func prepareValues(values []any, columnTypes []*sql.ColumnType, columns []string) {
	if len(columnTypes) == 0 {
		backing := make([]any, len(columns))
		for idx := range columns {
			values[idx] = &backing[idx]
		}
		return
	}
	if len(columnTypes) > 0 {
		for idx, columnType := range columnTypes {
			if columnType != nil {
				if scanType := columnType.ScanType(); scanType != nil {
					values[idx] = reflect.New(scanType).Interface()
					continue
				}
			}
			values[idx] = new(any)
		}
	} else {
		for idx := range columns {
			values[idx] = new(any)
		}
	}
}

// StructScan is like sql.Rows.Scan, but scans a single Row into a single Struct.
// Use this and iterate over Rows manually when the memory load of Select() might be
// prohibitive.  *Rows.StructScan caches reflect work of matching up column
// positions to fields to avoid that overhead per scan, which means it is not safe
// to run StructScan on the same Rows instance with different struct types.
func (r *Rows) StructScan(dest any) error {
	v := reflect.ValueOf(dest)

	if v.Kind() != reflect.Ptr {
		return errors.New("must pass a pointer, not a value, to StructScan destination")
	}
	if v.IsNil() {
		return errors.New("nil pointer passed to StructScan destination")
	}

	v = v.Elem()
	if v.Kind() != reflect.Struct {
		return structOnlyError(v.Type())
	}

	if !r.started {
		columns, err := r.Columns()
		if err != nil {
			return err
		}
		m := r.Mapper

		r.fields = m.TraversalsByNameCached(v.Type(), columns)
		// if we are not unsafe and are missing fields, return an error
		if missing := firstMissingField(r.fields); missing >= 0 && !r.unsafe {
			return fmt.Errorf("missing destination name %s in %T", columns[missing], dest)
		}
		r.values = make([]any, len(columns))
		r.started = true
	}

	if r.octx == nil {
		r.octx = reflectx.NewObjectContext()
	}
	err := fieldsByTraversal(r.octx, v, r.fields, r.values, true)
	if err != nil {
		return err
	}
	// scan into the struct field pointers and append to our results
	err = r.Scan(r.values...)
	if err != nil {
		return err
	}
	return r.Err()
}

// ConnectExist is the same as Connect, but using already opened connection.
func ConnectExist(driverName string, raw *sql.DB) (*DB, error) {
	db := OpenExist(driverName, raw)
	err := db.Ping()
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Connect to a database and verify with a ping.
func Connect(driverName, dataSourceName, id string) (*DB, error) {
	db, err := Open(driverName, dataSourceName, id)
	if err != nil {
		return nil, err
	}
	err = db.Ping()
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// MustConnect connects to a database and panics on error.
func MustConnect(driverName, dataSourceName, id string) *DB {
	db, err := Connect(driverName, dataSourceName, id)
	if err != nil {
		panic(err)
	}
	return db
}

// Preparex prepares a statement.
func Preparex(p Preparer, query string) (*Stmt, error) {
	s, err := p.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &Stmt{SQLStmt: s, unsafe: isUnsafe(p), Mapper: mapperFor(p)}, err
}

// Select executes a query using the provided Queryer, and StructScans each row
// into dest, which must be a slice.  If the slice elements are scannable, then
// the result set must have only one column.  Otherwise, StructScan is used.
// The *sql.Rows are closed automatically.
// Any placeholder parameters are replaced with supplied args.
func Select(q Queryer, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	rows, err := q.Queryx(query, args...)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanAllAndClose(rows, dest, false)
}

// Get does a QueryRow using the provided Queryer, and scans the resulting row
// to dest.  If dest is scannable, the result must only have one column.  Otherwise,
// StructScan is used.  Get will return sql.ErrNoRows like row.Scan would.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func Get(q Queryer, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	r := q.QueryRowx(query, args...)
	return r.scanAny(dest, false)
}

// InSelect for in scene executes a query using the provided Queryer, and StructScans each row
// into dest, which must be a slice.  If the slice elements are scannable, then
// the result set must have only one column.  Otherwise, StructScan is used.
// The *sql.Rows are closed automatically.
// Any placeholder parameters are replaced with supplied args.
func InSelect(q QueryIn, dest any, query string, args ...any) error {
	newQuery, params, err := q.In(query, args...)
	if err != nil {
		return err
	}
	rows, err := q.Queryx(newQuery, params...)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanAllAndClose(rows, dest, false)
}

func scanAllAndClose(rows *Rows, dest any, structOnly bool) (err error) {
	return scanAllAndCloseContext(context.Background(), rows, dest, structOnly)
}

func scanAllAndCloseContext(ctx context.Context, rows *Rows, dest any, structOnly bool) (err error) {
	if rows == nil {
		return errors.New("squealx: nil rows")
	}
	defer func() {
		err = joinCloseError(err, rows.Close())
	}()
	return ScannAllContext(ctx, rows, dest, structOnly)
}

func closeRowsOnError(rows *Rows, err error) error {
	if err == nil || rows == nil {
		return err
	}
	return joinCloseError(err, rows.Close())
}

// InGet for in scene does a QueryRow using the provided Queryer, and scans the resulting row
// to dest.  If dest is scannable, the result must only have one column.  Otherwise,
// StructScan is used.  Get will return sql.ErrNoRows like row.Scan would.
// Any placeholder parameters are replaced with supplied args.
// An error is returned if the result set is empty.
func InGet(q QueryIn, dest any, query string, args ...any) error {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return err
	}
	newQuery, params, err := q.In(query, args...)
	if err != nil {
		return err
	}
	r := q.QueryRowx(newQuery, params...)
	return r.scanAny(dest, false)
}

// LoadFile exec's every statement in a file (as a single call to Exec).
// LoadFile may return a nil *sql.Result if errors are encountered locating or
// reading the file at path.  LoadFile reads the entire file into memory, so it
// is not suitable for loading large data dumps, but can be useful for initializing
// schemas or loading indexes.
//
// FIXME: this does not really work with multi-statement files for mattn/go-sqlite3
// or the go-mysql-driver/mysql drivers;  pq seems to be an exception here.  Detecting
// this by requiring something with DriverName() and then attempting to split the
// queries will be difficult to get right, and its current driver-specific behavior
// is deemed at least not complex in its incorrectness.
func LoadFile(e Execer, path string) (*sql.Result, error) {
	realpath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	contents, err := os.ReadFile(realpath)
	if err != nil {
		return nil, err
	}
	res, err := e.Exec(string(contents))
	return &res, err
}

// MustExec execs the query using e and panics if there was an error.
// Any placeholder parameters are replaced with supplied args.
func MustExec(e Execer, query string, args ...any) sql.Result {
	res, err := e.Exec(query, args...)
	if err != nil {
		panic(err)
	}
	return res
}

// MustInExec for in scene execs the query using e and panics if there was an error.
// Any placeholder parameters are replaced with supplied args.
func MustInExec(e ExecIn, query string, args ...any) sql.Result {
	newQuery, params, err := e.In(query, args...)
	if err != nil {
		panic(err)
	}
	res, err := e.Exec(newQuery, params...)
	if err != nil {
		panic(err)
	}
	return res
}

// Exec for in scene executes a query that doesn't return rows.
// For example: an INSERT and UPDATE.
//
// Exec uses context.Background internally; to specify the context, use
// ExecContext.
func InExec(e ExecIn, query string, args ...any) (sql.Result, error) {
	query, err := SanitizeQuery(query, args...)
	if err != nil {
		return nil, err
	}
	newQuery, params, err := e.In(query, args...)
	if err != nil {
		return nil, err
	}
	return e.Exec(newQuery, params...)
}

// SliceScan using this Rows.
func (r *Row) SliceScan() ([]any, error) {
	return SliceScan(r)
}

// MapScan using this Rows.
func (r *Row) MapScan(dest map[string]any) error {
	return MapScan(r, dest)
}

func (r *Row) scanAny(dest any, structOnly bool) (returnErr error) {
	if r.err != nil {
		return joinCloseError(r.err, r.closeRows())
	}
	if isNilRows(r.rows) {
		r.rows = nil
		r.err = sql.ErrNoRows
		return r.err
	}
	defer func() {
		returnErr = joinCloseError(returnErr, r.closeRows())
	}()

	v := reflect.ValueOf(dest)
	if v.Kind() != reflect.Ptr {
		return errors.New("must pass a pointer, not a value, to StructScan destination")
	}
	if v.IsNil() {
		return errors.New("nil pointer passed to StructScan destination")
	}

	base := reflectx.Deref(v.Type())

	scannable := isScannable(base)

	if structOnly && scannable {
		return structOnlyError(base)
	}

	columns, err := r.Columns()
	if err != nil {
		return err
	}
	if base.Kind() == reflect.Map {
		colTypes, err := r.ColumnTypes()
		if err != nil {
			return err
		}
		dv := reflect.ValueOf(dest)
		if dv.Kind() != reflect.Ptr || dv.IsNil() {
			return fmt.Errorf("map scan requires a non-nil pointer destination, got %T", dest)
		}
		mv := dv.Elem()
		if mv.Kind() != reflect.Map || mv.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("map scan requires a map[string]T destination, got %T", dest)
		}

		typedMap, err := newMapRowScanner(columns, colTypes).scanTyped(r, mv.Type())
		if err != nil {
			return err
		}
		mv.Set(typedMap)
		return nil
	}
	if scannable && len(columns) > 1 {
		return fmt.Errorf("scannable dest type %s with >1 columns (%d) in result", base.Kind(), len(columns))
	}

	if scannable {
		return r.Scan(dest)
	}

	m := r.Mapper

	fields := m.TraversalsByNameCached(v.Type(), columns)
	// if we are not unsafe and are missing fields, return an error
	if missing := firstMissingField(fields); missing >= 0 && !r.unsafe {
		return fmt.Errorf("missing destination name %s in %T", columns[missing], dest)
	}
	sc := getScanScratch(len(columns))
	defer sc.release()

	err = fieldsByTraversalArena(&sc.octx, v, fields, sc.values, true, &sc.ns)
	if err != nil {
		return err
	}
	// scan into the struct field pointers and append to our results
	return r.Scan(sc.values...)
}

func joinCloseError(err, closeErr error) error {
	if closeErr == nil || errors.Is(err, closeErr) {
		return err
	}
	return errors.Join(err, closeErr)
}

// StructScan a single Row into dest.
func (r *Row) StructScan(dest any) error {
	return r.scanAny(dest, true)
}

// SliceScan a row, returning a []any with values similar to MapScan.
// This function is primarily intended for use where the number of columns
// is not known.  Because you can pass an []any directly to Scan,
// it's recommended that you do that as it will not have to allocate new
// slices per row.
func SliceScan(r ColScanner) ([]any, error) {
	columns, err := r.Columns()
	if err != nil {
		return nil, err
	}
	columnTypes, err := r.ColumnTypes()
	if err != nil {
		return nil, err
	}
	values := make([]any, len(columns))
	prepareValues(values, columnTypes, columns)

	err = r.Scan(values...)
	if err != nil {
		return nil, err
	}
	for idx := range columns {
		v, err := normalizeScanned(values[idx])
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", columns[idx], err)
		}
		values[idx] = v
	}
	return values, r.Err()
}

// MapScan scans a single Row into the dest map[string]any.
// Use this to get results for SQL that might not be under your control
// (for instance, if you're building an interface for an SQL server that
// executes SQL from input).  Please do not use this as a primary interface!
// This will modify the map sent to it in place, so reuse the same map with
// care.  Columns which occur more than once in the result will overwrite
// each other!
func MapScan(r ColScanner, dest map[string]any) error {
	// ignore r.started, since we needn't use reflect for anything.
	columns, err := r.Columns()
	if err != nil {
		return err
	}
	columnTypes, err := r.ColumnTypes()
	if err != nil {
		return err
	}
	values := make([]any, len(columns))
	prepareValues(values, columnTypes, columns)

	err = r.Scan(values...)
	if err != nil {
		return err
	}
	for idx, column := range columns {
		v, err := normalizeScanned(values[idx])
		if err != nil {
			return fmt.Errorf("column %q: %w", column, err)
		}
		dest[column] = v
	}
	return r.Err()
}

// normalizeScanned dereferences a scan target and resolves driver.Valuer and
// sql.RawBytes values. Valuer errors are returned instead of being dropped.
func normalizeScanned(target any) (any, error) {
	reflectValue := reflect.Indirect(reflect.Indirect(reflect.ValueOf(target)))
	if !reflectValue.IsValid() {
		return nil, nil
	}
	v := reflectValue.Interface()
	if valuer, ok := v.(driver.Valuer); ok {
		return valuer.Value()
	}
	if b, ok := v.(sql.RawBytes); ok {
		return string(b), nil
	}
	return v, nil
}

type Rowsi interface {
	Close() error
	Columns() ([]string, error)
	ColumnTypes() ([]*sql.ColumnType, error)
	Err() error
	Next() bool
	Scan(...any) error
}

// structOnlyError returns an error appropriate for type when a non-scannable
// struct is expected but something else is given
func structOnlyError(t reflect.Type) error {
	isStruct := t.Kind() == reflect.Struct
	isScanner := reflect.PtrTo(t).Implements(_scannerInterface)
	if !isStruct {
		return fmt.Errorf("expected %s but got %s", reflect.Struct, t.Kind())
	}
	if isScanner {
		return fmt.Errorf("structscan expects a struct dest but the provided struct type %s implements scanner", t.Name())
	}
	return fmt.Errorf("expected a struct, but struct %s has no exported fields", t.Name())
}

// ScanAll scans every row in rows into dest, which must be a pointer to a
// slice. It never observes context cancellation mid-scan; use
// ScanAllContext for that.
func ScanAll(rows Rowsi, dest any, structOnly bool) error {
	return ScanAllContext(context.Background(), rows, dest, structOnly)
}

// ScanAllContext is ScanAll, but returns ctx's error as soon as it's
// detected (checked periodically, not every row) instead of always draining
// the full result set.
func ScanAllContext(ctx context.Context, rows Rowsi, dest any, structOnly bool) error {
	return ScannAllContext(ctx, rows, dest, structOnly)
}

// ScannAll is the original misspelled name of ScanAll.
//
// Deprecated: use ScanAll.
func ScannAll(rows Rowsi, dest any, structOnly bool) error {
	return ScanAll(rows, dest, structOnly)
}

// scanCtxCheckInterval bounds how often ScannAllContext checks ctx.Err()
// against how much per-row overhead that adds: checking every row would cost
// a function call per row on the hot scan path for no benefit, since a scan
// that's already fast doesn't need fine-grained cancellation.
const scanCtxCheckInterval = 256

// ScannAllContext is the original misspelled name of ScanAllContext; it
// holds the shared implementation.
//
// Deprecated: use ScanAllContext.
func ScannAllContext(ctx context.Context, rows Rowsi, dest any, structOnly bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	value := reflect.ValueOf(dest)
	if value.Kind() != reflect.Ptr || value.IsNil() {
		return errors.New("must pass a non-nil pointer to StructScan destination")
	}
	direct := reflect.Indirect(value)

	slice, err := baseType(value.Type(), reflect.Slice)
	if err != nil {
		return err
	}
	previousLen := direct.Len()
	direct.SetLen(0)
	// Reused destination slices can retain rows beyond the new result length.
	// Clear only the stale tail after scanning so pointers, maps and nested
	// buffers from a prior larger result become collectible.
	if previousLen > 0 {
		defer func() {
			currentLen := direct.Len()
			if previousLen > currentLen {
				direct.SetLen(previousLen)
				direct.Slice(currentLen, previousLen).Clear()
				direct.SetLen(currentLen)
			}
		}()
	}

	elemType := slice.Elem()
	isPtr := elemType.Kind() == reflect.Ptr
	base := reflectx.Deref(elemType)
	scannable := isScannable(base)

	if structOnly && scannable {
		return structOnlyError(base)
	}
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	if base.Kind() == reflect.Map {
		colTypes, err := rows.ColumnTypes()
		if err != nil {
			return err
		}
		if err := scanMap(rows, columns, colTypes, dest); err != nil {
			return err
		}
		return rows.Err()
	}

	mapper := func() *reflectx.Mapper {
		if r, ok := rows.(*Rows); ok {
			return r.Mapper
		}
		return mapper()
	}()

	if !scannable {
		fields := mapper.TraversalsByNameCached(base, columns)
		if missing := firstMissingField(fields); missing >= 0 && !isUnsafe(rows) {
			return fmt.Errorf("missing destination name %s in %s", columns[missing], base)
		}
		sc := getScanScratch(len(columns))
		defer sc.release()
		values, octx := sc.values, &sc.octx

		// Rows are scanned in place into the slice's backing array: no
		// per-row reflect.New/Append for value elements, and the scan
		// arguments are retargeted rather than rebuilt for every row.
		n := 0
		for rows.Next() {
			if n%scanCtxCheckInterval == 0 {
				if err := ctx.Err(); err != nil {
					direct.SetLen(n)
					return err
				}
			}
			growSlice(direct)
			direct.SetLen(n + 1)
			elem := direct.Index(n)
			target := elem
			if isPtr {
				vp := reflect.New(base)
				elem.Set(vp)
				target = vp.Elem()
			} else {
				elem.SetZero()
			}
			if err := fieldsByTraversalArena(octx, target, fields, values, true, &sc.ns); err != nil {
				direct.SetLen(n)
				return err
			}
			if err := rows.Scan(values...); err != nil {
				direct.SetLen(n)
				return err
			}
			n++
		}
		return rows.Err()
	}
	n := 0
	// *T elements of plain scalar types can take NULL as nil; types with
	// their own Scan (sql.Null*, custom Scanners) keep their semantics.
	ptrScannable := isPtr && !reflect.PointerTo(base).Implements(scannerType)
	for rows.Next() {
		if n%scanCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				direct.SetLen(n)
				return err
			}
		}
		growSlice(direct)
		direct.SetLen(n + 1)
		elem := direct.Index(n)
		var dst any
		if isPtr && ptrScannable {
			// Scan into the element itself (**T) so NULL becomes a nil
			// element instead of an error.
			dst = elem.Addr().Interface()
		} else if isPtr {
			vp := reflect.New(base)
			elem.Set(vp)
			dst = vp.Interface()
		} else {
			elem.SetZero()
			dst = elem.Addr().Interface()
		}
		if err := rows.Scan(dst); err != nil {
			direct.SetLen(n)
			return err
		}
		n++
	}

	return rows.Err()
}

// growSlice doubles the capacity of the slice when it is full so repeated
// appends are amortized.
func growSlice(direct reflect.Value) {
	if direct.Len() < direct.Cap() {
		return
	}
	n := direct.Cap() * 2
	if n < 8 {
		n = 8
	}
	grown := reflect.MakeSlice(direct.Type(), direct.Len(), n)
	reflect.Copy(grown, direct)
	direct.Set(grown)
}

func scanMap(rows Rowsi, columns []string, colTypes []*sql.ColumnType, dest any) error {
	switch dest := dest.(type) {
	case *[]map[string]any:
		return scanMapSlices(rows, columns, colTypes, dest)
	case *[]any:
		return scanAnySlices(rows, columns, colTypes, dest)
	}
	return scanTypedMapSlice(rows, columns, colTypes, dest)
}

func scanMapSlices(rows Rowsi, columns []string, colTypes []*sql.ColumnType, dest *[]map[string]any) error {
	ms := newMapRowScanner(columns, colTypes)
	for rows.Next() {
		m, err := ms.scan(rows)
		if err != nil {
			return err
		}
		*dest = append(*dest, m)
	}
	return nil
}

func scanAnySlices(rows Rowsi, columns []string, colTypes []*sql.ColumnType, dest *[]any) error {
	ms := newMapRowScanner(columns, colTypes)
	for rows.Next() {
		m, err := ms.scan(rows)
		if err != nil {
			return err
		}
		*dest = append(*dest, m)
	}
	return nil
}

func scanTypedMapSlice(rows Rowsi, columns []string, colTypes []*sql.ColumnType, dest any) error {
	value := reflect.ValueOf(dest)
	if value.Kind() != reflect.Ptr || value.IsNil() {
		return fmt.Errorf("unsupported dest type for map scanning: %T", dest)
	}
	slice := value.Elem()
	if slice.Kind() != reflect.Slice {
		return fmt.Errorf("unsupported dest type for map scanning: %T", dest)
	}

	elemType := slice.Type().Elem()
	isPtr := elemType.Kind() == reflect.Ptr
	mapType := elemType
	if isPtr {
		mapType = elemType.Elem()
	}
	if mapType.Kind() != reflect.Map || mapType.Key().Kind() != reflect.String {
		return fmt.Errorf("unsupported dest type for map scanning: %T", dest)
	}

	ms := newMapRowScanner(columns, colTypes)
	for rows.Next() {
		typedMap, err := ms.scanTyped(rows, mapType)
		if err != nil {
			return err
		}
		growSlice(slice)
		index := slice.Len()
		slice.SetLen(index + 1)
		elem := slice.Index(index)
		if isPtr {
			ptr := reflect.New(mapType)
			ptr.Elem().Set(typedMap)
			elem.Set(ptr)
		} else {
			elem.Set(typedMap)
		}
	}
	return rows.Err()
}

// ScanEach is a generic function that processes each row with the provided callback function.
func ScanEach[T any](rows Rowsi, structOnly bool, callback func(row T) error) error {
	if callback == nil {
		return errors.New("squealx: nil ScanEach callback")
	}
	if isNilRows(rows) {
		return errors.New("squealx: nil rows")
	}
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	// Column type metadata is only consumed by map scans. Avoid the extra
	// driver call for struct and scalar rows, where it cannot affect decoding.
	resultType := reflect.TypeOf((*T)(nil)).Elem()
	mapType := resultType
	if mapType.Kind() == reflect.Pointer {
		mapType = mapType.Elem()
	}
	var colTypes []*sql.ColumnType
	if mapType.Kind() == reflect.Map {
		colTypes, err = rows.ColumnTypes()
		if err != nil {
			return err
		}
	}
	rowMapper := scanEachMapper(rows)

	plan := &rowPlan[T]{rows: rows, columns: columns, colTypes: colTypes, mapper: rowMapper, structOnly: structOnly}
	for rows.Next() {
		row, err := plan.scan()
		if err != nil {
			return err
		}
		if err := callback(row); err != nil {
			return err
		}
	}

	return rows.Err()
}

func isNilRows(rows Rowsi) bool {
	if rows == nil {
		return true
	}
	value := reflect.ValueOf(rows)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func scanEachMapper(rows Rowsi) *reflectx.Mapper {
	if r, ok := rows.(*Rows); ok {
		return r.Mapper
	}
	return mapper()
}

// rowPlan holds the scan plan for ScanEach. It is built lazily on the first
// row and reused for all following rows. For non-pointer struct and scalar T a
// single destination is reused (the callback receives a value copy); pointer
// and map T allocate fresh storage per row.
type rowPlan[T any] struct {
	rows       Rowsi
	columns    []string
	colTypes   []*sql.ColumnType
	mapper     *reflectx.Mapper
	structOnly bool

	ready    bool
	base     reflect.Type
	isPtr    bool
	isMap    bool
	scalar   bool
	fields   [][]int
	scanArgs []any
	holder   *T            // reusable destination for non-pointer T
	holderV  reflect.Value // holder.Elem()
	octx     *reflectx.ObjectContext
	mapScan  *mapRowScanner
}

func (p *rowPlan[T]) init() error {
	var zero T
	resultType := reflect.TypeOf((*T)(nil)).Elem()
	if resultType.Kind() == reflect.Interface {
		return fmt.Errorf("ScanEach: interface row type %s is ambiguous; use a concrete type", resultType)
	}
	p.base = resultType
	if resultType.Kind() == reflect.Ptr {
		p.base = resultType.Elem()
		p.isPtr = true
	}
	p.scalar = isScannable(p.base)
	if p.structOnly && p.scalar {
		return structOnlyError(p.base)
	}
	if p.base.Kind() == reflect.Map {
		p.isMap = true
		return nil
	}
	if !p.isPtr {
		p.holder = &zero
		p.holderV = reflect.ValueOf(p.holder).Elem()
	}
	if p.scalar {
		p.scanArgs = make([]any, 1)
		if p.holder != nil {
			p.scanArgs[0] = p.holder
		}
		return nil
	}
	p.fields = p.mapper.TraversalsByNameCached(p.base, p.columns)
	if missing := firstMissingField(p.fields); missing >= 0 && !isUnsafe(p.rows) {
		return fmt.Errorf("missing destination name %s in %s", p.columns[missing], p.base)
	}
	p.scanArgs = make([]any, len(p.columns))
	p.octx = reflectx.NewObjectContext()
	if p.holder != nil {
		return fieldsByTraversal(p.octx, p.holderV, p.fields, p.scanArgs, true)
	}
	return nil
}

// scan scans the current row.
func (p *rowPlan[T]) scan() (T, error) {
	var result T
	if !p.ready {
		if err := p.init(); err != nil {
			return result, err
		}
		p.ready = true
	}
	if p.isMap {
		if p.mapScan == nil {
			p.mapScan = newMapRowScanner(p.columns, p.colTypes)
		}
		typedMap, err := p.mapScan.scanTyped(p.rows, p.base)
		if err != nil {
			return result, err
		}
		if p.isPtr {
			ptr := reflect.New(p.base)
			ptr.Elem().Set(typedMap)
			return ptr.Interface().(T), nil
		}
		return typedMap.Interface().(T), nil
	}
	if p.holder != nil {
		if err := p.rows.Scan(p.scanArgs...); err != nil {
			return result, err
		}
		// Hand out the row and clear the shared destination so pointer
		// fields (and embedded pointer structs) are re-allocated for the next
		// row instead of being shared with values the callback retained.
		out := *p.holder
		var z T
		*p.holder = z
		return out, nil
	}
	vp := reflect.New(p.base)
	if p.scalar {
		p.scanArgs[0] = vp.Interface()
	} else if err := fieldsByTraversal(p.octx, vp.Elem(), p.fields, p.scanArgs, true); err != nil {
		return result, err
	}
	if err := p.rows.Scan(p.scanArgs...); err != nil {
		return result, err
	}
	return vp.Interface().(T), nil
}

// DecimalAsFloat makes DECIMAL columns decode to float64 in map/slice scans.
// By default DECIMAL values stay as exact strings.
var DecimalAsFloat bool

var datetimeLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999-07:00:00",
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999 -0700 MST",
	"2006-01-02 15:04:05.999999999 -0700",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
}

func parseDatetime(value string) (time.Time, error) {
	var firstErr error
	for _, layout := range datetimeLayouts {
		tm, err := time.Parse(layout, value)
		if err == nil {
			return tm, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return time.Time{}, firstErr
}

// bytesToAnyErr converts raw driver bytes to a typed value, returning an error
// when the textual value cannot be parsed as the column type. TINYINT is
// numeric (only TINYINT(1) is conventionally boolean, and the type name does
// not carry the display width), so it parses as an integer like the other
// integer types; BOOL/BOOLEAN/BIT accept ASCII boolean text or a single raw
// 0/1 byte (MySQL BIT(1)).
func bytesToAnyErr(t any, colType string) (any, error) {
	v, ok := t.([]byte)
	if !ok {
		return t, nil
	}
	value := string(v)
	switch strings.ToUpper(strings.TrimSpace(colType)) {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR",
		"INT2", "INT4", "INT8", "SERIAL", "SMALLSERIAL", "BIGSERIAL":
		return strconv.ParseInt(value, 10, 64)
	case "TINYINT UNSIGNED", "SMALLINT UNSIGNED", "MEDIUMINT UNSIGNED",
		"INT UNSIGNED", "INTEGER UNSIGNED", "BIGINT UNSIGNED":
		return strconv.ParseUint(value, 10, 64)
	case "BOOL", "BOOLEAN", "BIT":
		if len(v) == 1 && v[0] <= 1 {
			return v[0] == 1, nil
		}
		return strconv.ParseBool(value)
	case "FLOAT", "DOUBLE", "DOUBLE PRECISION", "REAL", "FLOAT4", "FLOAT8":
		return strconv.ParseFloat(value, 64)
	case "DECIMAL", "NUMERIC", "MONEY":
		if DecimalAsFloat {
			return strconv.ParseFloat(value, 64)
		}
		return value, nil
	case "DATETIME", "TIMESTAMP":
		return parseDatetime(value)
	case "DATE":
		return time.Parse("2006-01-02", value)
	case "TIME":
		return time.Parse("15:04:05.999999999", value)
	case "NULL":
		return nil, nil
	case "ENUM", "SET":
		// Drivers return plain text for ENUM/SET; only a JSON array text
		// (some JSON-backed columns) decodes to a slice.
		var s []any
		if err := json.Unmarshal(v, &s); err == nil {
			return s, nil
		}
		return value, nil
	}
	return value, nil
}

func mapScanRawValue(raw any, colType string, target reflect.Type) (any, error) {
	if target.Kind() == reflect.Slice && target.Elem().Kind() == reflect.Uint8 && isBinaryColumnType(colType) {
		if value, ok := raw.([]byte); ok {
			return append([]byte(nil), value...), nil
		}
	}
	return bytesToAnyErr(raw, colType)
}

func isBinaryColumnType(colType string) bool {
	switch strings.ToUpper(strings.TrimSpace(colType)) {
	case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB", "BYTEA", "IMAGE", "RAW", "LONG RAW":
		return true
	default:
		return false
	}
}

// mapRowScanner scans rows into map[string]any while reusing its scratch
// slices across rows; only the result map itself is allocated per row.
type mapRowScanner struct {
	columns   []string
	typeNames []string
	values    []any
	ptrs      []any
}

func newMapRowScanner(columns []string, colTypes []*sql.ColumnType) *mapRowScanner {
	s := &mapRowScanner{
		columns:   columns,
		typeNames: make([]string, len(columns)),
		values:    make([]any, len(columns)),
		ptrs:      make([]any, len(columns)),
	}
	for i := range columns {
		s.typeNames[i] = columnTypeName(colTypes, i)
		s.ptrs[i] = &s.values[i]
	}
	return s
}

func (s *mapRowScanner) scan(scanner interface{ Scan(...any) error }) (map[string]any, error) {
	if err := scanner.Scan(s.ptrs...); err != nil {
		return nil, err
	}
	m := make(map[string]any, len(s.columns))
	for i, colName := range s.columns {
		value, err := bytesToAnyErr(s.values[i], s.typeNames[i])
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", colName, err)
		}
		m[colName] = value
	}
	return m, nil
}

func (s *mapRowScanner) scanTyped(scanner interface{ Scan(...any) error }, mapType reflect.Type) (reflect.Value, error) {
	if mapType.Kind() != reflect.Map || mapType.Key().Kind() != reflect.String {
		return reflect.Value{}, fmt.Errorf("map destination must use string keys, got %s", mapType.String())
	}
	if err := scanner.Scan(s.ptrs...); err != nil {
		return reflect.Value{}, err
	}
	dest := reflect.MakeMapWithSize(mapType, len(s.columns))
	valueType := mapType.Elem()
	for i, column := range s.columns {
		var raw any
		if valueType.Kind() == reflect.String || isByteSliceType(valueType) {
			// Text/bytes destinations take the raw driver value as-is;
			// convertMapValue copies []byte so the map never aliases the
			// driver's buffer.
			raw = s.values[i]
		} else {
			value, err := bytesToAnyErr(s.values[i], s.typeNames[i])
			if err != nil {
				return reflect.Value{}, fmt.Errorf("column %q: %w", column, err)
			}
			raw = value
		}
		if valueType.Kind() == reflect.Interface && valueType.NumMethod() == 0 {
			value := reflect.Zero(valueType)
			if raw != nil {
				value = reflect.ValueOf(raw)
			}
			dest.SetMapIndex(reflect.ValueOf(column), value)
			continue
		}
		value, err := convertMapValue(raw, valueType)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("column %q: %w", column, err)
		}
		dest.SetMapIndex(reflect.ValueOf(column), value)
	}
	return dest, nil
}

func scanCurrentRowMap(scanner interface{ Scan(...any) error }, columns []string, colTypes []*sql.ColumnType) (map[string]any, error) {
	return newMapRowScanner(columns, colTypes).scan(scanner)
}

func columnTypeName(colTypes []*sql.ColumnType, i int) string {
	if i >= 0 && i < len(colTypes) && colTypes[i] != nil {
		return colTypes[i].DatabaseTypeName()
	}
	return ""
}

// convertMapValue converts a raw driver value to target under the same
// strict rules as struct scanning (see nullSafe.Scan): NULL becomes the zero
// value, numeric/bool/time values scanned into a string are formatted
// (decimal for numbers, never a rune conversion), legitimate widening and
// string parsing are allowed, and narrowing, truncation, or a type mismatch
// is an error rather than a silently wrapped or zeroed value.
func convertMapValue(raw any, target reflect.Type) (reflect.Value, error) {
	if raw == nil {
		return reflect.Zero(target), nil
	}
	if target.Kind() == reflect.Ptr {
		if rv := reflect.ValueOf(raw); rv.Type().AssignableTo(target) {
			return rv, nil
		}
		elem, err := convertMapValue(raw, target.Elem())
		if err != nil {
			return reflect.Value{}, err
		}
		ptr := reflect.New(target.Elem())
		ptr.Elem().Set(elem)
		return ptr, nil
	}
	dest := reflect.New(target).Elem()
	directErr := assignDirect(dest, raw)
	if directErr == nil {
		return dest, nil
	}
	if isStringLikeValue(raw) {
		stringErr := assignFromStringLike(dest, raw)
		if stringErr == nil {
			return dest, nil
		}
		if jsonScanApplicable(dest) {
			if err := tryJSONAssign(dest, raw); err == nil {
				return dest, nil
			} else {
				return reflect.Value{}, err
			}
		}
		return reflect.Value{}, stringErr
	}
	return reflect.Value{}, directErr
}

// FIXME: StructScan was the very first bit of API in sqlx, and now unfortunately
// it doesn't really feel like it's named properly.  There is an incongruency
// between this and the way that StructScan (which might better be ScanStruct
// anyway) works on a rows object.

// StructScan all rows from an sql.Rows or an sqlx.Rows into the dest slice.
// StructScan will scan in the entire rows result, so if you do not want to
// allocate structs for the entire result, use Queryx and see sqlx.Rows.StructScan.
// If rows is sqlx.Rows, it will use its mapper, otherwise it will use the default.
func StructScan(rows Rowsi, dest any) error {
	return ScanAll(rows, dest, true)

}

// reflect helpers

func baseType(t reflect.Type, expected reflect.Kind) (reflect.Type, error) {
	t = reflectx.Deref(t)
	if t.Kind() != expected {
		return nil, fmt.Errorf("expected %s but got %s", expected, t.Kind())
	}
	return t, nil
}

// Add the nullSafe type to wrap dest pointers for null handling.
type nullSafe struct {
	dest any
}

// Scan implements sql.Scanner with NULL-to-zero semantics and strict
// conversion:
//
//   - Only an actual nil source (SQL NULL) produces the zero value (or a nil
//     pointer). An empty string, the string "null", or any other non-nil
//     value is data and must convert successfully.
//   - Legitimate widening and parsing are allowed: int64 into wider or
//     in-range narrower integers, int into float, an integral in-range float
//     into an integer, "123" into an integer, []byte into string, and time
//     strings into time.Time.
//   - Lossy or invalid conversions are errors, never silent corruption:
//     narrowing overflow (300 into int8), a non-integral or out-of-range
//     float into an integer, an integer other than 0/1 into a bool, an
//     unparseable string, and any other type mismatch.
//   - A numeric or bool value scanned into a string field is formatted
//     (decimal for integers, 'g' format for floats, "true"/"false" for
//     bools, RFC3339Nano for time.Time); it is never converted to the rune
//     with that code point.
//
// On error the destination is left as it was before the call, as far as the
// top-level value is concerned (a partially decoded JSON document may have
// mutated nested slices/maps).
func (ns *nullSafe) Scan(src any) error {
	// Use custom type's Scan method if implemented.
	if scanner, ok := ns.dest.(sql.Scanner); ok {
		return scanner.Scan(src)
	}
	if handled, err := nullSafeFast(ns.dest, src); handled {
		return err
	}
	rv := reflect.ValueOf(ns.dest)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return fmt.Errorf("destination must be a non-nil pointer")
	}
	destVal := rv.Elem()
	if src == nil {
		destVal.Set(reflect.Zero(destVal.Type()))
		return nil
	}
	// Snapshot the top-level destination so a failed conversion restores it
	// instead of leaving a freshly allocated zero pointer behind.
	orig := destVal.Interface()
	restore := func(err error) error {
		if orig == nil {
			destVal.Set(reflect.Zero(destVal.Type()))
		} else {
			destVal.Set(reflect.ValueOf(orig))
		}
		return err
	}
	// Walk pointer levels and check if any intermediate type implements
	// sql.Scanner. This handles cases like *uuid.UUID where the outer
	// **uuid.UUID does not implement Scanner but the inner *uuid.UUID does
	// (via the pointer receiver method uuid.UUID.Scan).
	for checkVal := destVal; checkVal.Kind() == reflect.Ptr; checkVal = checkVal.Elem() {
		if checkVal.IsNil() {
			checkVal.Set(reflect.New(checkVal.Type().Elem()))
		}
		if scanner, ok := checkVal.Interface().(sql.Scanner); ok {
			if err := scanner.Scan(src); err != nil {
				return restore(err)
			}
			return nil
		}
	}
	// Also check if the addressable base value implements Scanner via pointer receiver.
	if destVal.CanAddr() {
		if scanner, ok := destVal.Addr().Interface().(sql.Scanner); ok {
			if err := scanner.Scan(src); err != nil {
				return restore(err)
			}
			return nil
		}
	}
	assignVal := destVal
	for assignVal.Kind() == reflect.Ptr {
		if assignVal.IsNil() {
			assignVal.Set(reflect.New(assignVal.Type().Elem()))
		}
		assignVal = assignVal.Elem()
	}
	directErr := assignDirect(assignVal, src)
	if directErr == nil {
		return nil
	}
	if isStringLikeValue(src) {
		stringErr := assignFromStringLike(assignVal, src)
		if stringErr == nil {
			return nil
		}
		if jsonScanApplicable(assignVal) {
			if err := tryJSONAssign(assignVal, src); err == nil {
				return nil
			} else {
				return restore(err)
			}
		}
		return restore(stringErr)
	}
	return restore(directErr)
}

// nullSafeFast handles the common native dest/src combinations without
// reflection. handled=false means the slow path must be used; handled=true
// with a non-nil error is a definitive conversion failure (overflow, or an
// integer other than 0/1 into a bool) and the destination is unchanged.
// Semantics mirror the slow path: NULL (nil src) -> zero value, narrowing
// range-checked, never wrapped.
func nullSafeFast(dest, src any) (handled bool, err error) {
	switch d := dest.(type) {
	case *string:
		switch v := src.(type) {
		case nil:
			*d = ""
		case string:
			*d = v
		case []byte:
			*d = string(v)
		default:
			return false, nil
		}
	case *int64:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			*d = v
		default:
			return false, nil
		}
	case *int:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkInt64Range(v, strconv.IntSize, "int"); err != nil {
				return true, err
			}
			*d = int(v)
		default:
			return false, nil
		}
	case *int32:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkInt64Range(v, 32, "int32"); err != nil {
				return true, err
			}
			*d = int32(v)
		default:
			return false, nil
		}
	case *int16:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkInt64Range(v, 16, "int16"); err != nil {
				return true, err
			}
			*d = int16(v)
		default:
			return false, nil
		}
	case *int8:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkInt64Range(v, 8, "int8"); err != nil {
				return true, err
			}
			*d = int8(v)
		default:
			return false, nil
		}
	case *uint64:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if v < 0 {
				return true, scanOverflowError(src, "uint64")
			}
			*d = uint64(v)
		default:
			return false, nil
		}
	case *uint:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkUint64Range(v, strconv.IntSize, "uint"); err != nil {
				return true, err
			}
			*d = uint(v)
		default:
			return false, nil
		}
	case *uint32:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkUint64Range(v, 32, "uint32"); err != nil {
				return true, err
			}
			*d = uint32(v)
		default:
			return false, nil
		}
	case *uint16:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkUint64Range(v, 16, "uint16"); err != nil {
				return true, err
			}
			*d = uint16(v)
		default:
			return false, nil
		}
	case *uint8:
		switch v := src.(type) {
		case nil:
			*d = 0
		case int64:
			if err := checkUint64Range(v, 8, "uint8"); err != nil {
				return true, err
			}
			*d = uint8(v)
		default:
			return false, nil
		}
	case *float64:
		switch v := src.(type) {
		case nil:
			*d = 0
		case float64:
			*d = v
		case int64:
			*d = float64(v)
		default:
			return false, nil
		}
	case *float32:
		switch v := src.(type) {
		case nil:
			*d = 0
		case float64:
			f := float32(v)
			if math.IsInf(float64(f), 0) && !math.IsInf(v, 0) {
				return true, scanOverflowError(src, "float32")
			}
			*d = f
		case int64:
			*d = float32(v)
		default:
			return false, nil
		}
	case *bool:
		switch v := src.(type) {
		case nil:
			*d = false
		case bool:
			*d = v
		case int64:
			switch v {
			case 0:
				*d = false
			case 1:
				*d = true
			default:
				return true, fmt.Errorf("squealx: cannot scan int64 value %d into bool: only 0 and 1 are valid", v)
			}
		default:
			return false, nil
		}
	case *time.Time:
		switch v := src.(type) {
		case nil:
			*d = time.Time{}
		case time.Time:
			*d = v
		default:
			return false, nil
		}
	case **string:
		return fastPtr(d, src, func(s any) (string, bool, error) {
			switch v := s.(type) {
			case string:
				return v, true, nil
			case []byte:
				return string(v), true, nil
			}
			return "", false, nil
		})
	case **int64:
		return fastPtr(d, src, func(s any) (int64, bool, error) {
			v, ok := s.(int64)
			return v, ok, nil
		})
	case **int:
		return fastPtr(d, src, func(s any) (int, bool, error) {
			v, ok := s.(int64)
			if !ok {
				return 0, false, nil
			}
			if err := checkInt64Range(v, strconv.IntSize, "int"); err != nil {
				return 0, true, err
			}
			return int(v), true, nil
		})
	case **int32:
		return fastPtr(d, src, func(s any) (int32, bool, error) {
			v, ok := s.(int64)
			if !ok {
				return 0, false, nil
			}
			if err := checkInt64Range(v, 32, "int32"); err != nil {
				return 0, true, err
			}
			return int32(v), true, nil
		})
	case **float64:
		return fastPtr(d, src, func(s any) (float64, bool, error) {
			switch v := s.(type) {
			case float64:
				return v, true, nil
			case int64:
				return float64(v), true, nil
			}
			return 0, false, nil
		})
	case **bool:
		return fastPtr(d, src, func(s any) (bool, bool, error) {
			switch v := s.(type) {
			case bool:
				return v, true, nil
			case int64:
				switch v {
				case 0:
					return false, true, nil
				case 1:
					return true, true, nil
				default:
					return false, true, fmt.Errorf("squealx: cannot scan int64 value %d into bool: only 0 and 1 are valid", v)
				}
			}
			return false, false, nil
		})
	case **time.Time:
		return fastPtr(d, src, func(s any) (time.Time, bool, error) {
			v, ok := s.(time.Time)
			return v, ok, nil
		})
	default:
		return false, nil
	}
	return true, nil
}

func scanOverflowError(src any, dest string) error {
	return fmt.Errorf("squealx: cannot scan %T value %v into %s: value out of range", src, src, dest)
}

func checkInt64Range(v int64, bits int, dest string) error {
	if bits >= 64 {
		return nil
	}
	lo := -(int64(1) << (bits - 1))
	hi := int64(1)<<(bits-1) - 1
	if v < lo || v > hi {
		return scanOverflowError(v, dest)
	}
	return nil
}

func checkUint64Range(v int64, bits int, dest string) error {
	if v < 0 || (bits < 64 && uint64(v) > uint64(1)<<bits-1) {
		return scanOverflowError(v, dest)
	}
	return nil
}

// fastPtr handles pointer-to-scalar destinations without reflection. NULL
// leaves the pointer nil; a matching source always gets a fresh allocation so
// a row value retained by the caller never aliases a later row. A conversion
// that reports handled with an error (overflow) leaves the destination
// unchanged; other mismatches fall back to the slow path.
func fastPtr[T any](d **T, src any, conv func(any) (T, bool, error)) (bool, error) {
	if src == nil {
		*d = nil
		return true, nil
	}
	v, ok, err := conv(src)
	if err != nil {
		return true, err
	}
	if !ok {
		return false, nil
	}
	p := new(T)
	*p = v
	*d = p
	return true, nil
}

var (
	scannerType  = reflect.TypeOf((*sql.Scanner)(nil)).Elem()
	rawBytesType = reflect.TypeOf(sql.RawBytes(nil))
	bytesType    = reflect.TypeOf([]byte(nil))
	// nullSafeSkipCache maps a field type to whether the destination can be
	// scanned by database/sql directly with identical NULL semantics.
	nullSafeSkipCache sync.Map // reflect.Type -> bool
	nullSafeCacheMu   sync.Mutex
	nullSafeCacheSize int
)

const maxNullSafeCachedTypes = 1024

// nativeNullHandling reports whether a pointer to a field of type t can be
// handed straight to database/sql with the same NULL -> zero behaviour.
func nativeNullHandling(t reflect.Type) bool {
	if v, ok := nullSafeSkipCache.Load(t); ok {
		return v.(bool)
	}
	r := computeNativeNullHandling(t)
	nullSafeCacheMu.Lock()
	defer nullSafeCacheMu.Unlock()
	if v, ok := nullSafeSkipCache.Load(t); ok {
		return v.(bool)
	}
	if nullSafeCacheSize >= maxNullSafeCachedTypes {
		nullSafeSkipCache.Clear()
		nullSafeCacheSize = 0
	}
	nullSafeSkipCache.Store(t, r)
	nullSafeCacheSize++
	return r
}

func computeNativeNullHandling(t reflect.Type) bool {
	if reflect.PointerTo(t).Implements(scannerType) {
		return true
	}
	if t == bytesType || t == rawBytesType {
		return true
	}
	if t.Kind() == reflect.Ptr {
		// NULL sets the pointer to nil, matching zero-value semantics.
		e := t.Elem()
		// Pointer-to-scalar (and *time.Time) deliberately stay wrapped: the
		// wrapper keeps squealx semantics (NULL -> nil pointer, string ->
		// number/time parsing, strict conversion errors) and nullSafeFast
		// handles the native cases without reflection, so skipping would
		// only trade robustness for nothing.
		if reflect.PointerTo(e).Implements(scannerType) {
			return true
		}
	}
	return false
}

func (ns *nullSafe) Value() (driver.Value, error) {
	// If ns.dest implements driver.Valuer, delegate.
	if valuer, ok := ns.dest.(driver.Valuer); ok {
		return valuer.Value()
	}
	v := reflect.ValueOf(ns.dest).Elem()
	if !v.IsValid() {
		return nil, nil
	}
	// Optionally, return nil for zero values if desired.
	return v.Interface(), nil
}

var timeType = reflect.TypeOf(time.Time{})

func isByteSliceType(t reflect.Type) bool {
	return t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8
}

func isRuneSliceType(t reflect.Type) bool {
	return t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Int32
}

// isStringLikeValue reports whether src can be treated as text for parsing
// into the destination: string and []byte (including named types) and
// fmt.Stringer values. time.Time is excluded: it is a typed value, and
// parsing its String form into another type would mask a mismatch.
func isStringLikeValue(src any) bool {
	switch src.(type) {
	case string, []byte:
		return true
	case time.Time:
		return false
	}
	rv := reflect.ValueOf(src)
	if rv.IsValid() && (rv.Kind() == reflect.String || isByteSliceType(rv.Type())) {
		return true
	}
	_, ok := src.(fmt.Stringer)
	return ok
}

// jsonScanApplicable reports whether a text source may be JSON-decoded into
// dest. Byte slices take the raw bytes and time.Time takes the time parser,
// so neither goes through JSON.
func jsonScanApplicable(destVal reflect.Value) bool {
	if destVal.Type() == timeType || isByteSliceType(destVal.Type()) {
		return false
	}
	switch destVal.Kind() {
	case reflect.Struct, reflect.Map, reflect.Slice, reflect.Array:
		return true
	}
	return false
}

func scanMismatchError(src any, dest reflect.Type) error {
	return fmt.Errorf("squealx: cannot scan %T into %s", src, dest)
}

// assignDirect assigns src to destVal under the strict conversion rules
// documented on nullSafe.Scan. String/[]byte sources destined for a
// non-text type are reported as mismatches here; the caller then tries
// assignFromStringLike (parsing) and tryJSONAssign.
func assignDirect(destVal reflect.Value, src any) error {
	srcVal := reflect.ValueOf(src)
	if !srcVal.IsValid() {
		return fmt.Errorf("squealx: cannot scan NULL into %s via assignDirect", destVal.Type())
	}
	// []byte destinations always copy: the driver's buffer may be reused for
	// the next row.
	if isByteSliceType(srcVal.Type()) && isByteSliceType(destVal.Type()) {
		cp := reflect.MakeSlice(destVal.Type(), srcVal.Len(), srcVal.Len())
		reflect.Copy(cp, srcVal)
		destVal.Set(cp)
		return nil
	}
	if srcVal.Type().AssignableTo(destVal.Type()) {
		destVal.Set(srcVal)
		return nil
	}
	if destVal.Kind() == reflect.Interface {
		if srcVal.Type().Implements(destVal.Type()) {
			destVal.Set(srcVal)
			return nil
		}
		return scanMismatchError(src, destVal.Type())
	}
	if destVal.Kind() == reflect.Ptr {
		elem := reflect.New(destVal.Type().Elem())
		if err := assignDirect(elem.Elem(), src); err != nil {
			return err
		}
		destVal.Set(elem)
		return nil
	}
	// Dereference pointer/interface sources; a typed nil is not SQL NULL
	// (only an untyped nil is) and cannot convert.
	for srcVal.Kind() == reflect.Ptr || srcVal.Kind() == reflect.Interface {
		if srcVal.IsNil() {
			return fmt.Errorf("squealx: cannot scan typed nil %T into %s", src, destVal.Type())
		}
		srcVal = srcVal.Elem()
	}
	if isByteSliceType(srcVal.Type()) && isByteSliceType(destVal.Type()) {
		cp := reflect.MakeSlice(destVal.Type(), srcVal.Len(), srcVal.Len())
		reflect.Copy(cp, srcVal)
		destVal.Set(cp)
		return nil
	}
	if srcVal.Type().AssignableTo(destVal.Type()) {
		destVal.Set(srcVal)
		return nil
	}

	switch destVal.Kind() {
	case reflect.String:
		switch {
		case srcVal.Kind() == reflect.String:
			destVal.SetString(srcVal.String())
		case isByteSliceType(srcVal.Type()):
			destVal.SetString(string(srcVal.Bytes()))
		case isRuneSliceType(srcVal.Type()):
			destVal.SetString(string(srcVal.Convert(reflect.TypeOf([]rune(nil))).Interface().([]rune)))
		case isIntKind(srcVal.Kind()):
			// Decimal formatting, never a rune conversion: 65 -> "65".
			destVal.SetString(strconv.FormatInt(srcVal.Int(), 10))
		case isUintKind(srcVal.Kind()):
			destVal.SetString(strconv.FormatUint(srcVal.Uint(), 10))
		case isFloatKind(srcVal.Kind()):
			destVal.SetString(strconv.FormatFloat(srcVal.Float(), 'g', -1, srcVal.Type().Bits()))
		case srcVal.Kind() == reflect.Bool:
			destVal.SetString(strconv.FormatBool(srcVal.Bool()))
		case srcVal.Type() == timeType:
			destVal.SetString(srcVal.Interface().(time.Time).Format(time.RFC3339Nano))
		default:
			return scanMismatchError(src, destVal.Type())
		}
		return nil
	case reflect.Bool:
		switch {
		case srcVal.Kind() == reflect.Bool:
			destVal.SetBool(srcVal.Bool())
		case isIntKind(srcVal.Kind()):
			return setBoolFromInt(destVal, srcVal.Int(), src)
		case isUintKind(srcVal.Kind()):
			switch srcVal.Uint() {
			case 0:
				destVal.SetBool(false)
			case 1:
				destVal.SetBool(true)
			default:
				return fmt.Errorf("squealx: cannot scan %T value %v into bool: only 0 and 1 are valid", src, src)
			}
		case isByteSliceType(srcVal.Type()) && srcVal.Len() == 1 && srcVal.Index(0).Uint() <= 1:
			// MySQL BIT(1) arrives as a single raw 0/1 byte.
			destVal.SetBool(srcVal.Index(0).Uint() == 1)
		default:
			return scanMismatchError(src, destVal.Type())
		}
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		switch {
		case isIntKind(srcVal.Kind()):
			if destVal.OverflowInt(srcVal.Int()) {
				return scanOverflowError(src, destVal.Type().String())
			}
			destVal.SetInt(srcVal.Int())
		case isUintKind(srcVal.Kind()):
			u := srcVal.Uint()
			bits := destVal.Type().Bits()
			limit := uint64(1)<<(bits-1) - 1
			if bits == 64 {
				limit = math.MaxInt64
			}
			if u > limit {
				return scanOverflowError(src, destVal.Type().String())
			}
			destVal.SetInt(int64(u))
		case isFloatKind(srcVal.Kind()):
			f := srcVal.Float()
			bits := destVal.Type().Bits()
			lo := -math.Ldexp(1, bits-1)
			hi := math.Ldexp(1, bits-1) // exclusive
			if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < lo || f >= hi {
				return fmt.Errorf("squealx: cannot scan %T value %v into %s: not an in-range integer", src, src, destVal.Type())
			}
			destVal.SetInt(int64(f))
		default:
			return scanMismatchError(src, destVal.Type())
		}
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		switch {
		case isIntKind(srcVal.Kind()):
			i := srcVal.Int()
			if i < 0 || destVal.OverflowUint(uint64(i)) {
				return scanOverflowError(src, destVal.Type().String())
			}
			destVal.SetUint(uint64(i))
		case isUintKind(srcVal.Kind()):
			if destVal.OverflowUint(srcVal.Uint()) {
				return scanOverflowError(src, destVal.Type().String())
			}
			destVal.SetUint(srcVal.Uint())
		case isFloatKind(srcVal.Kind()):
			f := srcVal.Float()
			hi := math.Ldexp(1, destVal.Type().Bits()) // exclusive
			if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < 0 || f >= hi {
				return fmt.Errorf("squealx: cannot scan %T value %v into %s: not an in-range unsigned integer", src, src, destVal.Type())
			}
			destVal.SetUint(uint64(f))
		default:
			return scanMismatchError(src, destVal.Type())
		}
		return nil
	case reflect.Float32, reflect.Float64:
		var f float64
		switch {
		case isFloatKind(srcVal.Kind()):
			f = srcVal.Float()
		case isIntKind(srcVal.Kind()):
			f = float64(srcVal.Int())
		case isUintKind(srcVal.Kind()):
			f = float64(srcVal.Uint())
		default:
			return scanMismatchError(src, destVal.Type())
		}
		destVal.SetFloat(f)
		if math.IsInf(destVal.Float(), 0) && !math.IsInf(f, 0) {
			destVal.SetFloat(0)
			return scanOverflowError(src, destVal.Type().String())
		}
		return nil
	case reflect.Complex64, reflect.Complex128:
		if srcVal.Kind() == reflect.Complex64 || srcVal.Kind() == reflect.Complex128 {
			destVal.SetComplex(srcVal.Complex())
			return nil
		}
		return scanMismatchError(src, destVal.Type())
	case reflect.Slice:
		// Byte slices were handled above; rune slices take text.
		if isRuneSliceType(destVal.Type()) {
			switch {
			case srcVal.Kind() == reflect.String:
				destVal.Set(reflect.ValueOf([]rune(srcVal.String())).Convert(destVal.Type()))
				return nil
			case isByteSliceType(srcVal.Type()):
				destVal.Set(reflect.ValueOf([]rune(string(srcVal.Bytes()))).Convert(destVal.Type()))
				return nil
			}
		}
	case reflect.Array:
		if destVal.Type().Elem().Kind() == reflect.Uint8 {
			var b []byte
			switch {
			case isByteSliceType(srcVal.Type()):
				b = srcVal.Bytes()
			case srcVal.Kind() == reflect.String:
				b = []byte(srcVal.String())
			}
			if b != nil {
				if len(b) != destVal.Len() {
					return fmt.Errorf("squealx: cannot scan %d bytes into %s", len(b), destVal.Type())
				}
				reflect.Copy(destVal, reflect.ValueOf(b))
				return nil
			}
		}
	}
	// Same-kind composite conversions (named struct/map/slice/array/pointer
	// types with identical underlying types) cannot lose information.
	if srcVal.Kind() == destVal.Kind() && srcVal.Type().ConvertibleTo(destVal.Type()) {
		switch destVal.Kind() {
		case reflect.Struct, reflect.Map, reflect.Slice, reflect.Array,
			reflect.Ptr, reflect.Chan, reflect.Func, reflect.UnsafePointer:
			destVal.Set(srcVal.Convert(destVal.Type()))
			return nil
		}
	}
	return scanMismatchError(src, destVal.Type())
}

func isIntKind(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return true
	}
	return false
}

func isUintKind(k reflect.Kind) bool {
	switch k {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return true
	}
	return false
}

func isFloatKind(k reflect.Kind) bool {
	return k == reflect.Float32 || k == reflect.Float64
}

func setBoolFromInt(destVal reflect.Value, v int64, src any) error {
	switch v {
	case 0:
		destVal.SetBool(false)
	case 1:
		destVal.SetBool(true)
	default:
		return fmt.Errorf("squealx: cannot scan %T value %v into bool: only 0 and 1 are valid", src, src)
	}
	return nil
}

func assignFromStringLike(destVal reflect.Value, src any) error {
	switch v := src.(type) {
	case string:
		return assignFromString(destVal, v)
	case []byte:
		if isByteSliceType(destVal.Type()) {
			cp := reflect.MakeSlice(destVal.Type(), len(v), len(v))
			reflect.Copy(cp, reflect.ValueOf(v))
			destVal.Set(cp)
			return nil
		}
		return assignFromString(destVal, string(v))
	case time.Time:
		return scanMismatchError(src, destVal.Type())
	}
	rv := reflect.ValueOf(src)
	if rv.IsValid() {
		if rv.Kind() == reflect.String {
			return assignFromString(destVal, rv.String())
		}
		if isByteSliceType(rv.Type()) {
			return assignFromString(destVal, string(rv.Bytes()))
		}
	}
	if s, ok := src.(fmt.Stringer); ok {
		return assignFromString(destVal, s.String())
	}
	return scanMismatchError(src, destVal.Type())
}

var durationType = reflect.TypeOf(time.Duration(0))

// assignFromString parses s into destVal. Only an actual nil source is SQL
// NULL (handled by the caller): an empty string or the string "null" is data
// here, so parsing it into a non-text destination is an error, not a zero
// value. Text destinations receive s exactly, untrimmed; numeric, bool, and
// time parsing ignores surrounding whitespace. Parse failures are errors.
func assignFromString(destVal reflect.Value, s string) error {
	trimmed := strings.TrimSpace(s)
	switch destVal.Kind() {
	case reflect.String:
		destVal.SetString(s)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i64, err := strconv.ParseInt(trimmed, 10, destVal.Type().Bits())
		if err != nil {
			if destVal.Type() == durationType {
				if d, derr := time.ParseDuration(trimmed); derr == nil {
					destVal.SetInt(int64(d))
					return nil
				}
			}
			return fmt.Errorf("squealx: cannot scan string %q into %s: %w", s, destVal.Type(), err)
		}
		destVal.SetInt(i64)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		u64, err := strconv.ParseUint(trimmed, 10, destVal.Type().Bits())
		if err != nil {
			return fmt.Errorf("squealx: cannot scan string %q into %s: %w", s, destVal.Type(), err)
		}
		destVal.SetUint(u64)
		return nil
	case reflect.Float32, reflect.Float64:
		f64, err := strconv.ParseFloat(trimmed, destVal.Type().Bits())
		if err != nil {
			return fmt.Errorf("squealx: cannot scan string %q into %s: %w", s, destVal.Type(), err)
		}
		destVal.SetFloat(f64)
		return nil
	case reflect.Complex64, reflect.Complex128:
		c, err := strconv.ParseComplex(trimmed, destVal.Type().Bits())
		if err != nil {
			return fmt.Errorf("squealx: cannot scan string %q into %s: %w", s, destVal.Type(), err)
		}
		destVal.SetComplex(c)
		return nil
	case reflect.Bool:
		if len(s) == 1 && s[0] <= 1 {
			// Raw BIT(1) byte delivered as a string.
			destVal.SetBool(s[0] == 1)
			return nil
		}
		b, err := strconv.ParseBool(trimmed)
		if err != nil {
			return fmt.Errorf("squealx: cannot scan string %q into bool: %w", s, err)
		}
		destVal.SetBool(b)
		return nil
	case reflect.Slice:
		if isByteSliceType(destVal.Type()) {
			destVal.SetBytes([]byte(s))
			return nil
		}
		if isRuneSliceType(destVal.Type()) {
			destVal.Set(reflect.ValueOf([]rune(s)).Convert(destVal.Type()))
			return nil
		}
	case reflect.Array:
		if destVal.Type().Elem().Kind() == reflect.Uint8 {
			if len(s) != destVal.Len() {
				return fmt.Errorf("squealx: cannot scan %d bytes into %s", len(s), destVal.Type())
			}
			reflect.Copy(destVal, reflect.ValueOf([]byte(s)))
			return nil
		}
	case reflect.Struct:
		if destVal.Type() == timeType {
			tm, err := parseFlexibleTime(trimmed)
			if err != nil {
				return fmt.Errorf("squealx: cannot scan string %q into time.Time: %w", s, err)
			}
			destVal.Set(reflect.ValueOf(tm))
			return nil
		}
	case reflect.Interface:
		if destVal.NumMethod() == 0 {
			destVal.Set(reflect.ValueOf(s))
			return nil
		}
	}
	return fmt.Errorf("squealx: cannot scan string into %s", destVal.Type())
}

func parseFlexibleTime(s string) (time.Time, error) {
	if parsed, err := date.Parse(s); err == nil {
		return parsed, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999 +0700 +0700 m=+0.000000001",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, s); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported time format: %s", s)
}

// tryJSONAssign JSON-decodes a text source into a struct/map/slice/array
// destination. Non-text sources are never formatted with %v to fake JSON.
func tryJSONAssign(destVal reflect.Value, src any) error {
	if !jsonScanApplicable(destVal) {
		return fmt.Errorf("squealx: cannot scan %T into %s as JSON", src, destVal.Type())
	}
	var data []byte
	switch v := src.(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		rv := reflect.ValueOf(src)
		switch {
		case rv.IsValid() && rv.Kind() == reflect.String:
			data = []byte(rv.String())
		case rv.IsValid() && isByteSliceType(rv.Type()):
			data = rv.Bytes()
		default:
			return fmt.Errorf("squealx: cannot scan %T into %s as JSON", src, destVal.Type())
		}
	}
	if len(data) == 0 {
		return fmt.Errorf("squealx: cannot scan empty value into %s as JSON", destVal.Type())
	}
	if !destVal.CanAddr() {
		return fmt.Errorf("squealx: destination %s is not addressable", destVal.Type())
	}
	if err := json.Unmarshal(data, destVal.Addr().Interface()); err != nil {
		return fmt.Errorf("squealx: cannot scan JSON into %s: %w", destVal.Type(), err)
	}
	return nil
}

// fieldsByTraversal fills a values interface with fields from the passed value based
// on the traversals in int.  If ptrs is true, return addresses instead of values.
// We write this instead of using FieldsByName to save allocations and map lookups
// when iterating over many rows.  Empty traversals will get an interface pointer.
// Because of the necessity of requesting ptrs or values, it's considered a bit too
// specialized for inclusion in reflectx itself.
func fieldsByTraversal(octx *reflectx.ObjectContext, v reflect.Value, traversals [][]int, values []any, ptrs bool) error {
	return fieldsByTraversalArena(octx, v, traversals, values, ptrs, nil)
}

// scanScratch holds the per-query scan state (scan arguments, object context
// and a nullSafe arena) so one-shot struct scans (Get, Select) allocate none
// of it. It is pooled and cleared on release so it never retains user data.
type scanScratch struct {
	octx   reflectx.ObjectContext
	values []any
	ns     []nullSafe
}

var scanScratchPool = sync.Pool{New: func() any { return new(scanScratch) }}

const maxPooledScanColumns = 256

func getScanScratch(n int) *scanScratch {
	s := scanScratchPool.Get().(*scanScratch)
	if cap(s.values) < n {
		s.values = make([]any, n)
	} else {
		s.values = s.values[:n]
	}
	if cap(s.ns) < n {
		s.ns = make([]nullSafe, 0, n)
	} else {
		s.ns = s.ns[:0]
	}
	return s
}

func (s *scanScratch) release() {
	clear(s.values)
	for i := range s.ns {
		s.ns[i].dest = nil
	}
	s.ns = s.ns[:0]
	s.octx.NewRow(reflect.Value{})
	if cap(s.values) <= maxPooledScanColumns {
		scanScratchPool.Put(s)
	}
}

// fieldsByTraversalArena is fieldsByTraversal with an optional arena for the
// nullSafe wrappers. The arena must have capacity for len(traversals) entries;
// wrappers are appended within capacity so their addresses stay stable.
func fieldsByTraversalArena(octx *reflectx.ObjectContext, v reflect.Value, traversals [][]int, values []any, ptrs bool, arena *[]nullSafe) error {
	v = reflect.Indirect(v)
	if v.Kind() != reflect.Struct {
		return errors.New("argument not a struct")
	}

	octx.NewRow(v)

	// values may be reused across rows with the same traversals and the same
	// octx: previously built wrappers are retargeted instead of reallocated,
	// and row-independent entries (unmapped columns, nested scanners that
	// follow octx) are kept as they are.
	for i, traversal := range traversals {
		if len(traversal) == 0 {
			if values[i] == nil {
				values[i] = new(any)
			}
			continue
		}
		if !ptrs {
			values[i] = octx.FieldForIndexes(traversal).Interface()
			continue
		}
		if len(traversal) > 1 && values[i] != nil {
			continue
		}
		f := octx.FieldForIndexes(traversal)
		dest := f.Addr().Interface()
		if len(traversal) == 1 && values[i] != nil {
			// The wrapper decision for this column was made on the first
			// row and is cached in the values slice itself: a *nullSafe
			// entry is retargeted, any other entry is a native destination
			// pointer to retarget. This keeps the per-row path free of the
			// nativeNullHandling type-cache lookup. Callers always pass a
			// zeroed or same-traversals values slice (scanScratch clears on
			// release), so a non-nil entry can only be our own previous row.
			if ns, ok := values[i].(*nullSafe); ok {
				ns.dest = dest
			} else {
				values[i] = dest
			}
			continue
		}
		// Types that handle NULL natively skip the wrapper entirely.
		if nativeNullHandling(f.Type()) {
			values[i] = dest
		} else if arena != nil && len(*arena) < cap(*arena) {
			*arena = append(*arena, nullSafe{dest: dest})
			values[i] = &(*arena)[len(*arena)-1]
		} else {
			values[i] = &nullSafe{dest: dest}
		}
	}
	return nil
}
