package jsonbq

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/oarkflow/squealx/json"
	"strings"

	sqlx "github.com/oarkflow/squealx"
)

// DB wraps sqlx.DB with JSONB-specific helpers
type DB struct {
	*sqlx.DB
	columnName string // default JSONB column name
	encrypted  *encryptedModeConfig
}

// Tx wraps sqlx.Tx with JSONB-specific helpers
type Tx struct {
	*sqlx.Tx
	columnName string
	encrypted  *encryptedModeConfig
}

// NewDB creates a new DB wrapper. columnName must be a plain or
// table-qualified identifier ("data", "p.data"); anything else fails at
// query build/execution time with ErrInvalidIdentifier.
func NewDB(db *sqlx.DB, columnName string) *DB {
	if columnName == "" {
		columnName = "data" // default column name
	}
	return &DB{
		DB:         db,
		columnName: columnName,
	}
}

// MustOpen creates a PostgreSQL connection or panics. Register a PostgreSQL
// database/sql driver (for example, import squealx/drivers/postgres) before
// calling this helper.
func MustOpen(dataSourceName, columnName, id string) *DB {
	db, err := sqlx.Connect("pgx", dataSourceName, id)
	if err != nil {
		panic(err)
	}
	return NewDB(db, columnName)
}

// Open creates a PostgreSQL connection. Register a PostgreSQL database/sql
// driver (for example, import squealx/drivers/postgres) before calling it.
func Open(dataSourceName, columnName, id string) (*DB, error) {
	db, err := sqlx.Connect("pgx", dataSourceName, id)
	if err != nil {
		return nil, err
	}
	return NewDB(db, columnName), nil
}

// BeginTxx starts a transaction with context
func (db *DB) BeginTxx(ctx context.Context, opts *sql.TxOptions) (*Tx, error) {
	tx, err := db.DB.BeginTxx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &Tx{Tx: tx, columnName: db.columnName, encrypted: db.encrypted}, nil
}

// Query creates a new query builder
func (db *DB) Query() *SelectQuery {
	return &SelectQuery{
		db:         db.DB,
		columnName: db.columnName,
		encrypted:  db.encrypted,
	}
}

// Insert creates a new insert builder
func (db *DB) Insert(table string) *InsertQuery {
	return &InsertQuery{
		db:         db.DB,
		table:      table,
		columnName: db.columnName,
		encrypted:  db.encrypted,
	}
}

// Update creates a new update builder
func (db *DB) Update(table string) *UpdateQuery {
	return &UpdateQuery{
		db:         db.DB,
		table:      table,
		columnName: db.columnName,
		encrypted:  db.encrypted,
	}
}

// Delete creates a new delete builder
func (db *DB) Delete(table string) *DeleteQuery {
	return &DeleteQuery{
		db:         db.DB,
		table:      table,
		columnName: db.columnName,
		encrypted:  db.encrypted,
	}
}

// ParseSQLTemplate parses SQL template placeholders into SQL + bind args.
func (db *DB) ParseSQLTemplate(query string, vars map[string]any) (string, []any, error) {
	return ParseSQLTemplate(query, vars)
}

// ParseNormalSQL parses normal SQL (JSON helpers + :named params) into SQL + bind args.
func (db *DB) ParseNormalSQL(query string, vars map[string]any) (string, []any, error) {
	opts := SQLParseOptions{JSONColumns: []string{db.columnName}}
	if db.encrypted != nil {
		opts.EncryptedHMACKey = db.encrypted.HMACKey
		opts.EncryptedSearchPaths = searchableEncryptedPaths(db.encrypted)
	}
	return ParseNormalSQLWithOptions(query, vars, opts)
}

// RawExecTemplate executes templated SQL after parsing placeholders.
func (db *DB) RawExecTemplate(query string, vars map[string]any) (sql.Result, error) {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return nil, err
	}
	return db.Exec(sqlText, args...)
}

// RawGetTemplate executes templated SQL and scans one row into dest.
func (db *DB) RawGetTemplate(dest any, query string, vars map[string]any) error {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return err
	}
	return db.Get(dest, sqlText, args...)
}

// RawSelectTemplate executes templated SQL and scans rows into dest.
func (db *DB) RawSelectTemplate(dest any, query string, vars map[string]any) error {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return err
	}
	return db.Select(dest, sqlText, args...)
}

// Transaction methods
func (tx *Tx) Query() *SelectQuery {
	return &SelectQuery{
		tx:         tx.Tx,
		columnName: tx.columnName,
		encrypted:  tx.encrypted,
	}
}

func (tx *Tx) Insert(table string) *InsertQuery {
	return &InsertQuery{
		tx:         tx.Tx,
		table:      table,
		columnName: tx.columnName,
		encrypted:  tx.encrypted,
	}
}

func (tx *Tx) Update(table string) *UpdateQuery {
	return &UpdateQuery{
		tx:         tx.Tx,
		table:      table,
		columnName: tx.columnName,
		encrypted:  tx.encrypted,
	}
}

func (tx *Tx) Delete(table string) *DeleteQuery {
	return &DeleteQuery{
		tx:         tx.Tx,
		table:      table,
		columnName: tx.columnName,
		encrypted:  tx.encrypted,
	}
}

// ParseSQLTemplate parses SQL template placeholders into SQL + bind args.
func (tx *Tx) ParseSQLTemplate(query string, vars map[string]any) (string, []any, error) {
	return ParseSQLTemplate(query, vars)
}

// ParseNormalSQL parses normal SQL (JSON helpers + :named params) into SQL + bind args.
func (tx *Tx) ParseNormalSQL(query string, vars map[string]any) (string, []any, error) {
	opts := SQLParseOptions{JSONColumns: []string{tx.columnName}}
	if tx.encrypted != nil {
		opts.EncryptedHMACKey = tx.encrypted.HMACKey
		opts.EncryptedSearchPaths = searchableEncryptedPaths(tx.encrypted)
	}
	return ParseNormalSQLWithOptions(query, vars, opts)
}

// RawExecTemplate executes templated SQL in transaction.
func (tx *Tx) RawExecTemplate(query string, vars map[string]any) (sql.Result, error) {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return nil, err
	}
	return tx.Exec(sqlText, args...)
}

// RawGetTemplate executes templated SQL in transaction and scans one row into dest.
func (tx *Tx) RawGetTemplate(dest any, query string, vars map[string]any) error {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return err
	}
	return tx.Get(dest, sqlText, args...)
}

// RawSelectTemplate executes templated SQL in transaction and scans rows into dest.
func (tx *Tx) RawSelectTemplate(dest any, query string, vars map[string]any) error {
	sqlText, args, err := ParseSQLTemplate(query, vars)
	if err != nil {
		return err
	}
	return tx.Select(dest, sqlText, args...)
}

// Query represents a SQL query with args. Build errors (invalid
// identifiers, unmarshalable values) are recorded on the query and
// surfaced by BuildE and every execution method; Build returns empty SQL
// when one occurred instead of emitting unsafe or invalid SQL.
type Query struct {
	sql  strings.Builder
	args []any
	err  error
}

// Err returns the first build error recorded on the query, if any.
func (q *Query) Err() error { return q.err }

func (q *Query) fail(err error) {
	if q.err == nil && err != nil {
		q.err = err
	}
}

func (q *Query) String() string {
	return q.sql.String()
}

func (q *Query) Args() []any {
	return q.args
}

// addArg adds an argument and returns the placeholder
func (q *Query) addArg(val any) string {
	q.args = append(q.args, val)
	return fmt.Sprintf("$%d", len(q.args))
}

// writeColumn writes the JSONB column name after validating it as a
// (possibly table-qualified) identifier, e.g. "data" or "p.data".
func (q *Query) writeColumn(columnName string) {
	q.writeValidated("jsonb column", columnName,
		validQualifiedIdent(strings.TrimSpace(columnName), 2, false))
}

func (q *Query) writeStringLiteral(value string) {
	q.sql.WriteString("'")
	q.sql.WriteString(strings.ReplaceAll(value, "'", "''"))
	q.sql.WriteString("'")
}

func (q *Query) writeTextArrayLiteral(values []string) {
	q.sql.WriteString("ARRAY[")
	for i, value := range values {
		if i > 0 {
			q.sql.WriteString(", ")
		}
		q.writeStringLiteral(value)
	}
	q.sql.WriteString("]::text[]")
}

// Condition is anything that can be used in WHERE clause
type Condition interface {
	Build(*Query, string) // columnName passed for context
}

// Expr represents a JSONB expression
type Expr struct {
	build func(*Query, string)
}

func (e Expr) Build(q *Query, columnName string) {
	if e.build == nil {
		q.sql.WriteString("NULL")
		return
	}
	e.build(q, columnName)
}

// Common helper to marshal JSON values
func marshalJSON(val any) (any, error) {
	// If already a string or basic type, pass through
	switch val.(type) {
	case string, int, int64, float64, bool, nil:
		return val, nil
	}

	// Marshal complex types to JSON
	b, err := json.Marshal(val)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}
