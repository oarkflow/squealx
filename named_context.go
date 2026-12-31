package squealx

import (
	"context"
	"database/sql"
)

// A union interface of contextPreparer and binder, required to be able to
// prepare named statements with context (as the bindtype must be determined).
type namedPreparerContext interface {
	PreparerContext
	binder
}

func prepareNamedContext(ctx context.Context, p namedPreparerContext, query string) (*NamedStmt, error) {
	query, err := SanitizeQuery(query)
	if err != nil {
		return nil, err
	}
	bindType := BindType(p.DriverName())
	q, args, err := compileNamedQueryCached(query, bindType)
	if err != nil {
		return nil, err
	}
	stmt, err := PreparexContext(ctx, p, q)
	if err != nil {
		return nil, err
	}
	return &NamedStmt{
		QueryString: q,
		Params:      append([]string(nil), args...),
		Stmt:        stmt,
	}, nil
}

// ExecContext executes a named statement using the struct passed.
func (n *NamedStmt) ExecContext(ctx context.Context, arg any) (sql.Result, error) {
	args, err := n.bind(arg)
	if err != nil {
		return nil, err
	}
	return n.Stmt.ExecContext(ctx, args...)
}

// QueryContext executes a named statement using the struct argument.
func (n *NamedStmt) QueryContext(ctx context.Context, arg any) (SQLRows, error) {
	args, err := n.bind(arg)
	if err != nil {
		return nil, err
	}
	return n.Stmt.QueryContext(ctx, args...)
}

// QueryRowContext executes a named statement against the database.
func (n *NamedStmt) QueryRowContext(ctx context.Context, arg any) *Row {
	args, err := n.bind(arg)
	if err != nil {
		return &Row{err: err}
	}
	return n.Stmt.QueryRowxContext(ctx, args...)
}

// MustExecContext execs a NamedStmt, panicing on error.
func (n *NamedStmt) MustExecContext(ctx context.Context, arg any) sql.Result {
	res, err := n.ExecContext(ctx, arg)
	if err != nil {
		panic(err)
	}
	return res
}

// QueryxContext using this NamedStmt.
func (n *NamedStmt) QueryxContext(ctx context.Context, arg any) (*Rows, error) {
	r, err := n.QueryContext(ctx, arg)
	if err != nil {
		return nil, err
	}
	return wrapRows(r, err, n.Stmt.Mapper, isUnsafe(n))
}

// QueryRowxContext this NamedStmt.
func (n *NamedStmt) QueryRowxContext(ctx context.Context, arg any) *Row {
	return n.QueryRowContext(ctx, arg)
}

// SelectContext using this NamedStmt.
func (n *NamedStmt) SelectContext(ctx context.Context, dest any, arg any) error {
	rows, err := n.QueryxContext(ctx, arg)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanAllAndCloseContext(ctx, rows, dest, false)
}

// GetContext using this NamedStmt.
func (n *NamedStmt) GetContext(ctx context.Context, dest any, arg any) error {
	r := n.QueryRowxContext(ctx, arg)
	return r.scanAny(dest, false)
}

// NamedQueryContext binds a named query and then runs Query on the result
// using the provided ExtContext. It behaves exactly like NamedQuery
// (sanitize, IN expansion, hook contract for *DB/*Tx) with a context.
func NamedQueryContext(ctx context.Context, e ExtContext, query string, arg any) (*Rows, error) {
	switch v := e.(type) {
	case *DB:
		return v.NamedQueryContext(ctx, query, arg)
	case *Tx:
		return v.NamedQueryContext(ctx, query, arg)
	}
	query, err := SanitizeQuery(query, arg)
	if err != nil {
		return nil, err
	}
	q, args, err := bindNamedQuery(BindType(e.DriverName()), query, arg, mapperFor(e))
	if err != nil {
		return nil, err
	}
	return e.QueryxContext(ctx, q, args...)
}

// NamedExecContext is NamedExec with a context.
func NamedExecContext(ctx context.Context, e ExtContext, query string, arg any) (sql.Result, error) {
	switch v := e.(type) {
	case *DB:
		return v.NamedExecContext(ctx, query, arg)
	case *Tx:
		return v.NamedExecContext(ctx, query, arg)
	}
	query, err := SanitizeQuery(query, arg)
	if err != nil {
		return nil, err
	}
	q, args, err := bindNamedQuery(BindType(e.DriverName()), query, arg, mapperFor(e))
	if err != nil {
		return nil, err
	}
	return e.ExecContext(ctx, q, args...)
}

// NamedInContext expands slice values in the named argument, with a context.
func NamedInContext(ctx context.Context, e ExtContext, query string, arg any) (*Rows, error) {
	return NamedQueryContext(ctx, e, query, arg)
}
