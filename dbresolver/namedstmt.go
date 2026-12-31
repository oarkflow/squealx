package dbresolver

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/oarkflow/squealx"
)

// ErrSelectedNamedStmtNotFound is returned when no prepared named statement
// exists for the database a statement operation would route to.
var ErrSelectedNamedStmtNotFound = errors.New("dbresolver: selected named stmt not found")

var errSelectedNamedStmtNotFound = ErrSelectedNamedStmtNotFound

// NamedStmt is a wrapper around sqlx.NamedStmt, prepared on every master
// and read database, with the same failover and routing semantics as Stmt.
// QueryRow variants never return nil.
type NamedStmt interface {
	Close() error
	Exec(arg any) (sql.Result, error)
	ExecContext(ctx context.Context, arg any) (sql.Result, error)
	Get(dest any, arg any) error
	GetContext(ctx context.Context, dest any, arg any) error
	MustExec(arg any) sql.Result
	MustExecContext(ctx context.Context, arg any) sql.Result
	Query(arg any) (squealx.SQLRow, error)
	QueryContext(ctx context.Context, arg any) (squealx.SQLRow, error)
	QueryRow(arg any) *squealx.Row
	QueryRowContext(ctx context.Context, arg any) *squealx.Row
	QueryRowx(arg any) *squealx.Row
	QueryRowxContext(ctx context.Context, arg any) *squealx.Row
	Queryx(arg any) (*squealx.Rows, error)
	QueryxContext(ctx context.Context, arg any) (*squealx.Rows, error)
	Select(dest any, arg any) error
	SelectContext(ctx context.Context, dest any, arg any) error
	Unsafe() *squealx.NamedStmt
}

type namedStmt struct {
	masters      []string
	readReplicas []string
	masterStmts  map[*squealx.DB]*squealx.NamedStmt
	replicaStmts map[*squealx.DB]*squealx.NamedStmt
	db           *dbResolver
	closeOnce    sync.Once
	closeErr     error
}

var _ NamedStmt = (*namedStmt)(nil)

// Close closes every underlying named statement exactly once. Idempotent.
func (s *namedStmt) Close() error {
	s.closeOnce.Do(func() {
		seen := make(map[*squealx.NamedStmt]struct{})
		var errs []error
		for _, group := range []map[*squealx.DB]*squealx.NamedStmt{s.masterStmts, s.replicaStmts} {
			for _, underlying := range group {
				if _, dup := seen[underlying]; dup {
					continue
				}
				seen[underlying] = struct{}{}
				if err := underlying.Close(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

func (s *namedStmt) readStmt(db *squealx.DB) (*squealx.NamedStmt, bool) {
	if underlying, ok := s.replicaStmts[db]; ok {
		return underlying, true
	}
	underlying, ok := s.masterStmts[db]
	return underlying, ok
}

func (s *namedStmt) hasReadStmt(db *squealx.DB) bool {
	_, ok := s.readStmt(db)
	return ok
}

func (s *namedStmt) hasMasterStmt(db *squealx.DB) bool {
	_, ok := s.masterStmts[db]
	return ok
}

func readNamedStmtOp[T any](s *namedStmt, ctx context.Context, op func(*squealx.NamedStmt) (T, error)) (T, error) {
	var zero T
	value, err := executeRead(s.db, ctx, s.hasReadStmt, func(db *squealx.DB) (T, error) {
		underlying, ok := s.readStmt(db)
		if !ok {
			return zero, ErrSelectedNamedStmtNotFound
		}
		return op(underlying)
	})
	if err != nil {
		return zero, err
	}
	return value, nil
}

func writeNamedStmtOp[T any](s *namedStmt, ctx context.Context, op func(*squealx.NamedStmt) (T, error)) (T, error) {
	var zero T
	value, err := executeWrite(s.db, ctx, s.hasMasterStmt, func(db *squealx.DB) (T, error) {
		underlying, ok := s.masterStmts[db]
		if !ok {
			return zero, ErrSelectedNamedStmtNotFound
		}
		return op(underlying)
	})
	if err != nil {
		if errors.Is(err, ErrNoPrimaryDB) && s.db.policy != ReadOnly {
			return zero, ErrSelectedNamedStmtNotFound
		}
		return zero, err
	}
	return value, nil
}

// Exec executes on the primary's named statement.
func (s *namedStmt) Exec(arg any) (sql.Result, error) {
	return writeNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (sql.Result, error) {
		return underlying.Exec(arg)
	})
}

// ExecContext executes on the primary's named statement.
func (s *namedStmt) ExecContext(ctx context.Context, arg any) (sql.Result, error) {
	return writeNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (sql.Result, error) {
		return underlying.ExecContext(ctx, arg)
	})
}

// Get scans one row from a readable named statement, with failover.
func (s *namedStmt) Get(dest any, arg any) error {
	_, err := readNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (struct{}, error) {
		return struct{}{}, underlying.Get(dest, arg)
	})
	return err
}

// GetContext scans one row from a readable named statement, with failover.
func (s *namedStmt) GetContext(ctx context.Context, dest any, arg any) error {
	_, err := readNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (struct{}, error) {
		return struct{}{}, underlying.GetContext(ctx, dest, arg)
	})
	return err
}

// MustExec executes on the primary's named statement or panics.
func (s *namedStmt) MustExec(arg any) sql.Result {
	result, err := s.Exec(arg)
	if err != nil {
		panic(err)
	}
	return result
}

// MustExecContext executes on the primary's named statement or panics.
func (s *namedStmt) MustExecContext(ctx context.Context, arg any) sql.Result {
	result, err := s.ExecContext(ctx, arg)
	if err != nil {
		panic(err)
	}
	return result
}

// Query executes on a readable named statement, with failover.
func (s *namedStmt) Query(arg any) (squealx.SQLRow, error) {
	return readNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (squealx.SQLRow, error) {
		return underlying.Query(arg)
	})
}

// QueryContext executes on a readable named statement, with failover.
func (s *namedStmt) QueryContext(ctx context.Context, arg any) (squealx.SQLRow, error) {
	return readNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (squealx.SQLRow, error) {
		return underlying.QueryContext(ctx, arg)
	})
}

// QueryRow returns a row from a readable named statement; never nil.
func (s *namedStmt) QueryRow(arg any) *squealx.Row {
	return s.QueryRowx(arg)
}

// QueryRowContext returns a row from a readable named statement; never nil.
func (s *namedStmt) QueryRowContext(ctx context.Context, arg any) *squealx.Row {
	return s.QueryRowxContext(ctx, arg)
}

// QueryRowx returns a row from a readable named statement, failing over on
// connection errors; never nil.
func (s *namedStmt) QueryRowx(arg any) *squealx.Row {
	row, err := readNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (*squealx.Row, error) {
		row := underlying.QueryRowx(arg)
		if row == nil {
			return nil, ErrSelectedNamedStmtNotFound
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// QueryRowxContext is QueryRowx with a context; never nil.
func (s *namedStmt) QueryRowxContext(ctx context.Context, arg any) *squealx.Row {
	row, err := readNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (*squealx.Row, error) {
		row := underlying.QueryRowxContext(ctx, arg)
		if row == nil {
			return nil, ErrSelectedNamedStmtNotFound
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// Queryx executes on a readable named statement, with failover.
func (s *namedStmt) Queryx(arg any) (*squealx.Rows, error) {
	return readNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (*squealx.Rows, error) {
		return underlying.Queryx(arg)
	})
}

// QueryxContext executes on a readable named statement, with failover.
func (s *namedStmt) QueryxContext(ctx context.Context, arg any) (*squealx.Rows, error) {
	return readNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (*squealx.Rows, error) {
		return underlying.QueryxContext(ctx, arg)
	})
}

// Select scans all rows from a readable named statement, with failover.
func (s *namedStmt) Select(dest any, arg any) error {
	attempts := 0
	_, err := readNamedStmtOp(s, context.Background(), func(underlying *squealx.NamedStmt) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, underlying.Select(dest, arg)
	})
	return err
}

// SelectContext scans all rows from a readable named statement, with failover.
func (s *namedStmt) SelectContext(ctx context.Context, dest any, arg any) error {
	attempts := 0
	_, err := readNamedStmtOp(s, ctx, func(underlying *squealx.NamedStmt) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, underlying.SelectContext(ctx, dest, arg)
	})
	return err
}

// Unsafe returns the primary's underlying named statement, or nil.
func (s *namedStmt) Unsafe() *squealx.NamedStmt {
	db := s.db.firstMaster()
	if db == nil {
		return nil
	}
	underlying, ok := s.masterStmts[db]
	if !ok {
		return nil
	}
	return underlying.Unsafe()
}
