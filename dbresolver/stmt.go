package dbresolver

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/oarkflow/squealx"
)

// ErrSelectedStmtNotFound is returned when no prepared statement exists for
// the database a statement operation would route to (for example a database
// registered after Prepare, or a write under the ReadOnly policy surfaces
// ErrReadOnly instead).
var ErrSelectedStmtNotFound = errors.New("dbresolver: selected stmt not found")

var errSelectedStmtNotFound = ErrSelectedStmtNotFound

// Stmt is a wrapper around sqlx.Stmt, prepared on every master and read
// database. Reads fail over replica to replica to primary on connection
// errors (never to a write-only primary); writes go to the single primary
// unless multi-master was opted in. QueryRow variants never return nil.
type Stmt interface {
	Close() error
	Exec(args ...any) (sql.Result, error)
	ExecContext(ctx context.Context, args ...any) (sql.Result, error)
	Get(dest any, args ...any) error
	GetContext(ctx context.Context, dest any, args ...any) error
	MustExec(args ...any) sql.Result
	MustExecContext(ctx context.Context, args ...any) sql.Result
	Query(args ...any) (squealx.SQLRows, error)
	QueryContext(ctx context.Context, args ...any) (squealx.SQLRows, error)
	QueryRow(args ...any) squealx.SQLRow
	QueryRowContext(ctx context.Context, args ...any) squealx.SQLRow
	QueryRowx(args ...any) *squealx.Row
	QueryRowxContext(ctx context.Context, args ...any) *squealx.Row
	Queryx(args ...any) (*squealx.Rows, error)
	QueryxContext(ctx context.Context, args ...any) (*squealx.Rows, error)
	Select(dest any, args ...any) error
	SelectContext(ctx context.Context, dest any, args ...any) error
	Unsafe() *squealx.Stmt
}

type stmt struct {
	masters      []string
	readReplicas []string
	masterStmts  map[*squealx.DB]*squealx.Stmt
	replicaStmts map[*squealx.DB]*squealx.Stmt
	db           *dbResolver
	closeOnce    sync.Once
	closeErr     error
}

var _ Stmt = (*stmt)(nil)

// Close closes every underlying statement exactly once (a database that is
// both master and read shares one statement). It is idempotent.
func (s *stmt) Close() error {
	s.closeOnce.Do(func() {
		seen := make(map[*squealx.Stmt]struct{})
		var errs []error
		for _, group := range []map[*squealx.DB]*squealx.Stmt{s.masterStmts, s.replicaStmts} {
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

func (s *stmt) readStmt(db *squealx.DB) (*squealx.Stmt, bool) {
	if underlying, ok := s.replicaStmts[db]; ok {
		return underlying, true
	}
	underlying, ok := s.masterStmts[db]
	return underlying, ok
}

func (s *stmt) hasReadStmt(db *squealx.DB) bool {
	_, ok := s.readStmt(db)
	return ok
}

func (s *stmt) hasMasterStmt(db *squealx.DB) bool {
	_, ok := s.masterStmts[db]
	return ok
}

func readStmtOp[T any](s *stmt, ctx context.Context, op func(*squealx.Stmt) (T, error)) (T, error) {
	var zero T
	value, err := executeRead(s.db, ctx, s.hasReadStmt, func(db *squealx.DB) (T, error) {
		underlying, ok := s.readStmt(db)
		if !ok {
			return zero, ErrSelectedStmtNotFound
		}
		return op(underlying)
	})
	if err != nil {
		return zero, err
	}
	return value, nil
}

func writeStmtOp[T any](s *stmt, ctx context.Context, op func(*squealx.Stmt) (T, error)) (T, error) {
	var zero T
	value, err := executeWrite(s.db, ctx, s.hasMasterStmt, func(db *squealx.DB) (T, error) {
		underlying, ok := s.masterStmts[db]
		if !ok {
			return zero, ErrSelectedStmtNotFound
		}
		return op(underlying)
	})
	if err != nil {
		// executeWrite reports ErrNoPrimaryDB when the primary has no
		// statement (filtered out); surface the precise sentinel.
		if errors.Is(err, ErrNoPrimaryDB) && s.db.policy != ReadOnly {
			return zero, ErrSelectedStmtNotFound
		}
		return zero, err
	}
	return value, nil
}

// Exec executes on the primary's statement.
func (s *stmt) Exec(args ...any) (sql.Result, error) {
	return writeStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (sql.Result, error) {
		return underlying.Exec(args...)
	})
}

// ExecContext executes on the primary's statement.
func (s *stmt) ExecContext(ctx context.Context, args ...any) (sql.Result, error) {
	return writeStmtOp(s, ctx, func(underlying *squealx.Stmt) (sql.Result, error) {
		return underlying.ExecContext(ctx, args...)
	})
}

// Get scans one row from a readable statement, with failover.
func (s *stmt) Get(dest any, args ...any) error {
	_, err := readStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (struct{}, error) {
		return struct{}{}, underlying.Get(dest, args...)
	})
	return err
}

// GetContext scans one row from a readable statement, with failover.
func (s *stmt) GetContext(ctx context.Context, dest any, args ...any) error {
	_, err := readStmtOp(s, ctx, func(underlying *squealx.Stmt) (struct{}, error) {
		return struct{}{}, underlying.GetContext(ctx, dest, args...)
	})
	return err
}

// MustExec executes on the primary's statement or panics.
func (s *stmt) MustExec(args ...any) sql.Result {
	result, err := s.Exec(args...)
	if err != nil {
		panic(err)
	}
	return result
}

// MustExecContext executes on the primary's statement or panics.
func (s *stmt) MustExecContext(ctx context.Context, args ...any) sql.Result {
	result, err := s.ExecContext(ctx, args...)
	if err != nil {
		panic(err)
	}
	return result
}

// Query executes on a readable statement, with failover.
func (s *stmt) Query(args ...any) (squealx.SQLRows, error) {
	return readStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (squealx.SQLRows, error) {
		return underlying.Query(args...)
	})
}

// QueryContext executes on a readable statement, with failover.
func (s *stmt) QueryContext(ctx context.Context, args ...any) (squealx.SQLRows, error) {
	return readStmtOp(s, ctx, func(underlying *squealx.Stmt) (squealx.SQLRows, error) {
		return underlying.QueryContext(ctx, args...)
	})
}

// QueryRow returns a row from a readable statement; never nil.
func (s *stmt) QueryRow(args ...any) squealx.SQLRow {
	return s.QueryRowx(args...)
}

// QueryRowContext returns a row from a readable statement; never nil.
func (s *stmt) QueryRowContext(ctx context.Context, args ...any) squealx.SQLRow {
	return s.QueryRowxContext(ctx, args...)
}

// QueryRowx returns a row from a readable statement, failing over on
// connection errors; never nil.
func (s *stmt) QueryRowx(args ...any) *squealx.Row {
	row, err := readStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (*squealx.Row, error) {
		row := underlying.QueryRowx(args...)
		if row == nil {
			return nil, ErrSelectedStmtNotFound
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// QueryRowxContext is QueryRowx with a context; never nil.
func (s *stmt) QueryRowxContext(ctx context.Context, args ...any) *squealx.Row {
	row, err := readStmtOp(s, ctx, func(underlying *squealx.Stmt) (*squealx.Row, error) {
		row := underlying.QueryRowxContext(ctx, args...)
		if row == nil {
			return nil, ErrSelectedStmtNotFound
		}
		return row, row.Err()
	})
	if err != nil || row == nil {
		return squealx.NewErrorRow(err)
	}
	return row
}

// Queryx executes on a readable statement, with failover.
func (s *stmt) Queryx(args ...any) (*squealx.Rows, error) {
	return readStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (*squealx.Rows, error) {
		return underlying.Queryx(args...)
	})
}

// QueryxContext executes on a readable statement, with failover.
func (s *stmt) QueryxContext(ctx context.Context, args ...any) (*squealx.Rows, error) {
	return readStmtOp(s, ctx, func(underlying *squealx.Stmt) (*squealx.Rows, error) {
		return underlying.QueryxContext(ctx, args...)
	})
}

// Select scans all rows from a readable statement, with failover.
func (s *stmt) Select(dest any, args ...any) error {
	attempts := 0
	_, err := readStmtOp(s, context.Background(), func(underlying *squealx.Stmt) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, underlying.Select(dest, args...)
	})
	return err
}

// SelectContext scans all rows from a readable statement, with failover.
func (s *stmt) SelectContext(ctx context.Context, dest any, args ...any) error {
	attempts := 0
	_, err := readStmtOp(s, ctx, func(underlying *squealx.Stmt) (struct{}, error) {
		attempts++
		if attempts > 1 {
			resetSliceDest(dest)
		}
		return struct{}{}, underlying.SelectContext(ctx, dest, args...)
	})
	return err
}

// Unsafe returns the primary's underlying statement, or nil when the
// primary has none.
func (s *stmt) Unsafe() *squealx.Stmt {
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
