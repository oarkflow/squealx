package jsonbq

import (
	"context"
	"database/sql"
	"errors"

	sqlx "github.com/oarkflow/squealx"
)

// DeleteQuery builds DELETE statements
type DeleteQuery struct {
	db         *sqlx.DB
	tx         *sqlx.Tx
	columnName string
	encrypted  *encryptedModeConfig

	table      string
	conditions []Condition
	returning  []string
	allowAll   bool
}

// Where adds WHERE conditions
func (d *DeleteQuery) Where(conds ...Condition) *DeleteQuery {
	d.conditions = append(d.conditions, conds...)
	return d
}

// AllowAll explicitly permits deleting every row. Without a Where
// condition or AllowAll, BuildE/Exec fail with ErrWholeTableWrite.
func (d *DeleteQuery) AllowAll() *DeleteQuery {
	d.allowAll = true
	return d
}

// Returning adds a RETURNING clause of plain/qualified identifiers or *.
func (d *DeleteQuery) Returning(cols ...string) *DeleteQuery {
	d.returning = cols
	return d
}

// Build generates SQL and args, returning empty SQL on a build error;
// use BuildE to see it. Execution methods return the error directly.
func (d *DeleteQuery) Build() (string, []any) {
	sql, args, err := d.BuildE()
	if err != nil {
		return "", nil
	}
	return sql, args
}

// BuildE is Build with the build error returned. A delete with no Where
// condition requires AllowAll.
func (d *DeleteQuery) BuildE() (string, []any, error) {
	if countNonNilConditions(d.conditions) == 0 && !d.allowAll {
		return "", nil, ErrWholeTableWrite
	}
	q := &Query{}

	q.sql.WriteString("DELETE FROM ")
	q.writeTableRef(d.table)

	if countNonNilConditions(d.conditions) > 0 {
		q.sql.WriteString(" WHERE ")
		writeConditions(q, d.columnName, d.conditions)
	}

	q.writeReturning(d.returning)
	if q.err != nil {
		return "", nil, q.err
	}
	return q.String(), q.Args(), nil
}

// Exec executes the delete
func (d *DeleteQuery) Exec() (sql.Result, error) {
	return d.ExecContext(context.Background())
}

// ExecContext executes with context
func (d *DeleteQuery) ExecContext(ctx context.Context) (sql.Result, error) {
	if d.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.tx, d.table, d.columnName, d.encrypted); err != nil {
			return nil, err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.db, d.table, d.columnName, d.encrypted); err != nil {
			return nil, err
		}
	}

	sql, args, err := d.BuildE()
	if err != nil {
		return nil, err
	}
	if d.tx != nil {
		return d.tx.ExecContext(ctx, sql, args...)
	}
	if d.db == nil {
		return nil, errors.New("jsonbq: nil database")
	}
	return d.db.ExecContext(ctx, sql, args...)
}

// Get executes and scans RETURNING into dest
func (d *DeleteQuery) Get(dest any) error {
	return d.GetContext(context.Background(), dest)
}

// GetContext executes with context and scans
func (d *DeleteQuery) GetContext(ctx context.Context, dest any) error {
	if d.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.tx, d.table, d.columnName, d.encrypted); err != nil {
			return err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.db, d.table, d.columnName, d.encrypted); err != nil {
			return err
		}
	}

	sql, args, err := d.BuildE()
	if err != nil {
		return err
	}
	if d.tx != nil {
		return d.tx.GetContext(ctx, dest, sql, args...)
	}
	if d.db == nil {
		return errors.New("jsonbq: nil database")
	}
	return d.db.GetContext(ctx, dest, sql, args...)
}

// Select executes and scans RETURNING into dest slice
func (d *DeleteQuery) Select(dest any) error {
	return d.SelectContext(context.Background(), dest)
}

// SelectContext executes with context and scans into slice
func (d *DeleteQuery) SelectContext(ctx context.Context, dest any) error {
	if d.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.tx, d.table, d.columnName, d.encrypted); err != nil {
			return err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, d.db, d.table, d.columnName, d.encrypted); err != nil {
			return err
		}
	}

	sql, args, err := d.BuildE()
	if err != nil {
		return err
	}
	if d.tx != nil {
		return d.tx.SelectContext(ctx, dest, sql, args...)
	}
	if d.db == nil {
		return errors.New("jsonbq: nil database")
	}
	return d.db.SelectContext(ctx, dest, sql, args...)
}
