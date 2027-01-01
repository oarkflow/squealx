package jsonbq

import (
	"context"
	"database/sql"
	"errors"
	"github.com/oarkflow/squealx/json"
	"strings"

	sqlx "github.com/oarkflow/squealx"
)

// UpdateQuery builds UPDATE statements
type UpdateQuery struct {
	db         *sqlx.DB
	tx         *sqlx.Tx
	columnName string
	encrypted  *encryptedModeConfig

	table      string
	sets       []*SetExpr
	conditions []Condition
	returning  []string
	allowAll   bool
}

// SetExpr represents a jsonb_set operation
type SetExpr struct {
	path []string
	val  any
}

// Set creates a new SetExpr for a path
func Set(path ...string) *SetExpr {
	return &SetExpr{path: path}
}

// To sets the value for this path
func (s *SetExpr) To(val any) *SetExpr {
	s.val = val
	return s
}

// Set adds jsonb_set operations
func (u *UpdateQuery) Set(exprs ...*SetExpr) *UpdateQuery {
	u.sets = append(u.sets, exprs...)
	return u
}

// SetData replaces entire JSONB column with new data
func (u *UpdateQuery) SetData(data any) *UpdateQuery {
	// Special marker for full replacement
	u.sets = append(u.sets, &SetExpr{path: nil, val: data})
	return u
}

// Where adds WHERE conditions
func (u *UpdateQuery) Where(conds ...Condition) *UpdateQuery {
	u.conditions = append(u.conditions, conds...)
	return u
}

// AllowAll explicitly permits updating every row. Without a Where
// condition or AllowAll, Build/Exec fail with ErrWholeTableWrite.
func (u *UpdateQuery) AllowAll() *UpdateQuery {
	u.allowAll = true
	return u
}

// Returning adds a RETURNING clause of plain/qualified identifiers or *.
func (u *UpdateQuery) Returning(cols ...string) *UpdateQuery {
	u.returning = cols
	return u
}

// Build generates SQL and args. No Set/SetData, or no Where without
// AllowAll, is an error rather than an empty or whole-table statement.
func (u *UpdateQuery) Build() (string, []any, error) {
	if len(u.sets) == 0 {
		return "", nil, errors.New("jsonbq: update requires at least one Set or SetData")
	}
	if countNonNilConditions(u.conditions) == 0 && !u.allowAll {
		return "", nil, ErrWholeTableWrite
	}
	q := &Query{}

	q.sql.WriteString("UPDATE ")
	q.writeTableRef(u.table)
	q.sql.WriteString(" SET ")

	var dataExpr string

	// Check if this is a full data replacement
	if len(u.sets) == 1 && u.sets[0].path == nil {
		payload := u.sets[0].val
		if u.encrypted != nil {
			var err error
			payload, err = u.encrypted.transformDataForFieldEncryption(payload)
			if err != nil {
				return "", nil, err
			}
		}
		jsonData, err := json.Marshal(payload)
		if err != nil {
			return "", nil, err
		}
		dataExpr = q.addArg(string(jsonData)) + "::jsonb"
	} else {
		// Build nested jsonb_set calls into a single valid expression.
		if !validQualifiedIdent(strings.TrimSpace(u.columnName), 2, false) {
			return "", nil, invalidIdent("jsonb column", u.columnName)
		}
		expr := strings.TrimSpace(u.columnName)
		for _, s := range u.sets {
			valToStore := s.val
			searchable, encryptedField := false, false
			if u.encrypted != nil {
				searchable, encryptedField = u.encrypted.fieldSpecForPath(s.path)
			}
			if encryptedField {
				encryptedValue, indexValue, err := u.encrypted.encryptFieldValue(s.val)
				if err != nil {
					return "", nil, err
				}
				valToStore = encryptedValue
				if searchable {
					// Ensure _secure_idx object exists so nested key write is reliable.
					expr = "jsonb_set(" + expr + ", ARRAY['_secure_idx']::text[], COALESCE(" + expr + "->'_secure_idx', '{}'::jsonb), true)"
					idxJSON, err := json.Marshal(indexValue)
					if err != nil {
						return "", nil, err
					}
					idxPathQ := &Query{}
					idxPathQ.writeTextArrayLiteral([]string{"_secure_idx", strings.ReplaceAll(strings.Join(s.path, "."), ".", "_")})
					expr = "jsonb_set(" + expr + ", " + idxPathQ.String() + ", " + q.addArg(string(idxJSON)) + "::jsonb, true)"
				}
			}

			jsonVal, err := json.Marshal(valToStore)
			if err != nil {
				return "", nil, err
			}
			pathQ := &Query{}
			pathQ.writeTextArrayLiteral(s.path)
			expr = "jsonb_set(" + expr + ", " + pathQ.String() + ", " + q.addArg(string(jsonVal)) + "::jsonb, true)"
		}

		dataExpr = expr
	}

	q.writeColumn(u.columnName)
	q.sql.WriteString(" = ")
	q.sql.WriteString(dataExpr)
	if u.encrypted != nil {
		q.sql.WriteString(", ")
		q.sql.WriteString(encryptionSetClause(q, dataExpr, u.encrypted))
	}

	if countNonNilConditions(u.conditions) > 0 {
		q.sql.WriteString(" WHERE ")
		writeConditions(q, u.columnName, u.conditions)
	}

	q.writeReturning(u.returning)
	if q.err != nil {
		return "", nil, q.err
	}
	return q.String(), q.Args(), nil
}

// Exec executes the update
func (u *UpdateQuery) Exec() (sql.Result, error) {
	return u.ExecContext(context.Background())
}

// ExecContext executes with context
func (u *UpdateQuery) ExecContext(ctx context.Context) (sql.Result, error) {
	if u.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.tx, u.table, u.columnName, u.encrypted); err != nil {
			return nil, err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.db, u.table, u.columnName, u.encrypted); err != nil {
			return nil, err
		}
	}

	sql, args, err := u.Build()
	if err != nil {
		return nil, err
	}
	if u.tx != nil {
		return u.tx.ExecContext(ctx, sql, args...)
	}
	if u.db == nil {
		return nil, errors.New("jsonbq: nil database")
	}
	return u.db.ExecContext(ctx, sql, args...)
}

// Get executes and scans RETURNING into dest
func (u *UpdateQuery) Get(dest any) error {
	return u.GetContext(context.Background(), dest)
}

// GetContext executes with context and scans
func (u *UpdateQuery) GetContext(ctx context.Context, dest any) error {
	if u.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.tx, u.table, u.columnName, u.encrypted); err != nil {
			return err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.db, u.table, u.columnName, u.encrypted); err != nil {
			return err
		}
	}

	sql, args, err := u.Build()
	if err != nil {
		return err
	}
	if u.tx != nil {
		return u.tx.GetContext(ctx, dest, sql, args...)
	}
	if u.db == nil {
		return errors.New("jsonbq: nil database")
	}
	return u.db.GetContext(ctx, dest, sql, args...)
}

// Select executes and scans RETURNING into dest slice
func (u *UpdateQuery) Select(dest any) error {
	return u.SelectContext(context.Background(), dest)
}

// SelectContext executes with context and scans into slice
func (u *UpdateQuery) SelectContext(ctx context.Context, dest any) error {
	if u.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.tx, u.table, u.columnName, u.encrypted); err != nil {
			return err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, u.db, u.table, u.columnName, u.encrypted); err != nil {
			return err
		}
	}

	sql, args, err := u.Build()
	if err != nil {
		return err
	}
	if u.tx != nil {
		return u.tx.SelectContext(ctx, dest, sql, args...)
	}
	if u.db == nil {
		return errors.New("jsonbq: nil database")
	}
	return u.db.SelectContext(ctx, dest, sql, args...)
}

// Remove operations (using - and #- operators)

// RemoveQuery handles JSONB field removal
type RemoveQuery struct {
	db         *sqlx.DB
	tx         *sqlx.Tx
	columnName string
	encrypted  *encryptedModeConfig

	table      string
	removes    []*RemoveExpr
	conditions []Condition
	returning  []string
	allowAll   bool
}

// RemoveExpr represents a removal operation
type RemoveExpr struct {
	isPath bool
	key    string
	path   []string
}

// RemoveKey removes a top-level key
func RemoveKey(key string) *RemoveExpr {
	return &RemoveExpr{isPath: false, key: key}
}

// RemovePath removes a nested path
func RemovePath(path ...string) *RemoveExpr {
	return &RemoveExpr{isPath: true, path: path}
}

// Remove creates a remove query
func (db *DB) Remove(table string) *RemoveQuery {
	return &RemoveQuery{
		db:         db.DB,
		columnName: db.columnName,
		encrypted:  db.encrypted,
		table:      table,
	}
}

// Remove for transactions
func (tx *Tx) Remove(table string) *RemoveQuery {
	return &RemoveQuery{
		tx:         tx.Tx,
		columnName: tx.columnName,
		encrypted:  tx.encrypted,
		table:      table,
	}
}

// Fields adds removal expressions
func (r *RemoveQuery) Fields(exprs ...*RemoveExpr) *RemoveQuery {
	r.removes = append(r.removes, exprs...)
	return r
}

// Where adds WHERE conditions
func (r *RemoveQuery) Where(conds ...Condition) *RemoveQuery {
	r.conditions = append(r.conditions, conds...)
	return r
}

// AllowAll explicitly permits removing fields from every row. Without a
// Where condition or AllowAll, BuildE/Exec fail with ErrWholeTableWrite.
func (r *RemoveQuery) AllowAll() *RemoveQuery {
	r.allowAll = true
	return r
}

// Returning adds a RETURNING clause of plain/qualified identifiers or *.
func (r *RemoveQuery) Returning(cols ...string) *RemoveQuery {
	r.returning = cols
	return r
}

// Build generates SQL, returning empty SQL on a build error; use BuildE
// to see it. Execution methods return the error directly.
func (r *RemoveQuery) Build() (string, []any) {
	sql, args, err := r.BuildE()
	if err != nil {
		return "", nil
	}
	return sql, args
}

// BuildE is Build with the build error returned.
func (r *RemoveQuery) BuildE() (string, []any, error) {
	if len(r.removes) == 0 {
		return "", nil, errors.New("jsonbq: remove requires at least one field")
	}
	if countNonNilConditions(r.conditions) == 0 && !r.allowAll {
		return "", nil, ErrWholeTableWrite
	}
	if !validQualifiedIdent(strings.TrimSpace(r.columnName), 2, false) {
		return "", nil, invalidIdent("jsonb column", r.columnName)
	}
	q := &Query{}

	q.sql.WriteString("UPDATE ")
	q.writeTableRef(r.table)
	q.sql.WriteString(" SET ")
	q.writeColumn(r.columnName)
	q.sql.WriteString(" = ")

	expr := strings.TrimSpace(r.columnName)
	for _, rm := range r.removes {
		if rm.isPath {
			pathQ := &Query{}
			pathQ.writeTextArrayLiteral(rm.path)
			expr = expr + " #- " + pathQ.String()
		} else {
			expr = expr + " - " + q.addArg(rm.key)
		}
	}
	q.sql.WriteString(expr)
	if r.encrypted != nil {
		q.sql.WriteString(", ")
		q.sql.WriteString(encryptionSetClause(q, expr, r.encrypted))
	}

	if countNonNilConditions(r.conditions) > 0 {
		q.sql.WriteString(" WHERE ")
		writeConditions(q, r.columnName, r.conditions)
	}

	q.writeReturning(r.returning)
	if q.err != nil {
		return "", nil, q.err
	}
	return q.String(), q.Args(), nil
}

// Exec executes the removal
func (r *RemoveQuery) Exec() (sql.Result, error) {
	return r.ExecContext(context.Background())
}

// ExecContext executes with context
func (r *RemoveQuery) ExecContext(ctx context.Context) (sql.Result, error) {
	if r.tx != nil {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, r.tx, r.table, r.columnName, r.encrypted); err != nil {
			return nil, err
		}
	} else {
		if err := ensureEncryptedIntegrityBeforeWrite(ctx, r.db, r.table, r.columnName, r.encrypted); err != nil {
			return nil, err
		}
	}

	sql, args, err := r.BuildE()
	if err != nil {
		return nil, err
	}
	if r.tx != nil {
		return r.tx.ExecContext(ctx, sql, args...)
	}
	if r.db == nil {
		return nil, errors.New("jsonbq: nil database")
	}
	return r.db.ExecContext(ctx, sql, args...)
}
