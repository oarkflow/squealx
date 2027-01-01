package jsonbq

import (
	"github.com/oarkflow/squealx/json"
	"strings"
)

// Selector provides a unified way to access JSON values without exposing
// PostgreSQL operator details in user code.
type Selector struct {
	parts []string
}

// At returns a selector for a top-level key or nested path.
// Examples:
//
//	At("sport")
//	At("stats", "height")
func At(parts ...string) Selector {
	return Selector{parts: parts}
}

// Text returns the selected JSON value as text.
func (s Selector) Text() Expr {
	if len(s.parts) == 0 {
		return castExpr(RawColumn(), "text")
	}
	if len(s.parts) == 1 {
		return Field(s.parts[0])
	}
	return Path(s.parts...)
}

// JSON returns the selected JSON value as JSONB.
func (s Selector) JSON() Expr {
	if len(s.parts) == 0 {
		return RawColumn()
	}
	if len(s.parts) == 1 {
		return FieldJSON(s.parts[0])
	}
	return PathJSON(s.parts...)
}

// Bool returns the selected JSON value cast to boolean.
func (s Selector) Bool() Expr {
	return castExpr(s.Text(), "boolean")
}

// Int returns the selected JSON value cast to int.
func (s Selector) Int() Expr {
	return castExpr(s.Text(), "int")
}

// Numeric returns the selected JSON value cast to numeric.
func (s Selector) Numeric() Expr {
	return castExpr(s.Text(), "numeric")
}

// Common comparisons default to text semantics for convenience.
func (s Selector) Eq(val any) Condition {
	return s.Text().Eq(val)
}

func (s Selector) NotEq(val any) Condition {
	return s.Text().NotEq(val)
}

// Ne is an alias for NotEq; Ne(nil) is IS NOT NULL.
func (s Selector) Ne(val any) Condition {
	return s.Text().NotEq(val)
}

func (s Selector) In(vals ...any) Condition {
	return s.Text().In(vals...)
}

func (s Selector) NotIn(vals ...any) Condition {
	return s.Text().NotIn(vals...)
}

func (s Selector) Like(pattern string) Condition {
	return s.Text().Like(pattern)
}

func (s Selector) ILike(pattern string) Condition {
	return s.Text().ILike(pattern)
}

// Field accesses a top-level JSONB field as text (->>'field').
// Deprecated: use At(name).Text().
func Field(name string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString("->>")
			q.writeStringLiteral(name)
		},
	}
}

// FieldJSON accesses a top-level JSONB field as JSONB ('->'field').
// Deprecated: use At(name).JSON().
func FieldJSON(name string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString("->")
			q.writeStringLiteral(name)
		},
	}
}

// Path accesses a nested JSONB path as text (#>>'{a,b,c}').
// Deprecated: use At(parts...).Text().
func Path(parts ...string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString("#>>")
			q.writeTextArrayLiteral(parts)
		},
	}
}

// PathJSON accesses a nested JSONB path as JSONB (#>'{a,b,c}').
// Deprecated: use At(parts...).JSON().
func PathJSON(parts ...string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString("#>")
			q.writeTextArrayLiteral(parts)
		},
	}
}

// Raw allows raw SQL expressions. It is the explicit escape hatch for
// trusted application SQL; never build it from request input.
func Raw(sql string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString(sql)
		},
	}
}

// Col references a SQL column directly (e.g. "p.data", "e.created_at").
// The name must be a plain or qualified identifier; anything else fails
// the build with ErrInvalidIdentifier. Use Raw for trusted expressions.
func Col(name string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeValidated("column", name,
				validQualifiedIdent(strings.TrimSpace(name), 3, true))
		},
	}
}

// RawColumn references the JSONB column directly
func RawColumn() Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
		},
	}
}

// Value returns a top-level JSON value as text.
// Deprecated: use At(name).Text().
func Value(name string) Expr {
	return Field(name)
}

// ValueAt returns a nested JSON value as text.
// Deprecated: use At(parts...).Text().
func ValueAt(parts ...string) Expr {
	return Path(parts...)
}

// Bool returns a top-level JSON value cast to boolean.
// Deprecated: use At(name).Bool().
func Bool(name string) Expr {
	return castExpr(Field(name), "boolean")
}

// BoolAt returns a nested JSON value cast to boolean.
// Deprecated: use At(parts...).Bool().
func BoolAt(parts ...string) Expr {
	return castExpr(Path(parts...), "boolean")
}

// Int returns a top-level JSON value cast to int.
// Deprecated: use At(name).Int().
func Int(name string) Expr {
	return castExpr(Field(name), "int")
}

// IntAt returns a nested JSON value cast to int.
// Deprecated: use At(parts...).Int().
func IntAt(parts ...string) Expr {
	return castExpr(Path(parts...), "int")
}

// Numeric returns a top-level JSON value cast to numeric.
// Deprecated: use At(name).Numeric().
func Numeric(name string) Expr {
	return castExpr(Field(name), "numeric")
}

// NumericAt returns a nested JSON value cast to numeric.
// Deprecated: use At(parts...).Numeric().
func NumericAt(parts ...string) Expr {
	return castExpr(Path(parts...), "numeric")
}

// Comparison operators

// Eq compares for equality; Eq(nil) is IS NULL, not "= NULL".
func (e Expr) Eq(val any) Condition {
	if val == nil {
		return e.IsNull()
	}
	return comparison(e, "=", val)
}

func (e Expr) EqExpr(other Expr) Condition {
	return comparisonExpr(e, "=", other)
}

// NotEq compares for inequality; NotEq(nil) is IS NOT NULL.
func (e Expr) NotEq(val any) Condition {
	if val == nil {
		return e.IsNotNull()
	}
	return comparison(e, "!=", val)
}

// Ne is an alias for NotEq.
func (e Expr) Ne(val any) Condition {
	return e.NotEq(val)
}

func (e Expr) NotEqExpr(other Expr) Condition {
	return comparisonExpr(e, "!=", other)
}

func (e Expr) Gt(val any) Condition {
	return comparison(e, ">", val)
}

func (e Expr) GtExpr(other Expr) Condition {
	return comparisonExpr(e, ">", other)
}

func (e Expr) Gte(val any) Condition {
	return comparison(e, ">=", val)
}

func (e Expr) GteExpr(other Expr) Condition {
	return comparisonExpr(e, ">=", other)
}

func (e Expr) Lt(val any) Condition {
	return comparison(e, "<", val)
}

func (e Expr) LtExpr(other Expr) Condition {
	return comparisonExpr(e, "<", other)
}

func (e Expr) Lte(val any) Condition {
	return comparison(e, "<=", val)
}

func (e Expr) LteExpr(other Expr) Condition {
	return comparisonExpr(e, "<=", other)
}

func (e Expr) Like(pattern string) Condition {
	return comparison(e, "LIKE", pattern)
}

func (e Expr) ILike(pattern string) Condition {
	return comparison(e, "ILIKE", pattern)
}

// In matches any of vals. An empty list is the always-false predicate
// FALSE (valid SQL matching no rows), never "IN ()".
func (e Expr) In(vals ...any) Condition {
	if len(vals) == 0 {
		return Expr{build: func(q *Query, columnName string) {
			q.sql.WriteString("FALSE")
		}}
	}
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" IN (")
			for i, val := range vals {
				if i > 0 {
					q.sql.WriteString(", ")
				}
				q.sql.WriteString(q.addArg(val))
			}
			q.sql.WriteString(")")
		},
	}
}

// NotIn matches none of vals. An empty list is the always-true predicate
// TRUE, never "NOT IN ()".
func (e Expr) NotIn(vals ...any) Condition {
	if len(vals) == 0 {
		return Expr{build: func(q *Query, columnName string) {
			q.sql.WriteString("TRUE")
		}}
	}
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" NOT IN (")
			for i, val := range vals {
				if i > 0 {
					q.sql.WriteString(", ")
				}
				q.sql.WriteString(q.addArg(val))
			}
			q.sql.WriteString(")")
		},
	}
}

func (e Expr) IsNull() Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" IS NULL")
		},
	}
}

func (e Expr) IsNotNull() Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" IS NOT NULL")
		},
	}
}

// Regex matches expression text against a PostgreSQL regex (~).
func (e Expr) Regex(pattern string) Condition {
	return comparison(e, "~", pattern)
}

// As assigns an alias to an expression. The alias must be a plain or
// double-quoted identifier.
func (e Expr) As(alias string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" AS ")
			q.writeValidated("alias", alias, isIdentPart(strings.TrimSpace(alias)))
		},
	}
}

// Cast converts expression to the given SQL type, which must be a plain
// type name such as "text", "numeric(12,2)", or "timestamp with time zone".
func (e Expr) Cast(castType string) Expr {
	return castExpr(e, castType)
}

// Asc adds ASC direction to an expression for ORDER BY.
func (e Expr) Asc() Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" ASC")
		},
	}
}

// Desc adds DESC direction to an expression for ORDER BY.
func (e Expr) Desc() Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" DESC")
		},
	}
}

// TextAt extracts a top-level JSON key as text from an expression that yields JSON/JSONB.
func (e Expr) TextAt(key string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")->>")
			q.writeStringLiteral(key)
		},
	}
}

// JSONAt extracts a top-level JSON key as JSONB from an expression that yields JSON/JSONB.
func (e Expr) JSONAt(key string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")->")
			q.writeStringLiteral(key)
		},
	}
}

// PathText extracts a nested JSON path as text from an expression that yields JSON/JSONB.
func (e Expr) PathText(parts ...string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")#>>")
			q.writeTextArrayLiteral(parts)
		},
	}
}

// PathJSON extracts a nested JSON path as JSONB from an expression that yields JSON/JSONB.
func (e Expr) PathJSON(parts ...string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")#>")
			q.writeTextArrayLiteral(parts)
		},
	}
}

// Helper for comparisons
func comparison(e Expr, op string, val any) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(" ")
			q.sql.WriteString(op)
			q.sql.WriteString(" ")
			q.sql.WriteString(q.addArg(val))
		},
	}
}

func comparisonExpr(left Expr, op string, right Expr) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			buildExprOrNull(q, columnName, left)
			q.sql.WriteString(" ")
			q.sql.WriteString(op)
			q.sql.WriteString(" ")
			buildExprOrNull(q, columnName, right)
		},
	}
}

func castExpr(e Expr, castType string) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")")
			q.sql.WriteString("::")
			q.writeValidated("cast type", castType, validCastType(castType))
		},
	}
}

// Cast converts expression to the given SQL type.
func Cast(e Expr, castType string) Expr {
	return castExpr(e, castType)
}

// Val injects a bound value as an expression placeholder.
func Val(v any) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString(q.addArg(v))
		},
	}
}

// Coalesce builds COALESCE(expr1, expr2, ...).
func Coalesce(exprs ...Expr) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			if len(exprs) == 0 {
				q.sql.WriteString("NULL")
				return
			}
			q.sql.WriteString("COALESCE(")
			for i, e := range exprs {
				if i > 0 {
					q.sql.WriteString(", ")
				}
				buildExprOrNull(q, columnName, e)
			}
			q.sql.WriteString(")")
		},
	}
}

func unaryFunc(name string, e Expr) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString(name)
			q.sql.WriteString("(")
			buildExprOrNull(q, columnName, e)
			q.sql.WriteString(")")
		},
	}
}

// Count builds COUNT(expr).
func Count(e Expr) Expr {
	return unaryFunc("COUNT", e)
}

// CountAll builds COUNT(*).
func CountAll() Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("COUNT(*)")
		},
	}
}

// Sum builds SUM(expr).
func Sum(e Expr) Expr {
	return unaryFunc("SUM", e)
}

// CaseWhen builds CASE WHEN cond THEN thenExpr ELSE elseExpr END.
func CaseWhen(cond Condition, thenExpr, elseExpr Expr) Expr {
	return Expr{
		build: func(q *Query, columnName string) {
			q.sql.WriteString("CASE WHEN ")
			buildConditionOrFalse(q, columnName, cond)
			q.sql.WriteString(" THEN ")
			buildExprOrNull(q, columnName, thenExpr)
			q.sql.WriteString(" ELSE ")
			buildExprOrNull(q, columnName, elseExpr)
			q.sql.WriteString(" END")
		},
	}
}

// SQL renders an expression into SQL and args for advanced composition.
// It returns empty SQL when the expression failed to build (invalid
// identifier, unmarshalable value); use SQLE to see the error.
func SQL(e Expr, columnName string) (string, []any) {
	sql, args, err := SQLE(e, columnName)
	if err != nil {
		return "", nil
	}
	return sql, args
}

// SQLE is SQL with the build error returned.
func SQLE(e Expr, columnName string) (string, []any, error) {
	q := &Query{}
	buildExprOrNull(q, columnName, e)
	if q.err != nil {
		return "", nil, q.err
	}
	return strings.TrimSpace(q.String()), q.Args(), nil
}

func buildExprOrNull(q *Query, columnName string, e Expr) {
	if e.build == nil {
		q.sql.WriteString("NULL")
		return
	}
	e.build(q, columnName)
}

func buildConditionOrFalse(q *Query, columnName string, cond Condition) {
	if cond == nil {
		q.sql.WriteString("FALSE")
		return
	}
	cond.Build(q, columnName)
}

// JSONB-specific operators

// Contains checks if JSONB contains the given object (@>). A value that
// cannot be marshaled to JSON fails the build; it is never silently
// replaced with {}.
func Contains(obj any) Condition {
	return jsonbContains(obj, " @> ")
}

// ContainedBy checks if JSONB is contained by the given object (<@).
// Marshal failures fail the build, as in Contains.
func ContainedBy(obj any) Condition {
	return jsonbContains(obj, " <@ ")
}

func jsonbContains(obj any, op string) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			jsonBytes, err := json.Marshal(obj)
			if err != nil {
				q.fail(err)
				return
			}
			q.writeColumn(columnName)
			q.sql.WriteString(op)
			q.sql.WriteString(q.addArg(string(jsonBytes)))
			q.sql.WriteString("::jsonb")
		},
	}
}

// HasKey checks if JSONB has the given key (?)
func HasKey(key string) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString(" ? ")
			q.writeStringLiteral(key)
		},
	}
}

// HasAnyKey checks if JSONB has any of the given keys (?|)
func HasAnyKey(keys ...string) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString(" ?| ")
			q.writeTextArrayLiteral(keys)
		},
	}
}

// HasAllKeys checks if JSONB has all of the given keys (?&)
func HasAllKeys(keys ...string) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString(" ?& ")
			q.writeTextArrayLiteral(keys)
		},
	}
}

// JSONPath queries using JSONPath expression (@@)
func JSONPath(path string) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			q.writeColumn(columnName)
			q.sql.WriteString(" @@ ")
			q.sql.WriteString(q.addArg(path))
		},
	}
}

// Exists checks if path exists
func Exists(parts ...string) Condition {
	return PathJSON(parts...).IsNotNull()
}

// NotExists checks if path does not exist
func NotExists(parts ...string) Condition {
	return PathJSON(parts...).IsNull()
}
