package jsonbq

import (
	"errors"
	"fmt"
	"strings"
)

// ErrInvalidIdentifier is returned (via BuildE or an execution method) when
// a table, column, alias, join, returning, or cast type supplied to a
// builder is not a plain SQL identifier. Builder string arguments are
// identifiers, never raw SQL fragments; use SelectExpr/OrderByExpr/
// GroupByExpr with Raw, or RawJoin, for trusted application SQL.
var ErrInvalidIdentifier = errors.New("jsonbq: invalid SQL identifier")

// ErrWholeTableWrite is returned when an UPDATE/DELETE would affect every
// row because no condition was given and AllowAll was not called.
var ErrWholeTableWrite = errors.New("jsonbq: refusing whole-table write without AllowAll")

func invalidIdent(kind, value string) error {
	return fmt.Errorf("%w: %s %q", ErrInvalidIdentifier, kind, value)
}

// isIdentPart reports whether s is one identifier part: unquoted
// [A-Za-z_][A-Za-z0-9_$]* (non-ASCII letters allowed) or a double-quoted
// identifier with "" escapes.
func isIdentPart(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '"' {
		if len(s) < 3 || s[len(s)-1] != '"' {
			return false
		}
		inner := s[1 : len(s)-1]
		for i := 0; i < len(inner); i++ {
			if inner[i] == '"' {
				if i+1 < len(inner) && inner[i+1] == '"' {
					i++
					continue
				}
				return false
			}
			if inner[i] == 0 {
				return false
			}
		}
		return true
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= 0x80:
		case c >= '0' && c <= '9' || c == '$':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// splitQualified splits a.b.c on dots that are not inside double quotes.
func splitQualified(s string) []string {
	var parts []string
	start := 0
	inQuote := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			if inQuote && i+1 < len(s) && s[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
		case '.':
			if !inQuote {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, s[start:])
}

// validQualifiedIdent accepts ident, table.ident, or schema.table.ident.
// A trailing * is accepted only when allowStar (SELECT/RETURNING lists).
func validQualifiedIdent(s string, maxParts int, allowStar bool) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	parts := splitQualified(s)
	if len(parts) > maxParts {
		return false
	}
	for i, part := range parts {
		if allowStar && part == "*" && i == len(parts)-1 {
			continue
		}
		if !isIdentPart(part) {
			return false
		}
	}
	return true
}

// splitFieldsQuoted splits on whitespace outside double-quoted identifiers.
func splitFieldsQuoted(s string) []string {
	var fields []string
	start := -1
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '"' {
			if inQuote && i+1 < len(s) && s[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
		}
		if !inQuote && (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
			if start >= 0 {
				fields = append(fields, s[start:i])
				start = -1
			}
			continue
		}
		if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		fields = append(fields, s[start:])
	}
	return fields
}

// validTableRef accepts [schema.]table with an optional [AS] alias:
// "users", "public.users", "users u", "public.users AS u".
func validTableRef(s string) bool {
	fields := splitFieldsQuoted(strings.TrimSpace(s))
	switch len(fields) {
	case 1:
		return validQualifiedIdent(fields[0], 2, false)
	case 2:
		return validQualifiedIdent(fields[0], 2, false) && isIdentPart(fields[1])
	case 3:
		return validQualifiedIdent(fields[0], 2, false) &&
			strings.EqualFold(fields[1], "AS") && isIdentPart(fields[2])
	}
	return false
}

// validSelectColumn accepts a qualified column or * with optional [AS] alias.
func validSelectColumn(s string) bool {
	fields := splitFieldsQuoted(strings.TrimSpace(s))
	switch len(fields) {
	case 1:
		return validQualifiedIdent(fields[0], 3, true)
	case 2:
		return validQualifiedIdent(fields[0], 3, true) && isIdentPart(fields[1])
	case 3:
		return validQualifiedIdent(fields[0], 3, true) &&
			strings.EqualFold(fields[1], "AS") && isIdentPart(fields[2])
	}
	return false
}

// validOrderBy accepts a qualified column with optional ASC/DESC and
// NULLS FIRST/LAST.
func validOrderBy(s string) bool {
	fields := splitFieldsQuoted(strings.TrimSpace(s))
	if len(fields) == 0 || !validQualifiedIdent(fields[0], 3, false) {
		return false
	}
	rest := fields[1:]
	if len(rest) > 0 && (strings.EqualFold(rest[0], "ASC") || strings.EqualFold(rest[0], "DESC")) {
		rest = rest[1:]
	}
	if len(rest) == 2 && strings.EqualFold(rest[0], "NULLS") &&
		(strings.EqualFold(rest[1], "FIRST") || strings.EqualFold(rest[1], "LAST")) {
		rest = rest[2:]
	}
	return len(rest) == 0
}

// validCastType accepts a PostgreSQL type name: identifier words (double
// precision, timestamp with time zone), an optional (n) or (n,m) modifier,
// and optional [] array suffixes. Anything else — semicolons, operators,
// subqueries — is rejected.
func validCastType(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	for strings.HasSuffix(s, "[]") {
		s = strings.TrimSpace(strings.TrimSuffix(s, "[]"))
	}
	if idx := strings.IndexByte(s, '('); idx >= 0 {
		if !strings.HasSuffix(s, ")") {
			return false
		}
		modifier := s[idx+1 : len(s)-1]
		for _, part := range strings.Split(modifier, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				return false
			}
			for i := 0; i < len(part); i++ {
				if part[i] < '0' || part[i] > '9' {
					return false
				}
			}
		}
		s = strings.TrimSpace(s[:idx])
	}
	// schema-qualified type names (pg_catalog.text) are allowed.
	if strings.Contains(s, ".") {
		return validQualifiedIdent(s, 2, false)
	}
	for _, word := range strings.Fields(s) {
		if !isIdentPart(word) {
			return false
		}
	}
	return len(strings.Fields(s)) > 0
}

// validJoinClause accepts the structured join shapes Join has historically
// been given: [INNER|LEFT|RIGHT|FULL|CROSS] JOIN tableRef [ON a.b = c.d
// [AND ...]]. Anything richer must use InnerJoin/LeftJoin conditions or
// RawJoin with trusted application SQL.
func validJoinClause(s string) bool {
	fields := splitFieldsQuoted(strings.TrimSpace(s))
	i := 0
	if i < len(fields) {
		switch strings.ToUpper(fields[i]) {
		case "INNER", "LEFT", "RIGHT", "FULL", "CROSS":
			i++
			if i < len(fields) && strings.EqualFold(fields[i], "OUTER") {
				i++
			}
		}
	}
	if i >= len(fields) || !strings.EqualFold(fields[i], "JOIN") {
		return false
	}
	i++
	// Table reference: one token, plus optional alias tokens.
	if i >= len(fields) || !validQualifiedIdent(fields[i], 2, false) {
		return false
	}
	i++
	if i < len(fields) && strings.EqualFold(fields[i], "AS") {
		i++
		if i >= len(fields) || !isIdentPart(fields[i]) {
			return false
		}
		i++
	} else if i < len(fields) && isIdentPart(fields[i]) && !strings.EqualFold(fields[i], "ON") {
		i++ // bare alias
	}
	if i == len(fields) {
		return true
	}
	if !strings.EqualFold(fields[i], "ON") {
		return false
	}
	i++
	// ON cond: qualified = qualified, joined by AND.
	for {
		if i+2 >= len(fields) {
			return false
		}
		if !validQualifiedIdent(fields[i], 3, false) || fields[i+1] != "=" ||
			!validQualifiedIdent(fields[i+2], 3, false) {
			return false
		}
		i += 3
		if i == len(fields) {
			return true
		}
		if !strings.EqualFold(fields[i], "AND") {
			return false
		}
		i++
	}
}

// writeValidated writes value when valid, otherwise records the build error
// on q so BuildE/execution surface it instead of emitting injected SQL.
func (q *Query) writeValidated(kind, value string, valid bool) {
	if !valid {
		q.fail(invalidIdent(kind, value))
		return
	}
	q.sql.WriteString(strings.TrimSpace(value))
}

func (q *Query) writeTableRef(table string) {
	q.writeValidated("table", table, validTableRef(table))
}

func (q *Query) writeSelectColumn(col string) {
	q.writeValidated("column", col, validSelectColumn(col))
}

func (q *Query) writeOrderBy(expr string) {
	q.writeValidated("order by", expr, validOrderBy(expr))
}

func (q *Query) writeGroupBy(expr string) {
	q.writeValidated("group by", expr, validQualifiedIdent(strings.TrimSpace(expr), 3, false))
}

func (q *Query) writeReturning(cols []string) {
	if len(cols) == 0 {
		return
	}
	q.sql.WriteString(" RETURNING ")
	for i, col := range cols {
		if i > 0 {
			q.sql.WriteString(", ")
		}
		q.writeValidated("returning column", col, validSelectColumn(col))
	}
}

// quoteQualifiedIdentifier quotes each dotted part separately, so
// schema.table becomes "schema"."table", not one identifier with a dot.
func quoteQualifiedIdentifier(ident string) string {
	parts := splitQualified(strings.TrimSpace(ident))
	for i, part := range parts {
		parts[i] = quoteIdentifier(part)
	}
	return strings.Join(parts, ".")
}
