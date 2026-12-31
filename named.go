package squealx

// Named Query Support
//
//  * BindMap - bind query bindvars to map/struct args
//	* NamedExec, NamedQuery - named query w/ struct or map
//  * NamedStmt - a pre-compiled named query which is a prepared statement
//
// Hook contract for Named* execution on *DB and *Tx: before-hooks run once,
// at the named stage, receiving the query and a single argument (the
// map/struct/slice supplied by the caller) as args[0]. A hook that needs to
// add a predicate (for example a resource-scope hook) must rewrite the query
// to reference a new named parameter such as :__squealx_scope_0 and return
// args[0] as a copy of the map containing that key; it must not insert a
// positional argument in place of the named argument. As a concession to
// hooks that append/insert positional arguments for '?' placeholders they
// added, extra positional args are merged with the named arguments in
// placeholder order, provided args still contains exactly one map/struct
// named argument. Hooks do not run a second time at the positional stage;
// after/error hooks observe the final bound query and arguments.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/oarkflow/squealx/reflectx"
)

// NamedStmt is a prepared statement that executes named queries.  Prepare it
// how you would execute a NamedQuery, but pass in a struct or map when executing.
type NamedStmt struct {
	Params      []string
	QueryString string
	Stmt        *Stmt
}

// Close closes the named statement.
func (n *NamedStmt) Close() error {
	if n == nil || n.Stmt == nil {
		return nil
	}
	return n.Stmt.Close()
}

func (n *NamedStmt) bind(arg any) ([]any, error) {
	if n == nil || n.Stmt == nil {
		return nil, errors.New("squealx: nil NamedStmt")
	}
	if err := validateNamedArg(arg); err != nil {
		return nil, err
	}
	return bindAnyArgs(n.Params, arg, n.Stmt.Mapper)
}

// Exec executes a named statement using the struct passed.
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) Exec(arg any) (sql.Result, error) {
	args, err := n.bind(arg)
	if err != nil {
		return nil, err
	}
	return n.Stmt.Exec(args...)
}

// Query executes a named statement using the struct argument, returning rows.
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) Query(arg any) (SQLRows, error) {
	args, err := n.bind(arg)
	if err != nil {
		return nil, err
	}
	return n.Stmt.Query(args...)
}

// QueryRow executes a named statement against the database.  Because sqlx cannot
// create a *sql.Row with an error condition pre-set for binding errors, sqlx
// returns a *sqlx.Row instead.
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) QueryRow(arg any) *Row {
	args, err := n.bind(arg)
	if err != nil {
		return &Row{err: err}
	}
	return n.Stmt.QueryRowx(args...)
}

// MustExec execs a NamedStmt, panicing on error
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) MustExec(arg any) sql.Result {
	res, err := n.Exec(arg)
	if err != nil {
		panic(err)
	}
	return res
}

// Queryx using this NamedStmt
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) Queryx(arg any) (*Rows, error) {
	r, err := n.Query(arg)
	if err != nil {
		return nil, err
	}
	return wrapRows(r, err, n.Stmt.Mapper, isUnsafe(n))
}

// QueryRowx this NamedStmt.  Because of limitations with QueryRow, this is
// an alias for QueryRow.
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) QueryRowx(arg any) *Row {
	return n.QueryRow(arg)
}

// Select using this NamedStmt
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) Select(dest any, arg any) error {
	rows, err := n.Queryx(arg)
	if err != nil {
		return closeRowsOnError(rows, err)
	}
	return scanAllAndClose(rows, dest, false)
}

// Get using this NamedStmt
// Any named placeholder parameters are replaced with fields from arg.
func (n *NamedStmt) Get(dest any, arg any) error {
	r := n.QueryRowx(arg)
	return r.scanAny(dest, false)
}

// Unsafe creates an unsafe version of the NamedStmt. The original statement
// is not mutated.
func (n *NamedStmt) Unsafe() *NamedStmt {
	if n == nil || n.Stmt == nil {
		return n
	}
	stmt := *n.Stmt
	stmt.unsafe = true
	return &NamedStmt{Params: n.Params, Stmt: &stmt, QueryString: n.QueryString}
}

// A union interface of preparer and binder, required to be able to prepare
// named statements (as the bindtype must be determined).
type namedPreparer interface {
	Preparer
	binder
}

func prepareNamed(p namedPreparer, query string) (*NamedStmt, error) {
	query, err := SanitizeQuery(query)
	if err != nil {
		return nil, err
	}
	bindType := BindType(p.DriverName())
	q, args, err := compileNamedQueryCached(query, bindType)
	if err != nil {
		return nil, err
	}
	stmt, err := Preparex(p, q)
	if err != nil {
		return nil, err
	}
	return &NamedStmt{
		QueryString: q,
		Params:      append([]string(nil), args...),
		Stmt:        stmt,
	}, nil
}

// derefNamedValue unwraps pointers/interfaces, reporting typed nils.
func derefNamedValue(arg any) (reflect.Value, error) {
	if arg == nil {
		return reflect.Value{}, errors.New("squealx: named query argument is nil; pass a map, struct, or slice of structs/maps")
	}
	v := reflect.ValueOf(arg)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return reflect.Value{}, fmt.Errorf("squealx: named query argument is a nil %T", arg)
		}
		v = v.Elem()
	}
	return v, nil
}

// validateNamedArg rejects nil and scalar named arguments with an error
// instead of panicking deep in reflection.
func validateNamedArg(arg any) error {
	v, err := derefNamedValue(arg)
	if err != nil {
		return err
	}
	switch v.Kind() {
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("squealx: named query argument map must have string keys, got %T", arg)
		}
		return nil
	case reflect.Struct:
		return nil
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return fmt.Errorf("squealx: named query argument must be a map, struct, or slice of structs/maps, got %T", arg)
		}
		return nil
	default:
		return fmt.Errorf("squealx: named query argument must be a map, struct, or slice of structs/maps, got %T", arg)
	}
}

// isNamedArgCandidate reports whether arg can serve as the named argument in
// a hook-modified argument list. Scalar driver values (including struct
// types such as time.Time or sql.NullString) are positional, not named.
func isNamedArgCandidate(arg any) bool {
	v, err := derefNamedValue(arg)
	if err != nil {
		return false
	}
	switch v.Kind() {
	case reflect.Map:
		return v.Type().Key().Kind() == reflect.String
	case reflect.Struct:
		if _, ok := arg.(driver.Valuer); ok {
			return false
		}
		t := v.Type()
		for i := 0; i < t.NumField(); i++ {
			if t.Field(i).PkgPath == "" {
				return true
			}
		}
		return false
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return false
		}
		// A slice is a named (bindArray) argument only when its elements
		// are maps/structs; []int and friends are positional IN values.
		elem := v.Type().Elem()
		for elem.Kind() == reflect.Pointer {
			elem = elem.Elem()
		}
		return elem.Kind() == reflect.Map || elem.Kind() == reflect.Struct
	default:
		return false
	}
}

// convertMapStringInterface converts any string-keyed map (including named
// map types and map[string]string) to map[string]any.
func convertMapStringInterface(v any) (map[string]any, bool) {
	val, err := derefNamedValue(v)
	if err != nil || val.Kind() != reflect.Map || val.Type().Key().Kind() != reflect.String {
		return nil, false
	}
	if m, ok := val.Interface().(map[string]any); ok {
		return m, true
	}
	out := make(map[string]any, val.Len())
	iter := val.MapRange()
	for iter.Next() {
		out[iter.Key().String()] = iter.Value().Interface()
	}
	return out, true
}

func bindAnyArgs(names []string, arg any, m *reflectx.Mapper) ([]any, error) {
	if maparg, ok := convertMapStringInterface(arg); ok {
		return bindMapArgs(names, maparg)
	}
	return bindArgs(names, arg, m)
}

// bindArgs extracts named fields from a struct argument.
func bindArgs(names []string, arg any, m *reflectx.Mapper) ([]any, error) {
	v, err := derefNamedValue(arg)
	if err != nil {
		return nil, err
	}
	if v.Kind() != reflect.Struct {
		return nil, fmt.Errorf("squealx: named query argument must be a map or struct, got %T", arg)
	}
	if m == nil {
		m = mapper()
	}
	arglist := make([]any, 0, len(names))
	err = m.TraversalsByNameFunc(v.Type(), names, func(i int, t []int) error {
		if len(t) == 0 {
			return fmt.Errorf("could not find name %s in %#v", names[i], arg)
		}
		val := reflectx.FieldByIndexesReadOnly(v, t)
		if !val.IsValid() {
			return fmt.Errorf("could not find name %s in %#v", names[i], arg)
		}
		arglist = append(arglist, val.Interface())
		return nil
	})
	if err != nil {
		return nil, err
	}
	return arglist, nil
}

func bindMapArgs(names []string, arg map[string]any) ([]any, error) {
	arglist := make([]any, 0, len(names))
	for _, name := range names {
		val, ok := arg[name]
		if !ok {
			return nil, fmt.Errorf("could not find name %s in %#v", name, arg)
		}
		arglist = append(arglist, val)
	}
	return arglist, nil
}

// bindStruct binds a named parameter query with fields from a struct argument.
func bindStruct(bindType int, query string, arg any, m *reflectx.Mapper) (string, []any, error) {
	bound, names, err := compileNamedQueryCached(query, bindType)
	if err != nil {
		return "", nil, err
	}
	arglist, err := bindAnyArgs(names, arg, m)
	if err != nil {
		return "", nil, err
	}
	return bound, arglist, nil
}

// findValuesTuple locates the first top-level VALUES (...) tuple in a bound
// (QUESTION) query, returning the offsets of its parentheses.
func findValuesTuple(query string) (open, close int, ok bool) {
	depth := 0
	for i := 0; i < len(query); {
		if end, skipped := skipSQLText(query, i); skipped {
			i = end
			continue
		}
		switch query[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && hasKeywordAt(query, i, "VALUES") {
				j := i + len("VALUES")
				for j < len(query) && (query[j] == ' ' || query[j] == '\t' || query[j] == '\r' || query[j] == '\n') {
					j++
				}
				if j < len(query) && query[j] == '(' {
					if c := matchingParen(query, j); c >= 0 {
						return j, c, true
					}
				}
				return 0, 0, false
			}
		}
		i++
	}
	return 0, 0, false
}

// bindArray binds a named parameter query with an array or slice of
// structs/maps, expanding the VALUES tuple once per element. Parentheses
// inside literals/comments do not affect tuple matching. Named parameters
// outside the VALUES tuple are bound once, from the first element, and the
// argument order always matches placeholder order in the expanded query.
func bindArray(bindType int, query string, arg any, m *reflectx.Mapper) (string, []any, error) {
	bound, names, positions := compileNamedQueryPos(query, QUESTION)
	arrayValue, err := derefNamedValue(arg)
	if err != nil {
		return "", nil, err
	}
	if arrayValue.Kind() != reflect.Slice && arrayValue.Kind() != reflect.Array {
		return "", nil, fmt.Errorf("squealx: bindArray argument must be a slice or array, got %T", arg)
	}
	arrayLen := arrayValue.Len()
	if arrayLen == 0 {
		return "", nil, fmt.Errorf("length of array is 0: %#v", arg)
	}
	perElement := make([][]any, arrayLen)
	for i := 0; i < arrayLen; i++ {
		elem := arrayValue.Index(i).Interface()
		if err := validateNamedArg(elem); err != nil {
			return "", nil, err
		}
		perElement[i], err = bindAnyArgs(names, elem, m)
		if err != nil {
			return "", nil, err
		}
	}
	if arrayLen == 1 {
		if bindType != QUESTION {
			bound = Rebind(bindType, bound)
		}
		return bound, perElement[0], nil
	}
	open, close, ok := findValuesTuple(bound)
	if !ok {
		return "", nil, fmt.Errorf("squealx: slice argument with %d elements requires a VALUES (...) tuple to expand", arrayLen)
	}
	var before, inside, after []int // indexes into names
	for idx, pos := range positions {
		switch {
		case pos < open:
			before = append(before, idx)
		case pos > close:
			after = append(after, idx)
		default:
			inside = append(inside, idx)
		}
	}
	var expanded strings.Builder
	expanded.Grow(len(bound) + (arrayLen-1)*(close-open+2))
	expanded.WriteString(bound[:close+1])
	for i := 1; i < arrayLen; i++ {
		expanded.WriteByte(',')
		expanded.WriteString(bound[open : close+1])
	}
	expanded.WriteString(bound[close+1:])
	bound = expanded.String()

	arglist := make([]any, 0, len(before)+arrayLen*len(inside)+len(after))
	for _, idx := range before {
		arglist = append(arglist, perElement[0][idx])
	}
	for i := 0; i < arrayLen; i++ {
		for _, idx := range inside {
			arglist = append(arglist, perElement[i][idx])
		}
	}
	for _, idx := range after {
		arglist = append(arglist, perElement[0][idx])
	}
	if bindType != QUESTION {
		bound = Rebind(bindType, bound)
	}
	return bound, arglist, nil
}

// bindMap binds a named parameter query with a map of arguments.
func bindMap(bindType int, query string, args map[string]any) (string, []any, error) {
	bound, names, err := compileNamedQueryCached(query, bindType)
	if err != nil {
		return "", nil, err
	}
	arglist, err := bindMapArgs(names, args)
	if err != nil {
		return "", nil, err
	}
	return bound, arglist, nil
}

// compileNamedQuery compiles a named query to the given bind type, returning
// the bound query and parameter names in order of appearance. Parameters
// inside string literals (including E” escapes), quoted identifiers
// ("...", `...`, [...]), comments (block comments nest), and dollar-quoted
// bodies ($$...$$, $tag$...$tag$) are not parameters. A trailing dot is not
// part of a name (:name. binds "name"); dotted names (:a.b) are supported.
func compileNamedQuery(qs string, bindType int) (string, []string, error) {
	bound, names, _ := compileNamedQueryPos(qs, bindType)
	return bound, names, nil
}

// compileNamedQueryPos is compileNamedQuery plus the byte offset of each
// emitted bind marker in the bound query.
func compileNamedQueryPos(qs string, bindType int) (string, []string, []int) {
	var result strings.Builder
	result.Grow(len(qs) + 8)
	var params []string
	var positions []int

	addParam := func(name string) {
		params = append(params, name)
		positions = append(positions, result.Len())
		switch bindType {
		case NAMED:
			result.WriteByte(':')
			result.WriteString(name)
		case DOLLAR:
			result.WriteByte('$')
			result.WriteString(strconv.Itoa(len(params)))
		case AT:
			result.WriteString("@p")
			result.WriteString(strconv.Itoa(len(params)))
		default: // QUESTION, UNKNOWN
			result.WriteByte('?')
		}
	}

	for i := 0; i < len(qs); {
		if end, ok := skipSQLText(qs, i); ok {
			result.WriteString(qs[i:end])
			i = end
			continue
		}
		if qs[i] == ':' && i+1 < len(qs) && isNamedIdentStart(qs, i+1) &&
			(i == 0 || qs[i-1] != ':') {
			end := scanNamedIdent(qs, i+1)
			// Dotted segments: :a.b — a dot joins only when a name
			// follows it, so :name. and :a..b stop before the dot.
			for end+1 < len(qs) && qs[end] == '.' && isNamedIdentStart(qs, end+1) {
				end = scanNamedIdent(qs, end+1)
			}
			addParam(qs[i+1 : end])
			i = end
			continue
		}
		result.WriteByte(qs[i])
		i++
	}
	return result.String(), params, positions
}

func isNamedIdentStart(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	c := s[i]
	if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
		return true
	}
	if c >= utf8.RuneSelf {
		r, _ := utf8.DecodeRuneInString(s[i:])
		return unicode.IsLetter(r)
	}
	return false
}

func scanNamedIdent(s string, i int) int {
	for i < len(s) {
		c := s[i]
		if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			i++
			continue
		}
		if c >= utf8.RuneSelf {
			r, w := utf8.DecodeRuneInString(s[i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				i += w
				continue
			}
		}
		break
	}
	return i
}

// BindNamed binds a struct or a map to a query with named parameters.
// DEPRECATED: use Named instead of this, it may be removed in future.
func BindNamed(bindType int, query string, arg any) (string, []any, error) {
	return bindNamedMapper(bindType, query, arg, mapper())
}

// Named takes a query using named parameters and an argument and
// returns a new query with a list of args that can be executed by
// a database.  The return value uses the `?` bindvar. A nil or scalar
// argument is an error, never a panic.
func Named(query string, arg any) (string, []any, error) {
	return bindNamedMapper(QUESTION, query, arg, mapper())
}

// NamedDollar is Named with the `$` bindvar.
func NamedDollar(query string, arg any) (string, []any, error) {
	return bindNamedMapper(DOLLAR, query, arg, mapper())
}

func bindNamedMapper(bindType int, query string, arg any, m *reflectx.Mapper) (string, []any, error) {
	if err := validateNamedArg(arg); err != nil {
		return "", nil, err
	}
	v, _ := derefNamedValue(arg)
	switch v.Kind() {
	case reflect.Map:
		mapArg, ok := convertMapStringInterface(arg)
		if !ok {
			return "", nil, fmt.Errorf("squealx: unsupported map type: %T", arg)
		}
		return bindMap(bindType, query, mapArg)
	case reflect.Array, reflect.Slice:
		return bindArray(bindType, query, arg, m)
	default:
		return bindStruct(bindType, query, arg, m)
	}
}

// bindNamedQuery prepares IN expansion and binds, in one place so every
// Named* path behaves identically.
func bindNamedQuery(bindType int, query string, arg any, m *reflectx.Mapper) (string, []any, error) {
	if err := validateNamedArg(arg); err != nil {
		return "", nil, err
	}
	query, arg, err := prepareNamedInQueryMapper(query, arg, m)
	if err != nil {
		return "", nil, err
	}
	return bindNamedMapper(bindType, query, arg, m)
}

// extractNamedHookArg splits a hook-modified argument list into the single
// named argument and any positional arguments a hook added for '?'
// placeholders. See the hook contract at the top of this file.
func extractNamedHookArg(args []any) (namedArg any, positional []any, err error) {
	if len(args) == 0 {
		return nil, nil, errors.New("squealx: hook returned no arguments for a named query; the named map/struct argument must remain in args")
	}
	if isNamedArgCandidate(args[0]) {
		return args[0], args[1:], nil
	}
	found := -1
	for i := 1; i < len(args); i++ {
		if isNamedArgCandidate(args[i]) {
			if found >= 0 {
				return nil, nil, errors.New("squealx: hook returned multiple map/struct arguments for a named query; exactly one named argument is supported")
			}
			found = i
		}
	}
	if found < 0 {
		if err := validateNamedArg(args[0]); err != nil {
			return nil, nil, err
		}
		return args[0], args[1:], nil
	}
	positional = make([]any, 0, len(args)-1)
	positional = append(positional, args[:found]...)
	positional = append(positional, args[found+1:]...)
	return args[found], positional, nil
}

// bindNamedWithPositional binds the named argument and merges positional
// hook arguments in placeholder order.
func bindNamedWithPositional(bindType int, query string, namedArg any, positional []any, m *reflectx.Mapper) (string, []any, error) {
	if len(positional) == 0 {
		return bindNamedQuery(bindType, query, namedArg, m)
	}
	if err := validateNamedArg(namedArg); err != nil {
		return "", nil, err
	}
	if v, _ := derefNamedValue(namedArg); v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		return "", nil, errors.New("squealx: positional hook arguments cannot be combined with a slice (VALUES expansion) named argument")
	}
	prepared, preparedArg, err := prepareNamedInQueryMapper(query, namedArg, m)
	if err != nil {
		return "", nil, err
	}
	bound, names, positions := compileNamedQueryPos(prepared, QUESTION)
	namedArgs, err := bindAnyArgs(names, preparedArg, m)
	if err != nil {
		return "", nil, err
	}
	namedAt := make(map[int]int, len(positions))
	for idx, pos := range positions {
		namedAt[pos] = idx
	}
	markers := questionMarkOffsets(bound)
	merged := make([]any, 0, len(markers))
	posIdx := 0
	for _, marker := range markers {
		if idx, ok := namedAt[marker]; ok {
			merged = append(merged, namedArgs[idx])
			continue
		}
		if posIdx >= len(positional) {
			return "", nil, fmt.Errorf("squealx: hook returned %d positional arguments but the query has more '?' placeholders", len(positional))
		}
		merged = append(merged, positional[posIdx])
		posIdx++
	}
	if posIdx != len(positional) {
		return "", nil, fmt.Errorf("squealx: hook returned %d positional arguments but the query has %d '?' placeholders for them; inject scope values as named parameters (e.g. :__squealx_scope_0) in a copy of the named map", len(positional), posIdx)
	}
	if bindType != QUESTION && bindType != UNKNOWN {
		bound = Rebind(bindType, bound)
	}
	return bound, merged, nil
}

// namedHookHost is implemented by *DB and *Tx.
type namedHookHost interface {
	handleBeforeHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error)
	handleAfterHooks(ctx context.Context, query string, args ...any) (context.Context, string, []any, error)
	handleErrorHooks(ctx context.Context, err error, query string, args ...any) error
}

// executeNamed is the single Named* execution path for *DB and *Tx: sanitize,
// run before-hooks once at the named stage, bind from the hook-returned
// named argument, execute the bound query directly (hooks do not run again),
// then after/error hooks observe the bound query.
func executeNamed[T any](
	ctx context.Context,
	host namedHookHost,
	driverName string,
	m *reflectx.Mapper,
	query string,
	arg any,
	exec func(ctx context.Context, query string, args []any) (T, error),
) (T, error) {
	return executeNamedSanitized(ctx, host, driverName, m, query, arg, false, exec)
}

// executeNamedSanitized is executeNamed for callers that already sanitized
// the query (NamedSelect checks IsNamedQuery on the sanitized text), so the
// query is not scanned twice.
func executeNamedSanitized[T any](
	ctx context.Context,
	host namedHookHost,
	driverName string,
	m *reflectx.Mapper,
	query string,
	arg any,
	alreadySanitized bool,
	exec func(ctx context.Context, query string, args []any) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	sanitized := query
	if !alreadySanitized {
		var err error
		sanitized, err = SanitizeQuery(query, arg)
		if err != nil {
			return zero, err
		}
	}
	ctx = withDriverName(ctx, driverName)
	ctx2, hookQuery, hookArgs, err := host.handleBeforeHooks(ctx, sanitized, arg)
	if err != nil {
		return zero, err
	}
	namedArg, positional, err := extractNamedHookArg(hookArgs)
	if err != nil {
		return zero, host.handleErrorHooks(ctx2, err, hookQuery, hookArgs...)
	}
	bound, boundArgs, err := bindNamedWithPositional(BindType(driverName), hookQuery, namedArg, positional, m)
	if err != nil {
		return zero, host.handleErrorHooks(ctx2, err, hookQuery, hookArgs...)
	}
	data, err := exec(ctx2, bound, boundArgs)
	if err != nil {
		return data, host.handleErrorHooks(ctx2, err, bound, boundArgs...)
	}
	if _, _, _, err := host.handleAfterHooks(ctx2, bound, boundArgs...); err != nil {
		return data, joinCloseError(err, closeIfPossible(data))
	}
	return data, nil
}

// namedQuerySanitized runs a named query on db; alreadySanitized skips the
// duplicate sanitize scan for callers that already sanitized.
func (db *DB) namedQuerySanitized(ctx context.Context, query string, arg any, alreadySanitized bool) (*Rows, error) {
	return executeNamedSanitized(ctx, db, db.driverName, db.Mapper, query, arg, alreadySanitized,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := db.cachedQuery(ctx, q, args)
			return wrapRows(rows, err, db.Mapper, db.unsafe)
		})
}

func (tx *Tx) namedQuerySanitized(ctx context.Context, query string, arg any, alreadySanitized bool) (*Rows, error) {
	return executeNamedSanitized(ctx, tx, tx.driverName, tx.Mapper, query, arg, alreadySanitized,
		func(ctx context.Context, q string, args []any) (*Rows, error) {
			rows, err := tx.SQLTx.QueryContext(ctx, q, args...)
			return wrapRows(rows, err, tx.Mapper, tx.unsafe)
		})
}

// NamedQuery binds a named query and then runs Query on the result using the
// provided Ext (Tx, DB).  It works with both structs and with
// map[string]any types. For *DB/*Tx the hook contract at the top of this
// file applies; for other Ext implementations hooks, if any, run inside
// their Queryx at the positional stage.
func NamedQuery(e Ext, query string, arg any) (*Rows, error) {
	switch v := e.(type) {
	case *DB:
		return v.NamedQuery(query, arg)
	case *Tx:
		return v.NamedQuery(query, arg)
	}
	query, err := SanitizeQuery(query, arg)
	if err != nil {
		return nil, err
	}
	q, args, err := bindNamedQuery(BindType(e.DriverName()), query, arg, mapperFor(e))
	if err != nil {
		return nil, err
	}
	return e.Queryx(q, args...)
}

// NamedExec uses BindStruct to get a query executable by the driver and
// then runs Exec on the result.
func NamedExec(e Ext, query string, arg any) (sql.Result, error) {
	switch v := e.(type) {
	case *DB:
		return v.NamedExec(query, arg)
	case *Tx:
		return v.NamedExec(query, arg)
	}
	query, err := SanitizeQuery(query, arg)
	if err != nil {
		return nil, err
	}
	q, args, err := bindNamedQuery(BindType(e.DriverName()), query, arg, mapperFor(e))
	if err != nil {
		return nil, err
	}
	return e.Exec(q, args...)
}

var InReg = regexp.MustCompile(`(?i)\bIN\s*(?:\(\s*((:\w+)|(\?))\s*\)|(:\w+))`)

// NamedIn expands slice values in the named argument (map or struct),
// returning rows. IN placeholders inside string literals or comments are
// not expanded.
func NamedIn(e Ext, query string, arg any) (*Rows, error) {
	return NamedQuery(e, query, arg)
}

// prepareNamedInQuery expands IN (:name) slice values. It is retained with
// its original signature for benchmarks; execution paths use
// prepareNamedInQueryMapper so struct arguments and errors are handled.
func prepareNamedInQuery(query string, args any) (string, any) {
	q, a, _ := prepareNamedInQueryMapper(query, args, mapper())
	return q, a
}

type inPlaceholder struct {
	start, end int // span of :name in the query
	name       string
	direct     bool // IN :name without parentheses
}

// findInPlaceholders lexically finds IN (:name[, :name...]) and IN :name
// placeholders outside literals, identifiers, comments and dollar quotes.
func findInPlaceholders(query string) []inPlaceholder {
	var found []inPlaceholder
	for i := 0; i < len(query); {
		if end, ok := skipSQLText(query, i); ok {
			i = end
			continue
		}
		if !hasKeywordAt(query, i, "IN") || (i > 0 && query[i-1] == '.') {
			i++
			continue
		}
		j := skipSpaceAndComments(query, i+2)
		if j < len(query) && query[j] == ':' && isNamedIdentStart(query, j+1) {
			end := scanNamedIdent(query, j+1)
			found = append(found, inPlaceholder{start: j, end: end, name: query[j+1 : end], direct: true})
			i = end
			continue
		}
		if j >= len(query) || query[j] != '(' {
			i += 2
			continue
		}
		// Inside the parens must be only :name placeholders separated by
		// commas; anything else (subquery, ?, literals) is left alone.
		k := j + 1
		var placeholders []inPlaceholder
		valid := true
		for {
			k = skipSpaceAndComments(query, k)
			if k < len(query) && query[k] == ')' && len(placeholders) > 0 {
				break
			}
			if k >= len(query) || query[k] != ':' || !isNamedIdentStart(query, k+1) {
				valid = false
				break
			}
			end := scanNamedIdent(query, k+1)
			placeholders = append(placeholders, inPlaceholder{start: k, end: end, name: query[k+1 : end]})
			k = skipSpaceAndComments(query, end)
			if k < len(query) && query[k] == ',' {
				k++
				continue
			}
			if k < len(query) && query[k] == ')' {
				break
			}
			valid = false
			break
		}
		if valid {
			found = append(found, placeholders...)
		}
		i = j + 1
	}
	return found
}

func skipSpaceAndComments(s string, i int) int {
	for i < len(s) {
		if s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n' {
			i++
			continue
		}
		if s[i] == '-' || s[i] == '/' || s[i] == '#' {
			if end, ok := skipSQLText(s, i); ok {
				i = end
				continue
			}
		}
		break
	}
	return i
}

// sliceValueForIn returns the elements of a slice/array argument value.
// []byte and strings are scalar driver values, not IN lists.
func sliceValueForIn(value any) (reflect.Value, bool) {
	if value == nil {
		return reflect.Value{}, false
	}
	v := reflect.ValueOf(value)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return reflect.Value{}, false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
		return reflect.Value{}, false
	}
	if v.Type().Elem().Kind() == reflect.Uint8 {
		return reflect.Value{}, false
	}
	return v, true
}

// prepareNamedInQueryMapper expands slice-valued IN placeholders for map and
// struct arguments alike. The returned argument is a map copy when expansion
// happened (the caller's map/struct is never mutated); otherwise the
// original argument is returned unchanged.
func prepareNamedInQueryMapper(query string, arg any, m *reflectx.Mapper) (string, any, error) {
	if !mayContainIN(query) {
		return query, arg, nil
	}
	placeholders := findInPlaceholders(query)
	if len(placeholders) == 0 {
		return query, arg, nil
	}
	if err := validateNamedArg(arg); err != nil {
		return query, arg, nil // bindNamedMapper reports it properly
	}
	if v, _ := derefNamedValue(arg); v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		return query, arg, nil // bindArray VALUES expansion, not IN
	}

	mapArg, isMap := convertMapStringInterface(arg)
	lookup := func(name string) (any, bool) {
		if isMap {
			value, ok := mapArg[name]
			return value, ok
		}
		values, err := bindAnyArgs([]string{name}, arg, m)
		if err != nil || len(values) == 0 {
			return nil, false
		}
		return values[0], true
	}

	type replacement struct {
		span inPlaceholder
		text string
	}
	var replacements []replacement
	expandedByName := make(map[string]string)
	var expandedArgs map[string]any
	generatedPrefix := ""
	generatedIndex := 0

	ensureExpandedArgs := func() {
		if expandedArgs != nil {
			return
		}
		expandedArgs = make(map[string]any)
		if isMap {
			for name, value := range mapArg {
				expandedArgs[name] = value
			}
			return
		}
		// Struct: materialise every named parameter so the map binds the
		// whole query. Missing fields stay missing and error at bind time.
		_, names, _ := compileNamedQueryPos(query, QUESTION)
		for _, name := range names {
			if _, done := expandedArgs[name]; done {
				continue
			}
			if value, ok := lookup(name); ok {
				expandedArgs[name] = value
			}
		}
	}

	for _, ph := range placeholders {
		if text, done := expandedByName[ph.name]; done {
			if ph.direct {
				text = "(" + text + ")"
			}
			replacements = append(replacements, replacement{ph, text})
			continue
		}
		value, ok := lookup(ph.name)
		if !ok {
			continue
		}
		slice, isSlice := sliceValueForIn(value)
		if !isSlice {
			continue
		}
		ensureExpandedArgs()
		var text string
		if slice.Len() == 0 {
			// Portable empty IN: matches no rows on every driver,
			// unlike the invalid IN ().
			text = "SELECT NULL WHERE 1=0"
		} else {
			if generatedPrefix == "" {
				generatedPrefix = namedInGeneratedPrefix(query, expandedArgs)
			}
			var keyReplace strings.Builder
			for i := 0; i < slice.Len(); i++ {
				if i > 0 {
					keyReplace.WriteByte(',')
				}
				name := generatedPrefix + strconv.Itoa(generatedIndex)
				generatedIndex++
				keyReplace.WriteByte(':')
				keyReplace.WriteString(name)
				expandedArgs[name] = slice.Index(i).Interface()
			}
			text = keyReplace.String()
		}
		expandedByName[ph.name] = text
		if ph.direct {
			text = "(" + text + ")"
		}
		replacements = append(replacements, replacement{ph, text})
	}
	if len(replacements) == 0 {
		return query, arg, nil
	}
	var out strings.Builder
	out.Grow(len(query) + 64)
	last := 0
	for _, r := range replacements {
		out.WriteString(query[last:r.span.start])
		out.WriteString(r.text)
		last = r.span.end
	}
	out.WriteString(query[last:])
	return out.String(), expandedArgs, nil
}

func namedInGeneratedPrefix(query string, args map[string]any) string {
	prefix := "__squealx_in_"
	for {
		conflict := strings.Contains(query, ":"+prefix)
		if !conflict {
			for name := range args {
				if strings.HasPrefix(name, prefix) {
					conflict = true
					break
				}
			}
		}
		if !conflict {
			return prefix
		}
		prefix += "_"
	}
}
