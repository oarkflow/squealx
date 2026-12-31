package squealx

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/oarkflow/squealx/utils/xstrings"
)

// NotNullCondition is the typed condition sentinel for "column IS NOT NULL".
// Use it as a condition value:
//
//	repo.Find(ctx, map[string]any{"email": squealx.NotNull})
//
// Before v0.1.0 NotNull was the string "__NOTNULL__", which collided with a
// genuine column value of that string. The string is now an ordinary value
// compared with "=", so existing code that stored the literal in a variable
// of type string must switch to this sentinel.
type NotNullCondition struct{ _ *notNullMarker }
type notNullMarker struct{}

// NotNull marks a condition column as IS NOT NULL.
var NotNull = NotNullCondition{}

// IsNotNull is an alias for NotNull.
var IsNotNull = NotNull

// NullCondition is the typed condition sentinel for "column IS NULL".
// A nil condition value means the same thing.
type NullCondition struct{ _ *nullMarker }
type nullMarker struct{}

// IsNull marks a condition column as IS NULL.
var IsNull = NullCondition{}

// ExprPrefix was the legacy string prefix for raw SQL fragments. It remains
// only so the builders can reject it with a helpful error; use Expr instead.
const ExprPrefix = "__EXPR__"

// structColumnField describes one exported, non-skipped struct field's
// resolved column name, cached per reflect.Type so DirtyFields/getAllColumns
// never need to re-read struct tags or re-derive snake_case names after the
// first call for a given type.
//
// db tag grammar: `db:"column[,option...]"`. Options:
//   - omitempty: omit the column when the field is the zero value, even in
//     CreateFields (single-row Create). Use it for autoincrement keys and
//     database-defaulted columns.
//   - includezero: include the column even when zero in DirtyFields-based
//     paths (struct Update, struct conditions), where zero fields are
//     otherwise treated as "not set".
//
// `db:"-"` skips the field. `db:",omitempty"` keeps the snake_case name.
type structColumnField struct {
	index       int
	name        string
	jsonName    string
	omitEmpty   bool
	includeZero bool
}

var structColumnCache sync.Map // map[reflect.Type][]structColumnField

// structColumns returns the cached column metadata for t (a struct type),
// computing and storing it on first use.
func structColumns(t reflect.Type) []structColumnField {
	if v, ok := structColumnCache.Load(t); ok {
		return v.([]structColumnField)
	}
	fields := make([]structColumnField, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		fieldType := t.Field(i)
		if fieldType.PkgPath != "" {
			continue
		}
		name, omitEmpty, includeZero := parseDBTag(fieldType.Tag.Get("db"))
		if name == "-" {
			continue
		}
		if name == "" {
			name = xstrings.ToSnakeCase(fieldType.Name)
		}
		jsonName := strings.Split(fieldType.Tag.Get("json"), ",")[0]
		fields = append(fields, structColumnField{
			index: i, name: name, jsonName: jsonName,
			omitEmpty: omitEmpty, includeZero: includeZero,
		})
	}
	v, _ := structColumnCache.LoadOrStore(t, fields)
	return v.([]structColumnField)
}

func parseDBTag(tag string) (name string, omitEmpty, includeZero bool) {
	if tag == "" {
		return "", false, false
	}
	parts := strings.Split(tag, ",")
	name = strings.TrimSpace(parts[0])
	for _, opt := range parts[1:] {
		switch strings.TrimSpace(opt) {
		case "omitempty":
			omitEmpty = true
		case "includezero":
			includeZero = true
		}
	}
	return name, omitEmpty, includeZero
}

// structValueOf dereferences u to a struct value or explains why it cannot.
func structValueOf(u any) (reflect.Value, error) {
	v := reflect.ValueOf(u)
	if !v.IsValid() {
		return v, errors.New("expected a non-nil struct or map")
	}
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return v, errors.New("expected a non-nil struct pointer")
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return v, fmt.Errorf("expected a struct or struct pointer, got %s", v.Kind())
	}
	return v, nil
}

func mapFieldsOf(u any) (map[string]any, bool, error) {
	switch u := u.(type) {
	case map[string]any:
		return cloneMap(u), true, nil
	case *map[string]any:
		if u == nil {
			return nil, true, errors.New("expected a non-nil map pointer")
		}
		return cloneMap(*u), true, nil
	}
	return nil, false, nil
}

// DirtyFields returns the columns a struct (or map) explicitly sets: for a
// map, every entry as given (including zero values); for a struct, every
// non-zero field plus zero fields tagged `db:"col,includezero"`. It is the
// field set used by struct Update and struct conditions, where a zero field
// cannot be distinguished from "not set". To write a zero value through a
// struct, tag the field includezero, use a pointer field, pass a map, or
// select the columns explicitly with UpdateFields/WhereFields.
func DirtyFields(u any) (map[string]any, error) {
	if fields, ok, err := mapFieldsOf(u); ok {
		return fields, err
	}
	v, err := structValueOf(u)
	if err != nil {
		return nil, err
	}
	setFields := make(map[string]any)
	for _, f := range structColumns(v.Type()) {
		field := v.Field(f.index)
		if f.includeZero || !field.IsZero() {
			setFields[f.name] = field.Interface()
		}
	}
	return setFields, nil
}

// CreateFields returns every mapped column of a struct, including zero
// values, except fields tagged `db:"col,omitempty"` whose value is zero
// (autoincrement keys, database defaults). For a map it returns the entries
// as given. Single-row repository Create uses CreateFields, so
// Create(&User{Name: "a", Age: 0}) inserts age = 0 instead of silently
// dropping the column and taking the database default.
func CreateFields(u any) (map[string]any, error) {
	if fields, ok, err := mapFieldsOf(u); ok {
		return fields, err
	}
	v, err := structValueOf(u)
	if err != nil {
		return nil, err
	}
	cols := structColumns(v.Type())
	out := make(map[string]any, len(cols))
	for _, f := range cols {
		field := v.Field(f.index)
		if f.omitEmpty && field.IsZero() {
			continue
		}
		out[f.name] = field.Interface()
	}
	return out, nil
}

// UpdateFields returns the columns to write in an UPDATE. With no field
// names it is DirtyFields (non-zero fields plus includezero-tagged ones).
// With names, exactly those columns are returned, including zero values:
//
//	fields, _ := squealx.UpdateFields(user, "age", "name")
//	repo.Update(ctx, fields, cond)
//
// Unknown column names are an error, never silently dropped.
func UpdateFields(u any, fields ...string) (map[string]any, error) {
	return selectFields(u, fields...)
}

// WhereFields is UpdateFields for conditions: with field names it returns
// exactly those columns (zero values included, so filtering on age = 0
// works from a struct); without names it is DirtyFields. A map condition
// already carries zero values as written and needs no helper.
func WhereFields(u any, fields ...string) (map[string]any, error) {
	return selectFields(u, fields...)
}

func selectFields(u any, fields ...string) (map[string]any, error) {
	if len(fields) == 0 {
		return DirtyFields(u)
	}
	all, err := CreateFields(u)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(fields))
	for _, name := range fields {
		value, ok := all[name]
		if !ok {
			// An omitempty zero column is still selectable explicitly.
			if v, verr := structValueOf(u); verr == nil {
				found := false
				for _, f := range structColumns(v.Type()) {
					if f.name == name {
						out[name] = v.Field(f.index).Interface()
						found = true
						break
					}
				}
				if found {
					continue
				}
			}
			return nil, fmt.Errorf("squealx: unknown column %q for %T", name, u)
		}
		out[name] = value
	}
	return out, nil
}

// rowFieldsForBulkInsert returns every column a bulk-insert row should set.
// A multi-row INSERT needs every row to supply the same column list, so
// omitempty is ignored here: all mapped columns are always present.
func rowFieldsForBulkInsert(u any) (map[string]any, error) {
	if fields, ok, err := mapFieldsOf(u); ok {
		return fields, err
	}
	v, err := structValueOf(u)
	if err != nil {
		return nil, err
	}
	cols := structColumns(v.Type())
	out := make(map[string]any, len(cols))
	for _, f := range cols {
		out[f.name] = v.Field(f.index).Interface()
	}
	return out, nil
}

func getAllColumns[T any]() []string {
	var t T
	tValue := reflect.TypeOf(t)
	if tValue == nil {
		return nil
	}
	if tValue.Kind() == reflect.Ptr {
		tValue = tValue.Elem()
	}
	if tValue.Kind() != reflect.Struct {
		return nil
	}
	fields := structColumns(tValue)
	columns := make([]string, len(fields))
	for i, f := range fields {
		columns[i] = f.name
	}
	return columns
}

func filterFields(fields map[string]any, allowed []string) map[string]any {
	filtered := make(map[string]any)
	for _, key := range allowed {
		if value, exists := fields[key]; exists {
			filtered[key] = value
		}
	}
	return filtered
}

func excludeFieldsSlice(fields []string, excluded []string) (f []string) {
	excludedSet := make(map[string]bool)
	for _, ex := range excluded {
		excludedSet[ex] = true
	}
	for _, key := range fields {
		if !excludedSet[key] {
			f = append(f, key)
		}
	}
	return
}

func excludeFields(fields map[string]any, excluded []string) map[string]any {
	filtered := make(map[string]any)
	excludedSet := make(map[string]bool)
	for _, ex := range excluded {
		excludedSet[ex] = true
	}
	for key, value := range fields {
		if !excludedSet[key] {
			filtered[key] = value
		}
	}
	return filtered
}

// GetFields returns every mapped column of an entity, including zero
// values, with db-tag options stripped from the column names.
func GetFields(entity any) (map[string]any, error) {
	if fields, ok, err := mapFieldsOf(entity); ok {
		if err != nil {
			return nil, errors.New("entity must be a non-nil map pointer")
		}
		return fields, nil
	}
	v, err := structValueOf(entity)
	if err != nil {
		return nil, errors.New("entity must be a struct")
	}
	cols := structColumns(v.Type())
	fields := make(map[string]any, len(cols))
	for _, f := range cols {
		fields[f.name] = v.Field(f.index).Interface()
	}
	return fields, nil
}

// --- query-shape cache -----------------------------------------------------
//
// Repository builders cache the SQL text (and parameter-name order) for a
// query shape: the sorted column/condition keys plus the kind of each
// condition value. Values are never part of the key. The cache is bounded;
// when it fills it is cleared wholesale rather than growing without limit.

const maxShapeCacheEntries = 1024

var (
	shapeCache     sync.Map // map[string]string
	shapeCacheSize atomic.Int64
)

func cachedShapeSQL(key string, build func() string) string {
	if v, ok := shapeCache.Load(key); ok {
		return v.(string)
	}
	sql := build()
	if shapeCacheSize.Add(1) > maxShapeCacheEntries {
		shapeCache.Clear()
		shapeCacheSize.Store(0)
	}
	actual, _ := shapeCache.LoadOrStore(key, sql)
	return actual.(string)
}

// --- WHERE clause ----------------------------------------------------------

// conditionKind classifies a condition value for SQL generation and for the
// shape-cache key.
type conditionKind byte

const (
	condScalar  conditionKind = 's'
	condIN      conditionKind = 'i'
	condNull    conditionKind = 'n'
	condNotNull conditionKind = 'N'
	condExpr    conditionKind = 'e'
)

// isINList reports whether a condition value expands to IN (...). Byte
// slices/arrays (blobs, json.RawMessage, [16]byte UUIDs) and driver.Valuer
// implementations are scalar column values, never IN lists.
func isINList(value any) bool {
	if value == nil {
		return false
	}
	if _, ok := value.(driver.Valuer); ok {
		return false
	}
	t := reflect.TypeOf(value)
	if t.Kind() != reflect.Slice && t.Kind() != reflect.Array {
		return false
	}
	if t.Elem().Kind() == reflect.Uint8 {
		return false
	}
	return true
}

func classifyCondition(value any) conditionKind {
	switch value.(type) {
	case nil, NullCondition, *NullCondition:
		return condNull
	case NotNullCondition, *NotNullCondition:
		return condNotNull
	case SQLExpression:
		return condExpr
	}
	if isINList(value) {
		return condIN
	}
	return condScalar
}

// buildWhereClause generates a WHERE clause from a condition struct or map.
// Map entries are used as written (zero values filter normally); struct
// conditions use DirtyFields, so zero fields need includezero, a pointer
// field, or WhereFields to participate.
func buildWhereClause(condition any) (string, map[string]any, error) {
	return buildWhereClauseWithPrefix(condition, "")
}

func buildWhereClauseWithPrefix(condition any, prefix string) (string, map[string]any, error) {
	return buildWhereClauseTaken(condition, prefix, nil)
}

// buildWhereClauseTaken additionally avoids parameter names already present
// in taken (e.g. UPDATE SET parameters), so a.b / a_b / where_a style keys
// can never overwrite each other's bound values.
func buildWhereClauseTaken(condition any, prefix string, taken map[string]bool) (string, map[string]any, error) {
	var fields map[string]any
	switch c := condition.(type) {
	case map[string]any:
		fields = c
	case *map[string]any:
		if c == nil {
			return "", nil, errors.New("condition map pointer must be non-nil")
		}
		fields = *c
	default:
		var err error
		fields, err = DirtyFields(condition)
		if err != nil {
			return "", nil, fmt.Errorf("expected map or struct for condition, got %T", condition)
		}
	}
	keys := sortedStringKeys(fields)
	kinds := make([]conditionKind, len(keys))
	for i, key := range keys {
		value := fields[key]
		if strings.HasPrefix(key, ExprPrefix) {
			return "", nil, errors.New("ExprPrefix is disabled for raw conditions; use squealx.Expr with trusted application SQL")
		}
		if str, ok := value.(string); ok && strings.HasPrefix(str, ExprPrefix) {
			return "", nil, errors.New("ExprPrefix is disabled for raw conditions; use squealx.Expr with trusted application SQL")
		}
		kinds[i] = classifyCondition(value)
		if kinds[i] == condExpr {
			if strings.TrimSpace(string(value.(SQLExpression))) == "" {
				return "", nil, errors.New("empty SQL expression")
			}
			continue
		}
		if err := validateIdentifier(key); err != nil {
			return "", nil, err
		}
		if kinds[i] == condIN && reflect.ValueOf(value).Len() == 0 {
			return "", nil, fmt.Errorf("empty slice for condition %q", key)
		}
	}

	// Parameter names are assigned deterministically in sorted-key order,
	// deduplicated against each other and against taken.
	paramKeys := make([]string, len(keys))
	used := make(map[string]bool, len(keys)+len(taken))
	for name := range taken {
		used[name] = true
	}
	for i, key := range keys {
		if kinds[i] == condNull || kinds[i] == condNotNull || kinds[i] == condExpr {
			continue
		}
		paramKeys[i] = uniqueParamName(parameterName(prefix, key), used)
	}

	shapeKey := whereShapeKey(prefix, keys, kinds, fields, taken)
	clause := cachedShapeSQL(shapeKey, func() string {
		var b strings.Builder
		for i, key := range keys {
			if i > 0 {
				b.WriteString(" AND ")
			}
			switch kinds[i] {
			case condExpr:
				b.WriteString(string(fields[key].(SQLExpression)))
			case condNull:
				b.WriteString(key)
				b.WriteString(" IS NULL")
			case condNotNull:
				b.WriteString(key)
				b.WriteString(" IS NOT NULL")
			case condIN:
				b.WriteString(key)
				b.WriteString(" IN (:")
				b.WriteString(paramKeys[i])
				b.WriteString(")")
			default:
				b.WriteString(key)
				b.WriteString(" = :")
				b.WriteString(paramKeys[i])
			}
		}
		return b.String()
	})

	params := make(map[string]any, len(keys))
	for i, key := range keys {
		if paramKeys[i] != "" {
			params[paramKeys[i]] = fields[key]
		}
	}
	return clause, params, nil
}

func whereShapeKey(prefix string, keys []string, kinds []conditionKind, fields map[string]any, taken map[string]bool) string {
	var b strings.Builder
	b.WriteString("where\x00")
	b.WriteString(prefix)
	b.WriteByte(0)
	if len(taken) > 0 {
		takenKeys := make([]string, 0, len(taken))
		for name := range taken {
			takenKeys = append(takenKeys, name)
		}
		sort.Strings(takenKeys)
		for _, name := range takenKeys {
			b.WriteString(name)
			b.WriteByte(1)
		}
	}
	b.WriteByte(0)
	for i, key := range keys {
		b.WriteString(key)
		b.WriteByte(byte(kinds[i]))
		if kinds[i] == condExpr {
			b.WriteString(string(fields[key].(SQLExpression)))
		}
		b.WriteByte(0)
	}
	return b.String()
}

func sortedStringKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// validateIdentifier accepts ident or schema.ident where each part is
// [A-Za-z_][A-Za-z0-9_]*. Hand-rolled: this runs per key per query and a
// regexp here was a measurable tax on every repository call.
func validateIdentifier(identifier string) error {
	if !isSafeIdentifier(identifier) {
		return fmt.Errorf("unsafe SQL identifier %q", identifier)
	}
	return nil
}

func isSafeIdentifier(s string) bool {
	if s == "" {
		return false
	}
	part := 0 // chars in current dotted part
	dots := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '.':
			if part == 0 || dots == 1 {
				return false
			}
			dots++
			part = 0
		case c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z':
			part++
		case c >= '0' && c <= '9':
			if part == 0 {
				return false
			}
			part++
		default:
			return false
		}
	}
	return part > 0
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// parameterName derives a named-parameter name from a column key. Plain
// identifiers pass through unchanged; anything else is encoded so distinct
// keys stay distinct before deduplication (a.b -> a_dot_b, a-b -> a_dash_b).
func parameterName(prefix, key string) string {
	plain := key != ""
	for i := 0; i < len(key) && plain; i++ {
		c := key[i]
		plain = c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
	}
	if plain {
		return prefix + key
	}
	var b strings.Builder
	b.WriteString(prefix)
	for i := 0; i < len(key); i++ {
		c := key[i]
		switch {
		case c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9':
			b.WriteByte(c)
		case c == '.':
			b.WriteString("_dot_")
		default:
			fmt.Fprintf(&b, "_x%02x_", c)
		}
	}
	name := b.String()
	if name == prefix {
		name += "param"
	}
	return name
}

// uniqueParamName returns base, or base_2, base_3, ... if already used, and
// records the result in used.
func uniqueParamName(base string, used map[string]bool) string {
	name := base
	for n := 2; used[name]; n++ {
		name = fmt.Sprintf("%s_%d", base, n)
	}
	used[name] = true
	return name
}
