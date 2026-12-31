package squealx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Added Filters allows passing extra conditions to filter related data.
type Relation struct {
	With                 string         // related table name or nested path, e.g. "books.comments"
	LocalField           string         // current table field used in join condition
	RelatedField         string         // related table field used in join condition
	JoinTable            string         // optional join (intermediate) table
	JoinWithLocalField   string         // field in join table that relates to current table
	JoinWithRelatedField string         // field in join table that relates to related table
	Filters              map[string]any // optional filter conditions for the relation
}

type repository[T any] struct {
	db               *DB
	table            string
	primaryKey       string
	preloadRelations []Relation // added preload field
	preloadPaths     [][]string
}

const preloadKeyBatchSize = 500

var ErrRepositoryCursorPreload = errors.New("squealx: repository cursor does not support relation preloads")
var ErrRepositoryCursorUnsupported = errors.New("squealx: repository does not support streaming cursors")
var ErrPreloadedCursorPool = errors.New("squealx: streaming relation preloads require at least two open connections")

// MaxPreloadedCursorBatchSize caps PreloadedCursorConfig.BatchSize. A batch
// buffers that many parent rows plus their relations in memory, so an
// unbounded caller value is a memory-exhaustion footgun; larger values are
// rejected, not silently clamped.
const MaxPreloadedCursorBatchSize = 5000

// PreloadedCursorConfig controls the row limit and parent batch size used by
// streaming repository preloads. BatchSize zero selects the default of 500
// and must not exceed MaxPreloadedCursorBatchSize.
//
// Pool requirement: the parent cursor holds one connection open while each
// batch's relation queries run on another, so streaming preloads require
// MaxOpenConns == 0 (unlimited) or >= 2; MaxOpenConns == 1 is rejected with
// ErrPreloadedCursorPool instead of deadlocking. Under concurrent load use
// >= 3 so unrelated work cannot starve the relation queries. Non-streaming
// preloads (First/Find/All) finish the parent query first and have no such
// requirement.
type PreloadedCursorConfig struct {
	Cursor    CursorConfig
	BatchSize int
}

func validatePreloadedCursorPool(db *DB, relations []Relation) error {
	if len(relations) == 0 {
		return nil
	}
	if db == nil {
		return errors.New("squealx: nil repository database")
	}
	if db.Stats().MaxOpenConnections == 1 {
		return fmt.Errorf("%w: set MaxOpenConns to 0 (unlimited) or at least 2 (3+ under concurrent load)", ErrPreloadedCursorPool)
	}
	return nil
}

type configuredRepositoryCursor[T any] interface {
	FindCursorConfig(context.Context, map[string]any, CursorConfig) (*Cursor[T], error)
}

type rawRepositoryCursor[T any] interface {
	RawCursorConfig(context.Context, string, CursorConfig, ...any) (*Cursor[T], error)
}

type preloadedRepositoryCursor[T any] interface {
	FindPreloadedCursorWithConfig(context.Context, map[string]any, PreloadedCursorConfig) (*PreloadedCursor[T], error)
}

// FindCursor streams rows from a repository that supports cursor reads. The
// optional capability keeps existing custom Repository implementations source
// compatible while the built-in repository provides bounded-memory reads.
func FindCursor[T any](ctx context.Context, repo Repository[T], cond map[string]any) (*Cursor[T], error) {
	return FindCursorConfig(ctx, repo, cond, CursorConfig{})
}

// FindCursorConfig streams a repository query with cursor limits such as
// MaxRows. Cursor support remains optional for custom Repository
// implementations.
func FindCursorConfig[T any](ctx context.Context, repo Repository[T], cond map[string]any, config CursorConfig) (*Cursor[T], error) {
	cursorRepo, ok := repo.(configuredRepositoryCursor[T])
	if !ok {
		return nil, ErrRepositoryCursorUnsupported
	}
	return cursorRepo.FindCursorConfig(ctx, cond, config)
}

// RawCursor streams rows from an allowlisted repository raw query.
func RawCursor[T any](ctx context.Context, repo Repository[T], query string, args ...any) (*Cursor[T], error) {
	return RawCursorConfig(ctx, repo, query, CursorConfig{}, args...)
}

// RawCursorConfig streams an allowlisted repository raw query with cursor
// limits such as MaxRows. Custom Repository implementations may opt in by
// providing RawCursorConfig.
func RawCursorConfig[T any](ctx context.Context, repo Repository[T], query string, config CursorConfig, args ...any) (*Cursor[T], error) {
	cursorRepo, ok := repo.(rawRepositoryCursor[T])
	if !ok {
		return nil, ErrRepositoryCursorUnsupported
	}
	return cursorRepo.RawCursorConfig(ctx, query, config, args...)
}

// FindPreloadedCursor streams repository rows with relation preloads assembled
// in bounded parent batches.
func FindPreloadedCursor[T any](ctx context.Context, repo Repository[T], cond map[string]any) (*PreloadedCursor[T], error) {
	return FindPreloadedCursorConfig(ctx, repo, cond, CursorConfig{})
}

// FindPreloadedCursorConfig streams preloaded repository rows with cursor
// limits such as MaxRows. Parent rows are buffered in batches to keep memory
// bounded while avoiding one related query per parent row.
func FindPreloadedCursorConfig[T any](ctx context.Context, repo Repository[T], cond map[string]any, config CursorConfig) (*PreloadedCursor[T], error) {
	return FindPreloadedCursorWithConfig(ctx, repo, cond, PreloadedCursorConfig{Cursor: config})
}

// FindPreloadedCursorWithConfig streams preloaded repository rows with a
// configurable parent batch size and cursor row limit.
func FindPreloadedCursorWithConfig[T any](ctx context.Context, repo Repository[T], cond map[string]any, config PreloadedCursorConfig) (*PreloadedCursor[T], error) {
	cursorRepo, ok := repo.(preloadedRepositoryCursor[T])
	if !ok {
		return nil, ErrRepositoryCursorUnsupported
	}
	return cursorRepo.FindPreloadedCursorWithConfig(ctx, cond, config)
}

func New[T any](db *DB, table, primaryKey string) Repository[T] {
	return &repository[T]{db: db, table: table, primaryKey: primaryKey}
}

func (r *repository[T]) getQueryParams(ctx context.Context) QueryParams {
	if ctx == nil {
		return QueryParams{}
	}
	if queryParams, ok := ctx.Value(queryParamsContextKey{}).(QueryParams); ok {
		return queryParams
	}
	queryParams, ok := ctx.Value("query_params").(QueryParams)
	if !ok {
		return QueryParams{}
	}
	return queryParams
}

func (r *repository[T]) GetDB() *DB {
	return r.db
}

// Refactored Preload accepts a relation and optional filter args.
// If a filter map is provided as the first arg, set it into relation.Filters.
func (r *repository[T]) Preload(relation Relation, args ...any) Repository[T] {
	if len(args) > 0 {
		if cond, ok := args[0].(map[string]any); ok {
			relation.Filters = cloneMap(cond)
		}
	} else if relation.Filters != nil {
		relation.Filters = cloneMap(relation.Filters)
	}
	next := *r
	next.preloadRelations = append(append([]Relation(nil), r.preloadRelations...), relation)
	next.preloadPaths = append(append([][]string(nil), r.preloadPaths...), strings.Split(relation.With, "."))
	return &next
}

func relationKey(value any) any {
	value = normalizeKeyValue(value)
	if number, ok := value.(float64); ok {
		if math.IsNaN(number) {
			return fmt.Sprintf("%T:%v", value, value)
		}
		if !math.IsInf(number, 0) && math.Trunc(number) == number && number >= math.MinInt64 && number < math.MaxInt64 {
			value = int64(number)
		}
	}
	if value == nil || reflect.TypeOf(value).Comparable() {
		return value
	}
	return fmt.Sprintf("%T:%v", value, value)
}

func namedArgs(params map[string]any) []any {
	if len(params) == 0 {
		return nil
	}
	return []any{params}
}

func forEachRelationBatch(ctx context.Context, db *DB, query string, params map[string]any, keys []any, visit func(map[string]any) error) error {
	for start := 0; start < len(keys); start += preloadKeyBatchSize {
		end := min(start+preloadKeyBatchSize, len(keys))
		batchParams := make(map[string]any, len(params))
		for key, value := range params {
			batchParams[key] = value
		}
		batchParams["keys"] = keys[start:end]

		cursor, err := NamedQueryCursor[map[string]any](ctx, db, query, batchParams)
		if err != nil {
			return err
		}
		if err := consumeCursor(cursor, visit); err != nil {
			return err
		}
	}
	return nil
}

func consumeCursor[T any](cursor *Cursor[T], visit func(T) error) (returnErr error) {
	defer func() {
		returnErr = joinCloseError(returnErr, cursor.Close())
	}()
	for cursor.Next() {
		if err := visit(cursor.Copy()); err != nil {
			return err
		}
	}
	return cursor.Err()
}

func (r *repository[T]) preloadData(ctx context.Context, data []map[string]any) ([]map[string]any, error) {
	for i, rel := range r.preloadRelations {
		var path []string
		if i < len(r.preloadPaths) {
			path = r.preloadPaths[i]
		}
		if path == nil {
			path = strings.Split(rel.With, ".")
		}
		if err := validateRelationWithPath(rel, path); err != nil {
			return nil, err
		}
		// If the relation's With string contains a dot, handle deep nesting.
		if len(path) > 1 {
			if err := r.preloadDeep(ctx, data, path, rel); err != nil {
				return nil, err
			}
			continue
		}
		// ...existing base preload code...
		keySet := make(map[any]any, len(data))
		for _, rec := range data {
			if val, ok := mapValue(rec, rel.LocalField); ok {
				keySet[relationKey(val)] = val
			}
		}
		if len(keySet) == 0 {
			continue
		}
		keys := make([]any, 0, len(keySet))
		for _, value := range keySet {
			keys = append(keys, value)
		}

		params := map[string]any{"keys": keys}
		var query string
		if rel.JoinTable != "" {
			query = fmt.Sprintf(
				"SELECT jt.%s AS local_key, r.* FROM %s r "+
					"JOIN %s jt ON r.%s = jt.%s "+
					"WHERE jt.%s IN (:keys)",
				strings.ToLower(rel.JoinWithLocalField),
				strings.ToLower(rel.With),
				rel.JoinTable,
				strings.ToLower(rel.RelatedField),
				strings.ToLower(rel.JoinWithRelatedField),
				strings.ToLower(rel.JoinWithLocalField),
			)
		} else {
			query = fmt.Sprintf(
				"SELECT * FROM %s WHERE %s IN (:keys)",
				strings.ToLower(rel.With),
				strings.ToLower(rel.RelatedField),
			)
		}
		// Append additional filtering if defined. Filter parameters are
		// prefixed and deduplicated against the reserved "keys" parameter.
		if rel.Filters != nil {
			whereClause, filterParams, err := buildWhereClauseTaken(rel.Filters, "__filter_", map[string]bool{"keys": true})
			if err != nil {
				return nil, err
			}
			if whereClause != "" {
				query += " AND " + whereClause
			}
			for k, v := range filterParams {
				params[k] = v
			}
		}
		mapping := make(map[any][]map[string]any, len(keySet))
		if err := forEachRelationBatch(ctx, r.db, query, params, keys, func(rrec map[string]any) error {
			var keyVal any
			if rel.JoinTable != "" {
				keyVal, _ = mapValue(rrec, "local_key")
			} else {
				keyVal, _ = mapValue(rrec, rel.RelatedField)
			}
			key := relationKey(keyVal)
			mapping[key] = append(mapping[key], rrec)
			return nil
		}); err != nil {
			return nil, err
		}
		for i, rec := range data {
			var lookupKey any
			var ok bool
			lookupKey, ok = mapValue(rec, rel.LocalField)
			if !ok {
				data[i][strings.ToLower(rel.With)] = []map[string]any{}
				continue
			}
			data[i][strings.ToLower(rel.With)] = mapping[relationKey(lookupKey)]
		}
	}
	return data, nil
}

// preloadDeep recursively preloads nested relations.
// path is the slice of relation names e.g. ["books","comments","..."]
func (r *repository[T]) preloadDeep(ctx context.Context, data []map[string]any, path []string, rel Relation) error {
	if err := validateRelationPath(path); err != nil {
		return err
	}
	// path[0] is the parent field that already exists in data.
	currentKey := strings.ToLower(path[0])
	if len(path) < 2 {
		return nil
	}
	nextTable := strings.ToLower(path[1])

	// Gather keys from the already loaded parent relation.
	keysSet := make(map[any]any, len(data))
	for _, rec := range data {
		val, ok := mapValue(rec, currentKey)
		if !ok {
			continue
		}
		// Expect a slice of map[string]any.
		children, ok := val.([]map[string]any)
		if !ok {
			continue
		}
		for _, child := range children {
			if val, ok := mapValue(child, rel.LocalField); ok {
				keysSet[relationKey(val)] = val
			}
		}
	}
	if len(keysSet) == 0 {
		return nil
	}
	keys := make([]any, 0, len(keysSet))
	for _, value := range keysSet {
		keys = append(keys, value)
	}
	params := map[string]any{"keys": keys}
	// Build query for the next level.
	baseQuery := fmt.Sprintf("SELECT * FROM %s WHERE %s IN (:keys)", nextTable, strings.ToLower(rel.RelatedField))
	if rel.Filters != nil {
		whereClause, filterParams, err := buildWhereClauseTaken(rel.Filters, "__filter_", map[string]bool{"keys": true})
		if err != nil {
			return err
		}
		if whereClause != "" {
			baseQuery += " AND " + whereClause
		}
		for k, v := range filterParams {
			params[k] = v
		}
	}
	// Group fetched rows by the relatedField.
	mapping := make(map[any][]map[string]any, len(keysSet))
	if err := forEachRelationBatch(ctx, r.db, baseQuery, params, keys, func(row map[string]any) error {
		val, _ := mapValue(row, rel.RelatedField)
		key := relationKey(val)
		mapping[key] = append(mapping[key], row)
		return nil
	}); err != nil {
		return err
	}
	// Attach the fetched rows to each child record.
	for _, rec := range data {
		val, ok := mapValue(rec, currentKey)
		if !ok {
			continue
		}
		children, ok := val.([]map[string]any)
		if !ok {
			continue
		}
		for _, child := range children {
			val, ok := mapValue(child, rel.LocalField)
			if !ok {
				child[nextTable] = []map[string]any{}
				continue
			}
			key := relationKey(val)
			child[nextTable] = mapping[key]
		}
	}
	// If there are more nested levels, recurse.
	if len(path) > 2 {
		for _, rec := range data {
			val, ok := mapValue(rec, currentKey)
			if !ok {
				continue
			}
			children, ok := val.([]map[string]any)
			if !ok {
				continue
			}
			for _, child := range children {
				if nextData, ok := child[nextTable].([]map[string]any); ok {
					if err := r.preloadDeep(ctx, nextData, path[1:], rel); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (r *repository[T]) First(ctx context.Context, cond map[string]any) (T, error) {
	var rt T
	queryParams := r.getQueryParams(ctx)
	query, params, err := r.buildQuery(cond, queryParams)
	if err != nil {
		return rt, err
	}

	// fetch single record
	rt, err = SelectTypedContext[T](ctx, r.db, query, namedArgs(params)...)
	if err != nil {
		return rt, err
	}

	if len(r.preloadRelations) > 0 {
		loaded, err := r.preloadRows(ctx, []T{rt})
		if err != nil {
			return rt, err
		}
		return loaded[0], nil
	}
	return rt, nil
}

// preloadRows converts rows to maps by direct reflection (no JSON
// round-trip, so int64/time.Time/[]byte keep their types), attaches the
// configured relations, and converts back.
func (r *repository[T]) preloadRows(ctx context.Context, rows []T) ([]T, error) {
	var records []map[string]any
	if len(rows) > 0 {
		records = make([]map[string]any, 0, len(rows))
	}
	for _, item := range rows {
		rec, err := toMap(item)
		if err != nil {
			return nil, fmt.Errorf("preload: conversion to map failed: %w", err)
		}
		records = append(records, rec)
	}
	loaded, err := r.preloadData(ctx, records)
	if err != nil {
		return nil, err
	}
	var out []T
	if len(loaded) > 0 {
		out = make([]T, 0, len(loaded))
	}
	for _, m := range loaded {
		var converted T
		if err := fromMap(m, &converted); err != nil {
			return nil, fmt.Errorf("preload: conversion from map failed: %w", err)
		}
		out = append(out, converted)
	}
	return out, nil
}

func (r *repository[T]) Find(ctx context.Context, cond map[string]any) ([]T, error) {
	var rt []T
	queryParams := r.getQueryParams(ctx)
	query, params, err := r.buildQuery(cond, queryParams)
	if err != nil {
		return rt, err
	}

	rt, err = SelectTypedContext[[]T](ctx, r.db, query, namedArgs(params)...)
	if err != nil {
		return rt, err
	}
	if len(r.preloadRelations) > 0 {
		return r.preloadRows(ctx, rt)
	}
	return rt, nil
}

// FindCursor returns a pull-based cursor for the repository query. It applies
// the same context query parameters and conditions as Find while keeping only
// the current row in memory. Relation preloads are rejected because they
// require buffering or would otherwise introduce an N+1 query pattern.
func (r *repository[T]) FindCursor(ctx context.Context, cond map[string]any) (*Cursor[T], error) {
	return r.FindCursorConfig(ctx, cond, CursorConfig{})
}

// FindCursorConfig returns a bounded, pull-based cursor for the repository
// query. Relation preloads are rejected because they require buffering or
// would otherwise introduce an N+1 query pattern.
func (r *repository[T]) FindCursorConfig(ctx context.Context, cond map[string]any, config CursorConfig) (*Cursor[T], error) {
	if r == nil || r.db == nil {
		return nil, errors.New("squealx: nil repository database")
	}
	if len(r.preloadRelations) > 0 {
		return nil, ErrRepositoryCursorPreload
	}
	query, params, err := r.buildQuery(cond, r.getQueryParams(ctx))
	if err != nil {
		return nil, err
	}
	if len(params) == 0 {
		return QueryCursorConfig[T](ctx, r.db, config, query)
	}
	return NamedQueryCursorConfig[T](ctx, r.db, config, query, params)
}

func (r *repository[T]) FindPreloadedCursorConfig(ctx context.Context, cond map[string]any, config CursorConfig) (*PreloadedCursor[T], error) {
	return r.FindPreloadedCursorWithConfig(ctx, cond, PreloadedCursorConfig{Cursor: config})
}

func (r *repository[T]) FindPreloadedCursorWithConfig(ctx context.Context, cond map[string]any, options PreloadedCursorConfig) (*PreloadedCursor[T], error) {
	if r == nil || r.db == nil {
		return nil, errors.New("squealx: nil repository database")
	}
	if err := options.Cursor.validate(); err != nil {
		return nil, err
	}
	if options.BatchSize < 0 {
		return nil, fmt.Errorf("%w: preload batch size cannot be negative", ErrInvalidCursorConfig)
	}
	if options.BatchSize > MaxPreloadedCursorBatchSize {
		return nil, fmt.Errorf("%w: preload batch size %d exceeds maximum %d", ErrInvalidCursorConfig, options.BatchSize, MaxPreloadedCursorBatchSize)
	}
	batchSize := options.BatchSize
	if batchSize == 0 {
		batchSize = preloadKeyBatchSize
	}
	if err := validatePreloadedCursorPool(r.db, r.preloadRelations); err != nil {
		return nil, err
	}
	query, params, err := r.buildQuery(cond, r.getQueryParams(ctx))
	if err != nil {
		return nil, err
	}
	var source *Cursor[T]
	if len(params) == 0 {
		source, err = QueryCursorConfig[T](ctx, r.db, options.Cursor, query)
	} else {
		source, err = NamedQueryCursorConfig[T](ctx, r.db, options.Cursor, query, params)
	}
	if err != nil {
		return nil, err
	}
	return &PreloadedCursor[T]{ctx: ctx, repo: r, source: source, batchSize: batchSize}, nil
}

func (r *repository[T]) Count(ctx context.Context, cond map[string]any) (int64, error) {
	queryParams := r.getQueryParams(ctx)
	query, params, err := r.buildQuery(cond, queryParams, true)
	if err != nil {
		return 0, err
	}
	data, err := SelectTypedContext[map[string]any](ctx, r.db, query, namedArgs(params)...)
	if err != nil || data == nil {
		return 0, err
	}
	// Drivers return COUNT(*) as int64, uint64, float64, or []byte text
	// depending on the engine; accept every numeric shape.
	switch count := data["total_rows"].(type) {
	case int:
		return int64(count), nil
	case int8:
		return int64(count), nil
	case int16:
		return int64(count), nil
	case int32:
		return int64(count), nil
	case int64:
		return count, nil
	case uint:
		return int64(count), nil
	case uint8:
		return int64(count), nil
	case uint16:
		return int64(count), nil
	case uint32:
		return int64(count), nil
	case uint64:
		if count > math.MaxInt64 {
			return 0, fmt.Errorf("squealx: count %d overflows int64", count)
		}
		return int64(count), nil
	case float32:
		return int64(count), nil
	case float64:
		return int64(count), nil
	case []byte:
		return strconv.ParseInt(strings.TrimSpace(string(count)), 10, 64)
	case string:
		return strconv.ParseInt(strings.TrimSpace(count), 10, 64)
	}
	return 0, fmt.Errorf("squealx: cannot query count, unexpected total_rows type %T", data["total_rows"])
}

func (r *repository[T]) All(ctx context.Context) ([]T, error) {
	var rt []T
	queryParams := r.getQueryParams(ctx)
	query, params, err := r.buildQuery(nil, queryParams)
	if err != nil {
		return rt, err
	}

	rt, err = SelectTypedContext[[]T](ctx, r.db, query, namedArgs(params)...)
	if err != nil {
		return rt, err
	}

	if len(r.preloadRelations) > 0 {
		return r.preloadRows(ctx, rt)
	}
	return rt, nil
}

func (r *repository[T]) Paginate(ctx context.Context, paging Paging, condition ...map[string]any) PaginatedResponse {
	var rt []T
	queryParams := r.getQueryParams(ctx)
	var cond map[string]any
	if len(condition) > 0 {
		cond = condition[0]
	}
	query, params, err := r.buildQuery(cond, queryParams)
	if err != nil {
		return PaginatedResponse{Error: err}
	}
	return PaginateContext(ctx, r.db, query, &rt, paging, params)
}

func (r *repository[T]) PaginateRaw(ctx context.Context, paging Paging, query string, condition ...map[string]any) PaginatedResponse {
	var rt []T
	query, err := r.resolveRawQuery(ctx, query)
	if err != nil {
		return PaginatedResponse{Error: err}
	}
	return PaginateContext(ctx, r.db, query, &rt, paging, condition...)
}

// Create inserts one row. A struct inserts every mapped column, including
// zero values (see CreateFields); tag autoincrement/defaulted columns
// `db:"id,omitempty"` to leave them to the database. A map inserts its
// entries as written. Generated/RETURNING columns are written back into a
// struct pointer or map by direct assignment.
func (r *repository[T]) Create(ctx context.Context, data any) error {
	queryParams := r.getQueryParams(ctx)
	if hook, ok := data.(BeforeCreateHook); ok {
		if err := hook.BeforeCreate(r.db); err != nil {
			return err
		}
	}
	query, values, plain, err := r.buildInsertQueryDetailed(data, queryParams)
	if err != nil {
		return err
	}
	if plain {
		// Fast path: placeholders are the column names, so bind and scan
		// RETURNING directly through data (struct pointer or map) with no
		// intermediate map. Zero columns are in the SQL, so they bind too.
		if err := r.db.ExecWithReturnContext(ctx, query, execReturnArgs(data)); err != nil {
			return err
		}
	} else if err := r.execWithWriteBack(ctx, query, values, data, false); err != nil {
		return err
	}
	if hook, ok := data.(AfterCreateHook); ok {
		if err := hook.AfterCreate(r.db); err != nil {
			return err
		}
	}
	return nil
}

// Update writes the given columns for rows matching condition (required).
// data may be a map (entries as written, zero values included), a struct or
// struct pointer (DirtyFields semantics: zero fields mean "not set"), or
// the result of UpdateFields for explicit zero writes. QueryParams
// IncludeZero/Fields also force named struct columns. RETURNING columns are
// written back into a struct pointer or map.
func (r *repository[T]) Update(ctx context.Context, data any, condition map[string]any) error {
	queryParams := r.getQueryParams(ctx)
	if hook, ok := data.(BeforeUpdateHook); ok {
		if err := hook.BeforeUpdate(r.db); err != nil {
			return err
		}
	}
	query, args, err := r.buildUpdateQuery(data, condition, queryParams)
	if err != nil {
		return err
	}
	if err := r.execWithWriteBack(ctx, query, args, data, true); err != nil {
		return err
	}
	if hook, ok := data.(AfterUpdateHook); ok {
		if err := hook.AfterUpdate(r.db); err != nil {
			return err
		}
	}
	return nil
}

// Delete removes rows matching data as a condition: a map as written, or a
// struct via DirtyFields (zero fields need includezero/WhereFields). At
// least one condition is required; whole-table deletes are refused.
func (r *repository[T]) Delete(ctx context.Context, data any) error {
	query, params, err := r.buildDeleteQuery(data)
	if err != nil {
		return err
	}
	if hook, ok := data.(BeforeDeleteHook); ok {
		if err := hook.BeforeDelete(r.db); err != nil {
			return err
		}
	}
	if err := r.execWithWriteBack(ctx, query, params, data, false); err != nil {
		return err
	}
	if hook, ok := data.(AfterDeleteHook); ok {
		if err := hook.AfterDelete(r.db); err != nil {
			return err
		}
	}
	return nil
}

// execWithWriteBack executes a named write whose bound parameters are
// values, then writes RETURNING/fetched columns back into data (struct
// pointer or map) by direct reflection — no JSON round-trip, so types such
// as int64, time.Time and []byte survive. Bound parameter names that are
// not columns (where_*, encoded names) are never written back. A struct
// value (non-pointer) cannot be mutated and is left alone.
// filterBound is set for Update, whose where_* condition parameters must
// not be written back over same-named columns. Create/Delete parameters
// are column names already, so their result map assigns directly.
func (r *repository[T]) execWithWriteBack(ctx context.Context, query string, values map[string]any, data any, filterBound bool) error {
	args := values
	if args == nil {
		args = map[string]any{}
	}
	var bound map[string]bool
	if filterBound {
		bound = make(map[string]bool, len(args))
		for name := range args {
			bound[name] = true
		}
	}
	if err := r.db.ExecWithReturnContext(ctx, query, &args); err != nil {
		return err
	}
	if !filterBound {
		return assignMapTo(data, args)
	}
	writeBack := make(map[string]any, len(args))
	for name, value := range args {
		if bound[name] && !isColumnName(data, name) {
			continue
		}
		writeBack[name] = value
	}
	return assignMapTo(data, writeBack)
}

// execReturnArgs returns data in the pointer form ExecWithReturnContext
// binds from and scans RETURNING into.
func execReturnArgs(data any) any {
	switch d := data.(type) {
	case map[string]any:
		return &d
	case *map[string]any:
		return d
	}
	if v := reflect.ValueOf(data); v.IsValid() && v.Kind() == reflect.Ptr {
		return data
	}
	return &data
}

// isColumnName reports whether name is a mapped column of data (or a map
// key already present), distinguishing SET/INSERT parameters from
// condition parameters such as where_name.
func isColumnName(data any, name string) bool {
	switch d := data.(type) {
	case map[string]any:
		_, ok := d[name]
		return ok
	case *map[string]any:
		if d == nil {
			return false
		}
		_, ok := (*d)[name]
		return ok
	}
	v, err := structValueOf(data)
	if err != nil {
		return false
	}
	for _, f := range structColumns(v.Type()) {
		if f.name == name {
			return true
		}
	}
	return false
}

func (r *repository[T]) SoftDelete(ctx context.Context, condition map[string]any) error {
	data := map[string]any{"deleted_at": time.Now()}
	return r.Update(ctx, data, condition)
}

func (r *repository[T]) Raw(ctx context.Context, query string, args ...any) ([]T, error) {
	resolved, err := r.resolveRawQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	query = resolved
	return SelectTypedContext[[]T](ctx, r.db, query, args...)
}

// RawCursorConfig streams an allowlisted raw repository query without
// collecting the full result slice.
func (r *repository[T]) RawCursorConfig(ctx context.Context, query string, config CursorConfig, args ...any) (*Cursor[T], error) {
	if r == nil || r.db == nil {
		return nil, errors.New("squealx: nil repository database")
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	resolved, err := r.resolveRawQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	return QueryCursorConfig[T](ctx, r.db, config, resolved, args...)
}

func (r *repository[T]) RawExec(ctx context.Context, query string, args any) error {
	resolved, err := r.resolveRawQuery(ctx, query)
	if err != nil {
		return err
	}
	query = resolved
	return r.db.ExecWithReturnContext(ctx, query, args)
}

func (r *repository[T]) resolveRawQuery(ctx context.Context, query string) (string, error) {
	queryParams := r.getQueryParams(ctx)
	if resolved, ok := queryParams.AllowedRaw[query]; ok {
		return resolved, nil
	}
	if queryParams.AllowUnsafeRawSQL {
		return query, nil
	}
	return "", fmt.Errorf("raw query %q is not allowlisted", query)
}

func (r *repository[T]) getTableName() string {
	var t T
	switch t := any(t).(type) {
	case Entity:
		return t.TableName()
	}
	return r.table
}

func (r *repository[T]) buildQuery(condition map[string]any, queryParams QueryParams, isCount ...bool) (string, map[string]any, error) {
	tableName := r.getTableName()
	if err := validateIdentifier(tableName); err != nil {
		return "", nil, err
	}
	count := len(isCount) > 0 && isCount[0]
	fields := "*"
	if len(queryParams.Fields) > 0 {
		selectedFields, err := resolveColumns(queryParams.Fields, queryParams)
		if err != nil {
			return "", nil, err
		}
		fields = strings.Join(selectedFields, ", ")
	} else if len(queryParams.Except) > 0 {
		if _, err := resolveColumns(queryParams.Except, queryParams); err != nil {
			return "", nil, err
		}
		allFields := getAllColumns[T]()
		fields = strings.Join(excludeFieldsSlice(allFields, queryParams.Except), ", ")
	}
	joins, err := resolveSQLFragments("join", queryParams.Join, queryParams.AllowedJoins, queryParams.AllowUnsafeRawSQL)
	if err != nil {
		return "", nil, err
	}
	whereClause := ""
	params := map[string]any{}
	if condition != nil {
		whereClause, params, err = buildWhereClause(condition)
		if err != nil {
			return "", nil, err
		}
	}
	groupBy := ""
	if len(queryParams.GroupBy) > 0 {
		resolved, err := resolveColumns(queryParams.GroupBy, queryParams)
		if err != nil {
			return "", nil, err
		}
		groupBy = strings.Join(resolved, ", ")
	}
	having := ""
	if queryParams.Having != "" {
		having, err = resolveSQLFragment("having", queryParams.Having, queryParams.AllowedHaving, queryParams.AllowUnsafeRawSQL)
		if err != nil {
			return "", nil, err
		}
	}

	// A grouped count counts groups, not rows: COUNT(*) over a GROUP BY
	// query returns one row per group, so wrap it. Sort/limit/offset never
	// apply to a count (an OFFSET would discard the single result row).
	if count && (groupBy != "" || having != "") {
		inner := "SELECT 1 FROM " + tableName
		if len(joins) > 0 {
			inner += " " + strings.Join(joins, " ")
		}
		if whereClause != "" {
			inner += " WHERE " + whereClause
		}
		if groupBy != "" {
			inner += " GROUP BY " + groupBy
		}
		if having != "" {
			inner += " HAVING " + having
		}
		return "SELECT COUNT(*) as total_rows FROM (" + inner + ") AS count_query", params, nil
	}

	var query string
	if count {
		query = "SELECT COUNT(*) as total_rows FROM " + tableName
	} else {
		query = "SELECT " + fields + " FROM " + tableName
	}
	if len(joins) > 0 {
		query += " " + strings.Join(joins, " ")
	}
	if whereClause != "" {
		query += " WHERE " + whereClause
	}
	if groupBy != "" {
		query += " GROUP BY " + groupBy
	}
	if having != "" {
		query += " HAVING " + having
	}
	if count {
		return query, params, nil
	}
	if queryParams.Sort.Field != "" {
		sortField, err := resolveColumn(queryParams.Sort.Field, queryParams)
		if err != nil {
			return "", nil, err
		}
		sortDir := strings.ToUpper(queryParams.Sort.Dir)
		if sortDir != "ASC" && sortDir != "DESC" {
			sortDir = "ASC"
		}
		query += " ORDER BY " + sortField + " " + sortDir
	}
	if queryParams.Limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", queryParams.Limit)
	}
	if queryParams.Offset > 0 {
		query += fmt.Sprintf(" OFFSET %d", queryParams.Offset)
	}
	return query, params, nil
}

func (r *repository[T]) buildInsertQuery(data any, queryParams QueryParams) (string, map[string]any, error) {
	query, values, _, err := r.buildInsertQueryDetailed(data, queryParams)
	return query, values, err
}

// buildInsertQueryDetailed also reports whether every placeholder is the
// plain column name (no qualified/encoded parameter names).
func (r *repository[T]) buildInsertQueryDetailed(data any, queryParams QueryParams) (string, map[string]any, bool, error) {
	tableName := r.getTableName()
	if err := validateIdentifier(tableName); err != nil {
		return "", nil, false, err
	}
	// Create inserts every mapped column, zero values included; only
	// omitempty-tagged zero fields are left to the database.
	fields, err := CreateFields(data)
	if err != nil {
		return "", nil, false, err
	}
	if len(queryParams.Fields) > 0 {
		// An explicitly listed column is inserted even when omitempty
		// would have dropped its zero value.
		for _, name := range queryParams.Fields {
			if _, ok := fields[name]; !ok {
				if extra, err := selectFields(data, name); err == nil {
					fields[name] = extra[name]
				}
			}
		}
		fields = filterFields(fields, queryParams.Fields)
	} else if len(queryParams.Except) > 0 {
		fields = excludeFields(fields, queryParams.Except)
	}
	if len(fields) == 0 {
		return "", nil, false, errors.New("insert requires at least one field")
	}
	columns := sortedStringKeys(fields)
	for _, col := range columns {
		if err := validateIdentifier(col); err != nil {
			return "", nil, false, err
		}
	}
	paramKeys := columns
	values := make(map[string]any, len(columns))
	plain := true
	for _, col := range columns {
		if parameterName("", col) != col {
			plain = false
			break
		}
	}
	if plain {
		for _, col := range columns {
			values[col] = fields[col]
		}
	} else {
		paramKeys = make([]string, len(columns))
		used := make(map[string]bool, len(columns))
		for i, col := range columns {
			paramKeys[i] = uniqueParamName(parameterName("", col), used)
			values[paramKeys[i]] = fields[col]
		}
	}
	shapeKey := "insert\x00" + tableName + "\x00" + strings.Join(columns, "\x00")
	query := cachedShapeSQL(shapeKey, func() string {
		placeholders := make([]string, len(columns))
		for i := range columns {
			placeholders[i] = ":" + paramKeys[i]
		}
		return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
			tableName, strings.Join(columns, ", "), strings.Join(placeholders, ", "))
	})
	return query, values, plain, nil
}

// DefaultBulkInsertChunkSize is the row count CreateMany batches into a
// single multi-row INSERT when chunkSize <= 0. It keeps generated SQL and
// bound-parameter counts well under MySQL's max_allowed_packet and
// Postgres's per-statement parameter limit for typical row widths.
const DefaultBulkInsertChunkSize = 500

// MaxBulkInsertChunkSize caps CreateMany's chunkSize. Larger values are
// rejected: one statement binds chunkSize*columns parameters and builds
// proportionally large SQL, so an unbounded value is a footgun, not a
// tuning knob. Split the input and call CreateMany per slice instead.
const MaxBulkInsertChunkSize = 1000

// maxBulkInsertParams bounds bound parameters per bulk statement, below
// Postgres's 65535 limit with headroom.
const maxBulkInsertParams = 60000

func bulkChunkSize(chunkSize int) (int, error) {
	if chunkSize <= 0 {
		return DefaultBulkInsertChunkSize, nil
	}
	if chunkSize > MaxBulkInsertChunkSize {
		return 0, fmt.Errorf("squealx: bulk insert chunk size %d exceeds maximum %d", chunkSize, MaxBulkInsertChunkSize)
	}
	return chunkSize, nil
}

// buildBulkInsertQuery builds a single multi-row
// "INSERT INTO t (cols...) VALUES (...), (...), ..." statement for rows,
// which must all resolve to the same set of columns (see
// rowFieldsForBulkInsert).
func (r *repository[T]) buildBulkInsertQuery(rows []any, queryParams QueryParams) (string, map[string]any, error) {
	tableName := r.getTableName()
	if err := validateIdentifier(tableName); err != nil {
		return "", nil, err
	}
	if len(rows) == 0 {
		return "", nil, errors.New("bulk insert requires at least one row")
	}

	var columns []string
	rowFields := make([]map[string]any, len(rows))
	for i, row := range rows {
		fields, err := rowFieldsForBulkInsert(row)
		if err != nil {
			return "", nil, fmt.Errorf("bulk insert row %d: %w", i, err)
		}
		if len(queryParams.Fields) > 0 {
			fields = filterFields(fields, queryParams.Fields)
		} else if len(queryParams.Except) > 0 {
			fields = excludeFields(fields, queryParams.Except)
		}
		if len(fields) == 0 {
			return "", nil, fmt.Errorf("bulk insert row %d: requires at least one field", i)
		}
		cols := sortedStringKeys(fields)
		if columns == nil {
			columns = cols
			for _, col := range columns {
				if err := validateIdentifier(col); err != nil {
					return "", nil, err
				}
			}
		} else if !equalStringSlices(columns, cols) {
			return "", nil, fmt.Errorf(
				"bulk insert requires every row to set the same columns; row %d has %v, expected %v", i, cols, columns)
		}
		rowFields[i] = fields
	}
	if len(rows)*len(columns) > maxBulkInsertParams {
		return "", nil, fmt.Errorf("squealx: bulk insert of %d rows x %d columns exceeds %d bound parameters; reduce chunkSize",
			len(rows), len(columns), maxBulkInsertParams)
	}

	// Parameter names are deduplicated across the whole statement: column
	// a_1 in row 0 and column a in row 1 would otherwise both bind :a_1.
	paramKeys := make([][]string, len(rows))
	used := make(map[string]bool, len(rows)*len(columns))
	args := make(map[string]any, len(rows)*len(columns))
	for i, fields := range rowFields {
		paramKeys[i] = make([]string, len(columns))
		for j, col := range columns {
			base := parameterName("", col) + "_" + strconv.Itoa(i)
			paramKeys[i][j] = uniqueParamName(base, used)
			args[paramKeys[i][j]] = fields[col]
		}
	}
	shapeKey := "bulk\x00" + tableName + "\x00" + strconv.Itoa(len(rows)) + "\x00" + strings.Join(columns, "\x00")
	query := cachedShapeSQL(shapeKey, func() string {
		valueGroups := make([]string, len(rows))
		for i := range rows {
			placeholders := make([]string, len(columns))
			for j := range columns {
				placeholders[j] = ":" + paramKeys[i][j]
			}
			valueGroups[i] = "(" + strings.Join(placeholders, ", ") + ")"
		}
		return fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
			tableName, strings.Join(columns, ", "), strings.Join(valueGroups, ", "))
	})
	return query, args, nil
}

// CreateMany inserts data in batches of up to chunkSize rows using one
// multi-row INSERT statement per batch (chunkSize <= 0 uses
// DefaultBulkInsertChunkSize, values above MaxBulkInsertChunkSize are
// rejected), instead of the one-row-per-round-trip behavior of Create.
// Every row must set the same columns (see rowFieldsForBulkInsert); rows
// may be structs, pointers to structs, or map[string]any/*map[string]any,
// but a given call's rows should be homogeneous. All mapped struct columns
// are inserted, zero values included.
//
// Atomicity: each batch is a single statement and therefore atomic, but
// CreateMany as a whole is NOT: if batch 3 of 5 fails, batches 1-2 stay
// committed. Use CreateManyAtomic when the whole input must land or none
// of it.
//
// Unlike Create, CreateMany does not fetch generated IDs (e.g. AUTO_INCREMENT)
// back into the input rows — the same trade-off JDBC/Slick batch inserts make.
// Callers needing generated keys back should re-query after the insert.
func (r *repository[T]) CreateMany(ctx context.Context, data []any, chunkSize int) error {
	return r.createMany(ctx, data, chunkSize, false)
}

// AtomicRepository is the optional capability for all-or-nothing bulk
// inserts. It is separate from Repository so existing custom
// implementations stay source-compatible.
type AtomicRepository[T any] interface {
	CreateManyAtomic(ctx context.Context, data []any, chunkSize int) error
}

// CreateManyAtomic is CreateMany inside a single transaction: either every
// batch commits or none does. BeforeCreate hooks run before the
// transaction begins and AfterCreate hooks after it commits, so a hook
// failure never leaves a half-applied insert behind (an AfterCreate failure
// is reported but the rows are committed).
func (r *repository[T]) CreateManyAtomic(ctx context.Context, data []any, chunkSize int) error {
	return r.createMany(ctx, data, chunkSize, true)
}

// CreateManyAtomic inserts data atomically when repo supports it.
func CreateManyAtomic[T any](ctx context.Context, repo Repository[T], data []any, chunkSize int) error {
	atomicRepo, ok := repo.(AtomicRepository[T])
	if !ok {
		return errors.New("squealx: repository does not support atomic bulk insert")
	}
	return atomicRepo.CreateManyAtomic(ctx, data, chunkSize)
}

func (r *repository[T]) createMany(ctx context.Context, data []any, chunkSize int, atomic bool) error {
	if len(data) == 0 {
		return nil
	}
	chunkSize, err := bulkChunkSize(chunkSize)
	if err != nil {
		return err
	}
	if r.db == nil {
		return errors.New("squealx: nil repository database")
	}
	queryParams := r.getQueryParams(ctx)

	if !atomic {
		for start := 0; start < len(data); start += chunkSize {
			end := min(start+chunkSize, len(data))
			chunk := data[start:end]
			for _, row := range chunk {
				if hook, ok := row.(BeforeCreateHook); ok {
					if err := hook.BeforeCreate(r.db); err != nil {
						return err
					}
				}
			}
			query, args, err := r.buildBulkInsertQuery(chunk, queryParams)
			if err != nil {
				return err
			}
			if _, err := r.db.NamedExecContext(ctx, query, args); err != nil {
				return err
			}
			for _, row := range chunk {
				if hook, ok := row.(AfterCreateHook); ok {
					if err := hook.AfterCreate(r.db); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}

	// Atomic mode runs BeforeCreate hooks (which may mutate rows) and
	// builds every statement up front, so a shape or hook error cannot
	// leave earlier batches behind.
	for _, row := range data {
		if hook, ok := row.(BeforeCreateHook); ok {
			if err := hook.BeforeCreate(r.db); err != nil {
				return err
			}
		}
	}
	type batch struct {
		query string
		args  map[string]any
	}
	var batches []batch
	for start := 0; start < len(data); start += chunkSize {
		end := min(start+chunkSize, len(data))
		query, args, err := r.buildBulkInsertQuery(data[start:end], queryParams)
		if err != nil {
			return err
		}
		batches = append(batches, batch{query: query, args: args})
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	for _, b := range batches {
		if _, err := tx.NamedExecContext(ctx, b.query, b.args); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, row := range data {
		if hook, ok := row.(AfterCreateHook); ok {
			if err := hook.AfterCreate(r.db); err != nil {
				return err
			}
		}
	}
	return nil
}

// equalStringSlices reports whether a and b contain the same elements in the
// same order (both are built by sortedStringKeys, so order is deterministic
// for equal sets).
func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (r *repository[T]) buildDeleteQuery(condition any) (string, map[string]any, error) {
	tableName := r.getTableName()
	if err := validateIdentifier(tableName); err != nil {
		return "", nil, err
	}
	var whereClause string
	params := make(map[string]any)
	if condition != nil {
		condClause, condParams, err := buildWhereClause(condition)
		if err != nil {
			return "", nil, err
		}
		whereClause += condClause
		for k, v := range condParams {
			params[k] = v
		}
	}
	if strings.TrimSpace(whereClause) == "" {
		return "", nil, errors.New("delete requires at least one condition")
	}
	query := fmt.Sprintf("DELETE FROM %s WHERE %s", tableName, whereClause)
	return query, params, nil
}

func (r *repository[T]) buildUpdateQuery(data any, condition map[string]any, queryParams QueryParams) (string, map[string]any, error) {
	tableName := r.getTableName()
	if err := validateIdentifier(tableName); err != nil {
		return "", nil, err
	}
	// Map entries are written as given (zero values included); struct
	// fields use DirtyFields, with IncludeZero/Fields forcing named
	// columns so a struct can also write zero values.
	fields, err := DirtyFields(data)
	if err != nil {
		return "", nil, fmt.Errorf("invalid data type for update query: %T: %w", data, err)
	}
	for _, name := range queryParams.IncludeZero {
		extra, err := selectFields(data, name)
		if err != nil {
			return "", nil, err
		}
		fields[name] = extra[name]
	}
	delete(fields, r.getPrimaryKey())
	if len(queryParams.Fields) > 0 {
		for _, name := range queryParams.Fields {
			if _, ok := fields[name]; !ok {
				if extra, err := selectFields(data, name); err == nil {
					fields[name] = extra[name]
				}
			}
		}
		fields = filterFields(fields, queryParams.Fields)
		delete(fields, r.getPrimaryKey())
	} else if len(queryParams.Except) > 0 {
		fields = excludeFields(fields, queryParams.Except)
	}
	if len(fields) == 0 {
		return "", nil, errors.New("update requires at least one field")
	}
	columns := sortedStringKeys(fields)
	for _, col := range columns {
		if err := validateIdentifier(col); err != nil {
			return "", nil, err
		}
		if str, ok := fields[col].(string); ok && strings.HasPrefix(str, ExprPrefix) {
			return "", nil, errors.New("ExprPrefix is disabled for raw updates; use squealx.Expr with trusted application SQL")
		}
		if expr, ok := fields[col].(SQLExpression); ok && strings.TrimSpace(string(expr)) == "" {
			return "", nil, errors.New("empty SQL expression")
		}
	}
	// SET parameter names first; WHERE names are deduplicated against them
	// so a.b vs a_b vs a where_ column can never overwrite a bound value.
	paramKeys := make([]string, len(columns))
	used := make(map[string]bool, len(columns))
	values := make(map[string]any, len(columns)+len(condition))
	for i, col := range columns {
		if _, isExpr := fields[col].(SQLExpression); isExpr {
			continue
		}
		paramKeys[i] = uniqueParamName(parameterName("", col), used)
		values[paramKeys[i]] = fields[col]
	}
	whereClause := ""
	if condition != nil {
		condClause, condParams, err := buildWhereClauseTaken(condition, "where_", used)
		if err != nil {
			return "", nil, err
		}
		whereClause = condClause
		for k, v := range condParams {
			values[k] = v
		}
	}
	if strings.TrimSpace(whereClause) == "" {
		return "", nil, errors.New("update requires at least one condition")
	}
	var shape strings.Builder
	shape.WriteString("update\x00")
	shape.WriteString(tableName)
	shape.WriteByte(0)
	for _, col := range columns {
		shape.WriteString(col)
		if expr, isExpr := fields[col].(SQLExpression); isExpr {
			shape.WriteByte('e')
			shape.WriteString(string(expr))
		}
		shape.WriteByte(0)
	}
	shape.WriteString(whereClause)
	query := cachedShapeSQL(shape.String(), func() string {
		setClauses := make([]string, len(columns))
		for i, col := range columns {
			if expr, isExpr := fields[col].(SQLExpression); isExpr {
				setClauses[i] = col + " = " + string(expr)
			} else {
				setClauses[i] = col + " = :" + paramKeys[i]
			}
		}
		return fmt.Sprintf("UPDATE %s SET %s WHERE %s", tableName, strings.Join(setClauses, ", "), whereClause)
	})
	return query, values, nil
}

func (r *repository[T]) getPrimaryKey() string {
	var t T
	switch t := any(t).(type) {
	case Entity:
		return t.PrimaryKey()
	default:
		return r.primaryKey
	}
}

// toMap converts a row to map[string]any by direct reflection. Keys are
// column names (db tag, options stripped); a differing json tag name is
// added as an alias so relation LocalField lookups work either way. Values
// keep their Go types — the previous JSON round-trip turned int64 into
// float64, time.Time into a string, and []byte into base64.
func toMap(v any) (map[string]any, error) {
	switch value := v.(type) {
	case map[string]any:
		return cloneMap(value), nil
	case *map[string]any:
		if value == nil {
			return nil, nil
		}
		return cloneMap(*value), nil
	}
	rv, err := structValueOf(v)
	if err != nil {
		return nil, err
	}
	cols := structColumns(rv.Type())
	m := make(map[string]any, len(cols))
	for _, f := range cols {
		m[f.name] = rv.Field(f.index).Interface()
	}
	for _, f := range cols {
		if f.jsonName != "" && f.jsonName != "-" && f.jsonName != f.name {
			if _, exists := m[f.jsonName]; !exists {
				m[f.jsonName] = m[f.name]
			}
		}
	}
	return m, nil
}

// fromMap assigns a row map into dest (struct pointer or map) by direct
// reflection, converting numeric/string/[]byte/time values as needed and
// expanding []map[string]any relation rows into slices of structs.
func fromMap(m map[string]any, dest any) error {
	switch target := dest.(type) {
	case *map[string]any:
		if target == nil {
			return errors.New("preload: nil map destination")
		}
		normalizePreloadedMap(m)
		*target = m
		return nil
	case **map[string]any:
		if target == nil {
			return errors.New("preload: nil map destination")
		}
		normalizePreloadedMap(m)
		copyOfMap := m
		*target = &copyOfMap
		return nil
	}
	return assignMapTo(dest, m)
}

// assignMapTo writes map entries into a struct pointer or map destination.
// Unknown keys are ignored (RETURNING * may carry columns the struct does
// not model); a non-pointer struct is left unchanged.
func assignMapTo(dest any, m map[string]any) error {
	switch target := dest.(type) {
	case map[string]any:
		for k, v := range m {
			target[k] = v
		}
		return nil
	case *map[string]any:
		if target == nil {
			return errors.New("squealx: nil map destination")
		}
		if *target == nil {
			*target = make(map[string]any, len(m))
		}
		for k, v := range m {
			(*target)[k] = v
		}
		return nil
	}
	rv := reflect.ValueOf(dest)
	if !rv.IsValid() || rv.Kind() != reflect.Ptr || rv.IsNil() {
		return nil
	}
	elem := rv.Elem()
	if elem.Kind() == reflect.Ptr {
		if elem.IsNil() {
			elem.Set(reflect.New(elem.Type().Elem()))
		}
		elem = elem.Elem()
	}
	if elem.Kind() != reflect.Struct {
		return nil
	}
	for _, f := range structColumns(elem.Type()) {
		value, ok := mapValue(m, f.name)
		if !ok && f.jsonName != "" && f.jsonName != "-" {
			value, ok = mapValue(m, f.jsonName)
		}
		if !ok {
			continue
		}
		field := elem.Field(f.index)
		if !field.CanSet() {
			continue
		}
		if err := assignValue(field, value); err != nil {
			return fmt.Errorf("squealx: assign column %q: %w", f.name, err)
		}
	}
	return nil
}

// assignValue sets dst from a driver/map value with the conversions a row
// map actually contains: integer/float widths, string<->[]byte, bool,
// time.Time (or its text form), pointers, slices of structs from
// []map[string]any, and nil.
func assignValue(dst reflect.Value, value any) error {
	if value == nil {
		dst.Set(reflect.Zero(dst.Type()))
		return nil
	}
	src := reflect.ValueOf(value)
	if src.Type().AssignableTo(dst.Type()) {
		dst.Set(src)
		return nil
	}
	if dst.Kind() == reflect.Ptr {
		elem := reflect.New(dst.Type().Elem())
		if err := assignValue(elem.Elem(), value); err != nil {
			return err
		}
		dst.Set(elem)
		return nil
	}
	if dst.Kind() == reflect.Interface && dst.NumMethod() == 0 {
		dst.Set(src)
		return nil
	}
	// Relation rows arrive as []map[string]any; expand into []Struct,
	// []*Struct, or []any as the field declares.
	if rows, ok := value.([]map[string]any); ok && dst.Kind() == reflect.Slice {
		slice := reflect.MakeSlice(dst.Type(), len(rows), len(rows))
		for i, row := range rows {
			if err := assignValue(slice.Index(i), row); err != nil {
				return err
			}
		}
		dst.Set(slice)
		return nil
	}
	if row, ok := value.(map[string]any); ok {
		switch dst.Kind() {
		case reflect.Struct:
			return assignMapTo(dst.Addr().Interface(), row)
		case reflect.Map:
			if dst.Type().Key().Kind() == reflect.String {
				m := reflect.MakeMapWithSize(dst.Type(), len(row))
				for k, v := range row {
					elem := reflect.New(dst.Type().Elem()).Elem()
					if err := assignValue(elem, v); err != nil {
						return err
					}
					m.SetMapIndex(reflect.ValueOf(k), elem)
				}
				dst.Set(m)
				return nil
			}
		}
	}
	if dst.Kind() == reflect.Slice && src.Kind() == reflect.Slice && src.Type().Elem().Kind() != reflect.Uint8 {
		slice := reflect.MakeSlice(dst.Type(), src.Len(), src.Len())
		for i := 0; i < src.Len(); i++ {
			if err := assignValue(slice.Index(i), src.Index(i).Interface()); err != nil {
				return err
			}
		}
		dst.Set(slice)
		return nil
	}
	if dst.Type() == reflect.TypeOf(time.Time{}) {
		switch v := value.(type) {
		case time.Time:
			dst.Set(reflect.ValueOf(v))
			return nil
		case string:
			for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02 15:04:05", "2006-01-02"} {
				if parsed, err := time.Parse(layout, v); err == nil {
					dst.Set(reflect.ValueOf(parsed))
					return nil
				}
			}
			return fmt.Errorf("cannot parse %q as time.Time", v)
		case []byte:
			return assignValue(dst, string(v))
		}
	}
	switch dst.Kind() {
	case reflect.String:
		switch v := value.(type) {
		case string:
			dst.SetString(v)
			return nil
		case []byte:
			dst.SetString(string(v))
			return nil
		}
	case reflect.Slice:
		if dst.Type().Elem().Kind() == reflect.Uint8 {
			if str, ok := value.(string); ok {
				dst.Set(reflect.ValueOf([]byte(str)).Convert(dst.Type()))
				return nil
			}
		}
	case reflect.Bool:
		switch v := value.(type) {
		case bool:
			dst.SetBool(v)
			return nil
		case int64:
			dst.SetBool(v != 0)
			return nil
		case string:
			parsed, err := strconv.ParseBool(v)
			if err != nil {
				return err
			}
			dst.SetBool(parsed)
			return nil
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if n, ok := toInt64(value); ok {
			if dst.OverflowInt(n) {
				return fmt.Errorf("value %d overflows %s", n, dst.Type())
			}
			dst.SetInt(n)
			return nil
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if n, ok := toInt64(value); ok && n >= 0 {
			if dst.OverflowUint(uint64(n)) {
				return fmt.Errorf("value %d overflows %s", n, dst.Type())
			}
			dst.SetUint(uint64(n))
			return nil
		}
	case reflect.Float32, reflect.Float64:
		if f, ok := toFloat64(value); ok {
			dst.SetFloat(f)
			return nil
		}
	}
	if src.Type().ConvertibleTo(dst.Type()) && src.Kind() == dst.Kind() {
		dst.Set(src.Convert(dst.Type()))
		return nil
	}
	return fmt.Errorf("cannot assign %T to %s", value, dst.Type())
}

func toInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		return int64(v), v <= math.MaxInt64
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		return int64(v), v <= math.MaxInt64
	case float32:
		return int64(v), true
	case float64:
		return int64(v), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
		return n, err == nil
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func toFloat64(value any) (float64, bool) {
	switch v := value.(type) {
	case float32:
		return float64(v), true
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return f, err == nil
	case []byte:
		f, err := strconv.ParseFloat(strings.TrimSpace(string(v)), 64)
		return f, err == nil
	}
	if n, ok := toInt64(value); ok {
		return float64(n), true
	}
	return 0, false
}

func mapValue(m map[string]any, key string) (any, bool) {
	if val, ok := m[key]; ok {
		return val, true
	}
	lower := strings.ToLower(key)
	if val, ok := m[lower]; ok {
		return val, true
	}
	for k, val := range m {
		if strings.EqualFold(k, key) {
			return val, true
		}
	}
	return nil, false
}

func resolveColumns(columns []string, queryParams QueryParams) ([]string, error) {
	resolved := make([]string, 0, len(columns))
	for _, column := range columns {
		value, err := resolveColumn(column, queryParams)
		if err != nil {
			return nil, err
		}
		resolved = append(resolved, value)
	}
	return resolved, nil
}

func resolveColumn(column string, queryParams QueryParams) (string, error) {
	if resolved, ok := queryParams.AllowedFields[column]; ok {
		return resolved, nil
	}
	if len(queryParams.AllowedFields) > 0 {
		return "", fmt.Errorf("field %q is not allowlisted", column)
	}
	if err := validateIdentifier(column); err != nil {
		return "", err
	}
	return column, nil
}

func resolveSQLFragments(kind string, keys []string, allowed map[string]string, allowUnsafe bool) ([]string, error) {
	fragments := make([]string, 0, len(keys))
	for _, key := range keys {
		fragment, err := resolveSQLFragment(kind, key, allowed, allowUnsafe)
		if err != nil {
			return nil, err
		}
		fragments = append(fragments, fragment)
	}
	return fragments, nil
}

func resolveSQLFragment(kind, key string, allowed map[string]string, allowUnsafe bool) (string, error) {
	if fragment, ok := allowed[key]; ok {
		return fragment, nil
	}
	if allowUnsafe {
		return key, nil
	}
	return "", fmt.Errorf("%s %q is not allowlisted", kind, key)
}

func validateRelation(rel Relation) error {
	return validateRelationWithPath(rel, strings.Split(rel.With, "."))
}

func validateRelationWithPath(rel Relation, path []string) error {
	if err := validateRelationPath(path); err != nil {
		return err
	}
	for _, identifier := range []string{rel.LocalField, rel.RelatedField} {
		if err := validateIdentifier(identifier); err != nil {
			return err
		}
	}
	if rel.JoinTable != "" {
		for _, identifier := range []string{rel.JoinTable, rel.JoinWithLocalField, rel.JoinWithRelatedField} {
			if err := validateIdentifier(identifier); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateRelationPath(path []string) error {
	for _, part := range path {
		if err := validateIdentifier(part); err != nil {
			return err
		}
	}
	return nil
}
