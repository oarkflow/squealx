package squealx

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Query is a named SQL statement loaded from a SQL file.
type Query struct {
	Doc        string `json:"doc"`
	Name       string `json:"name"`
	Query      string `json:"query"`
	Connection string `json:"connection"`
	Source     string `json:"source"`
	Line       int    `json:"line"`
	Hash       string `json:"hash"`
}

// ChangeSet reports how a reload changed the loaded query registry.
type ChangeSet struct {
	Added   []string `json:"added"`
	Updated []string `json:"updated"`
	Removed []string `json:"removed"`
}

// Empty reports whether the reload left the registry untouched.
func (c *ChangeSet) Empty() bool {
	return c == nil || (len(c.Added) == 0 && len(c.Updated) == 0 && len(c.Removed) == 0)
}

func (c *ChangeSet) String() string {
	if c.Empty() {
		return "no changes"
	}
	var parts []string
	if len(c.Added) > 0 {
		parts = append(parts, "added: "+strings.Join(c.Added, ", "))
	}
	if len(c.Updated) > 0 {
		parts = append(parts, "updated: "+strings.Join(c.Updated, ", "))
	}
	if len(c.Removed) > 0 {
		parts = append(parts, "removed: "+strings.Join(c.Removed, ", "))
	}
	return strings.Join(parts, "; ")
}

// ParseError locates a malformed query block inside its source file.
type ParseError struct {
	Source  string
	Line    int
	Name    string
	Problem string
}

func (e *ParseError) Error() string {
	loc := e.Source
	if e.Line > 0 {
		loc = fmt.Sprintf("%s:%d", e.Source, e.Line)
	}
	if e.Name != "" {
		return fmt.Sprintf("squealx: %s: query %q: %s", loc, e.Name, e.Problem)
	}
	return fmt.Sprintf("squealx: %s: %s", loc, e.Problem)
}

var (
	// ErrQueryNotFound is returned in strict mode for any input that is not
	// a loaded query name, including raw SQL: strict mode is an allowlist.
	ErrQueryNotFound = errors.New("squealx: query name not found in file loader")
	// ErrDuplicateQuery is returned when two query blocks share one name.
	ErrDuplicateQuery = errors.New("squealx: duplicate query name")
	// ErrConnectionMismatch is returned when a query declares a connection
	// key that differs from the target database ID.
	ErrConnectionMismatch = errors.New("squealx: query is bound to a different connection")
	// ErrNoQueries is returned when a source yields no named queries.
	ErrNoQueries = errors.New("squealx: no named queries found")
)

const defaultWatchInterval = 2 * time.Second

type loaderOptions struct {
	strict        bool
	recursive     bool
	extensions    []string
	watchInterval time.Duration
	onReload      []func(*ChangeSet)
	onReloadError []func(error)
	stmtCache     bool
}

// LoaderOption configures FileLoader construction.
type LoaderOption func(*loaderOptions)

// WithStrict makes the loader a true allowlist: every execution entry point
// accepts only loaded query names and rejects unknown names and raw SQL
// alike with ErrQueryNotFound. Without it, unknown input passes through as
// raw SQL. Connection keys (-- connection:) are enforced in both modes.
func WithStrict() LoaderOption {
	return func(o *loaderOptions) { o.strict = true }
}

// WithRecursive makes LoadFromDir descend into sub-directories.
func WithRecursive() LoaderOption {
	return func(o *loaderOptions) { o.recursive = true }
}

// WithExtensions overrides the file extensions LoadFromDir picks up
// (default ".sql"). Extensions include the leading dot and are matched
// case-insensitively.
func WithExtensions(exts ...string) LoaderOption {
	return func(o *loaderOptions) {
		o.extensions = o.extensions[:0]
		for _, ext := range exts {
			ext = strings.ToLower(strings.TrimSpace(ext))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			o.extensions = append(o.extensions, ext)
		}
	}
}

// WithWatchInterval sets the polling interval used by Watch (default 2s).
func WithWatchInterval(d time.Duration) LoaderOption {
	return func(o *loaderOptions) { o.watchInterval = d }
}

// WithOnReload registers a callback invoked after every successful reload
// that changed the query registry.
func WithOnReload(fn func(*ChangeSet)) LoaderOption {
	return func(o *loaderOptions) {
		if fn != nil {
			o.onReload = append(o.onReload, fn)
		}
	}
}

// WithOnReloadError registers a callback invoked when Watch fails to
// reload (parse error, missing file, ...). The previous registry stays in
// effect; the same error is reported once until it changes or a reload
// succeeds, so a broken file does not spam the callback every poll.
func WithOnReloadError(fn func(error)) LoaderOption {
	return func(o *loaderOptions) {
		if fn != nil {
			o.onReloadError = append(o.onReloadError, fn)
		}
	}
}

// WithStmtCache enables caching of prepared statement handles for named
// queries. Cached handles are invalidated automatically when a reload
// changes or removes the underlying SQL and are closed by CloseStmts.
func WithStmtCache() LoaderOption {
	return func(o *loaderOptions) { o.stmtCache = true }
}

type sourceFile struct {
	path        string
	fingerprint string
	queries     map[string]*Query
}

type stmtKey struct {
	db    *DB
	name  string
	named bool
}

const stmtPrepareLockCount = 64

type stmtPrepareLockSet [stmtPrepareLockCount]chan struct{}

type cachedStmt struct {
	hash       string
	stmt       *Stmt // stable, borrowed handle returned to callers
	stmtOwner  *Stmt
	named      *NamedStmt // stable, borrowed handle returned to callers
	namedOwner *NamedStmt
}

// FileLoader resolves named SQL statements loaded from one or more SQL files.
// Query blocks look like:
//
//	-- sql-name: list-users
//	-- doc: List users in an organization
//	-- connection: primary
//	SELECT id, name FROM users WHERE org_id = :org_id;
//	-- sql-end
//
// The loader is safe for concurrent use. Reload swaps the registry atomically,
// and Watch reloads automatically when source files change on disk.
type FileLoader struct {
	file    string
	dir     string
	opts    loaderOptions
	mu      sync.RWMutex
	queries map[string]*Query
	sources map[string]*sourceFile

	cbMu             sync.Mutex
	onReload         []func(*ChangeSet)
	onReloadError    []func(error)
	stmtMu           sync.RWMutex
	stmtCache        map[stmtKey]*cachedStmt
	stmtPrepareInit  sync.Once
	stmtPrepareLocks *stmtPrepareLockSet
}

// LoadFromFile loads named query blocks from a single SQL file.
func LoadFromFile(file string, opts ...LoaderOption) (*FileLoader, error) {
	f := newFileLoader("", file, opts)
	if _, err := f.reload(true); err != nil {
		return nil, err
	}
	return f, nil
}

// LoadFromDir loads named query blocks from every matching SQL file in dir.
// Files are merged in sorted path order, so loads are deterministic.
func LoadFromDir(dir string, opts ...LoaderOption) (*FileLoader, error) {
	f := newFileLoader(dir, "", opts)
	if _, err := f.reload(true); err != nil {
		return nil, err
	}
	return f, nil
}

func newFileLoader(dir, file string, opts []LoaderOption) *FileLoader {
	cfg := loaderOptions{extensions: []string{".sql"}, watchInterval: defaultWatchInterval}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if len(cfg.extensions) == 0 {
		cfg.extensions = []string{".sql"}
	}
	f := &FileLoader{
		file:          file,
		dir:           dir,
		opts:          cfg,
		queries:       make(map[string]*Query),
		sources:       make(map[string]*sourceFile),
		onReload:      cfg.onReload,
		onReloadError: cfg.onReloadError,
		stmtCache:     make(map[stmtKey]*cachedStmt),
	}
	return f
}

// GetQuery returns a copy of the named query, or nil when the name is
// unknown. Mutating the copy never affects the registry or other callers.
func (f *FileLoader) GetQuery(query string) *Query {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return cloneQuery(f.queries[query])
}

// Lookup returns a copy of the named query and whether it exists.
func (f *FileLoader) Lookup(name string) (*Query, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	q, ok := f.queries[name]
	return cloneQuery(q), ok
}

func cloneQuery(q *Query) *Query {
	if q == nil {
		return nil
	}
	copyOf := *q
	return &copyOf
}

// MustGetQuery returns the named query and panics when the name is unknown.
// Use it at wiring time to fail fast on typos.
func (f *FileLoader) MustGetQuery(name string) *Query {
	q, ok := f.Lookup(name)
	if !ok {
		panic(fmt.Sprintf("%v: %q", ErrQueryNotFound, name))
	}
	return q
}

// Has reports whether a query name is loaded.
func (f *FileLoader) Has(name string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, ok := f.queries[name]
	return ok
}

// Names returns every loaded query name in sorted order.
func (f *FileLoader) Names() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	names := make([]string, 0, len(f.queries))
	for name := range f.queries {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Len returns the number of loaded queries.
func (f *FileLoader) Len() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.queries)
}

// Queries returns a snapshot copy of the loaded registry.
func (f *FileLoader) Queries() map[string]*Query {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make(map[string]*Query, len(f.queries))
	for name, q := range f.queries {
		out[name] = cloneQuery(q)
	}
	return out
}

// Sources returns the source files backing the registry in merge order.
func (f *FileLoader) Sources() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	paths := make([]string, 0, len(f.sources))
	for path := range f.sources {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

// Resolve returns the SQL text for a query name. In non-strict mode an
// unknown input is returned unchanged (raw SQL passthrough); in strict
// mode it returns "" because only loaded names may execute.
func (f *FileLoader) Resolve(sqlOrName string) string {
	if q := f.GetQuery(sqlOrName); q != nil {
		return q.Query
	}
	if f.opts.strict {
		return ""
	}
	return sqlOrName
}

// OnReload registers a callback invoked after every successful reload that
// changed the query registry.
func (f *FileLoader) OnReload(fn func(*ChangeSet)) {
	if fn == nil {
		return
	}
	f.cbMu.Lock()
	defer f.cbMu.Unlock()
	f.onReload = append(f.onReload, fn)
}

// OnReloadError registers a callback invoked when Watch fails to reload.
// See WithOnReloadError for the reporting policy.
func (f *FileLoader) OnReloadError(fn func(error)) {
	if fn == nil {
		return
	}
	f.cbMu.Lock()
	defer f.cbMu.Unlock()
	f.onReloadError = append(f.onReloadError, fn)
}

// Reload re-reads the source files and swaps the registry atomically. File
// contents are fingerprinted, so unchanged files keep their previously parsed
// statements and only changed files are re-parsed. When any file fails to
// parse, the current registry is left untouched and the error is returned.
func (f *FileLoader) Reload() (*ChangeSet, error) {
	return f.reload(false)
}

// Watch polls the loader sources and reloads queries when files change on
// disk, notifying OnReload callbacks for every non-empty change set. Reload
// failures leave the current registry in place, are retried on the next
// poll, and are surfaced through OnReloadError callbacks (once per distinct
// error until it changes or a reload succeeds). Watch returns nil when ctx
// is cancelled.
func (f *FileLoader) Watch(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	interval := f.opts.watchInterval
	if interval <= 0 {
		interval = defaultWatchInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastErr := ""
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			cs, err := f.reload(false)
			if err != nil {
				if err.Error() != lastErr {
					lastErr = err.Error()
					f.notifyReloadError(err)
				}
				continue
			}
			lastErr = ""
			if cs.Empty() {
				continue
			}
			f.notifyReload(cs)
		}
	}
}

// CloseStmts closes every cached prepared statement handle. Cached handles
// are only created when WithStmtCache is enabled.
func (f *FileLoader) CloseStmts() error {
	f.lockAllStmtPrepare()
	defer f.unlockAllStmtPrepare()
	f.stmtMu.Lock()
	closed := make([]*cachedStmt, 0, len(f.stmtCache))
	for key, cached := range f.stmtCache {
		closed = append(closed, cached)
		delete(f.stmtCache, key)
	}
	f.stmtMu.Unlock()
	var errs []error
	for _, cached := range closed {
		errs = append(errs, closeCachedStmt(cached))
	}
	return errors.Join(errs...)
}

// DriverName reports the driver name of the given database.
func (f *FileLoader) DriverName(db *DB) string {
	if db == nil {
		return ""
	}
	return db.DriverName()
}

// Rebind rebinds the loaded query (or, in non-strict mode, raw SQL) to the
// database bind type. It returns "" when strict mode rejects the input or
// the query's connection key does not match db; use BindNamed when the
// error itself matters.
func (f *FileLoader) Rebind(db *DB, sql string) string {
	if db == nil {
		return ""
	}
	resolved, err := f.sqlFor(db, sql)
	if err != nil {
		return ""
	}
	return db.Rebind(resolved)
}

// BindNamed binds named parameters of the loaded query (or, in non-strict
// mode, raw SQL), enforcing strict mode and connection keys.
func (f *FileLoader) BindNamed(db *DB, sql string, args any) (string, []any, error) {
	resolved, err := f.sqlFor(db, sql)
	if err != nil {
		return "", nil, err
	}
	return db.BindNamed(resolved, args)
}

// In expands slice arguments for the loaded query (or, in non-strict mode,
// raw SQL), enforcing strict mode and connection keys.
func (f *FileLoader) In(db *DB, query string, args ...any) (string, []any, error) {
	resolved, err := f.sqlFor(db, query)
	if err != nil {
		return "", nil, err
	}
	return db.In(resolved, args...)
}

// Driver returns the driver of the given database.
func (f *FileLoader) Driver(db *DB) driver.Driver {
	if db == nil {
		return nil
	}
	return db.Driver()
}

func (f *FileLoader) notifyReload(cs *ChangeSet) {
	f.cbMu.Lock()
	handlers := append([]func(*ChangeSet){}, f.onReload...)
	f.cbMu.Unlock()
	for _, fn := range handlers {
		func() {
			defer func() { _ = recover() }()
			fn(cs)
		}()
	}
}

func (f *FileLoader) notifyReloadError(err error) {
	f.cbMu.Lock()
	handlers := append([]func(error){}, f.onReloadError...)
	f.cbMu.Unlock()
	for _, fn := range handlers {
		func() {
			defer func() { _ = recover() }()
			fn(err)
		}()
	}
}

// resolveQuery maps caller input onto a loaded query. It returns (nil, nil)
// when the input should be treated as raw SQL (non-strict mode only). In
// strict mode every unknown input — a typo'd name or raw SQL alike — is
// rejected: the loaded registry is the allowlist.
func (f *FileLoader) resolveQuery(sqlOrName string) (*Query, error) {
	if q := f.GetQuery(sqlOrName); q != nil {
		return q, nil
	}
	if f.opts.strict {
		if looksLikeSQL(sqlOrName) {
			return nil, fmt.Errorf("%w: raw SQL is not allowed in strict mode: %q", ErrQueryNotFound, sqlOrName)
		}
		return nil, fmt.Errorf("%w: %q", ErrQueryNotFound, sqlOrName)
	}
	return nil, nil
}

// resolveForDB is resolveQuery plus the connection-key check, for entry
// points that need the Query itself (prepared-statement caching).
func (f *FileLoader) resolveForDB(db *DB, sqlOrName string) (*Query, error) {
	if db == nil {
		return nil, errors.New("squealx: nil database")
	}
	q, err := f.resolveQuery(sqlOrName)
	if err != nil {
		return nil, err
	}
	if err := connectionError(db, q); err != nil {
		return nil, err
	}
	return q, nil
}

// sqlFor resolves caller input to SQL text for the given database. Strict
// mode rejects anything that is not a loaded name, and a query's
// -- connection: key must match the database ID in both modes, at every
// entry point.
func (f *FileLoader) sqlFor(db *DB, sqlOrName string) (string, error) {
	if db == nil {
		return "", errors.New("squealx: nil database")
	}
	q, err := f.resolveForDB(db, sqlOrName)
	if err != nil {
		return "", err
	}
	if q == nil {
		return sqlOrName, nil
	}
	return q.Query, nil
}

func connectionError(db *DB, q *Query) error {
	if db == nil || q == nil || q.Connection == "" || q.Connection == db.ID {
		return nil
	}
	return fmt.Errorf("%w: query %q targets connection %q, got %q", ErrConnectionMismatch, q.Name, q.Connection, db.ID)
}

// looksLikeSQL distinguishes raw SQL passthrough from a bare query name.
func looksLikeSQL(s string) bool {
	if strings.ContainsAny(s, " \t\r\n(;") {
		return true
	}
	return strings.HasPrefix(s, "--") || strings.HasPrefix(s, "/*")
}

// isNamedArg reports whether arg carries named parameter values (a map or a
// struct, optionally behind a pointer).
func isNamedArg(arg any) bool {
	switch arg.(type) {
	case map[string]any, map[string]string:
		return true
	}
	v := reflect.ValueOf(arg)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return false
		}
		v = v.Elem()
	}
	return v.Kind() == reflect.Struct
}

// compileArgs renders SQL templates and binds named parameters from a single
// map or struct argument, so every query verb accepts the same argument
// shapes. Positional calls pass through unchanged. Slice arguments for IN
// expansion are left untouched.
func (f *FileLoader) compileArgs(db *DB, query string, args []any) (string, []any, error) {
	rendered, err := SanitizeQuery(query, args...)
	if err != nil {
		return "", nil, err
	}
	if len(args) != 1 || args[0] == nil || !IsNamedQuery(rendered) || !isNamedArg(args[0]) {
		return rendered, args, nil
	}
	// Named IN expansion parity with NamedQuery/NamedExec: a slice value
	// for IN (:ids) expands to one placeholder per element (and an empty
	// slice to an always-empty subquery) instead of binding as one value.
	expanded, expandedArgs := prepareNamedInQuery(rendered, args[0])
	bound, params, err := bindNamedMapper(BindType(db.DriverName()), expanded, expandedArgs, mapperFor(db))
	if err != nil {
		return "", nil, err
	}
	return bound, params, nil
}

func (f *FileLoader) reload(force bool) (*ChangeSet, error) {
	paths, err := f.listSources()
	if err != nil {
		return nil, err
	}
	previous, previousSources := f.snapshot()
	if !force {
		unchanged, err := f.sourcesUnchanged(paths, previousSources)
		if err != nil {
			return nil, err
		}
		if unchanged {
			return &ChangeSet{}, nil
		}
	}

	nextSources := make(map[string]*sourceFile, len(paths))
	merged := make(map[string]*Query)
	owners := make(map[string]string, len(merged))
	var errs []error

	for _, path := range paths {
		content, err := os.ReadFile(path)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		fingerprint := hashSQLBytes(content)
		if cached, ok := previousSources[path]; ok && !force && cached.fingerprint == fingerprint {
			nextSources[path] = cached
			errs = append(errs, mergeQueries(merged, owners, path, cached.queries)...)
			continue
		}
		queries, err := parseQueries(path, string(content))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		src := &sourceFile{path: path, fingerprint: fingerprint, queries: queries}
		nextSources[path] = src
		errs = append(errs, mergeQueries(merged, owners, path, src.queries)...)
	}

	if len(errs) > 0 {
		// Fail safe: a broken edit never replaces a working registry.
		return nil, errors.Join(errs...)
	}
	if len(merged) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoQueries, f.describeSources())
	}

	cs := diffQueries(previous, merged)
	f.mu.Lock()
	f.queries = merged
	f.sources = nextSources
	f.mu.Unlock()

	if !cs.Empty() {
		f.invalidateStmts(cs)
	}
	return cs, nil
}

func (f *FileLoader) sourcesUnchanged(paths []string, previous map[string]*sourceFile) (bool, error) {
	if len(paths) != len(previous) {
		return false, nil
	}
	for _, path := range paths {
		cached, ok := previous[path]
		if !ok {
			return false, nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return false, err
		}
		if !hashSQLBytesEqual(content, cached.fingerprint) {
			return false, nil
		}
	}
	return true, nil
}

// snapshot returns both published registries from the same generation. Reload
// replaces these maps atomically and never mutates a published map, so callers
// may retain the snapshots without copying them after releasing the lock.
func (f *FileLoader) snapshot() (map[string]*Query, map[string]*sourceFile) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.queries, f.sources
}

func (f *FileLoader) describeSources() string {
	if f.file != "" {
		return f.file
	}
	return f.dir
}

// listSources returns the sorted set of source files backing the loader.
func (f *FileLoader) listSources() ([]string, error) {
	if f.file != "" {
		return []string{f.file}, nil
	}
	var paths []string
	walk := func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path == f.dir || f.opts.recursive {
				return nil
			}
			return fs.SkipDir
		}
		if f.matchesExt(entry.Name()) {
			paths = append(paths, path)
		}
		return nil
	}
	if f.opts.recursive {
		if err := filepath.WalkDir(f.dir, walk); err != nil {
			return nil, err
		}
	} else {
		entries, err := os.ReadDir(f.dir)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() || !f.matchesExt(entry.Name()) {
				continue
			}
			paths = append(paths, filepath.Join(f.dir, entry.Name()))
		}
	}
	sort.Strings(paths)
	return paths, nil
}

func (f *FileLoader) matchesExt(name string) bool {
	ext := strings.ToLower(filepath.Ext(name))
	for _, want := range f.opts.extensions {
		if ext == want {
			return true
		}
	}
	return false
}

func mergeQueries(into map[string]*Query, owners map[string]string, path string, queries map[string]*Query) []error {
	var errs []error
	names := make([]string, 0, len(queries))
	for name := range queries {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		q := queries[name]
		if owner, ok := owners[name]; ok {
			errs = append(errs, fmt.Errorf("%w: %q defined in %s and %s", ErrDuplicateQuery, name, owner, q.location()))
			continue
		}
		owners[name] = q.location()
		into[name] = q
	}
	return errs
}

func diffQueries(previous map[string]*Query, next map[string]*Query) *ChangeSet {
	cs := &ChangeSet{}
	for name, q := range next {
		old, ok := previous[name]
		switch {
		case !ok:
			cs.Added = append(cs.Added, name)
		case old.Hash != q.Hash:
			cs.Updated = append(cs.Updated, name)
		}
	}
	for name := range previous {
		if _, ok := next[name]; !ok {
			cs.Removed = append(cs.Removed, name)
		}
	}
	sort.Strings(cs.Added)
	sort.Strings(cs.Updated)
	sort.Strings(cs.Removed)
	return cs
}

// invalidateStmts closes cached prepared statement handles whose query text
// changed or disappeared, so stale SQL is never re-executed.
func (f *FileLoader) invalidateStmts(cs *ChangeSet) {
	if cs.Empty() {
		return
	}
	f.lockAllStmtPrepare()
	defer f.unlockAllStmtPrepare()
	var staleEntries []*cachedStmt
	f.mu.RLock()
	f.stmtMu.Lock()
	for key, cached := range f.stmtCache {
		current, ok := f.queries[key.name]
		if ok && current.Hash == cached.hash {
			continue
		}
		staleEntries = append(staleEntries, cached)
		delete(f.stmtCache, key)
	}
	f.stmtMu.Unlock()
	f.mu.RUnlock()
	for _, cached := range staleEntries {
		_ = closeCachedStmt(cached)
	}
}

// cachedPrepare returns a cached prepared statement for a named query,
// preparing and storing it on miss. Callers must hold no locks.
func (f *FileLoader) cachedPrepare(ctx context.Context, db *DB, q *Query, named bool) (*Stmt, *NamedStmt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	key := stmtKey{db: db, name: q.Name, named: named}
	prepareLock := f.stmtPrepareLock(key)
	select {
	case prepareLock <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	defer func() { <-prepareLock }()
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		// The caller may have resolved q before a reload replaced it. Refresh
		// only after acquiring the per-query lock, which serializes this lookup
		// with cache invalidation for the same key.
		f.mu.RLock()
		current, exists := f.queries[key.name]
		f.mu.RUnlock()
		if !exists {
			return nil, nil, fmt.Errorf("%w: %q", ErrQueryNotFound, key.name)
		}
		q = current

		f.stmtMu.RLock()
		if cached, ok := f.stmtCache[key]; ok && cached.hash == q.Hash {
			f.stmtMu.RUnlock()
			return cached.stmt, cached.named, nil
		}
		f.stmtMu.RUnlock()

		f.stmtMu.Lock()
		stale := f.stmtCache[key]
		delete(f.stmtCache, key)
		f.stmtMu.Unlock()
		closeCachedStmt(stale)

		entry := &cachedStmt{hash: q.Hash}
		var err error
		if named {
			entry.namedOwner, err = db.PrepareNamedContext(ctx, q.Query)
			if err == nil {
				entry.named = borrowNamedStmt(entry.namedOwner)
			}
		} else {
			entry.stmtOwner, err = db.PreparexContext(ctx, q.Query)
			if err == nil {
				entry.stmt = borrowStmt(entry.stmtOwner)
			}
		}
		if err != nil {
			return nil, nil, err
		}
		if err := ctx.Err(); err != nil {
			closeCachedStmt(entry)
			return nil, nil, err
		}

		// Keep the registry read lock through insertion. A reload can either
		// publish first (causing this prepare to retry with fresh SQL) or publish
		// after insertion and then invalidate this handle before it completes.
		f.mu.RLock()
		current, exists = f.queries[key.name]
		if !exists {
			f.mu.RUnlock()
			closeCachedStmt(entry)
			return nil, nil, fmt.Errorf("%w: %q", ErrQueryNotFound, key.name)
		}
		if current.Hash != q.Hash {
			f.mu.RUnlock()
			closeCachedStmt(entry)
			q = current
			continue
		}
		f.stmtMu.Lock()
		f.stmtCache[key] = entry
		f.stmtMu.Unlock()
		f.mu.RUnlock()
		return entry.stmt, entry.named, nil
	}
}

func (f *FileLoader) stmtPrepareLock(key stmtKey) chan struct{} {
	f.initStmtPrepareLocks()
	hash := uint64(reflect.ValueOf(key.db).Pointer())
	for i := 0; i < len(key.name); i++ {
		hash = hash*1099511628211 ^ uint64(key.name[i])
	}
	if key.named {
		hash ^= 1
	}
	return f.stmtPrepareLocks[hash%stmtPrepareLockCount]
}

func (f *FileLoader) lockAllStmtPrepare() {
	f.initStmtPrepareLocks()
	for _, lock := range f.stmtPrepareLocks {
		lock <- struct{}{}
	}
}

func (f *FileLoader) unlockAllStmtPrepare() {
	for i := len(f.stmtPrepareLocks) - 1; i >= 0; i-- {
		<-f.stmtPrepareLocks[i]
	}
}

func (f *FileLoader) initStmtPrepareLocks() {
	f.stmtPrepareInit.Do(func() {
		locks := new(stmtPrepareLockSet)
		for i := range locks {
			locks[i] = make(chan struct{}, 1)
		}
		f.stmtPrepareLocks = locks
	})
}

func closeCachedStmt(cached *cachedStmt) error {
	if cached == nil {
		return nil
	}
	var errs []error
	if cached.stmtOwner != nil {
		errs = append(errs, cached.stmtOwner.SQLStmt.Close())
	} else if cached.stmt != nil {
		errs = append(errs, cached.stmt.Close())
	}
	if cached.namedOwner != nil {
		errs = append(errs, cached.namedOwner.Stmt.SQLStmt.Close())
	} else if cached.named != nil {
		errs = append(errs, cached.named.Close())
	}
	return errors.Join(errs...)
}

func borrowStmt(stmt *Stmt) *Stmt {
	if stmt == nil {
		return nil
	}
	return &Stmt{SQLStmt: stmt.SQLStmt, unsafe: stmt.unsafe, borrowed: true, Mapper: stmt.Mapper}
}

func borrowNamedStmt(stmt *NamedStmt) *NamedStmt {
	if stmt == nil {
		return nil
	}
	return &NamedStmt{
		Params:      append([]string(nil), stmt.Params...),
		QueryString: stmt.QueryString,
		Stmt:        borrowStmt(stmt.Stmt),
	}
}

var (
	sqlNameRE = regexp.MustCompile(`^\s*--\s*sql-name\s*:\s*(.*?)\s*$`)
	docRE     = regexp.MustCompile(`^\s*--\s*doc\s*:\s*(.*?)\s*$`)
	connRE    = regexp.MustCompile(`^\s*--\s*connection\s*:\s*(.*?)\s*$`)
	endRE     = regexp.MustCompile(`^\s*--\s*sql-end\b`)
)

// parseQueries extracts named query blocks from one SQL file. Blocks start at
// `-- sql-name:`, may carry `-- doc:` and `-- connection:` metadata lines at
// the top of the block, and end at `-- sql-end`. Malformed files produce
// *ParseError values with file and line information.
func parseQueries(source, content string) (map[string]*Query, error) {
	content = strings.TrimPrefix(content, "\ufeff")
	lines := strings.Split(content, "\n")

	queries := make(map[string]*Query)
	var errs []error

	var (
		name     string
		start    int
		docParts []string
		conn     string
		body     []string
		inBlock  bool
		inHeader bool
	)

	var scan sqlScanState
	flush := func() {
		if !inBlock {
			return
		}
		defer func() {
			inBlock = false
			inHeader = false
			name, conn = "", ""
			docParts, body = nil, nil
			scan = sqlScanState{}
		}()
		if name == "" {
			errs = append(errs, &ParseError{Source: source, Line: start, Problem: "missing query name after -- sql-name:"})
			return
		}
		sqlText := strings.TrimSpace(strings.Join(body, "\n"))
		if sqlText == "" {
			errs = append(errs, &ParseError{Source: source, Line: start, Name: name, Problem: "empty query body"})
			return
		}
		if prev, ok := queries[name]; ok {
			errs = append(errs, &ParseError{
				Source: source, Line: start, Name: name,
				Problem: fmt.Sprintf("%v: first defined at %s", ErrDuplicateQuery, prev.location()),
			})
			return
		}
		queries[name] = &Query{
			Doc:        strings.Join(docParts, " "),
			Name:       name,
			Query:      sqlText,
			Connection: conn,
			Source:     source,
			Line:       start,
			Hash:       hashSQL(sqlText),
		}
	}

	// Marker lines are only recognized at the top level: a -- sql-end
	// inside a multi-line string literal, dollar-quoted body, or block
	// comment is query text, not a block boundary.
	for i, raw := range lines {
		lineNo := i + 1
		line := strings.TrimSuffix(raw, "\r")
		atTopLevel := scan.atTopLevel()

		switch {
		case atTopLevel && sqlNameRE.MatchString(line):
			if inBlock {
				errs = append(errs, &ParseError{Source: source, Line: lineNo, Name: name, Problem: "missing -- sql-end before next -- sql-name:"})
				flush()
			}
			inBlock = true
			inHeader = true
			start = lineNo
			name = strings.TrimSpace(sqlNameRE.FindStringSubmatch(line)[1])
			continue
		case atTopLevel && endRE.MatchString(line):
			if !inBlock {
				errs = append(errs, &ParseError{Source: source, Line: lineNo, Problem: "-- sql-end without a matching -- sql-name:"})
				continue
			}
			flush()
			continue
		}

		if !inBlock {
			continue
		}
		scan.scanLine(line)

		if inHeader && atTopLevel {
			if m := docRE.FindStringSubmatch(line); m != nil {
				docParts = append(docParts, m[1])
				continue
			}
			if m := connRE.FindStringSubmatch(line); m != nil {
				if conn != "" {
					errs = append(errs, &ParseError{Source: source, Line: lineNo, Name: name, Problem: "multiple -- connection: lines"})
				}
				conn = m[1]
				continue
			}
			if strings.TrimSpace(line) == "" {
				continue
			}
			inHeader = false
		}
		body = append(body, line)
	}
	if inBlock {
		errs = append(errs, &ParseError{Source: source, Line: start, Name: name, Problem: "missing -- sql-end"})
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return queries, nil
}

// sqlScanState tracks whether the parser is inside a multi-line string,
// quoted identifier, dollar-quoted body, or block comment, so marker lines
// inside them do not split query blocks.
type sqlScanState struct {
	quote      byte   // '\'', '"', or '`' while inside a quoted literal/identifier
	blockDepth int    // nested /* */ depth
	dollarTag  string // e.g. "$$" or "$body$" while inside a dollar-quoted body
}

func (st *sqlScanState) atTopLevel() bool {
	return st.quote == 0 && st.blockDepth == 0 && st.dollarTag == ""
}

func (st *sqlScanState) scanLine(line string) {
	for i := 0; i < len(line); {
		if st.dollarTag != "" {
			if strings.HasPrefix(line[i:], st.dollarTag) {
				i += len(st.dollarTag)
				st.dollarTag = ""
				continue
			}
			i++
			continue
		}
		if st.blockDepth > 0 {
			if strings.HasPrefix(line[i:], "/*") {
				st.blockDepth++
				i += 2
				continue
			}
			if strings.HasPrefix(line[i:], "*/") {
				st.blockDepth--
				i += 2
				continue
			}
			i++
			continue
		}
		if st.quote != 0 {
			if line[i] == st.quote {
				if i+1 < len(line) && line[i+1] == st.quote {
					i += 2 // escaped quote by doubling
					continue
				}
				st.quote = 0
			}
			i++
			continue
		}
		switch {
		case strings.HasPrefix(line[i:], "--"):
			return // line comment: rest of line is inert
		case strings.HasPrefix(line[i:], "/*"):
			st.blockDepth++
			i += 2
		case line[i] == '\'' || line[i] == '"' || line[i] == '`':
			st.quote = line[i]
			i++
		case line[i] == '$':
			if tag, ok := scanDollarTag(line[i:]); ok {
				st.dollarTag = tag
				i += len(tag)
			} else {
				i++
			}
		default:
			i++
		}
	}
}

// scanDollarTag returns the opening $tag$ at the start of s, if any. A bare
// $1 positional parameter is not a dollar quote.
func scanDollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return s[:i+1], true
		}
		if !(c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || i > 1 && c >= '0' && c <= '9') {
			return "", false
		}
	}
	return "", false
}

func (q *Query) location() string {
	if q == nil {
		return ""
	}
	if q.Line > 0 {
		return fmt.Sprintf("%s:%d", q.Source, q.Line)
	}
	return q.Source
}

func hashSQL(sqlText string) string {
	return encodeSQLHash(sha256.Sum256([]byte(sqlText)))
}

func hashSQLBytes(sqlText []byte) string {
	return encodeSQLHash(sha256.Sum256(sqlText))
}

func hashSQLBytesEqual(sqlText []byte, expected string) bool {
	const digits = "0123456789abcdef"
	if len(expected) != sha256.Size*2 {
		return false
	}
	sum := sha256.Sum256(sqlText)
	for i, value := range sum {
		if expected[2*i] != digits[value>>4] || expected[2*i+1] != digits[value&0x0f] {
			return false
		}
	}
	return true
}

func encodeSQLHash(sum [sha256.Size]byte) string {
	return hex.EncodeToString(sum[:])
}
