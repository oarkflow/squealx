package squealx

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRepofixPagingNilGuards(t *testing.T) {
	var rows []repofixUser
	if _, err := Pages(nil, &rows); err == nil {
		t.Fatal("nil Param: want error")
	}
	if _, err := Pages(&Param{Query: "SELECT 1"}, &rows); err == nil {
		t.Fatal("nil DB: want error")
	}
	db := repofixDB(t)
	if _, err := Pages(&Param{DB: db, Query: "SELECT 1"}, nil); err == nil {
		t.Fatal("nil result: want error")
	}
	if resp := Paginate(nil, "SELECT 1", &rows, Paging{}); resp.Error == nil {
		t.Fatal("Paginate nil DB: want error in response")
	}
	if resp := PaginateTypedContext[repofixUser](context.Background(), nil, "SELECT 1", Paging{}); resp.Error == nil {
		t.Fatal("PaginateTypedContext nil DB: want error in response")
	}
}

func TestRepofixPagingDefaultCap(t *testing.T) {
	_, limit, _, err := (&Paging{Limit: 5000}).normalize()
	if err != nil || limit != DefaultMaxPageLimit {
		t.Fatalf("default cap: limit=%d err=%v", limit, err)
	}
	_, limit, _, err = (&Paging{Limit: 5000, MaxPageLimit: 10000}).normalize()
	if err != nil || limit != 5000 {
		t.Fatalf("explicit cap: limit=%d err=%v", limit, err)
	}
	if _, _, _, err := (&Paging{MaxPageLimit: -1}).normalize(); err == nil {
		t.Fatal("negative MaxPageLimit: want error")
	}
}

func TestRepofixPagingUserLimitParamPreserved(t *testing.T) {
	db, drv := repofixDBWithDriver(t)
	var rows []repofixUser
	paginator, err := PagesContext(context.Background(), &Param{
		DB:     db,
		Query:  "SELECT id, name, age FROM users WHERE age > :limit AND id > :offset",
		Param:  map[string]any{"limit": 18, "offset": 100},
		Paging: &Paging{Page: 2, Limit: 10},
	}, &rows)
	if err != nil {
		t.Fatal(err)
	}
	if paginator.Limit != 10 || paginator.Offset != 10 {
		t.Fatalf("paginator = %+v", paginator)
	}
	var pageArgs []any
	for _, seen := range drv.snapshot() {
		if strings.Contains(seen.query, "LIMIT ?") {
			for _, a := range seen.args {
				pageArgs = append(pageArgs, a)
			}
		}
	}
	// User :limit=18 and :offset=100 bind first (query order), then the
	// reserved paging limit=10 offset=10.
	want := []any{int64(18), int64(100), int64(10), int64(10)}
	if len(pageArgs) != len(want) {
		t.Fatalf("page args = %v, want %v", pageArgs, want)
	}
	for i := range want {
		if pageArgs[i] != want[i] {
			t.Fatalf("page args = %v, want %v", pageArgs, want)
		}
	}
	// Reserved names are rejected, not silently overwritten.
	if _, err := Pages(&Param{
		DB: db, Query: "SELECT 1", Param: map[string]any{"__squealx_limit": 1},
	}, &rows); err == nil {
		t.Fatal("reserved param: want error")
	}
}

func repofixWriteSQL(t *testing.T, content string, opts ...LoaderOption) *FileLoader {
	t.Helper()
	path := filepath.Join(t.TempDir(), "queries.sql")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	loader, err := LoadFromFile(path, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return loader
}

func TestRepofixLoaderStrictAllowlist(t *testing.T) {
	loader := repofixWriteSQL(t,
		"-- sql-name: one\nSELECT id FROM users\n-- sql-end\n", WithStrict())
	db := repofixDB(t)
	var rows []map[string]any
	if err := loader.Select(db, &rows, "SELECT id FROM users"); !errors.Is(err, ErrQueryNotFound) {
		t.Fatalf("strict raw Select err = %v", err)
	}
	if err := loader.Select(db, &rows, "missing"); !errors.Is(err, ErrQueryNotFound) {
		t.Fatalf("strict missing Select err = %v", err)
	}
	if _, err := loader.Preparex(db, "SELECT 1"); !errors.Is(err, ErrQueryNotFound) {
		t.Fatalf("strict raw Preparex err = %v", err)
	}
	if _, err := loader.NamedQuery(db, "SELECT 1", nil); !errors.Is(err, ErrQueryNotFound) {
		t.Fatalf("strict raw NamedQuery err = %v", err)
	}
	if _, _, err := loader.BindNamed(db, "SELECT 1", nil); !errors.Is(err, ErrQueryNotFound) {
		t.Fatalf("strict raw BindNamed err = %v", err)
	}
	if got := loader.Resolve("SELECT 1"); got != "" {
		t.Fatalf("strict Resolve raw = %q", got)
	}
	if got := loader.Resolve("one"); got != "SELECT id FROM users" {
		t.Fatalf("strict Resolve loaded = %q", got)
	}
}

func TestRepofixLoaderConnectionKeyEverywhere(t *testing.T) {
	loader := repofixWriteSQL(t,
		"-- sql-name: bound\n-- connection: primary\nSELECT id FROM users\n-- sql-end\n")
	db := repofixDB(t)
	db.ID = "replica"
	var rows []map[string]any
	// Non-strict mode: connection keys still enforced at every entry point.
	if err := loader.Select(db, &rows, "bound"); !errors.Is(err, ErrConnectionMismatch) {
		t.Fatalf("Select err = %v", err)
	}
	if _, err := loader.Preparex(db, "bound"); !errors.Is(err, ErrConnectionMismatch) {
		t.Fatalf("Preparex err = %v", err)
	}
	if _, err := loader.PrepareNamed(db, "bound"); !errors.Is(err, ErrConnectionMismatch) {
		t.Fatalf("PrepareNamed err = %v", err)
	}
	if _, _, err := loader.BindNamed(db, "bound", nil); !errors.Is(err, ErrConnectionMismatch) {
		t.Fatalf("BindNamed err = %v", err)
	}
	if _, _, err := loader.In(db, "bound"); !errors.Is(err, ErrConnectionMismatch) {
		t.Fatalf("In err = %v", err)
	}
	if got := loader.Rebind(db, "bound"); got != "" {
		t.Fatalf("Rebind mismatch = %q", got)
	}
	db.ID = "primary"
	if err := loader.Select(db, &rows, "bound"); err != nil {
		t.Fatalf("matching connection Select: %v", err)
	}
}

func TestRepofixLoaderGetQueryReturnsCopy(t *testing.T) {
	loader := repofixWriteSQL(t, "-- sql-name: one\nSELECT 1\n-- sql-end\n")
	q := loader.GetQuery("one")
	q.Query = "DROP TABLE users"
	q.Name = "mutated"
	again := loader.GetQuery("one")
	if again.Query != "SELECT 1" || again.Name != "one" {
		t.Fatalf("registry mutated through GetQuery copy: %+v", again)
	}
	queries := loader.Queries()
	queries["one"].Query = "DROP TABLE users"
	if loader.GetQuery("one").Query != "SELECT 1" {
		t.Fatal("registry mutated through Queries copy")
	}
}

func TestRepofixLoaderNamedINExpansion(t *testing.T) {
	loader := repofixWriteSQL(t,
		"-- sql-name: by-ids\nSELECT id, name, age FROM users WHERE id IN (:ids)\n-- sql-end\n")
	db, drv := repofixDBWithDriver(t)
	var rows []repofixUser
	if err := loader.Select(db, &rows, "by-ids", map[string]any{"ids": []int{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	seen := drv.snapshot()
	if len(seen) == 0 || !strings.Contains(seen[len(seen)-1].query, "IN (?,?,?)") {
		t.Fatalf("IN not expanded: %+v", seen)
	}
	if got := len(seen[len(seen)-1].args); got != 3 {
		t.Fatalf("expanded args = %d", got)
	}
}

func TestRepofixLoaderParserMarkersInStrings(t *testing.T) {
	content := "-- sql-name: tricky\n" +
		"SELECT '-- sql-end' AS a,\n" +
		"       'multi\n-- sql-end\nline' AS b,\n" +
		"       $$dollar\n-- sql-name: fake\n$$ AS c\n" +
		"/* block\n-- sql-end\ncomment */\n" +
		"FROM users\n" +
		"-- sql-end\n" +
		"-- sql-name: second\nSELECT 2\n-- sql-end\n"
	queries, err := parseQueries("q.sql", content)
	if err != nil {
		t.Fatal(err)
	}
	if len(queries) != 2 {
		t.Fatalf("queries = %v", queries)
	}
	if !strings.Contains(queries["tricky"].Query, "FROM users") {
		t.Fatalf("tricky body truncated: %q", queries["tricky"].Query)
	}
	if queries["second"].Query != "SELECT 2" {
		t.Fatalf("second = %q", queries["second"].Query)
	}
}

func TestRepofixLoaderWatchErrorCallback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "queries.sql")
	if err := os.WriteFile(path, []byte("-- sql-name: one\nSELECT 1\n-- sql-end\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var reloadErrs atomic.Int32
	loader, err := LoadFromFile(path,
		WithWatchInterval(10*time.Millisecond),
		WithOnReloadError(func(error) { reloadErrs.Add(1) }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loader.Watch(ctx) }()
	// Break the file: reload must fail and surface via callback, registry kept.
	if err := os.WriteFile(path, []byte("-- sql-name: broken\nSELECT 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for reloadErrs.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if reloadErrs.Load() == 0 {
		t.Fatal("watch reload error never surfaced")
	}
	if !loader.Has("one") {
		t.Fatal("registry lost after failed reload")
	}
}

func FuzzRepofixParseQueries(f *testing.F) {
	f.Add("-- sql-name: a\nSELECT 1\n-- sql-end\n")
	f.Add("-- sql-name: a\nSELECT '-- sql-end'\n-- sql-end\n")
	f.Add("/* -- sql-name: x */\n-- sql-name: b\nSELECT $$-- sql-end$$\n-- sql-end\n")
	f.Add("")
	f.Add("-- sql-end\n")
	f.Fuzz(func(t *testing.T, content string) {
		queries, err := parseQueries("fuzz.sql", content)
		if err != nil {
			return
		}
		for name, q := range queries {
			if q.Name != name || strings.TrimSpace(q.Query) == "" {
				t.Fatalf("bad parsed query %q: %+v", name, q)
			}
		}
	})
}
