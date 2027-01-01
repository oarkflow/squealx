package squealx

import (
	"context"
	"database/sql/driver"
	"github.com/oarkflow/squealx/json"
	"strings"
	"testing"
	"time"
)

type repofixBlob []byte

func (b repofixBlob) Value() (driver.Value, error) { return []byte(b), nil }

func TestRepofixByteSliceConditionIsScalar(t *testing.T) {
	where, params, err := buildWhereClause(map[string]any{
		"payload": []byte{1, 2, 3},
		"raw":     json.RawMessage(`{"a":1}`),
		"uuid":    [16]byte{9},
		"blob":    repofixBlob{4},
		"empty":   []byte{},
		"ids":     []int{1, 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"payload = :payload", "raw = :raw", "uuid = :uuid",
		"blob = :blob", "empty = :empty", "ids IN (:ids)",
	} {
		if !strings.Contains(where, want) {
			t.Errorf("where %q missing %q", where, want)
		}
	}
	if _, ok := params["payload"].([]byte); !ok {
		t.Errorf("payload param type = %T", params["payload"])
	}
}

func TestRepofixNotNullSentinelNoStringCollision(t *testing.T) {
	where, params, err := buildWhereClause(map[string]any{
		"email": NotNull,
		"name":  "__NOTNULL__",
		"gone":  IsNull,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(where, "email IS NOT NULL") {
		t.Errorf("where = %q", where)
	}
	if !strings.Contains(where, "name = :name") || params["name"] != "__NOTNULL__" {
		t.Errorf("literal __NOTNULL__ not compared as value: %q params=%v", where, params)
	}
	if !strings.Contains(where, "gone IS NULL") {
		t.Errorf("where = %q", where)
	}
}

type repofixTagged struct {
	ID    int    `db:"id,omitempty"`
	Name  string `db:"name"`
	Age   int    `db:"age,includezero"`
	Score int    `db:"score"`
}

func TestRepofixDBTagOptionsAndZeroFields(t *testing.T) {
	u := repofixTagged{Name: "ada"}
	create, err := CreateFields(u)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := create["id"]; ok {
		t.Errorf("omitempty zero id in CreateFields: %v", create)
	}
	if create["age"] != 0 || create["score"] != 0 || create["name"] != "ada" {
		t.Errorf("CreateFields missing zero columns: %v", create)
	}
	for key := range create {
		if strings.Contains(key, ",") {
			t.Errorf("tag option leaked into column name %q", key)
		}
	}
	dirty, err := DirtyFields(u)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := dirty["age"]; !ok {
		t.Errorf("includezero age missing from DirtyFields: %v", dirty)
	}
	if _, ok := dirty["score"]; ok {
		t.Errorf("zero score in DirtyFields: %v", dirty)
	}
	all, err := GetFields(u)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Errorf("GetFields = %v", all)
	}
	upd, err := UpdateFields(u, "score")
	if err != nil || upd["score"] != 0 || len(upd) != 1 {
		t.Errorf("UpdateFields zero = %v, %v", upd, err)
	}
	if _, err := UpdateFields(u, "nope"); err == nil {
		t.Error("UpdateFields unknown column: want error")
	}
	where, err := WhereFields(u, "score")
	if err != nil || where["score"] != 0 {
		t.Errorf("WhereFields zero = %v, %v", where, err)
	}
}

func TestRepofixCreateInsertsZeroColumns(t *testing.T) {
	repo := &repository[repofixTagged]{table: "users", primaryKey: "id"}
	query, values, err := repo.buildInsertQuery(repofixTaggedZero(), QueryParams{})
	if err != nil {
		t.Fatal(err)
	}
	if query != "INSERT INTO users (age, name, score) VALUES (:age, :name, :score)" {
		t.Fatalf("query = %q", query)
	}
	if values["age"] != 0 || values["score"] != 0 {
		t.Fatalf("values = %v", values)
	}
	// Explicitly listing the omitempty column forces it in.
	query, _, err = repo.buildInsertQuery(repofixTaggedZero(), QueryParams{Fields: []string{"id", "name"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(query, "(id, name)") {
		t.Fatalf("forced-fields query = %q", query)
	}
}

func repofixTaggedZero() repofixTagged { return repofixTagged{Name: "ada"} }

func TestRepofixUpdateZeroPaths(t *testing.T) {
	repo := &repository[repofixUser]{table: "users", primaryKey: "id"}
	cond := map[string]any{"id": 7}
	// Map zero.
	query, values, err := repo.buildUpdateQuery(map[string]any{"age": 0}, cond, QueryParams{})
	if err != nil || !strings.Contains(query, "age = :age") || values["age"] != 0 {
		t.Fatalf("map zero update: %q %v %v", query, values, err)
	}
	// Struct + IncludeZero.
	query, values, err = repo.buildUpdateQuery(repofixUserZero(), cond, QueryParams{IncludeZero: []string{"age"}})
	if err != nil || values["age"] != 0 {
		t.Fatalf("struct IncludeZero update: %q %v %v", query, values, err)
	}
	// Struct without opt-in: zero age is "not set", name still updates.
	_, values, err = repo.buildUpdateQuery(repofixUserZero(), cond, QueryParams{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := values["age"]; ok {
		t.Fatalf("zero age leaked into struct update: %v", values)
	}
	// Condition zero filter via map.
	where, params, err := buildWhereClause(map[string]any{"age": 0})
	if err != nil || where != "age = :age" || params["age"] != 0 {
		t.Fatalf("zero condition: %q %v %v", where, params, err)
	}
}

func repofixUserZero() repofixUser { return repofixUser{ID: 7, Name: "ada", Age: 0} }

func TestRepofixParamNameCollisions(t *testing.T) {
	where, params, err := buildWhereClause(map[string]any{
		"a.b":     1,
		"a_b":     2,
		"a_dot_b": 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(params) != 3 {
		t.Fatalf("params collided: %q %v", where, params)
	}
	seen := map[any]bool{}
	for _, v := range params {
		seen[v] = true
	}
	if !seen[1] || !seen[2] || !seen[3] {
		t.Fatalf("param values lost: %v", params)
	}
	// Update SET vs WHERE collision.
	repo := &repository[map[string]any]{table: "t", primaryKey: "id"}
	_, values, err := repo.buildUpdateQuery(
		map[string]any{"a_b": "new"},
		map[string]any{"a.b": "old", "where_a_b": "other"},
		QueryParams{})
	if err != nil {
		t.Fatal(err)
	}
	vals := map[any]bool{}
	for _, v := range values {
		vals[v] = true
	}
	if !vals["new"] || !vals["old"] || !vals["other"] || len(values) != 3 {
		t.Fatalf("update params collided: %v", values)
	}
	// Bulk: column a_1 row 0 vs column a row 1.
	rows := []any{
		map[string]any{"a": 10, "a_1": 11},
		map[string]any{"a": 20, "a_1": 21},
	}
	_, args, err := repo.buildBulkInsertQuery(rows, QueryParams{})
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 4 {
		t.Fatalf("bulk args collided: %v", args)
	}
}

func TestRepofixCountGroupByWraps(t *testing.T) {
	repo := &repository[repofixUser]{table: "users", primaryKey: "id"}
	query, _, err := repo.buildQuery(
		map[string]any{"org_id": 3},
		QueryParams{GroupBy: []string{"org_id"}, Limit: 10, Offset: 5, Sort: Sort{Field: "org_id"}},
		true)
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT COUNT(*) as total_rows FROM (SELECT 1 FROM users WHERE org_id = :org_id GROUP BY org_id) AS count_query"
	if query != want {
		t.Fatalf("count query = %q\nwant       %q", query, want)
	}
	plain, _, err := repo.buildQuery(nil, QueryParams{Limit: 10, Offset: 5}, true)
	if err != nil {
		t.Fatal(err)
	}
	if plain != "SELECT COUNT(*) as total_rows FROM users" {
		t.Fatalf("plain count = %q", plain)
	}
}

func TestRepofixCreateManyCapAndAtomic(t *testing.T) {
	db := repofixDB(t)
	repo := New[repofixUser](db, "users", "id")
	rows := []any{repofixUser{ID: 1, Name: "a"}, repofixUser{ID: 2, Name: "b"}}
	if err := repo.CreateMany(context.Background(), rows, MaxBulkInsertChunkSize+1); err == nil {
		t.Fatal("oversize chunk: want error")
	}
	atomic, ok := repo.(AtomicRepository[repofixUser])
	if !ok {
		t.Fatal("built-in repository does not expose CreateManyAtomic")
	}
	if err := atomic.CreateManyAtomic(context.Background(), rows, 1); err != nil {
		t.Fatalf("atomic create many: %v", err)
	}
	if err := CreateManyAtomic(context.Background(), repo, rows, 0); err != nil {
		t.Fatalf("atomic helper: %v", err)
	}
}

func TestRepofixPreloadPoolAndBatchGuards(t *testing.T) {
	db := repofixDB(t)
	db.SetMaxOpenConns(1)
	repo := New[repofixUser](db, "users", "id").
		Preload(Relation{With: "orders", LocalField: "id", RelatedField: "user_id"})
	if _, err := FindPreloadedCursor(context.Background(), repo, nil); err == nil {
		t.Fatal("MaxOpenConns=1 streaming preload: want pool error")
	}
	db.SetMaxOpenConns(4)
	if _, err := FindPreloadedCursorWithConfig(context.Background(), repo, nil,
		PreloadedCursorConfig{BatchSize: MaxPreloadedCursorBatchSize + 1}); err == nil {
		t.Fatal("oversize BatchSize: want error")
	}
}

type repofixAuthor struct {
	ID    int64          `db:"id" json:"id"`
	Books []repofixBook  `db:"books" json:"books"`
	When  time.Time      `db:"created_at" json:"created_at"`
	Blob  []byte         `db:"blob" json:"blob"`
	Extra map[string]any `db:"extra" json:"extra"`
}

type repofixBook struct {
	ID       int64  `db:"id" json:"id"`
	AuthorID int64  `db:"author_id" json:"author_id"`
	Title    string `db:"title" json:"title"`
}

func TestRepofixMapConversionPreservesTypes(t *testing.T) {
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	m, err := toMap(repofixAuthor{ID: 5, When: when, Blob: []byte{1, 2}})
	if err != nil {
		t.Fatal(err)
	}
	if m["id"] != int64(5) || m["created_at"] != when {
		t.Fatalf("toMap lost types: %#v", m)
	}
	m["books"] = []map[string]any{
		{"id": int64(1), "author_id": int64(5), "title": "t"},
	}
	var author repofixAuthor
	if err := fromMap(m, &author); err != nil {
		t.Fatal(err)
	}
	if author.ID != 5 || !author.When.Equal(when) || len(author.Books) != 1 || author.Books[0].Title != "t" {
		t.Fatalf("fromMap = %#v", author)
	}
}

func TestRepofixCreateUpdateWriteBack(t *testing.T) {
	db := repofixDB(t)
	repo := New[repofixUser](db, "users", "id")
	user := &repofixUser{Name: "bob", Age: 0}
	if err := repo.Create(context.Background(), user); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Fake driver RETURNING row is id=7 name=alice age=30.
	if user.ID != 7 || user.Name != "alice" || user.Age != 30 {
		t.Fatalf("create write-back = %#v", user)
	}
	user2 := &repofixUser{ID: 7, Name: "carol", Age: 0}
	fields, err := UpdateFields(user2, "age")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Update(context.Background(), fields, map[string]any{"id": 7}); err != nil {
		t.Fatalf("update zero: %v", err)
	}
}

func TestRepofixShapeCacheStable(t *testing.T) {
	cond := map[string]any{"id": 1, "name": "a"}
	first, _, err := buildWhereClause(cond)
	if err != nil {
		t.Fatal(err)
	}
	cond["id"] = 2
	second, params, err := buildWhereClause(cond)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || params["id"] != 2 {
		t.Fatalf("shape cache: %q vs %q params=%v", first, second, params)
	}
}
