package jsonbq

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func condSQL(c Condition, column string) (string, []any, error) {
	q := &Query{}
	c.Build(q, column)
	if q.err != nil {
		return "", nil, q.err
	}
	return strings.TrimSpace(q.String()), q.Args(), nil
}

func TestRepofixIdentifierValidation(t *testing.T) {
	injections := []string{
		"users; DROP TABLE users", "users WHERE 1=1", "users--", "1users",
		"users.name.extra.deep", "users)", "(SELECT 1)", "users, secrets",
		"users name alias extra",
	}
	for _, bad := range injections {
		if _, _, err := (&SelectQuery{columnName: "data"}).From(bad).BuildE(); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("From(%q) err = %v", bad, err)
		}
	}
	valid := []string{"users", "public.users", "users u", "public.users AS u", `"weird name"`}
	for _, good := range valid {
		sql, _, err := (&SelectQuery{columnName: "data"}).From(good).BuildE()
		if err != nil || !strings.Contains(sql, "FROM "+good) {
			t.Errorf("From(%q) = %q, %v", good, sql, err)
		}
	}
	// Select / OrderBy / GroupBy / Join / Returning / Col / Cast / As.
	if _, _, err := (&SelectQuery{columnName: "data"}).Select("id; DROP").From("t").BuildE(); err == nil {
		t.Error("Select injection accepted")
	}
	if _, _, err := (&SelectQuery{columnName: "data"}).From("t").OrderBy("id DESC; DROP").BuildE(); err == nil {
		t.Error("OrderBy injection accepted")
	}
	if _, _, err := (&SelectQuery{columnName: "data"}).From("t").GroupBy("id)").BuildE(); err == nil {
		t.Error("GroupBy injection accepted")
	}
	if _, _, err := (&SelectQuery{columnName: "data"}).From("t").Join("JOIN u ON u.id = t.id OR 1=1").BuildE(); err == nil {
		t.Error("Join injection accepted")
	}
	if sql, _, err := (&SelectQuery{columnName: "data"}).From("t").
		Join("LEFT JOIN public.entries e ON e.tenant_id = t.tenant_id").BuildE(); err != nil {
		t.Errorf("valid Join rejected: %q %v", sql, err)
	}
	if _, _, err := (&SelectQuery{columnName: "data"}).From("t").InnerJoin("u; DROP", Col("u.id").Eq(1)).BuildE(); err == nil {
		t.Error("InnerJoin table injection accepted")
	}
	if _, _, err := (&InsertQuery{table: "t", columnName: "data"}).Data(map[string]any{}).Returning("id; DROP").Build(); err == nil {
		t.Error("Insert Returning injection accepted")
	}
	if _, _, err := (&UpdateQuery{table: "t", columnName: "data"}).SetData(map[string]any{}).AllowAll().Returning("id)").Build(); err == nil {
		t.Error("Update Returning injection accepted")
	}
	if _, _, err := (&DeleteQuery{table: "t", columnName: "data"}).AllowAll().Returning("*; DROP").BuildE(); err == nil {
		t.Error("Delete Returning injection accepted")
	}
	if _, _, err := (&BatchInsertQuery{table: "t", columnName: "data"}).Data([]any{map[string]any{}}).Returning("id--").Build(); err == nil {
		t.Error("Batch Returning injection accepted")
	}
	if _, _, err := SQLE(Col("p.data; DROP"), "data"); !errors.Is(err, ErrInvalidIdentifier) {
		t.Errorf("Col injection err = %v", err)
	}
	if sql, _, err := SQLE(Col("p.data"), "data"); err != nil || sql != "p.data" {
		t.Errorf("Col qualified = %q %v", sql, err)
	}
	if _, _, err := SQLE(Col("id").Cast("text; DROP"), "data"); err == nil {
		t.Error("Cast injection accepted")
	}
	for _, typ := range []string{"text", "numeric(12,2)", "timestamp with time zone", "text[]", "double precision"} {
		if _, _, err := SQLE(Col("id").Cast(typ), "data"); err != nil {
			t.Errorf("Cast(%q) rejected: %v", typ, err)
		}
	}
	if _, _, err := SQLE(CountAll().As("cnt; DROP"), "data"); err == nil {
		t.Error("As injection accepted")
	}
	// Bad JSONB column name fails the build.
	if _, _, err := condSQL(At("name").Eq("x"), "data; DROP"); err == nil {
		t.Error("columnName injection accepted")
	}
	if sql, _, err := condSQL(At("name").Eq("x"), "p.data"); err != nil || !strings.HasPrefix(sql, "p.data->>") {
		t.Errorf("qualified columnName = %q %v", sql, err)
	}
	// Schema-qualified table in write builders.
	if _, _, err := (&DeleteQuery{table: "public.users", columnName: "data"}).AllowAll().BuildE(); err != nil {
		t.Errorf("schema.table delete rejected: %v", err)
	}
}

func TestRepofixEmptyInAndNilComparisons(t *testing.T) {
	sql, args, err := condSQL(Col("id").In(), "data")
	if err != nil || sql != "FALSE" || len(args) != 0 {
		t.Errorf("empty In = %q %v %v", sql, args, err)
	}
	sql, _, err = condSQL(Col("id").NotIn(), "data")
	if err != nil || sql != "TRUE" {
		t.Errorf("empty NotIn = %q %v", sql, err)
	}
	sql, args, err = condSQL(At("email").Eq(nil), "data")
	if err != nil || !strings.HasSuffix(sql, "IS NULL") || len(args) != 0 {
		t.Errorf("Eq(nil) = %q %v %v", sql, args, err)
	}
	sql, args, err = condSQL(At("email").Ne(nil), "data")
	if err != nil || !strings.HasSuffix(sql, "IS NOT NULL") || len(args) != 0 {
		t.Errorf("Ne(nil) = %q %v %v", sql, args, err)
	}
}

func TestRepofixContainsMarshalError(t *testing.T) {
	if _, _, err := condSQL(Contains(make(chan int)), "data"); err == nil {
		t.Fatal("Contains unmarshalable: want error")
	}
	if _, _, err := condSQL(ContainedBy(func() {}), "data"); err == nil {
		t.Fatal("ContainedBy unmarshalable: want error")
	}
	if sql, _ := func() (string, []any) { sql, args, _ := condSQL(Contains(make(chan int)), "data"); return sql, args }(); sql != "" {
		t.Fatalf("Contains error SQL = %q, want empty", sql)
	}
}

func TestRepofixWholeTableGuards(t *testing.T) {
	if _, _, err := (&UpdateQuery{table: "t", columnName: "data"}).SetData(map[string]any{"a": 1}).Build(); !errors.Is(err, ErrWholeTableWrite) {
		t.Errorf("whole-table update err = %v", err)
	}
	if _, _, err := (&UpdateQuery{table: "t", columnName: "data"}).SetData(map[string]any{"a": 1}).AllowAll().Build(); err != nil {
		t.Errorf("AllowAll update err = %v", err)
	}
	if _, _, err := (&DeleteQuery{table: "t", columnName: "data"}).BuildE(); !errors.Is(err, ErrWholeTableWrite) {
		t.Errorf("whole-table delete err = %v", err)
	}
	if _, _, err := (&DeleteQuery{table: "t", columnName: "data"}).Where(nil).BuildE(); !errors.Is(err, ErrWholeTableWrite) {
		t.Errorf("nil-condition delete err = %v", err)
	}
	if _, _, err := (&DeleteQuery{table: "t", columnName: "data"}).AllowAll().BuildE(); err != nil {
		t.Errorf("AllowAll delete err = %v", err)
	}
	if _, _, err := (&RemoveQuery{table: "t", columnName: "data"}).Fields(RemoveKey("a")).BuildE(); !errors.Is(err, ErrWholeTableWrite) {
		t.Errorf("whole-table remove err = %v", err)
	}
}

func TestRepofixCountGroupByAndPageOverflow(t *testing.T) {
	q := (&SelectQuery{columnName: "data"}).From("users").GroupBy("org_id")
	countSQL, _, err := q.buildCountSQL()
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT COUNT(*) FROM (SELECT * FROM users GROUP BY org_id) AS count_query"
	if countSQL != want {
		t.Fatalf("count SQL = %q\nwant      %q", countSQL, want)
	}
	if _, _, err := (&SelectQuery{columnName: "data"}).From("t").Page(math.MaxInt, 20).BuildE(); err == nil {
		t.Fatal("Page overflow: want error")
	}
	sql, args, err := (&SelectQuery{columnName: "data"}).From("t").Page(1, 5000).BuildE()
	if err != nil || len(args) != 2 || args[0] != MaxPageLimit {
		t.Fatalf("Page cap: %q %v %v", sql, args, err)
	}
	var rows []map[string]any
	if _, err := (&SelectQuery{columnName: "data"}).From("t").Paginate(math.MaxInt, 20, &rows); err == nil {
		t.Fatal("Paginate overflow: want error")
	}
}

func TestRepofixEmptyBatchAndUpdateNoSets(t *testing.T) {
	if _, _, err := (&BatchInsertQuery{table: "t", columnName: "data"}).Build(); err == nil {
		t.Fatal("empty BatchInsert: want error")
	}
	if _, _, err := (&UpdateQuery{table: "t", columnName: "data"}).AllowAll().Build(); err == nil {
		t.Fatal("update with no sets: want error")
	}
}

func TestRepofixLogicalEmpty(t *testing.T) {
	cases := []struct {
		cond Condition
		want string
	}{
		{And(), "TRUE"}, {Or(), "FALSE"}, {Not(nil), "TRUE"}, {And(nil, nil), "TRUE"},
	}
	for _, tc := range cases {
		sql, _, err := condSQL(tc.cond, "data")
		if err != nil || sql != tc.want {
			t.Errorf("logical = %q %v, want %q", sql, err, tc.want)
		}
	}
}

func FuzzRepofixLexSQL(f *testing.F) {
	f.Add("SELECT * FROM users WHERE id = :id AND data->>'name' = 'x'")
	f.Add("SELECT $$body :not_param$$, $tag$a'b$tag$ FROM t -- comment :x\nWHERE a = {{v}}")
	f.Add("SELECT 'unterminated")
	f.Add("/* nested /* comment */ still */ SELECT :a::text")
	f.Add("")
	f.Fuzz(func(t *testing.T, query string) {
		tokens, err := LexSQL(query)
		if err != nil {
			return
		}
		// Tokens must tile the input exactly, in order.
		pos := 0
		for _, tok := range tokens {
			if tok.Start != pos || tok.End < tok.Start || tok.End > len(query) {
				t.Fatalf("token %+v out of order at %d in %q", tok, pos, query)
			}
			if query[tok.Start:tok.End] != tok.Literal {
				t.Fatalf("token literal mismatch %+v in %q", tok, query)
			}
			pos = tok.End
		}
		if pos != len(query) {
			t.Fatalf("tokens cover %d of %d bytes in %q", pos, len(query), query)
		}
		_ = ParseTokens(tokens)
	})
}
