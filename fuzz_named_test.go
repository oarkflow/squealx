package squealx

import (
	"strings"
	"testing"
)

// FuzzCompileNamedQuery checks the named compiler and the lexical rewrites
// built on the same scanner never panic and keep their invariants on
// arbitrary input.
func FuzzCompileNamedQuery(f *testing.F) {
	seeds := []string{
		"SELECT * FROM t WHERE id = :id",
		"SELECT $$ :no $$, $tag$ :no $tag$, :yes",
		"SELECT /* a /* b :no */ c :no */ :yes",
		`SELECT E'it\'s :no', 'it''s :no', :yes`,
		"SELECT `a:b`, [c:d], \"e:f\", :yes",
		"SELECT:x'y:y'",
		"SELECT :a.b, :a., :a..b, x::int, y:=:z",
		"SELECT data ? 'k', tags ?| array['a'], id = ?",
		"SELECT @var := 1, @@global.sql_mode, @id",
		"SELECT * FROM t WHERE id IN (:ids) AND x = :x",
		"INSERT INTO t (a) VALUES (:a) ON CONFLICT DO UPDATE SET a = :a",
		"SELECT 'unterminated :no",
		"SELECT /* unterminated :no",
		"SELECT $$ unterminated :no",
		"SELECT :é, :名前, :_x1",
		"",
		":",
		"::",
		"SELECT arr[1:2], arr[:idx]",
	}
	for _, seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, query string) {
		for _, bindType := range []int{QUESTION, DOLLAR, NAMED, AT, UNKNOWN} {
			bound, names, positions := compileNamedQueryPos(query, bindType)
			if len(names) != len(positions) {
				t.Fatalf("bind %d: %d names, %d positions for %q", bindType, len(names), len(positions), query)
			}
			for i, pos := range positions {
				if pos < 0 || pos >= len(bound) && len(bound) > 0 {
					t.Fatalf("bind %d: position %d out of range for %q -> %q", bindType, pos, query, bound)
				}
				if i > 0 && pos <= positions[i-1] {
					t.Fatalf("bind %d: positions not increasing for %q", bindType, query)
				}
			}
			if _, cachedNames, err := compileNamedQueryCached(query, bindType); err != nil || len(cachedNames) != len(names) {
				t.Fatalf("cached compile mismatch for %q bind %d: %v", query, bindType, err)
			}
		}
		// The other lexical rewrites must not panic or hang.
		_ = ReplacePlaceholders(query)
		_ = Rebind(DOLLAR, query)
		_ = LimitQuery(query)
		_ = WithReturning(query)
		_ = RemoveSQLComments([]byte(query))
		_, _, _ = In(query, []int{1}, 2)
		if IsNamedQuery(query) {
			_, names, _ := compileNamedQuery(query, QUESTION)
			if len(names) == 0 {
				t.Fatalf("IsNamedQuery(%q) true but no names", query)
			}
		}
		if strings.Contains(query, ":__squealx_scope_0") {
			_, names, _ := compileNamedQuery(query, QUESTION)
			found := false
			for _, name := range names {
				if name == "__squealx_scope_0" {
					found = true
				}
			}
			_ = found // may legitimately be inside a literal/comment
		}
	})
}
