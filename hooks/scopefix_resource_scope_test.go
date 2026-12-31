package hooks

import (
	"context"
	"strings"
	"testing"

	"github.com/oarkflow/squealx"
)

func scopefixStrictHook() *ResourceScopeHook {
	return NewResourceScopeHook(
		staticResolver,
		ScopeRule{Table: "pipelines", Column: "tenant_id"},
		ScopeRule{Table: "users", Column: "tenant_id"},
		ScopeRule{Table: "orders", Column: "tenant_id"},
	).SetStrictMode(true).SetRejectUnknownShapes(true)
}

func scopefixBefore(t *testing.T, hook *ResourceScopeHook, query string, args ...any) (string, []any) {
	t.Helper()
	_, rewritten, gotArgs, err := hook.Before(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("unexpected error for %q: %v", query, err)
	}
	return rewritten, gotArgs
}

func scopefixExpectErr(t *testing.T, hook *ResourceScopeHook, query string, args ...any) error {
	t.Helper()
	_, _, _, err := hook.Before(context.Background(), query, args...)
	if err == nil {
		t.Fatalf("expected error for %q", query)
	}
	return err
}

func scopefixContains(t *testing.T, rewritten string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(rewritten, want) {
			t.Fatalf("expected rewritten query to contain %q, got: %s", want, rewritten)
		}
	}
}

func scopefixArgs(t *testing.T, got []any, want ...any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("expected args %#v, got %#v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected args %#v, got %#v", want, got)
		}
	}
}

// (a) Existing WHERE conditions are parenthesized before ANDing the scope
// predicate, so OR branches cannot leak.
func TestScopefixOrWhereParenthesized(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{
			name:  "select or",
			query: "SELECT * FROM pipelines p WHERE p.name = ? OR p.id = ?",
			args:  []any{"a", 7},
			want:  "WHERE (p.name = ? OR p.id = ?) AND (p.tenant_id = ?)",
		},
		{
			name:  "update or",
			query: "UPDATE pipelines p SET name = ? WHERE p.id = ? OR p.name = ?",
			args:  []any{"x", 7, "a"},
			want:  "WHERE (p.id = ? OR p.name = ?) AND (p.tenant_id = ?)",
		},
		{
			name:  "delete or",
			query: "DELETE FROM pipelines p WHERE p.id = ? OR p.name = ?",
			args:  []any{7, "a"},
			want:  "WHERE (p.id = ? OR p.name = ?) AND (p.tenant_id = ?)",
		},
		{
			name:  "select or with group by",
			query: "SELECT p.name, COUNT(*) FROM pipelines p WHERE p.a = ? OR p.b = ? GROUP BY p.name",
			args:  []any{1, 2},
			want:  "WHERE (p.a = ? OR p.b = ?) AND (p.tenant_id = ?) GROUP BY",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, gotArgs := scopefixBefore(t, hook, tc.query, tc.args...)
			scopefixContains(t, rewritten, tc.want)
			scopefixArgs(t, gotArgs, append(append([]any{}, tc.args...), 42)...)
		})
	}
}

// (b) Every comma-join table is scoped, not just the first.
func TestScopefixCommaJoinsScoped(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
		want  []string
	}{
		{
			name:  "comma two tables",
			query: "SELECT * FROM pipelines p, users u WHERE u.id = p.user_id",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?"},
		},
		{
			name:  "comma three tables",
			query: "SELECT * FROM pipelines p, users u, orders o WHERE u.id = p.user_id AND o.pipeline_id = p.id",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?", "o.tenant_id = ?"},
		},
		{
			name:  "comma then join",
			query: "SELECT * FROM pipelines p, users u JOIN orders o ON o.user_id = u.id WHERE u.id = p.user_id",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?", "o.tenant_id = ?"},
		},
		{
			name:  "derived then comma",
			query: "SELECT * FROM (SELECT * FROM orders) d, pipelines p WHERE p.id = d.pipeline_id",
			want:  []string{"orders.tenant_id = ?", "p.tenant_id = ?"},
		},
		{
			name:  "update from comma",
			query: "UPDATE pipelines p SET name = ? FROM users u, orders o WHERE u.id = p.user_id AND o.pipeline_id = p.id",
			args:  []any{"x"},
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?", "o.tenant_id = ?"},
		},
		{
			name:  "delete using comma",
			query: "DELETE FROM pipelines p USING users u, orders o WHERE u.id = p.user_id AND o.pipeline_id = p.id",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?", "o.tenant_id = ?"},
		},
		{
			name:  "parenthesized join expression",
			query: "SELECT * FROM (pipelines p JOIN users u ON u.id = p.user_id) WHERE p.id = ?",
			args:  []any{7},
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, _ := scopefixBefore(t, hook, tc.query, tc.args...)
			scopefixContains(t, rewritten, tc.want...)
		})
	}
}

// (c) Scalar/CASE/parenthesized subqueries are scoped; unknown shapes fail
// closed in strict mode.
func TestScopefixNestedAndParenthesizedScoped(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
		want  []string
	}{
		{
			name:  "scalar subquery in select list",
			query: "SELECT (SELECT MAX(p.id) FROM pipelines p) AS max_id",
			want:  []string{"FROM pipelines p WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "case subquery",
			query: "SELECT CASE WHEN EXISTS (SELECT 1 FROM pipelines p WHERE p.id = ?) THEN 1 ELSE 0 END",
			args:  []any{7},
			want:  []string{"(p.id = ?) AND (p.tenant_id = ?)"},
		},
		{
			name:  "two level in subquery scopes middle level",
			query: "SELECT * FROM orders o WHERE o.id IN (SELECT u.id FROM users u WHERE u.id IN (SELECT p.user_id FROM pipelines p))",
			want:  []string{"o.tenant_id = ?", "u.tenant_id = ?", "p.tenant_id = ?"},
		},
		{
			name:  "parenthesized statement",
			query: "(SELECT * FROM pipelines p WHERE p.id = ?)",
			args:  []any{7},
			want:  []string{"WHERE (p.id = ?) AND (p.tenant_id = ?)"},
		},
		{
			name:  "double parenthesized",
			query: "((SELECT * FROM pipelines p))",
			want:  []string{"WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "parenthesized union operands",
			query: "(SELECT p.id FROM pipelines p) UNION ALL (SELECT u.id FROM users u)",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?"},
		},
		{
			name:  "parenthesized then bare union operand",
			query: "(SELECT p.id FROM pipelines p) UNION ALL SELECT u.id FROM users u ORDER BY 1",
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?"},
		},
		{
			name:  "parenthesized with order limit",
			query: "(SELECT * FROM pipelines p) ORDER BY p.id LIMIT 10",
			want:  []string{"WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "explain select",
			query: "EXPLAIN SELECT * FROM pipelines p WHERE p.id = ? OR p.name = ?",
			args:  []any{7, "a"},
			want:  []string{"WHERE (p.id = ? OR p.name = ?) AND (p.tenant_id = ?)"},
		},
		{
			name:  "create table as select",
			query: "CREATE TEMP TABLE tmp_pipelines AS SELECT * FROM pipelines p",
			want:  []string{"WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "table shorthand",
			query: "TABLE pipelines ORDER BY id",
			want:  []string{"SELECT * FROM pipelines", "WHERE (pipelines.tenant_id = ?)", "ORDER BY"},
		},
		{
			name:  "data modifying cte",
			query: "WITH moved AS (DELETE FROM pipelines p WHERE p.id = ? RETURNING p.id) SELECT * FROM moved",
			args:  []any{7},
			want:  []string{"(p.id = ?) AND (p.tenant_id = ?)"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, _ := scopefixBefore(t, hook, tc.query, tc.args...)
			scopefixContains(t, rewritten, tc.want...)
		})
	}
}

func TestScopefixStrictRejectsUnknownShapes(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
	}{
		{name: "table function", query: "SELECT * FROM pipelines p, generate_series(1, 10) g"},
		{name: "values derived", query: "SELECT * FROM pipelines p, (VALUES (1)) v"},
		{name: "select into", query: "SELECT * INTO copy_pipelines FROM pipelines p"},
		{name: "truncate ruled", query: "TRUNCATE pipelines"},
		{name: "create view ruled", query: "CREATE VIEW v_pipelines AS SELECT * FROM pipelines p"},
		{name: "copy ruled", query: "COPY pipelines TO STDOUT"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scopefixExpectErr(t, hook, tc.query, tc.args...)
		})
	}
}

// (d) LEFT JOIN scope predicates go into ON, not WHERE.
func TestScopefixLeftJoinOnPlacement(t *testing.T) {
	hook := scopefixStrictHook()

	rewritten, gotArgs := scopefixBefore(t, hook,
		"SELECT * FROM pipelines p LEFT JOIN users u ON u.id = p.user_id WHERE p.name = ?", "a")
	scopefixContains(t, rewritten,
		"LEFT JOIN users u ON (u.id = p.user_id) AND (u.tenant_id = ?)",
		"WHERE (p.name = ?) AND (p.tenant_id = ?)")
	scopefixArgs(t, gotArgs, 42, "a", 42)

	// OR inside ON must not leak past the scope predicate.
	rewritten, _ = scopefixBefore(t, hook,
		"SELECT * FROM pipelines p LEFT OUTER JOIN users u ON u.id = p.user_id OR u.email = p.email")
	scopefixContains(t, rewritten,
		"ON (u.id = p.user_id OR u.email = p.email) AND (u.tenant_id = ?)",
		"WHERE (p.tenant_id = ?)")

	// Argument order follows placeholder order in the final query.
	rewritten, gotArgs = scopefixBefore(t, hook,
		"SELECT * FROM pipelines p LEFT JOIN users u ON u.id = ? WHERE p.name = ?", "on-arg", "where-arg")
	scopefixContains(t, rewritten, "ON (u.id = ?) AND (u.tenant_id = ?)")
	scopefixArgs(t, gotArgs, "on-arg", 42, "where-arg", 42)

	// LEFT JOIN USING cannot take an ON predicate: strict rejects.
	scopefixExpectErr(t, hook,
		"SELECT * FROM pipelines p LEFT JOIN users u USING (id)")
	// Non-strict falls back to WHERE (isolation preserved, semantics not).
	nonStrict := NewResourceScopeHook(staticResolver,
		ScopeRule{Table: "pipelines", Column: "tenant_id"},
		ScopeRule{Table: "users", Column: "tenant_id"})
	rewritten, _ = scopefixBefore(t, nonStrict,
		"SELECT * FROM pipelines p LEFT JOIN users u USING (id)")
	scopefixContains(t, rewritten, "u.tenant_id = ?")

	// RIGHT JOIN with the ruled table on the preserved side scopes in WHERE.
	rewritten, _ = scopefixBefore(t, hook,
		"SELECT * FROM countries c RIGHT JOIN pipelines p ON p.country_id = c.id")
	scopefixContains(t, rewritten, "WHERE (p.tenant_id = ?)")
	// RIGHT JOIN with a ruled nullable-side table fails closed in strict.
	scopefixExpectErr(t, hook,
		"SELECT * FROM pipelines p RIGHT JOIN countries c ON p.country_id = c.id")
	// FULL JOIN involving a ruled table fails closed in strict.
	scopefixExpectErr(t, hook,
		"SELECT * FROM pipelines p FULL JOIN users u ON u.id = p.user_id")
}

// (e) INSERT target enforcement.
func TestScopefixInsertEnforcement(t *testing.T) {
	hook := scopefixStrictHook()

	// Multi-row VALUES injection, one scope arg per row for ? placeholders.
	rewritten, gotArgs := scopefixBefore(t, hook,
		"INSERT INTO pipelines (name) VALUES (?), (?)", "a", "b")
	if rewritten != "INSERT INTO pipelines (name, tenant_id) VALUES (?, ?), (?, ?)" {
		t.Fatalf("unexpected rewrite: %s", rewritten)
	}
	scopefixArgs(t, gotArgs, "a", 42, "b", 42)

	// $n placeholder is reused across rows with a single added arg.
	rewritten, gotArgs = scopefixBefore(t, hook,
		"INSERT INTO pipelines (name) VALUES ($1), ($2)", "a", "b")
	scopefixContains(t, rewritten, "(name, tenant_id) VALUES ($1, $3), ($2, $3)")
	scopefixArgs(t, gotArgs, "a", "b", 42)

	// Tenant column present and provably the scope value.
	rewritten, _ = scopefixBefore(t, hook,
		"INSERT INTO pipelines (name, tenant_id) VALUES (?, ?)", "a", 42)
	if rewritten != "INSERT INTO pipelines (name, tenant_id) VALUES (?, ?)" {
		t.Fatalf("verified insert should be unchanged, got: %s", rewritten)
	}
	// Literal equal to scope value is accepted.
	scopefixBefore(t, hook, "INSERT INTO pipelines (name, tenant_id) VALUES ('a', 42)")

	// Provably different tenant value: cross-tenant write, rejected always.
	err := scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (name, tenant_id) VALUES (?, ?)", "a", 99)
	if code, ok := ScopeDenyCodeFromError(err); !ok || code != ScopeDenyCrossTenantWrite {
		t.Fatalf("expected cross-tenant code, got %v", err)
	}
	nonStrict := NewResourceScopeHook(staticResolver, ScopeRule{Table: "pipelines", Column: "tenant_id"})
	scopefixExpectErr(t, nonStrict,
		"INSERT INTO pipelines (name, tenant_id) VALUES (?, ?)", "a", 99)
	scopefixExpectErr(t, hook, "INSERT INTO pipelines (name, tenant_id) VALUES ('a', 99)")

	// Unprovable expression: strict rejects, non-strict passes through.
	scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (name, tenant_id) VALUES (?, current_tenant())", "a")
	scopefixBefore(t, nonStrict,
		"INSERT INTO pipelines (name, tenant_id) VALUES (?, current_tenant())", "a")

	// No column list: strict rejects, non-strict passes through.
	scopefixExpectErr(t, hook, "INSERT INTO pipelines VALUES (?, ?)", "a", 42)
	rewritten, _ = scopefixBefore(t, nonStrict, "INSERT INTO pipelines VALUES (?, ?)", "a", 42)
	if rewritten != "INSERT INTO pipelines VALUES (?, ?)" {
		t.Fatalf("non-strict no-column-list insert should pass through, got: %s", rewritten)
	}

	// INSERT ... SET injection and verification.
	rewritten, gotArgs = scopefixBefore(t, hook, "INSERT INTO pipelines SET name = ?", "a")
	scopefixContains(t, rewritten, "SET name = ?, tenant_id = ?")
	scopefixArgs(t, gotArgs, "a", 42)
	scopefixExpectErr(t, hook, "INSERT INTO pipelines SET name = ?, tenant_id = ?", "a", 99)

	// INSERT ... SELECT: tenant column absent strict-rejects; present with
	// scope placeholder verifies; present as column ref strict-rejects.
	scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (name) SELECT u.name FROM users u")
	scopefixBefore(t, hook,
		"INSERT INTO pipelines (name, tenant_id) SELECT u.name, ? FROM users u", 42)
	scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (name, tenant_id) SELECT u.name, u.tenant_id FROM users u")

	// ON CONFLICT DO UPDATE must not move the row to another tenant.
	scopefixBefore(t, hook,
		"INSERT INTO pipelines (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, tenant_id = EXCLUDED.tenant_id", 1, "a")
	scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET tenant_id = ?", 1, "a", 99)

	// UPDATE SET tenant column overwrite checks.
	scopefixBefore(t, hook, "UPDATE pipelines p SET tenant_id = ? WHERE p.id = ?", 42, 7)
	scopefixExpectErr(t, hook, "UPDATE pipelines p SET tenant_id = ? WHERE p.id = ?", 99, 7)
	scopefixExpectErr(t, hook, "UPDATE pipelines p SET p.tenant_id = 99 WHERE p.id = ?", 7)

	// Custom-predicate rule without Column cannot enforce inserts.
	custom := NewResourceScopeHook(staticResolver,
		ScopeRule{Table: "pipelines", Predicate: "{{alias}}.tenant_id = {{param}}"}).
		SetStrictMode(true).SetRejectUnknownShapes(true)
	scopefixExpectErr(t, custom, "INSERT INTO pipelines (name) VALUES (?)", "a")
	rewritten, _ = scopefixBefore(t, custom, "SELECT * FROM pipelines p")
	scopefixContains(t, rewritten, "p.tenant_id = ?")
}

// (f) Alias quoting/validation and invalid rules.
func TestScopefixAliasAndRuleValidation(t *testing.T) {
	hook := scopefixStrictHook()

	// Quoted alias keeps its quoting and case.
	rewritten, _ := scopefixBefore(t, hook, `SELECT * FROM pipelines AS "PipeLines"`)
	scopefixContains(t, rewritten, `"PipeLines".tenant_id = ?`)

	// Reserved-word alias is quoted in the predicate.
	rewritten, _ = scopefixBefore(t, hook, `SELECT * FROM pipelines AS "order"`)
	scopefixContains(t, rewritten, `"order".tenant_id = ?`)
	rewritten, _ = scopefixBefore(t, hook, "SELECT * FROM pipelines AS user")
	scopefixContains(t, rewritten, `"user".tenant_id = ?`)

	// Backtick and bracket quoted tables/aliases keep their quoting.
	rewritten, _ = scopefixBefore(t, hook, "SELECT * FROM `pipelines` AS `p`")
	scopefixContains(t, rewritten, "`p`.tenant_id = ?")
	rewritten, _ = scopefixBefore(t, hook, "SELECT * FROM [pipelines] AS [p]")
	scopefixContains(t, rewritten, "[p].tenant_id = ?")
	rewritten, _ = scopefixBefore(t, hook, `SELECT * FROM "pipelines" p`)
	scopefixContains(t, rewritten, "p.tenant_id = ?")

	// Invalid column in a rule fails closed when the table is referenced.
	badColumn := NewResourceScopeHook(staticResolver,
		ScopeRule{Table: "pipelines", Column: "tenant_id; DROP TABLE pipelines"})
	scopefixExpectErr(t, badColumn, "SELECT * FROM pipelines p")

	// Rule with neither Column nor Predicate fails closed on match.
	emptyRule := NewResourceScopeHook(staticResolver, ScopeRule{Table: "pipelines"})
	scopefixExpectErr(t, emptyRule, "SELECT * FROM pipelines p")

	// Unparseable rule table fails closed on every query.
	badTable := NewResourceScopeHook(staticResolver,
		ScopeRule{Table: "pipelines; DROP", Column: "tenant_id"})
	err := scopefixExpectErr(t, badTable, "SELECT * FROM users u")
	if code, ok := ScopeDenyCodeFromError(err); !ok || code != ScopeDenyInvalidRule {
		t.Fatalf("expected invalid rule code, got %v", err)
	}
}

// (g) Schema-qualification semantics.
func TestScopefixSchemaMatching(t *testing.T) {
	strict := scopefixStrictHook()
	// Rule "orders" vs other_schema.orders: ambiguous, strict rejects.
	scopefixExpectErr(t, strict, "SELECT * FROM other_schema.orders o")
	// Non-strict scopes it rather than passing it through.
	nonStrict := NewResourceScopeHook(staticResolver, ScopeRule{Table: "orders", Column: "tenant_id"})
	rewritten, _ := scopefixBefore(t, nonStrict, "SELECT * FROM other_schema.orders o")
	scopefixContains(t, rewritten, "o.tenant_id = ?")

	qualified := NewResourceScopeHook(staticResolver,
		ScopeRule{Table: "tenant.orders", Column: "tenant_id"},
		ScopeRule{Table: "pipelines", Column: "tenant_id"},
	).SetStrictMode(true).SetRejectUnknownShapes(true)
	// Exact qualified match scopes.
	rewritten, _ = scopefixBefore(t, qualified, "SELECT * FROM tenant.orders o")
	scopefixContains(t, rewritten, "o.tenant_id = ?")
	// Unqualified reference against a qualified rule is ambiguous: strict
	// rejects (it might resolve to tenant.orders via search_path).
	scopefixExpectErr(t, qualified, "SELECT * FROM orders o")
	// Differently-qualified reference is a different table: no rule applies,
	// and alongside a ruled table it passes in strict (non-strict-all) mode.
	rewritten, _ = scopefixBefore(t, qualified,
		"SELECT * FROM pipelines p JOIN archive.orders o ON o.pipeline_id = p.id")
	scopefixContains(t, rewritten, "p.tenant_id = ?")
	if strings.Contains(rewritten, "o.tenant_id") {
		t.Fatalf("archive.orders must not be scoped by tenant.orders rule, got: %s", rewritten)
	}
}

// (i) Placeholder detection is not fooled by literals/comments.
func TestScopefixPlaceholderDetection(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{
			name:  "dollar in literal",
			query: "SELECT * FROM pipelines p WHERE p.note = '$99'",
			want:  "p.tenant_id = ?",
		},
		{
			name:  "dollar and at in comment",
			query: "SELECT * FROM pipelines p /* $5 @p9 :named */ WHERE p.id = ?",
			args:  []any{7},
			want:  "p.tenant_id = ?",
		},
		{
			name:  "dollar quoted string",
			query: "SELECT * FROM pipelines p WHERE p.note = $$price $7$$",
			want:  "p.tenant_id = ?",
		},
		{
			name:  "at param in literal",
			query: "SELECT * FROM pipelines p WHERE p.note = '@p9' AND p.id = ?",
			args:  []any{7},
			want:  "p.tenant_id = ?",
		},
		{
			name:  "named in literal is positional query",
			query: "SELECT * FROM pipelines p WHERE p.note = ':tenant' AND p.id = ?",
			args:  []any{7},
			want:  "p.tenant_id = ?",
		},
		{
			name:  "real dollar placeholder still numbered",
			query: "SELECT * FROM pipelines p WHERE p.note = '$99' AND p.id = $1",
			args:  []any{7},
			want:  "p.tenant_id = $2",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, _ := scopefixBefore(t, hook, tc.query, tc.args...)
			scopefixContains(t, rewritten, tc.want)
		})
	}
}

// Named-parameter contract: hooks run before named expansion with
// args == [mapOrStruct]; scope values are injected as :__squealx_scope_N
// into a copy, never mutating the caller's value.
func TestScopefixNamedArgs(t *testing.T) {
	hook := scopefixStrictHook()

	t.Run("map copy injected, original untouched", func(t *testing.T) {
		original := map[string]any{"name": "a", "id": 7}
		rewritten, gotArgs := scopefixBefore(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name OR p.id = :id", original)
		scopefixContains(t, rewritten,
			"WHERE (p.name = :name OR p.id = :id) AND (p.tenant_id = :__squealx_scope_0)")
		if len(gotArgs) != 1 {
			t.Fatalf("expected single named arg, got %#v", gotArgs)
		}
		copied, ok := gotArgs[0].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any arg, got %T", gotArgs[0])
		}
		if copied["__squealx_scope_0"] != 42 || copied["name"] != "a" || copied["id"] != 7 {
			t.Fatalf("unexpected injected map: %#v", copied)
		}
		if _, exists := original["__squealx_scope_0"]; exists {
			t.Fatalf("original map was mutated: %#v", original)
		}
	})

	t.Run("struct converted via db tags and snake case", func(t *testing.T) {
		type filter struct {
			Name     string `db:"name"`
			PipeID   int
			Internal string `db:"-"`
		}
		rewritten, gotArgs := scopefixBefore(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name AND p.id = :pipe_id",
			filter{Name: "a", PipeID: 7, Internal: "x"})
		scopefixContains(t, rewritten, "p.tenant_id = :__squealx_scope_0")
		copied := gotArgs[0].(map[string]any)
		if copied["name"] != "a" || copied["pipe_id"] != 7 || copied["__squealx_scope_0"] != 42 {
			t.Fatalf("unexpected struct conversion: %#v", copied)
		}
		if _, exists := copied["internal"]; exists {
			t.Fatalf("db:\"-\" field must be skipped: %#v", copied)
		}
	})

	t.Run("embedded struct flattened", func(t *testing.T) {
		type base struct {
			Name string `db:"name"`
		}
		type filter struct {
			base
			ID int `db:"id"`
		}
		_, gotArgs := scopefixBefore(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name AND p.id = :id",
			filter{base: base{Name: "a"}, ID: 7})
		copied := gotArgs[0].(map[string]any)
		if copied["name"] != "a" || copied["id"] != 7 || copied["__squealx_scope_0"] != 42 {
			t.Fatalf("unexpected embedded conversion: %#v", copied)
		}
	})

	t.Run("batch slice of maps", func(t *testing.T) {
		rewritten, gotArgs := scopefixBefore(t, hook,
			"INSERT INTO pipelines (name) VALUES (:name)",
			[]map[string]any{{"name": "a"}, {"name": "b"}})
		scopefixContains(t, rewritten, "(name, tenant_id) VALUES (:name, :__squealx_scope_0)")
		maps, ok := gotArgs[0].([]map[string]any)
		if !ok || len(maps) != 2 {
			t.Fatalf("expected []map[string]any, got %#v", gotArgs)
		}
		for _, m := range maps {
			if m["__squealx_scope_0"] != 42 {
				t.Fatalf("scope value not injected into batch element: %#v", m)
			}
		}
	})

	t.Run("named insert verify mismatch", func(t *testing.T) {
		scopefixExpectErr(t, hook,
			"INSERT INTO pipelines (name, tenant_id) VALUES (:name, :tenant_id)",
			map[string]any{"name": "a", "tenant_id": 99})
		scopefixBefore(t, hook,
			"INSERT INTO pipelines (name, tenant_id) VALUES (:name, :tenant_id)",
			map[string]any{"name": "a", "tenant_id": 42})
	})

	t.Run("scope name collision avoided", func(t *testing.T) {
		rewritten, gotArgs := scopefixBefore(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :__squealx_scope_0",
			map[string]any{"__squealx_scope_0": "a"})
		scopefixContains(t, rewritten, "p.tenant_id = :__squealx_scope_1")
		copied := gotArgs[0].(map[string]any)
		if copied["__squealx_scope_0"] != "a" || copied["__squealx_scope_1"] != 42 {
			t.Fatalf("unexpected collision handling: %#v", copied)
		}
	})

	t.Run("unsupported named arg shape errors clearly", func(t *testing.T) {
		err := scopefixExpectErr(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name", "just-a-string")
		if !strings.Contains(err.Error(), "cannot inject scope value") {
			t.Fatalf("expected clear named-arg error, got: %v", err)
		}
	})

	t.Run("mixed named and positional strict rejects", func(t *testing.T) {
		scopefixExpectErr(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name AND p.id = ?",
			map[string]any{"name": "a"})
	})

	t.Run("named query matching no rule passes arg untouched", func(t *testing.T) {
		nonStrict := NewResourceScopeHook(staticResolver, ScopeRule{Table: "pipelines", Column: "tenant_id"})
		original := map[string]any{"name": "a"}
		rewritten, gotArgs := scopefixBefore(t, nonStrict,
			"SELECT * FROM countries c WHERE c.name = :name", original)
		if rewritten != "SELECT * FROM countries c WHERE c.name = :name" {
			t.Fatalf("expected passthrough, got: %s", rewritten)
		}
		if len(gotArgs) != 1 {
			t.Fatalf("expected original arg, got %#v", gotArgs)
		}
		if m, ok := gotArgs[0].(map[string]any); !ok || len(m) != 1 {
			t.Fatalf("expected untouched original map, got %#v", gotArgs[0])
		}
	})
}

// Adversarial shapes: multi-statement, self-join, lateral, join chains,
// scalar subqueries in SET/VALUES, REPLACE, conflict tails, arg ordering.
func TestScopefixAdversarialShapes(t *testing.T) {
	hook := scopefixStrictHook()
	cases := []struct {
		name  string
		query string
		args  []any
		want  []string
	}{
		{
			name:  "multi statement",
			query: "SELECT * FROM pipelines p WHERE p.id = ?; SELECT * FROM users u WHERE u.id = ?",
			args:  []any{1, 2},
			want:  []string{"p.tenant_id = ?", "u.tenant_id = ?"},
		},
		{
			name:  "self join",
			query: "SELECT * FROM pipelines p1 JOIN pipelines p2 ON p2.parent_id = p1.id",
			want:  []string{"p1.tenant_id = ?", "p2.tenant_id = ?"},
		},
		{
			name:  "left join chain",
			query: "SELECT * FROM pipelines p LEFT JOIN users u ON u.id = p.user_id LEFT JOIN orders o ON o.user_id = u.id",
			want:  []string{"ON (u.id = p.user_id) AND (u.tenant_id = ?)", "ON (o.user_id = u.id) AND (o.tenant_id = ?)", "WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "left join then comma",
			query: "SELECT * FROM pipelines p LEFT JOIN users u ON u.id = p.user_id, orders o WHERE o.pipeline_id = p.id",
			want:  []string{"ON (u.id = p.user_id) AND (u.tenant_id = ?)", "o.tenant_id = ?", "p.tenant_id = ?"},
		},
		{
			name:  "lateral derived",
			query: "SELECT * FROM pipelines p LEFT JOIN LATERAL (SELECT * FROM users u WHERE u.id = p.user_id) s ON true",
			want:  []string{"u.tenant_id = ?", "WHERE (p.tenant_id = ?)"},
		},
		{
			name:  "only keyword",
			query: "SELECT * FROM ONLY pipelines p",
			want:  []string{"p.tenant_id = ?"},
		},
		{
			name:  "scalar subquery in update set",
			query: "UPDATE pipelines p SET name = (SELECT u.name FROM users u WHERE u.id = p.user_id) WHERE p.id = ?",
			args:  []any{7},
			want:  []string{"u.tenant_id = ?", "p.tenant_id = ?"},
		},
		{
			name:  "scalar subquery in insert values with injection",
			query: "INSERT INTO pipelines (name) VALUES ((SELECT MAX(u.id) FROM users u))",
			want:  []string{"u.tenant_id = ?", "(name, tenant_id)"},
		},
		{
			name:  "replace into values injection",
			query: "REPLACE INTO pipelines (name) VALUES (?)",
			args:  []any{"a"},
			want:  []string{"(name, tenant_id) VALUES (?, ?)"},
		},
		{
			name:  "insert returning",
			query: "INSERT INTO pipelines (name) VALUES (?) RETURNING id",
			args:  []any{"a"},
			want:  []string{"(name, tenant_id) VALUES (?, ?) RETURNING id"},
		},
		{
			name:  "update join set where or",
			query: "UPDATE pipelines p JOIN users u ON u.id = p.user_id SET p.name = ? WHERE p.id = ? OR u.id = ?",
			args:  []any{"x", 1, 2},
			want:  []string{"(p.id = ? OR u.id = ?) AND (p.tenant_id = ? AND u.tenant_id = ?)"},
		},
		{
			name:  "delete order limit",
			query: "DELETE FROM pipelines p WHERE p.id = ? OR p.name = ? ORDER BY p.id LIMIT 1",
			args:  []any{1, "a"},
			want:  []string{"(p.id = ? OR p.name = ?) AND (p.tenant_id = ?) ORDER BY"},
		},
		{
			name:  "cte shadowing with comma",
			query: "WITH pipelines AS (SELECT * FROM orders o) SELECT * FROM pipelines, users u",
			want:  []string{"o.tenant_id = ?", "u.tenant_id = ?"},
		},
		{
			name:  "exists in join on",
			query: "SELECT * FROM pipelines p JOIN users u ON u.id = p.user_id AND EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)",
			want:  []string{"o.tenant_id = ?", "p.tenant_id = ?", "u.tenant_id = ?"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, _ := scopefixBefore(t, hook, tc.query, tc.args...)
			scopefixContains(t, rewritten, tc.want...)
		})
	}

	// Arg order: scope arg sits before LIMIT placeholder.
	_, gotArgs := scopefixBefore(t, hook, "SELECT * FROM pipelines p LIMIT ?", 10)
	scopefixArgs(t, gotArgs, 42, 10)

	// Arg order across nested EXISTS.
	rewritten, gotArgs := scopefixBefore(t, hook,
		"SELECT * FROM pipelines p WHERE p.id = ? AND EXISTS (SELECT 1 FROM users u WHERE u.id = ?)", 1, 2)
	scopefixContains(t, rewritten, "u.tenant_id = ?", "p.tenant_id = ?")
	scopefixArgs(t, gotArgs, 1, 2, 42, 42)

	// ON DUPLICATE KEY UPDATE without SET.
	scopefixBefore(t, hook,
		"INSERT INTO pipelines (id, name) VALUES (?, ?) ON DUPLICATE KEY UPDATE name = VALUES(name), tenant_id = VALUES(tenant_id)", 1, "a")
	scopefixExpectErr(t, hook,
		"INSERT INTO pipelines (id, name) VALUES (?, ?) ON DUPLICATE KEY UPDATE tenant_id = 99", 1, "a")

	// MERGE tenant overwrite in WHEN MATCHED.
	scopefixExpectErr(t, hook,
		"MERGE INTO pipelines p USING users u ON p.user_id = u.id WHEN MATCHED THEN UPDATE SET p.tenant_id = 99")

	// Strict-all rejects unruled comma table; derived/CTE exempt.
	strictAll := NewResourceScopeHook(staticResolver, ScopeRule{Table: "pipelines", Column: "tenant_id"}).
		SetStrictMode(true).SetRejectUnknownShapes(true).SetStrictAllTables(true)
	scopefixExpectErr(t, strictAll, "SELECT * FROM pipelines p, countries c")
	scopefixBefore(t, strictAll, "WITH x AS (SELECT * FROM pipelines p) SELECT * FROM x")

	// TABLESAMPLE and PARTITION are unknown shapes in strict mode.
	scopefixExpectErr(t, hook, "SELECT * FROM pipelines p TABLESAMPLE SYSTEM (10)")
	scopefixExpectErr(t, hook, "INSERT INTO pipelines PARTITION (p0) (name) VALUES (?)", "a")
}

// End-to-end named contract: the hook output feeds the existing named
// binder exactly as DB.NamedExec's plumbing does (args[0] is the named
// argument), for both map and struct inputs, with no panic and the scope
// value bound as a real parameter.
func TestScopefixNamedEndToEndBinder(t *testing.T) {
	hook := scopefixStrictHook()

	type filter struct {
		Name string `db:"name"`
	}
	for _, arg := range []any{
		map[string]any{"name": "a"},
		filter{Name: "a"},
		&filter{Name: "a"},
	} {
		rewritten, gotArgs := scopefixBefore(t, hook,
			"SELECT * FROM pipelines p WHERE p.name = :name", arg)
		bound, boundArgs, err := squealx.Named(rewritten, gotArgs[0])
		if err != nil {
			t.Fatalf("binder failed for %T: %v (query %s)", arg, err, rewritten)
		}
		if !strings.Contains(bound, "p.tenant_id = ?") {
			t.Fatalf("expected bound scope predicate, got: %s", bound)
		}
		scopefixArgs(t, boundArgs, "a", 42)
	}
}
