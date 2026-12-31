# Changelog

All notable changes to Squealx are documented here. The core module and all
published submodules (`drivers/*`, `jsonbq`, `connection`,
`connection-lite`) are versioned and tagged in lockstep.

## v0.1.0 — 2026-12-31

First release with a license, a security policy, and lockstep submodule
pins. This release contains breaking behavior changes from the 2026-12-31
production audit; read "Breaking changes" before upgrading from v0.0.x.

### Breaking changes

- **Template rendering is opt-in.** Queries containing `{{ ... }}` are no
  longer rendered as templates by default. Rendering previously
  interpolated argument values into SQL text on every query that contained
  `{{` and had arguments. Enable it explicitly with
  `squealx.EnableTemplateRendering` only for application-controlled,
  trusted template text; keep data values in bind arguments. SQL file
  loader blocks that rely on `{{ ... }}` require the same opt-in.
- **Scan errors instead of silent corruption.** Scanning a value that does
  not fit the destination (for example 300 into `int8`, 3.9 into an integer
  type, a number into a string field, or a type mismatch that previously
  produced a zero value) now returns an error instead of silently
  truncating, wrapping, or zeroing. Code that relied on lossy scans will
  start receiving errors and must fix destination types or queries.
- **Resource-scope strictness.** The `hooks` resource-scope hook now fails
  closed for shapes it previously passed through or scoped incompletely
  (including `OR` precedence, comma joins, scalar subqueries, and
  parenthesized statements) when strict mode / reject-unknown-shapes is
  enabled, and `NamedExec` combined with the scope hook no longer panics.
  Queries that were previously (incorrectly) allowed unscoped may now be
  rejected or rewritten; audit scope rules and trusted-bypass usage.
  Hook bypass surfaces are unchanged and documented: raw
  `Prepare`/`Conn`/`Begin`/`NamedStmt` paths do not run hook rewriting
  (see SECURITY.md).
- **Resolver semantics.** `dbresolver.RegisterReplica` now actually adds
  the replica to the read set (previously registered replicas received
  zero reads). A configured default DB no longer pins all reads to itself;
  it is only used when it belongs to the operation's read/write candidate
  set, so load balancing across replicas takes effect. Health/eviction,
  sticky reads, and write failover behavior follow the resolver options;
  verify routing expectations with tests before upgrading.
- **Pagination API.** `squealx.Paging` ordering is
  `OrderBy []string` (entries like `"charge_master_id desc"`, validated as
  identifiers with optional `asc`/`desc`); the old `Sort`/`Dir` fields do
  not exist. `Paging.MaxPageLimit` caps `Limit` and is never read from
  user input. Negative page/limit values are errors instead of being
  silently normalized.
- **`SafeQuery` remains opt-in and heuristic.** It is still disabled by
  default; do not treat enabling it as injection protection. See
  SECURITY.md.
- **Retry safety.** `ExecRetryContext` now makes exactly one attempt
  unless `RetryPolicy.Idempotent` is set (or use
  `ExecIdempotentRetryContext`); ambiguous writes are never replayed by
  default. `ErrRetryExhausted` is returned only when attempts were
  actually exhausted.
- **Repository zero values / sentinel.** Struct `Create` inserts all
  mapped columns including zero values (tag autoincrement columns
  `db:"id,omitempty"`; use `CreateFields`/`UpdateFields`/`WhereFields` or
  `includezero` for explicit control). `NotNull` is now a typed
  `NotNullCondition` (plus `IsNull`); the literal string `"__NOTNULL__"`
  compares as a value. `CreateMany` is documented non-atomic across
  chunks; `CreateManyAtomic` runs in one transaction.
- **Paging caps/params.** Default `MaxPageLimit` cap is 1000 when unset;
  internal limit/offset bind params are `:__squealx_limit` /
  `:__squealx_offset` so user `:limit`/`:offset` bind as written.
- **jsonbq strictness.** Identifiers are validated (raw SQL only via
  `Raw`/`RawJoin`/`SelectExpr` etc.), empty `In`/`NotIn` become
  `FALSE`/`TRUE`, `Eq(nil)` is `IS NULL`, whole-table update/delete
  require conditions or `.AllowAll()`, marshal errors fail the build.
  `BuildE`/`SQLE` return errors; legacy `Build()` returns empty on error.
- **File loader strict = allowlist.** Unknown names and raw SQL are
  rejected in strict mode at every entry point; `-- connection:` is
  enforced in both modes; `GetQuery` returns a copy.
- **Pool config merging.** Partial `PoolConfig` merges with defaults;
  zero never silently means unlimited (explicit `PoolUnlimited` /
  `PoolNoIdle` / `PoolNoExpiry` sentinels). `WarmPool` rejects
  `n > MaxOpenConns` instead of hanging.
- **Resolver interface.** `DBResolver` gained `Register*DB` error-returning
  variants and `HealthStatus`; external implementers must add them.
  Writes go to a single primary by default; multi-master load balancing
  is explicit opt-in (`WithMultiMaster(true)`).

### Added

- `LICENSE` (MIT) with attribution for sqlx/reflectx heritage (jmoiron)
  and the `utils/xstrings` package (Copyright 2015 Huan Du).
- `SECURITY.md` with reporting instructions and safe-use requirements.
- `go.work` workspace for local development across the nine published
  modules, `scripts/release.sh` documenting lockstep tagging, and CI that
  builds/tests every module (see `.github/workflows/`).
- `examples/README.md` and `examples/test.sh` to build the examples
  against this checkout.

### Changed

- **Lockstep module pins.** Every published submodule now requires
  `github.com/oarkflow/squealx v0.1.0` (and `connection` requires the
  driver modules at v0.1.0), replacing the stale v0.0.81/v0.0.82 pins.
  Published `go.mod` files carry no `replace` directives; local
  development uses `go.work`, and `examples/`, `integration/`, and
  `benchmarks/` (unpublished) keep replace directives to this tree.
  `connection-lite` and `drivers/sqlite` import
  `github.com/oarkflow/squealx/internal/sqliteutil`, which exists in core
  v0.1.0, so the pin bump fixes their published builds (they did not build
  against v0.0.81).
- **Go version floors are per-module and evidence-based** (no patch pins):
  core, `jsonbq`, `connection-lite`, `drivers/mysql`, `drivers/cqlite`,
  and the slick benchmark require Go 1.24; `drivers/postgres` requires
  Go 1.25 (pgx v5.11.0); `drivers/sqlite`, `drivers/mssql`, `connection`,
  `integration`, and `examples` require Go 1.26 (modernc.org/sqlite and
  the SQL Server driver stack). Previously every module required
  Go 1.26.0.
- `drivers/sqlite` and `connection` now use `modernc.org/sqlite v1.62.0`
  (was v1.60.1), matching `examples/`.
- README: corrected pagination example, module layout, installation and
  Go-version notes, template opt-in, scope/hook bypass surfaces, and
  license section.

### Added (continued)

- Health checking with eviction/cooldown and per-DB circuit breakers
  wired into resolver selection; replica→replica→primary failover;
  sticky/read-your-writes (`WithStickyReads`, `WithPrimaryReads`,
  `WithStickyReadWindow`); exported dbresolver sentinel errors.
- `ScanAll`/`ScanAllContext` (the misspelled `ScannAll*` are deprecated
  aliases), `NamedSelectContext`/`NamedGetContext`, `PagesContext` /
  `PaginateContext` / `PaginateTypedContext`, `SetSafeQueryEnabled`,
  `SanitizeQueryWithOptions`/`RenderTemplateQuery`, fuzz targets for the
  named parser, file-loader parser, and jsonbq lexer.
- Performance: repository query-shape cache + manual identifier
  validation (no regexp per key) + no JSON round-trip in preload/update,
  `mayContainIN` guards (no regexp tax on plain NamedExec), 16-shard
  named-compile cache, scan-plan wrapper caching, Rebind fast path.

### Fixed

- Named-parameter lexical correctness (dollar quotes, nested comments,
  backtick/bracket identifiers, E'' escapes), Named IN in string literals
  and from struct args, Postgres `?`/`?|`/`?&` JSON operators in
  `In`/`Rebind`, `LimitQuery` preserving `OFFSET` and `FOR UPDATE`
  order, `WithReturning` preserving requested columns, `@` rewriting no
  longer corrupting MySQL `@var` or dollar-quoted bodies, `SafeQuery`
  checking map/struct args and the `#>` bypass, transaction helpers
  rolling back on panic, metrics in-flight leak on hook denial.
- Root test failures for invalid-UTF-8 JSON escaping in keyset/sink paths
  (previously failing despite documentation claiming a pass) — see the
  audit notes in PRODUCTION_AUDIT.md, which is superseded by this release.

## v0.0.82 and earlier

Pre-license development releases. No changelog was kept; v0.0.x is
unsupported (see SECURITY.md). Submodules pinned inconsistent core
versions (v0.0.81/v0.0.82) and `connection-lite`/`drivers/sqlite` did not
build against their pinned core.
