# Squealx examples

This directory is its own Go module (`module examples`, not published). Its
`go.mod` pins the Squealx modules at v0.1.0 and uses `replace` directives
to this checkout, so examples always compile against the in-repository
code. Run everything from this directory with `GOWORK=off` (the repository
`go.work` intentionally excludes `examples/`):

```bash
cd examples
./test.sh          # build everything + run the self-contained examples
```

## Self-contained (no database server needed)

These use in-memory SQLite or cqlite and run as-is:

| Example | Shows |
| --- | --- |
| `readme_tour/` | Tour of the README APIs on SQLite |
| `repository_complete/` | Repository CRUD, hooks, allowlisted query params, preloads, raw SQL, pagination, soft delete |
| `cursor/` | Typed streaming cursor |
| `named_in.go` | Named `IN :ids` / `IN (:ids)` placeholders |
| `sqlite.go`, `reject_unknown.go` | Resource scoping on a local SQLite file (creates a `.db` file) |
| `cqlite/quickstart/`, `cqlite/features/`, `cqlite/repository/`, `cqlite/transactions/`, `cqlite/master_replica/`, `cqlite/engine_native/` | cqlite driver examples (see `cqlite/README.md`) |

```bash
GOWORK=off go run ./readme_tour
GOWORK=off go run ./repository_complete
GOWORK=off go run ./cursor
GOWORK=off go run named_in.go
```

## Needs a local database server

Top-level programs (`main.go`, `query.go`, `repository.go`, `page.go`,
`hook.go`, `db_resolver.go`, `file.go`, `analyzer.go`, `create-index.go`,
`monitor*.go`, `jsonbq.go`, `return.go`, `mysql.go`) and the
`jsonbq_report_minimal/` and `processgate/` programs expect PostgreSQL or
MySQL on localhost. Adjust the DSN at the top of the file (or set
`MYSQL_DSN` / `PG_DSN`) before running. Each
top-level `.go` file is its own `package main` program; run one file at a
time, e.g. `GOWORK=off go run page.go`. They are build-checked by
`test.sh` but not executed.

## Notes

- Template rendering (`{{ ... }}` in SQL) is opt-in via
  `squealx.EnableTemplateRendering` and only for trusted,
  application-controlled template text. None of the self-contained
  examples need it; resource-scope predicate templates
  (`{{alias}}`/`{{param}}`) are a separate hook mechanism.
- `Paging` ordering is `OrderBy: []string{"id asc"}`; see the pagination
  section of the top-level README.

## Repeatable validation

`test.sh` requires Python 3 and Go. It builds every standalone program,
executes all 12 self-contained demos, and returns a nonzero exit status if
any build or execution fails. Each execution gets an isolated working
and temporary directory and a 60-second timeout. Interactive monitor demos
receive `exit` on stdin. No example files are written into the checkout.
Use `--logs /tmp/squealx-example-logs` to retain stdout/stderr and build logs.

To attempt all 29 programs, use **disposable databases**: several examples
create, update, truncate, or drop tables. PostgreSQL application examples
also need their original application schemas/data; an empty server is not
sufficient. MySQL's CTE example requires MySQL 8 or later.

```bash
PG_DSN='postgres://user:password@localhost:55432/demo?sslmode=disable' \
MYSQL_DSN='user:password@tcp(localhost:53308)/demo?parseTime=true&multiStatements=true' \
./test.sh --database-examples --logs /tmp/squealx-example-logs
```

`PG_DSN` overrides the PostgreSQL defaults; the runner passes it as
`JSONBQ_DSN` for the report demo too. `processgate` now reads `PG_DSN`
as documented. To rerun selected examples, append e.g.
`--only cursor mysql.go return.go`. The runner reports process success;
inspect logs and domain results as well when validating application-specific
examples. Database state is not automatically reset between programs.

Repository structs that rely on generated IDs must mark the ID
`db:"id,omitempty"`; otherwise Create inserts its zero value explicitly.
