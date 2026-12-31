# Squealx examples

This directory is its own Go module (`module examples`, not published). Its
`go.mod` pins the Squealx modules at v0.1.0 and uses `replace` directives
to this checkout, so examples always compile against the in-repository
code. Run everything from this directory with `GOWORK=off` (the repository
`go.work` intentionally excludes `examples/`):

```bash
cd examples
GOWORK=off go build ./...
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
`MYSQL_DSN` / `PG_DSN` where the example reads it) before running. Each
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
