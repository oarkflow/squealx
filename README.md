# Squealx

Squealx is a Go database toolkit built on top of `database/sql`. It keeps the familiar sqlx-style ergonomics for scanning, named parameters, bind rebinding, transactions, and prepared statements, then adds project-level features such as generic repositories, SQL file loading, query hooks, read/write database resolution, PostgreSQL JSONB query builders, encrypted JSONB shadow columns, and application-level resource scoping.

The module is intended for services that still want to write SQL directly, but need a stronger application layer around query execution, scanning, routing, and policy enforcement.

## Features

- sqlx-like `*DB`, `*Tx`, `*Stmt`, `*Rows`, and `*Row` wrappers over `database/sql`.
- Driver-aware bind placeholders for MySQL, PostgreSQL/pgx, SQLite, SQL Server, Oracle-style named binds, and dollar binds.
- Struct, map, scalar, slice, and typed generic scanning helpers.
- Named query support with `:field` placeholders from structs and maps.
- `IN` expansion for slice arguments.
- Context-aware query, exec, prepare, transaction, select, get, and named-statement methods.
- O(1)-memory typed streaming cursors with reusable scan plans, named/IN support, limits, and statistics.
- Explicit retry policies, transient failure classification, circuit breaking, pool validation, and health snapshots.
- Generic repository API with CRUD, filters, sorting, field selection, joins, grouping, pagination, raw SQL, soft delete, lifecycle hooks, and relation preloading.
- Query hook pipeline for before, after, error, logging, slow-query, and notifier hooks.
- Resource scoping hook for application-level row access control.
- SQL file loader with named query blocks, templating, hot reload, and change tracking.
- DB resolver for master/replica, read/write routing, prepared statement fan-out, default DB selection, and load balancing.
- Optional `jsonbq` module with PostgreSQL JSONB path expressions, query builders, pagination, indexes, SQL template parsing, decrypted reads, and encrypted shadow-column support.
- PostgreSQL monitoring query collection.
- Scanner/valuer datatypes for JSON, gzip text, binary payloads, arrays, maps, structs, `time.Time`, and nullable values.
- Configuration helpers, table-field introspection, SQL placeholder replacement, LIKE helpers, file execution, and direct scan utilities.

## Installation

```bash
go get github.com/oarkflow/squealx@v0.1.0
```

Core and all published submodules are versioned in lockstep; pin the same
version for every Squealx module you import (mixing v0.1.0 core with a
v0.0.x driver is unsupported). Minimum Go versions are per module: core,
`jsonbq`, `connection-lite`, `drivers/mysql`, and `drivers/cqlite` need
Go 1.24; `drivers/postgres` needs Go 1.25; `drivers/sqlite`,
`drivers/mssql`, and `connection` need Go 1.26.

Database drivers are separate Go modules, so install only the driver your application uses. Importing its helper package registers the corresponding `database/sql` driver:

```go
import "github.com/oarkflow/squealx/drivers/postgres"
```

For example, install core and PostgreSQL support with:

```bash
go get github.com/oarkflow/squealx@v0.1.0 github.com/oarkflow/squealx/drivers/postgres@v0.1.0
```

Equivalent modules are available at `github.com/oarkflow/squealx/drivers/mysql`, `/drivers/sqlite`, `/drivers/cqlite`, and `/drivers/mssql`. PostgreSQL JSONB helpers are also an optional module: `go get github.com/oarkflow/squealx/jsonbq`. The optional `github.com/oarkflow/squealx/connection` module provides `FromConfig` and intentionally includes all supported drivers; applications that want a single driver should import its driver module directly instead. No Go build tags are required to consume any of these modules.

## Quick Start

```go
package main

import (
    "log"

    "github.com/oarkflow/squealx/drivers/postgres"
)

type User struct {
    UserID    int    `db:"user_id"`
    Username  string `db:"username"`
    FirstName string `db:"first_name"`
    Email     string `db:"email"`
}

func main() {
    db, err := postgres.Open(
        "host=localhost user=postgres password=postgres dbname=app sslmode=disable",
        "primary",
    )
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    var users []User
    if err := db.Select(&users, "SELECT * FROM users WHERE active = ?", true); err != nil {
        log.Fatal(err)
    }
}
```

Driver helpers live in separate modules, import their matching `drivers/...` package to register the `database/sql` driver, and call `squealx.Connect` (which pings before returning). No build tags are needed. If you already have a `*sql.DB`, wrap it with `squealx.ConnectExist` or `squealx.OpenExist`.

## Supported Drivers

| Package | Driver name | Backing driver |
| --- | --- | --- |
| `drivers/postgres` | `pgx` | `github.com/jackc/pgx/v5/stdlib` |
| `drivers/mysql` | `mysql` | `github.com/go-sql-driver/mysql` |
| `drivers/sqlite` | `sqlite` | `modernc.org/sqlite` |
| `drivers/cqlite` | `cqlite` | `github.com/oarkflow/cqlite/driver` |
| `drivers/mssql` | `mssql` | `github.com/microsoft/go-mssqldb` |

The generic `squealx.Open(driverName, dsn, id)` and `squealx.Connect(driverName, dsn, id)` functions are also available.

`drivers/sqlite.Open` uses a bounded default pool of four open and two idle
connections for file-backed and shared-memory databases. A private
`":memory:"` database is limited to one open and one idle connection because
it exists only on its owning connection. Adjust limits with `SetMaxOpenConns`
and `SetMaxIdleConns` when your workload needs a different balance, or use
`drivers/sqlite.OpenWithPoolConfig` to apply custom limits before the startup
ping. SQLite opens also default to a 5 second busy timeout so concurrent file
writes wait for the current writer instead of failing immediately; set
`_busy_timeout` or `_timeout` in the DSN to choose another value. A canceled
operation waiting inside SQLite's busy handler may take until the lock clears
or the configured timeout expires to return. The opener rejects private
in-memory settings that can discard or multiply the owning connection; use a
shared-memory URI when several pooled connections must share the database.

The `BenchmarkSQLiteFilePoolConcurrentRead` and
`BenchmarkSQLiteFilePoolMixedReadWrite` benchmarks compare pool sizes under
parallel load. On an Apple M2 Pro, the median of three 300 ms runs measured
about 6.3 µs per concurrent read and 5.4 µs per mixed operation with four
connections, versus 4.6 µs and 4.2 µs with eight. Eight connections improved
these workloads, while allowing twice as many open connections; the default of
four keeps that resource cost bounded. Measure your own workload before
changing it, since SQLite journal mode, storage, and concurrency change the
tradeoff.

## Configuration

`squealx.Config` can decode JSON-like configuration and build DSNs for MySQL, PostgreSQL, and SQL Server. Extra keys are moved into `Params`.

```go
cfg, err := squealx.DecodeConfig(data)
if err != nil {
    return err
}

db, driver, err := connection.FromConfig(cfg)
_ = driver
_ = db
```

## Core Query API

Squealx keeps the common sqlx-style methods on both `*squealx.DB` and `*squealx.Tx`:

```go
var user User
err := db.Get(&user, "SELECT * FROM users WHERE user_id = ?", 10)

var users []User
err = db.Select(&users, "SELECT * FROM users WHERE org_id = ?", 7)

rows, err := db.Queryx("SELECT * FROM users")
if err != nil {
    return err
}
defer rows.Close()

for rows.Next() {
    var u User
    if err := rows.StructScan(&u); err != nil {
        return err
    }
}
```

Useful helpers include:

- `Get`, `Select`, `Queryx`, `QueryRowx`, `Exec`, `MustExec`
- `GetContext`, `SelectContext`, `QueryxContext`, `QueryRowxContext`, `ExecContext`
- `Preparex`, `PreparexContext`, `PrepareNamed`, `PrepareNamedContext`
- `Beginx`, `BeginTxx`, `MustBegin`, `MustBeginTx`, `With`, `WithTx`, `Withx`, `WithTxx`
- `LazyExec`, `LazySelect`, `LazySelect[T]`, `SelectTyped[T]`, `SelectEach[T]`
- `ExecWithReturn` for insert/update/delete workflows that should populate the supplied struct or map with the returned row where supported

By default, field names map with `xstrings.ToSnakeCase` and `db` struct tags are honored. Override globally through `squealx.NameMapper` before first use, or per database with `db.MapperFunc`.

### Connection And Pool Controls

`*squealx.DB` keeps access to the underlying `database/sql` controls:

```go
db.SetMaxOpenConns(25)
db.SetMaxIdleConns(25)
db.SetConnMaxLifetime(time.Hour)
db.SetConnMaxIdleTime(10 * time.Minute)

stats := db.Stats()
driverName := db.DriverName()
raw := db.DB()
_ = stats
_ = driverName
_ = raw
```

Open and wrap helpers:

- `Open`, `MustOpen`: open without pinging.
- `Connect`, `MustConnect`, `ConnectContext`: open and ping.
- `OpenExist`, `ConnectExist`, `NewDb`: wrap an existing `*sql.DB`.
- `NewSQLDb`: wrap a custom implementation of Squealx's `SQLDB` interface.

### Binding Utilities

Squealx can be used as a standalone binder:

```go
query := squealx.Rebind(squealx.DOLLAR, "SELECT * FROM users WHERE id = ?")
// SELECT * FROM users WHERE id = $1

query, args, err := squealx.In(
    "SELECT * FROM users WHERE id IN (?) AND active = ?",
    []int{1, 2, 3},
    true,
)

query, args, err = squealx.Named(
    "SELECT * FROM users WHERE org_id = :org_id",
    map[string]any{"org_id": 7},
)
```

Bind constants are `UNKNOWN`, `QUESTION`, `DOLLAR`, `NAMED`, and `AT`. Use `BindDriver(driverName, bindType)` to register or override a driver's placeholder style, and `BindType(driverName)` to inspect it.

### Smart `db.Select`

`db.Select` is the main read convenience method. It inspects the destination and SQL, then dispatches to the right helper automatically:

- Slice destination + positional placeholders: regular multi-row `Select`.
- Single struct/map/scalar destination: `Get`-style single-row scan.
- Named placeholders such as `:org_id`: `NamedSelect` for slices or `NamedGet` for single values.
- `IN (?)` patterns with slice arguments: `InSelect` for slices or `InGet` for single values.
- Map destinations: scans rows into `map[string]any`, typed maps, slices of maps, and slices of pointer maps.

That means these all work through `db.Select`:

```go
// Plain positional query into a slice.
var users []User
err := db.Select(&users, "SELECT * FROM users WHERE active = ?", true)

// Single row into a struct. db.Select notices the destination is not a slice.
var user User
err = db.Select(&user, "SELECT * FROM users WHERE user_id = ?", 10)

// Named parameters from a map.
err = db.Select(&users, `
    SELECT * FROM users
    WHERE org_id = :org_id AND active = :active
`, map[string]any{
    "org_id": 7,
    "active": true,
})

// Named parameters into a single row.
err = db.Select(&user, `
    SELECT * FROM users
    WHERE org_id = :org_id AND user_id = :user_id
`, map[string]any{
    "org_id":  7,
    "user_id": 10,
})

// IN expansion from a slice.
err = db.Select(&users, "SELECT * FROM users WHERE user_id IN (?)", []int{1, 2, 3})

// Single row with IN expansion.
err = db.Select(&user, "SELECT * FROM users WHERE user_id IN (?) LIMIT 1", []int{10, 11})

// Dynamic result rows.
var rows []map[string]any
err = db.Select(&rows, "SELECT user_id, username FROM users WHERE active = ?", true)
```

Use the explicit methods when you want to be direct about intent:

- `db.NamedSelect`, `db.NamedGet`, `db.NamedQuery`, `db.NamedExec`
- `db.InSelect`, `db.InGet`, `db.InExec`
- `db.Get` for a positional single-row read

`db.SelectContext` is context-aware but lower-level: it calls `QueryxContext` and scans the result. For context-aware named queries, use `NamedQueryContext` or a prepared named statement; for context-aware `IN` queries, expand with `db.In(...)` and then call a context method.

### Scanning Utilities

Rows and row wrappers support several scan styles:

```go
rows, err := db.Queryx("SELECT user_id, username FROM users")
if err != nil {
    return err
}
defer rows.Close()

for rows.Next() {
    values, err := rows.SliceScan()
    _ = values
    _ = err
}

var row map[string]any
err = db.Select(&row, "SELECT user_id, username FROM users WHERE user_id = ?", 10)

var typed []map[string]string
err = db.Select(&typed, "SELECT username, email FROM users")
```

Public scan helpers include `StructScan`, `MapScan`, `SliceScan`, `ScannAll`, and generic `ScanEach[T]`. Scanning is strict about fit: a value that overflows or cannot convert to the destination type (for example 300 into `int8`, or 3.9 into an integer field) returns an error instead of silently truncating or zeroing. Map scanning supports `map[string]any`, typed string-key maps, `[]map[string]any`, `[]any` containing row maps, and slices of typed maps or pointer maps.

## Named Queries

Named parameters bind from maps or structs:

```go
params := map[string]any{
    "org_id": 7,
    "active": true,
}

var users []User
err := db.NamedSelect(&users, `
    SELECT * FROM users
    WHERE org_id = :org_id AND active = :active
`, params)
```

`NamedExec`, `NamedQuery`, `NamedGet`, `NamedSelect`, `PrepareNamed`, `BindNamed`, `squealx.Named`, and `squealx.NamedDollar` are available.

## `IN` Queries

Slice arguments are expanded with `In`, `InSelect`, `InGet`, and `InExec`.

```go
ids := []int{1, 2, 3}

var users []User
err := db.InSelect(&users, "SELECT * FROM users WHERE user_id IN (?)", ids)
```

The query is rebound to the active driver's placeholder style.

Named slice placeholders can be written with or without parentheses:

```go
params := map[string]any{"ids": []int{1, 2, 3}}

var users []User

err := db.NamedSelect(&users, `
    SELECT * FROM users
    WHERE user_id IN :ids
`, params)

err = db.NamedSelect(&users, `
    SELECT * FROM users
    WHERE user_id IN (:ids)
`, params)
```

Slice expansion uses a private argument map, so generated bind values do not
modify the caller's map. An empty slice in an `IN` expression returns no rows.

## Returning Rows From Writes

`ExecWithReturn` runs an `INSERT`, `UPDATE`, or `DELETE` and writes the affected row back into the same struct or `map[string]any` used for named binding.

```go
type User struct {
    ID        int64     `db:"id"`
    Name      string    `db:"name"`
    Email     string    `db:"email"`
    CreatedAt time.Time `db:"created_at"`
}

user := &User{Name: "Alice", Email: "alice@example.com"}

err := db.ExecWithReturn(`
    INSERT INTO users (name, email)
    VALUES (:name, :email)
`, user)
if err != nil {
    return err
}

// user now contains returned columns such as ID and CreatedAt when available.
```

On PostgreSQL-compatible drivers such as `pgx`, Squealx executes the write as a single statement with `RETURNING *`. If the SQL already contains a `RETURNING` clause, `WithReturning` replaces it with `RETURNING *`; otherwise it appends `RETURNING *`.

```go
sql := squealx.WithReturning("UPDATE users SET email = :email WHERE id = :id")
// UPDATE users SET email = :email WHERE id = :id RETURNING *
```

For drivers without native `RETURNING *` support, Squealx falls back where possible:

- `INSERT`: executes the write, reads `LastInsertId`, then selects the row by primary key.
- `UPDATE`: executes the write, then selects the row by primary key from the provided arguments.
- `DELETE`: selects the row by primary key before deleting, so the deleted row can still be copied into the destination.

```go
user.Email = "alice+updated@example.com"

err = db.ExecWithReturn(`
    UPDATE users
    SET email = :email
    WHERE id = :id
`, user)
if err != nil {
    return err
}
```

`ExecWithReturn` requires a pointer to a struct or map because it both reads bind values and writes returned values. The fallback path depends on table metadata and a discoverable primary key, so native `RETURNING *` drivers are the most reliable option for complex write statements.

## Prepared Statements

Prepared statements keep the same scanning conveniences:

```go
stmt, err := db.Preparex("SELECT * FROM users WHERE org_id = ?")
if err != nil {
    return err
}
defer stmt.Close()

var users []User
err = stmt.Select(&users, 7)

named, err := db.PrepareNamed(`
    SELECT * FROM users
    WHERE org_id = :org_id AND active = :active
`)
if err != nil {
    return err
}
defer named.Close()

err = named.Select(&users, map[string]any{"org_id": 7, "active": true})
```

`NamedStmt` and `Stmt` also provide context methods such as `SelectContext`, `GetContext`, `QueryxContext`, `QueryRowxContext`, `ExecContext`, and `MustExecContext`.

## Transactions

Squealx exposes both manual transaction methods and callback helpers. The callback helpers commit when the function returns `nil` and roll back when the function returns an error.

```go
err := db.With(func(tx squealx.SQLTx) error {
    if _, err := tx.Exec("UPDATE accounts SET balance = balance - ? WHERE id = ?", 100, 1); err != nil {
        return err
    }
    if _, err := tx.Exec("UPDATE accounts SET balance = balance + ? WHERE id = ?", 100, 2); err != nil {
        return err
    }
    return nil
})
```

Use the helper that matches the transaction shape you need:

- `With(func(tx SQLTx) error)`: starts a transaction with `context.Background()` and passes the portable `SQLTx` interface. This is useful for code that should work with either standard or wrapped transaction implementations.
- `WithTx(ctx, opts, func(tx SQLTx) error)`: like `With`, but accepts a context and optional `*sql.TxOptions` for isolation level or read-only transactions.
- `Withx(func(tx *squealx.Tx) error)`: starts a transaction and passes the Squealx transaction wrapper, so code can use helpers such as `Get`, `Select`, `NamedExec`, `Queryx`, hooks, mapper settings, and driver-aware rebinding.
- `WithTxx(ctx, opts, func(tx *squealx.Tx) error)`: context-aware `Withx` with optional `*sql.TxOptions`.

```go
err := db.WithTxx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}, func(tx *squealx.Tx) error {
    var order Order
    if err := tx.Get(&order, "SELECT * FROM orders WHERE order_id = ? FOR UPDATE", orderID); err != nil {
        return err
    }

    _, err := tx.NamedExec(`
        UPDATE orders
        SET status = :status
        WHERE order_id = :order_id
    `, map[string]any{
        "order_id": order.OrderID,
        "status":   "paid",
    })
    return err
})
```

Manual transaction control is also available when application flow needs explicit commit or rollback:

```go
tx, err := db.Beginx()
if err != nil {
    return err
}
defer tx.Rollback()

if _, err := tx.Exec("INSERT INTO audit_logs (message) VALUES (?)", "started"); err != nil {
    return err
}

return tx.Commit()
```

Manual helpers include `Begin`, `BeginTx`, `Beginx`, `BeginTxx`, `MustBegin`, and `MustBeginTx`. `Begin` and `BeginTx` return standard transaction interfaces, while `Beginx` and `BeginTxx` return `*squealx.Tx`.

## Typed Helpers

```go
user, err := squealx.SelectTyped[User](
    db,
    "SELECT * FROM users WHERE user_id = ?",
    10,
)

users, err := squealx.SelectTyped[[]User](
    db,
    "SELECT * FROM users WHERE active = ?",
    true,
)

err = squealx.SelectEach[User](db, func(row User) error {
    // stream row-by-row
    return nil
}, "SELECT * FROM users")
```

For non-slice `SelectTyped[T]`, Squealx appends or replaces `LIMIT 1`.

## Generic Repository

The repository layer provides CRUD and filtering on top of `*squealx.DB`.

```go
type Author struct {
    AID      int    `db:"a_id" json:"a_id"`
    AuthID   int    `db:"auth_id" json:"auth_id"`
    Name     string `db:"name" json:"name"`
    Lastname string `db:"lastname" json:"lastname"`
}

func (Author) TableName() string {
    return "authors"
}

repo := squealx.New[Author](db, "authors", "a_id")

authors, err := repo.Find(ctx, map[string]any{
    "auth_id": []int{1, 2, 3},
})

first, err := repo.First(ctx, map[string]any{"a_id": 1})
count, err := repo.Count(ctx, map[string]any{"lastname": "Doe"})
```

Repository methods include `Find`, `All`, `First`, `Count`, `Create`, `Update`, `Delete`, `SoftDelete`, `Raw`, `RawExec`, `Paginate`, and `PaginateRaw`.

### Query Parameters

Repository queries can read `squealx.QueryParams` from context. Prefer `squealx.WithQueryParams` over raw context keys:

```go
ctx = squealx.WithQueryParams(ctx, squealx.QueryParams{
    Fields: []string{"a_id", "name"},
    Sort:   squealx.Sort{Field: "name", Dir: "asc"},
    Limit:  20,
    Offset: 0,
    AllowedFields: map[string]string{
        "a_id": "a_id",
        "name": "name",
    },
})
```

`QueryParams` supports selected fields, excluded fields, joins, group by, having, sorting, limit, and offset. Identifier values are validated. `Join`, `Having`, and repository raw SQL are allowlist-key based by default:

```go
ctx = squealx.WithQueryParams(ctx, squealx.QueryParams{
    Fields: []string{"author", "book_count"},
    Join:   []string{"books"},
    Having: "has_books",
    Sort:   squealx.Sort{Field: "author", Dir: "asc"},
    AllowedFields: map[string]string{
        "author":     "authors.name AS author",
        "book_count": "COUNT(books.id) AS book_count",
    },
    AllowedJoins: map[string]string{
        "books": "LEFT JOIN books ON books.author_id = authors.a_id",
    },
    AllowedHaving: map[string]string{
        "has_books": "COUNT(books.id) > 0",
    },
    AllowedRaw: map[string]string{
        "active_authors": "SELECT * FROM authors WHERE active = :active",
    },
})

authors, err := repo.Raw(ctx, "active_authors", map[string]any{"active": true})
```

For trusted server-side constants only, `AllowUnsafeRawSQL: true` preserves the older raw `Join`, `Having`, and `Raw` behavior. Do not enable it for request-derived values.

### Lifecycle Hooks

Entities can implement lifecycle hooks:

```go
func (a *Author) BeforeCreate(db *squealx.DB) error { return nil }
func (a *Author) AfterCreate(db *squealx.DB) error  { return nil }
func (a *Author) BeforeUpdate(db *squealx.DB) error { return nil }
func (a *Author) AfterUpdate(db *squealx.DB) error  { return nil }
func (a *Author) BeforeDelete(db *squealx.DB) error { return nil }
func (a *Author) AfterDelete(db *squealx.DB) error  { return nil }
```

### Trusted Expressions

Raw condition/update expressions must be marked as trusted application SQL. The legacy `squealx.ExprPrefix` string escape hatch is rejected by repository builders.

```go
err := repo.Update(ctx, map[string]any{
    "updated_at": squealx.Expr("CURRENT_TIMESTAMP"),
}, map[string]any{"a_id": 1})

rows, err := repo.Find(ctx, map[string]any{
    "not_deleted": squealx.Expr("deleted_at IS NULL"),
})
```

### Relation Preloading

Relations can be preloaded directly, through join tables, nested with dot notation, and filtered.
Related rows are streamed into the lookup map, avoiding an additional full result slice during preload assembly.

`Relation.With` names the related table for a direct preload, or a nested path for a nested preload. For example, `With: "books"` attaches related rows under the `books` key, while `With: "books.comments"` loads comments into each preloaded book.

```go
repo := squealx.New[map[string]any](db, "authors", "a_id")

books := squealx.Relation{
    With:                 "books",
    LocalField:           "a_id",
    RelatedField:         "b_id",
    JoinTable:            "author_books",
    JoinWithLocalField:   "auth_id",
    JoinWithRelatedField: "book_id",
}

comments := squealx.Relation{
    With:         "books.comments",
    LocalField:   "b_id",
    RelatedField: "book_id",
}

authors, err := repo.
    Preload(books, map[string]any{"book_name": "Go Programming"}).
    Preload(comments, map[string]any{"comment_text": "Great book!"}).
    Find(ctx, map[string]any{"a_id": []int{1}})
```

Relation fields:

- `With`: related table name or nested preload path, such as `books` or `books.comments`.
- `LocalField`: field on the current record used to collect lookup keys. For nested preloads, this field belongs to the already-loaded parent relation.
- `RelatedField`: field on the related table that matches the collected keys.
- `JoinTable`: optional intermediate table for many-to-many relations.
- `JoinWithLocalField`: field on the join table that points back to the current table.
- `JoinWithRelatedField`: field on the join table that points to the related table.
- `Filters`: optional relation-specific conditions. Passing a `map[string]any` as the second `Preload` argument sets this field for that preload call.

Direct one-to-many preload:

```go
orders := squealx.Relation{
    With:         "orders",
    LocalField:   "user_id",
    RelatedField: "user_id",
}

users, err := userRepo.Preload(orders).Find(ctx, map[string]any{"active": true})
```

Many-to-many preload through a join table:

```go
roles := squealx.Relation{
    With:                 "roles",
    LocalField:           "user_id",
    RelatedField:         "role_id",
    JoinTable:            "user_roles",
    JoinWithLocalField:   "user_id",
    JoinWithRelatedField: "role_id",
}

users, err := userRepo.Preload(roles).Find(ctx, map[string]any{"user_id": []int{1, 2}})
```

Nested preloads should be chained after the parent relation they depend on:

```go
lineItems := squealx.Relation{
    With:         "orders.line_items",
    LocalField:   "order_id",
    RelatedField: "order_id",
}

users, err := userRepo.
    Preload(orders).
    Preload(lineItems, map[string]any{"status": "ready"}).
    Find(ctx, map[string]any{"user_id": []int{1, 2}})
```

Preloaded rows are attached to map results using lower-case relation keys, such as `books` or `orders`. For struct repositories, Squealx converts the enriched row back into `T`, so define matching relation fields with compatible `db` or `json` tags when you want preloaded data on the struct.

## Pagination

```go
response := squealx.PaginateTyped[map[string]any](
    db,
    "SELECT * FROM charge_master",
    squealx.Paging{Page: 1, Limit: 20, OrderBy: []string{"charge_master_id desc"}},
)

items := response.Items
page := response.Pagination
_ = items
_ = page
```

Pagination returns item data plus metadata such as total count, page, limit, and page count.

Pagination helpers include:

- `Pages` for computing pagination metadata from a total and a result set.
- `Paginate` for scanning into a provided destination.
- `PaginateTyped[T]` for typed item responses.
- Repository `Paginate` and `PaginateRaw`.
- JSONB query `Paginate`, `PaginateResponse`, and typed JSONB pagination helpers.

`squealx.Paging` supports `Page`, `Limit`, `OrderBy` (a `[]string` of
validated `"column [asc|desc]"` entries), and `MaxPageLimit` (an
application-set cap on `Limit`, never read from user input). Negative
page/limit values return an error in the response instead of being
silently normalized.

## SQL File Loader

`LoadFromFile` and `LoadFromDir` read named query blocks from SQL files.

```sql
-- sql-name: list-cpt
-- doc: Get CPT codes
-- connection: primary

SELECT charge_master_id, work_item_id, cpt_hcpcs_code
FROM charge_master
WHERE work_item_id = @work_item_id
LIMIT {{if work_item_id == 33}} 1 {{else}} 10 {{end}};

-- sql-end
```

Use the query by name:

```go
loader, err := squealx.LoadFromFile("queries.sql")
if err != nil {
    return err
}

var rows []map[string]any
err = loader.Select(db, &rows, "list-cpt", map[string]any{
    "work_item_id": 33,
})
```

The loader exposes the same style of query, exec, named, `IN`, prepare, and connection methods, resolving the SQL by query name before execution. A single map or struct argument binds `:field` placeholders on every verb (`Get`, `Select`, `Exec`, `Queryx`, and friends), and `{{ ... }}` template blocks are rendered before execution only when template rendering is explicitly enabled with `squealx.EnableTemplateRendering` (trusted, application-controlled template text only; see SQL Safety Notes).

Loader query blocks store metadata:

- `-- sql-name:` unique query name (required, must be unique across all loaded files).
- `-- doc:` query documentation text (optional, repeatable; must appear at the top of the block).
- `-- connection:` optional connection key used by resolver workflows.
- SQL body between `-- sql-name:` and `-- sql-end` (required).

Malformed files are rejected with `*ParseError` values carrying source file and line information: unterminated blocks, stray `-- sql-end`, empty bodies, and duplicate names never load silently. When any file fails to parse during a reload, the previously loaded registry stays in place.

### Loader options

```go
loader, err := squealx.LoadFromDir("queries",
    squealx.WithRecursive(),          // descend into sub-directories
    squealx.WithExtensions(".sql"),   // file extensions to load (default ".sql")
    squealx.WithStrict(),             // fail on unknown query names and connection mismatches
    squealx.WithStmtCache(),          // cache prepared statement handles per query
    squealx.WithWatchInterval(2*time.Second),
    squealx.WithOnReload(func(cs *squealx.ChangeSet) {
        log.Println("queries changed:", cs)
    }),
)
```

Without `WithStrict`, unknown names fall back to raw SQL execution. With it, an unknown bare name returns `ErrQueryNotFound` and a `-- connection:` key that differs from the database ID returns `ErrConnectionMismatch`.

### Change handling

`Reload` fingerprints file contents, reuses the parsed statements of unchanged files, and swaps the registry atomically. It returns a `ChangeSet` listing added, updated, and removed query names. `Watch` polls the source files on an interval and reloads automatically, invoking `OnReload` callbacks for every non-empty change set:

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
go loader.Watch(ctx)
```

With `WithStmtCache`, prepared statement handles are reused across calls and closed automatically when a reload changes or removes the underlying SQL. Handles returned by the loader are borrowed: calling their `Close` method does not close the shared cached statement. `CloseStmts` closes all cached handles at shutdown. `BenchmarkFileLoaderPreparedStatementCache` compares repeated named prepare-and-read operations on SQLite; on Apple M2 Pro, five 500 ms runs measured medians of 1.71 µs, 664 B, and 21 allocations with caching versus 5.39 µs, 1,312 B, and 32 allocations without it. Treat this as a local comparison, not a cross-driver guarantee.

### Introspection

`Queries()`, `GetQuery(name)`, `Lookup(name)`, `MustGetQuery(name)`, `Names()`, `Has(name)`, `Sources()`, and `Resolve(nameOrSQL)` expose the loaded SQL definitions. Each `Query` records its `Source`, `Line`, `Doc`, `Connection`, and content `Hash`.

## Query Hooks

Hooks can rewrite queries, append arguments, audit execution, or transform errors. `DB` and `Tx` execution paths propagate hooks.

```go
db.UseBefore(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
    // inspect or rewrite query before execution
    return ctx, query, args, nil
})

db.UseAfter(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
    // audit successful execution
    return ctx, query, args, nil
})

db.UseOnError(func(ctx context.Context, err error, query string, args ...any) error {
    // replace or enrich the error
    return err
})
```

Objects implementing `BeforeHook`, `AfterHook`, or `ErrorerHook` can be installed with `db.Use(...)`.

Hooks run on the `DB`/`Tx` execution paths. Raw escape hatches do not run hook rewriting: statements from `Prepare`/`Preparex` executed outside the hooked paths, `Conn`/`Connx` raw connections, raw `Begin`/`Beginx` transactions used through `database/sql` directly, and `NamedStmt`. Do not route hook-dependent policy (such as resource scoping) through those surfaces unless the caller applies equivalent predicates itself. See SECURITY.md.

### Logger Hook

The `hooks` package includes a ready-made logger hook:

```go
loggerHook := hooks.NewLogger(logger, true, 250*time.Millisecond, func(query string, args []any, latency string) {
    // optional notification sink for query logs, slow queries, or errors
})

db.Use(loggerHook)
```

When `logSlowQuery` is true, only queries slower than the configured duration are logged as slow queries. When false, successful queries are logged normally. Errors are logged through `OnError`.

## Resource Scoping

The `hooks` package includes an application-level row access control hook. It rewrites supported SQL statements by injecting predicates for configured tables.

```go
type scopeKey string

const userIDKey scopeKey = "user_id"

scope := hooks.NewResourceScopeHook(
    hooks.ArgsFromContextValue(userIDKey),
    hooks.ScopeRule{Table: "pipelines", Column: "user_id"},
    hooks.ScopeRule{
        Table:     "entries",
        Predicate: "{{alias}}.pipeline_id IN (SELECT p.pipeline_id FROM pipelines p WHERE p.user_id = {{param}})",
    },
).
    SetStrictMode(true).
    SetRejectUnknownShapes(true).
    SetCompatibilityMode(false).
    SetAllowTrustedBypass(true).
    SetRequireBypassToken(true).
    SetAuditSink(func(ctx context.Context, d hooks.ScopeDecision) {
        // send d.Action, d.ReasonCode, d.MatchedTables, d.AppliedRules, etc. to telemetry
    })

db.Use(scope)

ctx := context.WithValue(context.Background(), userIDKey, 123)

var rows []Pipeline
err := db.SelectContext(ctx, &rows, "SELECT * FROM pipelines ORDER BY pipeline_id")
```

Supported statement families include `SELECT`, `UPDATE`, `DELETE`, `INSERT ... SELECT`, `MERGE`, `WITH` main statements, multi-statement SQL strings, joins, set operators, and nested subqueries. `INSERT ... VALUES` is not rewritten and can be rejected when `SetRejectUnknownShapes(true)` is enabled.

Important resource-scoping knobs:

- `SetStrictMode(true)` fails closed on missing context and invalid rule resolution.
- `SetRejectUnknownShapes(true)` rejects unrecognized query shapes.
- `SetStrictAllTables(true)` requires every discovered top-level table to have a rule.
- `SetCompatibilityMode(true)` allows low-confidence passthroughs during rollout.
- `SetPassthroughBudget(threshold, minSamples)` gates compatibility-mode passthroughs.
- `SetAuditSink` and `SetBudgetSink` expose policy decisions.
- `WithTrustedScopeBypass(ctx, reason)` allows explicit bypass when enabled and paired with the configured bypass token.

For fail-closed behavior use `SetStrictMode(true)` together with `SetRejectUnknownShapes(true)`; strict mode rejects shapes it cannot scope safely instead of passing them through. Scoping only applies to hooked execution paths — raw `Prepare`/`Conn`/`Begin`/`NamedStmt` surfaces bypass it (see Query Hooks above). See [RESOURCE_SCOPING.md](RESOURCE_SCOPING.md) and [RESOURCE_SCOPING_TEST_CASES.md](RESOURCE_SCOPING_TEST_CASES.md) for the full security model, predicate template rules, rollout guidance, and coverage cases.

## DB Resolver

The `dbresolver` package routes reads and writes across registered databases.

```go
resolver := dbresolver.MustNew(
    dbresolver.WithMasterDBs(primary),
    dbresolver.WithReplicaDBs(replica1, replica2),
    dbresolver.WithDefaultDB(primary),
    dbresolver.WithReadWritePolicy(dbresolver.ReadWrite),
)

var users []User
err := resolver.Select(&users, "SELECT * FROM users")

_, err = resolver.Exec("UPDATE users SET active = ? WHERE user_id = ?", false, 10)
```

Resolvers support master, replica, read-only, write-only, default DB selection, load balancing, query file loading, hooks, prepared statements, transactions, and most `*squealx.DB` query helpers. `RegisterReplica` adds the replica to the read set immediately. A default DB does not pin reads to itself: it is used only when it belongs to the operation's read/write candidate set, so replica load balancing still takes effect.

Resolver features include:

- `WithMasterDBs`, `WithReplicaDBs`, `WithDefaultDB`, `WithReadWritePolicy`, `WithLoadBalancer`, and `WithFileLoader`.
- Read/write policies: `ReadWrite`, `ReadOnly`, and `WriteOnly`.
- Load balancers: `NewRandomLoadBalancer` and `NewRoundRobinLoadBalancer`, plus custom `LoadBalancer` implementations.
- Runtime registration with `Register`, `RegisterMaster`, `RegisterReplica`, and `RegisterRead`.
- Direct DB selection with `Use(id)`, `UseDefault()`, `SetDefaultDB(id)`, and `GetDB(ctx, ids)`.
- Fan-out prepared statements across registered DBs through resolver `Prepare`, `Preparex`, and `PrepareNamed`.
- Pool controls, stats, ping, close, connection, transaction, lazy query, and hook methods.

## PostgreSQL JSONB Query Builder

The `jsonbq` package wraps `*squealx.DB` for tables that store documents in a JSONB column.

```go
db := jsonbq.MustOpen(
    "postgres://postgres:postgres@localhost/app?sslmode=disable",
    "data",
    "jsonb",
)
defer db.Close()

type AthleteData struct {
    Name   string         `json:"name"`
    Sport  string         `json:"sport"`
    Age    int            `json:"age"`
    Stats  map[string]any `json:"stats"`
    Active bool           `json:"active"`
}

var id int
err := db.Insert("athletes").
    Data(AthleteData{Name: "LeBron James", Sport: "Basketball", Age: 39, Active: true}).
    Returning("id").
    Get(&id)

var athletes []struct {
    ID   int    `db:"id"`
    Data string `db:"data"`
}

err = db.Query().
    Select("id", "data").
    From("athletes").
    Where(
        jsonbq.At("sport").Eq("Basketball"),
        jsonbq.At("age").Int().Gt(30),
        jsonbq.At("active").Bool().Eq(true),
    ).
    OrderByDesc("data->>'name'").
    Limit(10).
    Exec(&athletes)
```

JSONB features include:

- `At("path", "to", "field")` selectors with text, JSON, int, numeric, and boolean casts.
- `Field`, `FieldJSON`, `Path`, `PathJSON`, `Raw`, `Col`, `RawColumn`, `Value`, `ValueAt`, `Bool`, `BoolAt`, `Int`, `IntAt`, `Numeric`, and `NumericAt` expression helpers.
- Comparisons: `Eq`, `NotEq`, `Gt`, `Gte`, `Lt`, `Lte`, expression-to-expression comparisons, `Like`, `ILike`, `Regex`, `In`, `NotIn`, `IsNull`, and `IsNotNull`.
- JSONB operators: `Contains`, `ContainedBy`, `HasKey`, `HasAnyKey`, `HasAllKeys`, `JSONPath`, `Exists`, and `NotExists`.
- Expression helpers: `As`, `Cast`, `Asc`, `Desc`, `TextAt`, `JSONAt`, `PathText`, `PathJSON`, `Val`, `Coalesce`, `Count`, `CountAll`, `Sum`, and `CaseWhen`.
- Logical `And`, `Or`, and `Not` conditions.
- Structured joins, custom joins, distinct, grouping, having, order, limit, offset, and page helpers.
- Select execution helpers: `Build`, `Exec`, `Get`, `Query`, `QueryRow`, `Count`, `Exists`, `Paginate`, `PaginateResponse`, and typed paginated responses.
- Insert, batch insert, update, remove, and delete builders.
- Raw SQL template parsing with `:name` and `{{kind:name}}` placeholders.
- Rewrites for JSON helper functions, JSON dot notation, implicit numeric casts, and encrypted search predicates.
- Transaction-aware builders from `jsonbq.Tx`.

### JSONB Updates, Removes, Deletes

```go
_, err := db.Update("athletes").
    Set(jsonbq.Set("stats", "ppg").To(28.4)).
    Where(jsonbq.At("name").Eq("LeBron James")).
    Exec()

_, err = db.Remove("athletes").
    Fields(jsonbq.RemoveKey("temporary"), jsonbq.RemovePath("stats", "old_rank")).
    Where(jsonbq.At("active").Eq(true)).
    Exec()

_, err = db.Delete("athletes").
    Where(jsonbq.At("active").Eq(false)).
    Exec()
```

### JSONB Indexes

```go
err := db.DefaultJSONBIndexesFor("athletes",
    "sport",
    "active:bool",
    "age:int",
    "stats.ppg:numeric",
)

err = db.AddIndex("athletes",
    jsonbq.Index("idx_athletes_lower_name", jsonbq.Raw("lower(data->>'name')")).
        Using("btree").
        Partial("data ? 'name'"),
)
```

Index helpers include `Index`, `ExprIndex`, `Using`, `UniqueIndex`, `Partial`, `WithoutIfNotExists`, `AddIndex`, `AddIndexes`, `DefaultJSONBIndexes`, and `DefaultJSONBIndexesFor`.

### SQL Template Parsing

`jsonbq.ParseNormalSQL` accepts normal SQL with named placeholders and JSON conveniences, then returns PostgreSQL-ready SQL and args:

```go
sqlText, args, err := db.ParseNormalSQL(`
    SELECT *
    FROM athletes
    WHERE data.sport = :sport
      AND data.stats.ppg > :min_ppg
      AND {{ident:sort_col}} IS NOT NULL
`, map[string]any{
    "sport":    "Basketball",
    "min_ppg":  20,
    "sort_col": "created_at",
})
```

Template placeholder kinds:

- `:name`, `{{param:name}}`, and `{{arg:name}}` become bind parameters.
- `{{ident:name}}` quotes a SQL identifier.
- `{{literal:name}}`, `{{string:name}}`, and `{{key:name}}` quote a SQL string literal.
- `{{raw:name}}` injects raw SQL and should only be used with trusted input.

`RawExecTemplate`, `RawGetTemplate`, and `RawSelectTemplate` parse and execute templates in one call.

## Encrypted JSONB Mode

`jsonbq` can dual-write JSONB data into encrypted shadow columns and an HMAC column. It can also encrypt selected fields inside the JSON payload and create searchable blind indexes for selected paths.

```go
db.EnableEncryptedMode("encryption-key", "hmac-key").
    EnableEncryptedIntegrityAutoRepair().
    EncryptFields("email:search", "profile.ssn")

if err := db.MigrateEncryptedMode("athletes"); err != nil {
    return err
}

health, err := db.CheckEncryptedHealth("athletes")
_ = health
```

Encrypted mode can:

- Add and backfill encrypted shadow columns through `MigrateEncryptedMode`.
- Check and repair HMAC integrity with `CheckEncryptedHealth` and `RepairEncryptedData`.
- Use strict integrity mode to block writes on mismatch.
- Use auto-repair mode to repair before writes.
- Create encrypted field indexes for searchable fields.
- Decrypt selected paths during reads with `DecryptSelect` and `DecryptSelectTyped`.

This feature is PostgreSQL-oriented and uses `pgcrypto`.

## PostgreSQL Monitoring

```go
stats, err := monitor.GetPostgresStats(db)
if err != nil {
    return err
}

longRunning := stats["long_running_queries"]
_ = longRunning
```

Collected groups include long-running queries, lock status, tuple information, index usage, cache ratios, disk usage, relation sizes, database size, and table/index bloat.

## Datatypes

The `datatypes` package provides `sql.Scanner` and `driver.Valuer` helpers:

- `Any`
- `Array[T]`
- `JSONText`
- `NullJSONText`
- `GzippedText`
- `Binary[T]` and `NullBinary[T]`
- `Time` and `NullTime`
- `Map[K,V]`
- `Struct[T]` and `NullStruct[T]`
- `BitBool`
- `DetectType` for simple string type inference

These are useful for fields that need transparent serialization or custom scan behavior.

## Utility Helpers

Root-level helpers include:

- `Contains`, `StartsWith`, and `EndsWith` for LIKE patterns.
- `Sum` for simple aggregate expression generation.
- `IsNamedQuery` to detect named placeholders while ignoring casts, comments, and literals.
- `LimitQuery` and `WithReturning` for appending/replacing `LIMIT 1` and `RETURNING *`.
- `ReplacePlaceholders` to convert safe `@name` placeholders to `:name` while skipping strings and comments.
- `SafeQuery`, `SanitizeQuery`, `RemoveSQLComments`, and `CanError`.
- `ParseDBName` and `db.GetDBName`.
- `db.GetTableFields(table, dbName)` for PostgreSQL, MySQL, and SQLite column metadata.
- `LoadFile` and `LoadFileContext` for executing SQL files.

## SQL Safety Notes

Squealx is designed around bound parameters, named parameters, and driver-aware rebinding. Keep user values in arguments rather than interpolating strings into SQL.

`SanitizeQuery` is called internally by Squealx query helpers. It converts safe `@name` placeholders to `:name` and then calls `SafeQuery`. It renders `{{ ... }}` templates only when template rendering has been explicitly enabled with `squealx.EnableTemplateRendering`; by default `{{ ... }}` in a query is not rendered and argument values are never interpolated into SQL text.

`SafeQuery` is an optional regex-based tripwire. It is disabled by default because it can reject valid administrative SQL such as DDL. Enable it only when you want this extra heuristic check on top of bound parameters:

```go
squealx.EnableSafeQuery = true

if err := squealx.SafeQuery(
    "SELECT * FROM users WHERE email = :email",
    map[string]any{"email": "ada@example.test"},
); err != nil {
    return err
}

query, err := squealx.SanitizeQuery(
    "SELECT * FROM users WHERE email = @email AND active = :active",
    map[string]any{
        "email":  "ada@example.test",
        "active": true,
    },
)
if err != nil {
    return err
}
// query == "SELECT * FROM users WHERE email = :email AND active = :active"
```

Template rendering is an explicit opt-in for trusted application templates. Enabling it interpolates template values into SQL text, so the template itself must be application-controlled and user values must stay in bind args:

```go
squealx.EnableTemplateRendering = true

query, err := squealx.SanitizeQuery(
    "SELECT * FROM {{ .Table }} WHERE id = :id",
    map[string]any{"Table": "authors", "id": 1},
)
```

Treat `SafeQuery` as a helper, not a replacement for parameterized queries, repository allowlists, resource scoping, database permissions, and PostgreSQL RLS where appropriate.

Resource scoping is application-level access control. For high-security workloads, combine it with database-native controls such as PostgreSQL RLS, restricted service credentials, views, and stored procedures.


## High-Performance Streaming Cursor

For large result sets, use the pull-based `Cursor[T]`. It keeps O(1) row memory, prepares the reflection scan plan once, reuses row storage, and does not create goroutines or channels.

```go
cursor, err := squealx.QueryCursorConfig[User](ctx, db,
    squealx.CursorConfig{MaxRows: 100_000},
    "SELECT id, name FROM users WHERE id > ? ORDER BY id", lastID)
if err != nil {
    return err
}
defer cursor.Close()

for cursor.Next() {
    user := cursor.Value()
    if err := consume(user); err != nil {
        return err
    }
}
if err := cursor.Err(); err != nil {
    return err
}
```

Named and slice queries use `NamedQueryCursor[T]` and `InQueryCursor[T]`; their `*Config` variants accept the same `CursorConfig` row limit as positional cursors. Pointer and map cursor values are intentionally reused; call `cursor.Copy()` before retaining them. See `CURSOR.md` and `examples/cursor`.

Use `squealx.FindCursor(ctx, repo, conditions)` or `FindCursorConfig` to apply built-in repository filters and context query parameters while streaming rows instead of allocating a full `[]T`. The configured helper supports `CursorConfig{MaxRows: ...}`. For repositories with relation preloads, use `FindPreloadedCursor`, `FindPreloadedCursorConfig`, or `FindPreloadedCursorWithConfig`; the last lets you tune parent `BatchSize` (default 500). The pool must allow at least two open connections while preloading; a single-connection pool returns `ErrPreloadedCursorPool` to avoid blocking on related queries. Custom `Repository` implementations remain compatible; helpers return `ErrRepositoryCursorUnsupported` if they do not provide the corresponding cursor capability.

Map-based repository preloads bypass JSON round trips and retain driver-native
column values. On an Apple M2 Pro, `BenchmarkRepositoryPreloadRead1000/Find`
measured a median 2.56 ms, 1.43 MB, and 21,659 allocations for 1,000 parents
over three 300 ms runs; use the benchmark to compare changes on your own data
and driver.

For allowlisted raw SQL, `squealx.RawCursor(ctx, repo, queryKey, args...)` and `RawCursorConfig` provide the same streaming behavior while retaining the repository raw-query allowlist.

## Resilience and Pool Health

Retries are explicit so a non-idempotent write is never silently replayed:

```go
policy := squealx.DefaultRetryPolicy()
err := db.GetRetryContext(ctx, policy, &user,
    "SELECT id,name FROM users WHERE id=?", id)

breaker := squealx.NewCircuitBreaker(squealx.CircuitBreakerConfig{
    FailureThreshold: 5,
    OpenTimeout:      30 * time.Second,
})
err = breaker.Do(ctx, func(ctx context.Context) error {
    return db.GetContext(ctx, &user, "SELECT id,name FROM users WHERE id=?", id)
})
```

Pool configuration can be applied to an existing handle or set during open.
`OpenWithPoolConfig` validates settings before opening and applies limits before
returning the handle. `ConnectWithPoolConfig` also verifies startup with a
context-aware ping. For a pre-existing `*sql.DB`, use
`ConnectExistWithPoolConfig` to apply limits before its ping:

Pool settings are applied exactly, so `MaxIdleConns: 0` disables idle
connection reuse. `DefaultPoolConfig()` starts from `database/sql` defaults
(unlimited open connections and two idle connections) when overriding only a
subset of settings.

```go
pool := squealx.DefaultPoolConfig()
pool.MaxOpenConns = 50
pool.MaxIdleConns = 25
pool.ConnMaxLifetime = time.Hour
pool.ConnMaxIdleTime = 10 * time.Minute
db, err := squealx.ConnectWithPoolConfig(ctx, "postgres", dsn, "primary", pool)
if err != nil {
    return err
}
defer db.Close()

health := db.HealthContext(ctx)
```

`PoolHealth` includes the post-ping `DBStats` snapshot, whether a finite pool is
currently saturated, and its in-use utilization ratio. The ratio is zero for an
unlimited pool. For monitoring that should never wait for an available
connection, `db.PoolSnapshot()` returns the same pressure metrics without
pinging the database or consuming a pool slot.

`hooks.NewMetrics` provides dependency-free counters, while `hooks.NewLogger` redacts sensitive named arguments by default.

`connection.FromConfig` applies configured pool limits when any pool field is
set. For SQLite, `connection.FromConfig` and `connection-lite.FromConfig` use
the SQLite defaults when pool fields are omitted: four open/two idle for
file-backed or shared-memory databases, and one open/idle connection for
private memory databases. In `squealx.Config`, `max_lifetime` and
`max_idle_time` are integer seconds; zero values leave `database/sql` defaults
unchanged for other drivers when every pool field is zero.

Applications that want to register only the database drivers they use can import
the optional `github.com/oarkflow/squealx/connection-lite` module. It provides
the same `FromConfig` helpers without blank-importing database drivers; register
the selected driver in the application, for example:

```go
import (
    connection "github.com/oarkflow/squealx/connection-lite"
    _ "github.com/oarkflow/squealx/drivers/sqlite"
)
```

## Examples

The `examples/` directory includes small programs for:

- A SQLite README tour covering the common examples in this document: `go run examples/readme_tour/main.go`.
- A complete SQLite repository example with CRUD, hooks, allowlisted query parameters, preloads, raw SQL, pagination, soft delete, and trusted expressions: `go run examples/repository_complete/main.go`.
- Basic PostgreSQL querying.
- SQLite with resource scoping.
- Generic repositories and relation preloading.
- SQL file loading.
- Pagination.
- Named `IN :ids` and `IN (:ids)` placeholders.
- `ExecWithReturn` write-and-return workflows.
- PostgreSQL JSONB querying, indexing, and encrypted mode.
- Query hooks, redacted logging, and metrics.
- Typed streaming cursor usage.
- Database resolver workflows.
- Monitoring queries.

The README tour and named `IN` examples use in-memory SQLite and run without a local database server. Most PostgreSQL, MySQL, and SQL Server examples expect local databases and DSNs to be adjusted before running. See [examples/README.md](examples/README.md); `./examples/test.sh` builds every example and runs the self-contained ones.

## Testing

Run the core test suite with:

```bash
GOWORK=off go test ./...
```

This repository contains 12 Go modules. The nine published modules (core,
`drivers/*`, `jsonbq`, `connection`, `connection-lite`) pin each other at
v0.1.0 with no `replace` directives; for local development `go.work` builds
them against this checkout (note `GOFLAGS=-mod=mod` is incompatible with
workspace mode — use `GOWORK=off` for consumer-style builds). `examples/`,
`integration/`, and `benchmarks/` are unpublished and use replace
directives to this tree. CI builds/vets/tests every module and runs the
service-backed integration tests separately; releases are tagged in
lockstep by `scripts/release.sh`. Some examples are standalone programs
and may require PostgreSQL, MySQL, or SQL Server instances depending on
the file.

## Project Layout

```text
.
├── sqlx.go, sqlx_context.go     # core DB/Tx/Stmt/Rows wrappers and context APIs
├── named.go, bind.go            # named binding, bind rebinding, IN expansion
├── repository.go                # generic repository implementation
├── paging.go                    # pagination helpers
├── file_loader.go               # SQL file loader registry, parsing, reload, and watch
├── file_loader_exec.go          # SQL file loader execution wrappers
├── hook.go                      # panic-safe atomic query hook pipeline
├── cursor.go                    # typed O(1)-memory streaming cursor
├── resilience.go                # retry, circuit breaker, pool config/health
├── hooks/                       # resource scoping, logging, and metrics hooks
├── dbresolver/                  # read/write and master/replica routing
├── jsonbq/                      # independent PostgreSQL JSONB module
├── datatypes/                   # scanner/valuer datatypes
├── drivers/                     # independent Go modules, one per SQL driver
├── monitor/                     # PostgreSQL monitoring queries
├── connection/                  # optional all-driver Config helper module
├── connection-lite/             # Config helper module without driver imports
├── integration/                 # service-backed integration tests (unpublished)
├── benchmarks/                  # comparison benchmarks (unpublished)
├── scripts/release.sh           # lockstep release tagging
├── go.work                      # local-dev workspace for published modules
└── examples/                    # usage examples (unpublished module)
```

## License

MIT — see [LICENSE](LICENSE). Portions are derived from sqlx/reflectx by
jmoiron and from xstrings (Copyright 2015 Huan Du), both MIT-licensed; see
the attribution section in LICENSE. Security reporting and safe-use
requirements are in [SECURITY.md](SECURITY.md); release history and
breaking changes are in [CHANGELOG.md](CHANGELOG.md).
