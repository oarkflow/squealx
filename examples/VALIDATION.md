# Example and streaming validation — 2027-01-01

All 29 standalone examples were built and executed against this checkout.
Database examples used disposable PostgreSQL and MySQL containers; existing
application databases were not modified. Each program ran with isolated local
files and a 60-second execution timeout.

## Results

- 19 examples completed successfully, including all 12 self-contained demos,
  all six CQLite demos, MySQL resource scoping on MySQL 8.4, write-return on
  PostgreSQL/MySQL/SQLite, both JSONBQ demos, and the three monitor demos.
- 10 legacy application examples could not complete without their original
  schemas/data: `analyzer.go`, `create-index.go`, `db_resolver.go`, `file.go`,
  `hook.go`, `main.go`, `page.go`, `query.go`, `repository.go`, and `processgate`.
  Missing relations include `encounter_details`, `charge_master`, `pipelines`,
  `event_em_pro`, `authors`, and `forms`. `main.go` expects the application's
  user columns; the write-return demo's unrelated `users` table is incompatible.
  These failures are not evidence that the corresponding query paths are correct.
- MySQL 5.7 cannot execute the CTE example; it passed on MySQL 8.4.
- Race tests and vet passed across all nine workspace modules. Live PostgreSQL
  tests cover fetch sizes 0/1/32/100, EOF, early break, cancellation, and rejected
  after-hooks. Live MySQL tests cover generated, stale destination, and explicit
  IDs. No live SQL Server validation was performed locally.

## Corrections

- Positional PostgreSQL fetch cursors now run query hooks, including rejection
  and rewriting. Cleanup preserves batch-close/rollback errors and uses rollback
  to close the server cursor without a redundant CLOSE round trip.
- Map cursors support named string key types and cache reflection keys once.
  The JSON-lines map writer caches encoded column names once per stream.
- JSON escaping and keyset size estimation match the active encoding/json
  implementation's replacement of invalid UTF-8.
- MySQL write-return uses the generated ID instead of a zero/stale destination ID.
- Examples now handle generated repository IDs, explicit template opt-in,
  JSONBQ expression builders and strict result mappings, DSN overrides, and
  terminal EOF correctly. Several examples now exit unsuccessfully when queries
  fail instead of printing errors and appearing successful.
- The example runner now runs all self-contained programs, isolates their files,
  applies timeouts, collects logs, and fails if any build/execution fails.
  CI runs these examples, targets the actual integration package, and includes
  live streaming/write-return regression tests.

## Streaming measurement

Apple M2 Pro, Go 1.27.5, SQLite, three runs per benchmark, 1,000 rows per operation.

| Map cursor → JSON lines | Before | After |
| --- | ---: | ---: |
| Allocations/op | 6,771 | 4,777 |
| Bytes/op (approximate) | 161,083 | 129,256 |
| Median ns/op | 939,766 | 790,779 |

This is about 29% fewer allocations and 20% fewer allocated bytes. Timing was
measured on a development machine with other activity and is directional, not
a production throughput or p99 latency guarantee. Struct cursor allocations
remained unchanged at 2,763 per 1,000 rows. These totals include driver work.

Use `bash examples/test.sh` for the self-contained run. See README.md for the
full database run, log retention, and targeted reruns. Long-running production
load, failover, and original application-schema validation remain outstanding.
