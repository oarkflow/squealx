package squealx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

// fetchBenchN is the result size for the fetch/stream comparison benchmarks.
const fetchBenchN = 10000

type fetchBenchRow struct {
	ID      int64     `db:"id"`
	Name    string    `db:"name"`
	Email   string    `db:"email"`
	Score   float64   `db:"score"`
	Active  bool      `db:"active"`
	Created time.Time `db:"created"`
}

var fetchBenchCols = []string{"id", "name", "email", "score", "active", "created"}

// fetchBenchData holds prebuilt driver values so the fake driver adds no
// per-row formatting cost and the benchmark measures squealx and database/sql.
var fetchBenchData = func() [][]driver.Value {
	out := make([][]driver.Value, fetchBenchN)
	ts := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := range out {
		out[i] = []driver.Value{int64(i + 1), fmt.Sprintf("user-%d", i+1), fmt.Sprintf("user-%d@example.com", i+1), float64(i) * 1.5, i%2 == 0, ts}
	}
	return out
}()

type fetchDrv struct{}
type fetchConn struct{}
type fetchStmt struct{}
type fetchRows struct{ i int }

func (fetchDrv) Open(string) (driver.Conn, error)            { return fetchConn{}, nil }
func (fetchConn) Prepare(string) (driver.Stmt, error)        { return fetchStmt{}, nil }
func (fetchConn) Close() error                               { return nil }
func (fetchConn) Begin() (driver.Tx, error)                  { return nil, io.ErrUnexpectedEOF }
func (fetchStmt) Close() error                               { return nil }
func (fetchStmt) NumInput() int                              { return -1 }
func (fetchStmt) Exec([]driver.Value) (driver.Result, error) { return driver.RowsAffected(0), nil }
func (fetchStmt) Query([]driver.Value) (driver.Rows, error)  { return &fetchRows{}, nil }
func (*fetchRows) Columns() []string                         { return fetchBenchCols }
func (*fetchRows) Close() error                              { return nil }
func (r *fetchRows) Next(dest []driver.Value) error {
	if r.i >= len(fetchBenchData) {
		return io.EOF
	}
	copy(dest, fetchBenchData[r.i])
	r.i++
	return nil
}

var fetchSeq atomic.Uint64

func newFetchDB(b testing.TB) *DB {
	b.Helper()
	name := fmt.Sprintf("squealx-fetch-bench-%d", fetchSeq.Add(1))
	sql.Register(name, fetchDrv{})
	db, err := Open(name, "", "fetch-bench")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db
}

const fetchQ = "SELECT id, name, email, score, active, created FROM users"

// reportRows makes ns/op comparable as cost per row.
func reportRows(b *testing.B) {
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/fetchBenchN, "ns/row")
}

func BenchmarkFetchRawDatabaseSQL(b *testing.B) {
	db := newFetchDB(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := db.DB().Query(fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		out := make([]fetchBenchRow, 0, 64)
		for rows.Next() {
			var r fetchBenchRow
			if err := rows.Scan(&r.ID, &r.Name, &r.Email, &r.Score, &r.Active, &r.Created); err != nil {
				b.Fatal(err)
			}
			out = append(out, r)
		}
		rows.Close()
	}
	reportRows(b)
}

func BenchmarkFetchSelect(b *testing.B) {
	db := newFetchDB(b)
	b.ReportAllocs()
	for b.Loop() {
		var out []fetchBenchRow
		if err := db.Select(&out, fetchQ); err != nil {
			b.Fatal(err)
		}
	}
	reportRows(b)
}

func BenchmarkFetchQueryxStructScan(b *testing.B) {
	db := newFetchDB(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := db.Queryx(fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		var r fetchBenchRow
		for rows.Next() {
			if err := rows.StructScan(&r); err != nil {
				b.Fatal(err)
			}
		}
		rows.Close()
	}
	reportRows(b)
}

func BenchmarkFetchCursorStruct(b *testing.B) {
	db := newFetchDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		c, err := QueryCursor[fetchBenchRow](ctx, db, fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		for c.Next() {
			_ = c.ValueRef()
		}
		if err := c.Err(); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
	reportRows(b)
}

func BenchmarkFetchCursorMap(b *testing.B) {
	db := newFetchDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		c, err := QueryCursor[map[string]any](ctx, db, fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		for c.Next() {
			_ = c.Value()
		}
		c.Close()
	}
	reportRows(b)
}

func BenchmarkStreamWriteJSONLines(b *testing.B) {
	db := newFetchDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := db.Queryx(fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := WriteJSONLines(ctx, io.Discard, rows); err != nil {
			b.Fatal(err)
		}
	}
	reportRows(b)
}

func BenchmarkStreamWriteCSV(b *testing.B) {
	db := newFetchDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := db.Queryx(fetchQ)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := WriteCSV(ctx, io.Discard, rows, true); err != nil {
			b.Fatal(err)
		}
	}
	reportRows(b)
}
