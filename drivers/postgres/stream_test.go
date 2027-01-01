package postgres

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/oarkflow/squealx"
)

func TestStreamingLive(t *testing.T) {
	dsn := os.Getenv("SQUEALX_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set SQUEALX_POSTGRES_TEST_DSN for live PostgreSQL streaming tests")
	}
	db, err := Open(dsn, "stream-test")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, fetch := range []int{0, 1, 32, 100} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c, err := squealx.QueryCursorConfig[int](ctx, db, squealx.CursorConfig{FetchSize: fetch}, "SELECT generate_series(1, 101) AS id")
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		count := 0
		for c.Next() {
			count++
			if c.Value() != count {
				t.Fatalf("row %d = %d", count, c.Value())
			}
		}
		cancel()
		if c.Err() != nil || count != 101 {
			t.Fatalf("fetch=%d count=%d err=%v", fetch, count, c.Err())
		}
		if db.Stats().InUse != 0 {
			t.Fatal("EOF retained a connection")
		}
	}
	t.Run("early-break", func(t *testing.T) {
		c, err := squealx.NamedQueryCursorConfig[int](context.Background(), db, squealx.CursorConfig{FetchSize: 10}, "SELECT generate_series(1, :n) AS id", map[string]any{"n": 100})
		if err != nil {
			t.Fatal(err)
		}
		for _, err := range c.All() {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		if db.Stats().InUse != 0 {
			t.Fatal("early break retained a connection")
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := squealx.QueryCursorConfig[int](ctx, db, squealx.CursorConfig{FetchSize: 1}, "SELECT 1 AS id FROM pg_sleep(5)")
		if err == nil || ctx.Err() == nil {
			t.Fatalf("expected canceled fetch, got %v", err)
		}
		probe, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if err := db.PingContext(probe); err != nil {
			t.Fatalf("pool unusable after cancellation: %v", err)
		}
	})
	t.Run("after-hook-error", func(t *testing.T) {
		rejected := errors.New("after hook rejected stream")
		db.UseAfter(func(ctx context.Context, query string, args ...any) (context.Context, string, []any, error) {
			return ctx, query, args, rejected
		})
		c, err := squealx.QueryCursorConfig[int](context.Background(), db, squealx.CursorConfig{FetchSize: 10}, "SELECT 1 AS id")
		if c != nil {
			c.Close()
		}
		if !errors.Is(err, rejected) {
			t.Fatalf("error = %v", err)
		}
		if db.Stats().InUse != 0 {
			t.Fatal("rejected stream retained a connection")
		}
	})
}
