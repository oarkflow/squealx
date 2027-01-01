package mysql

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestExecWithReturnGeneratedIDLive(t *testing.T) {
	dsn := os.Getenv("SQUEALX_MYSQL_TEST_DSN")
	if dsn == "" {
		t.Skip("set SQUEALX_MYSQL_TEST_DSN for live write-return tests")
	}
	db, err := Open(dsn, "write-return-test")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	table := fmt.Sprintf("squealx_return_%d", time.Now().UnixNano())
	if _, err := db.Exec("CREATE TABLE " + table + " (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(100))"); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE " + table)
	type row struct {
		ID   int64  `db:"id"`
		Name string `db:"name"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := row{Name: "first"}
	insert := "INSERT INTO " + table + " (name) VALUES (:name)"
	if err := db.ExecWithReturnContext(ctx, insert, &r); err != nil {
		t.Fatal(err)
	}
	first := r.ID
	if first <= 0 {
		t.Fatalf("generated ID = %d", first)
	}
	r.Name = "second"
	if err := db.ExecWithReturnContext(ctx, insert, &r); err != nil {
		t.Fatal(err)
	}
	if r.ID <= first || r.Name != "second" {
		t.Fatalf("stale returned row: %+v", r)
	}
	// Non-generated primary keys still use the supplied value.
	r.ID, r.Name = 1234, "explicit"
	if err := db.ExecWithReturnContext(ctx, "INSERT INTO "+table+" (id,name) VALUES (:id,:name)", &r); err != nil {
		t.Fatal(err)
	}
	if r.ID != 1234 || r.Name != "explicit" {
		t.Fatalf("explicit row: %+v", r)
	}
}
