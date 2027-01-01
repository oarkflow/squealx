// Package exampledb lets examples target a disposable database without editing source.
package exampledb

import "os"

func Postgres(fallback string) string {
	if dsn := os.Getenv("PG_DSN"); dsn != "" {
		return dsn
	}
	return fallback
}
func MySQL(fallback string) string {
	if dsn := os.Getenv("MYSQL_DSN"); dsn != "" {
		return dsn
	}
	return fallback
}
