module github.com/oarkflow/squealx/integration

go 1.26.0

require (
	github.com/go-sql-driver/mysql v1.10.1
	github.com/oarkflow/squealx v0.1.0
	github.com/oarkflow/squealx/drivers/mssql v0.1.0
	github.com/oarkflow/squealx/drivers/mysql v0.1.0
	github.com/oarkflow/squealx/drivers/postgres v0.1.0
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/golang-sql/civil v0.0.0-20220223132316-b832511892a9 // indirect
	github.com/golang-sql/sqlexp v0.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/pgx/v5 v5.11.0 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/microsoft/go-mssqldb v1.11.2 // indirect
	github.com/oarkflow/date v0.0.5 // indirect
	github.com/oarkflow/jet v0.0.4 // indirect
	github.com/oarkflow/zlog v0.0.3 // indirect
	github.com/shopspring/decimal v1.4.0 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/text v0.43.0 // indirect
)

// Integration tests are not a published module: always build against the
// in-repository tree so they exercise local changes before release.
replace github.com/oarkflow/squealx => ..

replace github.com/oarkflow/squealx/drivers/mssql => ../drivers/mssql

replace github.com/oarkflow/squealx/drivers/mysql => ../drivers/mysql

replace github.com/oarkflow/squealx/drivers/postgres => ../drivers/postgres
