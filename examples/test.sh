#!/usr/bin/env bash
# Build all examples and execute self-contained demos in temporary directories.
# Pass --database-examples with disposable PG_DSN and MYSQL_DSN to execute all.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export GOWORK=off
go vet ./cursor/... ./cqlite/... ./jsonbq_report_minimal/... ./processgate/... ./readme_tour/... ./repository_complete/... ./internal/...
exec python3 ./run_examples.py "$@"
