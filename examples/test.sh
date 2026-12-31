#!/usr/bin/env bash
# Build every example against this checkout and run the self-contained ones
# (in-memory SQLite/cqlite; no database server). Examples that need a local
# PostgreSQL/MySQL server are build-checked only. See examples/README.md.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export GOWORK=off

echo "== go vet (subpackages)"
go vet ./cursor/... ./cqlite/... ./jsonbq_report_minimal/... ./processgate/... ./readme_tour/... ./repository_complete/...

echo "== build subpackage examples"
go build -o /dev/null ./cursor/... ./cqlite/... ./jsonbq_report_minimal/... ./processgate/... ./readme_tour/... ./repository_complete/...

echo "== build top-level example programs (one main per file)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
for file in *.go; do
  echo "building ${file}"
  go build -o "$tmp/${file%.go}" "./${file}"
done

echo "== run self-contained examples"
go run ./readme_tour >/dev/null && echo "readme_tour OK"
go run ./repository_complete >/dev/null && echo "repository_complete OK"
go run ./cursor >/dev/null && echo "cursor OK"
go run named_in.go >/dev/null && echo "named_in OK"

echo "All example builds passed."
