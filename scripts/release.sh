#!/usr/bin/env bash
# Lockstep release for Squealx's nine published modules.
#
# Why lockstep: submodules (drivers/*, jsonbq, connection, connection-lite)
# require github.com/oarkflow/squealx at the same version, and connection
# also requires the driver modules at that version. Published go.mod files
# carry NO replace directives (a replace to ../.. would break consumers),
# so a submodule cannot be tidied or verified as a consumer until the core
# tag it requires exists on the proxy. Tagging order is therefore:
#
#   1. core            tag vX.Y.Z
#   2. drivers/*, jsonbq, connection-lite
#                      go mod tidy (fills go.sum for core vX.Y.Z), commit,
#                      tag <dir>/vX.Y.Z
#   3. connection      go mod tidy (needs driver tags from step 2), commit,
#                      tag connection/vX.Y.Z
#
# examples/, integration/ and benchmarks/ are not published and never tagged.
#
# Usage:
#   scripts/release.sh v0.1.0            # dry run: print every step
#   scripts/release.sh v0.1.0 --execute  # run tidy/commit/tag steps
#
# Pushing tags is always left to the maintainer; this script never pushes.
# Requires: git, network access to the Go proxy (GOPROXY), and a clean tree
# for --execute. Local verification before tagging uses go.work (workspace
# mode) or CI's replace injection; note GOFLAGS=-mod=mod is incompatible
# with workspace mode, and replace paths must be absolute (a relative ../..
# replace triggers "ambiguous import" for nested modules).
set -euo pipefail

VERSION="${1:-}"
MODE="${2:-dry-run}"
if [[ ! "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "usage: $0 vX.Y.Z [--execute]" >&2
  exit 2
fi
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DRIVERS=(drivers/postgres drivers/mysql drivers/sqlite drivers/mssql drivers/cqlite)
STEP2=("${DRIVERS[@]}" jsonbq connection-lite)
STEP3=(connection)

run() {
  echo "+ $*"
  if [[ "$MODE" == "--execute" ]]; then
    "$@"
  fi
}

# Preflight: pins must already require $VERSION everywhere.
echo "== Preflight: every published go.mod requires squealx $VERSION, no replaces"
fail=0
for dir in . "${STEP2[@]}" "${STEP3[@]}"; do
  if grep -q '^replace' "$dir/go.mod"; then
    echo "FAIL $dir/go.mod contains a replace directive (published modules must not)" >&2
    fail=1
  fi
done
for dir in "${STEP2[@]}" "${STEP3[@]}"; do
  if ! grep -q "github.com/oarkflow/squealx $VERSION" "$dir/go.mod"; then
    echo "FAIL $dir/go.mod does not require github.com/oarkflow/squealx $VERSION" >&2
    fail=1
  fi
done
for drv in mssql mysql postgres sqlite; do
  if ! grep -q "github.com/oarkflow/squealx/drivers/$drv $VERSION" connection/go.mod; then
    echo "FAIL connection/go.mod does not require drivers/$drv $VERSION" >&2
    fail=1
  fi
done
[[ "$fail" == 0 ]] || exit 1
echo "OK"

if [[ "$MODE" == "--execute" ]]; then
  if [[ -n "$(git status --porcelain)" ]]; then
    echo "FAIL working tree is not clean" >&2
    exit 1
  fi
fi

echo "== Step 1: verify + tag core $VERSION"
run env GOWORK=off go build ./...
run env GOWORK=off go vet ./...
run env GOWORK=off go test ./... -count=1
run git tag -a "$VERSION" -m "squealx $VERSION"
echo "   maintainer: git push origin $VERSION   # must be fetchable before step 2 tidy"

echo "== Step 2: tidy + tag drivers, jsonbq, connection-lite ($VERSION)"
for dir in "${STEP2[@]}"; do
  run bash -c "cd '$dir' && GOWORK=off go mod tidy && GOWORK=off go build ./... && GOWORK=off go vet ./..."
done
run git add -- "${STEP2[@]/%//go.mod}" "${STEP2[@]/%//go.sum}"
run git commit -m "release: tidy submodules for $VERSION" --allow-empty
for dir in "${STEP2[@]}"; do
  run git tag -a "$dir/$VERSION" -m "squealx $dir $VERSION"
done
printf "   maintainer: git push origin"; for dir in "${STEP2[@]}"; do printf " %s/%s" "$dir" "$VERSION"; done; echo

echo "== Step 3: tidy + tag connection ($VERSION)"
run bash -c "cd connection && GOWORK=off go mod tidy && GOWORK=off go build ./... && GOWORK=off go vet ./..."
run git add -- connection/go.mod connection/go.sum
run git commit -m "release: tidy connection for $VERSION" --allow-empty
run git tag -a "connection/$VERSION" -m "squealx connection $VERSION"
echo "   maintainer: git push origin connection/$VERSION"

echo "== Step 4: consumer verification (after tags are pushed)"
cat <<EOF
   In a scratch module outside this repository:
     go mod init example.com/verify
     go get github.com/oarkflow/squealx@$VERSION \\
            github.com/oarkflow/squealx/drivers/sqlite@$VERSION \\
            github.com/oarkflow/squealx/jsonbq@$VERSION \\
            github.com/oarkflow/squealx/connection@$VERSION \\
            github.com/oarkflow/squealx/connection-lite@$VERSION
     go build ./...
   Also re-run: go work sync   (in this repo, now that $VERSION exists)
EOF
if [[ "$MODE" != "--execute" ]]; then
  echo "Dry run only. Re-run with --execute to tidy/commit/tag (never pushes)."
fi
