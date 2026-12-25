#!/usr/bin/env bash
# Run payday's page-side file suite (`internal/apptest/ts/src/files.test.ts`),
# with the `AssetClient` of the pinned checkout's page package, against
# payday's own test server and against this repository's (tests/fleet/sdk.rs).
#
# The suite and its generated descriptors are read from the pinned payday
# checkout, PAYDIRT_GO_CHECKOUT (or PAYDIRT_ASSETS_CHECKOUT, a checkout of
# another commit with the same file contract), for both servers.
# PAYDIRT_GO_ASSETS_REFERENCE, when set, is payday's test server already built
# from it. PAYDIRT_SDK_DSN, when set, is a PostgreSQL database each server is
# started on in turn (emptied before each).
#
# PAYDIRT_SDK_S3 (as scripts/versitygw.sh start prints it), with PAYDIRT_S3_DIR,
# the directory it was started in, runs the suite and tests/fleet/files-s3.test.ts
# against this repository's server keeping its files in that bucket, and
# web/s3-browser.mjs: a page on another origin in headless Chromium.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
ref=${PAYDIRT_ASSETS_CHECKOUT:-${PAYDIRT_GO_CHECKOUT:?set PAYDIRT_GO_CHECKOUT to the pinned Payday clone}}
app=${CELL_PROJECT:?set CELL_PROJECT to the generated Fleet application}
suite="$ref/internal/apptest/ts"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
if [[ "${PAYDIRT_SDK_DEPS_READY:-0}" != 1 ]]; then
  npm ci --prefix "$repo/web" --no-audit --no-fund
  npm ci --prefix "$ref/ts" --no-audit --no-fund
  npm run build --prefix "$ref/ts"
  npm ci --prefix "$suite" --no-audit --no-fund
fi
go_server=${PAYDIRT_GO_ASSETS_REFERENCE:-}
# payday's test server is built on SQLite in memory: on PostgreSQL it is built here.
if [[ -n "${PAYDIRT_SDK_DSN:-}" ]]; then go_server=; fi
if [[ -z "$go_server" ]]; then
  go_server="$work/testsrv"
  pkg=./internal/apptest/testsrv
  if [[ -n "${PAYDIRT_SDK_DSN:-}" ]]; then
    # payday's test server is on SQLite in memory; this copy of it is on the
    # database named, and nothing else of it changes.
    pkg=./internal/apptest/testsrv-pg
    trap 'rm -rf "$work" "$ref/internal/apptest/testsrv-pg"' EXIT
    mkdir -p "$ref/$pkg"
    python3 - "$ref/internal/apptest/testsrv/main.go" "$ref/$pkg/main.go" <<'PY'
import sys
s = open(sys.argv[1]).read()
old = 'Driver: "sqlite3",\n\t\t\tDsn:    "file:/ts.db?vfs=memdb&" + url.Values{"_pragma": {"foreign_keys(1)"}}.Encode(),'
assert old in s, "payday's test server opens its database another way"
s = s.replace(old, 'Driver: "pgx",\n\t\t\tDsn:    os.Getenv("PAYDIRT_SDK_DSN"),')
s = s.replace('import (', 'import (\n\t_ "github.com/lesomnus/payday/config/dbpgx"', 1)
s += "\n// The SQLite address it no longer builds.\nvar _ = url.Values{}\n"
open(sys.argv[2], "w").write(s)
PY
  fi
  (cd "$ref" && go build -o "$go_server" "$pkg")
fi
if [[ -z "${PAYDIRT_SDK_SERVER:-}" ]]; then
  mkdir -p "$app/src/bin"
  cp "$repo/tests/fleet/sdk.rs" "$app/src/bin/sdk.rs"
  if ! grep -q '^axum=' "$app/Cargo.toml"; then sed -i '/^\[target.*not(target_arch.*dependencies\]/a axum="0.8"\ntempfile="3"' "$app/Cargo.toml"; fi
  # From the app's directory, so that a Cargo configuration of its own applies.
  (cd "$app" && cargo build --bin sdk --quiet)
  target=$(cd "$app" && cargo metadata --no-deps --format-version 1 | python3 -c 'import sys,json;print(json.load(sys.stdin)["target_directory"])')
  PAYDIRT_SDK_SERVER="$target/debug/sdk"
fi
mkdir -p "$work/src"
cp "$suite"/src/{files.test.ts,testsrv.ts} "$work/src/"
cp "$repo/tests/fleet/files-s3.test.ts" "$work/src/"
cp -a "$suite/gen" "$work/gen"
ln -s "$suite/node_modules" "$work/node_modules"
echo 'export default {}' > "$work/vitest.config.ts"
empty() {
  [[ -z "${PAYDIRT_SDK_DSN:-}" ]] && return
  PGOPTIONS='-c client_min_messages=warning' psql -q "$PAYDIRT_SDK_DSN" -c 'DROP SCHEMA public CASCADE; CREATE SCHEMA public;'
}
held='^(?!.*for another tenant, which the server takes no file for)'
for binary in "$go_server" "$PAYDIRT_SDK_SERVER"; do
  empty
  echo "files.test.ts against $binary"
  # Paydirt takes a file for any tenant the path names (paydirt#204).
  cases=()
  [[ "$binary" == "$go_server" ]] || cases=(-t "$held")
  (cd "$work" && PAYDIRT_SDK_S3= PDTEST_TESTSRV="$binary" "$suite/node_modules/.bin/vitest" run src/files.test.ts "${cases[@]}")
done
if [[ -n "${PAYDIRT_SDK_S3:-}" ]]; then
  echo "files.test.ts and files-s3.test.ts against $PAYDIRT_SDK_SERVER, its files in $PAYDIRT_SDK_S3"
  (cd "$work" && PDTEST_TESTSRV="$PAYDIRT_SDK_SERVER" "$suite/node_modules/.bin/vitest" run src/files.test.ts src/files-s3.test.ts -t "$held")
  (cd "$repo/web" && PAYDIRT_SDK_SERVER="$PAYDIRT_SDK_SERVER" node s3-browser.mjs)
fi
