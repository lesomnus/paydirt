#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CELL_PROJECT="$work/fleet" CELL_SQLITE_PATH="$work/app.sqlite3"
"${PAYDIRT_BIN:-$repo/target/debug/paydirt}" new fleet "$CELL_PROJECT"
# Add the upstream declaration without changing the generated application’s Rust code.
python3 - "$repo/web/upstream/internal/apptest/proto/app/robot.proto" "$CELL_PROJECT/proto/app/cell.proto" <<'PY'
from pathlib import Path
import sys
source=Path(sys.argv[1]).read_text()
cell=source.split("message Cell {",1)[1].split("\n}",1)[0]
Path(sys.argv[2]).write_text('edition = "2023";\npackage app;\nimport "orm.proto";\nimport "payday.proto";\nimport "app/payday/tenant.proto";\nimport "google/protobuf/timestamp.proto";\noption features.field_presence = IMPLICIT;\noption go_package = "example.org/app";\nmessage Cell {'+cell+'\n}\n')
PY
"${PAYDIRT_BIN:-$repo/target/debug/paydirt}" gen "$CELL_PROJECT"
cd "$CELL_PROJECT"
python3 -c 'import json,pathlib;p=pathlib.Path("app.json");c=json.loads(p.read_text());c["allow_general_writes"]=True;p.write_text(json.dumps(c))'
cargo build --quiet
target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json,sys;print(json.load(sys.stdin)["target_directory"])')
export GENERATED_APP="$target/debug/fleet"
CELL_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
export CELL_PORT
cd "$repo/web"
node generated-cell.mjs

# Install the application-owned overlay and its single Rust handler into this same starter.
python3 "$repo/scripts/install-fleet-core.py" "$CELL_PROJECT"
cp "$CELL_PROJECT/src/robot.rs" "$work/original.rs"
"$repo/target/debug/paydirt" gen "$CELL_PROJECT"
"$repo/target/debug/paydirt" gen --check "$CELL_PROJECT"
cmp "$work/original.rs" "$CELL_PROJECT/src/robot.rs"
cargo build --quiet --features resource-cel --manifest-path "$CELL_PROJECT/Cargo.toml"
export PAYDIRT_TEST_MOVE=1 CELL_SQLITE_PATH="$work/fleet.sqlite3"
node generated-cell.mjs
cargo test --quiet --manifest-path "$CELL_PROJECT/Cargo.toml" --bin fleet operator
cargo test --quiet --manifest-path "$CELL_PROJECT/Cargo.toml" --lib catalog_sentences
cargo test --quiet --manifest-path "$CELL_PROJECT/Cargo.toml" --features client,resource-cel --test pages --test search --test assets --test nested --test contract --test failures --test delegation --test relation --test range --test coverage --test closed --test spicedb --test operator_output --test trail --test streams --test process --test sign_in --test panics
cargo test --quiet --manifest-path "$CELL_PROJECT/Cargo.toml" --features client,resource-cel --test nobody
# payday's OpenSearch cases, against the cluster payday's own wrapper starts (nori, the security
# plugin, an account narrowed to its prefix); PDTEST_OPENSEARCH already set names one instead.
if [[ -n "${PAYDIRT_GO_CHECKOUT:-}" || -n "${PDTEST_OPENSEARCH:-}" ]]; then
  opensearch=()
  [[ -n "${PDTEST_OPENSEARCH:-}" ]] || opensearch=("$PAYDIRT_GO_CHECKOUT/scripts/with-opensearch.sh")
  "${opensearch[@]}" cargo test --quiet --manifest-path "$CELL_PROJECT/Cargo.toml" --features client,resource-cel --test opensearch
fi
node generated-replicas.mjs
node generated-reach.mjs
cargo test --manifest-path "$repo/Cargo.toml" -p paydirt-store --features sqlite,postgres --test notify_policy --test past_expiry

node generated-trail-scan.mjs
node generated-config.mjs
node generated-slow.mjs
node generated-serving.mjs
node generated-web-contracts.mjs
node generated-json.mjs
node generated-authentication.mjs
node generated-grant-follower.mjs
if [[ "${PAYDIRT_TEST_WASM:-0}" == 1 ]]; then
  "${PAYDIRT_BIN:-$repo/target/debug/paydirt}" sandbox init "$CELL_PROJECT"
  "${PAYDIRT_BIN:-$repo/target/debug/paydirt}" sandbox init "$CELL_PROJECT"
  (cd "$CELL_PROJECT/sandbox" && bash build.sh && npm ci --no-audit --no-fund)
  if [[ -n "${PAYDIRT_GO_CHECKOUT:-}" ]]; then
    (cd "$PAYDIRT_GO_CHECKOUT/internal/apptest" && GOOS=js GOARCH=wasm go build -o "$CELL_PROJECT/sandbox/public/stream-reference.wasm" "$repo/tests/fleet/stream-reference.go")
    cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" "$CELL_PROJECT/sandbox/public/"
  fi
  node generated-browser.mjs
fi

if [[ -n "${PAYDIRT_GO_CHECKOUT:-}" ]]; then
  # payday's file suite, with the published page package's AssetClient, against the Go
  # reference and this app on SQLite; and on PostgreSQL, in a database of its own, where
  # DATABASE_URL names a server.
  PAYDIRT_GO_ASSETS_REFERENCE="${PAYDIRT_GO_REFERENCE:-}" "$repo/scripts/test-asset-client.sh"
  if [[ "${DATABASE_URL:-}" == postgres* ]]; then
    psql "$DATABASE_URL" -Xq -v ON_ERROR_STOP=1 -c 'DROP DATABASE IF EXISTS paydirt_files' -c 'CREATE DATABASE paydirt_files'
    PAYDIRT_SDK_DEPS_READY=1 PAYDIRT_SDK_S3= PAYDIRT_SDK_DSN="${DATABASE_URL%/*}/paydirt_files" "$repo/scripts/test-asset-client.sh"
  fi
fi
