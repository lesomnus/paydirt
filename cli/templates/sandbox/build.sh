#!/usr/bin/env bash
# Builds the server's two modules into `public/pkg`. PAYDIRT_SANDBOX_OUT names
# another directory for all the server's files: a page that starts this app's
# server beside its own serves them under a path of their own (`sandbox-server.js`).
set -euo pipefail
out=$(realpath -m "${PAYDIRT_SANDBOX_OUT:-$(dirname "$0")/public}")
cd "$(dirname "$0")/.."
repo=$(pwd)
mkdir -p "$out/pkg"
if [[ "$out" != "$repo/sandbox/public" ]]; then cp sandbox/public/{server,database}.js "$out/"; fi
# The sandbox serves what this app's server does, so what app.json says of that
# is built in. The file itself is not: it may name a database and its password.
setting() { python3 -c 'import json,sys; v=json.load(open("app.json")).get(sys.argv[1]); print("" if v is None else v if isinstance(v,str) else json.dumps(v))' "$1"; }
PAYDIRT_SANDBOX_SERVICE_NAME=$(setting service_name)
PAYDIRT_SANDBOX_GENERAL_WRITES=$(setting allow_general_writes)
export PAYDIRT_SANDBOX_SERVICE_NAME PAYDIRT_SANDBOX_GENERAL_WRITES
build() {
  local manifest=$1 module=$2 name=$3
  cargo build --manifest-path "$manifest" --release --target wasm32-unknown-unknown --lib
  local target
  target=$(cargo metadata --manifest-path "$manifest" --no-deps --format-version 1 | python3 -c 'import sys,json; print(json.load(sys.stdin)["target_directory"])')
  wasm-bindgen --target web --remove-name-section --out-dir "$out/pkg" --out-name "$name" "$target/wasm32-unknown-unknown/release/$module.wasm"
}
module=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json,sys; print(next(t["name"] for p in json.load(sys.stdin)["packages"] for t in p["targets"] if "cdylib" in t["crate_types"]))')
build sandbox/database/Cargo.toml paydirt_app_database storage
build Cargo.toml "$module" app
cp generated/storage/descriptors.binpb "$out/pkg/descriptors.binpb"
# A page knows a rebuilt server by the main module alone, so that one carries a
# digest of the rest, in a section of its own.
python3 - "$out" <<'PY'
import hashlib, pathlib, sys
out = pathlib.Path(sys.argv[1])
digest = hashlib.sha256()
for name in ["server.js", "database.js", "pkg/app.js", "pkg/storage.js", "pkg/storage_bg.wasm"]:
    digest.update(hashlib.sha256((out / name).read_bytes()).digest())
name = b"paydirt.server"
body = bytes([len(name)]) + name + digest.digest()
with open(out / "pkg/app_bg.wasm", "ab") as module:
    module.write(bytes([0, len(body)]) + body)
PY
wc -c "$out"/pkg/{app,storage}_bg.wasm
