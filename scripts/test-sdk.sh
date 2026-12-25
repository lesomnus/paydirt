#!/usr/bin/env bash
# Run payday's page-side suites, as they are in the pinned payday checkout, against
# paydirt: what judges whether a page can tell paydirt from payday (payday's
# docs/conformance.md, section 8). Nothing of payday's is copied, changed or left out;
# payday's internal/apptest/ts/CONFORMANCE.md names the variables it is pointed by.
#
#   scripts/test-sdk.sh [types] [native] [sandbox]      all three when none is named
#
#   types    `paydirt gen --ts` writes, from payday's authored schema, the TypeScript
#            payday's own suites are compiled with, and `--check` sees a stale one.
#   native   `npm test`, the server of tests/fleet/sdk.rs behind PDTEST_TESTSRV.
#   sandbox  `npm run test:sandbox`, in Chromium, the generated app's worker and module
#            behind PDTEST_SANDBOX_WORKER and PDTEST_SANDBOX_WASM.
#
# Which cases do not pass yet is docs/page-suites.tsv: a run is good when those fail
# and no other does (scripts/page-suites.mjs).
#
# PAYDIRT_GO_CHECKOUT is the pinned payday checkout, and scripts/upstream.sh has run.
# PAYDIRT_SDK_DEPS_READY=1 says the npm packages of the checkout are installed.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
ref=$(cd "${PAYDIRT_GO_CHECKOUT:?set PAYDIRT_GO_CHECKOUT to the pinned Payday clone}" && pwd)
suite="$ref/internal/apptest/ts"
paydirt=${PAYDIRT_BIN:-$repo/target/debug/paydirt}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
[[ $# -gt 0 ]] || set -- types native sandbox
for part in "$@"; do
  case $part in types|native|sandbox) ;; *) echo "unknown part: $part" >&2; exit 2 ;; esac
done
asked() { local p; for p in "${parts[@]}"; do [[ $p == "$1" ]] && return; done; return 1; }
parts=("$@")

# "As they are" is checked and not only meant.
git -C "$ref" diff --quiet HEAD -- internal/apptest ts || { echo "$ref: payday's suites were changed" >&2; exit 1; }
if [[ "${PAYDIRT_SDK_DEPS_READY:-0}" != 1 ]]; then
  npm ci --prefix "$ref/ts" --no-audit --no-fund
  npm run build --prefix "$ref/ts"
  npm ci --prefix "$suite" --no-audit --no-fund
  if asked sandbox; then "$suite/node_modules/.bin/playwright" install ${CI:+--with-deps} chromium; fi
fi
export PATH="$suite/node_modules/.bin:$PATH"

# The fleet app, and payday's Machine: a type that declares a search and has no List.
app="$work/fleet"
"$paydirt" new fleet "$app"
python3 "$repo/scripts/install-fleet-core.py" "$app"
cp "$ref/internal/apptest/proto/app/machine.proto" "$app/proto/app/"
"$paydirt" gen "$app"

if asked types; then
  schema="$work/schema"
  mkdir -p "$schema/proto"/{app,shared}
  cp "$repo"/{buf.yaml,buf.lock,paydirt.schema.json} "$schema/"
  for dir in app shared; do
    for file in "$ref/internal/apptest/proto/$dir"/*.proto; do
      [[ $file == *.g.proto ]] || cp "$file" "$schema/proto/$dir/"
    done
  done
  cp -R "$ref/internal/apptest/proto/ext" "$schema/proto/"
  "$paydirt" gen --ts "$schema"
  "$paydirt" gen --ts --check "$schema"
  # The suites import payday's own gen/, so what they hold is held of this too. More
  # than payday has is no matter to a page: files of payday's no message of the app uses.
  # Nor is orm/, the options of protobuf-orm at the version each generator has.
  (cd "$suite/gen" && find . -type f -not -path './orm/*' | sort) | while read -r file; do
    diff "$suite/gen/$file" "$schema/generated/ts/$file" > "$work/diff" || { echo "paydirt gen --ts: $file is not payday's"; cut -c1-200 "$work/diff"; echo "$file" >> "$work/other"; } >&2
  done
  if [[ -s "$work/other" ]]; then exit 1; fi
  echo 'message PageProbe { string label = 1; }' >> "$schema/proto/app/robot.proto"
  if "$paydirt" gen --ts --check "$schema"; then echo 'stale schema passed --check' >&2; exit 1; fi
  "$paydirt" gen "$schema"
  grep -q 'PageProbeSchema' "$schema/generated/ts/app/robot_pb.ts"
  "$paydirt" gen --check "$schema"
fi

# judged <server> <npm script>: vitest's own exit code says a listed case failed, so it
# is the report that is read, and one that was not written is a run that broke.
judged() {
  local report="$work/$1.json"
  (cd "$suite" && PAGE_SUITES_REPORT="$report" npm run "$2" -- --reporter=default --reporter="$repo/scripts/page-suites.mjs") || true
  [[ -s "$report" ]] || { echo "$1: vitest wrote no report" >&2; return 1; }
  node "$repo/scripts/page-suites.mjs" "$1" "$report"
}

status=0
if asked native; then
  mkdir -p "$app/src/bin"
  cp "$repo/tests/fleet/sdk.rs" "$app/src/bin/sdk.rs"
  # Only the test issuer needs a localhost sign-in endpoint and a disposable database.
  sed -i '/^\[target.*not(target_arch.*dependencies\]/a axum="0.8"\ntempfile="3"' "$app/Cargo.toml"
  cargo build --manifest-path "$app/Cargo.toml" --bin sdk --quiet
  target=$(cargo metadata --manifest-path "$app/Cargo.toml" --no-deps --format-version 1 | python3 -c 'import sys,json;print(json.load(sys.stdin)["target_directory"])')
  PDTEST_TESTSRV="$target/debug/sdk" judged native test || status=1
fi
if asked sandbox; then
  public="$app/sandbox/public"
  "$paydirt" sandbox init "$app"
  cp "$repo/tests/fleet/first.rs" "$app/sandbox/database/src/"
  (cd "$app/sandbox" && bash build.sh)
  PDTEST_SANDBOX_WORKER="$public/server.js" PDTEST_SANDBOX_WASM="$public/pkg/app_bg.wasm" judged sandbox test:sandbox || status=1
fi
exit $status
