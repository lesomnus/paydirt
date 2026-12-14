#!/usr/bin/env bash
# Generates the SpiceDB adapter's client (runtime/src/relation/spicedb/generated)
# from runtime/proto/spicedb, with the pinned generators the app's own code is
# made with (scripts/install-codegen-linux.sh) and buf. `--check` fails when
# what is checked in is not what they make. The output is put through rustfmt,
# as `cargo fmt --all --check` holds every file of the workspace to it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$repo/runtime/src/relation/spicedb/generated
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(cd "$repo/runtime/proto/spicedb" && "${PAYDIRT_BUF:-buf}" generate --template buf.gen.yaml -o "$work")
find "$work" -name '*.rs' -exec rustfmt --edition 2024 {} +
if [[ "${1:-}" == --check ]]; then
  diff -r "$work" "$out"
else
  rm -rf "$out"
  mkdir -p "$out"
  cp -r "$work"/. "$out"/
fi
