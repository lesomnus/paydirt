#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rev=52d27c1475bd5bb10a92dca1c13626319f4b43b0
paths=(internal/vectors/vectors.json internal/apptest/ts/gen ts/src ts/gen internal/apptest/proto internal/apptest/second/proto proto buf.yaml buf.lock LICENSE)
mkdir -p web/upstream
if [[ -n "${PAYDAY_CHECKOUT:-}" ]]; then
  git -C "$PAYDAY_CHECKOUT" archive "$rev" "${paths[@]}" | tar -x -C web/upstream
else
  curl -fsSL "https://codeload.github.com/lesomnus/payday/tar.gz/$rev" |
    tar -xz -C web/upstream --strip-components=1 "${paths[@]/#/payday-$rev/}"
fi
