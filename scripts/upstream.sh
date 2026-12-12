#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rev=35f81e3c4dc63605541849c49d6e547b869d87a5
paths=(internal/apptest/ts/gen ts/src ts/gen internal/apptest/proto proto buf.yaml buf.lock LICENSE)
mkdir -p web/upstream
if [[ -n "${PAYDAY_CHECKOUT:-}" ]]; then
  git -C "$PAYDAY_CHECKOUT" archive "$rev" "${paths[@]}" | tar -x -C web/upstream
else
  curl -fsSL "https://codeload.github.com/lesomnus/payday/tar.gz/$rev" |
    tar -xz -C web/upstream --strip-components=1 "${paths[@]/#/payday-$rev/}"
fi
