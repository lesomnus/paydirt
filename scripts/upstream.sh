#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rev=b5302d0e38f9ddf6a66fc562ca6e78fa53fdb37b
paths=(internal/apptest/ts/gen ts/src ts/gen internal/apptest/proto internal/apptest/second/proto proto buf.yaml buf.lock LICENSE)
mkdir -p web/upstream
if [[ -n "${PAYDAY_CHECKOUT:-}" ]]; then
  git -C "$PAYDAY_CHECKOUT" archive "$rev" "${paths[@]}" | tar -x -C web/upstream
else
  curl -fsSL "https://codeload.github.com/lesomnus/payday/tar.gz/$rev" |
    tar -xz -C web/upstream --strip-components=1 "${paths[@]/#/payday-$rev/}"
fi
