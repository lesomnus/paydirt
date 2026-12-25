#!/usr/bin/env bash
# A new app's sandbox server against what a page is owed, in Node: no browser and no database.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
bin=${PAYDIRT_BIN:-$repo/target/debug/paydirt}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
"$bin" new page-app "$work/app"
cd "$work/app"
# The app's own word, of which the sandbox says the same: its name. What it streams and that its
# trail is read are a new app's defaults.
python3 - <<'PY'
import json
from pathlib import Path
app = json.loads(Path("app.json").read_text())
app["service_name"] = "Page application"
Path("app.json").write_text(json.dumps(app))
sink = Path("src/sink.rs")
source, found = sink.read_text(), 'Some(setting_ref::Key::Alias(alias)) => alias == "service",'
assert found in source
sink.write_text(source.replace(found, 'Some(setting_ref::Key::Alias(alias)) if alias == "panic" => panic!("asked to panic"),\n            ' + found))
PY
# An entity of the app's own, with a verb its schema closes.
"$bin" entity add Gauge
sed -i 's/option (payday.entity)={/option (payday.entity)={closed:{erase:{why:"a gauge is retired"}} /' proto/app/gauge.proto
"$bin" gen
"$bin" sandbox init
(cd sandbox && bash build.sh)
cd "$repo/web"
SANDBOX_PROJECT="$work/app" SANDBOX_NAME=page-app SANDBOX_SERVICE="Page application" node generated-sandbox.mjs
# The page builds on what is published, and serves from under a path.
cd "$work/app/sandbox"
npm ci --no-audit --no-fund
# A page in TypeScript has the types of the two files it imports.
cp "$repo/scripts/fixtures/sandbox-page.ts" page.ts
npx --yes --package typescript@5.9.3 tsc --strict --noEmit --target es2022 --lib es2022,dom,dom.iterable \
  --module esnext --moduleResolution bundler page.ts
npx vite build --base /second/ --logLevel warn
grep -Rq '/second/' dist/assets
test -f dist/server.js -a -f dist/pkg/app_bg.wasm
# Beside another app's page: all the server's files, where that page serves them.
PAYDIRT_SANDBOX_OUT="$work/other/public/page" npm run build:wasm
for file in server.js database.js pkg/app_bg.wasm pkg/storage_bg.wasm; do cmp "public/$file" "$work/other/public/page/$file"; done
