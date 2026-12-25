#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
bin=${PAYDIRT_BIN:-$repo/target/debug/paydirt}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
"$bin" new clinic "$work/app"
cd "$work/app"
"$bin" entity add --global Invoice
"$bin" entity list | grep -E 'app.Invoice[[:space:]]+global'
"$bin" gen
"$bin" buf --version | grep -E '^[0-9]+\.'
"$bin" buf --directory . ls-files | grep -E 'app/invoice.proto'
mkdir ts
cat >ts/package.json <<'JSON'
{"name":"clinic-page","dependencies":{"@bufbuild/protobuf":"^2.3.0","special":"1.2.3"}}
JSON
python3 - <<'PY'
from pathlib import Path
import re
p=Path('Cargo.toml')
s=re.sub(r'(github.com/lesomnus/paydirt",rev=")[0-9a-f]+',lambda m:m[1]+'a'*40,p.read_text())
p.write_text(s+'\n# application-owned manifest comment\n')
PY
"$bin" versions | grep -E '@bufbuild/protobuf.*2.12.1'
sha256sum src/*.rs >"$work/sources"
sha256sum Cargo.toml ts/package.json >"$work/manifest"
"$bin" upgrade --dry-run | grep -E 'update.*Cargo.toml'
sha256sum -c "$work/manifest"
"$bin" upgrade
grep -Eq 'application-owned manifest comment' Cargo.toml
python3 - <<'PY'
import json
v=json.load(open('ts/package.json'))['dependencies']
assert v=={'@bufbuild/protobuf':'^2.16.0','special':'1.2.3'}, v
PY
sha256sum -c "$work/sources"
"$bin" upgrade --dry-run | grep -E 'current'
# The sandbox's page is held to what its sandbox.js needs; an old layout is named, never rewritten.
"$bin" sandbox init
"$bin" upgrade --dry-run | grep -E 'current'
sed -i 's|"@lesomnus/payday": "^0.1.15"|"@lesomnus/payday": "^0.1.2"|' sandbox/package.json
"$bin" versions | grep -E 'sandbox/package.json @lesomnus/payday[[:space:]]+\^0\.1\.2 .*>=0\.1\.12'
"$bin" upgrade --dry-run | grep -E 'sandbox/package.json @lesomnus/payday .*-> \^0\.1\.12'
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Fq 'sandbox/package.json asks for @lesomnus/payday ^0.1.2, below 0.1.12' "$work/diag"
"$bin" upgrade
grep -Fq '"@lesomnus/payday": "^0.1.12"' sandbox/package.json
mkdir -p sandbox/node_modules/@lesomnus/grpc-dgram
echo '{"version":"0.1.0"}' >sandbox/node_modules/@lesomnus/grpc-dgram/package.json
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Fq 'sandbox/node_modules has @lesomnus/grpc-dgram 0.1.0, below 0.1.1' "$work/diag"
rm -rf sandbox/node_modules sandbox/sandbox.js
touch sandbox/client.js sandbox/modules.js sandbox/link.ts
sed -i 's|"@lesomnus/grpc-dgram": "^0.1.4"|"@lesomnus/grpc-dgram": "0.1.0"|' sandbox/package.json
grep -Fq '"@lesomnus/grpc-dgram": "0.1.0"' sandbox/package.json
(cd sandbox && find . -type f -print0 | sort -z | xargs -0 sha256sum) >"$work/sandbox"
if "$bin" sandbox init 2>"$work/diag"; then exit 1; fi
grep -Fq '(client.js, modules.js, link.ts). Keep a copy of your own changes, remove sandbox/ and run `paydirt sandbox init` again.' "$work/diag"
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Fq 'only with VITE_PAYDAY_SANDBOX=shared' "$work/diag"
"$bin" upgrade | grep -F 'remove sandbox/ and run `paydirt sandbox init` again'
(cd sandbox && sha256sum --quiet -c "$work/sandbox")
test ! -e sandbox/sandbox.js
rm -rf sandbox
# A removed option and an unwired drainer are distinct from ordinary generation drift.
echo 'message Old { string note = 1 [(payday.field) = {impersonal: true}]; }' >>proto/app/invoice.proto
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Eq 'obsolete declaration.*personal: false' "$work/diag"
sed -i '$d' proto/app/invoice.proto
python3 - <<'PY'
import json
p='app.json';v=json.load(open(p));v['watch']={'broker':'none','outbox':True,'drain_every_ms':5};open(p,'w').write(json.dumps(v))
PY
cat >>proto/app/invoice.proto <<'PROTO'
message Visit {
    bytes id = 1 [(orm.field) = {type:TYPE_UUID key:true default:""}];
    string purpose = 8;
    string visitor = 9 [(payday.field) = {personal:true}];
    google.protobuf.Timestamp date_created = 15 [(orm.field)={immutable:true default:""}];
    option (orm.message)={rpc:{add:{} get:{} patch:{} apply:{} erase:{}}};
    option (payday.entity)={domain:201 global:{} erase:{hard:{}}};
}
PROTO
"$bin" gen
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Eq 'schema option: app.Visit.purpose' "$work/diag"
grep -Eq 'wiring: draining requires' "$work/diag"
# An outbox nobody publishes from is refused with no interval said either, as the server refuses it.
sed -i 's/, "drain_every_ms": 5//' app.json
if "$bin" doctor >"$work/diag" 2>&1; then exit 1; fi
grep -Eq 'wiring: watch.outbox: true with watch.broker: none' "$work/diag"
