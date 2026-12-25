#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
bin=${PAYDIRT_BIN:-$repo/target/debug/paydirt}
work=$(mktemp -d)
server=
cleanup() {
  if [[ -n "$server" ]]; then kill "$server" 2>/dev/null || true; wait "$server" 2>/dev/null || true; fi
  rm -rf "$work"
}
trap cleanup EXIT
cd "$work"
export DATABASE_URL="$work/sample.sqlite3"
mkdir app
(cd app && "$bin" new sample-app .)
cd app
if "$bin" new overwrite .; then exit 1; fi
cargo test --quiet --test core
cargo build --quiet
# An app made before files, with no `payday.Asset` field, builds after `paydirt gen`
# without editing its copy-once src/transport.rs, src/main.rs and src/routes.rs.
cp src/transport.rs src/main.rs src/lib.rs src/routes.rs "$work/"
python3 "$repo/scripts/strip-asset-template.py" .
"$bin" gen .
cargo build --quiet
cp "$work/transport.rs" "$work/main.rs" "$work/lib.rs" "$work/routes.rs" src/
mkdir -p proto/ext/app
cat >proto/ext/app/setting_svc.ext.proto <<'PROTO'
edition = "2023";
package app;
import "app/setting.proto";
import "google/protobuf/empty.proto";
service SettingService {
  rpc Describe(SettingGetRequest) returns (Setting);
  rpc Ping(google.protobuf.Empty) returns (google.protobuf.Empty);
  rpc Pending(SettingGetRequest) returns (Setting);
  rpc Import(stream SettingGetRequest) returns (Setting);
  rpc Follow(stream SettingGetRequest) returns (stream Setting);
}
PROTO
# Only the new behavior belongs to Core. Get still resolves in the settings sink.
cat >src/core.rs <<'RS'
use crate::{proto::app::*, services::app::{SettingService, SettingServiceLayer}};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};

pub struct Core;

#[allow(refining_impl_trait)]
impl<N: SettingService> SettingServiceLayer<N> for Core {
    async fn describe(&self, _: &N, ctx: RequestContext, req: ServiceRequest<'_, SettingGetRequest>)
        -> ServiceResult<Setting> {
        let request = req.to_owned_message();
        let label = ctx.headers().get("x-deployment").and_then(|h| h.to_str().ok()).unwrap_or("");
        let Some(setting_ref::Key::Alias(alias)) = &request.r#ref.key else {
            return Err(connectrpc::ConnectError::invalid_argument("alias required"));
        };
        Response::ok(Setting { value: format!("{label}/{alias}"), ..Default::default() })
    }
}
RS
# The application explicitly exposes both new RPCs to unauthenticated clients.
sed -i 's|"/app.SettingService/Get"|"/app.SettingService/Get","/app.SettingService/Describe","/app.SettingService/Pending"|' src/lib.rs
cp src/core.rs ../original-core.rs
cp src/sink.rs ../original-sink.rs
"$bin" gen
"$bin" gen --check
cmp src/core.rs ../original-core.rs
cmp src/sink.rs ../original-sink.rs
cat > tests/extension.rs <<'RS'
use sample_app::{proto::app::{SettingGetRequest,Setting},transport::{Database,MODEL,POLICIES}};
use connectrpc::client::call_unary;
use serde_json::json;
#[tokio::test]
async fn user_core_describes_the_setting(){
    let fixture=paydirt_test::Fixture::new().unwrap();
    let db=Database::from_store(fixture.store(MODEL,POLICIES).unwrap(),"{}").unwrap();
    let (transport,config)=paydirt_test::client(sample_app::router(db,"app".into()));
    let config=config.with_default_header("x-deployment","west");
    let req:SettingGetRequest=serde_json::from_value(json!({"ref":{"alias":"service"}})).unwrap();
    let got=call_unary::<_,_,<Setting as buffa::HasMessageView>::View<'static>>(&transport,&config,"app.SettingService","Describe",req,Default::default()).await.unwrap();
    assert_eq!(got.into_owned().value,"west/service");
}
RS
cargo test --quiet --test core --test extension
cargo build --quiet
target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import sys,json; print(json.load(sys.stdin)["target_directory"])')
# Who may call is said, or nothing is served; an empty map is an answer.
if PAYDIRT_LISTEN=127.0.0.1:0 timeout 20 "$target/debug/sample-app" 2>../unserved; then exit 1; fi
grep -q 'nothing says how a credential is read, so nothing is served: set PAYDIRT_PRINCIPALS' ../unserved
export PAYDIRT_PRINCIPALS='{}'
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
export PAYDIRT_PRINCIPALS='{"reader":{"tenant":"0199c3f42a1080008001000000000001"}}'
PAYDIRT_LISTEN="127.0.0.1:$port" "$target/debug/sample-app" &
server=$!
export PAYDIRT_URL="http://127.0.0.1:$port"
for n in {1..100}; do
  if curl -s -o /dev/null "$PAYDIRT_URL"; then break; fi
  sleep 0.1
done
test "$(node client.mjs)" = 'sample-app'
node --input-type=module <<'JS'
import assert from "node:assert/strict";
async function call(method, alias = "service") {
  const result = await fetch(process.env.PAYDIRT_URL + "/app.SettingService/" + method, {
    method: "POST",
    headers: {"content-type":"application/json","connect-protocol-version":"1","x-deployment":"west"},
    body: JSON.stringify({ref: {alias}}),
  });
  return [result.status, await result.json()];
}
const [ok, custom] = await call("Describe");
assert.equal(ok, 200);
assert.equal(custom.value, "west/service");
const [absent, missing] = await call("Get", "missing");
assert.equal(absent, 404);
assert.equal(missing.code, "not_found");
const [error, pending] = await call("Pending");
assert.equal(error, 501);
assert.equal(pending.code, "unimplemented");
// A new app serves its trail, its access record and the resource stream to any holder.
const authorization = "Bearer reader";
for (const service of ["Audit", "Access"]) {
  const listed = await fetch(`${process.env.PAYDIRT_URL}/app.${service}Service/List`, {
    method: "POST",
    headers: {"content-type":"application/json","connect-protocol-version":"1",authorization},
    body: "{}",
  });
  assert.equal(listed.status, 200, service);
}
const opened = new AbortController();
const stream = await fetch(process.env.PAYDIRT_URL + "/payday.ResourceService/Watch", {
  method: "POST",
  headers: {"content-type":"application/connect+json","connect-protocol-version":"1",authorization},
  body: new Uint8Array([0, 0, 0, 0, 2, 0x7b, 0x7d]),
  signal: opened.signal,
});
assert.equal(stream.headers.get("paydirt-watch-ready"), "1");
opened.abort();
JS
unset PAYDIRT_PRINCIPALS
"$bin" entity add --watch Gauge .
"$bin" entity add --global --file gauge.proto Station .
if "$bin" entity add Gauge .; then exit 1; fi
# The stream carries an added entity too, and an app that streams nothing still does not.
test "$(cat resources.json)" = '{"entities":["app.Holder","app.Tenant","app.Gauge","app.Station"],"previous":false}'
cp -r . ../silent
echo '{"entities":[],"previous":false}' >../silent/resources.json
"$bin" entity add Quiet ../silent
test "$(cat ../silent/resources.json)" = '{"entities":[],"previous":false}'
rm -r ../silent
if "$bin" doctor .; then exit 1; fi
"$bin" gen .
"$bin" doctor .
# protoc-gen-pd reads a search declaration and refuses, in payday's words, one a search
# cannot match; the table of what a search finds is written only once one is declared.
test ! -e generated/storage/search.json
sed -i 's/option (payday.entity)={domain:\([0-9]*\) /option (payday.entity)={search:{fields:["alias","date_created"]} domain:\1 /' proto/app/gauge.proto
if "$bin" gen . 2>../refused; then exit 1; fi
grep -q 'app.Gauge: search: fields\[1\]: "date_created" is a time, which is compared rather than read as text' ../refused
sed -i 's/"alias","date_created"/"alias"/' proto/app/gauge.proto
"$bin" gen .
test "$(python3 -c 'import json;print(" ".join(n["entity"]+":"+n.get("list","-") for n in json.load(open("generated/storage/search.json"))))')" = 'app.Gauge:/app.GaugeService/List app.Station:-'
# protoc-gen-pd refuses, in payday's words, a file the gate could not claim for the one
# tenant of its row (payday#410): here, on an entity not behind the wall.
python3 - <<'PY'
from pathlib import Path
p = Path("proto/app/gauge.proto")
s = p.read_text().replace('import "payday.proto";', 'import "payday.proto";\nimport "payday/asset.proto";', 1)
p.write_text(s.replace("message Station {", "message Station {\n  payday.Asset sheet = 30 [(orm.field) = {nullable: true}];", 1))
PY
if "$bin" gen . 2>../refused; then exit 1; fi
grep -q 'app.Station.sheet: is a payday.Asset on an entity that is not behind the wall' ../refused
# One behind it is claimed by the gate, which does not serve with no store to claim it in.
python3 - <<'PY'
from pathlib import Path
p = Path("proto/app/gauge.proto")
s = p.read_text().replace("\n  payday.Asset sheet = 30 [(orm.field) = {nullable: true}];", "", 1)
p.write_text(s.replace("message Gauge {", "message Gauge {\n  payday.Asset sheet = 30 [(orm.field) = {nullable: true}];", 1))
PY
"$bin" gen .
grep -q '"app.Gauge.sheet"' generated/storage/sinks.rs
cargo build --quiet
target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import sys,json; print(json.load(sys.stdin)["target_directory"])')
if PAYDIRT_LISTEN=127.0.0.1:0 timeout 20 "$target/debug/sample-app" 2>../unserved; then exit 1; fi
grep -q 'gate: app.Gauge.sheet is a file the gate claims as a write sets it, and it was given no store to claim in' ../unserved
grep -q 'assets.database: true' ../unserved
# The files kept in the app's own database: the server makes their tables and serves until stopped;
# a directory as well is refused.
python3 -c 'import json,pathlib;p=pathlib.Path("app.json");c=json.loads(p.read_text());c["assets"]={"database":True,"dir":"assets"};p.write_text(json.dumps(c))'
if PAYDIRT_LISTEN=127.0.0.1:0 timeout 20 "$target/debug/sample-app" 2>../unserved; then exit 1; fi
grep -q 'assets.dir and assets.database' ../unserved
python3 -c 'import json,pathlib;p=pathlib.Path("app.json");c=json.loads(p.read_text());c["assets"]={"database":True};p.write_text(json.dumps(c))'
served=0
PAYDIRT_LISTEN=127.0.0.1:0 timeout 5 "$target/debug/sample-app" 2>../unserved || served=$?
test "$served" = 124 || { cat ../unserved; exit 1; }
cd ..
if "$bin" new '../outside'; then exit 1; fi
test ! -e outside
