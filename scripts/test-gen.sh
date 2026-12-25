#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
bin=${PAYDIRT_BIN:-$repo/target/debug/paydirt}
app=$(mktemp -d)
trap 'rm -rf "$app"' EXIT
cp "$repo/buf.yaml" "$repo/buf.lock" "$app/"
mkdir -p "$app/proto/app" "$app/src"
cd "$app"
cat >proto/app/catalog.proto <<'PROTO'
edition = "2023";
package catalog.v1;
import "orm.proto";
option go_package = "example.org/catalog";
option features.field_presence = IMPLICIT;
message Part {
  int32 id = 1 [(orm.field) = {key: true}];
  string description = 4;
  option (orm.message) = {rpc: {add: {}, get: {}, patch: {}, apply: {}, erase: {}}};
}
PROTO
refuses() {
  if "$@"; then echo "unexpected success: $*" >&2; exit 1; fi
}
refuses "$bin" gen --check
test ! -e generated
"$bin" gen
grep -q 'service PartService' generated/proto/app/catalog_svc.g.proto
grep -q 'message PartPatchRequest' generated/proto/app/catalog_svc.g.proto
grep -q 'pub fn by_id' generated/orm/app/catalog_svc.g.orm.rs
cp -r generated baseline
"$bin" gen
"$bin" gen --check
diff -r baseline generated
# A consumer compiles and uses the actual generated contract.
cat >Cargo.toml <<'MANIFEST'
[package]
name = "paydirt-generation-consumer"
version = "0.1.0"
edition = "2024"
[features]
client = ["connectrpc/client"]
[dependencies]
buffa = { version="=0.8.1", features=["json"] }
buffa-types = { version="=0.8.1", features=["json"] }
connectrpc = { version="=0.8.2", default-features=false, features=["json"] }
serde = {version="1", features=["derive"]}
serde_json = "1"
MANIFEST
cat >src/main.rs <<'RS'
#[path = "../generated/messages/mod.rs"] pub mod proto;
#[path = "../generated/services/mod.rs"] pub mod services;
mod orm { include!("../generated/orm/app/catalog_svc.g.orm.rs"); }
fn main() {
    use proto::catalog::v1::*;
    let req = PartRef::by_id(7).pick();
    assert_eq!(req.r#ref.key, Some(part_ref::Key::Id(7)));
}
RS
cargo run --quiet
echo '// app-owned customization' >>src/main.rs
sed -i 's/string description = 4;/string description = 4; string label = 5;/' proto/app/catalog.proto
refuses "$bin" gen --check
diff -r baseline generated
"$bin" gen
grep -q label generated/proto/app/catalog_svc.g.proto
rm generated/services/mod.rs
echo stale >generated/stale
refuses "$bin" gen --check
test -f generated/stale && test ! -e generated/services/mod.rs
"$bin" gen
test ! -f generated/stale && test -f generated/services/mod.rs
grep -q 'app-owned customization' src/main.rs
cp -r generated before_failure
echo invalid >>proto/app/catalog.proto
refuses "$bin" gen
diff -r before_failure generated

# payday's own entities, and the domains and numbers of theirs an app may use. The `proto`
# stage of protoc-gen-pd holds the merged schema to these, and an app generates nothing past it.
own=$app/own
mkdir -p "$own/proto/app" "$own/proto/ext/payday"
cp "$repo/buf.yaml" "$repo/buf.lock" "$repo/paydirt.schema.json" "$own/"
schema() {
  cat >"$own/proto/app/crate.proto" <<PROTO
edition = "2023";
package app;
import "app/payday/tenant.proto";
import "orm.proto";
import "payday.proto";
option go_package = "example.org/app";
option features.field_presence = IMPLICIT;
${2:-}
message Crate {
  bytes id = 1 [(orm.field) = {type: TYPE_UUID, key: true, default: ""}];
  Tenant tenant = 2 [(orm.edge) = {immutable: true}];
  option (orm.message) = {rpc: {add: {}, get: {}}};
  option (payday.entity) = {domain: $1, erase: {hard: {}}};
}
PROTO
}
says() {
  local want=$1
  if "$bin" gen "$own" 2>"$app/refusal"; then echo "unexpected success: $want" >&2; exit 1; fi
  grep -qF -- "$want" "$app/refusal" || { echo "the refusal does not say: $want" >&2; cat "$app/refusal" >&2; exit 1; }
  test ! -e "$own/generated"
}
for n in 248 252; do
  schema "$n"
  says "app.Crate: domain: $n is payday's"
done
schema 5
says 'app.Crate declares domain 5, which payday gives its Archived'
schema 7 'option (payday.app) = {domains: {archived: 250}};'
says "domains: archived: 250 is payday's"
schema 247
for entity in Tenant Holder Audit Owed; do
  ext=$own/proto/ext/payday/${entity,,}.ext.proto
  for n in 100 199; do
    echo "message $entity { string note = $n; }" >"$ext"
    says "app.$entity: $n is kept for payday"
  done
  rm "$ext"
done
ext=$own/proto/ext/payday/storemark.ext.proto
for n in 20 150 300; do
  echo "message StoreMark { string note = $n; }" >"$ext"
  says "app.StoreMark: $n is \"note\", and an overlay may add nothing to this entity"
done
printf 'import "orm.proto";\nmessage StoreMark { option (orm.message) = {indexes: [{name: "app", refs: [{name: "app", number: 9}]}]}; }\n' >"$ext"
says 'app.StoreMark: (orm.message) indexes: an overlay may add nothing'
rm "$ext"
# At a number that is the app's, both are taken.
echo 'message Owed { string note = 200; }' >"$own/proto/ext/payday/owed.ext.proto"
"$bin" gen "$own"
grep -q 'entity: "app.Crate", domain: 247, of: Of::Tenant' "$own/generated/storage/sinks.rs"
grep -q 'entity: "app.StoreMark", domain: 253, of: Of::Payday' "$own/generated/storage/sinks.rs"
