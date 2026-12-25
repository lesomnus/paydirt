"""Add the Go reference entities and the application-owned Move layer to an existing CLI starter."""
import json
import re
import sys
from pathlib import Path
from shutil import copyfile

repo = Path(__file__).resolve().parents[1]
app = Path(sys.argv[1])
proto = repo / "web/upstream/internal/apptest/proto"
(app / "proto/app/cell.proto").unlink(missing_ok=True)
for rel in ["app/computed_reading.proto", "ext/app/computed_reading_svc.ext.proto", "shared/thing.proto", "ext/payday/event.ext.proto", "app/robot.proto", "ext/app/robot_svc.ext.proto"]:
    dest = app / "proto" / rel
    dest.parent.mkdir(exist_ok=True, parents=True)
    copyfile(proto / rel, dest)
# The reference file also declares metering and other unrelated entities.
robot = app / "proto/app/robot.proto"
source = robot.read_text()
header = source.split("// This package", 1)[0]
entities = [re.search(rf"^message {name} \{{.*?^\}}", source, re.M | re.S).group() for name in ["Cell", "Robot", "Picture", "Pairing", "Reading","RobotMoved","Fleet"]]
robot.write_text(header + "option (payday.app) = {accounts: {field: {name: \"account\", number: 12}} past: {event:17, fact:18} entitlements:{domain:43} meters:[{key:\"apptest.robots\" unit:\"{robot}\" count:{of:\"Robot\"}},{key:\"apptest.seats\" unit:\"{seat}\" count:{of:\"Holder\"}},{key:\"apptest.robots.attested\" unit:\"{robot}\" count:{of:\"Robot\" where:[{field:{name:\"date_attested\" number:31} set:true}]}}] notify:{notification:40 receipt:41 accounts:{} keep:{days:90 retry_days:1}} search:{queue:44}};\n" + "\n\n".join(entities) + "\n")
with robot.open("a") as source:
    source.write("\nmessage StreamNumber { int32 value = 1; }\n")
    # What a notification of this app may carry, with a field under the word an Any keeps its bytes in.
    source.write("\nmessage RobotNoticed {\n  option (payday.notification) = {};\n  bytes robot = 1;\n  int64 count = 2;\n  string value = 3 [(payday.field) = {personal: false}];\n}\n")
# payday's tenant is found by what the reference's overlay names (payday#376), has no Erase
# (the overlay switches it off, as payday's does), and keeps
# its logo, a file claimed for the tenant by a Patch (payday#413); the rest of that overlay
# is a stamped region, which the Rust store does not serve yet.
(app / "proto/ext/payday/tenant.ext.proto").write_text('import "payday/asset.proto";\nmessage Tenant {\n  payday.Asset logo = 9 [\n    (orm.field) = {nullable: true},\n    (payday.field) = {personal: false}\n  ];\n  option (payday.entity) = {\n    search: {fields: ["alias", "name", "desc", "labels"]}\n  };\n  option (orm.message) = {\n    rpc: {erase: {disabled: true}}\n  };\n}\n')
# The reference's files (Robot.manual, Pairing.plan, Holder.portrait, Tenant.logo) are
# claimed by the gate, which does not serve without a store to claim them in.
config = app / "app.json"
settings = json.loads(config.read_text())
settings["assets"] = {"dir": "assets"}
config.write_text(json.dumps(settings))
for rel in ["ext/app/payday/holder_svc.ext.proto", "ext/payday/holder.ext.proto","app/profile.proto"]:
    dest=app / "proto" / rel
    dest.parent.mkdir(exist_ok=True,parents=True)
    copyfile(proto / rel,dest)
# A row whose Add the schema closes to callers. The receipt declared beside it would be
# recorded by every expiry of the past.
stint = (proto / "app/stint.proto").read_text()
(app / "proto/app/stint.proto").write_text(stint.split("// PastExpired is", 1)[0])
copyfile(repo / "tests/fleet/closed.rs", app / "tests/closed.rs")
copyfile(repo / "tests/fleet/readings.rs", app / "src/readings.rs")
copyfile(repo / "tests/fleet/commands.rs", app / "src/commands.rs")
copyfile(repo / "tests/fleet/routes.rs", app / "src/routes.rs")
copyfile(repo / "tests/fleet/pages.rs", app / "tests/pages.rs")
copyfile(repo / "tests/fleet/search.rs", app / "tests/search.rs")
copyfile(repo / "tests/fleet/operator_output.rs", app / "tests/operator_output.rs")
copyfile(repo / "tests/fleet/assets.rs", app / "tests/assets.rs")
copyfile(repo / "tests/fleet/nested.rs", app / "tests/nested.rs")
copyfile(repo / "tests/fleet/contract.rs", app / "tests/contract.rs")
copyfile(repo / "tests/fleet/failures.rs", app / "tests/failures.rs")
copyfile(repo / "tests/fleet/delegation.rs", app / "tests/delegation.rs")
copyfile(repo / "tests/fleet/scope.rs", app / "tests/scope.rs")
copyfile(repo / "tests/fleet/sign_in.rs", app / "tests/sign_in.rs")
copyfile(repo / "tests/fleet/nobody.rs", app / "tests/nobody.rs")
copyfile(repo / "tests/fleet/relation.rs", app / "tests/relation.rs")
copyfile(repo / "tests/fleet/range.rs", app / "tests/range.rs")
copyfile(repo / "tests/fleet/coverage.rs", app / "tests/coverage.rs")
copyfile(repo / "tests/fleet/streams.rs", app / "tests/streams.rs")
copyfile(repo / "tests/fleet/spicedb.rs", app / "tests/spicedb.rs")
copyfile(repo / "tests/fleet/spicedb.zed", app / "tests/spicedb.zed")
copyfile(repo / "tests/fleet/trail.rs", app / "tests/trail.rs")
copyfile(repo / "tests/fleet/process.rs", app / "tests/process.rs")
copyfile(repo / "tests/fleet/panics.rs", app / "tests/panics.rs")
# The SpiceDB adapter, which the spicedb and coverage cases install as an app does.
cargo = app / "Cargo.toml"
source = cargo.read_text()
needle = re.compile(r'(features=\["postgres","sqlite","workers","relations"[^\]]*)\]')
source, n = needle.subn(r'\1,"relations-spicedb"]', source)
assert n == 1
cargo.write_text(source)
copyfile(repo / "tests/fleet/opensearch.rs", app / "tests/opensearch.rs")
copyfile(repo / "tests/fleet/robot.rs", app / "src/robot.rs")
# A route of the app's own served as an RPC through the chain (payday's portrait).
copyfile(repo / "tests/fleet/portrait.rs", app / "src/portrait.rs")
# Its tests send requests to the routes in process.
with (app / "Cargo.toml").open("a") as manifest:
    manifest.write('\n[dev-dependencies]\ntower = {version="0.5",features=["util"]}\n')
lib = app / "src/lib.rs"
source = lib.read_text()
copyfile(repo / "tests/fleet/interceptors.rs", app / "src/interceptors.rs")
source = "mod interceptors;\n#[cfg(not(target_arch = \"wasm32\"))]\npub mod portrait;\nmod readings;\nmod robot;\n" + source.replace("struct App(String);", "struct App(String, storage::Next);")
source = source.replace("impl storage::Layers for App {", """impl storage::Layers for App {
        fn interceptors(&self) -> storage::intercept::Layer {
            interceptors::layers()
        }
        fn app_computed_reading(&self) -> impl services::app::ComputedReadingService {
            readings::PublicReadings
        }
        fn app_robot(&self, next: impl services::app::RobotService) -> impl services::app::RobotService {
            services::app::RobotServiceOverlay { next, layer: robot::Fleet(self.1.clone()) }
        }""")
assert "let app = App(name);" in source
source = source.replace("let app = App(name);", "let app = App(name, storage::Next(database.clone()));")
# Test the transaction boundary with a second independent user layer.
copyfile(repo / "tests/fleet/invitation.proto", app / "proto/app/invitation.proto")
copyfile(repo / "tests/fleet/pair.rs", app / "src/pair.rs")
overlay = app / "proto/ext/app/robot_svc.ext.proto"
overlay.write_text(overlay.read_text().replace("service RobotService {", "service RobotService {\n  rpc Journal(RobotJournalRequest) returns (RobotJournalReply);\n  rpc Describe(RobotJournalRequest) returns (RobotJournalReply);\n  rpc ExportRobot(RobotGetRequest) returns (Robot);\n  rpc Recent(StreamNumber) returns (StreamNumber);\n  rpc PresenceWait(StreamNumber) returns (stream StreamNumber);\n  rpc Who(StreamNumber) returns (StreamNumber);\n  rpc Login(StreamNumber) returns (StreamNumber);\n  rpc Logout(StreamNumber) returns (StreamNumber);\n  rpc Reveal(StreamNumber) returns (Robot);\n  rpc RevealStream(StreamNumber) returns (stream Robot);\n  rpc InFlight(StreamNumber) returns (StreamNumber);\n  rpc Pause(StreamNumber) returns (StreamNumber);\n  rpc Collect(stream StreamNumber) returns (StreamNumber);\n  rpc Converse(stream StreamNumber) returns (stream StreamNumber);\n  rpc RenamePair(RobotRenamePairRequest) returns (Robot);\n  rpc Invited(RobotAllowanceRequest) returns (InvitationCount) { option (payday.method) = {account:{}}; }\n  rpc Allowance(RobotAllowanceRequest) returns (RobotAllowanceResponse);\n  rpc Peek(RobotPeekRequest) returns (StreamNumber);") + "\n" + (repo / "tests/fleet/pair.proto").read_text())
source = "mod pair;\n" + source.replace("services::app::RobotServiceOverlay { next, layer: robot::Fleet(self.1.clone()) }", """let core=services::app::RobotServiceOverlay { next, layer: robot::Fleet(self.1.clone()) };
            services::app::RobotServiceOverlay { next:core, layer:pair::Pair(self.1.clone()) }""")
# A deployment that serves Search to callers with no credential, as payday's search
# cases ask of one: each type is still held to its own List.
public = '&["/app.SettingService/Get"]'
assert public in source
source = source.replace(public, "self.2")
# And the set as each case serves it to nobody (payday's `cmd.Server.Public`):
# the one value the gate, the search and the resource stream are all given.
for old, new in [
    ("struct App(String, storage::Next);", "struct App(String, storage::Next, &'static [&'static str]);"),
    ("let app = App(name, storage::Next(database.clone()));", "let app = App(name, storage::Next(database.clone()), public);"),
    ("pub fn serve(\n    database: transport::Database,\n    name: String,\n)", "pub fn serve(\n    database: transport::Database,\n    name: String,\n) -> (connectrpc::Router, Option<paydirt::asset::handler::Handler>) {\n    serve_public(database, name, PUBLIC)\n}\n\n/// What this app serves to callers with no credential.\npub const PUBLIC: &[&str] = &[\"/app.SettingService/Get\", \"/payday.ResourceService/Search\"];\n\n/// [serve], with `public` served to callers with no credential.\npub fn serve_public(\n    database: transport::Database,\n    name: String,\n    public: &'static [&'static str],\n)"),
]:
    assert old in source, old
    source = source.replace(old, new)
lib.write_text(source)

# Install a policy on the transaction-owning store used by the external native server.
main = app / "src/main.rs"
source = main.read_text()
point = "let mut db = Database::from_store(store, &principals)?"
assert point in source
main.write_text(source.replace(point, """let store=store.with_admission(ADMISSION_SCHEMA, paydirt_store::admission::Options{
    entities:vec!["app.Robot".into()],
    secrets:[("app.RobotRenamePairRequest".into(),vec![5])].into(),
    ..Default::default()
}, |decision|{
    if decision.value.as_ref().is_some_and(|v|v["alias"]=="policy-denied"){
        if decision.method!="/app.RobotService/RenamePair" || decision.by!="/app.RobotService/Patch"
            || decision.request["firstAlias"]!="policy-first" || decision.request.get("proof").is_some()
            || decision.previous.as_ref().is_none_or(|v|v["alias"]!="pair-second") || decision.frame.is_none(){
            return Err(paydirt_store::Fault::internal("incorrect admission context"));
        }
        return Err(paydirt_store::Fault::denied("immutable station"));
    }
    Ok(())
})?;
    """ + point).replace("transport::{Database, MODEL, POLICIES}","transport::{ADMISSION_SCHEMA, Database, MODEL, POLICIES}"))

with (app / "src/operator.rs").open("a") as operator:
    operator.write((repo / "tests/fleet/operator-types.rs").read_text())

(app / "resources.json").write_text('{"entities":["app.Cell","app.Robot","shared.Thing"],"previous":true}\n')

copyfile(repo / "tests/fleet/presence.rs", app / "src/presence_fixture.rs")
with lib.open("a") as library:
    library.write("\npub mod presence_fixture;\n")
hook = "if let Some(auth) = config.authentication {"
if main.read_text().count(hook) != 1:
    raise ValueError("generated native server has no unique authentication setup")
main.write_text(main.read_text().replace(hook, 'db = fleet::presence_fixture::install(db);\n    ' + hook))

(app / "trail.json").write_text('{"access":true,"reads":true,"by":{"app.Robot":"value","app.Cell":"fields"},"downloads":["/app.RobotService/ExportRobot"]}\n')

# The external replica fixture can revoke a topic while both listeners are idle.
copyfile(repo / "tests/fleet/notification-policy.rs", app / "src/notification_policy_fixture.rs")
main.write_text("mod notification_policy_fixture;\n" + main.read_text().replace(point, """let store = if let Some(path) = std::env::var_os("FLEET_TEST_TOPIC_POLICY") {
        store.with_notification_policy(notification_policy_fixture::File(path.into()))
    } else { store };
    """ + point))

main.write_text(main.read_text().replace("    if let Some(rate) = config.rate {","    db=routes::policy(db)?;\n    if let Some(rate) = config.rate {"))
# A deployment that keeps its files in a bucket hands the store in where the starter reads
# `assets` (README, Files): here the bucket FLEET_S3 names, when it names one.
main = app / "src/main.rs"
source = main.read_text()
needle = "config.assets.store_in(Some(paydirt_store::files_connector(&url))).await?;"
assert needle in source
main.write_text(source.replace(needle, """match std::env::var("FLEET_S3") {
        Ok(endpoint) => {
            use paydirt::asset::flob::{Credentials, S3Config, S3Stores};
            let s3 = S3Stores::new(S3Config {
                endpoint,
                bucket: "files".into(),
                path_style: true,
                credentials: Some(std::sync::Arc::new(Credentials { access_key_id: "id".into(), secret_access_key: "secret".into(), ..Default::default() })),
                ..Default::default()
            })?;
            Some(config.assets.on(std::sync::Arc::new(s3))?)
        }
        Err(_) => """ + needle.rstrip(";") + """,
    };"""))
