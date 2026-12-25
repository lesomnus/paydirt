#![cfg(feature = "client")]
//! payday's SpiceDB cases (`internal/apptest/cmd/spicedb_test.go` and
//! `spicedb_schema_test.go`): the SpiceDB adapter under this app's whole
//! served stack, against a running SpiceDB. A request goes through
//! authentication, the gate, the wall and the store's decisions, to a Guard
//! made by `transport::relations` with this app's own name table, to the
//! adapter (`paydirt_store::relation::spicedb`), to the engine, and back. The
//! adapter's own tests prove it against a fake; what only this proves is that
//! what this app asks and what the engine's schema answers meet.
//!
//! The engine is `spicedb serve-testing`, at the `host:port` PDTEST_SPICEDB
//! names -- `scripts/spicedb.sh start` starts one. Without it every case is
//! skipped, except in CI, where that fails. Each case presents a bearer token
//! of its own, and that server keeps a datastore for each token, so each
//! writes its schema (`spicedb.zed`) and its tuples into a SpiceDB nobody else
//! sees. The tuples are written here, through the engine's own client, as an
//! app writes them: the adapter and the store write none.
//!
//! What is said of a refusal is the Guard's words, the only ones a caller can
//! tell answers apart by: UNREAD for a refused read, REFUSED for a refused
//! write.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa_reflect::DescriptorPool;
use connectrpc::{
    ConnectError,
    client::{ClientConfig, HttpClient},
};
use fleet::{
    proto::payday::WatchRequest,
    router,
    services::{
        app::{CellServiceClient, HolderServiceClient, ReadingServiceClient, RobotServiceClient, TenantServiceClient},
        payday::ResourceServiceClient,
    },
    transport::{
        self, Database, MODEL, POLICIES,
        presence::{Authentication, Lease, Person},
    },
};
use futures_util::{future::BoxFuture, stream::BoxStream};
use paydirt_store::{
    Call, Frame, Scope,
    relation::{
        Failed, Guard, Item, Names, Options, REFUSED, UNREAD,
        spicedb::{
            self, Adapter, Consistency,
            proto::authzed::api::v1::{
                CheckBulkPermissionsRequest, CheckBulkPermissionsResponse, LookupResourcesRequest,
                LookupResourcesResponse, ObjectReference, Relationship, RelationshipUpdate, SubjectReference,
                WriteRelationshipsRequest, WriteSchemaRequest, relationship_update::Operation,
            },
            services::authzed::api::v1::{PermissionsServiceClient, SchemaServiceClient},
        },
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

/// This app's schema in the engine's names, as `Names` gives them with
/// nothing overridden: what an app writes to its engine before it installs
/// the adapter. It defines every entity a pattern may select, and not only
/// the ones these cases decide: the walk (coverage.rs) decides `*.*`, and an
/// item of a type the schema lacks fails the whole call Unavailable rather
/// than answer no.
const SCHEMA: &str = include_str!("spicedb.zed");
const DESCRIPTORS: &[u8] = include_bytes!("../generated/storage/descriptors.binpb");

/// The entities the Guard decides here: a set and the rows in it, and a row
/// that hangs from one of those. The tenant and the holder are not among
/// them, so that authentication, which reads a holder, is what it is with no
/// engine at all.
const ENTITIES: [&str; 3] = ["app.Robot", "app.Cell", "app.Reading"];
const ROBOT: u8 = 7;
const CELL: u8 = 10;

// -- the engine --------------------------------------------------------------

/// The SpiceDB PDTEST_SPICEDB names, or none: skipped, unless in CI.
fn address() -> Option<String> {
    match std::env::var("PDTEST_SPICEDB") {
        Ok(v) if !v.is_empty() => Some(v),
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "no SpiceDB: PDTEST_SPICEDB=host:port of `spicedb serve-testing` (scripts/spicedb.sh start)"
            );
            eprintln!("skipped: no SpiceDB; PDTEST_SPICEDB=host:port of `spicedb serve-testing`");
            None
        }
    }
}

/// One case's SpiceDB, with a schema written: its own datastore, by its own
/// token. `kind` is what a default type is in that schema.
struct Engine {
    uri: String,
    token: String,
    kind: Box<dyn Fn(&str) -> String + Send + Sync>,
}

/// A tuple, `type:id#relation@type:id`, in the default types.
type Tuple<'a> = (&'a str, [u8; 16], &'a str, &'a str, [u8; 16]);

fn text(id: [u8; 16]) -> String {
    paydirt::format_id(&id).unwrap()
}

impl Engine {
    async fn new(schema: &str) -> Option<Engine> {
        let uri = format!("http://{}", address()?);
        let token = format!("fleet-{}", hex::encode(paydirt::mint(0)));
        let e = Engine { uri, token, kind: Box::new(|v| v.to_owned()) };
        SchemaServiceClient::new(HttpClient::plaintext_http2_only(), e.config())
            .write_schema(WriteSchemaRequest { schema: schema.into(), ..Default::default() })
            .await
            .expect("the schema was not written");
        Some(e)
    }
    fn config(&self) -> ClientConfig {
        ClientConfig::new(self.uri.parse().unwrap())
            .with_protocol(connectrpc::Protocol::Grpc)
            .with_default_header(
                "authorization",
                http::HeaderValue::from_str(&format!("Bearer {}", self.token)).unwrap(),
            )
    }
    /// The adapter's client of this engine, as an app makes it.
    fn client(&self) -> Arc<dyn spicedb::Client> {
        Arc::new(spicedb::connect(&self.uri, Some(&self.token)).unwrap())
    }
    async fn update(&self, op: Operation, ts: &[Tuple<'_>]) {
        let object = |t: &str, id: [u8; 16]| ObjectReference {
            object_type: (self.kind)(t),
            object_id: text(id),
            ..Default::default()
        };
        let updates = ts
            .iter()
            .map(|(r, id, rel, s, sid)| RelationshipUpdate {
                operation: op.into(),
                relationship: Relationship {
                    resource: object(r, *id).into(),
                    relation: (*rel).into(),
                    subject: SubjectReference { object: object(s, *sid).into(), ..Default::default() }.into(),
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            })
            .collect();
        PermissionsServiceClient::new(HttpClient::plaintext_http2_only(), self.config())
            .write_relationships(WriteRelationshipsRequest { updates, ..Default::default() })
            .await
            .expect("the tuples were not written");
    }
    async fn write(&self, ts: &[Tuple<'_>]) {
        self.update(Operation::OPERATION_TOUCH, ts).await
    }
    async fn remove(&self, ts: &[Tuple<'_>]) {
        self.update(Operation::OPERATION_DELETE, ts).await
    }
}

/// The adapter's client, counted: how many items each CheckBulkPermissions
/// carried, and how many LookupResources were asked -- the engine's round
/// trips, which is what a claim about cost is about. What it forwards to can
/// be swapped under a running app.
struct Counted {
    to: RwLock<Arc<dyn spicedb::Client>>,
    checks: Mutex<Vec<usize>>,
    lookups: Mutex<usize>,
}
impl Counted {
    fn new(to: Arc<dyn spicedb::Client>) -> Arc<Self> {
        Arc::new(Self { to: RwLock::new(to), checks: Mutex::default(), lookups: Mutex::default() })
    }
    /// What was asked since the last take, which it forgets.
    fn take(&self) -> (Vec<usize>, usize) {
        (
            std::mem::take(&mut self.checks.lock().unwrap()),
            std::mem::take(&mut self.lookups.lock().unwrap()),
        )
    }
}
impl spicedb::Client for Counted {
    fn check_bulk_permissions(
        &self,
        request: CheckBulkPermissionsRequest,
    ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>> {
        self.checks.lock().unwrap().push(request.items.len());
        let to = self.to.read().unwrap().clone();
        Box::pin(async move { to.check_bulk_permissions(request).await })
    }
    fn lookup_resources(
        &self,
        request: LookupResourcesRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>> {
        *self.lookups.lock().unwrap() += 1;
        let to = self.to.read().unwrap().clone();
        Box::pin(async move { to.lookup_resources(request).await })
    }
}

fn names() -> Names {
    Names::from_storage(MODEL, POLICIES).unwrap()
}

/// The adapter with nothing overridden: the names this app has, as an app
/// that says nothing has them.
fn defaults() -> spicedb::Options {
    spicedb::Options { names: names(), ..Default::default() }
}

/// How an app installs the adapter, and nothing else: whatever refuses to
/// start here refuses to start an app.
fn relations(c: Arc<dyn spicedb::Client>, o: spicedb::Options, mut ro: Options) -> Result<Guard, String> {
    if ro.entities.is_empty() {
        ro.entities = ENTITIES.map(String::from).to_vec();
    }
    let adapter = Adapter::new(c, o).map_err(|e| e.0)?;
    transport::relations(Arc::new(adapter), ro).map_err(|e| format!("{e:?}"))
}

// -- the app -----------------------------------------------------------------

fn key(id: [u8; 16]) -> Value {
    json!({"id": STANDARD.encode(id)})
}
fn id_of(v: &Value) -> [u8; 16] {
    STANDARD.decode(v.as_str().unwrap()).unwrap().try_into().unwrap()
}

/// What a caller is answered: the message, or the error's code and words.
#[derive(Clone, Debug, PartialEq)]
enum Answer {
    Ok(Value),
    Err(connectrpc::ErrorCode, String, String),
}
impl Answer {
    fn code(&self) -> Option<connectrpc::ErrorCode> {
        match self {
            Answer::Ok(_) => None,
            Answer::Err(c, ..) => Some(c.clone()),
        }
    }
    fn ok(&self) -> &Value {
        match self {
            Answer::Ok(v) => v,
            Answer::Err(..) => panic!("{self:?} is not an answer"),
        }
    }
}
fn answer<T: serde::Serialize>(r: Result<T, ConnectError>) -> Answer {
    match r {
        Ok(v) => Answer::Ok(serde_json::to_value(v).unwrap()),
        Err(e) => Answer::Err(e.code, e.message.unwrap_or_default(), format!("{:?}", e.details)),
    }
}

/// `$c.$m` asked `$req`, a request in its JSON.
macro_rules! ask {
    ($c:expr, $m:ident, $req:expr) => {
        answer($c.$m(serde_json::from_value($req).unwrap()).await.map(|v| v.into_owned()))
    };
}

/// Fails unless `a` is a refused read, exactly: the code, the words, and
/// nothing more.
#[track_caller]
fn unread(a: &Answer, why: &str) {
    assert_eq!(
        a,
        &Answer::Err(connectrpc::ErrorCode::PermissionDenied, UNREAD.into(), "[]".into()),
        "{why}: not a refused read"
    );
}
/// Fails unless `a` is a refused write, exactly.
#[track_caller]
fn unwritten(a: &Answer, why: &str) {
    assert_eq!(
        a,
        &Answer::Err(connectrpc::ErrorCode::PermissionDenied, REFUSED.into(), "[]".into()),
        "{why}: not a refused write"
    );
}
#[track_caller]
fn code(a: &Answer, want: connectrpc::ErrorCode, why: &str) {
    assert_eq!(a.code(), Some(want), "{why}: {a:?}");
}

/// Clients of the served app, as one caller.
struct Client {
    robots: RobotServiceClient<Transport>,
    cells: CellServiceClient<Transport>,
    holders: HolderServiceClient<Transport>,
    readings: ReadingServiceClient<Transport>,
    tenants: TenantServiceClient<Transport>,
    resources: ResourceServiceClient<Transport>,
}

/// acme with a cell, a second cell and a robot in the first, and holders in
/// each role the schema has:
///
/// ```text
/// owner     owns the robot
/// viewer    views the cell, so reads what is in it
/// operator  operates the cell: adds robots to it, patches them
/// stranger  has nothing
/// admin     the tenant's admin
/// ```
struct World {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    cell: [u8; 16],
    other: [u8; 16],
    robot: [u8; 16],
    holders: BTreeMap<&'static str, [u8; 16]>,
    engine: Engine,
}

impl World {
    /// A world told to `engine`. Its rows are made beneath the servers, as a
    /// deployment's own work is: the engine is told of them here.
    async fn new(engine: Engine) -> World {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let tenant = paydirt_test::id(1, 300);
        let mut w = World {
            fixture,
            tenant,
            cell: [0; 16],
            other: [0; 16],
            robot: [0; 16],
            holders: BTreeMap::new(),
            engine,
        };
        w.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
            .unwrap();
        for who in ["owner", "viewer", "operator", "stranger", "admin", "device"] {
            let id = w.holder_in(tenant, who);
            w.holders.insert(who, id);
        }
        w.cell = w.cell_in(tenant, "bay");
        w.other = w.cell_in(tenant, "hall");
        w.robot = w.robot_in(tenant, Some(w.cell), "arm");
        let (t, h) = (w.tenant, |v: &str| w.holders[v]);
        w.engine
            .write(&[
                ("tenant", t, "admin", "holder", h("admin")),
                ("cell", w.cell, "tenant", "tenant", t),
                ("cell", w.other, "tenant", "tenant", t),
                ("robot", w.robot, "cell", "cell", w.cell),
                ("robot", w.robot, "owner", "holder", h("owner")),
                ("cell", w.cell, "viewer", "holder", h("viewer")),
                ("cell", w.cell, "operator", "holder", h("operator")),
            ])
            .await;
        w
    }
    fn h(&self, who: &str) -> [u8; 16] {
        self.holders[who]
    }

    fn under(&self, tenant: [u8; 16], entity: &str, method: &str, request: Value) -> Result<Value, String> {
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .call(&Scope::Tenant(tenant.to_vec()), Call { entity: entity.into(), method: method.into(), request })
            .map_err(|e| format!("{entity}.{method}: {e:?}"))
    }
    fn added(&self, tenant: [u8; 16], entity: &str, request: Value) -> [u8; 16] {
        id_of(&self.under(tenant, entity, "Add", request).unwrap()["id"])
    }
    fn holder_in(&self, tenant: [u8; 16], alias: &str) -> [u8; 16] {
        self.added(tenant, "app.Holder", json!({"tenant":key(tenant),"alias":alias}))
    }
    fn cell_in(&self, tenant: [u8; 16], alias: &str) -> [u8; 16] {
        self.added(tenant, "app.Cell", json!({"tenant":key(tenant),"alias":alias}))
    }
    /// A robot of `tenant`, in `cell` when there is one.
    fn robot_in(&self, tenant: [u8; 16], cell: Option<[u8; 16]>, alias: &str) -> [u8; 16] {
        let mut req = json!({"tenant":key(tenant),"alias":alias});
        if let Some(c) = cell {
            req["cell"] = key(c);
        }
        self.added(tenant, "app.Robot", req)
    }
    fn reading(&self, robot: [u8; 16]) -> [u8; 16] {
        self.added(self.tenant, "app.Reading", json!({"robot":key(robot),"celsius":21}))
    }
    /// A second tenant, "other", which nobody here is a member of.
    fn outside(&self) -> [u8; 16] {
        let other = paydirt_test::id(1, 301);
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(other),"alias":"other"}))])
            .unwrap();
        other
    }

    /// The robot as it is stored, beneath the servers.
    fn stored(&self, id: [u8; 16]) -> Value {
        self.under(self.tenant, "app.Robot", "Get", json!({"ref":key(id)})).unwrap()
    }
    fn keeper(&self, id: [u8; 16]) -> String {
        self.stored(id)["keeper"].as_str().unwrap_or_default().to_owned()
    }
    fn cell_of(&self, id: [u8; 16]) -> Option<[u8; 16]> {
        let v = &self.stored(id)["cell"];
        (!v.is_null()).then(|| id_of(&v["id"]))
    }
    /// How many rows the database holds, of every table.
    fn rows(&self) -> usize {
        self.fixture.rows()
    }

    /// The app served with the adapter on `o` installed, over `c` counted.
    fn serve(&self, c: Arc<dyn spicedb::Client>, o: spicedb::Options, ro: Options) -> Served {
        let counted = Counted::new(c);
        let guard = relations(counted.clone(), o, ro).unwrap();
        self.serve_guard(guard, counted)
    }
    fn serve_guard(&self, guard: Guard, counted: Arc<Counted>) -> Served {
        let store = fleet::resource::record(self.fixture.store(MODEL, POLICIES).unwrap()).unwrap();
        let mut principals = serde_json::Map::new();
        for (who, id) in &self.holders {
            principals.insert(
                (*who).into(),
                json!({"tenant":hex::encode(self.tenant),"actor":hex::encode(id)}),
            );
        }
        let person = self.holders.clone();
        let tenant = self.tenant;
        let base = Database::from_store(store, &Value::Object(principals).to_string())
            .unwrap()
            .allow_general_writes(true)
            // A device calling for a person (`payday-presence: asked:<who>`),
            // or by the person's delegation (`delegated:<who>`).
            .with_presence(move |claim| {
                let (delegated, who) = match claim.reference.split_once(':') {
                    Some(("asked", who)) => (false, who),
                    Some(("delegated", who)) => (true, who),
                    _ => return Err(ConnectError::permission_denied("no such presence")),
                };
                let Some(p) = person.get(who) else {
                    return Err(ConnectError::permission_denied("no such person"));
                };
                let mut frame = claim.caller.clone();
                frame.actor = Some(p.to_vec());
                frame.tenant = tenant.to_vec();
                frame.tenants = None;
                Ok(Person {
                    frame,
                    name: None,
                    methods: None,
                    authentication: Authentication { method: "presence".into(), at: None },
                    lease: Lease { until: chrono::Utc::now() + chrono::TimeDelta::minutes(5), active: Arc::new(|| true) },
                    delegated,
                    covers: delegated.then(|| vec!["/app.RobotService/*".to_owned()]),
                })
            });
        let (transport, config) = paydirt_test::client(router(base.clone().with_relations(guard.clone()), "spicedb".into()));
        let (ungated, _) = paydirt_test::client(router(base, "spicedb".into()));
        Served { transport, ungated, config, guard, counted, persons: self.holders.clone() }
    }
}

/// The served app: its transport and the Guard and the counted client it
/// asks through, and an ungated server of the same store, which a write the
/// resource stream sees goes through.
struct Served {
    transport: Transport,
    ungated: Transport,
    config: ClientConfig,
    guard: Guard,
    counted: Arc<Counted>,
    persons: BTreeMap<&'static str, [u8; 16]>,
}
impl Served {
    fn client(&self, t: &Transport, headers: &[(&str, String)]) -> Client {
        let mut config = self.config.clone();
        for (k, v) in headers {
            config = config.with_default_header(*k, http::HeaderValue::from_str(v).unwrap());
        }
        Client {
            robots: RobotServiceClient::new(t.clone(), config.clone()),
            cells: CellServiceClient::new(t.clone(), config.clone()),
            holders: HolderServiceClient::new(t.clone(), config.clone()),
            readings: ReadingServiceClient::new(t.clone(), config.clone()),
            tenants: TenantServiceClient::new(t.clone(), config.clone()),
            resources: ResourceServiceClient::new(t.clone(), config),
        }
    }
    /// A call from the holder of that alias, over the served stack.
    fn of(&self, who: &str) -> Client {
        self.client(&self.transport, &[("authorization", format!("Bearer {who}"))])
    }
    /// A call of the device for `person`, delegated or not.
    fn represented(&self, person: &str, delegated: bool) -> Client {
        let kind = if delegated { "delegated" } else { "asked" };
        self.client(
            &self.transport,
            &[
                ("authorization", "Bearer device".into()),
                ("payday-presence", format!("{kind}:{person}")),
                ("payday-subject", hex::encode(self.persons[person])),
            ],
        )
    }
    /// The same store, with no Guard.
    fn ungated(&self, who: &str) -> Client {
        self.client(&self.ungated, &[("authorization", format!("Bearer {who}"))])
    }
}

async fn get(c: &Client, id: [u8; 16]) -> Answer {
    ask!(c.robots, get, json!({"ref":key(id)}))
}
/// Writes `keeper` into the robot, which nothing else here writes, so
/// [World::keeper] says whether it was written.
async fn patch(c: &Client, id: [u8; 16], keeper: &str) -> Answer {
    ask!(c.robots, patch, json!({"ref":key(id),"keeper":keeper,"dateUpdatedForce":true}))
}
async fn erase(c: &Client, id: [u8; 16]) -> Answer {
    ask!(c.robots, erase, key(id))
}
async fn add(c: &Client, tenant: [u8; 16], cell: Option<[u8; 16]>, alias: &str) -> Answer {
    let mut req = json!({"tenant":key(tenant),"alias":alias});
    if let Some(c) = cell {
        req["cell"] = key(c);
    }
    ask!(c.robots, add, req)
}

/// Every robot a List answers the caller, page by page at `size`, and how
/// many pages that took.
async fn listed(c: &Client, size: u32) -> (Vec<[u8; 16]>, usize) {
    let (mut ids, mut pages, mut after) = (Vec::new(), 0, String::new());
    loop {
        let a = ask!(c.robots, list, json!({"size":size,"after":after}));
        pages += 1;
        for v in a.ok()["items"].as_array().into_iter().flatten() {
            ids.push(id_of(&v["id"]));
        }
        after = a.ok()["next"].as_str().unwrap_or_default().to_owned();
        if after.is_empty() {
            return (ids, pages);
        }
        assert!(pages < 100, "a List that never ends");
    }
}

/// The world in a fresh engine with this schema, or a skip.
macro_rules! world {
    () => {
        world!(SCHEMA)
    };
    ($schema:expr) => {{
        let Some(e) = Engine::new($schema).await else { return };
        World::new(e).await
    }};
}

// -- the cases ---------------------------------------------------------------

/// TestSpiceDBAllowsAndRefusesThroughTheServedStack: a holder the engine has
/// a tuple for reads and writes the row; one it has none for is refused the
/// read by key, in the read's words, and is not shown it in a List; one that
/// may read and not write is refused the write in the write's words, and
/// nothing is written. Each call is one CheckBulkPermissions, however many
/// questions it carries.
#[tokio::test]
async fn spicedb_allows_and_refuses_through_the_served_stack() {
    let w = world!();
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    s.counted.take();

    let a = get(&s.of("owner"), w.robot).await;
    assert_eq!(a.ok()["alias"], "arm");
    assert_eq!(s.counted.take().0, [1], "a Get is one request of one question");

    assert!(patch(&s.of("owner"), w.robot, "the owner").await.code().is_none());
    assert_eq!(w.keeper(w.robot), "the owner");
    assert_eq!(s.counted.take().0.len(), 1, "a Patch is one request, its read and its write in it");

    unread(&get(&s.of("stranger"), w.robot).await, "a stranger");
    unread(&get(&s.of("stranger"), paydirt::mint(ROBOT)).await, "a key of no row is answered as a refused one");
    unread(
        &patch(&s.of("stranger"), w.robot, "the stranger").await,
        "a write of a row the caller may not read is refused as the read",
    );
    assert_eq!(w.keeper(w.robot), "the owner");

    assert!(listed(&s.of("stranger"), 10).await.0.is_empty());
    assert_eq!(listed(&s.of("owner"), 10).await.0, [w.robot]);

    // The viewer reads through the cell, and may not write.
    assert!(get(&s.of("viewer"), w.robot).await.code().is_none());
    unwritten(&patch(&s.of("viewer"), w.robot, "the viewer").await, "a viewer's Patch");
    assert_eq!(w.keeper(w.robot), "the owner");
    unwritten(&erase(&s.of("viewer"), w.robot).await, "a viewer's Erase");
    assert!(w.under(w.tenant, "app.Robot", "Get", json!({"ref":key(w.robot)})).is_ok(), "erased");
}

/// TestSpiceDBInheritsThroughParents: what a holder may do to a cell it may
/// do to the robots in it, and what it may do to a robot, to the readings
/// hanging from it -- the schema's arrows, followed by the engine and asked
/// of by the rows' own types.
#[tokio::test]
async fn spicedb_inherits_through_parents() {
    let w = world!();
    let more = w.robot_in(w.tenant, Some(w.cell), "leg");
    let elsewhere = w.robot_in(w.tenant, Some(w.other), "wheel");
    w.engine
        .write(&[("robot", more, "cell", "cell", w.cell), ("robot", elsewhere, "cell", "cell", w.other)])
        .await;
    let s = w.serve(w.engine.client(), defaults(), Options::default());

    for id in [w.robot, more] {
        assert!(get(&s.of("operator"), id).await.code().is_none(), "an operator of its cell");
        assert!(patch(&s.of("operator"), id, "the operator").await.code().is_none());
    }
    unread(&get(&s.of("operator"), elsewhere).await, "a robot in a cell the operator has nothing to do with");
    unread(&get(&s.of("owner"), more).await, "owning one robot in a cell is nothing to another");

    // The admin of the tenant, two hops up: tenant -> cell -> robot.
    assert!(get(&s.of("admin"), elsewhere).await.code().is_none());

    let reading = w.reading(w.robot);
    w.engine.write(&[("reading", reading, "robot", "robot", w.robot)]).await;
    let get_reading = async |c: &Client| ask!(c.readings, get, json!({"ref":key(reading)}));
    let patch_reading = async |c: &Client, v: f64| ask!(c.readings, patch, json!({"ref":key(reading),"celsius":v}));
    assert!(get_reading(&s.of("owner")).await.code().is_none(), "the robot's owner");
    assert!(get_reading(&s.of("viewer")).await.code().is_none(), "the viewer of the robot's cell, two hops up");
    unread(&get_reading(&s.of("stranger")).await, "a stranger's reading");
    assert!(patch_reading(&s.of("owner"), 30.0).await.code().is_none());
    unwritten(&patch_reading(&s.of("viewer"), 40.0).await, "a viewer's Patch of a reading");
    let v = w.under(w.tenant, "app.Reading", "Get", json!({"ref":key(reading)})).unwrap();
    assert_eq!(v["celsius"], 30.0);
}

/// TestSpiceDBListsExactlyWhatGetAllows: an open List is the set the engine
/// says the caller may read and nothing else, paged to its end over more
/// rows than a page, one LookupResources a page; every row it lists a Get
/// allows, and every row a Get allows it lists. A caller who may read more
/// than the Guard's bound is refused the List rather than shown part of it.
#[tokio::test]
async fn spicedb_lists_exactly_what_get_allows() {
    let w = world!();
    let mut readable = vec![w.robot];
    let mut all = vec![w.robot];
    for i in 0..8 {
        let id = w.robot_in(w.tenant, Some(w.cell), &format!("in-{}", (b'a' + i) as char));
        w.engine.write(&[("robot", id, "cell", "cell", w.cell)]).await;
        readable.push(id);
        all.push(id);
    }
    for i in 0..3 {
        let id = w.robot_in(w.tenant, Some(w.other), &format!("out-{}", (b'a' + i) as char));
        w.engine.write(&[("robot", id, "cell", "cell", w.other)]).await;
        all.push(id);
    }
    for i in 0..2 {
        all.push(w.robot_in(w.tenant, None, &format!("loose-{}", (b'a' + i) as char)));
    }
    // Owned outright and in the other cell: listed by the one tuple.
    let owned = all[all.len() - 3];
    w.engine.write(&[("robot", owned, "owner", "holder", w.h("viewer"))]).await;
    readable.push(owned);

    let s = w.serve(w.engine.client(), defaults(), Options::default());
    s.counted.take();
    let (mut ids, pages) = listed(&s.of("viewer"), 4).await;
    let n = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), n, "a row listed twice");
    let mut want = readable.clone();
    want.sort();
    assert_eq!(ids, want);
    assert!(pages > 2, "more rows than a page, so more than one page");
    let (checks, lookups) = s.counted.take();
    assert_eq!(lookups, pages, "one lookup a page");
    assert!(checks.is_empty(), "an open List asks no Check: {checks:?}");

    for id in &all {
        let a = get(&s.of("viewer"), *id).await;
        if readable.contains(id) {
            assert!(a.code().is_none(), "listed, and its Get refused: {a:?}");
        } else {
            unread(&a, "not listed, and its Get allowed");
        }
    }

    // And more than the bound is refused, not cut short.
    let s = w.serve(w.engine.client(), defaults(), Options { most: readable.len() - 1, ..Default::default() });
    code(&ask!(s.of("viewer").robots, list, json!({"size":4})), connectrpc::ErrorCode::FailedPrecondition, "over the bound");
    assert_eq!(listed(&s.of("owner"), 4).await.0, [w.robot], "a caller under the bound is listed as before");
}

/// TestSpiceDBDecidesAddsAndMovesByTheParent, through the generated RPCs: a
/// robot added in a cell is `add_robot` on the cell, and in no cell on the
/// tenant; one added in a cell that does not exist, or in another tenant's
/// cell, is refused and nothing is written; a Patch moving one is
/// `add_robot` on the cell it moves to; and a reading added to a robot is
/// `add_reading` on the robot.
#[tokio::test]
async fn spicedb_decides_adds_and_moves_by_the_parent() {
    let w = world!();
    let s = w.serve(w.engine.client(), defaults(), Options::default());

    s.counted.take();
    let a = add(&s.of("operator"), w.tenant, Some(w.cell), "added").await;
    let id = id_of(&a.ok()["id"]);
    assert_eq!(w.cell_of(id), Some(w.cell), "in the cell it named");
    // Two Guard calls, each one request: the gate reads the cell the Add
    // names through the store's Get, and then the store asks the Add.
    assert_eq!(s.counted.take().0, [1, 1]);

    let n = w.rows();
    unwritten(&add(&s.of("viewer"), w.tenant, Some(w.cell), "viewed").await, "a viewer adds nothing");
    unwritten(
        &add(&s.of("operator"), w.tenant, None, "loose").await,
        "an operator of a cell is no admin of the tenant",
    );
    assert_eq!(w.rows(), n);

    assert!(add(&s.of("admin"), w.tenant, None, "loose").await.code().is_none(), "in no cell, the tenant's admin");

    // In a cell there is not. The engine is told of it, so that what refuses
    // it is not the engine: the wall finds no cell, and does not fall
    // through to the tenant the admin may add under.
    let absent = paydirt::mint(CELL);
    w.engine
        .write(&[("cell", absent, "tenant", "tenant", w.tenant), ("cell", absent, "operator", "holder", w.h("admin"))])
        .await;
    let n = w.rows();
    code(&add(&s.of("admin"), w.tenant, Some(absent), "nowhere").await, connectrpc::ErrorCode::NotFound, "a cell there is not");
    // And untold, the engine refuses its read first.
    unread(&add(&s.of("admin"), w.tenant, Some(paydirt::mint(CELL)), "nowhere").await, "a cell untold");
    assert_eq!(w.rows(), n);

    // In another tenant's cell: the wall's answer, though the engine would
    // allow it.
    let outside = w.outside();
    let theirs = w.cell_in(outside, "theirs");
    w.engine.write(&[("cell", theirs, "operator", "holder", w.h("operator"))]).await;
    let n = w.rows();
    code(&add(&s.of("operator"), w.tenant, Some(theirs), "trespass").await, connectrpc::ErrorCode::NotFound, "another tenant's cell");
    assert_eq!(w.rows(), n);

    // And a move by where it goes: the owner may patch the robot, and has
    // no say over the other cell until it operates it.
    let mv = async |c: &Client, cell: [u8; 16]| {
        ask!(c.robots, patch, json!({"ref":key(w.robot),"cell":key(cell),"dateUpdatedForce":true}))
    };
    w.engine.write(&[("cell", w.other, "viewer", "holder", w.h("owner"))]).await;
    unwritten(&mv(&s.of("owner"), w.other).await, "a move into a cell the owner views");
    assert_eq!(w.cell_of(w.robot), Some(w.cell));
    w.engine.write(&[("cell", w.other, "operator", "holder", w.h("owner"))]).await;
    assert!(mv(&s.of("owner"), w.other).await.code().is_none());
    assert_eq!(w.cell_of(w.robot), Some(w.other));

    // And a reading by its robot.
    let on = async |c: &Client| ask!(c.readings, add, json!({"robot":key(w.robot),"celsius":20}));
    let n = w.rows();
    unwritten(&on(&s.of("viewer")).await, "reading a robot is not adding to it");
    assert_eq!(w.rows(), n);
    assert!(on(&s.of("owner")).await.code().is_none());
    assert!(w.rows() > n);
}

/// TestSpiceDBDecidesTakingARobotOutOfItsCellByTheRobot, through the
/// generated RPCs: a Patch that clears the robot's cell, and an Apply whose
/// document removes it, are `clear_cell` on the robot beside its `patch`.
/// Its owner, who may patch it, may not take it out, and nothing is written;
/// an operator of its cell may, and so may the tenant's admin. A schema
/// without `clear_cell` closes such a write Unavailable, and leaves a Patch
/// that clears nothing as it was.
#[tokio::test]
async fn spicedb_decides_taking_a_robot_out_of_its_cell_by_the_robot() {
    let w = world!();
    w.engine.write(&[("robot", w.robot, "tenant", "tenant", w.tenant)]).await;
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    let back = || {
        w.under(w.tenant, "app.Robot", "Patch", json!({"ref":key(w.robot),"cell":key(w.cell),"dateUpdatedForce":true}))
            .unwrap();
    };
    let take = async |verb: &str, c: &Client| match verb {
        "Patch" => ask!(c.robots, patch, json!({"ref":key(w.robot),"cellNull":true,"dateUpdatedForce":true})),
        _ => ask!(
            c.robots,
            apply,
            json!({"ref":key(w.robot),"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"cell"}}}]},"remove":{}}]}}})
        ),
    };
    for verb in ["Patch", "Apply"] {
        assert!(patch(&s.of("owner"), w.robot, "the owner").await.code().is_none(), "{verb}: the owner may patch it");
        unwritten(&take(verb, &s.of("owner")).await, "and not take it out of its cell");
        assert_eq!(w.cell_of(w.robot), Some(w.cell));

        s.counted.take();
        let a = take(verb, &s.of("operator")).await;
        assert!(a.code().is_none(), "{verb}: an operator of its cell: {a:?}");
        assert_eq!(w.cell_of(w.robot), None, "taken out of its cell");
        let (checks, _) = s.counted.take();
        assert!(checks.contains(&3), "{verb}: the read, the patch and the clear, in one request: {checks:?}");
        back();

        assert!(take(verb, &s.of("admin")).await.code().is_none(), "{verb}: an admin of its tenant");
        assert_eq!(w.cell_of(w.robot), None);
        back();
    }

    // And a schema without clear_cell.
    let lacking = SCHEMA.replace("\tpermission clear_cell = cell->operator + tenant->admin\n", "");
    assert_ne!(lacking, SCHEMA);
    let w = world!(&lacking);
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    for verb in ["Patch", "Apply"] {
        let take = async |c: &Client| match verb {
            "Patch" => ask!(c.robots, patch, json!({"ref":key(w.robot),"cellNull":true,"dateUpdatedForce":true})),
            _ => ask!(
                c.robots,
                apply,
                json!({"ref":key(w.robot),"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"cell"}}}]},"remove":{}}]}}})
            ),
        };
        code(&take(&s.of("operator")).await, connectrpc::ErrorCode::Unavailable, verb);
        assert_eq!(w.cell_of(w.robot), Some(w.cell));
    }
    assert!(
        patch(&s.of("operator"), w.robot, "the operator").await.code().is_none(),
        "a Patch that clears nothing"
    );
}

/// TestSpiceDBSeesARevocationOnTheNextRequest: under the default consistency
/// a tuple deleted is seen by the very next request, a read's and a write's,
/// many times over -- a stale answer is a race, and one try may miss it.
/// Read at MinimizeLatency, what the next read says is the engine's timing,
/// and is said rather than asserted; a write is never asked that way.
#[tokio::test]
async fn spicedb_sees_a_revocation_on_the_next_request() {
    let w = world!();
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    let stranger = w.h("stranger");
    let viewing: Tuple = ("cell", w.cell, "viewer", "holder", stranger);
    let operating: Tuple = ("cell", w.cell, "operator", "holder", stranger);

    for i in 0..10 {
        w.engine.write(&[viewing, operating]).await;
        assert!(get(&s.of("stranger"), w.robot).await.code().is_none(), "round {i}");
        assert!(patch(&s.of("stranger"), w.robot, "kept").await.code().is_none(), "round {i}");

        w.engine.remove(&[operating]).await;
        assert!(patch(&s.of("owner"), w.robot, "the owner").await.code().is_none());
        unwritten(&patch(&s.of("stranger"), w.robot, "revoked").await, &format!("round {i}: a revoked write"));
        assert_eq!(w.keeper(w.robot), "the owner");

        w.engine.remove(&[viewing]).await;
        unread(&get(&s.of("stranger"), w.robot).await, &format!("round {i}: a revoked read"));
        assert!(listed(&s.of("stranger"), 10).await.0.is_empty(), "round {i}: a revoked List");
    }

    // Minimizing latency. A read may be answered from before the grant as
    // well as from before the revocation, so both are counted. A Patch is one
    // request with its read in it, and a request with a write in it is fully
    // consistent: it sees each change at once, either way.
    let s = w.serve(
        w.engine.client(),
        spicedb::Options { reads: Consistency::MinimizeLatency, ..defaults() },
        Options::default(),
    );
    let (mut stale_yes, mut stale_no) = (0, 0);
    for i in 0..10 {
        w.engine.write(&[viewing, operating]).await;
        if get(&s.of("stranger"), w.robot).await.code().is_some() {
            stale_no += 1;
        }
        let a = patch(&s.of("stranger"), w.robot, "granted").await;
        assert!(a.code().is_none(), "round {i}: a write right after the grant: {a:?}");

        w.engine.remove(&[viewing, operating]).await;
        if get(&s.of("stranger"), w.robot).await.code().is_none() {
            stale_yes += 1;
        }
        assert!(patch(&s.of("owner"), w.robot, "the owner").await.code().is_none());
        unread(&patch(&s.of("stranger"), w.robot, "stale").await, &format!("round {i}: a write right after the revocation"));
        assert_eq!(w.keeper(w.robot), "the owner");
    }
    eprintln!(
        "minimize_latency, in 10 rounds: a Get right after the grant refused {stale_no} times, one right after the revocation allowed {stale_yes} times"
    );
}

/// TestSpiceDBComesAfterTheWall: a tuple that grants a holder of acme a robot
/// of another tenant shows it nothing. The engine allows the read, so a Get
/// by key is the wall's NotFound, a write the same and unwritten; and no List
/// shows it, though the engine lists it.
#[tokio::test]
async fn spicedb_comes_after_the_wall() {
    let w = world!();
    let outside = w.outside();
    let cell = w.cell_in(outside, "theirs");
    let theirs = w.robot_in(outside, Some(cell), "theirs");
    let owner = w.h("owner");
    w.engine
        .write(&[
            ("cell", cell, "tenant", "tenant", outside),
            ("robot", theirs, "cell", "cell", cell),
            ("robot", theirs, "owner", "holder", owner),
            ("cell", cell, "viewer", "holder", owner),
        ])
        .await;
    let s = w.serve(w.engine.client(), defaults(), Options::default());

    // The engine does allow it, which is what makes the rest mean anything.
    let frame: Frame = serde_json::from_value(json!({
        "tenant": w.tenant.to_vec(), "actor": owner.to_vec(), "action": "/app.RobotService/Get"
    }))
    .unwrap();
    let allowed = s
        .guard
        .check(Some(&frame), "/app.RobotService/Get", "/app.RobotService/Get", &[Item::read("app.Robot", theirs)])
        .await
        .unwrap();
    assert_eq!(allowed, [true]);

    code(&get(&s.of("owner"), theirs).await, connectrpc::ErrorCode::NotFound, "a Get behind the wall");
    code(&patch(&s.of("owner"), theirs, "trespass").await, connectrpc::ErrorCode::NotFound, "a Patch behind the wall");
    let v = w.under(outside, "app.Robot", "Get", json!({"ref":key(theirs)})).unwrap();
    assert_eq!(v["keeper"].as_str().unwrap_or_default(), "");
    code(
        &ask!(s.of("owner").cells, get, json!({"ref":key(cell)})),
        connectrpc::ErrorCode::NotFound,
        "a cell behind the wall",
    );
    assert_eq!(listed(&s.of("owner"), 10).await.0, [w.robot]);
}

/// TestSpiceDBDownClosesOnlyWhatItDecides: with the engine not answering --
/// never there, or gone from under a running app -- every read and write of
/// an entity the Guard decides is Unavailable and nothing is written, while
/// authentication, and the entities it does not decide, answer as they do
/// with no engine at all.
#[tokio::test]
async fn spicedb_down_closes_only_what_it_decides() {
    async fn tried(w: &World, s: &Served, robot: [u8; 16]) {
        use connectrpc::ErrorCode::Unavailable;
        let n = w.rows();
        let owner = s.of("owner");
        code(&get(&owner, robot).await, Unavailable, "Get");
        code(&ask!(owner.robots, list, json!({})), Unavailable, "List");
        code(&patch(&owner, robot, "down").await, Unavailable, "Patch");
        code(&erase(&owner, robot).await, Unavailable, "Erase");
        code(&add(&s.of("admin"), w.tenant, None, "down").await, Unavailable, "Add");
        assert_eq!(w.rows(), n, "a row was written");
        assert_eq!(w.keeper(robot), "", "a robot was written");

        // Authenticated -- the credential read, its holder resolved -- and
        // answered, by entities the engine is not asked about.
        let me = ask!(owner.holders, get, json!({"ref":{"slug":{"tenant":key(w.tenant),"alias":"owner"}}}));
        let me = id_of(&me.ok()["id"]);
        let a = ask!(owner.holders, patch, json!({"ref":key(me),"dateUpdatedForce":true}));
        assert!(a.code().is_none(), "{a:?}");
        let a = ask!(owner.tenants, get, json!({"ref":key(w.tenant)}));
        assert!(a.code().is_none(), "{a:?}");
    }

    // Never there.
    let w = world!();
    let dead = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let gone: Arc<dyn spicedb::Client> = Arc::new(spicedb::connect(&format!("http://{dead}"), None).unwrap());
    let s = w.serve(gone.clone(), defaults(), Options::default());
    tried(&w, &s, w.robot).await;

    // Gone away.
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    assert!(get(&s.of("owner"), w.robot).await.code().is_none(), "answering before");
    *s.counted.to.write().unwrap() = gone;
    tried(&w, &s, w.robot).await;
}

/// TestSpiceDBAsksBothPartiesOfARepresentedCall: a device calling for a
/// person is allowed what both may do, asked in one request; delegated, what
/// the person may.
#[tokio::test]
async fn spicedb_asks_both_parties_of_a_represented_call() {
    let w = world!();
    let s = w.serve(w.engine.client(), defaults(), Options::default());

    s.counted.take();
    unread(&get(&s.represented("owner", false), w.robot).await, "the device may not");
    assert_eq!(s.counted.take().0, [2], "one request, the person's question and the device's");

    assert!(get(&s.represented("owner", true), w.robot).await.code().is_none(), "delegated, the person alone");
    assert_eq!(s.counted.take().0, [1]);
    unread(&get(&s.represented("stranger", true), w.robot).await, "delegated by a person who may not");

    w.engine.write(&[("cell", w.cell, "viewer", "holder", w.h("device"))]).await;
    assert!(get(&s.represented("owner", false), w.robot).await.code().is_none());
    unread(&get(&s.represented("stranger", false), w.robot).await, "the person may not");

    // And a write, by the same rule: the viewer device may read and not patch.
    unwritten(&patch(&s.represented("owner", false), w.robot, "represented").await, "the device may not write");
    assert_eq!(w.keeper(w.robot), "");
    assert!(patch(&s.represented("owner", true), w.robot, "represented").await.code().is_none());
    assert_eq!(w.keeper(w.robot), "represented");
}

/// TestSpiceDBUnderAPrefixAndAType: the same app, with every type under a
/// prefix and the robot's renamed, against a schema written in those names
/// -- and the adapter in the default names against that schema answers
/// nothing, Unavailable, rather than no.
#[tokio::test]
async fn spicedb_under_a_prefix_and_a_type() {
    let sch = SCHEMA
        .replace("definition robot", "definition fleet/bot")
        .replace(": robot", ": fleet/bot")
        .replace("add_robot", "add_bot")
        .replace("definition ", "definition fleet/")
        .replace("definition fleet/fleet/", "definition fleet/")
        .replace(": ", ": fleet/")
        .replace(": fleet/fleet/", ": fleet/");
    let Some(mut e) = Engine::new(&sch).await else { return };
    e.kind = Box::new(|v| format!("fleet/{}", if v == "robot" { "bot" } else { v }));
    let w = World::new(e).await;
    let o = spicedb::Options {
        prefix: "fleet".into(),
        types: [("app.Robot".to_owned(), "bot".to_owned())].into(),
        ..defaults()
    };
    let s = w.serve(w.engine.client(), o, Options::default());

    assert!(get(&s.of("owner"), w.robot).await.code().is_none());
    unread(&get(&s.of("stranger"), w.robot).await, "a stranger");
    assert_eq!(listed(&s.of("viewer"), 10).await.0, [w.robot]);
    let a = add(&s.of("operator"), w.tenant, Some(w.cell), "added").await;
    assert!(a.code().is_none(), "fleet/cell#add_bot: {a:?}");
    let a = ask!(s.of("owner").readings, add, json!({"robot":key(w.robot),"celsius":20}));
    assert!(a.code().is_none(), "fleet/bot#add_reading: {a:?}");

    let s = w.serve(w.engine.client(), defaults(), Options::default());
    code(&get(&s.of("owner"), w.robot).await, connectrpc::ErrorCode::Unavailable, "the default names");
}

/// A client nothing asks: an app that refuses to start has sent nothing.
struct Never;
impl spicedb::Client for Never {
    fn check_bulk_permissions(
        &self,
        _: CheckBulkPermissionsRequest,
    ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>> {
        panic!("asked")
    }
    fn lookup_resources(
        &self,
        _: LookupResourcesRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>> {
        panic!("asked")
    }
}

/// TestSpiceDBRefusesToStartOnANameItCannotTake: a name SpiceDB would
/// refuse, of an entity the relations decide, stops the app as it wires the
/// adapter -- `Adapter::new` and then `transport::relations` -- rather than
/// fail its first request. Of an entity they do not decide, it is held to the
/// rules only when the adapter is told every entity is.
#[test]
fn spicedb_refuses_to_start_on_a_name_it_cannot_take() {
    let entities = Options { entities: ENTITIES.map(String::from).to_vec(), ..Default::default() };
    let types = |e: &str, t: &str| [(e.to_owned(), t.to_owned())].into();
    let perms = |a: &str, p: &str| [(a.to_owned(), p.to_owned())].into();
    for (name, o) in [
        ("a type", spicedb::Options { types: types("app.Robot", "R2-D2"), ..defaults() }),
        ("a type too short", spicedb::Options { types: types("app.Reading", "r"), ..defaults() }),
        ("a prefix", spicedb::Options { prefix: "My App".into(), ..defaults() }),
        ("a permission", spicedb::Options { permissions: perms("read", "Read!"), ..defaults() }),
        ("an add", spicedb::Options { permissions: perms("add", "add-"), ..defaults() }),
        (
            "an entity not decided, when every one is held to the rules",
            spicedb::Options { types: types("shared.Thing", "xy"), ..defaults() },
        ),
    ] {
        let r = relations(Arc::new(Never), o, entities.clone());
        assert!(r.is_err(), "{name}: started");
        eprintln!("{name}: {}", r.err().unwrap());
    }

    relations(Arc::new(Never), defaults(), entities.clone()).expect("every name this app has is one SpiceDB takes");
    let o = spicedb::Options {
        entities: Some(ENTITIES.map(String::from).to_vec()),
        types: types("shared.Thing", "xy"),
        ..defaults()
    };
    relations(Arc::new(Never), o, entities).expect("a name only an entity not decided has");
}

/// TestSpiceDBWatchSendsOnlyWhatTheCallerMayRead: the resource stream,
/// served, sends the image of a row the engine lets its subscriber read and
/// not one it does not -- each image asked of the engine as a read of its
/// row.
#[tokio::test]
async fn spicedb_watch_sends_only_what_the_caller_may_read() {
    let w = world!();
    let s = w.serve(w.engine.client(), defaults(), Options::default());
    let mut stream = s
        .of("owner")
        .resources
        .watch(WatchRequest::default())
        .await
        .expect("the watch was not opened");

    // Identifiers chosen before the rows are made, so the engine is told of
    // each row before its image is sent.
    let [hidden, shown, later, last] = [(); 4].map(|_| paydirt::mint(ROBOT));
    let (owner, stranger) = (w.h("owner"), w.h("stranger"));
    w.engine
        .write(&[
            ("robot", shown, "owner", "holder", owner),
            ("robot", hidden, "owner", "holder", stranger),
            ("robot", later, "owner", "holder", stranger),
            ("robot", last, "cell", "cell", w.cell),
            ("cell", w.cell, "viewer", "holder", owner),
        ])
        .await;
    let writer = s.ungated("admin");
    let added = async |id: [u8; 16], alias: &str, cell: Option<[u8; 16]>| {
        let mut req = json!({"id":STANDARD.encode(id),"tenant":key(w.tenant),"alias":alias});
        if let Some(c) = cell {
            req["cell"] = key(c);
        }
        let a = ask!(writer.robots, add, req);
        assert!(a.code().is_none(), "{a:?}");
    };
    let mut received = async || {
        let v = tokio::time::timeout(Duration::from_secs(10), stream.message())
            .await
            .expect("nothing was sent")
            .expect("the watch failed")
            .expect("the watch ended");
        let v = serde_json::to_value(v.to_owned_message()).unwrap();
        let any = if v["value"].is_object() { &v["value"] } else { &v["previous"] };
        assert_eq!(any["@type"], "type.googleapis.com/app.Robot", "not a Robot: {v}");
        // On the wire an Any is the fields of the message it holds.
        let robot: fleet::proto::app::Robot = serde_json::from_value(any.clone()).expect("not a Robot");
        <[u8; 16]>::try_from(&robot.id[..]).unwrap()
    };

    // The refused first each time: had it been sent, it would be what the
    // stream says next.
    added(hidden, "hidden", None).await;
    added(shown, "shown", None).await;
    assert_eq!(received().await, shown);
    s.counted.take();
    added(later, "later", None).await;
    added(last, "last", Some(w.cell)).await;
    assert_eq!(received().await, last, "readable through its cell");
    assert_eq!(s.counted.take().0, [1, 1], "one request an image, the one not sent and the one sent");
}

// -- the schema --------------------------------------------------------------

/// One `definition` of a schema: its relations, by name, with the type each
/// holds, and its permissions, by name, with their expressions.
#[derive(Default)]
struct Definition {
    relations: BTreeMap<String, String>,
    permissions: BTreeMap<String, String>,
}

/// The definitions of a schema written as this one is: one statement a
/// line, no caveats, no wildcards, one type a relation. Anything else is a
/// line it does not know, and fails rather than be passed over.
fn definitions(sch: &str) -> BTreeMap<String, Definition> {
    let mut out = BTreeMap::new();
    let mut name: Option<String> = None;
    for (i, line) in sch.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match &name {
            None => {
                let d = line
                    .strip_prefix("definition ")
                    .unwrap_or_else(|| panic!("line {}: {line:?} is no definition", i + 1));
                let (n, open) = d.split_once(' ').unwrap_or_else(|| panic!("line {}: {line:?}", i + 1));
                assert!(open == "{" || open == "{}", "line {}: {line:?}", i + 1);
                out.insert(n.to_owned(), Definition::default());
                if open == "{" {
                    name = Some(n.to_owned());
                }
            }
            Some(_) if line == "}" => name = None,
            Some(n) => {
                let d = out.get_mut(n).unwrap();
                if let Some((r, t)) = line.strip_prefix("relation ").and_then(|v| v.split_once(": ")) {
                    d.relations.insert(r.into(), t.into());
                } else if let Some((p, e)) = line.strip_prefix("permission ").and_then(|v| v.split_once(" = ")) {
                    d.permissions.insert(p.into(), e.into());
                } else {
                    panic!("line {}: {line:?} is no relation or permission this reads", i + 1);
                }
            }
        }
    }
    assert!(name.is_none(), "a definition is not closed");
    out
}

/// TestSpiceDBSchemaIsInTheAppsNames holds the schema to the name table, so
/// that renaming a message or an edge fails here rather than detach the
/// engine's schema from the app without a word: every type is an entity's
/// type, every relation to another entity is an edge of the entity with that
/// field and that target, every parent's `add_<type>` is on the type of an
/// edge the entity's parents name, and every `clear_<field>` is on the
/// entity whose parents name that field. And the other way round: every
/// entity a pattern may select can be added under each of its parents, has
/// the three permissions a row is asked, and can be taken out of each parent
/// its Patch can clear -- the parents with a `<field>_null` in its
/// PatchRequest. A relation whose type is one a caller can be -- `owner:
/// holder` -- is a role, which is the app's own to name.
#[test]
fn spicedb_schema_is_in_the_apps_names() {
    let n = names();
    let defs = definitions(SCHEMA);
    let pool = DescriptorPool::decode(DESCRIPTORS).unwrap();
    let entity_of: BTreeMap<String, String> =
        n.entities().into_iter().map(|e| (n.kind(&e).unwrap().to_owned(), e)).collect();
    let subject: Vec<String> = n.subjects().iter().map(|e| n.kind(e).unwrap().to_owned()).collect();
    let target_of = |e: &str, field: &str| {
        let edge = n.edges(e).iter().find(|v| v.field == field)?;
        n.kind(&edge.entity).map(str::to_owned)
    };

    for (typ, d) in &defs {
        let e = entity_of.get(typ).unwrap_or_else(|| panic!("{typ} is the type of no entity"));
        for (rel, t) in &d.relations {
            if subject.contains(t) {
                continue;
            }
            assert_eq!(
                target_of(e, rel).as_deref(),
                Some(t.as_str()),
                "{typ}#{rel}: {e} has no edge {rel} to the entity of {t}"
            );
        }
        for p in d.permissions.keys() {
            if let Some(child) = p.strip_prefix("add_") {
                let c = entity_of.get(child).unwrap_or_else(|| panic!("{typ}#{p}: {child} is the type of no entity"));
                assert!(
                    n.parents(c).iter().any(|f| target_of(c, f).as_deref() == Some(typ.as_str())),
                    "{typ}#{p}: {c} does not hang from {typ}"
                );
            }
            if let Some(field) = p.strip_prefix("clear_") {
                assert!(n.parents(e).iter().any(|f| f == field), "{typ}#{p}: {field} is no parent of {e}");
            }
        }
    }

    let all = n.select(&["*.*".to_owned()]).unwrap();
    for e in &all {
        let typ = n.kind(e).unwrap();
        let d = defs.get(typ).unwrap_or_else(|| panic!("{e} may be selected, and there is no definition of {typ}"));
        for p in ["read", "patch", "erase"] {
            assert!(d.permissions.contains_key(p), "{typ} has no {p}");
        }
        let patch = pool.get_message_by_name(&format!("{e}PatchRequest"));
        for f in n.parents(e) {
            let parent = target_of(e, f).unwrap();
            let pd = defs.get(&parent).unwrap_or_else(|| panic!("{typ} hangs from {parent} by {f}, and there is no definition of it"));
            assert!(pd.permissions.contains_key(&format!("add_{typ}")), "{typ} cannot be added under its {f}");
            if patch.as_ref().is_some_and(|m| m.get_field_by_name(&format!("{f}_null")).is_some()) {
                assert!(d.permissions.contains_key(&format!("clear_{f}")), "{typ} cannot be taken out of its {f}, which its Patch clears");
            }
        }
    }

    // The entities the stack is tried with, the one a caller is, and the
    // robot's PatchRequest by the name the check above looks it up by: a
    // schema or a name that lost any of them would pass the above and try
    // nothing.
    for e in ENTITIES.iter().chain(&["app.Holder", "app.Tenant", "app.Pairing"]) {
        assert!(all.contains(*e), "{e}");
        assert!(defs.contains_key(n.kind(e).unwrap()), "{e}");
    }
    let robot = pool.get_message_by_name("app.RobotPatchRequest").expect("app.RobotPatchRequest");
    assert!(robot.get_field_by_name("cell_null").is_some());
}
