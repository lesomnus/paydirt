#![cfg(feature = "client")]
//! payday's relation coverage case (`internal/apptest/cmd/relation_coverage_test.go`):
//! every RPC this app serves is either a generated operation of an entity the
//! relations decide -- walked by `paydirt_test::covered`, and held to what it
//! asks and what it answers through engines that refuse everything, allow
//! everything, and allow reads and refuse writes, and with rows of this app's
//! own fixtures -- or written below with why it is not. Nobody lists what is
//! walked: an entity or an RPC added to the schema is walked, or this fails
//! until it is excepted.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connectrpc::ConnectRpcService;
use fleet::{
    router,
    transport::{self, Database, MODEL, POLICIES},
};
use paydirt_store::{Call, Scope, relation::{Checker, Options}};
use paydirt_test::{
    covered::{Coverage, Row, Served, covered},
    relation::Engine,
};
use serde_json::{Value, json};
use std::sync::Arc;

const DESCRIPTORS: &[u8] = include_bytes!("../generated/storage/descriptors.binpb");

/// Every RPC this app serves that the walk does not call, and why. It is the
/// only place in the walk a name is written.
const UNWALKED: &[(&str, &str)] = &[
    // Entities the relations do not decide: the recording entities, which no
    // pattern selects. Their generated operations only: anything else on
    // these services needs a line of its own.
    ("app.AuditService", "the trail: a recording entity, which no pattern selects"),
    ("app.AccessService", "the access record: a recording entity, which no pattern selects"),
    ("app.EventService", "the past's events: a recording entity, which no pattern selects"),
    ("app.FactService", "the past's facts: a recording entity, which no pattern selects"),
    ("app.NotificationRecordService", "notify's record: a recording entity, which no pattern selects"),
    // notify's inbox and the grants: no entity of the app's.
    ("/app.NotificationService/Add", "notify's: sends a notification to a holder of the caller's tenant, under the topic grants"),
    ("/app.NotificationService/Get", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationService/List", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationService/Read", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationService/Count", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationService/Mark", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationService/Listen", "notify's inbox: the caller's own notifications, by recipient"),
    ("/app.NotificationAccountService/Get", "notify's inbox of an account: its own notifications, by recipient"),
    ("/app.NotificationAccountService/List", "notify's inbox of an account: its own notifications, by recipient"),
    ("/app.NotificationAccountService/Read", "notify's inbox of an account: its own notifications, by recipient"),
    ("/app.NotificationAccountService/Count", "notify's inbox of an account: its own notifications, by recipient"),
    ("/app.NotificationAccountService/Mark", "notify's inbox of an account: its own notifications, by recipient"),
    ("/app.NotificationAccountService/Listen", "notify's inbox of an account: its own notifications, by recipient"),
    ("/payday.GrantService/List", "the topics the caller's credential grants: no row of an entity"),
    ("/payday.GrantService/Watch", "the topics the caller's credential grants: no row of an entity"),
    ("/payday.TokenService/Introspect", "a credential's introspection: no row of an entity"),
    // payday's own services.
    ("/payday.ResourceService/Watch", "the resource stream: each image asked of the relations on the stream's own slots, held by every_resource_kind_is_asked_about"),
    ("/payday.ResourceService/Search", "reads every row it answers through each type's List and Get; what it asks of the relations is the search cases'"),
    // A generated operation of a decided entity that something before the
    // relations refuses to every caller.
    ("/app.TenantService/Add", "the gate refuses it Unimplemented to everybody: a tenant is put up by the deployment"),
    ("/app.ReadingService/Add", "refused before it asks: a reading's tenant is its robot's, and the walk sets no robot"),
    ("/app.ReadingService/AddMany", "refused before it asks: a reading's tenant is its robot's, and the walk sets no robot"),
    ("/app.PairingService/Add", "refused before it asks: a pairing's tenant is its lead's, and the walk sets no lead"),
    // RPCs of this app's own. What they read and write is their code's; those
    // that read a robot read it through the next server's Get, which asks the
    // relations.
    ("/app.SettingService/Get", "this app's own (src/sink.rs): the deployment's one setting, from its configuration, reading no row"),
    ("/app.ComputedReadingService/Get", "this app's own (src/readings.rs): computed, reading no row"),
    ("/app.ComputedReadingService/List", "this app's own (src/readings.rs): computed, reading no row"),
    ("/app.ComputedReadingService/Watch", "this app's own (src/readings.rs): computed, reading no row"),
    ("/app.HolderService/Memberships", "the calling account's own holders and tenants, by its account"),
    ("/app.RobotService/Move", "this app's own (src/robot.rs): reads the robot and the cell through the next server's Get and writes through its Patch"),
    ("/app.RobotService/Seal", "this app's own (src/robot.rs): reads the robot named through the wall"),
    ("/app.RobotService/Reading", "this app's own (src/robot.rs): reads the robot named through the wall"),
    ("/app.RobotService/Job", "this app's own (src/robot.rs): reads each robot sent through the wall"),
    ("/app.RobotService/Joint", "this app's own (src/robot.rs): reads each robot sent through the wall"),
    ("/app.RobotService/Survey", "this app's own (src/robot.rs): reads the robot named through the wall"),
    ("/app.RobotService/Stamp", "this app's own (src/robot.rs): reads no row"),
    ("/app.RobotService/TokenScope", "this app's own (src/robot.rs): reads the robot named through the wall"),
    ("/app.RobotService/Reveal", "this app's own (src/robot.rs): answers a fixed row of the interceptors' test, reading none"),
    ("/app.RobotService/RevealStream", "this app's own (src/robot.rs): answers a fixed row of the interceptors' test, reading none"),
    ("/app.RobotService/Journal", "this app's own (src/pair.rs): writes the past of a subject named, in the call's transaction"),
    ("/app.RobotService/Describe", "this app's own (src/pair.rs): reads the robot through the next server's Get"),
    ("/app.RobotService/ExportRobot", "this app's own (src/pair.rs): the next server's Get"),
    ("/app.RobotService/RenamePair", "this app's own (src/pair.rs): lists and patches robots through the next server"),
    ("/app.RobotService/Recent", "this app's own (src/pair.rs): answers what the presence says of the caller, reading no row"),
    ("/app.RobotService/PresenceWait", "this app's own (src/pair.rs): reads no row"),
    ("/app.RobotService/Who", "this app's own (src/pair.rs): answers the caller's credential, reading no row"),
    ("/app.RobotService/Login", "this app's own (src/pair.rs): a session's cookie, reading no row"),
    ("/app.RobotService/Logout", "this app's own (src/pair.rs): a session's cookie, reading no row"),
    ("/app.RobotService/Pause", "this app's own (src/pair.rs): reads no row"),
    ("/app.RobotService/InFlight", "this app's own (src/pair.rs): reads no row"),
    ("/app.RobotService/Collect", "this app's own (src/pair.rs): reads no row"),
    ("/app.RobotService/Converse", "this app's own (src/pair.rs): reads no row"),
    ("/app.RobotService/Invited", "this app's own (src/pair.rs): an account's count of its invitations"),
    ("/app.RobotService/Allowance", "this app's own (src/pair.rs): the tenant's entitlement, reading no row of a decided entity"),
    ("/app.RobotService/Peek", "this app's own (src/pair.rs): reads the thing and the robot named by their storage Get, as the caller"),
];

fn key(id: [u8; 16]) -> Value {
    json!({"id": STANDARD.encode(id)})
}
fn id_of(v: &Value) -> [u8; 16] {
    STANDARD.decode(v.as_str().unwrap()).unwrap().try_into().unwrap()
}

/// `method` of `entity` called as `tenant`, beneath the servers.
fn under(store: &mut paydirt_store::Store, tenant: [u8; 16], entity: &str, method: &str, request: Value) -> Option<Value> {
    store
        .call(&Scope::Tenant(tenant.to_vec()), Call { entity: entity.into(), method: method.into(), request })
        .map_err(|e| eprintln!("{entity}.{method}: {e:?}"))
        .ok()
}

/// This app served as its server stacks it, with a Guard made from `engine`
/// for every entity it may select installed, on a database of its own.
fn served(engine: Arc<dyn Checker>) -> Served {
    let fixture = Arc::new(paydirt_test::Fixture::new().unwrap());
    let tenant = paydirt_test::id(1, 300);
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    store
        .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
        .unwrap();
    let holder = id_of(&under(&mut store, tenant, "app.Holder", "Add", json!({"tenant":key(tenant),"alias":"probe"})).unwrap()["id"]);
    let principals = json!({"member":{"tenant":hex::encode(tenant),"actor":hex::encode(holder)}});
    let guard = transport::relations(engine, Options { entities: vec!["*.*".into()], ..Default::default() }).unwrap();
    let db = Database::from_store(fleet::resource::record(store).unwrap(), &principals.to_string())
        .unwrap()
        .allow_general_writes(true)
        .with_relations(guard.clone());
    let rows = fixture.clone();
    let made = fixture.clone();
    Served {
        service: ConnectRpcService::new(router(db, "coverage".into())),
        guard,
        authorization: "Bearer member".into(),
        tenant: Some(tenant),
        rows: Box::new(move || rows.rows()),
        row: Some(Box::new(move |entity| row_of(&made, tenant, entity))),
    }
}

/// A row of `entity` the walk's caller can see, made with this app's own
/// fixtures beneath the servers -- and, where the entity can be named, a
/// reference naming it.
fn row_of(f: &paydirt_test::Fixture, tenant: [u8; 16], entity: &str) -> Option<Row> {
    let store = std::cell::RefCell::new(f.store(MODEL, POLICIES).unwrap());
    let alias = format!("walked-{}", hex::encode(&fresh()[12..]));
    let t = key(tenant);
    let add = |entity: &str, req: Value| under(&mut store.borrow_mut(), tenant, entity, "Add", req).map(|v| id_of(&v["id"]));
    let robot = |alias: &str| {
        let cell = add("app.Cell", json!({"tenant":t,"alias":format!("cell-of-{alias}")}))?;
        add("app.Robot", json!({"tenant":t,"cell":key(cell),"alias":alias}))
    };
    let slug = |alias: &str| json!({"slug":{"tenant":t,"alias":alias}});
    Some(match entity {
        "app.Tenant" => Row { key: tenant, name: Some(json!({"alias":"acme"})) },
        "app.Holder" => Row { key: add(entity, json!({"tenant":t,"alias":alias}))?, name: Some(slug(&alias)) },
        "app.Cell" => Row { key: add(entity, json!({"tenant":t,"alias":alias}))?, name: None },
        "app.Robot" => Row { key: robot(&alias)?, name: Some(slug(&alias)) },
        "shared.Thing" => Row { key: add(entity, json!({"alias":alias}))?, name: None },
        "app.Reading" => {
            let r = robot(&alias)?;
            Row { key: add(entity, json!({"robot":key(r),"celsius":21}))?, name: None }
        }
        "app.Pairing" => {
            let (lead, follow) = (robot(&format!("{alias}-lead"))?, robot(&format!("{alias}-follow"))?);
            Row { key: add(entity, json!({"lead":key(lead),"follow":key(follow)}))?, name: None }
        }
        _ => return None,
    })
}

fn fresh() -> [u8; 16] {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1 << 30);
    paydirt_test::id(0, N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// TestNoGeneratedPathGetsRoundTheRelations.
#[tokio::test]
async fn no_generated_path_gets_round_the_relations() {
    let e = Engine::new();
    e.refuse_all();
    covered(Coverage {
        engine: e.arc(),
        serve: &served,
        descriptors: DESCRIPTORS,
        except: UNWALKED,
        engine_only: false,
    })
    .await;
}

/// TestSpiceDBRefusesEveryGeneratedPath: the walk above with the SpiceDB
/// adapter in place of the engine in memory -- the same serving function,
/// the same exceptions, every entity a pattern may select decided -- against
/// a SpiceDB holding this app's schema (`spicedb.zed`) and no relationship
/// at all, which refuses everything and lists nothing. A type or a
/// permission the schema lacked, or a name the adapter spelled otherwise,
/// would be Unavailable where the walk wants the refused read and the
/// refused write. Only the refusing walks run: the others script their
/// engine per call, for keys the walk makes up as it goes. It needs the
/// SpiceDB PDTEST_SPICEDB names (spicedb.rs); without one it is skipped,
/// except in CI.
#[tokio::test]
async fn spicedb_refuses_every_generated_path() {
    use paydirt_store::relation::{
        Failed,
        spicedb::{
            self, Adapter,
            proto::authzed::api::v1::{
                CheckBulkPermissionsRequest, CheckBulkPermissionsResponse, LookupResourcesRequest,
                LookupResourcesResponse, WriteSchemaRequest,
            },
            services::authzed::api::v1::SchemaServiceClient,
        },
    };
    use futures_util::{future::BoxFuture, stream::BoxStream};
    use std::sync::Mutex;

    /// The adapter's client, counted: the engine's round trips.
    struct Counted(Arc<dyn spicedb::Client>, Mutex<(usize, usize)>);
    impl spicedb::Client for Counted {
        fn check_bulk_permissions(
            &self,
            r: CheckBulkPermissionsRequest,
        ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>> {
            self.1.lock().unwrap().0 += 1;
            self.0.check_bulk_permissions(r)
        }
        fn lookup_resources(
            &self,
            r: LookupResourcesRequest,
        ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>> {
            self.1.lock().unwrap().1 += 1;
            self.0.lookup_resources(r)
        }
    }

    let Some(addr) = std::env::var("PDTEST_SPICEDB").ok().filter(|v| !v.is_empty()) else {
        assert!(std::env::var_os("CI").is_none(), "no SpiceDB: PDTEST_SPICEDB=host:port of `spicedb serve-testing`");
        eprintln!("skipped: no SpiceDB; PDTEST_SPICEDB=host:port of `spicedb serve-testing`");
        return;
    };
    let (uri, token) = (format!("http://{addr}"), format!("walk-{}", hex::encode(paydirt::mint(0))));
    let config = connectrpc::client::ClientConfig::new(uri.parse().unwrap())
        .with_protocol(connectrpc::Protocol::Grpc)
        .with_default_header("authorization", http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
    SchemaServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config)
        .write_schema(WriteSchemaRequest { schema: include_str!("spicedb.zed").into(), ..Default::default() })
        .await
        .expect("the schema was not written");
    let counted = Arc::new(Counted(Arc::new(spicedb::connect(&uri, Some(&token)).unwrap()), Mutex::default()));
    let names = paydirt_store::relation::Names::from_storage(MODEL, POLICIES).unwrap();
    let adapter = Adapter::new(counted.clone(), spicedb::Options { names, ..Default::default() }).unwrap();

    covered(Coverage {
        engine: Arc::new(adapter),
        serve: &served,
        descriptors: DESCRIPTORS,
        except: UNWALKED,
        engine_only: true,
    })
    .await;

    // Asked of the engine, and not only refused by the adapter without
    // asking -- as it refuses an Add naming no parent -- or the walk would
    // have held the adapter and not the engine.
    let (checks, lookups) = *counted.1.lock().unwrap();
    assert!(checks > 0, "the engine was never asked to check");
    assert!(lookups > 0, "the engine was never asked to list");
    eprintln!("the engine was asked {checks} CheckBulkPermissions and {lookups} LookupResources");
}
