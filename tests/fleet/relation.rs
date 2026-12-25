#![cfg(feature = "client")]
//! payday's relation read cases (`internal/apptest/cmd/relation_read_test.go`),
//! through this app's own router, in process: a Guard installed on the
//! `Database` decides, before any call reaches the store, which rows of an
//! entity the relations let the call match, and the store meets what it
//! decided as a predicate of the call's scope. The engine is pdtest's, in
//! memory (`paydirt_test::relation::Engine`): a map of refused objects.
//!
//! What is under test is payday's: a row the relations refuse is never
//! matched -- a List does not show it, a filter cannot tell of it -- and a call
//! naming one row answers its refusal PermissionDenied, decided before the row
//! is looked for, so that by key it is one answer at one cost for a row
//! present, behind the wall, erased or never made.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, client::ClientConfig};
use fleet::{
    proto::payday::WatchRequest,
    router,
    services::{
        payday::ResourceServiceClient,
        app::{
            AccessServiceClient, AuditServiceClient, CellServiceClient, HolderServiceClient,
            ReadingServiceClient, RobotServiceClient, TenantServiceClient,
        },
        shared::ThingServiceClient,
    },
    transport::{self, Database, MODEL, POLICIES},
};
use futures_util::future::BoxFuture;
use paydirt_store::{
    Call, Frame, Packet, Scope, ScopeRule, Store,
    relation::{Action, Checker, Failed, Guard, Item, Lister, Listing, Options, Query, Readable, REFUSED, UNREAD},
};
use paydirt_test::relation::Engine;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

const GET: &str = "/app.RobotService/Get";
const LIST: &str = "/app.RobotService/List";
const WATCH: &str = "/app.RobotService/Watch";
const ROBOT: u8 = 7;

/// Clients of a server of the app, as the tenant's member.
struct Client {
    robots: RobotServiceClient<Transport>,
    cells: CellServiceClient<Transport>,
    holders: HolderServiceClient<Transport>,
    readings: ReadingServiceClient<Transport>,
    tenants: TenantServiceClient<Transport>,
    #[allow(dead_code)]
    things: ThingServiceClient<Transport>,
}

/// What a caller is answered: the message, or the error's code, words and
/// details -- what a caller can tell apart.
#[derive(Clone, Debug, PartialEq)]
enum Answer {
    Ok(Value),
    Err(String, String, String),
}
impl Answer {
    fn code(&self) -> &str {
        match self {
            Answer::Ok(_) => "Ok",
            Answer::Err(c, ..) => c,
        }
    }
    fn message(&self) -> &str {
        match self {
            Answer::Ok(_) => "",
            Answer::Err(_, m, _) => m,
        }
    }
    fn value(&self) -> &Value {
        match self {
            Answer::Ok(v) => v,
            Answer::Err(..) => panic!("{self:?} is not an answer"),
        }
    }
}
fn answer<T: serde::Serialize>(r: Result<T, ConnectError>) -> Answer {
    match r {
        Ok(v) => Answer::Ok(serde_json::to_value(v).unwrap()),
        Err(e) => Answer::Err(
            format!("{:?}", e.code),
            e.message.unwrap_or_default(),
            format!("{:?}", e.details),
        ),
    }
}

/// `$c.$m` asked `$req`, a request in its JSON.
macro_rules! ask {
    ($c:expr, $m:ident, $req:expr) => {
        answer(
            $c.$m(serde_json::from_value($req).unwrap())
                .await
                .map(|v| v.into_owned()),
        )
    };
}

/// Fails unless `a` is the answer to a refused read, exactly: the code, the
/// words, and nothing more.
#[track_caller]
fn unread(a: &Answer) {
    assert_eq!(
        a,
        &Answer::Err("PermissionDenied".into(), UNREAD.into(), "[]".into()),
        "not a refused read"
    );
}

fn key(id: [u8; 16]) -> Value {
    json!({"id": STANDARD.encode(id)})
}
fn id_of(v: &Value) -> [u8; 16] {
    STANDARD
        .decode(v.as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap()
}
fn slug(tenant: Value, alias: &str) -> Value {
    json!({"slug":{"tenant":tenant,"alias":alias}})
}
fn acme() -> Value {
    json!({"alias":"acme"})
}
/// A reference by identifier to a robot that was never there.
fn absent() -> Value {
    key(paydirt::mint(ROBOT))
}

/// The tenant's deployment, and the packets its store was handed.
struct Built {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    holder: [u8; 16],
    tapped: Arc<Mutex<Vec<Packet>>>,
}

fn build() -> Built {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let tenant = paydirt_test::id(1, 300);
    let mut b = Built {
        fixture,
        tenant,
        holder: [0; 16],
        tapped: Default::default(),
    };
    b.store()
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    b.holder = id_of(
        &b.under(
            "app.Holder",
            "Add",
            json!({"tenant":key(tenant),"alias":"probe"}),
        )["id"],
    );
    b
}

impl Built {
    fn store(&self) -> Store {
        let tapped = self.tapped.clone();
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .with_tap(Arc::new(move |p| tapped.lock().unwrap().push(p.clone())))
    }

    /// The packets the store was handed since this was last asked.
    fn packets(&self) -> Vec<Packet> {
        std::mem::take(&mut self.tapped.lock().unwrap())
    }

    /// `method` of `entity` called as `tenant`, beneath the servers.
    fn under_in(&self, tenant: [u8; 16], entity: &str, method: &str, request: Value) -> Value {
        self.store()
            .call(
                &Scope::Tenant(tenant.to_vec()),
                Call {
                    entity: entity.into(),
                    method: method.into(),
                    request,
                },
            )
            .unwrap_or_else(|e| panic!("{entity}.{method}: {e:?}"))
    }
    fn under(&self, entity: &str, method: &str, request: Value) -> Value {
        self.under_in(self.tenant, entity, method, request)
    }

    /// A cell of `tenant`, within `within` when there is one.
    fn cell_in(&self, tenant: [u8; 16], alias: &str, within: Option<[u8; 16]>) -> [u8; 16] {
        let mut req = json!({"tenant":key(tenant),"alias":alias});
        if let Some(w) = within {
            req["within"] = key(w);
        }
        id_of(&self.under_in(tenant, "app.Cell", "Add", req)["id"])
    }
    fn cell(&self, alias: &str) -> [u8; 16] {
        self.cell_in(self.tenant, alias, None)
    }

    /// A robot of the tenant in `cell`.
    fn robot_in(&self, alias: &str, cell: Option<[u8; 16]>) -> [u8; 16] {
        let mut req =
            json!({"tenant":key(self.tenant),"alias":alias,"secret":STANDARD.encode("hunter2")});
        if let Some(c) = cell {
            req["cell"] = key(c);
        }
        id_of(&self.under("app.Robot", "Add", req)["id"])
    }

    /// `n` robots of `tenant`, aliased `prefix` and a letter each.
    fn sow(&self, tenant: [u8; 16], n: usize, prefix: &str) -> Vec<[u8; 16]> {
        (0..n)
            .map(|i| {
                let alias = format!("{prefix}{}", (b'a' + i as u8) as char);
                id_of(
                    &self.under_in(
                        tenant,
                        "app.Robot",
                        "Add",
                        json!({"tenant":key(tenant),"alias":alias}),
                    )["id"],
                )
            })
            .collect()
    }

    /// A second tenant, "other", which the member is not.
    fn other(&self) -> [u8; 16] {
        let other = paydirt_test::id(1, 301);
        self.store()
            .seed(vec![(
                "app.Tenant".into(),
                json!({"id":STANDARD.encode(other),"alias":"other"}),
            )])
            .unwrap();
        other
    }

    fn erase(&self, id: [u8; 16]) {
        self.under("app.Robot", "Erase", key(id));
    }

    /// The robot as it is stored, beneath the servers.
    fn robot(&self, id: [u8; 16]) -> Value {
        self.under("app.Robot", "Get", json!({"ref":key(id)}))
    }

    fn database(&self, store: Store, guard: Option<Guard>) -> Database {
        let principals =
            json!({"member":{"tenant":hex::encode(self.tenant),"actor":hex::encode(self.holder)}});
        let mut db = Database::from_store(store, &principals.to_string())
            .unwrap()
            .allow_general_writes(true);
        if let Some(g) = guard {
            db = db.with_relations(g);
        }
        db
    }

    fn serve_db(&self, db: Database) -> Client {
        let (transport, config) = paydirt_test::client(router(db, "relation".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        );
        Client {
            robots: RobotServiceClient::new(transport.clone(), config.clone()),
            cells: CellServiceClient::new(transport.clone(), config.clone()),
            holders: HolderServiceClient::new(transport.clone(), config.clone()),
            readings: ReadingServiceClient::new(transport.clone(), config.clone()),
            tenants: TenantServiceClient::new(transport.clone(), config.clone()),
            things: ThingServiceClient::new(transport, config),
        }
    }

    /// The app with `guard` installed, or none.
    fn serve(&self, guard: Option<Guard>) -> Client {
        self.serve_db(self.database(self.store(), guard))
    }

    /// The app with a Guard of `e` over what `o` selects -- the robot and the
    /// cell when it selects nothing -- installed.
    fn guarded(&self, e: &Engine, o: Options) -> Client {
        self.serve(Some(guard(e, o)))
    }
}

/// A Guard of `e` over what `o` selects, the robot and the cell when it
/// selects nothing.
fn guard(e: &Engine, mut o: Options) -> Guard {
    if o.entities.is_empty() {
        o.entities = vec!["app.Robot".into(), "app.Cell".into()];
    }
    transport::relations(e.arc(), o).unwrap()
}

/// The first message a Watch of `request` sends, or what it fails with.
async fn first(c: &Client, request: Value) -> Answer {
    let r = tokio::time::timeout(Duration::from_secs(10), async {
        let mut s = c
            .robots
            .watch(serde_json::from_value(request).unwrap())
            .await?;
        match s.message().await? {
            Some(v) => Ok(serde_json::to_value(v.to_owned_message()).unwrap()),
            None => Ok(Value::Null),
        }
    })
    .await
    .expect("the watch said nothing at all");
    answer(r)
}

fn ids(v: &Value) -> Vec<[u8; 16]> {
    v["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| id_of(&v["id"]))
        .collect()
}

fn aliases(v: &Value) -> Vec<String> {
    v["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| v["alias"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// TestARefusedGetIsPermissionDenied: a row the relations refuse is answered
/// PermissionDenied in the one message of a refused read, while a row behind
/// the wall the engine allows is still the wall's NotFound.
#[tokio::test]
async fn a_refused_get_is_permission_denied() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let allowed = b.robot_in("allowed", Some(cell));
    let walled = b.sow(b.other(), 1, "theirs-")[0];
    let d = Engine::new();
    d.refuse(&[refused]);
    let c = b.guarded(&d, Options::default());

    let wall = ask!(c.robots, get, json!({"ref":key(walled)}));
    assert_eq!(wall.code(), "NotFound", "{wall:?}");
    unread(&ask!(c.robots, get, json!({"ref":key(refused)})));
    let got = ask!(c.robots, get, json!({"ref":key(allowed)}));
    assert_eq!(got.value()["alias"], "allowed");
}

/// TestARefusedCarriedRowIsTheWallsReference: what the scope makes of an edge
/// whose target it hides -- the reference, the identifier alone -- and the
/// relations held to it: the same row, hidden one way and then the other, is
/// the same answer. At the first edge and at the second, by a Get and a List.
#[tokio::test]
async fn a_refused_carried_row_is_the_walls_reference() {
    let b = build();
    let outer = b.cell("hall");
    let inner = b.cell_in(b.tenant, "bay", Some(outer));
    let robot = b.robot_in("arm", Some(inner));
    let select =
        json!({"alias":true,"cell":{"alias":true,"tenant":{"alias":true},"within":{"alias":true}}});
    for (hidden, kept) in [(inner, "hall"), (outer, "bay")] {
        // A scope that keeps one cell from everybody: what the wall does to a
        // row of another tenant, done to a row of the caller's own.
        let rule: ScopeRule = Arc::new(move |entity, _| {
            Ok(if entity == "app.Cell" {
                vec![("alias".into(), json!(kept))]
            } else {
                Vec::new()
            })
        });
        let by_scope = b.serve_db(b.database(b.store().with_scopes(vec![rule]).unwrap(), None));
        let d = Engine::new();
        d.refuse(&[hidden]);
        let by_relation = b.guarded(&d, Options::default());

        let want = ask!(
            by_scope.robots,
            get,
            json!({"ref":key(robot),"select":select})
        );
        assert_eq!(want.value()["alias"], "arm");
        if hidden == inner {
            assert_eq!(want.value()["cell"], key(inner), "{want:?}");
        } else {
            assert_eq!(want.value()["cell"]["alias"], "bay");
            assert_eq!(want.value()["cell"]["tenant"]["alias"], "acme");
            assert_eq!(want.value()["cell"]["within"], key(outer), "{want:?}");
        }
        assert_eq!(
            ask!(
                by_relation.robots,
                get,
                json!({"ref":key(robot),"select":select})
            ),
            want
        );
        // A List carries it as a Get does.
        let listed = ask!(by_scope.robots, list, json!({"select":select}));
        assert_eq!(listed.value()["items"][0]["cell"], want.value()["cell"]);
        assert_eq!(
            ask!(by_relation.robots, list, json!({"select":select})),
            listed
        );
    }
}

/// TestARowNamedByKeyIsAskedAboutBeforeItIsRead: refused, a row that is
/// there, one behind the wall, one erased and one that never was answer alike
/// for every request that names one -- PermissionDenied, on one Check -- and
/// none of them reaches the store: nothing is read, written or recorded.
#[tokio::test]
async fn a_row_named_by_key_is_asked_about_before_it_is_read() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let walled = b.sow(b.other(), 1, "theirs-")[0];
    let erased = b.robot_in("erased", Some(cell));
    b.erase(erased);
    let never = paydirt::mint(ROBOT);
    let d = Engine::new();
    d.refuse(&[refused, walled, erased, never]);
    let c = b.guarded(&d, Options::default());
    let allowed = b.robot_in("allowed", Some(cell));
    assert_eq!(
        ask!(c.robots, get, json!({"ref":key(allowed)})).code(),
        "Ok"
    );
    d.take();
    b.packets();

    let test = |r: Value| json!({"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},"test":{"value":{"s":r}}}]}});
    for (name, call) in [
        ("a Get", json!({"ref":null})),
        (
            "a Patch",
            json!({"ref":null,"dateUpdatedForce":true,"alias":"renamed"}),
        ),
        (
            "a Patch that changes nothing",
            json!({"ref":null,"dateUpdatedForce":true}),
        ),
        (
            "a Patch with an alias that is not one",
            json!({"ref":null,"dateUpdatedForce":true,"alias":"  !! not an alias !!  "}),
        ),
        (
            "a Patch with a version that is not the row's",
            json!({"ref":null,"dateUpdated":"1970-01-01T00:00:01Z","alias":"x"}),
        ),
        (
            "an Apply whose test fails",
            json!({"ref":null,"patch":test(json!("wrong"))}),
        ),
        ("an Erase", Value::Null),
    ] {
        let mut calls = Vec::new();
        for id in [refused, walled, erased, never] {
            let mut req = call.clone();
            let got = match name {
                "a Get" => {
                    req["ref"] = key(id);
                    ask!(c.robots, get, req)
                }
                "an Apply whose test fails" => {
                    req["ref"] = key(id);
                    ask!(c.robots, apply, req)
                }
                "an Erase" => ask!(c.robots, erase, key(id)),
                _ => {
                    req["ref"] = key(id);
                    ask!(c.robots, patch, req)
                }
            };
            unread(&got);
            let reached: Vec<_> = b
                .packets()
                .into_iter()
                .filter(|p| matches!(p, Packet::Call { .. } | Packet::Decided { .. }))
                .collect();
            assert!(
                reached.is_empty(),
                "{name}: a row refused by key was looked for: {reached:?}"
            );
            calls.push(d.take().len());
        }
        assert_eq!(
            calls,
            [1, 1, 1, 1],
            "{name}: the engine was asked a different number of times"
        );
    }
    assert_eq!(
        b.robot(refused)["alias"],
        "refused",
        "a refused row was written"
    );
}

/// TestARefusedRowIsRefusedBeforeTheRequestIsValidated: a row refused is
/// PermissionDenied whatever else is wrong with the request; an allowed one
/// is answered as with no Guard. What is refused before the row is decided
/// -- an Apply whose document cannot be compiled -- is refused first.
#[tokio::test]
async fn a_refused_row_is_refused_before_the_request_is_validated() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let allowed = b.robot_in("allowed", Some(cell));
    let walled = b.sow(b.other(), 1, "theirs-")[0];
    let never = paydirt::mint(ROBOT);
    let d = Engine::new();
    d.refuse(&[refused, walled, never]);
    let (s, none) = (b.guarded(&d, Options::default()), b.serve(None));
    let by_slug = |alias: &str| slug(key(b.tenant), alias);
    let refs = [key(refused), key(walled), key(never), by_slug("refused")];

    let doc = |entry: Value| json!({"delta":{"entries":[entry]}});
    let cases: [(&str, bool, Value); 4] = [
        (
            "a Patch with an alias that is not one",
            false,
            json!({"dateUpdatedForce":true,"alias":"  !! not an alias !!  "}),
        ),
        (
            "a Patch with a version that is not the row's",
            false,
            json!({"dateUpdated":"1970-01-01T00:00:01Z","alias":"x"}),
        ),
        (
            "an Apply whose document does not compile",
            true,
            json!({"patch":doc(json!({"targets":{"selectors":[{"key":{"field":{"name":"nope"}}}]},"assign":{"value":{"s":"x"}}}))}),
        ),
        (
            "an Apply whose test fails",
            false,
            json!({"patch":doc(json!({"targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},"test":{"value":{"s":"wrong"}}}))}),
        ),
    ];
    for (name, above, req) in cases {
        let call = async |c: &Client, r: &Value| {
            let mut req = req.clone();
            req["ref"] = r.clone();
            if req.get("patch").is_some() {
                ask!(c.robots, apply, req)
            } else {
                ask!(c.robots, patch, req)
            }
        };
        let want = call(&none, &key(allowed)).await;
        if above {
            assert_eq!(want.code(), "InvalidArgument", "{name}: {want:?}");
            for r in refs.iter().chain([&key(allowed)]) {
                assert_eq!(call(&s, r).await, want, "{name}");
            }
            continue;
        }
        for r in &refs {
            let a = call(&s, r).await;
            assert_eq!(a.code(), "PermissionDenied", "{name}: {r}: {a:?}");
            unread(&a);
        }
        let got = call(&s, &key(allowed)).await;
        assert_ne!(got.code(), "Ok", "{name}");
        assert_ne!(got.code(), "PermissionDenied", "{name}: {got:?}");
        assert_eq!(got, want, "{name}");
        assert_eq!(
            call(&s, &by_slug("nobody")).await,
            call(&none, &by_slug("nobody")).await,
            "{name}"
        );
    }
    for r in &refs {
        unread(&ask!(s.robots, erase, r.clone()));
    }
    let v = ask!(s.robots, erase, by_slug("nobody"));
    assert_ne!(v.value()["erased"], true, "{v:?}");
    assert_eq!(
        b.robot(refused)["alias"],
        "refused",
        "a row refused was erased"
    );
}

/// TestANameIsReadAsTheCallerWould: a name of another entity's row -- a
/// filter's tenant alias, a slug's tenant -- is read as the caller would read
/// it: a tenant the relations refuse is a name of no row.
#[tokio::test]
async fn a_name_is_read_as_the_caller_would() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let tenant = |alias: &str| json!({"alias":alias});
    let listed = async |c: &Client, alias: &str| {
        ask!(
            c.robots,
            list,
            json!({"filters":[{"ref":key(robot),"tenant":tenant(alias)}]})
        )
    };
    let got = async |c: &Client, alias: &str| {
        ask!(c.robots, get, json!({"ref":slug(tenant(alias), "arm")}))
    };
    let entities = || Options {
        entities: vec!["app.Robot".into(), "app.Tenant".into()],
        ..Default::default()
    };
    let d = Engine::new();
    d.refuse(&[b.tenant]);
    let hidden = b.guarded(&d, entities());
    assert_eq!(
        listed(&hidden, "nope").await,
        listed(&hidden, "acme").await,
        "the hidden tenant's alias is readable through a filter"
    );
    assert_eq!(got(&hidden, "acme").await.code(), "NotFound");
    assert_eq!(got(&hidden, "nope").await, got(&hidden, "acme").await);

    let allowed = b.guarded(&Engine::new(), entities());
    assert_ne!(
        listed(&allowed, "nope").await,
        listed(&allowed, "acme").await,
        "an allowed target no longer filters"
    );
    assert_eq!(got(&allowed, "acme").await.code(), "Ok");
}

/// TestABoundedListIsOneCheck: a List that names its rows by `ref` asks about
/// them in one Check a page, and a refused one is in no page; a Watch's
/// snapshot of them is one Check by the List.
#[tokio::test]
async fn a_bounded_list_is_one_check() {
    let b = build();
    let vs = b.sow(b.tenant, 4, "arm-");
    let d = Engine::new();
    d.refuse(&[vs[1]]);
    let c = b.guarded(&d, Options::default());
    let fs: Vec<Value> = vs.iter().map(|v| json!({"ref":key(*v)})).collect();
    let mut got = Vec::new();
    let mut after = String::new();
    loop {
        let res = ask!(
            c.robots,
            list,
            json!({"size":1,"after":after,"order":"ROBOT_LIST_ORDER_ALIAS","filters":fs})
        );
        got.extend(aliases(res.value()));
        let qs = d.take();
        assert_eq!(qs.len(), 1, "one Check a List");
        assert_eq!(qs[0].items.len(), 4);
        assert!(d.take_listings().is_empty());
        after = res.value()["next"].as_str().unwrap_or_default().to_owned();
        if after.is_empty() {
            break;
        }
    }
    assert_eq!(got, ["arm-a", "arm-c", "arm-d"]);

    let res = first(&c, json!({"filters":fs[2..]})).await;
    assert_eq!(res.value()["items"].as_array().unwrap().len(), 2, "{res:?}");
    let listing = d.take().iter().filter(|q| q.by == LIST).count();
    assert_eq!(listing, 1, "the snapshot was not one Check");
    assert!(d.take_listings().is_empty());
}

/// TestAnOpenListIsNarrowedByWhatTheListerSays: a List that names no rows is
/// narrowed to what the Lister says the caller may read, asked once a page;
/// a cursor naming a row it did not list shows nothing of it; with no
/// Lister it is Unimplemented, past `most` FailedPrecondition, and a Skip
/// asks nothing.
#[tokio::test]
async fn an_open_list_is_narrowed_by_what_the_lister_says() {
    let b = build();
    let vs = b.sow(b.tenant, 6, "arm-");
    let only = |keep: Vec<[u8; 16]>| {
        move |_: &paydirt_store::relation::Listing| Ok(Readable::Ids(keep.clone()))
    };
    let d = Engine::new();
    d.list_with(only(vec![vs[0], vs[2], vs[4]]));
    let walk = async |c: &Client, after: &str| -> Result<Vec<String>, Answer> {
        let mut got = Vec::new();
        let mut after = after.to_owned();
        loop {
            let res = ask!(
                c.robots,
                list,
                json!({"size":2,"after":after,"order":"ROBOT_LIST_ORDER_ALIAS"})
            );
            let Answer::Ok(v) = &res else { return Err(res) };
            got.extend(aliases(v));
            after = v["next"].as_str().unwrap_or_default().to_owned();
            if after.is_empty() {
                return Ok(got);
            }
        }
    };
    let c = b.guarded(&d, Options::default());
    assert_eq!(walk(&c, "").await.unwrap(), ["arm-a", "arm-c", "arm-e"]);
    let ls = d.take_listings();
    assert_eq!(ls.len(), 2, "once a page");
    assert_eq!(
        (
            ls[0].method.as_str(),
            ls[0].by.as_str(),
            ls[0].entity.as_str(),
            ls[0].kind.as_str(),
            ls[0].most
        ),
        (LIST, LIST, "app.Robot", "robot", 5000)
    );
    assert!(d.take().is_empty());

    // A cursor after a row the Lister did not list, as one with no Guard
    // answers it.
    let none = b.serve(None);
    let page = ask!(
        none.robots,
        list,
        json!({"size":2,"order":"ROBOT_LIST_ORDER_ALIAS"})
    );
    assert_eq!(aliases(page.value()), ["arm-a", "arm-b"]);
    let forged = page.value()["next"].as_str().unwrap().to_owned();
    assert_eq!(walk(&c, &forged).await.unwrap(), ["arm-c", "arm-e"]);

    d.list_with(|_| Ok(Readable::All));
    assert_eq!(walk(&c, "").await.unwrap().len(), 6);

    d.list_with(only(vec![vs[0], vs[1], vs[2]]));
    let most = b.guarded(
        &d,
        Options {
            most: 2,
            ..Default::default()
        },
    );
    let over = walk(&most, "").await.unwrap_err();
    let why = paydirt::refusal::refuse(paydirt::refusal::Reason::TooManyReadable, "").details;
    let why = Answer::Err("FailedPrecondition".into(), over.message().into(), format!("{why:?}"));
    assert_eq!(over, why);

    let plain = Engine::new();
    let unlisted = b.serve(Some(
        transport::relations(
            plain.checker(),
            Options {
                entities: vec!["app.Robot".into(), "app.Cell".into()],
                ..Default::default()
            },
        )
        .unwrap(),
    ));
    assert_eq!(
        walk(&unlisted, "").await.unwrap_err().code(),
        "Unimplemented"
    );
    assert!(plain.take().is_empty());

    d.take_listings();
    let skipped = b.guarded(
        &d,
        Options {
            skip: Some(Arc::new(|m| m == LIST)),
            ..Default::default()
        },
    );
    assert_eq!(walk(&skipped, "").await.unwrap().len(), 6);
    assert!(d.take_listings().is_empty());
}

/// TestAWatchIsAskedThroughItsGetAndItsList: a Watch opened on a refused row
/// is PermissionDenied, by key and by name; its snapshot holds only what its
/// List may; a row refused after it was sent is gone when it is next written.
#[tokio::test]
async fn a_watch_is_asked_through_its_get_and_its_list() {
    let b = build();
    let cell = b.cell("bay");
    let one = b.robot_in("one", Some(cell));
    let two = b.robot_in("two", Some(cell));
    let by_ref = |vs: &[[u8; 16]]| json!({"filters":vs.iter().map(|v| json!({"ref":key(*v)})).collect::<Vec<_>>()});

    // Opened on a refused row, it is PermissionDenied.
    let d = Engine::new();
    d.refuse(&[two]);
    let c = b.guarded(&d, Options::default());
    unread(&first(&c, by_ref(&[one, two])).await);
    unread(
        &first(
            &c,
            json!({"filters":[{"ref":key(one)},{"ref":slug(key(b.tenant), "two")}]}),
        )
        .await,
    );

    // The snapshot holds only what is allowed.
    let d = Engine::new();
    d.refuse_with(move |q, v| q.by == LIST && v.object == two);
    let c = b.guarded(&d, Options::default());
    let res = first(&c, by_ref(&[one, two])).await;
    assert_eq!(ids(res.value()), [one], "{res:?}");
    let listed: Vec<_> = d.take().into_iter().filter(|q| q.by == LIST).collect();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].method, WATCH, "the outer method is the Watch");

    // A row refused after it was sent is gone when it is next written.
    let d = Engine::new();
    let c = b.guarded(&d, Options::default());
    let mut s = c
        .robots
        .watch(serde_json::from_value(by_ref(&[one])).unwrap())
        .await
        .unwrap();
    macro_rules! next {
        ($s:expr) => {{
            let v = tokio::time::timeout(Duration::from_secs(10), $s.message())
                .await
                .expect("the watch said nothing")
                .unwrap()
                .unwrap();
            serde_json::to_value(v.to_owned_message()).unwrap()
        }};
    }
    let res = next!(s);
    assert_eq!(res["items"][0]["value"]["alias"], "one");
    d.refuse_with(move |q, v| q.by == GET && v.object == one);
    let version = res["items"][0]["value"]["dateUpdated"].clone();
    let patched = ask!(
        c.robots,
        patch,
        json!({"ref":key(one),"dateUpdated":version,"alias":"renamed"})
    );
    assert_eq!(patched.code(), "Ok", "{patched:?}");
    let res = next!(s);
    assert_eq!(ids(&res), [one]);
    assert_eq!(
        res["items"][0].get("value"),
        None,
        "a row refused is said as one gone"
    );

    d.allow();
    let v = b.robot(one);
    let patched = ask!(
        c.robots,
        patch,
        json!({"ref":key(one),"dateUpdated":v["dateUpdated"],"alias":"back"})
    );
    assert_eq!(patched.code(), "Ok", "{patched:?}");
    let res = next!(s);
    assert_eq!(res["items"][0]["value"]["alias"], "back");
}

/// TestAWriteNamingARefusedRowIsPermissionDenied: a write that sets an edge
/// to a row the caller may not read -- by key, or by a name the wall lets it
/// see -- is PermissionDenied, as a refused row named as the call's own is; a
/// name of no row is the edge's NotFound.
#[tokio::test]
async fn a_write_naming_a_refused_row_is_permission_denied() {
    let b = build();
    let refused = b.cell("refused");
    let allowed = b.cell("allowed");
    let hidden = b.robot_in("hidden", Some(allowed));
    let d = Engine::new();
    d.refuse(&[refused, hidden]);
    let c = b.guarded(&d, Options::default());
    let add = |cell: [u8; 16], alias: &str| json!({"tenant":key(b.tenant),"cell":key(cell),"alias":alias});

    unread(&ask!(c.robots, add, add(refused, "arm-refused")));
    let robot = ask!(c.robots, add, add(allowed, "arm-allowed"));
    let id = id_of(&robot.value()["id"]);
    unread(&ask!(
        c.robots,
        patch,
        json!({"ref":key(id),"dateUpdated":robot.value()["dateUpdated"],"cell":key(refused)})
    ));
    let entry = json!({"path":{"segments":[{"field":{"name":"cell"}}]},"targets":{"selectors":[{"key":{"field":{"name":"id"}}}]},"assign":{"value":{"x":STANDARD.encode(refused)}}});
    unread(&ask!(
        c.robots,
        apply,
        json!({"ref":key(id),"patch":{"delta":{"entries":[entry]}}})
    ));
    assert_eq!(b.robot(id)["cell"], key(allowed));

    let link = async |r: Value| {
        ask!(
            c.holders,
            patch,
            json!({"ref":key(b.holder),"dateUpdatedForce":true,"robot":r})
        )
    };
    unread(&link(slug(key(b.tenant), "hidden")).await);
    unread(&link(key(hidden)).await);
    let err = link(slug(key(b.tenant), "nobody")).await;
    assert_eq!(
        (err.code(), err.message()),
        ("NotFound", "Robot not found"),
        "{err:?}"
    );
    let holder = b.under("app.Holder", "Get", json!({"ref":key(b.holder)}));
    assert!(
        holder.get("robot").is_none_or(Value::is_null),
        "a holder was pointed at a robot it may not read: {holder}"
    );
}

/// TestAnAddIsNotAskedAboutTheRowItMade: an Add and an AddMany are one Check
/// each, of the add alone: the row an Add answers with did not exist a
/// moment ago.
#[tokio::test]
async fn an_add_is_not_asked_about_the_row_it_made() {
    let b = build();
    let d = Engine::new();
    d.refuse_action(Action::read());
    let c = b.guarded(
        &d,
        Options {
            entities: vec!["app.Robot".into()],
            ..Default::default()
        },
    );
    let got = ask!(
        c.robots,
        add,
        json!({"tenant":key(b.tenant),"alias":"made"})
    );
    assert_eq!(got.value()["alias"], "made");
    let res = ask!(
        c.robots,
        add_many,
        json!({"items":[{"tenant":key(b.tenant),"alias":"made-too"}]})
    );
    assert_eq!(res.value()["items"].as_array().unwrap().len(), 1);
    let qs = d.take();
    assert_eq!(qs.len(), 2, "an Add and an AddMany, one Check each");
    for q in qs {
        for v in q.items {
            assert_eq!(v.action, Action::add(), "{} asked about a read", q.by);
        }
    }
}

/// An engine that fails as it is told to -- an error, a panic, no answer, an
/// answer one short -- of every question, or of a Watch's alone.
#[derive(Default)]
struct Failing {
    mode: AtomicU8,
    watch_only: AtomicBool,
}
impl Failing {
    fn on(&self, method: &str) -> u8 {
        if self.watch_only.load(Ordering::SeqCst) && method != WATCH {
            return 0;
        }
        self.mode.load(Ordering::SeqCst)
    }
}
impl Checker for Failing {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(async move {
            let n = q.items.len();
            match self.on(&q.method) {
                0 => Ok(vec![true; n]),
                1 => Err(Failed("engine down".into())),
                2 => panic!("engine down"),
                3 => std::future::pending().await,
                _ => Ok(vec![true; n - 1]),
            }
        })
    }
    fn lister(&self) -> Option<&dyn Lister> {
        Some(self)
    }
}
impl Lister for Failing {
    fn readable<'a>(&'a self, l: &'a Listing) -> BoxFuture<'a, Result<Readable, Failed>> {
        Box::pin(async move {
            match self.on(&l.method) {
                1 => Err(Failed("engine down".into())),
                2 => panic!("engine down"),
                3 => std::future::pending().await,
                _ => Ok(Readable::All),
            }
        })
    }
}

/// TestACheckerThatCannotAnswerFailsTheRead, and each way an engine fails
/// held to the call it fails: no answer is served on an engine error, a
/// panic, a timeout or an answer of the wrong length -- not of a Get, a List,
/// a write, the rows a select carried, a Watch's opening, nor a row a Watch
/// re-reads -- and nothing is written.
#[tokio::test]
async fn a_checker_that_cannot_answer_fails_the_call() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    for (mode, name, code) in [
        (1, "an error", "Unavailable"),
        (2, "a panic", "Unavailable"),
        (3, "no answer", "DeadlineExceeded"),
        (4, "an answer of the wrong length", "Unavailable"),
    ] {
        let engine = Arc::new(Failing::default());
        let guard = |entities: &[&str]| {
            transport::relations(
                engine.clone(),
                Options {
                    entities: entities.iter().map(|v| v.to_string()).collect(),
                    timeout: Duration::from_millis(50),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let c = b.serve(Some(guard(&["app.Robot", "app.Cell"])));
        let carried = b.serve(Some(guard(&["app.Cell"])));
        // A Watch that has sent a row, before the engine fails.
        let mut s = c
            .robots
            .watch(serde_json::from_value(json!({"filters":[{"ref":key(robot)}]})).unwrap())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), s.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let failed = |a: Answer, what: &str| {
            assert_eq!(a.code(), code, "{name}: {what}: {a:?}");
        };
        engine.mode.store(mode, Ordering::SeqCst);
        failed(ask!(c.robots, get, json!({"ref":key(robot)})), "a Get");
        failed(
            ask!(c.robots, get, json!({"ref":slug(key(b.tenant), "arm")})),
            "a Get by name",
        );
        failed(
            ask!(
                carried.robots,
                get,
                json!({"ref":key(robot),"select":{"cell":{"alias":true}}})
            ),
            "the rows a Get carried",
        );
        failed(
            ask!(c.robots, list, json!({"filters":[{"ref":key(robot)}]})),
            "a bounded List",
        );
        if mode != 4 {
            // A Lister answers no list of Checks: it has no wrong length.
            failed(ask!(c.robots, list, json!({})), "an open List");
        }
        failed(
            ask!(
                c.robots,
                patch,
                json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":"written"})
            ),
            "a Patch",
        );
        failed(
            ask!(
                c.robots,
                add,
                json!({"tenant":key(b.tenant),"alias":"made"})
            ),
            "an Add",
        );
        failed(
            ask!(
                c.robots,
                add_many,
                json!({"items":[{"tenant":key(b.tenant),"alias":"made"}]})
            ),
            "an AddMany",
        );
        failed(ask!(c.robots, erase, key(robot)), "an Erase");
        failed(
            first(&c, json!({"filters":[{"ref":key(robot)}]})).await,
            "a Watch opened",
        );
        // The Watch that sent the row: the write is served, and the Watch's
        // re-read of the row fails it.
        engine.watch_only.store(true, Ordering::SeqCst);
        let moved = ask!(
            c.robots,
            patch,
            json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":"moved"})
        );
        assert_eq!(moved.code(), "Ok", "{moved:?}");
        let ended = tokio::time::timeout(Duration::from_secs(10), s.message())
            .await
            .expect("the watch said nothing");
        let ended =
            answer(ended.map(|v| v.map(|v| serde_json::to_value(v.to_owned_message()).unwrap())));
        failed(ended, "a row a Watch re-read");
        let stored = b.robot(robot);
        assert_eq!(stored["keeper"], "moved", "{name}: a write was served");
        let made = b.under("app.Robot", "List", json!({}));
        assert!(
            !aliases(&made).contains(&"made".to_owned()),
            "{name}: an Add was served"
        );
    }
}

/// TestARelationCostsWhatItSays: what each call asks the engine -- a name
/// once in a call however often the request says it, the rows a list filtered
/// by an edge carries once -- and that a reference that names nothing is
/// refused before anything is asked.
#[tokio::test]
async fn a_relation_costs_what_it_says() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let d = Engine::new();
    let c = b.guarded(
        &d,
        Options {
            entities: vec!["*.*".into()],
            ..Default::default()
        },
    );
    let by_slug = slug(acme(), "arm");
    let cost = |what: &str, a: Answer, checks: usize, lists: usize| {
        assert_eq!(a.code(), "Ok", "{what}: {a:?}");
        let qs = d.take();
        assert_eq!(
            qs.len(),
            checks,
            "{what}: {a:?}: {:?}",
            qs.iter()
                .map(|q| (
                    &q.by,
                    q.items
                        .iter()
                        .map(|v| (&v.entity, v.action.as_str()))
                        .collect::<Vec<_>>()
                ))
                .collect::<Vec<_>>()
        );
        assert_eq!(d.take_listings().len(), lists, "{what}");
    };
    cost(
        "a Get by key",
        ask!(c.robots, get, json!({"ref":key(robot)})),
        1,
        0,
    );
    cost(
        "a Get by key that carries a cell",
        ask!(
            c.robots,
            get,
            json!({"ref":key(robot),"select":{"cell":{"alias":true}}})
        ),
        2,
        0,
    );
    cost(
        "a Get by slug, its tenant by alias",
        ask!(c.robots, get, json!({"ref":by_slug})),
        2,
        0,
    );
    cost(
        "a List with one tenant alias three times",
        ask!(
            c.robots,
            list,
            json!({"filters":[{"tenant":acme()},{"tenant":acme()},{"tenant":acme()}]})
        ),
        2,
        1,
    );
    cost("an open List", ask!(c.robots, list, json!({})), 1, 1);
    cost(
        "a Patch by key",
        ask!(
            c.robots,
            patch,
            json!({"ref":key(robot),"dateUpdatedForce":true})
        ),
        1,
        0,
    );
    cost(
        "a Patch by slug, its tenant by alias",
        ask!(
            c.robots,
            patch,
            json!({"ref":by_slug,"dateUpdatedForce":true})
        ),
        2,
        0,
    );
    cost("an Erase by key", ask!(c.robots, erase, absent()), 1, 0);

    let nothing = json!({"slug":{"tenant":{},"alias":"arm"}});
    let refused = |what: &str, a: Answer| {
        assert_eq!(a.code(), "InvalidArgument", "{what}: {a:?}");
        assert!(d.take().is_empty(), "{what}");
        assert!(d.take_listings().is_empty(), "{what}");
    };
    refused(
        "a Get by a slug whose tenant names nothing",
        ask!(c.robots, get, json!({"ref":nothing})),
    );
    refused(
        "a Patch by key whose edge names nothing",
        ask!(
            c.holders,
            patch,
            json!({"ref":key(b.holder),"dateUpdatedForce":true,"robot":nothing})
        ),
    );
    refused(
        "a List whose filter names nothing",
        ask!(c.robots, list, json!({"filters":[{"tenant":{}}]})),
    );

    let only = Engine::new();
    let c = b.guarded(
        &only,
        Options {
            entities: vec!["app.Robot".into()],
            ..Default::default()
        },
    );
    assert_eq!(ask!(c.cells, get, json!({"ref":key(cell)})).code(), "Ok");
    assert_eq!(ask!(c.holders, list, json!({})).code(), "Ok");
    assert!(
        only.take().is_empty(),
        "an entity nobody selected was asked about"
    );
    assert!(only.take_listings().is_empty());
}

/// TestASkipIsByTheOuterMethod: a Skip is said of the method a caller called:
/// a List skipped asks nothing, and a Watch, whose rows are read by its Get
/// and its List, is asked about with the Watch as the outer method.
#[tokio::test]
async fn a_skip_is_by_the_outer_method() {
    let b = build();
    let vs = b.sow(b.tenant, 1, "arm-");
    let d = Engine::new();
    let c = b.guarded(
        &d,
        Options {
            skip: Some(Arc::new(|m| m == LIST)),
            ..Default::default()
        },
    );
    assert_eq!(ask!(c.robots, list, json!({})).code(), "Ok");
    assert!(d.take().is_empty());
    assert!(d.take_listings().is_empty(), "a skipped List was narrowed");

    first(&c, json!({"filters":[{"ref":key(vs[0])}]}))
        .await
        .value();
    let by_op: std::collections::BTreeMap<_, _> =
        d.take().into_iter().map(|q| (q.by, q.method)).collect();
    assert_eq!(
        by_op,
        [
            (GET.to_owned(), WATCH.to_owned()),
            (LIST.to_owned(), WATCH.to_owned())
        ]
        .into(),
        "the snapshot's List was skipped with the List RPC"
    );
}

/// What a Guard installed costs a call, against none: with none, the store is
/// handed the call's packets as they were, and nothing more -- no name is
/// resolved and no call carries a decision -- so it runs the statements it
/// ran. With one, the call is decided.
#[tokio::test]
async fn no_guard_costs_nothing() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let calls = async |c: &Client| {
        ask!(
            c.robots,
            get,
            json!({"ref":slug(acme(), "arm"),"select":{"cell":{"alias":true}}})
        );
        ask!(c.robots, list, json!({"filters":[{"tenant":acme()}]}));
        ask!(
            c.robots,
            patch,
            json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(cell)})
        );
    };
    let none = b.serve(None);
    b.packets();
    calls(&none).await;
    let packets = b.packets();
    let sent: Vec<_> = packets
        .iter()
        .filter_map(|p| match p {
            Packet::Call { call, .. } => Some((call.method.clone(), call.request.clone())),
            Packet::Decided { .. } => panic!("a call with no Guard carried a decision"),
            _ => None,
        })
        .collect();
    assert_eq!(
        sent,
        [
            (
                "Get".to_owned(),
                json!({"ref":slug(acme(), "arm"),"select":{"cell":{"alias":true}}})
            ),
            ("List".to_owned(), json!({"filters":[{"tenant":acme()}]})),
            (
                "Patch".to_owned(),
                json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(cell)})
            ),
        ],
        "the store was handed what the caller sent, and nothing more"
    );

    let d = Engine::new();
    let c = b.guarded(&d, Options::default());
    calls(&c).await;
    assert!(
        b.packets()
            .iter()
            .any(|p| matches!(p, Packet::Decided { .. })),
        "a Guard installed decided nothing"
    );
    assert!(!d.take().is_empty());
}

/// A key of the layout of a random UUID, version 4: no identifier of any
/// entity's.
fn v4_key() -> [u8; 16] {
    let mut v = paydirt::mint(0);
    v[6] = 0x40 | (v[6] & 15);
    v[9] = 0xa5;
    v
}

/// What `request` asks of `method` of the robots, by name, of `c`.
async fn robots(c: &Client, method: &str, request: Value) -> Answer {
    match method {
        "Get" => ask!(c.robots, get, request),
        "Patch" => ask!(c.robots, patch, request),
        "Apply" => ask!(c.robots, apply, request),
        "Erase" => ask!(c.robots, erase, request),
        "List" => ask!(c.robots, list, request),
        "Add" => ask!(c.robots, add, request),
        "AddMany" => ask!(c.robots, add_many, request),
        _ => unreachable!("{method}"),
    }
}

/// The request of `verb` of the robots naming its row by `r`, or by nothing
/// at all: a Patch with no version, refused before a row is written, and an
/// Apply whose test holds, which writes nothing.
fn naming(verb: &str, r: Option<&Value>) -> Value {
    let mut req = match verb {
        "Get" => json!({}),
        "Patch" => json!({"keeper":"k"}),
        "Apply" => {
            json!({"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"test":{"value":{"s":""}}}]}}})
        }
        "Erase" => return r.cloned().unwrap_or(json!({})),
        _ => unreachable!("{verb}"),
    };
    if let Some(r) = r {
        req["ref"] = r.clone();
    }
    req
}

/// TestAGuardThatAllowsEverythingAnswersAsNoGuard: a Guard that allows
/// everything answers a Get, a Patch, an Apply and an Erase as no Guard does,
/// whatever the reference: a key of a row or of none, a name of a row or of
/// none, or nothing at all -- with the tenant decided too. A row whose key is
/// no identifier the Guard cannot show: not found, and not erased.
#[tokio::test]
async fn a_guard_that_allows_everything_answers_as_no_guard() {
    let b = build();
    let cell = b.cell("bay");
    let seen = b.robot_in("seen", Some(cell));
    let other = b.other();
    let walled = b.sow(other, 1, "theirs-")[0];
    let erased = b.robot_in("erased", Some(cell));
    b.erase(erased);
    let v4 = v4_key();
    // A row no Minter made: this app makes none, but a database it is put
    // over may hold one, made before it made its own keys.
    let made = b.robot_in("v4", None);
    b.fixture.execute(&format!(
        r#"UPDATE "pd_app__Robot" SET f1 = X'{}' WHERE f1 = X'{}'"#,
        hex::encode(v4),
        hex::encode(made)
    ));
    assert_eq!(b.robot(v4)["alias"], "v4");
    let random = v4_key();
    let mine = |alias: &str| slug(key(b.tenant), alias);
    let refs: Vec<(&str, Option<Value>)> = vec![
        ("key: a visible row", Some(key(seen))),
        ("key: another entity's identifier", Some(key(cell))),
        ("key: a random key", Some(key(random))),
        (
            "key: three bytes",
            Some(json!({"id":STANDARD.encode("abc")})),
        ),
        (
            "key: the identifier of no row",
            Some(key(paydirt_store::relation::none(ROBOT))),
        ),
        ("key: never made", Some(absent())),
        ("key: behind the wall", Some(key(walled))),
        ("key: erased", Some(key(erased))),
        ("name: a visible row", Some(mine("seen"))),
        ("name: nobody's", Some(mine("nobody"))),
        ("name: another tenant's", Some(slug(key(other), "theirs-a"))),
        ("name: an erased row's", Some(mine("erased"))),
        ("nothing: nil", None),
        ("nothing: an empty reference", Some(json!({}))),
        ("nothing: an empty slug", Some(json!({"slug":{}}))),
        (
            "nothing: a slug with no tenant",
            Some(json!({"slug":{"alias":"seen"}})),
        ),
        (
            "nothing: a slug with an empty tenant",
            Some(json!({"slug":{"tenant":{},"alias":"seen"}})),
        ),
    ];
    let inherent = [
        ("key: a visible row no Minter made", key(v4)),
        ("name: a visible row no Minter made", mine("v4")),
    ];
    for decided in [
        vec!["app.Robot", "app.Cell"],
        vec!["app.Robot", "app.Cell", "app.Tenant"],
    ] {
        let entities = decided.iter().map(|v| v.to_string()).collect();
        let (s, none) = (
            b.guarded(
                &Engine::new(),
                Options {
                    entities,
                    ..Default::default()
                },
            ),
            b.serve(None),
        );
        for verb in ["Get", "Patch", "Apply", "Erase"] {
            for (what, r) in &refs {
                let name = format!("tenants decided={}/{verb}/{what}", decided.len() == 3);
                if verb == "Erase" && what.ends_with("a visible row") {
                    // Erasing it is a write; each server erases a row of its own.
                    let (g, n) = (
                        b.robot_in(&format!("erase-g-{}", decided.len()), Some(cell)),
                        b.robot_in(&format!("erase-n-{}", decided.len()), Some(cell)),
                    );
                    let (got, want) = (
                        robots(&s, verb, key(g)).await,
                        robots(&none, verb, key(n)).await,
                    );
                    assert_eq!(got, want, "{name}");
                    continue;
                }
                let got = robots(&s, verb, naming(verb, r.as_ref())).await;
                let want = robots(&none, verb, naming(verb, r.as_ref())).await;
                assert_eq!(got, want, "{name}");
            }
            for (what, r) in &inherent {
                let name = format!("tenants decided={}/{verb}/{what}", decided.len() == 3);
                // The Guard first: the server with none erases the row.
                let got = robots(&s, verb, naming(verb, Some(r))).await;
                let want = robots(&none, verb, naming(verb, Some(r))).await;
                match verb {
                    "Erase" => assert_ne!(
                        got.value()["erased"],
                        true,
                        "{name}: erased a row the Guard cannot show"
                    ),
                    // Refused for the version it did not give before the row
                    // matters, with a Guard or without.
                    "Patch" => assert_eq!(got, want, "{name}"),
                    _ => assert_eq!(
                        got.code(),
                        "NotFound",
                        "{name}: a row the Guard cannot show was shown: {got:?}"
                    ),
                }
            }
        }
    }
}

/// The calls of the store a client's packets made, as `(method, request)`,
/// decided or not.
fn calls_of(ps: &[Packet]) -> Vec<(String, Value)> {
    ps.iter()
        .filter_map(|p| match p {
            Packet::Call { call, .. } | Packet::Decided { call, .. } => {
                Some((call.method.clone(), call.request.clone()))
            }
            _ => None,
        })
        .collect()
}

/// TestAnEdgeThatNamesNothingIsRefusedAsWithNoGuard: an edge in a request
/// body whose reference names nothing -- an empty one, an empty key, an empty
/// slug, a slug with no tenant, or with an empty or a malformed tenant -- is
/// refused as with no Guard: in the same words, with no name read for it, and
/// without the engine being asked about it, of an Add, an AddMany, a Patch
/// and a List filter, with the tenant decided too. The one name read a Guard
/// adds is the call's own row's, named by a name.
#[tokio::test]
async fn an_edge_that_names_nothing_is_refused_as_with_no_guard() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let slug_of = |tenant: Option<Value>, alias: Option<&str>| {
        let mut s = json!({});
        if let Some(t) = tenant {
            s["tenant"] = t;
        }
        if let Some(a) = alias {
            s["alias"] = json!(a);
        }
        json!({ "slug": s })
    };
    let robots_: Vec<(&str, Value)> = vec![
        ("an empty reference", json!({})),
        ("an empty key", json!({"id":""})),
        ("an empty slug", slug_of(None, None)),
        ("a slug with no tenant", slug_of(None, Some("x"))),
        (
            "a slug with an empty tenant",
            slug_of(Some(json!({})), Some("x")),
        ),
        (
            "a slug with a malformed tenant",
            slug_of(Some(json!({"id":STANDARD.encode("abc")})), Some("x")),
        ),
    ];
    let nothings: Vec<(&str, Value)> = vec![
        ("an empty reference", json!({})),
        ("an empty key", json!({"id":""})),
    ];
    let tenant = key(b.tenant);
    // Each call: what it is, the entity whose reference names nothing, the
    // client's service and method, and the request.
    let mut calls: Vec<(String, &str, &str, &str, Value)> = Vec::new();
    for (what, r) in &robots_ {
        calls.push((
            format!("Holder.Patch robot/{what}"),
            "app.Robot",
            "holders",
            "Patch",
            json!({"ref":key(b.holder),"dateUpdatedForce":true,"robot":r}),
        ));
        calls.push((
            format!("Holder.Add robot/{what}"),
            "app.Robot",
            "holders",
            "Add",
            json!({"tenant":tenant,"robot":r}),
        ));
    }
    for (what, r) in &nothings {
        calls.push((
            format!("Robot.Patch cell/{what}"),
            "app.Cell",
            "robots",
            "Patch",
            json!({"ref":key(robot),"dateUpdatedForce":true,"cell":r}),
        ));
        calls.push((
            format!("Robot.Add cell/{what}"),
            "app.Cell",
            "robots",
            "Add",
            json!({"tenant":tenant,"cell":r,"alias":"added"}),
        ));
        // The first item is whole, so the second is refused by its index.
        calls.push((format!("Robot.AddMany cell/{what}"), "app.Cell", "robots", "AddMany", json!({"items":[{"tenant":tenant,"cell":key(cell),"alias":"many-0"},{"tenant":tenant,"cell":r,"alias":"many-1"}]})));
    }
    for (what, r) in &nothings {
        calls.push((
            format!("Robot.Add tenant/{what}"),
            "app.Tenant",
            "robots",
            "Add",
            json!({"tenant":r,"alias":"added"}),
        ));
        calls.push((
            format!("Robot.List tenant/{what}"),
            "app.Tenant",
            "robots",
            "List",
            json!({"filters":[{"tenant":r}]}),
        ));
        calls.push((
            format!("Holder.List tenant/{what}"),
            "app.Tenant",
            "holders",
            "List",
            json!({"filters":[{"tenant":r}]}),
        ));
    }
    let call = async |c: &Client, service: &str, method: &str, req: Value| match (service, method) {
        ("holders", "Patch") => ask!(c.holders, patch, req),
        ("holders", "Add") => ask!(c.holders, add, req),
        ("holders", "List") => ask!(c.holders, list, req),
        (_, m) => robots(c, m, req).await,
    };
    let domains = [("app.Robot", ROBOT), ("app.Cell", 10), ("app.Tenant", 1)];
    for decided in [
        vec!["app.Robot", "app.Cell"],
        vec!["app.Robot", "app.Cell", "app.Tenant"],
    ] {
        let d = Engine::new();
        let entities = decided.iter().map(|v| v.to_string()).collect();
        let (s, none) = (
            b.guarded(
                &d,
                Options {
                    entities,
                    ..Default::default()
                },
            ),
            b.serve(None),
        );
        for (what, target, service, method, req) in &calls {
            let name = format!("tenants decided={}/{what}", decided.len() == 3);
            b.packets();
            let want = call(&none, service, method, req.clone()).await;
            let unguarded = calls_of(&b.packets());
            d.take();
            let got = call(&s, service, method, req.clone()).await;
            let (guarded, asked) = (calls_of(&b.packets()), d.take());
            assert_eq!(want.code(), "InvalidArgument", "{name}: no Guard: {want:?}");
            assert_eq!(got, want, "{name}");
            // The store is handed the call as with no Guard, or nothing: no
            // name is read for the edge.
            assert!(
                guarded.iter().all(|(m, _)| m != "$relation_names"),
                "{name}: a name was read: {guarded:?}"
            );
            assert!(
                guarded.is_empty() || guarded == unguarded,
                "{name}: {guarded:?} against {unguarded:?}"
            );
            let nothing =
                paydirt_store::relation::none(domains.iter().find(|v| v.0 == *target).unwrap().1);
            for q in &asked {
                for v in &q.items {
                    assert!(
                        !(v.entity == *target && v.object == nothing),
                        "{name}: asked about {target}'s None: {v:?}"
                    );
                    for l in &v.edges {
                        // The edge that names nothing is to the zero
                        // identifier; the AddMany's first item's is to its cell.
                        assert_ne!(
                            l.object, nothing,
                            "{name}: an edge was handed to the engine as {target}'s None: {l:?}"
                        );
                        if l.entity == *target {
                            assert!(l.object == [0; 16] || l.object == cell, "{name}: {l:?}");
                        }
                    }
                }
            }
        }
    }

    // Refused for the edge before the row it writes is read or asked about,
    // whatever row that is: one by a name, one the relations refuse, one
    // behind the wall and one that never was -- as the gate's read of the
    // edge refuses it first.
    let refused = b.robot_in("refused", Some(cell));
    let walled = b.sow(b.other(), 1, "theirs-")[0];
    let d = Engine::new();
    d.refuse(&[refused, walled]);
    let (s, none) = (b.guarded(&d, Options::default()), b.serve(None));
    let patch = |r: Value| json!({"ref":r,"dateUpdatedForce":true,"cell":{}});
    let want = ask!(none.robots, patch, patch(key(robot)));
    assert_eq!(want.code(), "InvalidArgument", "{want:?}");
    for r in [
        slug(key(b.tenant), "arm"),
        key(robot),
        key(refused),
        key(walled),
        absent(),
    ] {
        b.packets();
        assert_eq!(ask!(s.robots, patch, patch(r.clone())), want, "{r}");
        let read: Vec<_> = calls_of(&b.packets())
            .into_iter()
            .filter(|(m, _)| m == "$relation_names")
            .collect();
        assert!(read.is_empty(), "{r}: {read:?}");
        assert!(
            d.take().is_empty(),
            "{r}: the row of a write refused for its edge was asked about"
        );
    }
    b.erase(refused);

    let robots_now = b.under("app.Robot", "List", json!({}));
    assert_eq!(ids(&robots_now), [robot], "a robot was added");
    let holder = b.under("app.Holder", "Get", json!({"ref":key(b.holder)}));
    assert!(
        holder.get("robot").is_none_or(Value::is_null),
        "a holder was pointed at a robot"
    );
    assert_eq!(b.robot(robot)["cell"], key(cell), "a robot was moved");
}

/// TestAReferenceThatNamesNothingIsRefusedAsWithNoGuard: a reference with no
/// key and no whole name is refused by the store's validation as with no
/// Guard -- in the same words, the store handed the same call, no name read
/// for it, and nothing asked of the engine -- with the tenant decided too.
#[tokio::test]
async fn a_reference_that_names_nothing_is_refused_as_with_no_guard() {
    let b = build();
    let cell = b.cell("bay");
    b.robot_in("seen", Some(cell));
    let shapes: Vec<(&str, Option<Value>)> = vec![
        ("nil", None),
        ("empty", Some(json!({}))),
        ("an empty key", Some(json!({"id":""}))),
        ("an empty slug", Some(json!({"slug":{}}))),
        (
            "a slug with no tenant",
            Some(json!({"slug":{"alias":"seen"}})),
        ),
        (
            "a slug with an empty tenant",
            Some(json!({"slug":{"tenant":{},"alias":"seen"}})),
        ),
        (
            "a slug whose tenant's key is malformed",
            Some(json!({"slug":{"tenant":{"id":STANDARD.encode("abc")},"alias":"seen"}})),
        ),
    ];
    let request = |verb: &str, r: Option<&Value>| match verb {
        "Patch" => {
            let mut v = json!({"dateUpdatedForce":true,"keeper":"k"});
            if let Some(r) = r {
                v["ref"] = r.clone();
            }
            v
        }
        "Apply" => {
            let mut v = json!({"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"k"}}}]}}});
            if let Some(r) = r {
                v["ref"] = r.clone();
            }
            v
        }
        "List" => json!({"filters":[match r { Some(r) => json!({"ref":r}), None => json!({}) }]}),
        v => naming(v, r),
    };
    for decided in [
        vec!["app.Robot", "app.Cell"],
        vec!["app.Robot", "app.Cell", "app.Tenant"],
    ] {
        let d = Engine::new();
        let entities = decided.iter().map(|v| v.to_string()).collect();
        let (s, none) = (
            b.guarded(
                &d,
                Options {
                    entities,
                    ..Default::default()
                },
            ),
            b.serve(None),
        );
        for verb in ["Get", "Patch", "Apply", "Erase", "List"] {
            for (what, r) in &shapes {
                let name = format!("tenants decided={}/{verb}/{what}", decided.len() == 3);
                if verb == "List" && r.is_none() {
                    // A filter that is empty is no reference: it matches every row.
                    continue;
                }
                b.packets();
                let want = robots(&none, verb, request(verb, r.as_ref())).await;
                let unguarded = calls_of(&b.packets());
                d.take();
                let got = robots(&s, verb, request(verb, r.as_ref())).await;
                let (guarded, checks) = (calls_of(&b.packets()), d.take().len());
                assert_eq!(want.code(), "InvalidArgument", "{name}: {want:?}");
                assert_eq!(got, want, "{name}");
                assert!(
                    guarded.iter().all(|(m, _)| m != "$relation_names"),
                    "{name}: a name was read: {guarded:?}"
                );
                assert!(
                    guarded.is_empty() || guarded == unguarded,
                    "{name}: {guarded:?} against {unguarded:?}"
                );
                assert_eq!(
                    checks, 0,
                    "{name}: a reference that names nothing was asked about"
                );
                assert!(d.take_listings().is_empty(), "{name}");
            }
        }
    }
}

/// A transaction of the member's, as an RPC of the app's begins one, and the
/// context its calls are made in.
async fn begun(db: &Database) -> (connectrpc::RequestContext, transport::Guard) {
    begun_as(db, "member").await
}
/// [begun], as the principal of `token`.
async fn begun_as(db: &Database, token: &str) -> (connectrpc::RequestContext, transport::Guard) {
    begun_for(db, token, "Move").await
}
/// [begun_as], the transaction of an RPC `method` of app.Robot's.
async fn begun_for(
    db: &Database,
    token: &str,
    method: &str,
) -> (connectrpc::RequestContext, transport::Guard) {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "authorization",
        http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    let ctx = connectrpc::RequestContext::new(headers);
    let mut ctx = db
        .authorize(ctx, "app.Robot", method, false, true, false)
        .await
        .unwrap();
    let tx = db
        .begin(&mut ctx)
        .await
        .unwrap()
        .expect("no transaction begun");
    (ctx, tx)
}

/// `method` of `entity` asked `request` in the transaction of `ctx`.
async fn within(
    db: &Database,
    ctx: &connectrpc::RequestContext,
    entity: &str,
    method: &str,
    request: Value,
) -> Answer {
    answer(db.rpc::<Value, Value>(ctx, entity, method, &request).await)
}

/// TestRelationsAreAskedInsideATransaction: the calls an RPC of the app makes
/// in its transaction are asked about as calls of their own are, with the
/// RPC as the outer method -- and a refused read leaves the transaction
/// usable: nothing reached the store, so the reads and the writes after it go
/// on and commit.
#[tokio::test]
async fn relations_are_asked_inside_a_transaction() {
    let b = build();
    let vs = b.sow(b.tenant, 2, "arm-");
    let d = Engine::new();
    d.refuse(&[vs[0]]);
    let db = b.database(b.store(), Some(guard(&d, Options::default())));
    let (ctx, tx) = begun(&db).await;
    unread(&within(&db, &ctx, "app.Robot", "Get", json!({"ref":key(vs[0])})).await);
    let res = within(
        &db,
        &ctx,
        "app.Robot",
        "List",
        json!({"filters":[{"ref":key(vs[0])},{"ref":key(vs[1])}]}),
    )
    .await;
    assert_eq!(ids(res.value()), [vs[1]]);
    let qs = d.take();
    assert_eq!(qs.len(), 2);
    assert!(
        qs.iter().all(|q| q.method == "/app.RobotService/Move"),
        "{qs:?}"
    );
    let patched = within(
        &db,
        &ctx,
        "app.Robot",
        "Patch",
        json!({"ref":key(vs[1]),"dateUpdatedForce":true,"keeper":"after"}),
    )
    .await;
    assert_eq!(patched.code(), "Ok", "{patched:?}");
    tx.finish(true).await.unwrap();
    assert_eq!(b.robot(vs[1])["keeper"], "after");
}

/// TestAReferenceThatNamesNothingLeavesATransactionUsable: inside an RPC's
/// transaction, a request refused for a reference that names nothing -- an
/// edge's, a filter's, or the slug's tenant of the call's own row -- is
/// InvalidArgument and runs nothing in it, and the transaction goes on and
/// commits, with a Guard as with none.
#[tokio::test]
async fn a_reference_that_names_nothing_leaves_a_transaction_usable() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let empty = json!({"slug":{"tenant":{},"alias":"arm"}});
    let tenant = key(b.tenant);
    let refused: Vec<(&str, &str, &str, Value)> = vec![
        (
            "Holder.Patch robot",
            "app.Holder",
            "Patch",
            json!({"ref":key(b.holder),"dateUpdatedForce":true,"robot":empty}),
        ),
        (
            "Holder.Add robot",
            "app.Holder",
            "Add",
            json!({"tenant":tenant,"robot":empty}),
        ),
        (
            "Robot.Patch cell",
            "app.Robot",
            "Patch",
            json!({"ref":key(robot),"dateUpdatedForce":true,"cell":{}}),
        ),
        (
            "Robot.AddMany cell",
            "app.Robot",
            "AddMany",
            json!({"items":[{"tenant":tenant,"cell":{},"alias":"many"}]}),
        ),
        (
            "Robot.List tenant",
            "app.Robot",
            "List",
            json!({"filters":[{"tenant":{}}]}),
        ),
        ("Robot.Get", "app.Robot", "Get", json!({"ref":empty})),
        (
            "Robot.Patch",
            "app.Robot",
            "Patch",
            json!({"ref":empty,"dateUpdatedForce":true}),
        ),
        (
            "Robot.Apply",
            "app.Robot",
            "Apply",
            json!({"ref":empty,"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"k"}}}]}}}),
        ),
        ("Robot.Erase", "app.Robot", "Erase", empty.clone()),
    ];
    let entities = || Options {
        entities: vec!["app.Robot".into(), "app.Cell".into(), "app.Tenant".into()],
        ..Default::default()
    };
    for guarded in [false, true] {
        let keeper = format!("usable-{guarded}");
        let db = b.database(
            b.store(),
            guarded.then(|| guard(&Engine::new(), entities())),
        );
        let (ctx, tx) = begun(&db).await;
        let mut answers = Vec::new();
        for (what, entity, method, req) in &refused {
            answers.push((*what, within(&db, &ctx, entity, method, req.clone()).await));
        }
        let after = within(
            &db,
            &ctx,
            "app.Robot",
            "Patch",
            json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":keeper}),
        )
        .await;
        assert_eq!(
            after.code(),
            "Ok",
            "guard={guarded}: the transaction is not usable after the refusals: {after:?}"
        );
        tx.finish(true).await.unwrap();
        assert_eq!(b.robot(robot)["keeper"], json!(keeper), "guard={guarded}");
        for (what, answered) in answers {
            assert_eq!(
                answered.code(),
                "InvalidArgument",
                "{what}: guard={guarded}: {answered:?}"
            );
        }
    }
}

/// TestAWriteWhoseEdgeNamesNothingIsStillAskedOfTheEngine, as this app's
/// router serves it: an engine that refuses a write whose parent names no
/// row does not change what an Add or a Patch setting an edge that names
/// nothing is answered -- InvalidArgument, as with no Guard -- and nothing is
/// written.
#[tokio::test]
async fn a_write_whose_edge_names_nothing_is_answered_as_with_no_guard() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let parentless = || {
        let d = Engine::new();
        d.refuse_with(|_, v| {
            v.edges.iter().any(|l| {
                l.object == [0; 16] || l.object == paydirt_store::relation::none(l.object[9])
            })
        });
        d
    };
    let none = b.serve(None);
    for (verb, req) in [
        (
            "Add",
            json!({"tenant":key(b.tenant),"cell":{},"alias":"added"}),
        ),
        (
            "Patch",
            json!({"ref":key(robot),"dateUpdatedForce":true,"cell":{}}),
        ),
    ] {
        let want = robots(&none, verb, req.clone()).await;
        assert_eq!(want.code(), "InvalidArgument", "{verb}: {want:?}");
        let d = parentless();
        assert_eq!(
            robots(&b.guarded(&d, Options::default()), verb, req).await,
            want,
            "{verb}"
        );
    }
    assert_eq!(b.robot(robot)["cell"], key(cell), "a robot was moved");
    assert_eq!(
        ids(&b.under("app.Robot", "List", json!({}))),
        [robot],
        "a robot was added"
    );
}

/// TestARequestWithTwoFaultsMayBeAnsweredForTheOther, as this app's router
/// serves it: an Add that names its tenant by a name nobody has and sets an
/// edge that names nothing is answered as with no Guard, with the tenant
/// decided too.
#[tokio::test]
async fn a_request_with_two_faults_is_answered_as_with_no_guard() {
    let b = build();
    let req = json!({"tenant":{"alias":"nobody-has-this"},"cell":{},"alias":"added"});
    let want = ask!(b.serve(None).robots, add, req.clone());
    let everything = Options {
        entities: vec!["app.Robot".into(), "app.Cell".into(), "app.Tenant".into()],
        ..Default::default()
    };
    let got = ask!(b.guarded(&Engine::new(), everything).robots, add, req);
    assert_eq!(got, want);
}

/// TestARefusedItemOfAnAddManyIsNamedByItsIndex: an item of an AddMany whose
/// edge's target the caller may not read is refused as a read of it is --
/// PermissionDenied, in the read's words -- named by its index; and no item is
/// written.
#[tokio::test]
async fn a_refused_item_of_an_add_many_is_named_by_its_index() {
    let b = build();
    let open = b.cell("open");
    let shut = b.cell("shut");
    let d = Engine::new();
    d.refuse(&[shut]);
    let c = b.guarded(&d, Options::default());
    let item = |cell: [u8; 16], alias: &str| json!({"tenant":key(b.tenant),"cell":key(cell),"alias":alias});
    let got = ask!(
        c.robots,
        add_many,
        json!({"items":[item(open, "a"), item(shut, "b")]})
    );
    assert_eq!(got.code(), "PermissionDenied", "{got:?}");
    assert_eq!(got.message(), format!("items[1]: {UNREAD}"));
    assert!(
        ids(&b.under("app.Robot", "List", json!({}))).is_empty(),
        "an item of a refused AddMany was written"
    );
}

impl Built {
    /// A robot of the tenant in `cell` whose key is `key`, which this app
    /// makes none of: written around the servers, as a database the app is
    /// put over may hold one.
    fn plant(&self, alias: &str, cell: Option<[u8; 16]>, key: [u8; 16]) -> [u8; 16] {
        let made = self.robot_in(alias, cell);
        self.rekey("pd_app__Robot", made, key);
        key
    }

    /// The row of `table` whose key is `from` given the key `to`, and every
    /// robot in it, when it is a cell, moved with it.
    fn rekey(&self, table: &str, from: [u8; 16], to: [u8; 16]) {
        let (from, to) = (hex::encode(from), hex::encode(to));
        self.fixture.execute(&format!(
            r#"UPDATE "{table}" SET f1 = X'{to}' WHERE f1 = X'{from}'"#
        ));
        if table == "pd_app__Cell" {
            self.fixture.execute(&format!(
                r#"UPDATE "pd_app__Robot" SET f3 = X'{to}' WHERE f3 = X'{from}'"#
            ));
        }
    }
}

/// The four calls that name one row of their own: an Erase that erased
/// nothing is answered NotFound.
async fn by_row(c: &Client, verb: &str, r: Value) -> Answer {
    let req = match verb {
        "Patch" => json!({"ref":r,"dateUpdatedForce":true}),
        "Erase" => r,
        v => naming(v, Some(&r)),
    };
    match robots(c, verb, req).await {
        Answer::Ok(v) if verb == "Erase" && v["erased"] != true => {
            Answer::Err("NotFound".into(), "erased nothing".into(), "[]".into())
        }
        a => a,
    }
}

/// TestAFilterSaysNothingOfARefusedRow: a filter beside a refused row's key
/// answers alike whatever else it says of the row, and a name of a refused
/// row costs and answers what a name of none does -- with padding filters or
/// without.
#[tokio::test]
async fn a_filter_says_nothing_of_a_refused_row() {
    let b = build();
    let thing = |alias: &str| id_of(&b.under("shared.Thing", "Add", json!({"alias":alias}))["id"]);
    let (one, two) = (thing("one"), thing("two"));
    let hidden = id_of(
        &b.under(
            "app.Robot",
            "Add",
            json!({"tenant":key(b.tenant),"thing":key(one),"alias":"zz-hidden"}),
        )["id"],
    );
    let pads = b.sow(b.tenant, 9, "pad-");
    let d = Engine::new();
    d.refuse(&[hidden]);
    d.refuse(&pads);
    let c = b.guarded(&d, Options::default());
    let seen = async |padded: bool, f: Value| {
        let mut fs: Vec<Value> = if padded {
            pads.iter().map(|v| json!({"ref":key(*v)})).collect()
        } else {
            Vec::new()
        };
        fs.push(f);
        let a = ask!(c.robots, list, json!({"size":1,"filters":fs}));
        (a, d.take().len(), d.take_listings().len())
    };
    for padded in [false, true] {
        assert_eq!(
            seen(padded, json!({"ref":key(hidden),"thing":key(two)})).await,
            seen(padded, json!({"ref":key(hidden),"thing":key(one)})).await,
            "padded: {padded}"
        );
        let taken = seen(padded, json!({"ref":slug(key(b.tenant), "zz-hidden")})).await;
        let free = seen(padded, json!({"ref":slug(key(b.tenant), "zz-nobody")})).await;
        assert_eq!(free, taken, "padded: {padded}");
    }
}

/// TestANameCostsTheSameWhetherOrNotItNamesARow: a name of a refused row, of
/// a walled row, of none and of a row whose key is no identifier cost alike,
/// with the engine answering, failing and out of slots, and answer alike
/// while it fails; answering, the refused row's is PermissionDenied and the
/// rest are a name nobody has, as with no Guard.
#[tokio::test]
async fn a_name_costs_the_same_whether_or_not_it_names_a_row() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused-row", Some(cell));
    let other = b.other();
    b.sow(other, 1, "theirs-");
    b.plant("unnamed-row", Some(cell), v4_key());
    let names = [
        slug(key(b.tenant), "refused-row"),
        slug(key(other), "theirs-a"),
        slug(key(b.tenant), "nobody"),
        slug(key(b.tenant), "unnamed-row"),
    ];
    let call = async |c: &Client, verb: &str, r: &Value| match verb {
        "Get" => ask!(c.robots, get, json!({"ref":r})),
        "Patch" => ask!(
            c.robots,
            patch,
            json!({"ref":r,"dateUpdatedForce":true,"keeper":"k"})
        ),
        _ => ask!(c.robots, erase, r.clone()),
    };
    let none = b.serve(None);
    for engine in ["answering", "failing", "out of slots"] {
        let d = Engine::new();
        d.refuse(&[refused]);
        let mut o = Options::default();
        let release = Arc::new(tokio::sync::Notify::new());
        if engine == "failing" {
            d.fail("down");
        }
        if engine == "out of slots" {
            // One question holds the only slot, and every other is refused.
            o.limit = 1;
            o.timeout = Duration::from_secs(60);
        }
        let g = guard(&d, o);
        if engine == "out of slots" {
            let held = Arc::new(tokio::sync::Notify::new());
            let (h, r) = (held.clone(), release.clone());
            d.before(move |_| {
                let (h, r) = (h.clone(), r.clone());
                Box::pin(async move {
                    h.notify_one();
                    r.notified().await;
                    Ok(())
                })
            });
            let frame: paydirt_store::Frame = serde_json::from_value(
                json!({"tenant":b.tenant.to_vec(),"actor":b.holder.to_vec(),"action":GET}),
            )
            .unwrap();
            let holder = g.clone();
            tokio::spawn(async move {
                let _ = holder
                    .check(
                        Some(&frame),
                        GET,
                        GET,
                        &[paydirt_store::relation::Item::read("app.Robot", refused)],
                    )
                    .await;
            });
            held.notified().await;
            d.take();
        }
        let s = b.serve(Some(g));
        for verb in ["Get", "Patch", "Erase"] {
            let mut answers = Vec::new();
            let mut checks = Vec::new();
            for r in &names {
                answers.push(call(&s, verb, r).await);
                checks.push(d.take().len());
            }
            let name = format!("{engine}/{verb}");
            match engine {
                "answering" | "failing" => assert_eq!(
                    checks,
                    [1, 1, 1, 1],
                    "{name}: a name cost a different number of Checks"
                ),
                _ => assert!(checks.iter().all(|v| *v == checks[0]), "{name}: {checks:?}"),
            }
            if engine != "answering" {
                let said = if engine == "failing" {
                    "relation checker failed"
                } else {
                    "relation checker is busy"
                };
                assert_eq!((answers[0].code(), answers[0].message()), ("Unavailable", said), "{name}: {answers:?}");
                assert!(
                    answers.iter().all(|a| *a == answers[0]),
                    "{name}: {answers:?}"
                );
                continue;
            }
            unread(&answers[0]);
            assert_eq!(answers[1], answers[2], "{name}: walled and none");
            assert_eq!(answers[3], answers[2], "{name}: no identifier and none");
            assert_eq!(
                call(&none, verb, &names[2]).await,
                answers[2],
                "{name}: a name of no row answers otherwise than with no Guard"
            );
        }
        release.notify_one();
    }
    assert_ne!(b.robot(refused)["keeper"], "k", "a refused row was written");
}

/// TestANameIsResolvedOnce: a name is read once, through the wall, and the
/// store is handed the key it was decided as -- a name of no row its
/// entity's identifier of no row, asked about as that -- so a row given the
/// name after it was read is not the one the call reads.
#[tokio::test]
async fn a_name_is_resolved_once() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let d = Engine::new();
    d.refuse(&[refused]);
    let c = b.guarded(&d, Options::default());
    b.packets();
    let got = ask!(c.robots, get, json!({"ref":slug(key(b.tenant), "x")}));
    assert_eq!(got.code(), "NotFound", "{got:?}");
    let calls = calls_of(&b.packets());
    let read: Vec<_> = calls
        .iter()
        .filter(|(m, _)| m == "$relation_names")
        .collect();
    assert_eq!(read.len(), 1, "{calls:?}");
    let nothing = paydirt_store::relation::none(ROBOT);
    assert!(
        calls
            .iter()
            .any(|(m, r)| m == "Get" && r["ref"] == key(nothing)),
        "the store was not handed the key the name was decided as: {calls:?}"
    );
    let qs = d.take();
    assert_eq!(qs.len(), 1);
    assert_eq!(
        qs[0].items[0].object, nothing,
        "a name of no row was not asked about as its None"
    );
}

/// TestAKeyThatIsNoIdentifierIsNotShown: a row whose key is no identifier
/// cannot be named to the engine, and what cannot be asked about is not shown:
/// by key a key nobody has, without asking, the engine answering or not; left
/// out of a filter; reduced to its reference when carried; and in an open
/// List shown only where the Lister said every row.
#[tokio::test]
async fn a_key_that_is_no_identifier_is_not_shown() {
    let b = build();
    let cell = b.cell("bay");
    let unnamed = b.cell("v4-cell");
    let carrier = b.robot_in("carrier", Some(unnamed));
    let ck = v4_key();
    b.rekey("pd_app__Cell", unnamed, ck);
    let v = b.plant("v4", Some(cell), v4_key());
    let d = Engine::new();
    let c = b.guarded(&d, Options::default());
    let none = b.serve(None);

    let want = ask!(none.robots, get, json!({"ref":absent()}));
    assert_eq!(want.code(), "NotFound", "{want:?}");
    assert_eq!(ask!(c.robots, get, json!({"ref":key(v)})), want);
    // Without asking, so the same while the engine cannot answer.
    d.fail("down");
    assert_eq!(ask!(c.robots, get, json!({"ref":key(v)})), want);
    d.heal();
    let res = ask!(c.robots, list, json!({"filters":[{"ref":key(v)}]}));
    assert!(ids(res.value()).is_empty(), "{res:?}");
    assert!(
        d.take().is_empty(),
        "a key that is no identifier was asked about"
    );

    // Carried: a cell with no identifier is its reference.
    let got = ask!(
        c.robots,
        get,
        json!({"ref":key(carrier),"select":{"cell":{"alias":true}}})
    );
    assert_eq!(got.value()["cell"], key(ck), "{got:?}");

    // An open List: a list of ids holds only what could have been asked about.
    let only = [v, carrier];
    d.list_with(move |_| Ok(Readable::Ids(only.to_vec())));
    let res = ask!(c.robots, list, json!({}));
    assert_eq!(ids(res.value()), [carrier]);
    // And every row, when the Lister says every row: the adapter's word.
    d.list_with(|_| Ok(Readable::All));
    let res = ask!(c.robots, list, json!({}));
    assert!(ids(res.value()).contains(&v));

    // With no Guard it is there, so it is the relations that hid it.
    assert_eq!(ask!(none.robots, get, json!({"ref":key(v)})).code(), "Ok");
}

/// TestNoRowHoldsTheIdentifierOfNoRow: no caller may make a row under its
/// entity's identifier of no row, and a row that holds it anyway, written
/// around the servers, is never matched where the relations are installed: a
/// name of no row is NotFound and an Erase by it erases nothing, a name of a
/// refused row is PermissionDenied, and that identifier named by key is
/// answered as any key nobody has.
#[tokio::test]
async fn no_row_holds_the_identifier_of_no_row() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let d = Engine::new();
    d.refuse(&[refused]);
    let c = b.guarded(&d, Options::default());
    let nothing = paydirt_store::relation::none(ROBOT);

    let made = ask!(
        c.robots,
        add,
        json!({"id":STANDARD.encode(nothing),"tenant":key(b.tenant),"alias":"planted"})
    );
    assert_eq!(made.code(), "InvalidArgument", "{made:?}");

    b.plant("planted", None, nothing);
    let mine = |alias: &str| slug(key(b.tenant), alias);
    let nobody = |a: Answer| assert_eq!(a.code(), "NotFound", "{a:?}");
    nobody(ask!(c.robots, get, json!({"ref":mine("nobody")})));
    nobody(ask!(
        c.robots,
        patch,
        json!({"ref":mine("nobody"),"dateUpdatedForce":true,"keeper":"written"})
    ));
    nobody(by_row(&c, "Erase", mine("nobody")).await);
    for verb in ["Get", "Patch", "Erase"] {
        unread(&by_row(&c, verb, mine("refused")).await);
    }
    // By key: the engine's verdict of it, as of any key; never the row.
    nobody(ask!(c.robots, get, json!({"ref":key(nothing)})));
    nobody(by_row(&c, "Erase", key(nothing)).await);
    d.refuse(&[nothing]);
    unread(&ask!(c.robots, get, json!({"ref":key(nothing)})));
    unread(&ask!(
        c.robots,
        patch,
        json!({"ref":key(nothing),"dateUpdatedForce":true,"keeper":"written"})
    ));
    // And a name of no row is not refused for it: its None is not used.
    nobody(ask!(c.robots, get, json!({"ref":mine("nobody")})));
    let planted = b.robot(nothing);
    assert_ne!(
        planted["keeper"], "written",
        "a name of no row was written into the planted row"
    );
    assert!(
        planted.get("dateErased").is_none_or(Value::is_null),
        "a name of no row erased the planted row"
    );
}

/// TestNotFoundByKeyNeverTellsOfARowTheCallerMayNotRead: by key, NotFound is
/// answered only of a key the engine was asked about in that call and let the
/// caller read, or of a key that is no identifier, which is never put to the
/// engine and answers what it does with no Guard; PermissionDenied only of a
/// key the engine refused.
#[tokio::test]
async fn not_found_by_key_never_tells_of_a_row_the_caller_may_not_read() {
    let b = build();
    let cell = b.cell("bay");
    let walled = b.sow(b.other(), 1, "theirs-")[0];
    let erased = b.robot_in("erased", Some(cell));
    b.erase(erased);
    let random = v4_key();
    let refusing = Arc::new(AtomicBool::new(false));
    let d = Engine::new();
    let r = refusing.clone();
    d.refuse_with(move |_, _| r.load(Ordering::SeqCst));
    let (c, none) = (b.guarded(&d, Options::default()), b.serve(None));
    for refuse in [false, true] {
        for verb in ["Get", "Patch", "Apply", "Erase"] {
            let present = b.robot_in(
                &format!("present-{}-{refuse}", verb.to_lowercase()),
                Some(cell),
            );
            let keys: [(&str, Vec<u8>); 8] = [
                ("present", present.to_vec()),
                ("behind the wall", walled.to_vec()),
                ("erased", erased.to_vec()),
                ("never made", paydirt::mint(ROBOT).to_vec()),
                ("of no row", paydirt_store::relation::none(ROBOT).to_vec()),
                ("another entity's", cell.to_vec()),
                ("a random key", random.to_vec()),
                ("no key", b"abc".to_vec()),
            ];
            for (what, k) in keys {
                let name = format!("{verb}/{what}/refusing={refuse}");
                refusing.store(refuse, Ordering::SeqCst);
                let r = json!({"id":STANDARD.encode(&k)});
                let got = by_row(&c, verb, r.clone()).await;
                let asked: Vec<_> = d
                    .take()
                    .into_iter()
                    .flat_map(|q| q.items)
                    .filter(|v| v.action.is_read())
                    .map(|v| v.object.to_vec())
                    .collect();
                if matches!(what, "another entity's" | "a random key" | "no key") {
                    assert!(
                        !asked.contains(&k),
                        "{name}: a key that is no identifier was asked about"
                    );
                    refusing.store(false, Ordering::SeqCst);
                    assert_eq!(got, by_row(&none, verb, r).await, "{name}");
                    continue;
                }
                assert!(
                    asked.contains(&k),
                    "{name}: an identifier was not asked about"
                );
                if got.code() == "NotFound" {
                    assert!(
                        !refuse,
                        "{name}: NotFound of a key the engine refused: {got:?}"
                    );
                }
                if got.code() == "PermissionDenied" {
                    assert!(
                        refuse,
                        "{name}: PermissionDenied of a key the engine allowed: {got:?}"
                    );
                }
                if refuse {
                    unread(&got);
                }
            }
        }
    }
}

/// TestARefusalByNameIsOnlyInTheCallersTenant: with the engine refusing
/// every read, a name is PermissionDenied only when it resolves, through the
/// wall, to a row of the caller's own tenant; one of another tenant's, of a
/// row erased and one nobody has are NotFound, as with no Guard.
#[tokio::test]
async fn a_refusal_by_name_is_only_in_the_callers_tenant() {
    let b = build();
    let cell = b.cell("bay");
    b.robot_in("mine", Some(cell));
    let other = b.other();
    b.sow(other, 1, "theirs-");
    let gone = b.robot_in("gone", Some(cell));
    b.erase(gone);
    let d = Engine::new();
    d.refuse_action(Action::read());
    let (c, none) = (b.guarded(&d, Options::default()), b.serve(None));
    for verb in ["Get", "Patch", "Apply", "Erase"] {
        unread(&by_row(&c, verb, slug(key(b.tenant), "mine")).await);
        for r in [
            slug(key(other), "theirs-a"),
            slug(key(b.tenant), "gone"),
            slug(key(b.tenant), "nobody"),
        ] {
            let got = by_row(&c, verb, r.clone()).await;
            assert_eq!(got.code(), "NotFound", "{verb}: {r}: {got:?}");
            assert_eq!(got, by_row(&none, verb, r).await, "{verb}");
        }
    }
}

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// TestARefusalCarriesNothingOfTheRow: every refused read is the same
/// answer, whichever row, by key or by name, whatever the call: no key a
/// name resolved to, no detail -- and it is not logged.
#[tokio::test]
async fn a_refusal_carries_nothing_of_the_row() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned())));
    let b = build();
    let cell = b.cell("bay");
    let one = b.robot_in("one", Some(cell));
    let two = b.robot_in("two", Some(cell));
    let d = Engine::new();
    d.refuse(&[one, two]);
    let c = b.guarded(&d, Options::default());
    for verb in ["Get", "Patch", "Apply", "Erase"] {
        for r in [
            key(one),
            key(two),
            slug(key(b.tenant), "one"),
            slug(key(b.tenant), "two"),
        ] {
            unread(&by_row(&c, verb, r).await);
        }
    }
    let ids = [one, two].map(|v| paydirt::format_id(&v).unwrap());
    let logged: Vec<_> = HEARD
        .lock()
        .unwrap()
        .iter()
        .filter(|l| ids.iter().any(|v| l.contains(v.as_str())))
        .cloned()
        .collect();
    assert!(logged.is_empty(), "a refused read was logged: {logged:?}");
}

/// TestAnRPCOfTheAppsReadsAsTheGetItReadsThrough: the app's own RPCs read
/// the row they name through the Get, and pass on what it answers. A Move of
/// a robot the caller may not read, or into a cell it may not read, is
/// PermissionDenied, with nothing moved and no event written; a cell nobody
/// has is still "Cell not found". The namesake that only reads answers the
/// Get's.
#[tokio::test]
async fn an_rpc_of_the_apps_reads_as_the_get_it_reads_through() {
    let b = build();
    let from = b.cell("from");
    let shut = b.cell("shut");
    let open = b.cell("open");
    let robot = b.robot_in("arm", Some(from));
    let hidden = b.robot_in("hidden", Some(from));
    let d = Engine::new();
    d.refuse(&[shut, hidden]);
    let c = b.guarded(&d, Options::default());
    let r#move = async |r: [u8; 16], to: [u8; 16]| {
        ask!(c.robots, r#move, json!({"ref":key(r),"to":key(to)}))
    };
    b.packets();
    unread(&r#move(hidden, open).await);
    unread(&r#move(robot, shut).await);
    let err = r#move(robot, paydirt::mint(10)).await;
    assert_eq!(
        (err.code(), err.message()),
        ("NotFound", "Cell not found"),
        "{err:?}"
    );
    for v in [robot, hidden] {
        assert_eq!(b.robot(v)["cell"], key(from));
    }
    let events: Vec<_> = calls_of(&b.packets())
        .into_iter()
        .filter(|(m, _)| m.starts_with("$event"))
        .collect();
    assert!(
        events.is_empty(),
        "the event of a refused move was written: {events:?}"
    );
    let moved = r#move(robot, open).await;
    assert_eq!(
        moved.code(),
        "Ok",
        "an allowed move is refused, so this proved nothing: {moved:?}"
    );
    assert!(
        calls_of(&b.packets())
            .iter()
            .any(|(m, _)| m.starts_with("$event")),
        "an allowed move wrote no event"
    );
    unread(&ask!(c.robots, seal, key(hidden)));
}

/// TestAGuardThatAllowsEverythingChangesNothing: the same requests with no
/// Guard and with one that allows every row and lists every row answer the
/// same -- by key and by name, filters by key and by alias, pages and their
/// `next`, selects, a Patch, an Apply, an Erase, an edge by a name of no row,
/// the Adds, a Watch's snapshot -- and a Guard made and not installed is
/// never asked.
#[tokio::test]
async fn a_guard_that_allows_everything_changes_nothing() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let more = b.sow(b.tenant, 5, "arm-");
    let unused = Engine::new();
    unused.refuse(&[robot, cell]);
    let _made = guard(
        &unused,
        Options {
            entities: vec!["*.*".into()],
            ..Default::default()
        },
    );
    let all = Engine::new();
    let none = b.serve(None);
    let asked = b.guarded(
        &all,
        Options {
            entities: vec!["*.*".into()],
            ..Default::default()
        },
    );
    let named = |alias: &str| slug(acme(), alias);
    let sel = json!({"alias":true,"cell":{"alias":true,"tenant":{"alias":true}}});
    // A write's answer with what each server made of it alone taken out.
    let made = |mut a: Answer| {
        if let Answer::Ok(v) = &mut a {
            for k in ["id", "dateCreated", "dateUpdated", "alias"] {
                v.as_object_mut().unwrap().remove(k);
            }
        }
        a
    };
    // `$e` asked of each, with `$c` the client: no Guard first.
    macro_rules! same {
        ($what:expr, $c:ident => $e:expr) => {{
            let want = {
                let $c = &none;
                $e
            };
            let got = {
                let $c = &asked;
                $e
            };
            assert_eq!(got, want, "{}", $what);
        }};
    }
    for r in [key(robot), named("arm"), named("nobody"), absent()] {
        same!(format!("Get {r}"), c => ask!(c.robots, get, json!({"ref":r,"select":sel})));
    }
    for fs in [
        json!([]),
        json!([{"tenant":acme()}]),
        json!([{"ref":key(robot)},{"ref":named("arm-b")},{"ref":key(more[3])}]),
    ] {
        for order in ["ROBOT_LIST_ORDER_UNSPECIFIED", "ROBOT_LIST_ORDER_ALIAS"] {
            let pages = async |c: &Client| {
                let mut out = Vec::new();
                let mut after = String::new();
                loop {
                    let a = ask!(
                        c.robots,
                        list,
                        json!({"size":2,"after":after,"order":order,"select":sel,"filters":fs})
                    );
                    after = match &a {
                        Answer::Ok(v) => v["next"].as_str().unwrap_or_default().to_owned(),
                        _ => String::new(),
                    };
                    out.push(a);
                    if after.is_empty() {
                        return out;
                    }
                }
            };
            same!(format!("List {fs} {order}"), c => pages(c).await);
        }
    }
    let unstamped = |mut a: Answer| {
        if let Answer::Ok(v) = &mut a {
            v.as_object_mut().unwrap().remove("dateUpdated");
        }
        a
    };
    same!("Patch", c => unstamped(ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true}))));
    same!("Apply", c => unstamped(ask!(c.robots, apply, json!({"ref":named("arm"),"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},"test":{"value":{"s":"arm"}}}]}}}))));
    same!("Erase", c => ask!(c.robots, erase, absent()));
    same!("Holder.Patch", c => ask!(c.holders, patch, json!({"ref":key(b.holder),"dateUpdatedForce":true,"robot":named("nobody")})));
    let adding =
        |alias: &str, tenant: Value| json!({"tenant":tenant,"cell":key(cell),"alias":alias});
    let mut n = 0;
    same!("Add", c => {
        n += 1;
        made(ask!(c.robots, add, adding(&format!("made-{n}"), acme())))
    });
    same!("Add a name taken", c => made(ask!(c.robots, add, adding("arm", acme()))));
    same!("Add to a tenant nobody has", c => made(ask!(c.robots, add, adding("nobody", json!({"alias":"nobody"})))));
    same!("AddMany", c => ask!(c.robots, add_many, json!({"items":[adding("", acme()), adding("arm", acme())]})));
    same!("Holder.Add", c => ask!(c.holders, add, json!({"tenant":acme(),"robot":named("nobody")})));
    assert!(
        !all.take().is_empty(),
        "the Guard was not asked, so this compared nothing"
    );
    assert!(
        !all.take_listings().is_empty(),
        "the Lister was not asked, so this compared nothing"
    );

    let watch = json!({"filters":[{"ref":key(robot)},{"ref":key(more[0])}]});
    assert_eq!(
        first(&asked, watch.clone()).await,
        first(&none, watch).await
    );
    assert!(unused.take().is_empty());
    assert!(unused.take_listings().is_empty());
}

/// The verdicts of the decided calls of `ps`.
fn verdicts(ps: &[Packet]) -> Vec<paydirt_store::relation::Verdict> {
    ps.iter()
        .filter_map(|p| match p {
            Packet::Decided { verdict, .. } => Some(verdict.clone()),
            _ => None,
        })
        .collect()
}

/// A write the relations refuse of a row the caller may read -- a Patch, an
/// Apply, an Erase -- and an Add or an AddMany they refuse, are
/// PermissionDenied in a write's words, and nothing is written.
#[tokio::test]
async fn a_write_the_relations_refuse_is_refused_in_a_writes_words() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let d = Engine::new();
    d.refuse_with(|_, v| !v.action.is_read());
    let c = b.guarded(&d, Options::default());
    let refused = |what: &str, a: Answer| {
        assert_eq!(a.code(), "PermissionDenied", "{what}: {a:?}");
        assert!(a.message().ends_with(paydirt_store::relation::REFUSED), "{what}: {a:?}");
    };
    refused("a Patch", ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":"written"})));
    let entry = json!({"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"written"}}});
    refused("an Apply", ask!(c.robots, apply, json!({"ref":key(robot),"patch":{"delta":{"entries":[entry]}}})));
    refused("an Erase", ask!(c.robots, erase, key(robot)));
    refused("an Add", ask!(c.robots, add, json!({"tenant":key(b.tenant),"alias":"made"})));
    refused("an AddMany", ask!(c.robots, add_many, json!({"items":[{"tenant":key(b.tenant),"alias":"made"}]})));
    let stored = b.robot(robot);
    assert_ne!(stored["keeper"], "written");
    assert_eq!(ids(&b.under("app.Robot", "List", json!({}))), [robot], "a row was added or erased");
}

/// A call past the most items or filters a call may have is sent undecided,
/// marked so, and refused by the store as with no Guard; nothing is asked.
#[tokio::test]
async fn a_call_past_its_most_is_refused_as_with_no_guard() {
    let b = build();
    let d = Engine::new();
    let (c, none) = (b.guarded(&d, Options::default()), b.serve(None));
    let items: Vec<Value> = (0..paydirt_store::MOST_ITEMS + 1)
        .map(|i| json!({"tenant":key(b.tenant),"alias":format!("arm-{i}")}))
        .collect();
    let filters: Vec<Value> = (0..paydirt_store::MOST_FILTERS + 1).map(|_| json!({"ref":absent()})).collect();
    for (what, verb, req) in [("an AddMany", "AddMany", json!({"items":items})), ("a List", "List", json!({"filters":filters}))] {
        b.packets();
        let got = robots(&c, verb, req.clone()).await;
        assert_ne!(got.code(), "Ok", "{what}: answered past its most");
        assert!(verdicts(&b.packets()).iter().all(|v| v.invalid), "{what}: not marked");
        let want = robots(&none, verb, req).await;
        assert_eq!(want.code(), "InvalidArgument", "{what}: {want:?}");
        assert_eq!(got, want, "{what}");
        assert!(d.take().is_empty() && d.take_listings().is_empty(), "{what}: asked");
    }
}

/// A call sent to be refused by validation -- a reference in it names
/// nothing -- is marked so; and a call so marked that the store does not
/// refuse, and that reaches a row, fails rather than answers: a Get, a List,
/// a Patch, an Add and an Erase.
#[tokio::test]
async fn a_call_marked_undecided_that_reaches_a_row_fails() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let c = b.guarded(&Engine::new(), Options::default());
    b.packets();
    let a = ask!(c.robots, get, json!({"ref":{"slug":{"tenant":{},"alias":"arm"}}}));
    assert_eq!(a.code(), "InvalidArgument", "{a:?}");
    let vs = verdicts(&b.packets());
    assert!(!vs.is_empty() && vs.iter().all(|v| v.invalid), "{vs:?}");

    let frame: paydirt_store::Frame = serde_json::from_value(json!({"tenant":b.tenant.to_vec(),"actor":b.holder.to_vec(),"action":GET})).unwrap();
    let marked = paydirt_store::relation::Verdict { invalid: true, ..Default::default() };
    let mut store = b.store();
    for (method, request) in [
        ("Get", json!({"ref":key(robot)})),
        ("List", json!({})),
        ("Patch", json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":"written"})),
        ("Add", json!({"tenant":key(b.tenant),"alias":"made"})),
        ("Erase", key(robot)),
    ] {
        let id = format!("marked-{method}");
        store.handle(Packet::Begin { id: id.clone(), frame: frame.clone() }).unwrap();
        let call = Call { entity: "app.Robot".into(), method: method.into(), request };
        let e = store
            .handle(Packet::Decided { id: id.clone(), call, reads: None, verdict: marked.clone() })
            .expect_err(method);
        assert_eq!((e.code.as_str(), e.message.as_str()), ("internal", paydirt_store::relation::UNDECIDED_ROW), "{method}");
        let _ = store.handle(Packet::Finish { id, commit: false });
    }
    assert_ne!(b.robot(robot)["keeper"], "written");
    assert_eq!(ids(&b.under("app.Robot", "List", json!({}))), [robot]);
}

/// A Watch's request carrying the mark the template sets once it asked a
/// Watch's opening -- sent from outside, as raw JSON over Connect -- is still
/// asked about when it is opened: the store is handed what the typed message
/// holds, and the mark is no field of it.
#[tokio::test]
async fn a_watch_marked_opened_from_outside_is_still_asked_about() {
    let b = build();
    let cell = b.cell("bay");
    let refused = b.robot_in("refused", Some(cell));
    let d = Engine::new();
    d.refuse(&[refused]);
    let db = b.database(b.store(), Some(guard(&d, Options::default())));
    let json = json!({"filters":[{"ref":{"slug":{"tenant":key(b.tenant),"alias":"refused"}}}], paydirt_store::relation::OPENED: true}).to_string();
    let mut body = vec![0u8];
    body.extend((json.len() as u32).to_be_bytes());
    body.extend(json.as_bytes());
    let (_, first) = tokio::time::timeout(
        Duration::from_secs(10),
        paydirt_test::raw(
            router(db, "relation".into()),
            WATCH,
            &[("content-type", "application/connect+json"), ("authorization", "Bearer member")],
            body,
        ),
    )
    .await
    .expect("the watch said nothing");
    let said = String::from_utf8_lossy(&first);
    assert!(said.contains("permission_denied") && said.contains(UNREAD), "{said}");
    assert!(d.take().iter().any(|q| q.by == GET), "the opening was not asked about");
}

/// A row's past is held to the row: a read of it -- its state at a time,
/// what was said of it, what an event said -- as the row's Get, and a write
/// to it -- an event begun of it, the facts an event says of it, an event's
/// children, a correction, a redaction -- as the row's Patch: refused as
/// those are, in their words. Of an entity the Guard does not decide, and of
/// a row the relations allow, the call goes on. A tenant's past expired is
/// the deployment's, and refused where the Guard decides the entity.
#[tokio::test]
async fn a_rows_past_is_held_to_the_row() {
    let b = build();
    let (from, to) = (b.cell("from"), b.cell("to"));
    let open = b.robot_in("open", Some(from));
    let refused = b.robot_in("refused", Some(from));
    let unwritable = b.robot_in("unwritable", Some(from));
    // Each robot's move is an event, and facts, of it.
    let plain = b.serve(None);
    for v in [open, refused, unwritable] {
        let a = ask!(plain.robots, r#move, json!({"ref":key(v),"to":key(to)}));
        assert_eq!(a.code(), "Ok", "{a:?}");
    }
    let unguarded = b.database(b.store(), None);
    let (ctx, tx) = begun(&unguarded).await;
    let mut said = std::collections::HashMap::new();
    for v in [open, refused, unwritable, from] {
        let entity = if v == from { "app.Cell" } else { "app.Robot" };
        let a = within(&unguarded, &ctx, entity, "$statements", json!({"subject":STANDARD.encode(v)})).await;
        let groups = a.value().as_array().unwrap().clone();
        let event = groups.first().map(|g| g["event"].clone()).unwrap_or_default();
        let fact = groups.first().map(|g| g["rows"][0]["id"].clone()).unwrap_or_default();
        said.insert(v, (event, fact));
    }
    drop(tx.finish(false).await);
    assert!(said[&refused].0.is_string() && said[&refused].1.is_string(), "no past was said: {said:?}");

    let d = Engine::new();
    judging(&d, &[refused], &[unwritable], false);
    let db = b.database(
        b.store(),
        Some(guard(&d, Options { entities: vec!["app.Robot".into()], ..Default::default() })),
    );
    let (ctx, tx) = begun(&db).await;
    let s = |v: [u8; 16]| json!(STANDARD.encode(v));
    let at = "2100-01-01T00:00:00Z";
    let calls = |v: [u8; 16]| {
        let (event, fact) = said[&v].clone();
        vec![
            ("$state", false, json!({"ref":key(v),"at":at})),
            ("$statements", false, json!({"subject":s(v)})),
            ("$statements", false, json!({"event":event})),
            ("$begin_event", true, json!({"subject":s(v),"kind":"robot.move"})),
            ("$event_facts", true, json!({"event":event,"before":{"id":s(v)},"after":{"id":s(v)}})),
            ("$event_children", true, json!({"event":event,"children":[{"entity":"app.Robot","subject":s(v)}]})),
            ("$correct_fact", true, json!({"event":event,"target":fact})),
            ("$correct_event", true, json!({"event":event,"target":event})),
            ("$redact_reason", true, json!({"ref":{"id":event}})),
        ]
    };
    for (method, write, request) in calls(refused) {
        unread(&within(&db, &ctx, "app.Robot", method, request).await);
        let by = if write { "Patch" } else { "Get" };
        let qs = d.take();
        assert!(
            qs.iter().any(|q| q.by == format!("/app.RobotService/{by}")),
            "{method} was not asked as the robot's {by}: {qs:?}"
        );
    }
    for (method, write, request) in calls(unwritable) {
        let a = within(&db, &ctx, "app.Robot", method, request).await;
        if write {
            assert_eq!(
                (a.code(), a.message()),
                ("PermissionDenied", paydirt_store::relation::REFUSED),
                "{method}"
            );
        } else {
            assert_ne!(a.code(), "PermissionDenied", "{method}: {a:?}");
        }
    }
    for (method, _, request) in calls(open) {
        let a = within(&db, &ctx, "app.Robot", method, request).await;
        assert_ne!(a.code(), "PermissionDenied", "{method}: {a:?}");
    }
    d.take();
    let a = within(&db, &ctx, "app.Cell", "$statements", json!({"subject":s(from)})).await;
    assert_ne!(a.code(), "PermissionDenied", "{a:?}");
    assert!(d.take().is_empty(), "the past of an entity not decided was asked about");
    let a = within(&db, &ctx, "app.Robot", "$expire_past", json!({})).await;
    assert_eq!(
        (a.code(), a.message()),
        ("Unimplemented", paydirt_store::relation::UNHELD),
        "a tenant's past expired"
    );
    drop(tx.finish(false).await);
}

// The write half (payday's relation_write_test.go): the Check a Patch, an
// Apply or an Erase makes of the row it names carries the write beside the
// read, and an Add and an AddMany are asked with the edges the new rows are
// put under.

/// An engine that refuses the reads of `reads` and, of every other action,
/// the objects in `writes` -- or every one, when `every` is set.
fn judging(d: &Engine, reads: &[[u8; 16]], writes: &[[u8; 16]], every: bool) {
    let (reads, writes) = (reads.to_vec(), writes.to_vec());
    d.refuse_with(move |_, v| {
        if v.action.is_read() {
            reads.contains(&v.object)
        } else {
            every || writes.contains(&v.object)
        }
    });
}

/// The request of `verb` -- a Patch, an Apply or an Erase -- of the row `r`
/// names, writing `keeper`.
fn writing(verb: &str, r: &Value) -> Value {
    match verb {
        "Patch" => json!({"ref":r,"dateUpdatedForce":true,"keeper":"written"}),
        "Apply" => {
            json!({"ref":r,"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"written"}}}]}}})
        }
        "Erase" => r.clone(),
        _ => unreachable!("{verb}"),
    }
}
const WRITES: [&str; 3] = ["Patch", "Apply", "Erase"];

/// Fails unless the robot `id` is as it was made: not written, not erased.
#[track_caller]
fn unwritten(b: &Built, id: [u8; 16]) {
    let row = b.under("app.Robot", "List", json!({}));
    let got = row["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| id_of(&v["id"]) == id)
        .unwrap_or_else(|| panic!("{} was erased", hex::encode(id)));
    assert_ne!(got["keeper"], "written", "a write was made");
}

/// Every question `by` asked that asks about a write.
fn writes_of(qs: Vec<Query>, by: &str) -> Vec<Query> {
    qs.into_iter()
        .filter(|q| q.by == by && q.items.iter().any(|v| !v.action.is_read()))
        .collect()
}

/// The edge `field` of `v`.
fn edge_of<'a>(v: &'a paydirt_store::relation::Item, field: &str) -> Option<&'a paydirt_store::relation::Link> {
    v.edges.iter().find(|l| l.field == field)
}

/// The writes the store was handed among `ps`.
fn written(ps: &[Packet]) -> Vec<String> {
    calls_of(ps)
        .into_iter()
        .map(|(m, _)| m)
        .filter(|m| matches!(m.as_str(), "Patch" | "Apply" | "Erase" | "Add" | "AddMany"))
        .collect()
}

/// TestAWriteNeedsARead: a Patch, an Apply and an Erase of a row the caller
/// may not read is refused as a read, whatever the engine says of the write:
/// by key -- a row that is there, one behind the wall, one erased and one
/// never made -- one answer and one Check; by a name, a refused row's is
/// refused, and a walled row's, no row's and that of a row with no
/// identifier answer as a name nobody has does with no Guard, on one Check
/// each. With the engine failing or out of slots every one answers alike.
/// Nothing is written.
#[tokio::test]
async fn a_write_needs_a_read() {
    let b = build();
    let cell = b.cell("bay");
    let target = b.robot_in("refused-row", Some(cell));
    let other = b.other();
    let walled = b.sow(other, 1, "theirs-")[0];
    let erased = b.robot_in("erased-row", Some(cell));
    b.erase(erased);
    let unnamed = b.plant("unnamed-row", Some(cell), v4_key());
    let absent = paydirt::mint(ROBOT);
    let keys = [key(target), key(walled), key(erased), key(absent)];
    let names = [
        slug(key(b.tenant), "refused-row"),
        slug(key(other), "theirs-a"),
        slug(key(b.tenant), "nobody"),
        slug(key(b.tenant), "unnamed-row"),
    ];
    let none = b.serve(None);
    for engine in ["answering", "failing", "out of slots"] {
        for every in [true, false] {
            let d = Engine::new();
            judging(&d, &[target, walled, erased, absent], &[], every);
            let mut o = Options::default();
            let release = Arc::new(tokio::sync::Notify::new());
            if engine == "failing" {
                d.fail("down");
            }
            if engine == "out of slots" {
                o.limit = 1;
                o.timeout = Duration::from_secs(60);
            }
            let g = guard(&d, o);
            if engine == "out of slots" {
                let held = Arc::new(tokio::sync::Notify::new());
                let (h, r) = (held.clone(), release.clone());
                d.before(move |_| {
                    let (h, r) = (h.clone(), r.clone());
                    Box::pin(async move {
                        h.notify_one();
                        r.notified().await;
                        Ok(())
                    })
                });
                let frame: paydirt_store::Frame = serde_json::from_value(
                    json!({"tenant":b.tenant.to_vec(),"actor":b.holder.to_vec(),"action":GET}),
                )
                .unwrap();
                let holder = g.clone();
                tokio::spawn(async move {
                    let _ = holder
                        .check(
                            Some(&frame),
                            GET,
                            GET,
                            &[paydirt_store::relation::Item::read("app.Robot", target)],
                        )
                        .await;
                });
                held.notified().await;
                d.take();
            }
            let s = b.serve(Some(g));
            for verb in WRITES {
                for (by, refs) in [("by key", &keys), ("by name", &names)] {
                    let name = format!("{engine}/every write refused={every}/{verb}/{by}");
                    let (mut answers, mut checks) = (Vec::new(), Vec::new());
                    for r in refs.iter() {
                        answers.push(robots(&s, verb, writing(verb, r)).await);
                        checks.push(d.take().len());
                    }
                    if engine != "out of slots" {
                        assert!(checks.iter().all(|v| *v == checks[0]), "{name}: {checks:?}");
                    }
                    assert!(
                        answers.iter().all(|a| a.message() != paydirt_store::relation::REFUSED),
                        "{name}: a refused read was answered as a refused write: {answers:?}"
                    );
                    match (engine, by) {
                        ("failing" | "out of slots", _) => {
                            let code = "Unavailable";
                            assert_eq!(answers[0].code(), code, "{name}: {answers:?}");
                            assert!(answers.iter().all(|a| *a == answers[0]), "{name}: {answers:?}");
                        }
                        (_, "by key") => {
                            assert_eq!(checks[0], 1, "{name}: a write is not one Check");
                            for a in &answers {
                                unread(a);
                            }
                        }
                        _ => {
                            assert_eq!(checks[0], 1, "{name}: a write is not one Check");
                            unread(&answers[0]);
                            assert_eq!(answers[1], answers[2], "{name}: walled and none");
                            assert_eq!(answers[3], answers[2], "{name}: no identifier and none");
                            assert_eq!(
                                robots(&none, verb, writing(verb, &refs[2])).await,
                                answers[2],
                                "{name}: a name of no row answers otherwise than with no Guard"
                            );
                        }
                    }
                }
            }
            release.notify_one();
        }
    }
    for v in [target, unnamed] {
        unwritten(&b, v);
    }
    let theirs = b.under_in(other, "app.Robot", "Get", json!({"ref":key(walled)}));
    assert_ne!(theirs["keeper"], "written");
}

/// TestAWriteTheCallerMayReadAndNotMakeIsPermissionDenied: the read allowed
/// and the write refused, in the one Check the call makes, is PermissionDenied
/// in one fixed message before anything is written, by key and by name; a
/// name of no row is never PermissionDenied; both allowed, the write is made
/// on the same one Check.
#[tokio::test]
async fn a_write_the_caller_may_read_and_not_make_is_permission_denied() {
    let b = build();
    let cell = b.cell("bay");
    let target = b.robot_in("target", Some(cell));
    for verb in WRITES {
        for (by, r) in [("by key", key(target)), ("by name", slug(key(b.tenant), "target"))] {
            let d = Engine::new();
            judging(&d, &[], &[target], false);
            let c = b.guarded(&d, Options::default());
            b.packets();
            let a = robots(&c, verb, writing(verb, &r)).await;
            assert_eq!(
                (a.code(), a.message()),
                ("PermissionDenied", paydirt_store::relation::REFUSED),
                "{verb} {by}: {a:?}"
            );
            unwritten(&b, target);
            assert!(written(&b.packets()).is_empty(), "{verb} {by}: a refused write reached the store");
            let qs = d.take();
            assert_eq!(qs.len(), 1, "{verb} {by}: a write is one Check");
            let operation = format!("/app.RobotService/{verb}");
            assert_eq!(qs[0].by, operation);
            assert_eq!(qs[0].method, qs[0].by, "the outer method is the operation");
            let items = &qs[0].items;
            assert_eq!(items.len(), 2);
            assert!(items[0].action.is_read());
            let want = if verb == "Erase" { Action::erase() } else { Action::patch() };
            assert_eq!(items[1].action, want);
            for v in items {
                assert_eq!((v.entity.as_str(), v.object), ("app.Robot", target));
                assert!(!v.kind.is_empty());
            }
        }
    }

    // A name of no row the caller may read is asked about as the entity's
    // identifier of no row, and what the engine says of its write is not used.
    for verb in WRITES {
        let d = Engine::new();
        judging(&d, &[], &[], true);
        let c = b.guarded(&d, Options::default());
        let a = robots(&c, verb, writing(verb, &slug(key(b.tenant), "nobody"))).await;
        assert_ne!(a.code(), "PermissionDenied", "{verb}: {a:?}");
        let qs = d.take();
        assert_eq!(qs.len(), 1);
        assert_eq!(
            qs[0].items[1].object,
            paydirt_store::relation::none(ROBOT),
            "{verb}: the write of no row was not asked, so this proved nothing"
        );
    }

    for verb in WRITES {
        let d = Engine::new();
        let c = b.guarded(&d, Options::default());
        let v = b.robot_in(&format!("allowed-{}", verb.to_lowercase()), Some(cell));
        let a = robots(&c, verb, writing(verb, &key(v))).await;
        assert_eq!(a.code(), "Ok", "{verb}: {a:?}");
        let qs = d.take();
        assert_eq!(qs.len(), 1);
        assert_eq!(qs[0].items.len(), 2);
        if verb == "Erase" {
            assert!(!ids(&b.under("app.Robot", "List", json!({}))).contains(&v));
        } else {
            assert_eq!(b.robot(v)["keeper"], "written");
        }
    }
}

/// TestAnAddIsAskedWithTheEdgesItSets: an Add is one item, `{add, entity,
/// object}`, the object the entity's identifier of no row when the server
/// mints the key and the key when the caller supplies one, with every edge
/// its request sets -- named by key, or by a name resolved to the key it
/// named, and all zeroes for a name of an entity the Guard does not ask
/// about. Refused, it is PermissionDenied and nothing is written; an AddMany
/// is asked about every item in one Check, refused naming the first item
/// refused, with nothing written.
#[tokio::test]
async fn an_add_is_asked_with_the_edges_it_sets() {
    let b = build();
    let cell = b.cell("bay");
    let walled_off = b.cell("walled-off");
    let thing = id_of(&b.under("shared.Thing", "Add", json!({"alias":"widget"}))["id"]);
    let all = || Options {
        entities: ["app.Robot", "app.Cell", "app.Tenant", "shared.Thing", "app.Reading"]
            .map(String::from)
            .to_vec(),
        ..Default::default()
    };
    let robot = |alias: &str, cell: [u8; 16], tenant: Value| {
        json!({"tenant":tenant,"cell":key(cell),"thing":key(thing),"alias":alias})
    };
    const ADD: &str = "/app.RobotService/Add";

    // By name and by key.
    let d = Engine::new();
    let c = b.guarded(&d, all());
    let a = ask!(c.robots, add, robot("made", cell, acme()));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let qs = writes_of(d.take(), ADD);
    assert_eq!(qs.len(), 1, "an Add is one Check");
    assert_eq!(qs[0].items.len(), 1);
    let v = &qs[0].items[0];
    assert_eq!((v.action.clone(), v.entity.as_str()), (Action::add(), "app.Robot"));
    assert_eq!(v.object, paydirt_store::relation::none(ROBOT), "a minted key is asked about as no row");
    assert!(v.cleared.is_empty(), "an Add clears nothing");
    for (field, entity, object) in [
        ("tenant", "app.Tenant", b.tenant),
        ("cell", "app.Cell", cell),
        ("thing", "shared.Thing", thing),
    ] {
        let l = edge_of(v, field).unwrap_or_else(|| panic!("{field} is not carried"));
        assert_eq!((l.entity.as_str(), l.object), (entity, object), "{field}");
        assert!(!l.kind.is_empty(), "{field}");
    }

    // A key the caller supplies.
    let k = paydirt::mint(ROBOT);
    let mut req = robot("supplied", cell, key(b.tenant));
    req["id"] = json!(STANDARD.encode(k));
    let got = ask!(c.robots, add, req);
    assert_eq!(id_of(&got.value()["id"]), k);
    let qs = writes_of(d.take(), ADD);
    assert_eq!(qs.len(), 1);
    assert_eq!(qs[0].items[0].object, k);

    // A name of an entity not asked about is not resolved.
    let d = Engine::new();
    let c = b.guarded(
        &d,
        Options {
            entities: vec!["app.Robot".into(), "app.Cell".into()],
            ..Default::default()
        },
    );
    let a = ask!(c.robots, add, robot("unresolved", cell, acme()));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let qs = writes_of(d.take(), ADD);
    assert_eq!(qs.len(), 1);
    let l = edge_of(&qs[0].items[0], "tenant").expect("tenant is not carried");
    assert_eq!(l.object, [0; 16], "a name nothing resolved is carried as a key");

    // A robot named by its slug.
    let arm = b.robot_in("arm", Some(cell));
    let d = Engine::new();
    let c = b.guarded(&d, all());
    let a = ask!(c.readings, add, json!({"robot":slug(key(b.tenant), "arm"),"celsius":21}));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let qs = writes_of(d.take(), "/app.ReadingService/Add");
    assert_eq!(qs.len(), 1);
    assert_eq!(edge_of(&qs[0].items[0], "robot").expect("robot is not carried").object, arm);

    // The adapter refuses an Add put in the walled-off cell.
    let under = |d: &Engine| {
        d.refuse_with(move |_, v| {
            v.action == Action::add() && edge_of(v, "cell").is_some_and(|l| l.object == walled_off)
        });
    };
    let d = Engine::new();
    under(&d);
    let c = b.guarded(&d, all());
    b.packets();
    let a = ask!(c.robots, add, robot("refused", walled_off, key(b.tenant)));
    assert_eq!(
        (a.code(), a.message()),
        ("PermissionDenied", paydirt_store::relation::REFUSED),
        "{a:?}"
    );
    assert!(written(&b.packets()).is_empty(), "a refused Add reached the store");

    // An AddMany.
    let d = Engine::new();
    under(&d);
    let c = b.guarded(&d, all());
    let many = |cells: &[[u8; 16]]| {
        let items: Vec<_> = cells
            .iter()
            .zip(["many-a", "many-b", "many-c"])
            .map(|(c, a)| robot(a, *c, key(b.tenant)))
            .collect();
        json!({ "items": items })
    };
    let a = ask!(c.robots, add_many, many(&[cell, walled_off, cell]));
    assert_eq!(
        (a.code(), a.message()),
        (
            "PermissionDenied",
            format!("items[1]: {}", paydirt_store::relation::REFUSED).as_str()
        ),
        "{a:?}"
    );
    let stored = aliases(&b.under("app.Robot", "List", json!({})));
    for alias in ["refused", "many-a", "many-b", "many-c"] {
        assert!(!stored.iter().any(|v| v == alias), "{alias} was written");
    }
    let qs = writes_of(d.take(), "/app.RobotService/AddMany");
    assert_eq!(qs.len(), 1, "an AddMany is one Check");
    assert_eq!(qs[0].items.len(), 2, "two items under one parent are one question, and two parents two");

    // Allowed, it writes every row on one Check again.
    d.allow();
    let a = ask!(c.robots, add_many, many(&[cell, walled_off]));
    assert_eq!(a.value()["items"].as_array().unwrap().len(), 2);
    assert_eq!(writes_of(d.take(), "/app.RobotService/AddMany").len(), 1);
}

/// An Apply entry setting the robot's cell to `cell`, and one removing it.
fn set_cell(cell: [u8; 16]) -> Value {
    json!({"path":{"segments":[{"field":{"name":"cell"}}]},"targets":{"selectors":[{"key":{"field":{"name":"id"}}}]},"assign":{"value":{"x":STANDARD.encode(cell)}}})
}
fn remove_cell() -> Value {
    json!({"targets":{"selectors":[{"key":{"field":{"name":"cell"}}}]},"remove":{}})
}

/// TestAMovedEdgeIsAskedWithItsNewTarget: a Patch that moves an edge, and an
/// Apply whose document does, carry the row the edge is moved to -- so an
/// adapter can refuse a move under a parent the caller may not put things
/// under, and the row stays where it was. A Patch that clears the edge sets
/// none, and carries it as cleared.
#[tokio::test]
async fn a_moved_edge_is_asked_with_its_new_target() {
    let b = build();
    let from = b.cell("from");
    let to = b.cell("to");
    let closed = b.cell("closed");
    let robot = b.robot_in("arm", Some(from));
    let d = Engine::new();
    d.refuse_with(move |_, v| {
        v.action == Action::patch() && edge_of(v, "cell").is_some_and(|l| l.object == closed)
    });
    let c = b.guarded(&d, Options::default());
    for verb in ["Patch", "Apply"] {
        let moved = |cell: [u8; 16]| match verb {
            "Patch" => json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(cell)}),
            _ => json!({"ref":key(robot),"patch":{"delta":{"entries":[set_cell(cell)]}}}),
        };
        d.take();
        let a = robots(&c, verb, moved(closed)).await;
        assert_eq!(a.code(), "PermissionDenied", "{verb}: {a:?}");
        assert_eq!(b.robot(robot)["cell"], key(from), "{verb}: a refused move moved the row");
        d.take();

        let a = robots(&c, verb, moved(to)).await;
        assert_eq!(a.code(), "Ok", "{verb}: {a:?}");
        assert_eq!(b.robot(robot)["cell"], key(to));
        let qs = writes_of(d.take(), &format!("/app.RobotService/{verb}"));
        assert_eq!(qs.len(), 1);
        assert_eq!(qs[0].items[1].action, Action::patch());
        let l = edge_of(&qs[0].items[1], "cell").expect("the edge moved is not carried");
        assert_eq!(l.object, to);
        assert!(qs[0].items[0].edges.is_empty(), "the read carries edges");
        b.under("app.Robot", "Patch", json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(from)}));
    }

    // A Patch that clears it.
    d.take();
    let a = ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(closed),"cellNull":true}));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let qs = writes_of(d.take(), "/app.RobotService/Patch");
    assert_eq!(qs.len(), 1);
    assert!(qs[0].items[1].edges.is_empty());
    assert_eq!(qs[0].items[1].cleared, ["cell"]);
}

/// TestAClearedEdgeIsCarriedAsCleared: a Patch that clears an edge by its
/// `<edge>Null`, and an Apply whose document removes it, carry the edge's
/// field in what they clear and no Link for it, in the order of the entity's
/// edges; one that sets the edge carries the Link and clears nothing. A
/// Patch that sets and clears an edge in one request is the clear, as it is
/// written, and so is a document that sets and then removes it; one that
/// removes and then sets is the set. The read beside the write, and an Add,
/// clear nothing.
#[tokio::test]
async fn a_cleared_edge_is_carried_as_cleared() {
    let b = build();
    let from = b.cell("from");
    let to = b.cell("to");
    let robot = b.robot_in("arm", Some(from));
    let thing = id_of(&b.under("shared.Thing", "Add", json!({"alias":"widget"}))["id"]);
    let d = Engine::new();
    let c = b.guarded(&d, Options::default());
    let cell_of = || b.robot(robot)["cell"].clone();
    let back = || {
        b.under(
            "app.Robot",
            "Patch",
            json!({"ref":key(robot),"dateUpdatedForce":true,"cell":key(from),"thing":key(thing)}),
        );
    };
    let item = |verb: &str, qs: Vec<Query>| {
        let qs = writes_of(qs, &format!("/app.RobotService/{verb}"));
        assert_eq!(qs.len(), 1, "{verb}");
        assert!(qs[0].items[0].cleared.is_empty(), "the read clears something");
        qs[0].items[1].clone()
    };
    let patched = async |extra: Value| {
        d.take();
        let mut req = json!({"ref":key(robot),"dateUpdatedForce":true});
        req.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let a = ask!(c.robots, patch, req);
        assert_eq!(a.code(), "Ok", "{a:?}");
        item("Patch", d.take())
    };
    let applied = async |entries: Vec<Value>| {
        d.take();
        let a = ask!(c.robots, apply, json!({"ref":key(robot),"patch":{"delta":{"entries":entries}}}));
        assert_eq!(a.code(), "Ok", "{a:?}");
        item("Apply", d.take())
    };

    back();
    let v = patched(json!({"cellNull":true})).await;
    assert_eq!(v.action, Action::patch());
    assert_eq!(v.cleared, ["cell"], "a Patch by its Null");
    assert!(v.edges.is_empty());
    assert!(cell_of().is_null(), "the cell was not cleared");

    back();
    let v = patched(json!({"cellNull":true,"thingNull":true})).await;
    // The entity's edges are in the order of the model, by field number:
    // cell is 3, thing 30.
    assert_eq!(v.cleared, ["cell", "thing"], "two cleared, in the order of the edges");

    back();
    let v = patched(json!({"cell":key(to)})).await;
    assert!(v.cleared.is_empty());
    assert_eq!(edge_of(&v, "cell").expect("a set edge is not carried").object, to);

    back();
    let v = patched(json!({"cell":key(to),"cellNull":true})).await;
    assert_eq!(v.cleared, ["cell"], "set and cleared");
    assert!(edge_of(&v, "cell").is_none(), "a cleared edge is carried as set");
    assert!(cell_of().is_null(), "what was written is not what was asked about");

    back();
    let v = applied(vec![remove_cell()]).await;
    assert_eq!(v.cleared, ["cell"], "an Apply that removes it");
    assert!(v.edges.is_empty());
    assert!(cell_of().is_null());

    back();
    let remove_thing = json!({"targets":{"selectors":[{"key":{"field":{"name":"thing"}}}]},"remove":{}});
    let v = applied(vec![remove_thing, remove_cell()]).await;
    assert_eq!(v.cleared, ["cell", "thing"], "an Apply's, in the order of the edges");

    back();
    let v = applied(vec![set_cell(to)]).await;
    assert!(v.cleared.is_empty());
    assert_eq!(edge_of(&v, "cell").unwrap().object, to);

    back();
    let v = applied(vec![set_cell(to), remove_cell()]).await;
    assert_eq!(v.cleared, ["cell"], "set and then removed");
    assert!(edge_of(&v, "cell").is_none());
    assert!(cell_of().is_null());

    back();
    let v = applied(vec![remove_cell(), set_cell(to)]).await;
    assert!(v.cleared.is_empty(), "removed and then set");
    assert_eq!(edge_of(&v, "cell").unwrap().object, to);
    assert_eq!(cell_of(), key(to));

    d.take();
    let a = ask!(c.robots, add, json!({"tenant":key(b.tenant),"alias":"loose"}));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let qs = writes_of(d.take(), "/app.RobotService/Add");
    assert_eq!(qs.len(), 1);
    assert!(qs[0].items[0].cleared.is_empty(), "an Add clears something");
}

/// TestAnRPCOfTheAppsWritesThroughWhatItAsks: `Move` writes through the
/// generated Patch below it, so it is asked as a Patch is -- by the Patch,
/// under the RPC dispatched -- and refused, nothing it began is kept: not
/// the move, and not its event.
#[tokio::test]
async fn an_rpc_of_the_apps_writes_through_what_it_asks() {
    let b = build();
    let from = b.cell("from");
    let to = b.cell("to");
    let robot = b.robot_in("arm", Some(from));
    let d = Engine::new();
    judging(&d, &[], &[robot], false);
    let c = b.guarded(&d, Options::default());
    b.packets();
    let a = ask!(c.robots, r#move, json!({"ref":key(robot),"to":key(to)}));
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
    assert_eq!(b.robot(robot)["cell"], key(from));
    assert!(
        !calls_of(&b.packets()).iter().any(|(m, _)| m.starts_with("$event")),
        "the event of a refused move was written"
    );
    let qs = writes_of(d.take(), "/app.RobotService/Patch");
    assert_eq!(qs.len(), 1);
    assert_eq!(qs[0].method, "/app.RobotService/Move");
    assert_eq!(edge_of(&qs[0].items[1], "cell").expect("the cell is not carried").object, to);
}

/// TestACheckerThatCannotAnswerFailsTheWrite: an error, a panic or an answer
/// that never comes fails a write -- each kind -- and nothing is written.
#[tokio::test]
async fn a_checker_that_cannot_answer_fails_the_write() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    for (name, want) in [("an error", "Unavailable"), ("a panic", "Unavailable"), ("no answer", "DeadlineExceeded")] {
        let d = Engine::new();
        match name {
            "an error" => {
                d.fail("engine down");
            }
            "a panic" => {
                d.panic();
            }
            _ => {
                d.before(|_| Box::pin(std::future::pending()));
            }
        }
        let c = b.guarded(
            &d,
            Options {
                timeout: Duration::from_millis(20),
                ..Default::default()
            },
        );
        b.packets();
        for verb in WRITES {
            let a = robots(&c, verb, writing(verb, &key(robot))).await;
            assert_eq!(a.code(), want, "{name}: {verb}: {a:?}");
        }
        let a = ask!(c.robots, add, json!({"tenant":key(b.tenant),"alias":"failed"}));
        assert_eq!(a.code(), want, "{name}: Add: {a:?}");
        let a = ask!(c.robots, add_many, json!({"items":[{"tenant":key(b.tenant),"alias":"failed"}]}));
        assert_eq!(a.code(), want, "{name}: AddMany: {a:?}");
        assert!(!a.message().starts_with("items["), "{name}: a failure is no item's");
        unwritten(&b, robot);
        assert!(!aliases(&b.under("app.Robot", "List", json!({}))).contains(&"failed".to_owned()));
        assert!(written(&b.packets()).is_empty(), "{name}: a write reached the store");
    }
}

/// TestWritesAreAskedInsideATransaction: a write in an RPC's transaction is
/// asked as one outside it.
#[tokio::test]
async fn writes_are_asked_inside_a_transaction() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let d = Engine::new();
    judging(&d, &[], &[robot, paydirt_store::relation::none(ROBOT)], false);
    let db = b.database(b.store(), Some(guard(&d, Options::default())));
    let (ctx, tx) = begun(&db).await;
    let a = within(&db, &ctx, "app.Robot", "Patch", writing("Patch", &key(robot))).await;
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
    let a = within(&db, &ctx, "app.Robot", "Add", json!({"tenant":key(b.tenant),"alias":"inside"})).await;
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
    assert_eq!(writes_of(d.take(), "/app.RobotService/Patch").len(), 1);
    tx.finish(true).await.unwrap();
    unwritten(&b, robot);
    assert!(!aliases(&b.under("app.Robot", "List", json!({}))).contains(&"inside".to_owned()));
}

/// TestAWriteNotAskedAboutIsNotAsked: a write whose outer method Skip says
/// yes to, and a write of an entity the Guard does not select, are made
/// however the engine would have answered, and nothing of the robot is
/// asked.
#[tokio::test]
async fn a_write_not_asked_about_is_not_asked() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    for (name, o) in [
        (
            "skipped",
            Options {
                skip: Some(Arc::new(|m: &str| m.starts_with("/app.RobotService/"))),
                ..Default::default()
            },
        ),
        (
            "not selected",
            Options {
                entities: vec!["app.Cell".into()],
                ..Default::default()
            },
        ),
    ] {
        let d = Engine::new();
        d.refuse_all();
        let c = b.guarded(&d, o);
        let a = ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true,"alias":"arm"}));
        assert_eq!(a.code(), "Ok", "{name}: {a:?}");
        let a = ask!(c.robots, add, json!({"tenant":key(b.tenant),"alias":format!("made-{}", name.replace(' ', "-"))}));
        assert_eq!(a.code(), "Ok", "{name}: {a:?}");
        for q in d.take() {
            for v in q.items {
                assert_ne!(v.entity, "app.Robot", "{name}: {} was asked about", q.by);
            }
        }
    }
}

/// TestTheHolderAndTheTenantAreAskedAsAnyEntity: payday's own Holder and
/// Tenant are asked about their writes when selected, as the app's entities
/// are.
#[tokio::test]
async fn the_holder_and_the_tenant_are_asked_as_any_entity() {
    let b = build();
    let d = Engine::new();
    let (holder, tenant) = (b.holder, b.tenant);
    d.refuse_with(move |_, v| {
        !v.action.is_read()
            && (v.object == holder || v.object == tenant || (v.entity == "app.Holder" && v.action == Action::add()))
    });
    let c = b.guarded(
        &d,
        Options {
            entities: vec!["app.Holder".into(), "app.Tenant".into()],
            ..Default::default()
        },
    );
    let a = ask!(c.holders, patch, json!({"ref":key(holder),"dateUpdatedForce":true,"name":"renamed"}));
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
    let a = ask!(c.holders, add, json!({"tenant":key(tenant),"alias":"another"}));
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
    let qs = writes_of(d.take(), "/app.HolderService/Add");
    assert_eq!(qs.len(), 1);
    assert_eq!(edge_of(&qs[0].items[0], "tenant").expect("tenant is not carried").object, tenant);
    let a = ask!(c.tenants, patch, json!({"ref":key(tenant),"dateUpdatedForce":true,"name":"renamed"}));
    assert_eq!(a.code(), "PermissionDenied", "{a:?}");
}

/// A robot's key no other row of this process has: minted, its last six
/// bytes the clock's and a count's.
fn unique() -> [u8; 16] {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut v = paydirt::mint(ROBOT);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let n = N.fetch_add(1, Ordering::SeqCst);
    v[10..16].copy_from_slice(&(t ^ (n << 40)).to_be_bytes()[2..]);
    v
}

/// TestPermissionDeniedIsOnlyForARowTheCallerCanSee: an engine that says
/// read-yes, write-no of a key is answered PermissionDenied only for a row
/// the caller's Get would answer. Of a key the wall hides, of a row erased
/// and of a key nobody has -- by key, and by a name of a walled row -- the
/// same verdicts are answered exactly as with no Guard, on one Check, with
/// nothing written and no refusal logged.
#[tokio::test]
async fn permission_denied_is_only_for_a_row_the_caller_can_see() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned())));
    let b = build();
    let cell = b.cell("bay");
    // Keys no other test's rows have: the log is the process's.
    let seen = b.plant("seen", Some(cell), unique());
    let other = b.other();
    let walled = unique();
    b.rekey("pd_app__Robot", b.sow(other, 1, "theirs-")[0], walled);
    let erased = b.plant("erased", Some(cell), unique());
    b.erase(erased);
    let absent = unique();
    let none = b.serve(None);
    let refusals = |v: [u8; 16]| {
        let id = paydirt::format_id(&v).unwrap();
        HEARD
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains("relation refused") && l.contains(id.as_str()))
            .count()
    };
    for verb in WRITES {
        let d = Engine::new();
        judging(&d, &[], &[], true);
        let c = b.guarded(&d, Options::default());
        for (what, r) in [
            ("a key behind the wall", key(walled)),
            ("an erased row", key(erased)),
            ("a key nobody has", key(absent)),
            ("a name of a walled row", slug(key(other), "theirs-a")),
        ] {
            let got = robots(&c, verb, writing(verb, &r)).await;
            assert_eq!(robots(&none, verb, writing(verb, &r)).await, got, "{verb}: {what}");
            assert_ne!(got.code(), "PermissionDenied", "{verb}: {what}");
            assert_eq!(d.take().len(), 1, "{verb}: {what}");
        }
        for v in [walled, erased, absent] {
            assert_eq!(refusals(v), 0, "{verb}: a write was logged refused where a row was hidden");
        }
        let a = robots(&c, verb, writing(verb, &key(seen))).await;
        assert_eq!(a.code(), "PermissionDenied", "{verb}: {a:?}");
        assert_eq!(d.take().len(), 1);
        assert!(refusals(seen) > 0, "{verb}: the refusal was not logged");
    }
    unwritten(&b, seen);
    let theirs = b.under_in(other, "app.Robot", "Get", json!({"ref":key(walled)}));
    assert_ne!(theirs["keeper"], "written");
}

// The resource stream (payday's relation_resource_test.go): each image the
// wall lets through is asked about, by its identifier, as a read of it by
// its entity's Get, once the image's transaction is closed and on the
// stream's own slots. A refused image is what an image the wall hides is to
// the subscriber -- not sent -- and an engine that cannot answer ends the
// subscription rather than skip an event.

/// A server whose writes are the resource stream's events: `writer` writes
/// with no Guard, and `resources` subscribes to a Database with `guard`.
struct Streams {
    writer: Client,
    guarded: Client,
    resources: ResourceServiceClient<Transport>,
}
fn streams(b: &Built, guard: Option<Guard>) -> Streams {
    streams_beside(b, guard, None).0
}
/// [streams], and a writer of the tenant `other` when one is given.
fn streams_beside(b: &Built, guard: Option<Guard>, other: Option<[u8; 16]>) -> (Streams, Option<Client>) {
    streams_of(b, guard, other, None)
}
/// [streams_beside], the subscriber's reads narrowed by `sets` when given.
fn streams_of(
    b: &Built,
    guard: Option<Guard>,
    other: Option<[u8; 16]>,
    sets: Option<&Arc<Memberships>>,
) -> (Streams, Option<Client>) {
    let store = fleet::resource::record(b.store()).unwrap();
    let mut principals =
        json!({"member":{"tenant":hex::encode(b.tenant),"actor":hex::encode(b.holder)}});
    if let Some(t) = other {
        let holder = id_of(&b.under_in(t, "app.Holder", "Add", json!({"tenant":key(t),"alias":"outsider"}))["id"]);
        principals["outsider"] = json!({"tenant":hex::encode(t),"actor":hex::encode(holder)});
    }
    let base = Database::from_store(store, &principals.to_string())
        .unwrap()
        .allow_general_writes(true);
    let outsider = other.map(|_| {
        let (transport, config) = paydirt_test::client(router(base.clone(), "relation".into()));
        let config: ClientConfig =
            config.with_default_header("authorization", http::HeaderValue::from_static("Bearer outsider"));
        Client {
            robots: RobotServiceClient::new(transport.clone(), config.clone()),
            cells: CellServiceClient::new(transport.clone(), config.clone()),
            holders: HolderServiceClient::new(transport.clone(), config.clone()),
            readings: ReadingServiceClient::new(transport.clone(), config.clone()),
            tenants: TenantServiceClient::new(transport.clone(), config.clone()),
            things: ThingServiceClient::new(transport, config),
        }
    });
    let mut guarded = match guard {
        Some(g) => base.clone().with_relations(g),
        None => base.clone(),
    };
    if let Some(m) = sets {
        guarded = m.install(guarded);
    }
    let (transport, config) = paydirt_test::client(router(guarded.clone(), "relation".into()));
    let config: ClientConfig =
        config.with_default_header("authorization", http::HeaderValue::from_static("Bearer member"));
    (
        Streams {
            writer: b.serve_db(base),
            guarded: b.serve_db(guarded),
            resources: ResourceServiceClient::new(transport, config),
        },
        outsider,
    )
}
/// What a subscription is sent, in order: each event as JSON, and then what
/// ended it.
type Subscription = tokio::sync::mpsc::UnboundedReceiver<Result<Value, ConnectError>>;

/// A subscription to every resource of `s` that `filter` matches, open once
/// it answers.
async fn subscribe(s: &Streams, filter: &str) -> Subscription {
    let req: WatchRequest = serde_json::from_value(json!({ "filter": filter })).unwrap();
    let mut stream = s.resources.watch(req).await.expect("the watch was not opened");
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let v = match stream.message().await {
                Ok(Some(v)) => Ok(serde_json::to_value(v.to_owned_message()).unwrap()),
                Ok(None) => Err(ConnectError::internal("the stream ended with nothing said")),
                Err(e) => Err(e),
            };
            let end = v.is_err();
            if tx.send(v).is_err() || end {
                break;
            }
        }
    });
    rx
}

/// The next thing `w` is sent within `within`, if anything.
async fn sent(w: &mut Subscription, within: Duration) -> Option<Result<Value, ConnectError>> {
    tokio::time::timeout(within, w.recv()).await.ok().flatten()
}
/// The Robot an event's image, an `Any`, holds, as JSON.
fn robot_of(any: &Value) -> Value {
    assert_eq!(any["@type"], "type.googleapis.com/app.Robot", "not a Robot");
    // On the wire an Any is the fields of the message it holds.
    let robot: fleet::proto::app::Robot = serde_json::from_value(any.clone()).expect("not a Robot");
    serde_json::to_value(robot).unwrap()
}

/// The next event `w` is sent: its image's identifier, alias and kind.
async fn next_image(w: &mut Subscription) -> ([u8; 16], String, String) {
    let v = sent(w, Duration::from_secs(5))
        .await
        .expect("no event was sent")
        .expect("the watch ended");
    let image = &robot_of(if v["value"].is_object() { &v["value"] } else { &v["previous"] });
    (
        id_of(&image["id"]),
        image["alias"].as_str().unwrap_or_default().to_owned(),
        v["kind"].as_str().unwrap_or_default().to_owned(),
    )
}
/// Fails unless `w` is sent nothing for a while.
async fn silent(w: &mut Subscription) {
    if let Some(v) = sent(w, Duration::from_millis(300)).await {
        panic!("sent {v:?}");
    }
}

/// A robot of the tenant with the key `id`, added, renamed and erased: a
/// create, an update and an erase.
async fn lived(c: &Client, id: [u8; 16], tenant: [u8; 16], alias: &str) {
    let v = ask!(c.robots, add, json!({"id":STANDARD.encode(id),"tenant":key(tenant),"alias":alias}));
    assert_eq!(v.code(), "Ok", "{v:?}");
    let v = ask!(c.robots, patch, json!({"ref":key(id),"alias":format!("{alias}-renamed"),"dateUpdated":v.value()["dateUpdated"]}));
    assert_eq!(v.code(), "Ok", "{v:?}");
    let v = ask!(c.robots, erase, key(id));
    assert_eq!(v.code(), "Ok", "{v:?}");
}
async fn added(c: &Client, id: [u8; 16], alias: &str, tenant: [u8; 16]) {
    let v = ask!(c.robots, add, json!({"id":STANDARD.encode(id),"tenant":key(tenant),"alias":alias}));
    assert_eq!(v.code(), "Ok", "{v:?}");
}
const RESOURCE_WATCH: &str = "/payday.ResourceService/Watch";

/// TestAResourceWatchSendsNoEventOfARefusedObject: the create, the update and
/// the erase of a Robot the engine refuses are not sent, and those of one it
/// allows are, in order. Each image the wall let through is asked about once,
/// as a read of its object by the Robot's Get under the stream's method, by
/// its identifier and with no row; an update's previous image first, and its
/// value not once the previous was refused. An image the wall hides --
/// another tenant's Robot -- is not asked about, and is as silent as the
/// refused one.
#[tokio::test]
async fn a_resource_watch_sends_no_event_of_a_refused_object() {
    let b = build();
    let other = b.other();
    let (hidden, walled, shown) = (paydirt::mint(ROBOT), paydirt::mint(ROBOT), paydirt::mint(ROBOT));
    let d = Engine::new();
    d.refuse(&[hidden]);
    let (s, outsider) = streams_beside(&b, Some(guard(&d, Options::default())), Some(other));
    let mut w = subscribe(&s, "").await;
    // The refused and the walled first: had either been sent, it would be
    // the first event the stream says anything about.
    lived(&s.writer, hidden, b.tenant, "hidden").await;
    lived(&outsider.unwrap(), walled, other, "walled").await;
    lived(&s.writer, shown, b.tenant, "shown").await;
    for kind in ["CHANGE_KIND_CREATED", "CHANGE_KIND_UPDATED", "CHANGE_KIND_DELETED"] {
        let (id, _, k) = next_image(&mut w).await;
        assert_eq!((id, k.as_str()), (shown, kind));
    }
    silent(&mut w).await;
    let asked = d.take();
    // The refused Robot's create, its update's previous image and its
    // erase; the allowed one's create, both images of its update, and its
    // erase.
    let objects: Vec<_> = asked.iter().map(|q| q.items[0].object).collect();
    assert_eq!(objects, [hidden, hidden, hidden, shown, shown, shown, shown]);
    for q in asked {
        assert_eq!((q.method.as_str(), q.by.as_str()), (RESOURCE_WATCH, GET));
        assert_eq!(q.items.len(), 1);
        let v = &q.items[0];
        assert!(v.action.is_read() && v.entity == "app.Robot" && !v.kind.is_empty());
        assert!(v.edges.is_empty(), "a read is asked about by identifier, and sets nothing");
        assert_eq!(q.frame.actor.as_deref(), Some(&b.holder[..]));
    }
}

/// TestAnUpdateWithItsPreviousImageIsSentOnlyIfBothAreReadable: an update
/// carries two images of one object, and each is asked about -- previous
/// first. A refusal of either keeps the event; the value is not asked about
/// once the previous was refused.
#[tokio::test]
async fn an_update_with_its_previous_image_is_sent_only_if_both_are_readable() {
    let b = build();
    let id = paydirt::mint(ROBOT);
    let d = Engine::new();
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = n.clone();
    // The first ask refused is the first update's previous image; the
    // third, the second update's value.
    d.refuse_with(move |_, _| matches!(counted.fetch_add(1, Ordering::SeqCst) + 1, 1 | 3));
    let s = streams(&b, Some(guard(&d, Options::default())));
    added(&s.writer, id, "first", b.tenant).await;
    let mut w = subscribe(&s, "").await;
    for alias in ["second", "third", "fourth"] {
        let v = b.robot(id);
        let a = ask!(s.writer.robots, patch, json!({"ref":key(id),"alias":alias,"dateUpdated":v["dateUpdated"]}));
        assert_eq!(a.code(), "Ok", "{a:?}");
    }
    let v = sent(&mut w, Duration::from_secs(5)).await.expect("nothing was sent").unwrap();
    assert!(v["previous"].is_object(), "{v}");
    assert_eq!(robot_of(&v["value"])["alias"], "fourth");
    silent(&mut w).await;
    let asked = d.take();
    assert_eq!(asked.len(), 5, "one for the first update, two for each other");
    assert!(asked.iter().all(|q| q.items.len() == 1 && q.items[0].object == id));
}

/// TestAnEngineThatCannotAnswerEndsTheSubscription: an error, a panic, and no
/// answer in time end the subscription -- Unavailable, Unavailable,
/// DeadlineExceeded, in the stream's words and not the engine's -- and the
/// event it could not answer for is not sent.
#[tokio::test]
async fn an_engine_that_cannot_answer_ends_the_subscription() {
    for (name, want) in [("an error", "Unavailable"), ("a panic", "Unavailable"), ("no answer", "DeadlineExceeded")] {
        let b = build();
        let d = Engine::new();
        match name {
            "an error" => {
                d.fail("engine down");
            }
            "a panic" => {
                d.panic();
            }
            _ => {
                d.before(|_| Box::pin(std::future::pending()));
            }
        }
        let s = streams(
            &b,
            Some(guard(&d, Options { timeout: Duration::from_millis(20), ..Default::default() })),
        );
        let mut w = subscribe(&s, "").await;
        added(&s.writer, paydirt::mint(ROBOT), "unanswered", b.tenant).await;
        let e = sent(&mut w, Duration::from_secs(5))
            .await
            .expect("the subscription went on")
            .expect_err("the event it could not answer for was sent");
        assert_eq!(format!("{:?}", e.code), want, "{name}: {e:?}");
        let m = e.message.unwrap_or_default();
        assert!(m.contains("watch resource authorization") && !m.contains("engine down"), "{name}: {m}");
    }
}

/// TestAResourceWatchAsksNothingItNeedNot: an entity the Guard does not
/// select is not asked about, nor is a stream its Skip says yes to -- by the
/// stream's method -- and a Guard made and not installed is never asked.
/// Each sends what the stream with no Guard would. A skip of the Robot's Get
/// skips that RPC, and not the reads a stream makes by it.
#[tokio::test]
async fn a_resource_watch_asks_nothing_it_need_not() {
    for (name, entities, skip, installed, asked) in [
        ("not selected", vec!["app.Cell"], None, true, false),
        ("skipped", vec![], Some(RESOURCE_WATCH), true, false),
        ("not installed", vec![], None, false, false),
        ("skipping another method", vec![], Some(GET), true, true),
    ] {
        let b = build();
        let (hidden, shown) = (paydirt::mint(ROBOT), paydirt::mint(ROBOT));
        let d = Engine::new();
        d.refuse(&[hidden]);
        let o = Options {
            entities: entities.into_iter().map(String::from).collect(),
            skip: skip.map(|m: &'static str| -> paydirt_store::relation::Skip { Arc::new(move |v: &str| v == m) }),
            ..Default::default()
        };
        let g = guard(&d, o);
        let s = streams(&b, installed.then_some(g));
        let mut w = subscribe(&s, "").await;
        added(&s.writer, hidden, "hidden", b.tenant).await;
        added(&s.writer, shown, "shown", b.tenant).await;
        if asked {
            assert_eq!(next_image(&mut w).await.0, shown, "{name}");
            let qs = d.take();
            assert_eq!(qs.len(), 2, "{name}");
            assert_eq!((qs[0].method.as_str(), qs[0].by.as_str()), (RESOURCE_WATCH, GET), "{name}");
            continue;
        }
        assert_eq!(next_image(&mut w).await.0, hidden, "{name}");
        assert_eq!(next_image(&mut w).await.0, shown, "{name}");
        assert!(d.take().is_empty(), "{name}");
    }
}

/// TestAFilterIsNeverMatchedAgainstARefusedImage: a filter is matched against
/// an image after the engine was asked, so it has nothing to say about one
/// the engine refused: one the refused Robot's image matches does not send
/// it, the event after it arrives, and the engine is asked once an image, as
/// with no filter.
#[tokio::test]
async fn a_filter_is_never_matched_against_a_refused_image() {
    let b = build();
    let (hidden, shown) = (paydirt::mint(ROBOT), paydirt::mint(ROBOT));
    let d = Engine::new();
    d.refuse(&[hidden]);
    let s = streams(&b, Some(guard(&d, Options::default())));
    // A filter the refused Robot's image matches.
    let filter = r#"event.value.alias == "hidden" || event.value.alias == "shown""#;
    let mut w = subscribe(&s, filter).await;
    added(&s.writer, hidden, "hidden", b.tenant).await;
    added(&s.writer, shown, "shown", b.tenant).await;
    assert_eq!(next_image(&mut w).await.0, shown);
    silent(&mut w).await;
    assert_eq!(d.take().len(), 2);
}

/// A Checker that holds every question of the resource stream's until it is
/// let go, and answers every other at once.
#[derive(Default)]
struct Holding {
    held: std::sync::atomic::AtomicUsize,
    go: tokio::sync::Notify,
    gone: AtomicBool,
}
impl Checker for Holding {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(async move {
            if q.method == RESOURCE_WATCH {
                self.held.fetch_add(1, Ordering::SeqCst);
                while !self.gone.load(Ordering::SeqCst) {
                    let notified = self.go.notified();
                    if self.gone.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
            }
            Ok(vec![true; q.items.len()])
        })
    }
    fn lister(&self) -> Option<&dyn Lister> {
        None
    }
}

/// TestOneWriteSeenByManySubscribersStarvesNothing: every subscription is
/// handed a change at the same moment and each asks about it. The stream's
/// checks have slots of their own and wait for one: with every slot held and
/// more subscribers than slots waiting at once, none is ended, a Get beside
/// them is answered, and each is sent the change once the engine answers.
#[tokio::test]
async fn one_write_seen_by_many_subscribers_starves_nothing() {
    const LIMIT: usize = 32;
    const SUBSCRIBERS: usize = 40;
    let b = build();
    let engine = Arc::new(Holding::default());
    let g = transport::relations(
        engine.clone(),
        Options {
            entities: vec!["app.Robot".into(), "app.Cell".into()],
            limit: LIMIT,
            timeout: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let s = streams(&b, Some(g));
    let mut subs = Vec::new();
    for _ in 0..SUBSCRIBERS {
        subs.push(subscribe(&s, "").await);
    }
    let id = paydirt::mint(ROBOT);
    added(&s.writer, id, "seen", b.tenant).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while engine.held.load(Ordering::SeqCst) < LIMIT {
        assert!(std::time::Instant::now() < deadline, "every slot was not held");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // More subscribers than slots wait at once, and none has ended.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(engine.held.load(Ordering::SeqCst), LIMIT, "a stream's check went past its slots");
    for (i, w) in subs.iter_mut().enumerate() {
        if let Some(v) = sent(w, Duration::from_millis(1)).await {
            panic!("subscription {i} was told something while it waited: {v:?}");
        }
    }
    // Every slot of the stream's is taken; a call's are not.
    let a = ask!(s.guarded.robots, get, json!({"ref":key(id)}));
    assert_eq!(a.code(), "Ok", "a read refused because subscribers were being asked: {a:?}");
    engine.gone.store(true, Ordering::SeqCst);
    engine.go.notify_waiters();
    for w in subs.iter_mut() {
        assert_eq!(next_image(w).await.0, id);
    }
    assert_eq!(engine.held.load(Ordering::SeqCst), SUBSCRIBERS);
}

/// TestAStreamThatCannotGetASlotEnds, as Paydirt's slots are held: an engine
/// that never answers keeps a stream's one slot until the check's timeout,
/// and the subscription ends with it, DeadlineExceeded; a check abandoned
/// at its timeout gives its slot back, so a later subscription is not left
/// open sending nothing either -- its check is answered or ends it.
#[tokio::test]
async fn a_stream_that_cannot_get_a_slot_ends() {
    let b = build();
    let d = Engine::new();
    d.before(|_| Box::pin(std::future::pending()));
    let s = streams(
        &b,
        Some(guard(&d, Options { limit: 1, timeout: Duration::from_millis(200), ..Default::default() })),
    );
    let mut first = subscribe(&s, "").await;
    added(&s.writer, paydirt::mint(ROBOT), "first", b.tenant).await;
    let e = sent(&mut first, Duration::from_secs(5)).await.expect("the subscription went on").unwrap_err();
    assert_eq!(format!("{:?}", e.code), "DeadlineExceeded", "{e:?}");
    let mut later = subscribe(&s, "").await;
    let start = std::time::Instant::now();
    added(&s.writer, paydirt::mint(ROBOT), "later", b.tenant).await;
    let e = sent(&mut later, Duration::from_secs(5)).await.expect("the subscription went on").unwrap_err();
    assert!(start.elapsed() >= Duration::from_millis(200), "ended without waiting");
    assert_eq!(format!("{:?}", e.code), "DeadlineExceeded", "{e:?}");
}

/// TestAStreamThatFallsBehindWhileItsChecksWaitIsEndedAsAnySlowOne: a stream
/// whose checks wait stops reading its broker, and one that falls far enough
/// behind is ended by the broker's own rule -- ResourceExhausted, "fell
/// behind" -- and not by a refusal of the Guard's.
#[tokio::test]
async fn a_stream_that_falls_behind_while_its_checks_wait_is_ended_as_any_slow_one() {
    let b = build();
    let d = Engine::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (e, r) = (entered.clone(), release.clone());
    let once = Arc::new(AtomicBool::new(false));
    d.before(move |_| {
        let (e, r, once) = (e.clone(), r.clone(), once.clone());
        Box::pin(async move {
            if !once.swap(true, Ordering::SeqCst) {
                e.notify_one();
                r.notified().await;
            }
            Ok(())
        })
    });
    let s = streams(&b, Some(guard(&d, Options { timeout: Duration::from_secs(60), ..Default::default() })));
    let mut w = subscribe(&s, "").await;
    added(&s.writer, paydirt::mint(ROBOT), "first", b.tenant).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await.expect("the first image was not asked about");
    for n in 0..=paydirt::watch::BACKLOG / 1000 {
        let more: Vec<_> = (0..1000).map(|i| json!({"tenant":key(b.tenant),"alias":format!("more-{n}-{i}")})).collect();
        assert_eq!(ask!(s.writer.robots, add_many, json!({"items":more})).code(), "Ok");
    }
    release.notify_one();
    loop {
        match sent(&mut w, Duration::from_secs(10)).await.expect("the subscription went on") {
            Ok(_) => continue,
            Err(e) => {
                assert_eq!(paydirt::refusal::reason_of(&e), Some(paydirt::refusal::Reason::FellBehind), "{e:?}");
                assert!(e.message.unwrap_or_default().contains("fell behind"));
                break;
            }
        }
    }
}

/// TestAnImageWithNoIdentifierIsNotSent: a row whose key is no identifier of
/// its entity's -- a Cell's, held by a Robot -- cannot be named to the
/// engine, and its image is not sent, without asking.
#[tokio::test]
async fn an_image_with_no_identifier_is_not_sent() {
    let b = build();
    let d = Engine::new();
    let s = streams(&b, Some(guard(&d, Options::default())));
    let stray = b.plant("stray", None, paydirt::mint(10));
    let mut w = subscribe(&s, "").await;
    let v = b.robot(stray);
    let a = ask!(s.writer.robots, patch, json!({"ref":key(stray),"alias":"strayed","dateUpdated":v["dateUpdated"]}));
    assert_eq!(a.code(), "Ok", "{a:?}");
    let shown = paydirt::mint(ROBOT);
    added(&s.writer, shown, "shown", b.tenant).await;
    assert_eq!(next_image(&mut w).await.0, shown);
    silent(&mut w).await;
    let asked = d.take();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].items[0].object, shown);
}

// payday's `pd.Grouped(of)` (`frame.Sets`): a schema with a set at field 3 --
// here the Robot's Cell -- has every read narrowed to the sets the app's
// provider says the caller may see, beside the wall rather than instead of
// it. The provider is the guide's engine: the Cells it lists the actor may
// view.

/// An engine's `view` tuples of Cells, and how often it was asked.
#[derive(Default)]
struct Memberships {
    views: Mutex<Vec<([u8; 16], [u8; 16])>>,
    asked: Mutex<Vec<Vec<u8>>>,
    failing: AtomicU8,
}
impl Memberships {
    fn grant(&self, cell: [u8; 16], subject: [u8; 16]) {
        self.views.lock().unwrap().push((cell, subject));
    }
    fn revoke(&self, cell: [u8; 16]) {
        self.views.lock().unwrap().retain(|(c, _)| *c != cell);
    }
    /// The actors it was asked about since this was last asked.
    fn take(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
    /// `db` narrowed by what this lists: Unavailable while failing is 1, and
    /// an identifier of no row while it is 2.
    fn install(self: &Arc<Self>, db: Database) -> Database {
        let m = self.clone();
        db.with_sets(move |f: &Frame| {
            let actor = f.actor.clone().unwrap_or_default();
            m.asked.lock().unwrap().push(actor.clone());
            let answer = match m.failing.load(Ordering::SeqCst) {
                1 => Err(ConnectError::unavailable("relationships are unavailable")),
                2 => Ok(Some(vec![[0; 16]])),
                _ => Ok(Some(
                    m.views
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, s)| s[..] == actor[..])
                        .map(|(c, _)| *c)
                        .collect(),
                )),
            };
            Box::pin(async move { answer })
        })
    }
}

impl Built {
    /// The app as `token`, its reads narrowed by `m`; `principals` beside
    /// the member.
    fn served_sets(&self, m: &Arc<Memberships>, principals: Value, token: &'static str) -> Client {
        self.served_sets_beside(m, principals, token).0
    }
    /// [Built::served_sets], and the member on the same server with no sets.
    fn served_sets_beside(&self, m: &Arc<Memberships>, principals: Value, token: &'static str) -> (Client, Client) {
        let mut all =
            json!({"member":{"tenant":hex::encode(self.tenant),"actor":hex::encode(self.holder)}});
        for (k, v) in principals.as_object().unwrap() {
            all[k] = v.clone();
        }
        let db = Database::from_store(self.store(), &all.to_string())
            .unwrap()
            .allow_general_writes(true);
        let writer = self.serve_db(db.clone());
        let (transport, config) = paydirt_test::client(router(m.install(db), "relation".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        (
            Client {
                robots: RobotServiceClient::new(transport.clone(), config.clone()),
                cells: CellServiceClient::new(transport.clone(), config.clone()),
                holders: HolderServiceClient::new(transport.clone(), config.clone()),
                readings: ReadingServiceClient::new(transport.clone(), config.clone()),
                tenants: TenantServiceClient::new(transport.clone(), config.clone()),
                things: ThingServiceClient::new(transport, config),
            },
            writer,
        )
    }
    /// A robot of `tenant` aliased `alias`, in `cell`.
    fn robot_of_cell(&self, tenant: [u8; 16], cell: [u8; 16], alias: &str) -> [u8; 16] {
        id_of(
            &self.under_in(
                tenant,
                "app.Robot",
                "Add",
                json!({"tenant":key(tenant),"cell":key(cell),"alias":alias}),
            )["id"],
        )
    }
}

/// TestRelationshipsGuideSetsHideARowOutsideTheEnginesCells: a Robot is read
/// only in a Cell the engine says the caller may view, by Get and by List
/// alike, and a tuple naming a Cell in another tenant opens nothing: the set
/// goes beside the wall, and both are asked. One call is asked about once,
/// whatever it reads: a Get selecting the Robot's Cell asks once.
#[tokio::test]
async fn sets_hide_a_row_outside_the_engines_cells() {
    let b = build();
    let other = b.other();
    let (north, south, far) = (b.cell("north"), b.cell("south"), b.cell_in(other, "far", None));
    let in_north = b.robot_of_cell(b.tenant, north, "in-north");
    let in_south = b.robot_of_cell(b.tenant, south, "in-south");
    let in_far = b.robot_of_cell(other, far, "in-far");

    let m = Arc::new(Memberships::default());
    m.grant(north, b.holder);
    m.grant(far, b.holder);
    let c = b.served_sets(&m, json!({}), "member");

    let get = |id: [u8; 16]| {
        let c = &c;
        async move { ask!(c.robots, get, json!({"ref":key(id)})) }
    };
    assert_eq!(get(in_north).await.code(), "Ok");
    assert_eq!(get(in_south).await.code(), "NotFound", "a cell the engine did not list");
    assert_eq!(get(in_far).await.code(), "NotFound", "a cell the engine listed, in a tenant the wall keeps out");

    let listed = ask!(c.robots, list, json!({}));
    assert_eq!(aliases(listed.value()), ["in-north"]);
    m.take();

    let v = ask!(c.robots, get, json!({"ref":key(in_north),"select":{"cell":{"alias":true}}}));
    assert_eq!(v.value()["cell"]["alias"], "north", "{v:?}");
    assert_eq!(m.take(), [b.holder.to_vec()], "asked once, of the actor");
}

/// TestTheSinksScopeIsWhatTheStreamIsNarrowedBy: a resource stream reads with
/// the sets as every read does: a Robot in a Cell the sets leave out is not
/// sent, one in a Cell they list is, and the engine allows both. The image
/// the sets hid is not asked about.
#[tokio::test]
async fn the_resource_stream_is_narrowed_by_the_sets() {
    let b = build();
    let (north, south) = (b.cell("north"), b.cell("south"));
    let m = Arc::new(Memberships::default());
    m.grant(north, b.holder);
    let d = Engine::new();
    let (s, _) = streams_of(&b, Some(guard(&d, Options::default())), None, Some(&m));
    let mut w = subscribe(&s, "").await;
    for (alias, cell) in [("in-south", south), ("in-north", north)] {
        let v = ask!(s.writer.robots, add, json!({"tenant":key(b.tenant),"cell":key(cell),"alias":alias}));
        assert_eq!(v.code(), "Ok", "{v:?}");
    }
    let (_, alias, _) = next_image(&mut w).await;
    assert_eq!(alias, "in-north");
    silent(&mut w).await;
    assert_eq!(d.take().len(), 1, "the image the sets hid is not asked about");
}

/// A stream reads over its whole life, and its sets are asked each time it
/// reads: a Cell taken from the caller after a Watch opened takes its Robot
/// with it -- said as gone when it is next written -- and one given back
/// gives it back.
#[tokio::test]
async fn a_stream_asks_its_sets_each_time_it_reads() {
    let b = build();
    let north = b.cell("north");
    let one = b.robot_of_cell(b.tenant, north, "one");
    let m = Arc::new(Memberships::default());
    m.grant(north, b.holder);
    let (c, writer) = b.served_sets_beside(&m, json!({}), "member");
    let mut s = c
        .robots
        .watch(serde_json::from_value(json!({"filters":[{"ref":key(one)}]})).unwrap())
        .await
        .unwrap();
    macro_rules! next {
        ($s:expr) => {{
            let v = tokio::time::timeout(Duration::from_secs(10), $s.message())
                .await
                .expect("the watch said nothing")
                .unwrap()
                .unwrap();
            serde_json::to_value(v.to_owned_message()).unwrap()
        }};
    }
    let res = next!(s);
    assert_eq!(res["items"][0]["value"]["alias"], "one");

    m.revoke(north);
    let v = b.robot(one);
    let v = ask!(writer.robots, patch, json!({"ref":key(one),"dateUpdated":v["dateUpdated"],"alias":"renamed"}));
    assert_eq!(v.code(), "Ok", "{v:?}");
    let res = next!(s);
    assert_eq!(ids(&res), [one]);
    assert_eq!(res["items"][0].get("value"), None, "a row the sets leave out is said as one gone");

    m.grant(north, b.holder);
    let v = b.robot(one);
    let v = ask!(writer.robots, patch, json!({"ref":key(one),"dateUpdated":v["dateUpdated"],"alias":"back"}));
    assert_eq!(v.code(), "Ok", "{v:?}");
    let res = next!(s);
    assert_eq!(res["items"][0]["value"]["alias"], "back");
}

/// payday's `frame.NarrowSet`: a represented call that is not delegated sees
/// the sets both of its parties may, each asked; a credential's own sets
/// narrow what the provider said, and cannot widen it.
#[tokio::test]
async fn sets_are_what_every_party_and_the_credential_allow() {
    let b = build();
    let (north, south, east) = (b.cell("north"), b.cell("south"), b.cell("east"));
    for (cell, alias) in [(north, "in-north"), (south, "in-south"), (east, "in-east")] {
        b.robot_of_cell(b.tenant, cell, alias);
    }
    let caller = id_of(&b.under("app.Holder", "Add", json!({"tenant":key(b.tenant),"alias":"device"}))["id"]);
    let m = Arc::new(Memberships::default());
    m.grant(north, b.holder);
    m.grant(south, b.holder);
    m.grant(north, caller);
    m.grant(east, caller);
    let (t, h) = (hex::encode(b.tenant), hex::encode(b.holder));
    let principals = json!({
        "represented":{"tenant":t,"actor":h,"caller":hex::encode(caller),"caller_tenant":t},
        "narrowed":{"tenant":t,"actor":h,"sets":[hex::encode(south),hex::encode(east)]},
    });
    let listed = |token| {
        let c = b.served_sets(&m, principals.clone(), token);
        async move { aliases(ask!(c.robots, list, json!({})).value()) }
    };

    assert_eq!(listed("represented").await, ["in-north"]);
    let mut asked = m.take();
    asked.sort();
    let mut both = vec![b.holder.to_vec(), caller.to_vec()];
    both.sort();
    assert_eq!(asked, both, "each party asked once");

    assert_eq!(listed("narrowed").await, ["in-south"], "the credential narrows, and does not widen");
    assert_eq!(m.take(), [b.holder.to_vec()]);
}

/// Sets that cannot be said fail the call, never read as no sets: the
/// provider's error is the call's, and an identifier of no row Internal.
#[tokio::test]
async fn sets_that_cannot_be_said_fail_the_call() {
    let b = build();
    let north = b.cell("north");
    let one = b.robot_of_cell(b.tenant, north, "one");
    let m = Arc::new(Memberships::default());
    m.grant(north, b.holder);
    let c = b.served_sets(&m, json!({}), "member");
    assert_eq!(ask!(c.robots, get, json!({"ref":key(one)})).code(), "Ok");
    m.failing.store(1, Ordering::SeqCst);
    for v in [ask!(c.robots, get, json!({"ref":key(one)})), ask!(c.robots, list, json!({}))] {
        assert_eq!((v.code(), v.message()), ("Unavailable", "relationships are unavailable"));
    }
    m.failing.store(2, Ordering::SeqCst);
    let v = ask!(c.robots, list, json!({}));
    assert_eq!((v.code(), v.message()), ("Internal", "sets returned an invalid identifier"));
}

/// The guide's engine: `(object, relation, subject)` tuples.
#[derive(Default)]
struct Tuples(Mutex<Vec<([u8; 16], &'static str, [u8; 16])>>);
impl Tuples {
    fn grant(&self, object: [u8; 16], relation: &'static str, subject: [u8; 16]) {
        self.0.lock().unwrap().push((object, relation, subject));
    }
    fn check(&self, object: [u8; 16], relation: &str, subject: [u8; 16]) -> bool {
        self.0.lock().unwrap().iter().any(|t| t.0 == object && t.1 == relation && t.2 == subject)
    }
}

/// The guide's adapter: each item a call asks, put to the engine for every
/// party of the call -- a read as `view`, a Patch or an Erase as `edit` and
/// the parents a move puts the row under, an Add as its parents alone, since
/// there is nothing yet to hold a tuple about it.
struct Adapter(Arc<Tuples>);
impl Adapter {
    /// Which edge of a row is the parent it is put under, and the relation on
    /// that parent that lets a subject put one there.
    const PARENTS: [(&'static str, &'static str); 1] = [("cell", "add_robot")];

    fn allows(&self, v: &Item, subject: [u8; 16]) -> bool {
        match v.action.as_str() {
            "read" => self.0.check(v.object, "view", subject),
            "patch" | "erase" => self.0.check(v.object, "edit", subject) && self.under(v, subject, false),
            "add" => self.under(v, subject, true),
            // An action this adapter does not know: never yes.
            _ => false,
        }
    }
    fn under(&self, v: &Item, subject: [u8; 16], required: bool) -> bool {
        let mut put = false;
        for l in &v.edges {
            let Some((_, rel)) = Self::PARENTS.iter().find(|(f, _)| *f == l.field) else {
                continue;
            };
            if l.object == [0; 16] || l.object == paydirt_store::relation::none(l.object[9]) {
                // Named by something nothing resolved, or by a name of no row
                // the caller can see: not a parent it may put anything under.
                return false;
            }
            if !self.0.check(l.object, rel, subject) {
                return false;
            }
            put = true;
        }
        // A row added under no parent is a case this adapter decides: here,
        // no. `cell` is optional, and falling through to yes would let
        // anybody add one.
        put || !required
    }
}
impl Checker for Adapter {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(async move {
            let mut parties = vec![q.frame.actor.clone()];
            if q.frame.caller.is_some() && !q.frame.delegated {
                parties.push(q.frame.caller.clone());
            }
            Ok(q.items
                .iter()
                .map(|v| {
                    parties.iter().all(|p| match p.as_deref().and_then(|p| <[u8; 16]>::try_from(p).ok()) {
                        // No row, so nothing the engine could hold a tuple about.
                        None => false,
                        Some(p) => self.allows(v, p),
                    })
                })
                .collect())
        })
    }
}

/// TestRelationshipsGuideAdapterDecidesWritesByTheirParents: the guide's
/// adapter, installed as the app's Guard. A row the caller may view and not
/// edit is PermissionDenied to a Patch, as a write; one it may not view is
/// PermissionDenied to it as a read, whatever the engine says of edit; an
/// Add is decided by the cell it is put in, and refused under none.
#[tokio::test]
async fn the_guides_adapter_decides_writes_by_their_parents() {
    let b = build();
    let (open, shut) = (b.cell("open"), b.cell("shut"));
    let seen = b.robot_in("seen", Some(open));
    let unseen = b.robot_in("unseen", Some(open));
    let e = Arc::new(Tuples::default());
    e.grant(seen, "view", b.holder);
    e.grant(unseen, "edit", b.holder);
    e.grant(open, "add_robot", b.holder);
    let g = transport::relations(
        Arc::new(Adapter(e.clone())),
        Options {
            entities: vec!["app.Robot".into()],
            ..Options::default()
        },
    )
    .unwrap();
    let c = b.serve(Some(g));
    let patch = |id: [u8; 16]| {
        let c = &c;
        async move { ask!(c.robots, patch, json!({"ref":key(id),"dateUpdatedForce":true,"keeper":"k"})) }
    };
    let add = |cell: Option<[u8; 16]>| {
        let c = &c;
        let mut req = json!({"tenant":key(b.tenant)});
        if let Some(cell) = cell {
            req["cell"] = key(cell);
        }
        async move { ask!(c.robots, add, req) }
    };

    let v = patch(seen).await;
    assert_eq!((v.code(), v.message()), ("PermissionDenied", REFUSED));
    let v = patch(unseen).await;
    assert_eq!((v.code(), v.message()), ("PermissionDenied", UNREAD), "a write needs a read");
    e.grant(seen, "edit", b.holder);
    assert_eq!(patch(seen).await.code(), "Ok");

    assert_eq!(add(Some(open)).await.code(), "Ok");
    assert_eq!(add(Some(shut)).await.code(), "PermissionDenied");
    assert_eq!(add(None).await.code(), "PermissionDenied", "an Add under no parent");
}

// What a Guard does not hide (payday#353): the records about a row it hides.
// The trail and the access record are read by RPCs of their own --
// `AuditService`, `AccessService` -- of entities no pattern selects, so a
// caller of the tenant refused a robot still reads what was written to it;
// the app's policy is what restricts them to a role. A row's past is read
// through the app's own RPCs, and held to the row.

/// The record reads, a pattern a service.
const RECORD_READS: [&str; 2] = ["/app.AuditService/*", "/app.AccessService/*"];

/// The tenant's holders `u` and `auditor` beside the member, a robot the
/// member added and read, and the records of it.
struct Records {
    b: Built,
    robot: [u8; 16],
    u: [u8; 16],
    auditor: [u8; 16],
}
impl Records {
    fn new() -> Self {
        let b = build();
        let holder = |alias: &str| id_of(&b.under("app.Holder", "Add", json!({"tenant":key(b.tenant),"alias":alias}))["id"]);
        let (u, auditor) = (holder("u"), holder("auditor"));
        Self { robot: [0; 16], u, auditor, b }
    }
    fn principals(&self) -> Value {
        let t = hex::encode(self.b.tenant);
        json!({
            "member":{"tenant":t,"actor":hex::encode(self.b.holder),"name":"@acme/member"},
            "u":{"tenant":t,"actor":hex::encode(self.u),"name":"@acme/u","methods":["/app.RobotService/*","/app.AuditService/*","/app.AccessService/*"]},
            "auditor":{"tenant":t,"actor":hex::encode(self.auditor),"name":"@acme/auditor"},
        })
    }
    /// The app with its trail, and `guard` installed.
    fn database(&self, guard: Option<Guard>) -> Database {
        let store = fleet::resource::record(self.b.store()).unwrap();
        let mut db = Database::from_store(store, &self.principals().to_string())
            .unwrap()
            .allow_general_writes(true);
        if let Some(g) = guard {
            db = db.with_relations(g);
        }
        db
    }
    /// The engine refusing the robot.
    fn refusing(&self) -> Guard {
        let d = Engine::new();
        d.refuse(&[self.robot]);
        guard(&d, Options { entities: vec!["app.Robot".into()], ..Default::default() })
    }
}
/// The clients of `db` as `token`.
fn as_principal(db: Database, token: &str) -> (RobotServiceClient<Transport>, AuditServiceClient<Transport>, AccessServiceClient<Transport>) {
    let (transport, config) = paydirt_test::client(router(db, "relation".into()));
    let config: ClientConfig = config.with_default_header(
        "authorization",
        http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    (
        RobotServiceClient::new(transport.clone(), config.clone()),
        AuditServiceClient::new(transport.clone(), config.clone()),
        AccessServiceClient::new(transport, config),
    )
}
/// What `token` reads of the robot's records: its trail, and the access
/// record's reads of a Robot, as actor and result.
async fn records_of(db: &Database, token: &str, robot: [u8; 16]) -> Result<(Vec<Value>, Vec<(Value, String)>), (String, String)> {
    // The access record is written after each call answers: settled once a
    // flush finds nothing more to write.
    let (_, audits, accesses) = as_principal(db.clone(), token);
    let failed = |a: &Answer| (a.code().to_owned(), a.message().to_owned());
    let mut access = Answer::Ok(Value::Null);
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        db.flush_access().await.unwrap();
        let next = ask!(accesses, list, json!({}));
        if next.code() != "Ok" {
            return Err(failed(&next));
        }
        if next == access {
            break;
        }
        access = next;
    }
    let trail = ask!(audits, list, json!({}));
    if trail.code() != "Ok" {
        return Err(failed(&trail));
    }
    let id = json!(STANDARD.encode(robot));
    let items = |a: &Answer| a.value()["items"].as_array().cloned().unwrap_or_default();
    let trail: Vec<Value> = items(&trail).into_iter().filter(|l| l["objectId"] == id).collect();
    let access: Vec<Value> = items(&access).into_iter().filter(|l| l["action"] == GET).collect();
    // And a Get of each row the Lists answered.
    for l in &trail {
        let v = ask!(audits, get, json!({"ref":{"id":l["id"]}}));
        if v.code() != "Ok" {
            return Err(failed(&v));
        }
        assert_eq!(v.value(), l);
    }
    for l in &access {
        let v = ask!(accesses, get, json!({"ref":{"id":l["id"]}}));
        if v.code() != "Ok" {
            return Err(failed(&v));
        }
    }
    let access = access
        .iter()
        .map(|l| (l["actorId"].clone(), l["result"].as_str().unwrap_or_default().to_owned()))
        .collect();
    Ok((trail, access))
}

/// TestARefusedRobotsRecordsAreNotHiddenByTheRelations: a holder of the
/// tenant with no role, whom the Guard refuses the robot, reads through the
/// record RPCs what was written to it -- what the trail kept of the write,
/// and who read it -- exactly as with no Guard. The wall still applies to
/// each of them; the relations do not.
#[tokio::test]
async fn a_refused_robots_records_are_not_hidden_by_the_relations() {
    let mut r = Records::new();
    let plain = r.database(None);
    let (robots, ..) = as_principal(plain.clone(), "member");
    let v = ask!(robots, add, json!({"tenant":key(r.b.tenant),"alias":"arm-01","keeper":"k"}));
    r.robot = id_of(&v.value()["id"]);
    assert_eq!(ask!(robots, get, json!({"ref":key(r.robot)})).code(), "Ok");
    let before = records_of(&plain, "u", r.robot).await.expect("with no Guard and no policy, a holder of the tenant reads the records");

    let db = r.database(Some(r.refusing()));
    let (robots, ..) = as_principal(db.clone(), "u");
    unread(&ask!(robots, get, json!({"ref":key(r.robot)})));
    let got = records_of(&db, "u", r.robot).await.expect("the record RPCs are not the relations' to refuse");
    assert_eq!(got.0, before.0, "the trail, as with no Guard");

    // What the trail holds of the robot: its Add, by whom, and the row as
    // the write left it.
    assert_eq!(got.0.len(), 1);
    let add = &got.0[0];
    assert_eq!(add["action"], "/app.RobotService/Add");
    assert_eq!(add["actorId"], json!(STANDARD.encode(r.b.holder)), "and who wrote it");

    // The access record: who read the robot and how it ended, the refused
    // read just made among them.
    for want in [(json!(STANDARD.encode(r.b.holder)), "ok"), (json!(STANDARD.encode(r.u)), "permission_denied")] {
        assert!(got.1.iter().any(|(a, res)| *a == want.0 && res == want.1), "{want:?} not in {:?}", got.1);
    }
}

/// TestTheRecordReadsAreAnAuditorsRole: the same app with the record RPCs
/// restricted to a role by its policy. A holder without the role is refused
/// each of them PermissionDenied before anything is read; one bound to it
/// reads the robot's records though the relations refuse it the robot, since
/// the trail is an auditor's; and the robot is still the relations' to
/// refuse, to both.
#[tokio::test]
async fn the_record_reads_are_an_auditors_role() {
    let mut r = Records::new();
    let plain = r.database(None);
    let (robots, ..) = as_principal(plain.clone(), "member");
    let v = ask!(robots, add, json!({"tenant":key(r.b.tenant),"alias":"arm-01","keeper":"k"}));
    r.robot = id_of(&v.value()["id"]);
    assert_eq!(ask!(robots, get, json!({"ref":key(r.robot)})).code(), "Ok");
    plain.flush_access().await.unwrap();

    // Every holder may call the app's services but the record reads, which
    // are the auditor's.
    let rules: paydirt::rbac::Rules = serde_json::from_value(json!({
        "roles":{
            "@acme/member":{"methods":["/app.RobotService/*","/app.CellService/*","/app.HolderService/*","/app.TenantService/*"]},
            "@acme/auditor":{"methods":RECORD_READS},
        },
        "bindings":[
            {"role":"@acme/member","holder":"@acme/member"},
            {"role":"@acme/member","holder":"@acme/u"},
            {"role":"@acme/member","holder":"@acme/auditor"},
            {"role":"@acme/auditor","holder":"@acme/auditor"},
        ],
    }))
    .unwrap();
    let policy = paydirt::rbac::Policy::new(paydirt::rbac::Snapshot::new(rules).unwrap());
    let db = r.database(Some(r.refusing())).with_policy(policy);

    let got = records_of(&db, "auditor", r.robot).await.expect("the auditor reads the records");
    assert_eq!(got.0.len(), 1, "{got:?}");
    assert!(!got.1.is_empty());

    // Each record read, by a holder without the role, refused before
    // anything is read.
    let (robots, audits, accesses) = as_principal(db.clone(), "u");
    let line = got.0[0]["id"].clone();
    db.flush_access().await.unwrap();
    let access = {
        let (.., accesses) = as_principal(db.clone(), "auditor");
        ask!(accesses, list, json!({})).value()["items"][0]["id"].clone()
    };
    for v in [
        ask!(audits, list, json!({})),
        ask!(audits, get, json!({"ref":{"id":line}})),
        ask!(accesses, list, json!({})),
        ask!(accesses, get, json!({"ref":{"id":access}})),
    ] {
        assert_eq!((v.code(), v.message()), ("PermissionDenied", "method outside holder roles"), "{v:?}");
    }
    // And the rest of the app is as it was: the robot is the relations'
    // refusal, not the policy's.
    unread(&ask!(robots, get, json!({"ref":key(r.robot)})));
    let (robots, ..) = as_principal(db.clone(), "auditor");
    unread(&ask!(robots, get, json!({"ref":key(r.robot)})));
}

/// An RPC of the app's own that answers a robot's history to whoever may read
/// the robot: the Get is the relations' question, and a refusal ends the call
/// before the past is read.
async fn robot_history(db: &Database, ctx: &connectrpc::RequestContext, robot: [u8; 16]) -> Answer {
    let got = within(db, ctx, "app.Robot", "Get", json!({"ref":key(robot)})).await;
    if got.code() != "Ok" {
        return got;
    }
    within(db, ctx, "app.Robot", "$statements", json!({"subject":got.value()["id"]})).await
}

/// TestAHistoryIsAnsweredToWhoeverMayReadItsSubject: the handler above,
/// called for a holder the engine lets read the robot and for one it
/// refuses. The first is answered the robot's history; the second the
/// relations' refusal, and nothing of the past was read for it. The same
/// handler without the Get is held to the robot's Get too.
#[tokio::test]
async fn a_history_is_answered_to_whoever_may_read_its_subject() {
    let mut r = Records::new();
    let (from, to) = (r.b.cell("from"), r.b.cell("to"));
    r.robot = r.b.robot_in("arm-01", Some(from));
    let (robots, ..) = as_principal(r.database(None), "member");
    let a = ask!(robots, r#move, json!({"ref":key(r.robot),"to":key(to)}));
    assert_eq!(a.code(), "Ok", "{a:?}");

    let (u, robot) = (r.u, r.robot);
    let d = Engine::new();
    d.refuse_with(move |q, v| q.frame.actor.as_deref() == Some(&u[..]) && v.object == robot);
    let db = r.database(Some(guard(&d, Options { entities: vec!["app.Robot".into()], ..Default::default() })));
    let read_past = |ps: Vec<Packet>| calls_of(&ps).iter().any(|(m, _)| m == "$statements");

    let (ctx, tx) = begun_as(&db, "member").await;
    r.b.packets();
    let lines = robot_history(&db, &ctx, r.robot).await;
    assert!(read_past(r.b.packets()));
    assert!(!lines.value().as_array().unwrap().is_empty(), "the event of its move, and its facts");
    drop(tx.finish(false).await);

    let (ctx, tx) = begun_as(&db, "u").await;
    r.b.packets();
    unread(&robot_history(&db, &ctx, r.robot).await);
    assert!(!read_past(r.b.packets()), "the past was read for a caller refused the robot");
    unread(&within(&db, &ctx, "app.Robot", "$statements", json!({"subject":STANDARD.encode(r.robot)})).await);
    drop(tx.finish(false).await);
}

/// TestEveryResourceKindIsAskedAbout: the resource stream reads through no
/// Get, so a walk of the RPCs cannot reach what it sends. Here, for every
/// entity the stream carries (`resources.json`) that the relations decide, a
/// row of it is written and its image handed to a subscriber: through an
/// engine that allows everything it is sent, and was asked about by its own
/// key as a read; through one that refuses everything it is not sent, and was
/// asked. Nobody lists what is carried: an entity the stream gains with no
/// fixture here fails until it has one.
#[tokio::test]
async fn every_resource_kind_is_asked_about() {
    let carried: Value = serde_json::from_str(include_str!("../resources.json")).unwrap();
    let names = paydirt_store::relation::Names::from_storage(MODEL, POLICIES).unwrap();
    let b = build();
    let every = || Options { entities: vec!["*.*".into()], ..Default::default() };
    let mut shown = 0;
    for entity in carried["entities"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()) {
        if !guard(&Engine::new(), every()).decides(RESOURCE_WATCH, entity) {
            continue;
        }
        for refusing in [false, true] {
            let d = Engine::new();
            if refusing {
                d.refuse_all();
            }
            let s = streams(&b, Some(guard(&d, every())));
            let mut w = subscribe(&s, "").await;
            let alias = format!("kind-{}", hex::encode(&unique()[10..]));
            let tenant = key(b.tenant);
            let added = match entity {
                "app.Robot" => ask!(s.writer.robots, add, json!({"tenant":tenant,"alias":alias})),
                "app.Cell" => ask!(s.writer.cells, add, json!({"tenant":tenant,"alias":alias})),
                "shared.Thing" => ask!(s.writer.things, add, json!({"alias":alias})),
                other => panic!("{other} is carried by the stream and has no fixture here: add one"),
            };
            assert_eq!(added.code(), "Ok", "{entity}: {added:?}");
            let id = id_of(&added.value()["id"]);
            if refusing {
                silent(&mut w).await;
            } else {
                let v = sent(&mut w, Duration::from_secs(5)).await.expect("no event was sent").expect("the watch ended");
                assert_eq!(v["value"]["@type"].as_str().and_then(|t| t.rsplit('/').next()), Some(entity), "{v}");
                shown += 1;
            }
            let asked: Vec<_> = d.take().into_iter().flat_map(|q| q.items).filter(|v| v.entity == entity).collect();
            assert_eq!(asked.len(), 1, "{entity}: the image was not asked about once: {asked:?}");
            assert!(asked[0].action.is_read());
            assert_eq!(asked[0].object, id, "{entity}: an image is asked about by its own key");
            assert_eq!(Some(asked[0].kind.as_str()), names.kind(entity));
        }
    }
    assert_ne!(shown, 0, "no image was sent, so this proved nothing");
}

/// The engine is asked before the call's transaction begins: while it holds
/// one caller's question unanswered, another caller's call is answered, and
/// the first is answered once the engine answers it.
#[tokio::test]
async fn a_question_the_engine_holds_holds_up_nobody_else() {
    let b = build();
    let held = b.robot_in("held", None);
    let free = b.robot_in("free", None);
    let d = Engine::new();
    let release = Arc::new(tokio::sync::Notify::new());
    let r = release.clone();
    d.before(move |q| {
        let hold = q.items.iter().any(|v| v.object == held);
        let r = r.clone();
        Box::pin(async move {
            if hold {
                r.notified().await;
            }
            Ok(())
        })
    });
    let db = b.database(
        b.store(),
        Some(guard(&d, Options { timeout: Duration::from_secs(60), ..Default::default() })),
    );
    let (first, second) = (b.serve_db(db.clone()), b.serve_db(db));
    let waiting = tokio::spawn(async move { ask!(first.robots, get, json!({"ref":key(held)})) });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !d.queries().iter().any(|q| q.items.iter().any(|v| v.object == held)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first caller was never asked about");
    let other = tokio::time::timeout(Duration::from_secs(10), async {
        ask!(second.robots, get, json!({"ref":key(free)}))
    })
    .await
    .expect("a second caller waited on the engine's answer to the first");
    assert_eq!(other.value()["alias"], "free");
    release.notify_one();
    let a = waiting.await.unwrap();
    assert_eq!(a.value()["alias"], "held");
}

/// TestARowNamedByNameIsWrittenByItsKey: a name is resolved once, through
/// the wall and the call's decision, and the request reaches the store by
/// the key it resolved to. A name moved to another row while the engine is
/// asked about the key it resolved to is not a write to a row nobody asked
/// about.
#[tokio::test]
async fn a_row_named_by_name_is_written_by_its_key() {
    let b = build();
    let cell = b.cell("bay");
    let asked = b.robot_in("named", Some(cell));
    let other = b.robot_in("other", Some(cell));
    let d = Engine::new();
    let store = Mutex::new(b.store());
    let tenant = b.tenant;
    let moved = Arc::new(AtomicBool::new(false));
    let m = moved.clone();
    d.refuse_with(move |_, v| {
        if v.object == asked && !m.swap(true, Ordering::SeqCst) {
            let mut s = store.lock().unwrap();
            for (id, alias) in [(asked, "was-named"), (other, "named")] {
                s.call(
                    &Scope::Tenant(tenant.to_vec()),
                    Call {
                        entity: "app.Robot".into(),
                        method: "Patch".into(),
                        request: json!({"ref":key(id),"alias":alias,"dateUpdatedForce":true}),
                    },
                )
                .unwrap();
            }
        }
        false
    });
    let c = b.guarded(&d, Options::default());
    let got = ask!(
        c.robots,
        patch,
        json!({"ref":slug(key(b.tenant), "named"),"dateUpdatedForce":true,"keeper":"patched"})
    );
    assert!(moved.load(Ordering::SeqCst));
    assert_eq!(id_of(&got.value()["id"]), asked, "the write went to the row the name was moved to");
    assert_eq!(b.robot(asked)["keeper"], "patched");
    assert!(b.robot(other)["keeper"].as_str().unwrap_or_default().is_empty());
}

/// A name a call carries is read before the call's transaction, in a read
/// of its own. A request whose caller goes away while that read is open
/// leaves no transaction open: the read is rolled back before the store is
/// handed on, and the next call is served.
#[tokio::test]
async fn a_request_dropped_while_its_names_are_read_leaves_nothing_open() {
    let b = build();
    let named = b.robot_in("named", None);
    let armed = Arc::new(AtomicBool::new(false));
    let held = Arc::new((Mutex::new(None::<String>), std::sync::Condvar::new()));
    let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let finished = Arc::new(Mutex::new(Vec::<(String, bool)>::new()));
    let (a, h, r, f) = (armed.clone(), held.clone(), release.clone(), finished.clone());
    let store = b
        .fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .with_tap(Arc::new(move |p: &Packet| match p {
            Packet::Call { id, .. } if a.swap(false, Ordering::SeqCst) => {
                *h.0.lock().unwrap() = Some(id.clone());
                h.1.notify_all();
                let mut go = r.0.lock().unwrap();
                while !*go {
                    go = r.1.wait(go).unwrap();
                }
            }
            Packet::Finish { id, commit } => f.lock().unwrap().push((id.clone(), *commit)),
            _ => {}
        }));
    let d = Engine::new();
    let c = b.serve_db(b.database(store, Some(guard(&d, Options::default()))));
    armed.store(true, Ordering::SeqCst);
    let robots = c.robots.clone();
    let tenant = b.tenant;
    let task = tokio::spawn(async move {
        let req = json!({"ref":slug(key(tenant), "named"),"dateUpdatedForce":true,"keeper":"patched"});
        let _ = robots.patch(serde_json::from_value(req).unwrap()).await;
    });
    let peek = tokio::task::spawn_blocking(move || {
        let mut id = held.0.lock().unwrap();
        while id.is_none() {
            id = held.1.wait(id).unwrap();
        }
        id.clone().unwrap()
    });
    let peek = tokio::time::timeout(Duration::from_secs(10), peek)
        .await
        .expect("the name was never read")
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    let next = tokio::time::timeout(Duration::from_secs(10), async {
        ask!(c.robots, get, json!({"ref":key(named)}))
    })
    .await
    .expect("the next call waited on the dropped one");
    assert_eq!(next.value()["alias"], "named");
    assert!(
        finished.lock().unwrap().contains(&(peek, false)),
        "the read of the dropped request was not rolled back"
    );
    assert!(b.robot(named)["keeper"].as_str().unwrap_or_default().is_empty());
}

/// An Add names its parent to the engine before anything reads it, wherever
/// it is made: called through the server, it is refused before its
/// transaction is begun; made inside an RPC's transaction -- an Add, an
/// AddMany, or the check of their input -- it is refused before the store is
/// handed anything of it. A parent never made and a parent the caller may
/// not read are answered alike, as payday's gate answers both of a Get it
/// was refused: PermissionDenied. Nothing reached the store, so the
/// transaction goes on.
#[tokio::test]
async fn an_add_is_decided_before_anything_reads_its_parent() {
    let b = build();
    let refused = b.cell("refused");
    let never = paydirt::mint(10);
    let d = Engine::new();
    d.refuse_with(|_, v| v.entity == "app.Cell" && v.action.is_read());
    let db = b.database(b.store(), Some(guard(&d, Options::default())));
    let c = b.serve_db(db.clone());
    let tenant = key(b.tenant);
    let add = move |cell: [u8; 16]| json!({"tenant":tenant.clone(),"cell":key(cell),"alias":"armed"});
    let asked = |d: &Engine| -> Vec<[u8; 16]> {
        d.take()
            .into_iter()
            .flat_map(|q| q.items)
            .filter(|v| v.entity == "app.Cell" && v.action.is_read())
            .map(|v| v.object)
            .collect()
    };
    b.packets();
    let mut many = Vec::new();
    for cell in [refused, never] {
        unread(&ask!(c.robots, add, add(cell)));
        many.push(ask!(c.robots, add_many, json!({"items":[add(cell)]})));
        assert_eq!(asked(&d), [cell, cell], "the parent was not asked about");
    }
    assert_eq!(many[0].code(), "PermissionDenied", "{many:?}");
    assert_eq!(many[0], many[1]);
    let ps = b.packets();
    assert!(
        !ps.iter().any(|p| matches!(
            p,
            Packet::Begin { .. } | Packet::BeginOrigin { .. } | Packet::Call { .. } | Packet::Decided { .. }
        )),
        "the store was handed something of a refused Add: {ps:?}"
    );

    let (ctx, tx) = begun(&db).await;
    b.packets();
    for cell in [refused, never] {
        for method in ["Add", "$check_add"] {
            unread(&within(&db, &ctx, "app.Robot", method, add(cell)).await);
        }
        let mut many = Vec::new();
        for m in ["AddMany", "$check_add_many"] {
            many.push(within(&db, &ctx, "app.Robot", m, json!({"items":[add(cell)]})).await);
        }
        assert_eq!(many[0].code(), "PermissionDenied", "{many:?}");
        assert_eq!(many[0], many[1]);
        assert_eq!(asked(&d), [cell; 4], "the parent was not asked about");
    }
    let ps = b.packets();
    assert!(calls_of(&ps).is_empty(), "{:?}", calls_of(&ps));
    let made = within(&db, &ctx, "app.Robot", "Add", json!({"tenant":key(b.tenant),"alias":"after"})).await;
    assert_eq!(made.code(), "Ok", "{made:?}");
    tx.finish(true).await.unwrap();
    assert_eq!(b.robot(id_of(&made.value()["id"]))["alias"], "after");
}

/// The row a file is claimed for is read only once the relations let the
/// caller read it: the tenant an Add names, and the row a Patch writes, are
/// asked about as their Get before anything is read of them, and a refusal
/// is the Get's. A tenant never made is answered as one refused. Allowed,
/// the read is sent with what was decided of it.
#[tokio::test]
async fn a_file_is_claimed_only_for_a_row_the_relations_let_the_caller_read() {
    use paydirt::asset::{self, flob};
    let b = build();
    let robot = b.robot_in("arm", None);
    let options = || Options {
        entities: vec!["app.Robot".into(), "app.Cell".into(), "app.Tenant".into()],
        ..Default::default()
    };
    let files = || Some(asset::Config::default().on(Arc::new(flob::MemStores::new())).unwrap());
    let manual = json!({"ref":{"digest":flob::Digest::from_bytes(b"manual").into_string()}});
    let tenant_get = "/app.TenantService/Get";
    let d = Engine::new();
    d.refuse_with(move |q, v| {
        v.action.is_read() && ((v.entity == "app.Tenant" && q.by == tenant_get) || v.object == robot)
    });
    let c = b.serve_db(b.database(b.store(), Some(guard(&d, options()))).with_assets(files()));
    b.packets();
    for tenant in [b.tenant, paydirt::mint(1)] {
        unread(&ask!(c.robots, add, json!({"tenant":key(tenant),"alias":"filed","manual":manual})));
        let first = d.take().into_iter().next().expect("nothing was asked");
        assert_eq!((first.method.as_str(), first.by.as_str()), ("/app.RobotService/Add", tenant_get));
        assert_eq!(first.items[0].object, tenant);
    }
    unread(&ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true,"manual":manual})));
    let first = d.take().into_iter().next().expect("nothing was asked");
    assert_eq!((first.method.as_str(), first.by.as_str()), ("/app.RobotService/Patch", GET));
    let ps = b.packets();
    assert!(
        !ps.iter().any(|p| matches!(p, Packet::AssetTenant { .. })),
        "a row was read for a claim before it was decided: {ps:?}"
    );

    let d = Engine::new();
    let c = b.serve_db(b.database(b.store(), Some(guard(&d, options()))).with_assets(files()));
    // Nothing was uploaded as it, so the claim itself fails: the read of the
    // tenant is what is looked at.
    let _ = ask!(c.robots, add, json!({"tenant":key(b.tenant),"alias":"filed","manual":manual}));
    let sent: Vec<_> = b
        .packets()
        .into_iter()
        .filter_map(|p| match p {
            Packet::AssetTenant { verdict, request, .. } => Some((verdict, request)),
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].0.is_some(), "the read was sent undecided");
    assert_eq!(sent[0].1["tenant"], key(b.tenant));
}

/// Where a Guard is installed, every packet the store is handed is one the
/// relations say may be: through Gets, Lists, Adds, writes, a Watch and an
/// RPC's transaction, each is sent as [paydirt_store::relation::sendable]
/// says, and the calls among them are the Guard's own reads or calls it
/// decided.
#[tokio::test]
async fn with_a_guard_every_packet_is_one_the_relations_say_may_be_sent() {
    let b = build();
    let cell = b.cell("bay");
    let robot = b.robot_in("arm", Some(cell));
    let d = Engine::new();
    let db = b.database(b.store(), Some(guard(&d, Options::default())));
    let c = b.serve_db(db.clone());
    b.packets();
    assert_eq!(ask!(c.robots, get, json!({"ref":key(robot)})).code(), "Ok");
    assert_eq!(ask!(c.robots, get, json!({"ref":slug(key(b.tenant), "arm")})).code(), "Ok");
    assert_eq!(ask!(c.robots, list, json!({"filters":[{"ref":key(robot)}]})).code(), "Ok");
    let made = ask!(c.robots, add, json!({"tenant":key(b.tenant),"cell":key(cell),"alias":"made"}));
    assert_eq!(made.code(), "Ok", "{made:?}");
    let patched = ask!(c.robots, patch, json!({"ref":key(robot),"dateUpdatedForce":true,"keeper":"k"}));
    assert_eq!(patched.code(), "Ok", "{patched:?}");
    assert_eq!(first(&c, json!({"filters":[{"ref":key(robot)}]})).await.code(), "Ok");
    let (ctx, tx) = begun(&db).await;
    let checked = within(&db, &ctx, "app.Robot", "$check_add", json!({"tenant":key(b.tenant),"cell":key(cell),"alias":"checked"})).await;
    assert_eq!(checked.code(), "Ok", "{checked:?}");
    tx.finish(true).await.unwrap();
    let ps = b.packets();
    let mut kinds = std::collections::BTreeSet::new();
    for p in &ps {
        paydirt_store::relation::sendable(p).unwrap_or_else(|e| panic!("{p:?}: {e:?}"));
        kinds.insert(p.kind());
    }
    for k in ["Begin", "BeginOrigin", "Decided", "Call", "Finish"] {
        assert!(kinds.contains(k), "no {k} was sent, so this proved nothing of it: {kinds:?}");
    }
}

/// What a stream's read carried is asked about once its transaction is
/// closed: while the engine holds the question a Watch's poll asks of the
/// row it re-read, another caller's call is answered, and the Watch is sent
/// the row once the engine answers.
#[tokio::test]
async fn what_a_stream_read_is_asked_about_with_the_store_free() {
    let b = build();
    let watched = b.robot_in("watched", None);
    let free = b.robot_in("free", None);
    let d = Engine::new();
    let armed = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let (a, r) = (armed.clone(), release.clone());
    d.before(move |q| {
        let hold = a.load(Ordering::SeqCst) && q.method == WATCH;
        let r = r.clone();
        Box::pin(async move {
            if hold {
                r.notified().await;
            }
            Ok(())
        })
    });
    let db = b.database(
        b.store(),
        Some(guard(&d, Options { timeout: Duration::from_secs(60), ..Default::default() })),
    );
    let (watcher, other) = (b.serve_db(db.clone()), b.serve_db(db));
    let mut s = watcher
        .robots
        .watch(serde_json::from_value(json!({"filters":[{"ref":key(watched)}]})).unwrap())
        .await
        .unwrap();
    macro_rules! said {
        ($s:expr) => {{
            let v = tokio::time::timeout(Duration::from_secs(10), $s.message())
                .await
                .expect("the watch said nothing")
                .unwrap()
                .unwrap();
            serde_json::to_value(v.to_owned_message()).unwrap()
        }};
    }
    let _ = said!(s);
    armed.store(true, Ordering::SeqCst);
    let asked = d.queries().len();
    let patched = ask!(other.robots, patch, json!({"ref":key(watched),"dateUpdatedForce":true,"keeper":"moved"}));
    assert_eq!(patched.code(), "Ok", "{patched:?}");
    // A stream is read as its caller reads it, here for longer than the
    // other caller below is waited for.
    let next = tokio::spawn(async move {
        let v = tokio::time::timeout(Duration::from_secs(60), s.message())
            .await
            .expect("the watch said nothing")
            .unwrap()
            .unwrap();
        serde_json::to_value(v.to_owned_message()).unwrap()
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !d.queries()[asked..].iter().any(|q| q.method == WATCH) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the poll was never asked about");
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        ask!(other.robots, get, json!({"ref":key(free)}))
    })
    .await
    .expect("another caller waited on what a stream's read was asked");
    assert_eq!(got.value()["alias"], "free");
    release.notify_one();
    let res = next.await.unwrap();
    assert_eq!(res["items"][0]["value"]["keeper"], "moved", "{res}");
}

/// What a call's read carried is asked about before its answer is handed to
/// the app's layers above the sink, in the call's transaction, with the
/// store held: the Guard's timeout bounds how long. An engine that holds the
/// question holds another caller no longer than that, and the call it was
/// asked for fails as a Check that was not answered in time does.
#[tokio::test]
async fn a_carried_rows_question_holds_the_store_no_longer_than_the_guards_timeout() {
    let b = build();
    let cell = b.cell("bay");
    let carrying = b.robot_in("carrying", Some(cell));
    let free = b.robot_in("free", None);
    let d = Engine::new();
    d.before(move |q| {
        let hold = q.items.iter().any(|v| v.object == cell);
        Box::pin(async move {
            if hold {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    });
    let bound = Duration::from_millis(500);
    let db = b.database(b.store(), Some(guard(&d, Options { timeout: bound, ..Default::default() })));
    let (first, second) = (b.serve_db(db.clone()), b.serve_db(db));
    let select = json!({"alias":true,"cell":{"alias":true}});
    let waiting = tokio::spawn(async move {
        ask!(first.robots, get, json!({"ref":key(carrying),"select":select}))
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !d.queries().iter().any(|q| q.items.iter().any(|v| v.object == cell)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the carried row was never asked about");
    let started = std::time::Instant::now();
    let other = tokio::time::timeout(Duration::from_secs(10), async {
        ask!(second.robots, get, json!({"ref":key(free)}))
    })
    .await
    .expect("a second caller waited past the bound");
    assert_eq!(other.value()["alias"], "free");
    assert!(started.elapsed() < bound * 4, "held {:?}", started.elapsed());
    let held = waiting.await.unwrap();
    assert_eq!(held.code(), "DeadlineExceeded", "{held:?}");
}

/// What the engine was asked, as the call that wrote asked it: each check's
/// outer method, operation and items.
fn checks_of(qs: &[Query]) -> Vec<String> {
    qs.iter().map(|q| format!("{} {} {:?}", q.method, q.by, q.items)).collect()
}

/// TestTheGateAsksTheRelationsNothingAboutAStep: the gate reads a row a
/// write's own name goes through with the caller's scope alone. With a Guard
/// that decides the write's entity, the step's, both or neither, a Patch and
/// an Apply by a name ask the engine what they ask with no gate in front --
/// the same RPC made in a transaction of its own -- through the
/// caller's tenant by key and by alias, through another tenant by key, with
/// and without the name; and nothing is ever asked under the step's own Get.
/// A tenant the caller cannot see, by its alias, is no tenant at all, and the
/// engine is asked no more about it than with no gate in front.
#[tokio::test]
async fn the_gate_asks_the_relations_nothing_about_a_step() {
    let b = build();
    let other = b.other();
    b.sow(other, 1, "x");
    b.robot_in("arm", None);
    let patch = |r: &Value| json!({"ref":r,"dateUpdatedForce":true});
    let apply = |r: &Value| {
        json!({"ref":r,"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"k"}}}]}}})
    };
    let alike = [
        ("through the caller's tenant by key", slug(key(b.tenant), "arm")),
        ("through the caller's tenant by alias", slug(acme(), "arm")),
        ("a name nobody has in the caller's tenant", slug(key(b.tenant), "nobody")),
        ("through another tenant that has it", slug(key(other), "xa")),
        ("through another tenant without it", slug(key(other), "nobody")),
    ];
    let hidden = [
        ("through another tenant by alias", slug(json!({"alias":"other"}), "xa")),
        ("through a tenant alias nobody has", slug(json!({"alias":"nowhere"}), "xa")),
        ("through a tenant there is none of", slug(key(paydirt::mint(1)), "xa")),
    ];
    let step = "/app.TenantService/Get";
    for entities in [
        vec!["app.Robot"],
        vec!["app.Tenant"],
        vec!["app.Robot", "app.Tenant"],
        vec!["app.Cell"],
        vec!["*.*"],
    ] {
        let d = Engine::new();
        let o = || Options {
            entities: entities.iter().map(|v| v.to_string()).collect(),
            ..Default::default()
        };
        let sink = b.database(b.store(), Some(guard(&d, o())));
        let gated = b.guarded(&d, o());
        for verb in ["Patch", "Apply"] {
            let request = |r: &Value| if verb == "Patch" { patch(r) } else { apply(r) };
            for (what, r) in alike.iter().chain(&hidden) {
                let name = format!("{entities:?} {verb} {what}");
                d.take();
                let (ctx, tx) = begun_for(&sink, "member", verb).await;
                let want = within(&sink, &ctx, "app.Robot", verb, request(r)).await;
                tx.finish(false).await.unwrap();
                let alone = d.take();
                let got = robots(&gated, verb, request(r)).await;
                let qs = d.take();
                assert!(
                    qs.iter().all(|q| q.by != step),
                    "{name}: the engine was asked about the step: {:?}",
                    checks_of(&qs)
                );
                if hidden.iter().any(|(h, _)| h == what) {
                    assert_eq!(got.code(), "NotFound", "{name}: {got:?}");
                    assert!(
                        qs.len() <= alone.len(),
                        "{name}: asked {:?}, and with no gate in front {:?}",
                        checks_of(&qs),
                        checks_of(&alone)
                    );
                } else {
                    assert_eq!(checks_of(&qs), checks_of(&alone), "{name}: what the engine was asked");
                    assert_eq!(got.code(), want.code(), "{name}: {got:?} against {want:?}");
                }
            }
        }
    }

    // A Guard of every entity: a write by a name through a tenant given by
    // key -- the caller's or another's -- is one Check, about the robot, and
    // none about a tenant.
    let d = Engine::new();
    let gated = b.guarded(
        &d,
        Options {
            entities: vec!["*.*".into()],
            ..Default::default()
        },
    );
    for (what, r) in &alike {
        if r["slug"]["tenant"].get("alias").is_some() {
            continue;
        }
        d.take();
        robots(&gated, "Patch", patch(r)).await;
        let qs = d.take();
        assert_eq!(qs.len(), 1, "{what}: {:?}", checks_of(&qs));
        assert!(
            qs[0].items.iter().all(|v| v.entity == "app.Robot"),
            "{what}: {:?}",
            checks_of(&qs)
        );
    }
}

/// TestACallerRefusedItsTenantsRowWritesItsRobotsByName: an engine may let a
/// caller read and write its robots and not read its own tenant's row. The
/// gate's read of the tenant a robot's slug goes through is the scope's, so a
/// Get, a Patch and an Apply of the robot by its slug -- the tenant by key --
/// are made, as they are with no gate in front; and the tenant itself is
/// still refused.
#[tokio::test]
async fn a_caller_refused_its_tenants_row_writes_its_robots_by_name() {
    let b = build();
    b.robot_in("arm", None);
    let d = Engine::new();
    d.refuse(&[b.tenant]);
    let s = b.guarded(
        &d,
        Options {
            entities: vec!["*.*".into()],
            ..Default::default()
        },
    );
    let r = slug(key(b.tenant), "arm");
    let got = robots(&s, "Get", json!({"ref":r})).await;
    assert_eq!(got.code(), "Ok", "Get: {got:?}");
    let got = robots(&s, "Patch", json!({"ref":r,"dateUpdatedForce":true,"keeper":"k"})).await;
    assert_eq!(got.code(), "Ok", "Patch: {got:?}");
    let got = robots(
        &s,
        "Apply",
        json!({"ref":r,"patch":{"delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"name":"keeper"}}}]},"assign":{"value":{"s":"k2"}}}]}}}),
    )
    .await;
    assert_eq!(got.code(), "Ok", "Apply: {got:?}");
    assert_eq!(got.value()["keeper"], "k2");

    let got = ask!(s.tenants, get, json!({"ref":key(b.tenant)}));
    assert_eq!(got.code(), "PermissionDenied", "the tenant itself: {got:?}");
}
