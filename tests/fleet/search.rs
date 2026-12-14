#![cfg(feature = "client")]
//! payday's search with an engine (docs/guide/search.md §7 and §14) through this
//! app's own router, in-process: the engine pdtest's (`paydirt::search::memory`),
//! the index kept from the queue by `paydirt::search::Indexer`.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::{Reading, Robot, RobotAddRequest, Tenant},
        payday::{SearchRequest, SearchResponse},
        shared::Thing,
    },
    services::{
        app::{RobotServiceClient, TenantServiceClient},
        payday::ResourceServiceClient,
        shared::ThingServiceClient,
    },
    storage::SEARCH_TABLE,
    transport::{self, Database, MODEL, POLICIES, SearchLimits},
};
use paydirt::search::{
    Error, Found, Fresh, Indexer, Names, memory::Memory, shape_of,
};
use paydirt_store::{Call, Scope, ScopeRule, Store, relation::Options, search::Source};
use paydirt_test::relation::Engine;
use serde_json::{Value, json};
use std::{
    cell::Cell,
    sync::Arc,
    time::{Duration, Instant},
};

/// A deployment of this app with an engine named, and the index kept for it;
/// once [`Kept::guarded`], a Guard of `rels` over every entity on every server
/// it serves, `rels` told every row there is.
struct Kept {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    engine: Memory,
    index: Indexer,
    rels: Engine,
    guarded: Cell<bool>,
    skip: Cell<Option<&'static str>>,
}

fn kept() -> Kept {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let tenant = paydirt_test::id(1, 300);
    let names = Names::parse(SEARCH_TABLE.expect("the fleet declares a search")).unwrap();
    let source = Arc::new(Source::new(fixture.store(MODEL, POLICIES).unwrap(), names.clone()).unwrap());
    let engine = Memory::new();
    let mut index = Indexer::new(source.clone(), source, Arc::new(engine.clone()));
    index.shape = shape_of(&names);
    engine.made(&index.shape);
    let k = Kept {
        fixture,
        tenant,
        engine,
        index,
        rels: Engine::new(),
        guarded: Cell::new(false),
        skip: Cell::new(None),
    };
    k.rels.exist(&[tenant]);
    k.store()
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    k
}

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

/// Clients of a server of the app, as the tenant's member.
struct Served {
    resources: ResourceServiceClient<Transport>,
    robots: RobotServiceClient<Transport>,
    tenants: TenantServiceClient<Transport>,
    things: ThingServiceClient<Transport>,
}

/// The member's credential.
const MEMBER: (&str, &str) = ("authorization", "Bearer member");

impl Kept {
    /// The store every write goes through: a line on the queue for each.
    fn store(&self) -> Store {
        self.fixture.store(MODEL, POLICIES).unwrap().with_search(true).unwrap()
    }

    /// A server of `store` that asks `engine` and indexes what a call wrote
    /// with `fresh`; one with no engine when `engine` is none.
    fn serve(&self, store: Store, engine: Option<(Fresh, SearchLimits)>) -> Served {
        self.serve_as(self.database(store, engine), &[MEMBER])
    }

    /// The server [`Kept::serve`] makes, before it is served.
    fn database(&self, store: Store, engine: Option<(Fresh, SearchLimits)>) -> Database {
        self.database_of(store, engine, json!({"member":hex::encode(self.tenant)}))
    }

    /// [`Kept::database`] with the callers `principals` names.
    fn database_of(&self, store: Store, engine: Option<(Fresh, SearchLimits)>, principals: Value) -> Database {
        let mut db = Database::from_store(store, &principals.to_string())
            .unwrap()
            .allow_general_writes(true);
        if let Some((fresh, limits)) = engine {
            db = db.with_search(fresh, limits);
        }
        if self.guarded.get() {
            let skip = self.skip.get();
            let o = Options {
                entities: vec!["*.*".into()],
                skip: skip.map(|m| Arc::new(move |v: &str| v == m) as _),
                ..Default::default()
            };
            db = db.with_relations(transport::relations(self.rels.arc(), o).unwrap());
        }
        db
    }

    /// Every server served from here on with a Guard of `rels` over every
    /// entity (payday's `searched.guarded`).
    fn guarded(&self) -> &Engine {
        self.guarded.set(true);
        &self.rels
    }

    /// `db` served to a caller who sends `headers`.
    fn serve_as(&self, db: Database, headers: &[(&'static str, &'static str)]) -> Served {
        self.serve_public_as(db, headers, fleet::PUBLIC)
    }

    /// [`Kept::serve_as`], by a deployment that serves `public` to callers
    /// with no credential.
    fn serve_public_as(&self, db: Database, headers: &[(&'static str, &'static str)], public: &'static [&'static str]) -> Served {
        let (transport, mut config) = paydirt_test::client(fleet::serve_public(db, "search".into(), public).0);
        for (k, v) in headers {
            config = config.with_default_header(*k, http::HeaderValue::from_static(v));
        }
        let config: ClientConfig = config;
        Served {
            resources: ResourceServiceClient::new(transport.clone(), config.clone()),
            robots: RobotServiceClient::new(transport.clone(), config.clone()),
            tenants: TenantServiceClient::new(transport.clone(), config.clone()),
            things: ThingServiceClient::new(transport, config),
        }
    }

    /// A server of each path: with no engine, and with the engine and the
    /// index caught up with every write.
    async fn paths(&self, limits: SearchLimits) -> [(bool, Served); 2] {
        self.drain().await;
        [
            (false, self.serve(self.store(), None)),
            (true, self.served(limits)),
        ]
    }

    /// A second tenant, "other", which the member is not.
    fn other(&self) -> [u8; 16] {
        let other = self.told(paydirt_test::id(1, 301));
        self.store()
            .seed(vec![(
                "app.Tenant".into(),
                json!({"id":STANDARD.encode(other),"alias":"other"}),
            )])
            .unwrap();
        other
    }

    /// `method` of `entity` called as `tenant`, beneath the servers.
    fn call_in(&self, tenant: [u8; 16], entity: &str, method: &str, request: Value) -> Value {
        self.store()
            .call(
                &Scope::Tenant(tenant.to_vec()),
                Call {
                    entity: entity.into(),
                    method: method.into(),
                    request,
                },
            )
            .unwrap()
    }

    fn robot_in(&self, tenant: [u8; 16], alias: &str, keeper: &str) -> [u8; 16] {
        self.told(id_of(&self.call_in(
            tenant,
            "app.Robot",
            "Add",
            json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":alias,"keeper":keeper}),
        )["id"]))
    }

    /// `id`, told to the relations as a row there is.
    fn told(&self, id: [u8; 16]) -> [u8; 16] {
        self.rels.exist(&[id]);
        id
    }

    /// Erases a row beneath the servers, as `tenant`: the index has it until
    /// a pass takes the line.
    fn erase_in(&self, tenant: [u8; 16], entity: &str, id: [u8; 16]) {
        self.call_in(tenant, entity, "Erase", json!({"id":STANDARD.encode(id)}));
    }

    /// A server with the engine, which indexes what a call wrote.
    fn served(&self, limits: SearchLimits) -> Served {
        self.serve(self.store(), Some((Fresh::new(self.index.clone()), limits)))
    }

    /// Writes `request` as the tenant, beneath the servers.
    fn add(&self, entity: &str, request: Value) -> [u8; 16] {
        let row = self
            .store()
            .call(
                &Scope::Tenant(self.tenant.to_vec()),
                Call {
                    entity: entity.into(),
                    method: "Add".into(),
                    request,
                },
            )
            .unwrap();
        self.told(id_of(&row["id"]))
    }

    fn robot(&self, alias: &str, keeper: &str) -> [u8; 16] {
        self.add(
            "app.Robot",
            json!({"tenant":{"id":STANDARD.encode(self.tenant)},"alias":alias,"keeper":keeper}),
        )
    }

    fn thing(&self, alias: &str) -> [u8; 16] {
        self.add("shared.Thing", json!({"alias":alias}))
    }

    /// Every line taken, until none is due.
    async fn drain(&self) {
        let q = &self.index.queue;
        loop {
            self.index.pass().await.unwrap();
            if q.due(q.now().unwrap(), 1).unwrap().is_empty() {
                return;
            }
        }
    }

    fn in_queue(&self) -> usize {
        let q = &self.index.queue;
        q.due(q.now().unwrap(), 1000).unwrap().len()
    }
}

fn id_of(v: &Value) -> [u8; 16] {
    STANDARD
        .decode(v.as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap()
}

fn asked(query: Value) -> SearchRequest {
    serde_json::from_value(query).unwrap()
}

async fn search(s: &Served, query: Value) -> Result<SearchResponse, connectrpc::ConnectError> {
    Ok(s.resources.search(asked(query)).await?.into_owned())
}

/// The alias of each row a search answered, in its order.
fn names(res: &SearchResponse) -> Vec<String> {
    res.hits
        .iter()
        .map(|h| {
            let any = h.value.as_option().unwrap();
            let bytes = &any.value[..];
            match any.type_url.rsplit('/').next().unwrap() {
                "app.Robot" => Robot::decode_from_slice(bytes).unwrap().alias,
                "shared.Thing" => Thing::decode_from_slice(bytes).unwrap().alias,
                "app.Tenant" => Tenant::decode_from_slice(bytes).unwrap().alias,
                "app.Reading" => hex::encode(Reading::decode_from_slice(bytes).unwrap().id),
                other => panic!("a hit of {other}"),
            }
        })
        .collect()
}

fn limits_of(e: &Memory) -> Vec<usize> {
    e.queries().iter().map(|q| q.limit).collect()
}

const CONTAINS: &str = "SEARCH_MATCH_CONTAINS";

/// payday's TestASavedRowIsFoundAtOnce: a row saved over the wire is found by
/// the search that follows, with no loop running and its line still in the
/// queue; with what a call wrote left to the loop, it is found only once a
/// pass has taken the line.
#[tokio::test]
async fn a_saved_row_is_found_at_once() {
    let k = kept();
    k.drain().await;
    let s = k.served(SearchLimits::default());
    let add = |alias: &str| -> RobotAddRequest {
        serde_json::from_value(json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":alias}))
            .unwrap()
    };
    s.robots.add(add("zz-saved")).await.unwrap();
    k.engine.take_queries();
    let res = search(&s, json!({"query":"zz-saved"})).await.unwrap();
    assert_eq!(names(&res), ["zz-saved"], "found at once");
    assert!(!k.engine.take_queries().is_empty(), "by the index, and not by the Lists");
    assert_eq!(k.in_queue(), 1, "and its line is the loop's still");

    let mut left = Fresh::new(k.index.clone());
    left.most = 0;
    let s = k.serve(k.store(), Some((left, SearchLimits::default())));
    s.robots.add(add("zz-later")).await.unwrap();
    let res = search(&s, json!({"query":"zz-later"})).await.unwrap();
    assert!(names(&res).is_empty(), "without it, not before a pass");
    assert!(!k.engine.take_queries().is_empty(), "the index was asked, and had it not");
    k.drain().await;
    let res = search(&s, json!({"query":"zz-later"})).await.unwrap();
    assert_eq!(names(&res), ["zz-later"]);

    let s = k.served(SearchLimits::default());
    let v = s.robots.add(add("zz-again")).await.unwrap().into_owned();
    let id: [u8; 16] = v.id.as_slice().try_into().unwrap();
    assert!(k.engine.doc("robot", id).is_some(), "indexed before it answered");
}

const DESCRIPTORS: &[u8] = include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/generated/storage/descriptors.binpb"));

/// Whether the fixture's database holds `marker` anywhere, read as bytes off
/// its files: any row of any table, the trail and the queues among them.
fn holds(k: &Kept, marker: &str) -> bool {
    let base = k.fixture.url();
    [base.clone(), format!("{base}-wal")]
        .iter()
        .filter_map(|p| std::fs::read(p).ok())
        .any(|b| b.windows(marker.len()).any(|w| w == marker.as_bytes()))
}

/// payday's TestASearchIsRecordedAndItsQueryIsNot: a search whose answer
/// carries a robot's keeper, a person, leaves an access record of that robot,
/// with the rest of what it asked and not what was typed; and what was typed
/// is in no row of any table and in no line said of the search, even when
/// the engine failed with the query in its own words. On both paths.
#[tokio::test]
async fn a_search_is_recorded_and_its_query_is_not() {
    use fleet::proto::payday::AccessDetail;
    const TYPED: &str = "q7-mark"; // written "Q7-Marker": typed differently from anything written
    let k = kept();
    let robot = k.robot("arm-k", "Kim Q7-Marker");
    k.drain().await;
    let logged = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let mut index = k.index.clone();
    let heard = logged.clone();
    index.log = Arc::new(move |_: paydirt::search::Level, line: &str| heard.lock().unwrap().push(line.to_owned()));
    let records = || {
        k.store()
            .call(&Scope::Internal, Call { entity: "app.Access".into(), method: "List".into(), request: json!({"size": 1000}) })
            .unwrap()["items"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    };
    for engine in [false, true] {
        let store = k
            .store()
            .with_trail(serde_json::from_value(json!({"default":"value","access":true})).unwrap(), DESCRIPTORS, transport::ADMISSION_SCHEMA)
            .unwrap();
        let db = k.database(store, engine.then(|| (Fresh::new(index.clone()), SearchLimits::default())));
        db.flush_access().await.unwrap();
        let before = records().len();
        let s = k.serve_as(db.clone(), &[MEMBER]);
        k.engine.take_queries();
        let res = search(&s, json!({"query":TYPED.to_uppercase(),"fields":["keeper"],"limit":3})).await.unwrap();
        assert_eq!(names(&res), ["arm-k"], "{engine}");
        assert_eq!(!k.engine.take_queries().is_empty(), engine, "{engine}: found by the engine the deployment named");

        db.flush_access().await.unwrap();
        let rs = records();
        let rs = &rs[before..];
        assert_eq!(rs.len(), 1, "{engine}: {rs:?} of {:?}; answered {}", records().iter().map(|r| (r["action"].clone(), r["subjects"].clone())).collect::<Vec<_>>(), serde_json::to_string(&res).unwrap_or_else(|e| e.to_string()));
        assert_eq!(rs[0]["action"], SEARCH, "{engine}");
        assert_eq!(rs[0]["subjects"], json!([STANDARD.encode(robot)]), "{engine}: the robot whose keeper was shown");
        let detail = AccessDetail::decode_from_slice(&STANDARD.decode(rs[0]["value"].as_str().unwrap()).unwrap()).unwrap();
        let kept = SearchRequest::decode_from_slice(&detail.request).unwrap();
        assert!(kept.query.is_empty(), "{engine}: what was typed");
        assert_eq!(kept.fields, ["keeper"], "{engine}: and the rest of what it asked is kept");
        assert_eq!(kept.limit, 3, "{engine}");

        if engine {
            k.engine.on_find().fail(Error::Failed(format!("the index has no {TYPED:?}")));
            let err = search(&s, json!({"query":TYPED})).await.unwrap_err();
            k.engine.heal();
            assert_eq!(err.code, ErrorCode::Unavailable, "{err:?}");
            assert!(!err.message.as_deref().unwrap_or_default().contains(TYPED), "{err:?}");
            assert!(logged.lock().unwrap().iter().any(|l| l.contains("search engine failed")), "the failure is logged: {:?}", logged.lock().unwrap());
        }
        db.flush_access().await.unwrap();
    }
    for marker in [TYPED.to_owned(), TYPED.to_uppercase()] {
        assert!(!logged.lock().unwrap().iter().any(|l| l.contains(&marker)), "a line said holds the query: {:?}", logged.lock().unwrap());
        assert!(!holds(&k, &marker), "a row holds the query {marker}");
    }
    // And the check can see a value: what the robot was written with.
    assert!(holds(&k, "arm-k"));
}

/// payday's TestASaveIsNeverFailedByTheEngine: an engine that fails, panics or
/// takes longer than the wait costs a save at most the wait, and the save
/// answers as it would have; the next pass indexes it.
#[tokio::test]
async fn a_save_is_never_failed_by_the_engine() {
    for how in ["failing", "panicking", "slow"] {
        let k = kept();
        k.drain().await;
        match how {
            "failing" => k.engine.on_write().fail(Error::Failed("connection refused".into())),
            "panicking" => k.engine.on_write().panic("arm"),
            _ => k.engine.on_write().delay(Duration::from_secs(60)),
        };
        let mut fresh = Fresh::new(k.index.clone());
        fresh.wait = Duration::from_millis(100);
        let s = k.serve(k.store(), Some((fresh, SearchLimits::default())));
        let began = Instant::now();
        let v = s
            .robots
            .add(
                serde_json::from_value(
                    json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-saved"}),
                )
                .unwrap(),
            )
            .await
            .unwrap_or_else(|e| panic!("{how}: {e}"))
            .into_owned();
        assert!(began.elapsed() < Duration::from_secs(5), "{how}");
        let id: [u8; 16] = v.id.as_slice().try_into().unwrap();
        assert!(k.engine.doc("robot", id).is_none(), "{how}");

        k.engine.heal();
        k.drain().await;
        assert!(k.engine.doc("robot", id).is_some(), "{how}: the next pass");
    }
}

/// payday's TestSearchFailsWithItsEngine: an engine that errs, does not answer
/// in time, or panics, fails the search Unavailable, having been asked once;
/// healed, the same search reads its candidates back.
#[tokio::test]
async fn search_fails_with_its_engine() {
    let k = kept();
    k.robot("arm", "");
    k.drain().await;
    let limits = SearchLimits {
        engine_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let s = k.served(limits);
    for how in ["an error", "no answer in time", "a panic"] {
        k.engine.heal();
        match how {
            "an error" => k.engine.on_find().fail(Error::Failed("arm".into())),
            "no answer in time" => k.engine.on_find().delay(Duration::from_secs(60)),
            _ => k.engine.on_find().panic("arm"),
        };
        k.engine.take_queries();
        let err = search(&s, json!({"query":"arm"})).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable, "{how}: {err}");
        assert_eq!(k.engine.take_queries().len(), 1, "{how}");
    }
    k.engine.heal();
    let res = search(&s, json!({"query":"arm"})).await.unwrap();
    assert_eq!(names(&res), ["arm"]);
}

/// payday's searchreindex_test.go:474, its served half: once the indexes are
/// removed, a search is Unavailable -- not empty, and not the search with no
/// engine -- the engine asked once.
#[tokio::test]
async fn a_search_with_the_indexes_removed_is_unavailable() {
    let k = kept();
    k.robot("arm", "");
    k.drain().await;
    let s = k.served(SearchLimits::default());
    assert_eq!(names(&search(&s, json!({"query":"arm"})).await.unwrap()), ["arm"]);
    k.index.remove_indexes().await.unwrap();
    k.engine.take_queries();
    let err = search(&s, json!({"query":"arm"})).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{err}");
    assert_eq!(k.engine.take_queries().len(), 1, "the engine was asked, once");
}

/// payday's TestSearchWaitsOnSoManyEngineCalls: an engine that hangs, ignoring
/// its deadline, holds a place for each call it was asked until it returns;
/// with every place held, a search is Unavailable at once, without asking it;
/// once it returns, searches are answered again.
#[tokio::test]
async fn search_waits_on_so_many_engine_calls() {
    let k = kept();
    k.robot("busy", "");
    k.drain().await;
    let (free, held) = tokio::sync::watch::channel(false);
    k.engine.on_find().before(Arc::new(move || {
        let mut held = held.clone();
        Box::pin(async move {
            let _ = held.wait_for(|v| *v).await;
            Ok(())
        })
    }));
    let s = k.served(SearchLimits {
        engine_calls: 2,
        engine_timeout: Duration::from_millis(200),
        ..Default::default()
    });
    for _ in 0..2 {
        let err = search(&s, json!({"query":"busy"})).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable);
    }
    assert_eq!(k.engine.queries().len(), 2);

    let at = Instant::now();
    let err = search(&s, json!({"query":"busy"})).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(at.elapsed() < Duration::from_millis(200), "waited on an engine with every place held");
    assert_eq!(k.engine.queries().len(), 2, "asked with every place held");

    free.send_replace(true);
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(res) = search(&s, json!({"query":"busy"})).await
            && res.hits.len() == 1
        {
            break;
        }
        assert!(Instant::now() < until, "never answered again");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// payday's TestSearchTakesNoWordOfAnEngineAboutWhetherThereIsMore: `more` the
/// wrong way round changes nothing, since whether an engine may have more is
/// read from how many it answered; and an engine that answers fewer than it
/// was asked for is taken at its word, and asked nothing more.
#[tokio::test]
async fn search_takes_no_word_of_an_engine_about_whether_there_is_more() {
    let k = kept();
    for v in ["mw-1", "mw-2", "mw-3"] {
        k.robot(v, "");
    }
    k.drain().await;
    let s = k.served(SearchLimits {
        slack: 1,
        ..Default::default()
    });
    for n in [1, 2, 3, 5] {
        k.engine.honest();
        k.engine.take_queries();
        let a = search(&s, json!({"query":"mw","limit":n})).await.unwrap();
        let honest = limits_of(&k.engine);
        k.engine.flip_more();
        k.engine.take_queries();
        let b = search(&s, json!({"query":"mw","limit":n})).await.unwrap();
        assert_eq!(a, b, "{n}: {:?} and {:?}", names(&a), names(&b));
        assert_eq!(a.more, n < 3, "{n}");
        assert_eq!(honest, limits_of(&k.engine), "{n}");
    }

    k.engine.honest();
    k.engine.find_with(Arc::new(|_| Found {
        hits: Vec::new(),
        more: true,
    }));
    k.engine.take_queries();
    let res = search(&s, json!({"query":"mw"})).await.unwrap();
    assert!(res.hits.is_empty());
    assert!(!res.more);
    assert_eq!(k.engine.queries().len(), 1);
}

/// payday's TestSearchAsksNoEngineAboutATypeItsScopeNarrows: with an engine, a
/// type the app's own scope narrows for the caller -- here a host's scope rule
/// -- is in no query the engine is asked, and is read by its List; a type
/// nothing but the wall narrows is asked of it. A search of both answers the
/// engine's hits first, in its order, then what the List matched, better
/// first; `limit` is of the whole, and `more` says whether either part had
/// more than it let through. With no engine, better first across both.
#[tokio::test]
async fn search_asks_no_engine_about_a_type_its_scope_narrows() {
    let k = kept();
    k.robot("mx-hidden", "elsewhere");
    k.robot("mx", "here");
    k.robot("mx-r", "here");
    k.thing("mxt");
    k.thing("a-mx");
    k.drain().await;
    let hiding: ScopeRule = Arc::new(|entity, _| {
        Ok(if entity == "app.Robot" {
            vec![("keeper".into(), json!("here"))]
        } else {
            Vec::new()
        })
    });
    let scoped = || k.store().with_scopes(vec![hiding.clone()]).unwrap();
    let s = k.serve(scoped(), Some((Fresh::new(k.index.clone()), SearchLimits::default())));
    let both = json!(["app.Robot", "shared.Thing"]);
    for (limit, hits, more) in [
        (10, vec!["mxt", "a-mx", "mx", "mx-r"], false),
        (4, vec!["mxt", "a-mx", "mx", "mx-r"], false),
        (3, vec!["mxt", "a-mx", "mx"], true),
        (2, vec!["mxt", "a-mx"], true),
        (1, vec!["mxt"], true),
    ] {
        k.engine.take_queries();
        let res = search(&s, json!({"query":"mx","types":both,"limit":limit,"match":CONTAINS}))
            .await
            .unwrap();
        assert_eq!(names(&res), hits, "the engine's things, in its order, then the List's robots, better first: limit {limit}");
        assert_eq!(res.more, more, "limit {limit}");
        assert!(res.incomplete.is_empty());
        let qs = k.engine.queries();
        assert!(!qs.is_empty());
        for q in qs {
            let types: Vec<_> = q.kinds.iter().map(|k| k.kind.as_str()).collect();
            assert_eq!(types, ["thing"], "the engine is asked about the thing alone");
        }
    }

    let s = k.serve(scoped(), None);
    let res = search(&s, json!({"query":"mx","types":both,"match":CONTAINS})).await.unwrap();
    assert_eq!(names(&res), ["mx", "mx-r", "mxt", "a-mx"], "with no engine, better first across both");

    // With only the wall, the robots are asked of the engine.
    let s = k.served(SearchLimits::default());
    k.engine.take_queries();
    let res = search(&s, json!({"query":"mx","types":both,"match":CONTAINS})).await.unwrap();
    assert!(names(&res).contains(&"mx-hidden".to_owned()));
    let qs = k.engine.queries();
    assert_eq!(qs.len(), 1);
    assert_eq!(qs[0].kinds.len(), 2);
}

/// payday's searchreindex_test.go:137. A call refused, and an AddMany rolled
/// back when its last item failed, hand the engine nothing. A call that wrote
/// more rows than `Fresh::most` leaves them all to the loop; one that wrote no
/// more has them indexed before it answers.
#[tokio::test]
async fn a_rolled_back_or_refused_write_is_never_indexed() {
    let k = kept();
    let tenant = STANDARD.encode(k.tenant);
    let robot = |alias: &str| json!({"tenant":{"id":tenant},"alias":alias});
    let many = |items: Vec<Value>| -> fleet::proto::app::RobotAddManyRequest {
        serde_json::from_value(json!({ "items": items })).unwrap()
    };
    let s = k.served(SearchLimits::default());
    s.robots.add(serde_json::from_value::<RobotAddRequest>(robot("zz-taken")).unwrap()).await.unwrap();
    k.drain().await;
    k.engine.take_ops();

    let err = s
        .robots
        .add(serde_json::from_value::<RobotAddRequest>(robot("zz-taken")).unwrap())
        .await
        .expect_err("refused");
    assert_eq!(err.code, connectrpc::ErrorCode::AlreadyExists);
    let mut items: Vec<Value> = (0..50).map(|i| robot(&format!("zz-many-{i}"))).collect();
    items.push(robot("zz-taken"));
    let err = s.robots.add_many(many(items)).await.expect_err("rolled back");
    assert_eq!(err.code, connectrpc::ErrorCode::AlreadyExists);
    assert!(k.engine.take_ops().is_empty(), "not one op reaches the engine");
    assert_eq!(k.in_queue(), 0, "and no line is left");

    for (most, at_once) in [(1, false), (2, true)] {
        let mut fresh = Fresh::new(k.index.clone());
        fresh.most = most;
        let s = k.serve(k.store(), Some((fresh, SearchLimits::default())));
        let written = s
            .robots
            .add_many(many(vec![robot(&format!("zz-{most}-a")), robot(&format!("zz-{most}-b"))]))
            .await
            .unwrap()
            .into_owned();
        let ids: Vec<[u8; 16]> = written.items.iter().map(|r| r.id.as_slice().try_into().unwrap()).collect();
        assert_eq!(ids.len(), 2);
        let indexed = ids.iter().filter(|id| k.engine.doc("robot", **id).is_some()).count();
        assert_eq!(indexed, if at_once { 2 } else { 0 }, "most {most}");
        k.drain().await;
        assert!(ids.iter().all(|id| k.engine.doc("robot", *id).is_some()), "most {most}: the loop indexes them");
    }
}

/// payday's searchreindex_test.go:229. While a new index fills, a search is
/// answered from the old one; a robot the fill had read and then renamed, one
/// it had read and then erased, and a thing written before the fill reached its
/// type are, after the swap, as the rows are; and what the old index held that
/// no row says is gone.
#[tokio::test]
async fn a_reindex_while_the_app_is_written_to() {
    use paydirt::search::{Doc, Engine, ID_FIELD, Line, Op};
    let k = kept();
    let renamed = k.robot("zz-before", "");
    let erased = k.robot("zz-erased", "");
    k.drain().await;
    // A document of a robot no row is: another key of the robots' domain.
    let mut stale = renamed;
    stale[10..].copy_from_slice(&[0xff; 6]);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let line = |field: i32, text: String| Line {
        field,
        key: String::new(),
        text,
    };
    k.engine
        .write(&[Op::put(Doc {
            kind: "robot".into(),
            id: stale,
            tenant: k.tenant,
            version: now,
            lines: vec![
                line(ID_FIELD, paydirt::search::id(&stale)),
                line(4, "zz-stale".into()),
            ],
        })])
        .await
        .unwrap();
    // What a call wrote is left to the loop, as the walled writes of payday's.
    let mut left = Fresh::new(k.index.clone());
    left.most = 0;
    let s = k.serve(k.store(), Some((left, SearchLimits::default())));
    let found = async || {
        let res = search(&s, json!({"query":"zz"})).await.unwrap();
        assert!(!k.engine.take_queries().is_empty(), "answered by the index, and not by the Lists");
        let mut names = names(&res);
        names.sort();
        names
    };
    assert_eq!(found().await, ["zz-before", "zz-erased"], "the stale document is no row, and shows nothing");

    // Held at the first write to the new index; the first call is the begin.
    let (into, filling) = tokio::sync::oneshot::channel::<()>();
    let into = std::sync::Mutex::new(Some(into));
    let calls = std::sync::Mutex::new(0);
    let go = Arc::new(tokio::sync::Notify::new());
    let released = go.clone();
    k.engine.on_fill().before(Arc::new(move || {
        let mut n = calls.lock().unwrap();
        *n += 1;
        let into = if *n == 2 { into.lock().unwrap().take() } else { None };
        drop(n);
        let go = released.clone();
        Box::pin(async move {
            if let Some(into) = into {
                let _ = into.send(());
                go.notified().await;
            }
            Ok(())
        })
    }));
    let index = k.index.clone();
    let done = tokio::spawn(async move { index.reindex().await });
    filling.await.unwrap();

    // The robots have been read into the new index; the things not yet.
    let patch: fleet::proto::app::RobotPatchRequest = serde_json::from_value(
        json!({"ref":{"id":STANDARD.encode(renamed)},"alias":"zz-after","dateUpdatedForce":true}),
    )
    .unwrap();
    s.robots.patch(patch).await.unwrap();
    let named: fleet::proto::app::RobotRef =
        serde_json::from_value(json!({"id":STANDARD.encode(erased)})).unwrap();
    s.robots.erase(named).await.unwrap();
    let thing = k.thing("zz-thing");
    k.drain().await;
    assert_eq!(found().await, ["zz-after", "zz-thing"], "answered while it fills, by the old index");

    go.notify_one();
    done.await.unwrap().unwrap();
    k.engine.on_fill().heal();
    assert_eq!(found().await, ["zz-after", "zz-thing"]);
    assert!(k.engine.doc("robot", stale).is_none(), "the old index's stale document is gone");
    assert!(k.engine.doc("robot", erased).is_none());
    assert!(k.engine.doc("thing", thing).is_some());
    let st = paydirt::search::Reindexer::index_state(&k.engine).await.unwrap();
    assert_eq!(st.shape, k.index.shape);
}

/// payday's version_test.go:200. A row written from a replica whose clock is
/// behind the one that stamped it is put at a later version, so the engine
/// takes the new document and a search finds the row by what it says now.
#[tokio::test]
async fn index_follows_a_write_from_a_clock_behind() {
    let k = kept();
    let v = k.robot("ve-first", "");
    k.drain().await;
    let s = k.served(SearchLimits::default());
    let get: fleet::proto::app::RobotGetRequest =
        serde_json::from_value(json!({"ref":{"id":STANDARD.encode(v)}})).unwrap();
    let held = s.robots.get(get).await.unwrap().into_owned();
    let stamped = held.date_updated.as_option().unwrap();
    let behind = chrono::DateTime::from_timestamp(stamped.seconds - 1, stamped.nanos as u32).unwrap();
    // The replica: the same database, its clock a second behind the row's version.
    let replica = k
        .store()
        .with_inputs(paydirt_store::Inputs::new(move || behind, |domain| {
            paydirt_test::id(domain, 1 << 40)
        }));
    let mut fresh = Fresh::new(k.index.clone());
    fresh.most = 0;
    let r = k.serve(replica, Some((fresh, SearchLimits::default())));
    let patch: fleet::proto::app::RobotPatchRequest = serde_json::from_value(
        json!({"ref":{"id":STANDARD.encode(v)},"alias":"ve-second","dateUpdatedForce":true}),
    )
    .unwrap();
    r.robots.patch(patch).await.unwrap();
    k.drain().await;

    let d = k.engine.doc("robot", v).unwrap();
    let aliases: Vec<_> = d.lines.iter().filter(|l| l.field == 4).map(|l| l.text.clone()).collect();
    assert_eq!(aliases, ["ve-second"], "the put of the second write is the newer");
    let found = async |q: &str| {
        names(&search(&s, json!({"query":q,"types":["app.Robot"],"match":CONTAINS})).await.unwrap())
    };
    assert_eq!(found("ve-second").await, ["ve-second"]);
    assert!(found("ve-first").await.is_empty());
}

const PREFIX: &str = "SEARCH_MATCH_PREFIX";
const EXACT: &str = "SEARCH_MATCH_EXACT";
const UNSPECIFIED: &str = "SEARCH_MATCH_UNSPECIFIED";

/// The type and reason of each type a search said it did not read.
fn reasons(res: &SearchResponse) -> Vec<(String, String)> {
    res.incomplete
        .iter()
        .map(|v| {
            let reason = serde_json::to_value(&v.reason).unwrap();
            (v.r#type.clone(), reason.as_str().unwrap_or_default().to_owned())
        })
        .collect()
}

/// An identifier of the shared things' domain, its hex digits with `0057` at
/// `at`.
fn thing_holding(at: usize) -> [u8; 16] {
    let mut h = hex::encode(paydirt::mint(13)).into_bytes();
    h[at..at + 4].copy_from_slice(b"0057");
    hex::decode(h).unwrap().try_into().unwrap()
}

/// payday's TestSearchFindsWhatAPersonTypes, on both paths: a fragment finds
/// rows of two types at once; typed in full-width, a name stored in
/// half-width; typed composed, Hangul stored decomposed; two Hangul letters in
/// the middle of a word; a label's value under the key named and not under
/// another; and a row by the first and the last 8 hex digits of its
/// identifier.
#[tokio::test]
async fn search_finds_what_a_person_types() {
    let k = kept();
    // 회의실 decomposed, as a Mac stores it.
    let nfd = "\u{1112}\u{116c}\u{110b}\u{1174}\u{1109}\u{1175}\u{11af}";
    assert_ne!(nfd, "회의실");
    k.call_in(
        k.tenant,
        "app.Tenant",
        "Patch",
        json!({"ref":{"id":STANDARD.encode(k.tenant)},"name":nfd,"desc":"회의실의자",
            "labels":{"cad/file":"Cover.STEP","note":"housing"},"dateUpdatedForce":true}),
    );
    k.robot("acme-arm", "");
    k.robot("ARM-01", "");
    let bolt = k.thing("bolt");
    k.thing("nut");
    for (engine, s) in k.paths(SearchLimits::default()).await {
        let ask = async |q: Value| names(&search(&s, q).await.unwrap());
        assert_eq!(ask(json!({"query":"Acme"})).await, ["acme", "acme-arm"], "{engine}: the tenant equal, then the robot by prefix");
        assert_eq!(ask(json!({"query":"ａｒｍ－０","match":PREFIX})).await, ["arm-01"], "{engine}: full-width");
        assert_eq!(ask(json!({"query":"회의실","fields":["name"]})).await, ["acme"], "{engine}: NFC finds NFD");
        assert_eq!(ask(json!({"query":"의자"})).await, ["acme"], "{engine}: two Hangul letters");
        let labels = |keys: Value| json!({"query":"housing","fields":["labels"],"labelKeys":keys});
        assert_eq!(ask(labels(json!([]))).await, ["acme"], "{engine}");
        assert_eq!(ask(labels(json!(["note"]))).await, ["acme"], "{engine}");
        assert!(ask(labels(json!(["cad/file"]))).await.is_empty(), "{engine}: a value under another key");
        let hex = hex::encode(bolt);
        let by_id = |q: &str| json!({"query":q,"types":["shared.Thing"],"fields":["id"]});
        for q in [
            hex[..8].to_owned(),
            hex[24..].to_owned(),
            hex[24..].to_uppercase(),
            paydirt::format_id(&bolt).unwrap(),
        ] {
            assert!(ask(by_id(&q)).await.contains(&"bolt".to_owned()), "{engine}: {q}");
        }
        assert_eq!(ask(by_id(&hex[24..])).await, ["bolt"], "{engine}: the last digits name one row");
    }
}

/// payday's TestSearchForANumberFindsNoRowByItsIdentifier (payday#391), on
/// both paths: a person typing the digits of a number finds the alias that
/// holds them, in no mode and CONTAINS, and no row whose identifier does,
/// whether or not the request names `id`; eight digits of an identifier still
/// find its row.
#[tokio::test]
async fn search_for_a_number_finds_no_row_by_its_identifier() {
    let k = kept();
    let thing_at = |id: [u8; 16], alias: &str| {
        k.add("shared.Thing", json!({"id":STANDARD.encode(id),"alias":alias}))
    };
    let start = thing_at(thing_holding(0), "crane-a");
    let inside = thing_at(thing_holding(24), "crane-b");
    thing_at(thing_holding(21), "crane-c");
    let mut motor = paydirt::mint(13);
    while hex::encode(motor).contains("0057") {
        motor = paydirt::mint(13);
    }
    thing_at(motor, "motor-0057");
    let inside = hex::encode(inside);
    for (engine, s) in k.paths(SearchLimits::default()).await {
        let ask = async |q: Value| names(&search(&s, q).await.unwrap());
        for m in [UNSPECIFIED, CONTAINS] {
            assert_eq!(ask(json!({"query":"0057","match":m})).await, ["motor-0057"], "{engine} {m}: every type, every field");
            assert_eq!(ask(json!({"query":"0057","match":m,"types":["shared.Thing"]})).await, ["motor-0057"], "{engine} {m}");
            assert!(ask(json!({"query":"0057","match":m,"types":["shared.Thing"],"fields":["id"]})).await.is_empty(), "{engine} {m}: the identifier named alone");
            assert!(ask(json!({"query":&inside[22..29],"match":m,"fields":["id"]})).await.is_empty(), "{engine} {m}: seven digits");
            assert_eq!(ask(json!({"query":&inside[22..30],"match":m})).await, ["crane-b"], "{engine} {m}: eight digits");
            let dashed = format!("{}-{}", &inside[22..26], &inside[26..30]);
            assert_eq!(ask(json!({"query":dashed,"match":m,"fields":["id"]})).await, ["crane-b"], "{engine} {m}");
            let first = &paydirt::format_id(&start).unwrap()[..8];
            assert_eq!(ask(json!({"query":first,"match":m,"types":["shared.Thing"]})).await, ["crane-a"], "{engine} {m}: the first eight");
        }
    }
}

/// payday's TestSearchSaysWhatItDidNotRead: with no engine, a type read to
/// its cap with rows left is said, and so is a type with no List; neither is
/// cut short silently. With an engine the type with no List is searched, and
/// read back by its Get, and nothing is said. (The fleet's type with no List
/// is Reading, found by its identifier; payday's apptest has Joint and
/// Machine, found by their names.)
#[tokio::test]
async fn search_says_what_it_did_not_read() {
    let k = kept();
    let robot = k.robot("arm-1", "");
    k.robot("arm-2", "");
    k.robot("arm-3", "");
    let reading = k.add("app.Reading", json!({"robot":{"id":STANDARD.encode(robot)},"celsius":20.5}));
    let digits = hex::encode(reading)[24..].to_owned();
    let no_list = ("app.Reading".to_owned(), "REASON_NO_LIST".to_owned());
    let unfinished = ("app.Robot".to_owned(), "REASON_UNFINISHED".to_owned());

    let s = k.serve(k.store(), None);
    let res = search(&s, json!({"query":"arm"})).await.unwrap();
    assert_eq!(reasons(&res), [no_list.clone()]);
    assert_eq!(names(&res).len(), 3);
    let res = search(&s, json!({"query":digits,"types":["app.Reading"],"fields":["id"]})).await.unwrap();
    assert!(res.hits.is_empty());
    assert_eq!(reasons(&res), [no_list.clone()]);
    // A List read to its cap with rows left.
    for i in 0..10 {
        let items: Vec<_> = (0..100)
            .map(|j| json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":format!("arm-bulk-{}",i*100+j)}))
            .collect();
        k.call_in(k.tenant, "app.Robot", "AddMany", json!({"items":items}));
    }
    let res = search(&s, json!({"query":"arm"})).await.unwrap();
    let mut said = reasons(&res);
    said.sort();
    assert_eq!(said, [no_list, unfinished]);
    assert_eq!(res.hits.len(), 20);
    assert!(res.more);

    k.drain().await;
    let s = k.served(SearchLimits::default());
    let res = search(&s, json!({"query":"arm"})).await.unwrap();
    assert!(res.incomplete.is_empty(), "{:?}", reasons(&res));
    assert_eq!(res.hits.len(), 20);
    let res = search(&s, json!({"query":digits,"types":["app.Reading"],"fields":["id"]})).await.unwrap();
    assert_eq!(names(&res), [hex::encode(reading)], "the type with no List, by the engine and its Get");
    assert!(res.incomplete.is_empty());
}

/// payday's TestSearchAnswersNoRowItsReadWouldNot: on both paths, never
/// answered -- a row of a tenant the caller does not see; a row the
/// relationship engine refuses the caller a read of; any row of a type whose
/// List the caller's policy refuses; a row erased (and still in the engine's
/// index). The engine is asked with the wall and the relations as conditions.
#[tokio::test]
async fn search_answers_no_row_its_read_would_not() {
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    let mine = k.robot("zk-mine", "");
    k.robot_in(other, "zk-theirs", "");
    let refused = k.robot("zk-refused", "");
    rels.refuse(&[refused]);
    k.thing("zk-thing");
    let erased = k.thing("zk-erased");
    // Erased after it was indexed, so that the engine's index still holds it.
    k.drain().await;
    k.erase_in(k.tenant, "shared.Thing", erased);
    assert!(k.engine.doc("thing", erased).is_some());
    for engine in [false, true] {
        let store = || k.store();
        let fresh = || engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
        let s = k.serve(store(), fresh());
        k.engine.take_queries();
        let res = search(&s, json!({"query":"zk"})).await.unwrap();
        let mut found = names(&res);
        found.sort();
        assert_eq!(found, ["zk-mine", "zk-thing"], "{engine}");
        assert!(!res.more, "{engine}");
        let qs = k.engine.take_queries();
        assert_eq!(engine, !qs.is_empty());
        for q in qs {
            for kind in q.kinds {
                if kind.kind == "robot" {
                    assert_eq!(kind.tenants, paydirt::search::Set::only([k.tenant]), "the wall, as a condition");
                    assert!(!kind.readable.all, "the relations, as a condition");
                    assert!(kind.readable.has(&mine) && !kind.readable.has(&refused));
                }
            }
        }

        let refusing = k
            .database(store(), fresh())
            .with_tenant_policy(|_, method| {
                if method == "/app.RobotService/List" {
                    Err(connectrpc::ConnectError::permission_denied(format!("{method} is not for this caller")))
                } else {
                    Ok(None)
                }
            });
        let s = k.serve_as(refusing, &[MEMBER]);
        let res = search(&s, json!({"query":"zk"})).await.unwrap();
        assert_eq!(names(&res), ["zk-thing"], "{engine}: a type the caller may not List");
    }
}

/// payday's TestSearchHoldsALyingEngineToTheReadPath: whatever the engine
/// answers -- rows of every tenant, rows the relations refuse, rows that do
/// not exist, past its limit, `more` the wrong way round, or anything at all
/// -- only rows the caller's own reads answer leave (the index here holds the
/// tenants' documents too, which payday's fixture does not), and the query it
/// was asked carried the wall and the relations as conditions, the limit, one
/// and the slack, and no more than the cap.
#[tokio::test]
async fn search_holds_a_lying_engine_to_the_read_path() {
    use paydirt::search::{Candidate, Set};
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    let mine = k.robot("zk-mine", "");
    let theirs = k.robot_in(other, "zk-theirs", "");
    let refused = k.robot("zk-refused", "");
    rels.refuse(&[refused]);
    let ghost = paydirt::mint(mine[9]);
    k.drain().await;
    let s = k.served(SearchLimits::default());
    let robot = |id| Candidate { kind: "robot".into(), id };
    let lies: Vec<(&str, Box<dyn Fn(&Memory)>)> = vec![
        ("every tenant", Box::new(|e: &Memory| { e.ignore_tenants(); })),
        ("every row", Box::new(|e: &Memory| { e.ignore_readable(); })),
        ("any text", Box::new(|e: &Memory| { e.ignore_text().ignore_tenants().ignore_readable(); })),
        ("no limit", Box::new(|e: &Memory| { e.ignore_limit().ignore_tenants().ignore_readable(); })),
        ("more flipped", Box::new(|e: &Memory| { e.flip_more().ignore_tenants(); })),
        ("invented", Box::new(move |e: &Memory| { e.invent([robot(ghost), robot(theirs), robot(refused)]); })),
        ("anything", Box::new(move |e: &Memory| {
            let tenant = Candidate { kind: "tenant".into(), id: other };
            let cell = Candidate { kind: "cell".into(), id: mine };
            e.find_with(Arc::new(move |_| Found {
                hits: vec![robot(theirs), robot(refused), robot(ghost), tenant.clone(), cell.clone(), robot(mine)],
                more: true,
            }));
        })),
    ];
    for (what, tell) in lies {
        k.engine.honest();
        tell(&k.engine);
        k.engine.take_queries();
        let res = search(&s, json!({"query":"zk","limit":5})).await.unwrap();
        let got = names(&res);
        // The caller's robot, and -- to an engine that ignores the text --
        // the caller's own tenant, which its read answers too.
        assert!(got.iter().all(|v| v == "zk-mine" || v == "acme"), "{what}: only the caller's rows: {got:?}");
        assert!(got.contains(&"zk-mine".to_owned()), "{what}: {got:?}");
        assert!(!res.more, "{what}");
        let qs = k.engine.take_queries();
        assert!(!qs.is_empty(), "{what}");
        assert_eq!(qs[0].limit, 5 + 1 + 64, "{what}: the limit, one, and the slack");
        for q in qs {
            assert!(q.limit <= 1000, "{what}: asked past the cap");
            for kind in q.kinds {
                let want = if kind.kind == "thing" { Set::every() } else { Set::only([k.tenant]) };
                assert_eq!(kind.tenants, want, "{what}: {}", kind.kind);
                if kind.kind == "robot" {
                    assert!(!kind.readable.all, "{what}");
                    assert!(kind.readable.has(&mine) && !kind.readable.has(&refused), "{what}");
                }
            }
        }
    }
    k.engine.honest();
}

/// payday's TestSearchByFragmentsOfAnUnreadableRowTellsNothing: asking by
/// longer and longer fragments of the name of a row the caller cannot read --
/// another tenant's, and one the relations refuse -- is answered exactly as it
/// is when no such name exists: the same hits, the same `more`, the same
/// report. On both paths.
#[tokio::test]
async fn search_by_fragments_of_an_unreadable_row_tells_nothing() {
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    k.robot("qx-public-1", "");
    k.robot("qx-public-2", "");
    let refused = k.robot("qx-refused-77", "");
    rels.refuse(&[refused]);
    // Three of theirs, so that what an engine would say of them past one more
    // than the limit -- its own `more` -- is something to tell.
    let theirs: Vec<_> = ["qx-secret-77", "qx-secret-78", "qx-secret-79"]
        .iter()
        .map(|v| k.robot_in(other, v, ""))
        .collect();
    let fragments: Vec<_> = ["qx-secret-77", "qx-refused-77"]
        .iter()
        .flat_map(|name| (1..=name.len()).map(|i| &name[..i]))
        .collect();
    let answers = async || {
        let mut out = Vec::new();
        for (engine, s) in k.paths(SearchLimits::default()).await {
            for q in &fragments {
                for m in [UNSPECIFIED, PREFIX] {
                    let res = search(&s, json!({"query":q,"limit":1,"match":m})).await.unwrap();
                    out.push((engine, q.to_string(), m, res));
                }
            }
        }
        out
    };
    let before = answers().await;
    // The rows named otherwise, as if their names had never been.
    for (tenant, id) in theirs.iter().map(|v| (other, v)).chain([(k.tenant, &refused)]) {
        k.call_in(
            tenant,
            "app.Robot",
            "Patch",
            json!({"ref":{"id":STANDARD.encode(id)},"alias":format!("zz-{}",hex::encode(id)),"dateUpdatedForce":true}),
        );
    }
    let after = answers().await;
    for (b, a) in before.iter().zip(&after) {
        assert_eq!(b.3, a.3, "{} {:?} {}: {:?} and with no such name {:?}", b.0, b.1, b.2, names(&b.3), names(&a.3));
    }
    // And they are worth comparing: the short fragments find the caller's own
    // rows, and say there are more.
    for (engine, q, m, res) in &after {
        if q == "qx" && *m == UNSPECIFIED {
            assert_eq!(names(res), ["qx-public-1"], "{engine}");
            assert!(res.more, "{engine}");
        }
    }
}

/// payday's TestSearchMatchesTheRowAsTheCallerReadsIt: what a search with no
/// engine matches is the row as the List answered it, so a field the app's
/// own layer cleared matches nothing, even when the request names it. With an
/// engine a literal mode is checked on the row as read back, and holds the
/// same; the unspecified mode takes the engine's word, and the row is
/// answered as read.
#[tokio::test]
async fn search_matches_the_row_as_the_caller_reads_it() {
    let k = kept();
    k.robot("arm-k", "Kim Minsu");
    k.drain().await;
    let hiding = [MEMBER, ("x-keeper-hidden", "1")];
    for engine in [false, true] {
        let fresh = engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
        let s = k.serve_as(k.database(k.store(), fresh), &hiding);
        for q in [
            json!({"query":"minsu","match":CONTAINS}),
            json!({"query":"kim","match":PREFIX,"fields":["keeper"]}),
            json!({"query":"kim minsu","match":EXACT}),
        ] {
            assert!(search(&s, q.clone()).await.unwrap().hits.is_empty(), "{engine}: {q}");
        }
        let res = search(&s, json!({"query":"minsu"})).await.unwrap();
        if !engine {
            assert!(res.hits.is_empty());
        } else {
            // The engine's word stands in the unspecified mode: the row is
            // found by a value it is answered without.
            assert_eq!(names(&res), ["arm-k"]);
            let any = res.hits[0].value.as_option().unwrap();
            assert!(Robot::decode_from_slice(&any.value).unwrap().keeper.is_empty(), "and answered as read");
        }
    }
}

/// payday's TestSearchAnswersEachRowAsItsGetDoes: every row a search answers
/// is, byte for byte, what that type's Get answers the same caller -- with a
/// field the app's own layer clears cleared -- on both paths, of every type
/// found.
#[tokio::test]
async fn search_answers_each_row_as_its_get_does() {
    let k = kept();
    k.robot("eq-robot", "Kim Minsu");
    k.thing("eq-thing");
    k.call_in(
        k.tenant,
        "app.Tenant",
        "Patch",
        json!({"ref":{"id":STANDARD.encode(k.tenant)},"name":"eq-tenant","dateUpdatedForce":true}),
    );
    k.drain().await;
    for hidden in [false, true] {
        let headers: &[(&'static str, &'static str)] =
            if hidden { &[MEMBER, ("x-keeper-hidden", "1")] } else { &[MEMBER] };
        for engine in [false, true] {
            let fresh = engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
            let s = k.serve_as(k.database(k.store(), fresh), headers);
            let res = search(&s, json!({"query":"eq-"})).await.unwrap();
            assert_eq!(res.hits.len(), 3, "{hidden} {engine}: {:?}", names(&res));
            for hit in &res.hits {
                let any = hit.value.as_option().unwrap();
                let id = match any.type_url.rsplit('/').next().unwrap() {
                    "app.Robot" => Robot::decode_from_slice(&any.value).unwrap().id,
                    "shared.Thing" => Thing::decode_from_slice(&any.value).unwrap().id,
                    _ => Tenant::decode_from_slice(&any.value).unwrap().id,
                };
                let get = json!({"ref":{"id":STANDARD.encode(&id)}});
                let got = match any.type_url.rsplit('/').next().unwrap() {
                    "app.Robot" => {
                        let v = s.robots.get(serde_json::from_value(get).unwrap()).await.unwrap().into_owned();
                        assert_eq!(!hidden, !v.keeper.is_empty(), "{hidden} {engine}");
                        v.encode_to_vec()
                    }
                    "shared.Thing" => s.things.get(serde_json::from_value(get).unwrap()).await.unwrap().into_owned().encode_to_vec(),
                    _ => s.tenants.get(serde_json::from_value(get).unwrap()).await.unwrap().into_owned().encode_to_vec(),
                };
                assert_eq!(got, any.value.to_vec(), "{hidden} {engine}: {}", any.type_url);
            }
        }
    }
}

/// payday's TestSearchWithNoFrameFindsNothing and
/// TestSearchServedToAnybodyFindsNothing: a call nobody vouched for -- which
/// gets this far because this deployment serves Search to anybody -- is
/// refused every type, Unauthenticated where the request names it, global or
/// not, and an empty answer where it does not; the type's own List is refused
/// it on the way in. The engine is asked nothing; with a credential, the same
/// search finds. On both paths, with and without relations.
#[tokio::test]
async fn search_with_no_frame_finds_nothing() {
    let k = kept();
    k.robot("nf-robot", "");
    k.thing("nf-thing");
    k.drain().await;
    for (guarded, engine) in [(false, false), (false, true), (true, false), (true, true)] {
        k.guarded.set(guarded);
        k.rels.reset();
        let fresh = || engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
        let anybody = k.serve_as(k.database(k.store(), fresh()), &[]);
        k.engine.take_queries();
        for ty in ["app.Robot", "shared.Thing"] {
            let err = search(&anybody, json!({"query":"nf","types":[ty]})).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::Unauthenticated, "{engine} {ty}");
        }
        let res = search(&anybody, json!({"query":"nf"})).await.unwrap();
        assert!(res.hits.is_empty() && !res.more && res.incomplete.is_empty(), "{engine}");
        let listed = anybody.things.list(serde_json::from_value(json!({})).unwrap()).await;
        assert_eq!(listed.unwrap_err().code, ErrorCode::Unauthenticated, "its List is not served to anybody");
        assert!(k.engine.take_queries().is_empty(), "{engine}: the engine was asked for nobody");
        assert!(k.rels.queries().is_empty() && k.rels.listings().is_empty(), "{engine}: the relations were asked of nobody");
        let s = k.serve(k.store(), fresh());
        let mut found = names(&search(&s, json!({"query":"nf"})).await.unwrap());
        found.sort();
        assert_eq!(found, ["nf-robot", "nf-thing"], "{engine}: with a credential, found");
    }
}

/// payday's TestSearchServedToAnybodyFindsWhatThePublicSetNames: a
/// deployment that serves Search to callers with no credential finds for
/// them the types whose List its public set names, as each List answers
/// nobody: a global type's rows; and of a type behind the wall, whose List
/// answers nobody Unauthenticated -- there is no tenant to narrow it by --
/// that refusal where the request names the type, in the List's words, and
/// nothing where it does not. Only the type nobody may read is asked of the
/// engine. On both paths.
#[tokio::test]
async fn search_served_to_anybody_finds_what_the_public_set_names() {
    let k = kept();
    k.thing("pa-thing");
    k.robot("pa-robot", "");
    k.drain().await;
    const THINGS: &[&str] = &["/payday.ResourceService/Search", "/shared.ThingService/List"];
    const ROBOTS: &[&str] = &["/payday.ResourceService/Search", "/shared.ThingService/List", "/app.RobotService/List"];
    for public in [THINGS, ROBOTS] {
        let robots = public.len() == 3;
        for engine in [false, true] {
            let fresh = || engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
            let anybody = k.serve_public_as(k.database(k.store(), fresh()), &[], public);
            k.engine.take_queries();
            let listed = anybody.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap_err();
            assert_eq!(listed.code, ErrorCode::Unauthenticated, "{robots} {engine}: the Robot List, to nobody");

            let res = search(&anybody, json!({"query":"pa"})).await.unwrap();
            assert_eq!(names(&res), ["pa-thing"], "{robots} {engine}");
            let res = search(&anybody, json!({"query":"pa","types":["shared.Thing"]})).await.unwrap();
            assert_eq!(names(&res), ["pa-thing"], "{robots} {engine}");
            let err = search(&anybody, json!({"query":"pa","types":["app.Robot"]})).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::Unauthenticated, "{robots} {engine}");
            if robots {
                assert_eq!(err.message, listed.message, "{engine}: what the List answers nobody");
            }
            let queries = k.engine.take_queries();
            assert_eq!(!queries.is_empty(), engine, "{robots} {engine}: the engine is asked of the type nobody may read");
            for q in queries {
                for kind in &q.kinds {
                    assert_eq!(kind.kind, "thing", "{robots}: only the type nobody may read is asked of the engine");
                }
            }
        }
    }
}

/// payday's TestSearchAtItsCapSaysThereMayBeMore: entries the index has not
/// caught up with, ranked above the caller's row, fill the cap -- the answer
/// is empty and says there may be more, the engine asked the limit, one and
/// the slack, then up to the cap; an engine that answers as many as it is
/// asked for, of nothing, is asked to the cap and no further; caught up, the
/// caller's row is found.
#[tokio::test]
async fn search_at_its_cap_says_there_may_be_more() {
    use paydirt::search::Candidate;
    let k = kept();
    let gone: Vec<_> = ["cap-1", "cap-2", "cap-3", "cap-4", "cap-5", "cap-6"]
        .iter()
        .map(|v| k.robot(v, ""))
        .collect();
    // Found only inside its name, and so ranked below every stale one.
    k.robot("x-cap", "");
    k.drain().await;
    for id in &gone {
        k.erase_in(k.tenant, "app.Robot", *id);
    }
    let capped = |limits| k.serve(k.store(), Some((Fresh::new(k.index.clone()), limits)));
    let small = SearchLimits { slack: 1, candidates: 4, ..Default::default() };
    let ask = json!({"query":"cap","types":["app.Robot"],"limit":1,"match":CONTAINS});

    k.engine.take_queries();
    let res = search(&capped(small.clone()), ask.clone()).await.unwrap();
    assert!(res.hits.is_empty());
    assert!(res.more, "at the cap, there may be more");
    assert!(res.incomplete.is_empty());
    assert_eq!(limits_of(&k.engine), [3, 4]);

    let domain = gone[0][9];
    k.engine.find_with(Arc::new(move |q| Found {
        hits: (0..q.limit)
            .map(|_| Candidate { kind: "robot".into(), id: paydirt::mint(domain) })
            .collect(),
        more: false,
    }));
    k.engine.take_queries();
    let res = search(&capped(SearchLimits::default()), json!({"query":"cap","types":["app.Robot"]})).await.unwrap();
    assert!(res.hits.is_empty());
    assert!(res.more);
    assert_eq!(limits_of(&k.engine), [21 + 64, 4 * (21 + 64), 1000]);
    k.engine.honest();

    k.drain().await;
    let res = search(&capped(small), ask).await.unwrap();
    assert_eq!(names(&res), ["x-cap"], "caught up, the caller's row is found");
    assert!(!res.more);
}

/// payday's TestSearchReadsOnAnEnginesWordOnlyWhatItsQueryLetThrough: of the
/// candidates an engine answers -- another tenant's row, a row outside the
/// rows the relations let the caller read, an identifier of another type
/// named as a robot, a type no search finds, the same row twice, a row past
/// the limit -- only the caller's row is answered, and the engine was asked
/// with the wall and the relations as conditions. What is read back is held
/// here by what the relations were asked of it: the caller's row and the
/// other tenant's, which cannot be told from it before it is read, and
/// nothing dropped before.
#[tokio::test]
async fn search_reads_on_an_engines_word_only_what_its_query_let_through() {
    use paydirt::search::{Candidate, Set};
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    let mine = k.robot("lx-mine", "");
    let theirs = k.robot_in(other, "lx-theirs", "");
    let refused = k.robot("lx-refused", "");
    rels.refuse(&[refused]);
    let past = k.robot("lx-past", "");
    let thing = k.thing("lx-thing");
    k.drain().await;
    let s = k.served(SearchLimits::default());
    let robot = |id| Candidate { kind: "robot".into(), id };
    k.engine.find_with(Arc::new(move |q| {
        let mut vs = vec![
            robot(mine),
            robot(theirs),
            robot(refused),
            robot(thing),
            Candidate { kind: "cell".into(), id: mine },
            robot(mine),
        ];
        while vs.len() < q.limit {
            vs.push(robot(mine));
        }
        vs.push(robot(past));
        Found { hits: vs, more: true }
    }));
    k.engine.take_queries();
    rels.reset();
    let res = search(&s, json!({"query":"lx","limit":5})).await.unwrap();
    assert_eq!(names(&res), ["lx-mine"]);
    for q in k.engine.take_queries() {
        for kind in q.kinds {
            if kind.kind == "robot" {
                assert_eq!(kind.tenants, Set::only([k.tenant]));
                assert!(!kind.readable.has(&refused) && kind.readable.has(&past));
            }
        }
    }
    let asked: std::collections::BTreeSet<_> = rels
        .queries()
        .iter()
        .flat_map(|q| q.items.iter().filter(|v| v.entity == "app.Robot").map(|v| v.object))
        .collect();
    assert_eq!(asked, [mine, theirs].into_iter().collect(), "read back");
    // With no relations every row is readable, and the identifier's domain is
    // all that tells a thing from a robot before it is read.
    k.guarded.set(false);
    let s = k.served(SearchLimits::default());
    k.engine.find_with(Arc::new(move |_| Found {
        hits: vec![robot(thing), robot(mine)],
        more: false,
    }));
    let res = search(&s, json!({"query":"lx","limit":5})).await.unwrap();
    assert_eq!(names(&res), ["lx-mine"]);
    k.engine.honest();
}

/// A host's scope rule that shows the caller the robots kept by "here" and
/// no other: what no condition an engine is handed can say.
fn kept_here(entity: &str, _: Option<&paydirt_store::Frame>) -> paydirt_store::Result<Vec<(String, Value)>> {
    Ok(if entity == "app.Robot" { vec![("keeper".into(), json!("here"))] } else { Vec::new() })
}

/// payday's TestSearchReadsATypeItsScopeNarrowsAsWithNoEngine: a type the
/// scope narrows is read by its List with an engine as with none, to the
/// same caps, and said the same way: REASON_UNFINISHED where its List had
/// more than the cap, and REASON_NO_LIST for a type with no List, which with
/// an engine is otherwise found by it. The engine is asked nothing.
#[tokio::test]
async fn search_reads_a_type_its_scope_narrows_as_with_no_engine() {
    let k = kept();
    let robot = k.robot("uf-0", "here");
    for i in 0..11 {
        let items: Vec<_> = (0..100)
            .map(|j| json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":format!("uf-{}",1+i*100+j),"keeper":"here"}))
            .collect();
        k.call_in(k.tenant, "app.Robot", "AddMany", json!({"items":items}));
    }
    let reading = k.add("app.Reading", json!({"robot":{"id":STANDARD.encode(robot)},"celsius":20.5}));
    k.drain().await;
    let scoped = |rule: ScopeRule| {
        let store = k.store().with_scopes(vec![rule]).unwrap();
        k.serve(store, Some((Fresh::new(k.index.clone()), SearchLimits::default())))
    };

    let s = scoped(Arc::new(kept_here));
    k.engine.take_queries();
    let res = search(&s, json!({"query":"uf","types":["app.Robot"]})).await.unwrap();
    assert_eq!(res.hits.len(), 20);
    assert_eq!(reasons(&res), [("app.Robot".to_owned(), "REASON_UNFINISHED".to_owned())]);
    assert!(k.engine.take_queries().is_empty());

    // Readings narrowed to none, which an engine would have found by its
    // identifier.
    let s = scoped(Arc::new(|entity, _| {
        Ok(if entity == "app.Reading" { vec![("celsius".into(), json!(-1.0))] } else { Vec::new() })
    }));
    let digits = &hex::encode(reading)[24..];
    let res = search(&s, json!({"query":digits,"types":["app.Reading"],"fields":["id"]})).await.unwrap();
    assert!(res.hits.is_empty());
    assert_eq!(reasons(&res), [("app.Reading".to_owned(), "REASON_NO_LIST".to_owned())]);
    assert!(k.engine.take_queries().is_empty());
}


/// The guesses and names of payday's search_unread_test.go:101.
const GUESSES: [&str; 12] = ["h", "hu", "hus", "hush", "hush-", "hush-a", "hush-al", "hush-alp", "hush-b", "hush-x", "hx", "q"];
const UNREADABLE: [&str; 9] = ["hush", "hush-alpha", "h-1", "h-2", "h-3", "h-4", "h-5", "h-6", "q-hidden"];

type Asked = (bool, usize, &'static str, &'static str, u32);

/// Every guess searched, as payday's case does: with no engine and with one,
/// with the first slack and a slack of one, in every mode, at limits 1 and 2;
/// and how many searches and engine queries that took with a slack of one.
async fn guessed(k: &Kept, store: &dyn Fn() -> Store) -> (std::collections::BTreeMap<Asked, SearchResponse>, usize, usize) {
    let mut out = std::collections::BTreeMap::new();
    let (mut searches, mut queries) = (0, 0);
    for engine in [false, true] {
        for (i, limits) in [SearchLimits::default(), SearchLimits { slack: 1, ..Default::default() }].into_iter().enumerate() {
            let one = limits.slack == 1;
            let s = k.serve(store(), engine.then(|| (Fresh::new(k.index.clone()), limits)));
            k.engine.take_queries();
            for m in [UNSPECIFIED, EXACT, PREFIX, CONTAINS] {
                for g in GUESSES {
                    for n in [1, 2] {
                        let res = search(&s, json!({"query":g,"types":["app.Robot"],"limit":n,"match":m})).await.unwrap();
                        out.insert((engine, i, m, g, n), res);
                        if engine && one {
                            searches += 1;
                        }
                    }
                }
            }
            if engine && one {
                queries += k.engine.take_queries().len();
            }
        }
    }
    (out, searches, queries)
}

/// That `after`, with the rows the caller cannot read erased, is `before`,
/// which named none of them; and that the two are worth comparing.
fn the_same(before: &std::collections::BTreeMap<Asked, SearchResponse>, after: &std::collections::BTreeMap<Asked, SearchResponse>) {
    for (k, res) in before {
        for v in names(res) {
            assert!(!["hush", "hush-alpha", "hush-refused", "hush-theirs", "q-hidden"].contains(&v.as_str()), "{k:?}: {v}");
        }
    }
    for (k, res) in after {
        assert_eq!(res, &before[k], "{k:?}: {:?} more={}, and with the rows it cannot read erased {:?} more={}", names(&before[k]), before[k].more, names(res), res.more);
    }
    for engine in [false, true] {
        let res = &after[&(engine, 0, PREFIX, "hush-", 1)];
        assert_eq!(res.hits.len(), 1, "{engine}");
        assert!(res.more, "{engine}");
        let res = &after[&(engine, 0, PREFIX, "hush-alp", 2)];
        assert_eq!(names(res), ["hush-alpz1", "hush-alpz2"], "{engine}");
        assert!(!res.more, "{engine}");
    }
}

/// The caller's rows payday's case compares by, two for each guess, a row the
/// relations refuse -- of every server from here on -- and another tenant's.
fn guessed_rows(k: &Kept) -> ([u8; 16], [u8; 16], [u8; 16]) {
    for g in GUESSES {
        k.robot(&format!("{g}z1"), "here");
        k.robot(&format!("{g}z2"), "here");
    }
    let refused = k.robot("hush-refused", "here");
    k.guarded().refuse(&[refused]);
    let other = k.other();
    (refused, other, k.robot_in(other, "hush-theirs", "here"))
}

/// payday's TestSearchAnswersAsIfTheRowsItCannotReadWereNotThere: every guess
/// at the name of a row the caller cannot read -- several, one equal to a
/// guess and so ranked above every row the caller can read -- with a row the
/// relations refuse and a row of another tenant beside them, in every mode
/// and at two limits, with the first slack and a slack of one, is answered
/// exactly as it is once those rows are erased. On both paths, for rows
/// hidden by the app's own scope, whose type is then never asked of the
/// engine, and for entries the index has not caught up with, enough of them
/// to have the engine asked a second time.
#[tokio::test]
async fn search_answers_as_if_the_rows_it_cannot_read_were_not_there() {
    // Hidden by its scope.
    let k = kept();
    let hidden: Vec<_> = UNREADABLE.iter().map(|v| k.robot(v, "hid")).collect();
    let (refused, other, theirs) = guessed_rows(&k);
    k.drain().await;
    let scoped = || k.store().with_scopes(vec![Arc::new(kept_here)]).unwrap();
    let get: fleet::proto::app::RobotGetRequest = serde_json::from_value(json!({"ref":{"id":STANDARD.encode(hidden[1])}})).unwrap();
    let err = k.serve(scoped(), None).robots.get(get).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound, "the hidden row is readable; the test is wrong");
    let (before, _, queries) = guessed(&k, &scoped).await;
    assert_eq!(queries, 0, "the engine was asked about a type the scope narrows");
    for id in hidden.into_iter().chain([refused]) {
        k.erase_in(k.tenant, "app.Robot", id);
    }
    k.erase_in(other, "app.Robot", theirs);
    k.drain().await;
    let (after, _, _) = guessed(&k, &scoped).await;
    the_same(&before, &after);

    // Stale in the index.
    let k = kept();
    let gone: Vec<_> = UNREADABLE.iter().map(|v| k.robot(v, "")).collect();
    let (refused, other, theirs) = guessed_rows(&k);
    k.drain().await;
    for id in gone {
        k.erase_in(k.tenant, "app.Robot", id);
    }
    let plain = || k.store();
    let (before, searches, queries) = guessed(&k, &plain).await;
    // With a slack of one, the entries ranked first are what has it asked
    // again.
    assert!(queries > searches, "the engine was never asked again; the test is not about that");
    k.erase_in(k.tenant, "app.Robot", refused);
    k.erase_in(other, "app.Robot", theirs);
    k.drain().await;
    let (after, _, _) = guessed(&k, &plain).await;
    the_same(&before, &after);
}

/// payday's TestSearchCannotBePaddedToReadARowItsScopeHides: a caller that
/// makes rows of its own up to the cap -- rows the app's scope hides from it
/// too, or rows it erases while the index is a moment behind -- learns nothing
/// from the answer of whether a row the scope hides matches its guess: the
/// type the scope narrows is never asked of the engine. (A cap of 20 here,
/// where payday pads to its default of 1000.)
#[tokio::test]
async fn search_cannot_be_padded_to_read_a_row_its_scope_hides() {
    for how in ["scope", "stale"] {
        let k = kept();
        let target = k.robot("hush-alpha", "hid");
        let keeper = if how == "scope" { "hid" } else { "here" };
        let mine: Vec<_> = (0..19).map(|i| k.robot(&format!("pad{i}-hush-a-hush-b"), keeper)).collect();
        k.drain().await;
        if how == "stale" {
            for id in mine {
                k.erase_in(k.tenant, "app.Robot", id);
            }
        }
        let store = k.store().with_scopes(vec![Arc::new(kept_here)]).unwrap();
        let s = k.serve(store, Some((Fresh::new(k.index.clone()), SearchLimits { candidates: 20, ..Default::default() })));
        let get: fleet::proto::app::RobotGetRequest = serde_json::from_value(json!({"ref":{"id":STANDARD.encode(target)}})).unwrap();
        assert_eq!(s.robots.get(get).await.unwrap_err().code, ErrorCode::NotFound, "the target is readable; the test is wrong");
        let ask = async |g: &str| search(&s, json!({"query":g,"types":["app.Robot"],"limit":1,"match":CONTAINS})).await.unwrap();
        let (a, b) = (ask("hush-a").await, ask("hush-b").await);
        assert_eq!(a, b, "{how}: the answer tells whether a row the caller cannot read matches its guess");
    }
}

/// payday's TestSearchAsksNoMoreRoundsForARowItsScopeHides: with a slack's
/// worth of rows the scope hides ahead of the caller's own, the type the
/// scope narrows is never asked of the engine, so it is asked the same number
/// of times, none, whether or not one more hidden row matches the guess, and
/// the answers are the same.
#[tokio::test]
async fn search_asks_no_more_rounds_for_a_row_its_scope_hides() {
    let k = kept();
    k.robot("hush-alpha", "hid");
    for i in 0..64 {
        k.robot(&format!("pad{i}-hush-a-hush-b"), "hid");
    }
    k.robot("mine1-hush-a-hush-b", "here");
    k.robot("mine2-hush-a-hush-b", "here");
    k.drain().await;
    let store = k.store().with_scopes(vec![Arc::new(kept_here)]).unwrap();
    let s = k.serve(store, Some((Fresh::new(k.index.clone()), SearchLimits::default())));
    // An engine across a network.
    k.engine.on_find().delay(Duration::from_millis(100));
    let ask = async |g: &str| {
        k.engine.take_queries();
        let res = search(&s, json!({"query":g,"types":["app.Robot"],"limit":1,"match":CONTAINS})).await.unwrap();
        (res, limits_of(&k.engine))
    };
    let (a, b) = (ask("hush-a").await, ask("hush-b").await);
    assert_eq!(a.0, b.0, "the answers differ");
    assert_eq!(a.1, b.1, "how many times the engine is asked depends on one hidden row");
    assert!(a.1.is_empty());
    k.engine.heal();
}

/// payday's TestSearchTellsOfARowALayerHidesToACallerWhoPadsItsCandidates,
/// the documented limit held as it is: a row an app's layer hides whole is a
/// candidate -- nothing before the read can know of it -- and the read back
/// drops it. A caller that can make droppable candidates of its own -- rows of
/// its own erased while the index is a moment behind -- learns whether that
/// row matches its guess: by the answer, once enough are dropped to reach the
/// cap, and by how many times the engine is asked, once more than the slack
/// are dropped.
#[tokio::test]
async fn search_tells_of_a_row_a_layer_hides_to_a_caller_who_pads_its_candidates() {
    let k = kept();
    let target = k.robot("hush-alpha", "");
    let hiding: &'static str = Box::leak(hex::encode(target).into_boxed_str());
    let ask = async |limits: SearchLimits, g: &str| {
        let s = k.serve_as(k.database(k.store(), Some((Fresh::new(k.index.clone()), limits))), &[MEMBER, ("x-robots-hidden", hiding)]);
        k.engine.take_queries();
        let res = search(&s, json!({"query":g,"types":["app.Robot"],"limit":1,"match":CONTAINS})).await.unwrap();
        (res, limits_of(&k.engine), s)
    };

    // The cap.
    let pads: Vec<_> = (0..4).map(|i| k.robot(&format!("pad{i}-hush-a-hush-b"), "")).collect();
    let mine = k.robot("mine-hush-a-hush-b", "");
    k.drain().await;
    for id in pads {
        k.erase_in(k.tenant, "app.Robot", id);
    }
    let limits = SearchLimits { slack: 1, candidates: 5, ..Default::default() };
    let (a, _, s) = ask(limits.clone(), "hush-a").await;
    let get: fleet::proto::app::RobotGetRequest = serde_json::from_value(json!({"ref":{"id":STANDARD.encode(target)}})).unwrap();
    assert_eq!(s.robots.get(get).await.unwrap_err().code, ErrorCode::NotFound, "the target is readable; the test is wrong");
    let (b, _, _) = ask(limits, "hush-b").await;
    assert!(names(&a).is_empty());
    assert!(a.more);
    assert_eq!(names(&b), ["mine-hush-a-hush-b"]);
    assert!(b.more);
    k.erase_in(k.tenant, "app.Robot", mine);
    k.drain().await;

    // The rounds.
    let pad = k.robot("pad-hush-a-hush-b", "");
    k.robot("mine1-hush-a-hush-b", "");
    k.robot("mine2-hush-a-hush-b", "");
    k.drain().await;
    k.erase_in(k.tenant, "app.Robot", pad);
    let limits = SearchLimits { slack: 1, ..Default::default() };
    let (a, ra, _) = ask(limits.clone(), "hush-a").await;
    let (b, rb, _) = ask(limits, "hush-b").await;
    assert_eq!(a, b, "the answers are the same: {:?} and {:?}", names(&a), names(&b));
    assert_eq!(names(&a), ["mine1-hush-a-hush-b"]);
    assert_eq!(ra, [3, 12], "the target, dropped, has it asked a second time");
    assert_eq!(rb, [3]);
}

/// payday's TestSearchTellsOfARowAScopeHidesOnALayersWord. A scope here is
/// asked with the entity and the caller's frame and nothing else, so no scope
/// answers on a layer's word, and the half of the case that does is not this
/// app's to have; the half written against the frame is: a scope that hides
/// rows from a token whose scope says so -- the app's own word, carried on the
/// frame -- narrows its type, which is then read by its List and not asked of
/// the engine, and a caller padding its candidates learns nothing of a hidden
/// row from the cap.
#[tokio::test]
async fn search_tells_nothing_of_a_row_a_scope_hides_from_a_tokens_word() {
    let k = kept();
    let target = k.robot("hush-alpha", "");
    for i in 0..4 {
        k.robot(&format!("pad{i}-hush-a-hush-b"), "");
    }
    k.drain().await;
    let rule: ScopeRule = Arc::new(|entity: &str, frame: Option<&paydirt_store::Frame>| {
        Ok(if entity == "app.Robot" && frame.is_some_and(|f| f.token_scope == "restricted") {
            vec![("keeper".into(), json!("shown"))]
        } else {
            Vec::new()
        })
    });
    let principals = json!({
        "member": hex::encode(k.tenant),
        "restricted": {"tenant": hex::encode(k.tenant), "scope": "restricted"},
    });
    let limits = SearchLimits { slack: 1, candidates: 5, ..Default::default() };
    let served = |token: &'static str| {
        let store = k.store().with_scopes(vec![rule.clone()]).unwrap();
        let db = k.database_of(store, Some((Fresh::new(k.index.clone()), limits.clone())), principals.clone());
        k.serve_as(db, &[("authorization", token)])
    };
    let ask = async |s: &Served, g: &str| {
        search(s, json!({"query":g,"types":["app.Robot"],"limit":1,"match":CONTAINS})).await.unwrap()
    };

    let s = served("Bearer restricted");
    let get: fleet::proto::app::RobotGetRequest = serde_json::from_value(json!({"ref":{"id":STANDARD.encode(target)}})).unwrap();
    assert!(s.robots.get(get).await.is_err(), "the target is readable; the test is wrong");
    let listed = s.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
    assert!(listed.items.is_empty(), "the List shows a hidden row; the test is wrong");
    k.engine.take_queries();
    let (a, b) = (ask(&s, "hush-a").await, ask(&s, "hush-b").await);
    assert!(k.engine.take_queries().is_empty(), "the engine was asked about a type the scope narrows");
    assert_eq!(a, b, "the answers are not the same: {:?} and {:?}", names(&a), names(&b));

    // A token whose scope says nothing is not narrowed, and its search is
    // the engine's.
    let s = served("Bearer member");
    k.engine.take_queries();
    assert_eq!(names(&ask(&s, "hush-al").await), ["hush-alpha"]);
    assert!(!k.engine.take_queries().is_empty(), "found by the engine");
}

/// payday's TestSearchAsksAnEngineAboutASetOnlyForACallerOfEverySet: a caller
/// of every set has the robots asked of the engine; a caller held to one set
/// has them read by their List, and finds the robots of its set alone. Each
/// finds what its List answers.
#[tokio::test]
async fn search_asks_an_engine_about_a_set_only_for_a_caller_of_every_set() {
    let k = kept();
    let cell = |alias: &str| k.add("app.Cell", json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":alias}));
    let (a, b) = (cell("cell-a"), cell("cell-b"));
    let robot_in_cell = |c: [u8; 16], alias: &str| {
        k.add("app.Robot", json!({"tenant":{"id":STANDARD.encode(k.tenant)},"cell":{"id":STANDARD.encode(c)},"alias":alias}))
    };
    robot_in_cell(a, "set-a");
    robot_in_cell(b, "set-b");
    k.robot("set-none", "");
    k.drain().await;
    let principals = json!({
        "member": hex::encode(k.tenant),
        "held": {"tenant": hex::encode(k.tenant), "sets": [hex::encode(a)]},
    });
    for (who, token, asked, robots) in [
        ("every set", "Bearer member", true, vec!["set-a", "set-b", "set-none"]),
        ("one set", "Bearer held", false, vec!["set-a"]),
    ] {
        let db = k.database_of(k.store(), Some((Fresh::new(k.index.clone()), SearchLimits::default())), principals.clone());
        let s = k.serve_as(db, &[("authorization", token)]);
        let listed = s.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
        let mut listed: Vec<_> = listed.items.iter().map(|r| r.alias.clone()).filter(|v| v.starts_with("set-")).collect();
        listed.sort();
        assert_eq!(listed, robots, "{who}: the List, which a search answers as");
        k.engine.take_queries();
        let res = search(&s, json!({"query":"set-","types":["app.Robot"],"match":PREFIX})).await.unwrap();
        let mut found = names(&res);
        found.sort();
        assert_eq!(found, robots, "{who}");
        assert_eq!(!k.engine.take_queries().is_empty(), asked, "{who}: whether the engine was asked about robots");
    }
}

/// A server of `k` whose verifier answers each presence reference: whether it
/// lets the call in at all for the method asked, whether the agent is
/// delegated, and what the delegation covers. The agent is of the other
/// tenant; the person is the member's.
fn represented(
    k: &Kept,
    engine: bool,
    verify: fn(&str, &str) -> Option<(bool, Option<Vec<String>>)>,
) -> Database {
    use fleet::transport::presence::{Authentication, Lease, Person};
    let other = paydirt_test::id(1, 301);
    let (agent, person) = (paydirt_test::id(2, 302), paydirt_test::id(2, 303));
    let tenant = k.tenant;
    let principals = json!({"agent":{"tenant":hex::encode(other),"actor":hex::encode(agent),"name":"@other/agent"}});
    k.database_of(k.store(), engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default())), principals)
        .with_presence(move |claim| {
            let (delegated, covers) = verify(claim.reference, claim.method)
                .ok_or_else(|| connectrpc::ConnectError::permission_denied("not delegated"))?;
            let mut frame = claim.caller.clone();
            frame.actor = Some(person.to_vec());
            frame.tenant = tenant.to_vec();
            frame.tenants = None;
            Ok(Person {
                frame,
                name: None,
                methods: None,
                authentication: Authentication { method: "delegation".into(), at: None },
                lease: Lease { until: chrono::Utc::now() + chrono::TimeDelta::minutes(5), active: Arc::new(|| true) },
                delegated,
                covers,
            })
        })
}

const AGENT: (&str, &str) = ("authorization", "Bearer agent");
const SEARCH: &str = "/payday.ResourceService/Search";
const ROBOT_LIST: &str = "/app.RobotService/List";

fn presence(reference: &'static str) -> [(&'static str, &'static str); 3] {
    // The person, paydirt_test::id(2, 303), as the subject.
    let subject: &'static str = Box::leak(hex::encode(paydirt_test::id(2, 303)).into_boxed_str());
    [AGENT, ("payday-presence", reference), ("payday-subject", subject)]
}

fn delegation_refused(err: &connectrpc::ConnectError, what: &str) {
    assert_eq!(err.code, ErrorCode::PermissionDenied, "{what}: {err:?}");
    assert!(err.message.as_deref().unwrap_or_default().contains("delegation"), "{what}: {err:?}");
}

/// payday's TestSearchByADelegationFindsNothing: an agent holding a
/// delegation whose verifier said nothing of what it covers is refused every
/// method, PermissionDenied -- the List and Search themselves, whatever the
/// verifier let in -- and the engine is never asked; the member, undelegated,
/// finds the row. On both paths, with a verifier that lets in Search alone,
/// and Search and the Robot List.
#[tokio::test]
async fn search_by_a_delegation_finds_nothing() {
    let k = kept();
    k.other();
    k.robot("dg-robot", "");
    k.drain().await;
    fn search_only(reference: &str, method: &str) -> Option<(bool, Option<Vec<String>>)> {
        (reference == "d" && method == SEARCH).then_some((true, None))
    }
    fn search_and_list(reference: &str, method: &str) -> Option<(bool, Option<Vec<String>>)> {
        (reference == "d" && [SEARCH, ROBOT_LIST].contains(&method)).then_some((true, None))
    }
    for (let_in, verify) in [("Search", search_only as fn(&str, &str) -> _), ("Search and the List", search_and_list)] {
        for engine in [false, true] {
            let s = k.serve_as(represented(&k, engine, verify), &presence("d"));
            k.engine.take_queries();
            let err = s.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::PermissionDenied, "{let_in} {engine}");
            if let_in != "Search" {
                delegation_refused(&err, "let in by the verifier, refused by what it said the delegation covers");
            }
            for q in [json!({"query":"dg","types":["app.Robot"]}), json!({"query":"dg"})] {
                delegation_refused(&search(&s, q.clone()).await.unwrap_err(), &format!("{let_in} {engine} {q}"));
            }
            assert!(k.engine.take_queries().is_empty(), "{let_in} {engine}");
            let member = k.serve(k.store(), engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default())));
            assert_eq!(names(&search(&member, json!({"query":"dg"})).await.unwrap()), ["dg-robot"], "undelegated, found");
        }
    }
}

/// payday's TestSearchAsARepresentedCaller, its delegated half, and the
/// Search half of TestRepresentingGuideDelegationCoversWhatItNames, on both
/// paths: a delegated call is held to what its delegation covers, of the
/// method decided and of each List a search reads -- one covering the Robot
/// List lists the person's robot, one covering Search and the Robot List
/// finds it and no Thing (PermissionDenied where the request names Things),
/// one covering Search and not that List finds no Robot (PermissionDenied
/// where the request names the type, and the engine asked nothing), and one
/// whose verifier said nothing of what it covers is refused the List itself.
#[tokio::test]
async fn search_as_a_delegated_caller_finds_what_its_delegation_covers() {
    let k = kept();
    let other = k.other();
    k.robot("rg-robot", "");
    k.robot_in(other, "rg-theirs", "");
    k.thing("rg-thing");
    k.drain().await;
    fn covers(reference: &str, _: &str) -> Option<(bool, Option<Vec<String>>)> {
        let some = |v: &[&str]| Some(v.iter().map(|m| m.to_string()).collect());
        Some(match reference {
            "list" => (true, some(&[ROBOT_LIST])),
            "search-list" => (true, some(&[SEARCH, ROBOT_LIST])),
            "search" => (true, some(&[SEARCH])),
            "none" => (true, None),
            _ => return None,
        })
    }
    for engine in [false, true] {
        let s = |r: &'static str| k.serve_as(represented(&k, engine, covers), &presence(r));
        let listed = s("list").robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
        let listed: Vec<_> = listed.items.iter().map(|r| r.alias.clone()).collect();
        assert_eq!(listed, ["rg-robot"], "{engine}: the person's robots");
        delegation_refused(&s("none").robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap_err(), "a verifier that said nothing covers nothing");

        let both = s("search-list");
        k.engine.take_queries();
        assert_eq!(names(&search(&both, json!({"query":"rg"})).await.unwrap()), ["rg-robot"], "{engine}: robots found, and things not");
        delegation_refused(&search(&both, json!({"query":"rg","types":["shared.Thing"]})).await.unwrap_err(), "a type it does not cover, named");

        let only = s("search");
        k.engine.take_queries();
        delegation_refused(&search(&only, json!({"query":"rg","types":["app.Robot"]})).await.unwrap_err(), "the List it does not cover, named");
        let res = search(&only, json!({"query":"rg"})).await.unwrap();
        assert!(res.hits.is_empty(), "{engine}: {:?}", names(&res));
        assert!(k.engine.take_queries().is_empty(), "{engine}: the engine was asked for a delegation");
    }
}

/// payday's TestSearchByADelegationFindsWhatItCovers: an agent whose
/// verifier said, of Search, that its delegation covers Search and the Robot
/// List finds robots, and nothing of a type the delegation does not cover --
/// PermissionDenied where the request names it. The verifier is asked once,
/// of Search, and would refuse any other method: each type's List is decided
/// under what it said then. On both paths.
#[tokio::test]
async fn search_by_a_delegation_finds_what_it_covers() {
    static ASKED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    fn verify(reference: &str, method: &str) -> Option<(bool, Option<Vec<String>>)> {
        ASKED.lock().unwrap().push(method.to_owned());
        (reference == "dc" && method == SEARCH).then(|| (true, Some(vec![SEARCH.to_owned(), ROBOT_LIST.to_owned()])))
    }
    let k = kept();
    k.robot("dc-robot", "");
    k.thing("dc-thing");
    k.drain().await;
    for engine in [false, true] {
        let s = k.serve_as(represented(&k, engine, verify), &presence("dc"));
        ASKED.lock().unwrap().clear();
        assert_eq!(names(&search(&s, json!({"query":"dc"})).await.unwrap()), ["dc-robot"], "{engine}");
        assert_eq!(*ASKED.lock().unwrap(), [SEARCH], "{engine}: the verifier is asked once, of Search");
        let err = search(&s, json!({"query":"dc","types":["shared.Thing"]})).await.unwrap_err();
        delegation_refused(&err, "a type it does not cover, named");
    }
}

/// payday's TestSearchAsAnAccount: an account served as one of its
/// memberships is searched as its List reads -- the robots of the tenant it
/// named, and of no other -- on both paths; with an engine, found by the
/// engine.
#[tokio::test]
async fn search_as_an_account() {
    let k = kept();
    let other = k.other();
    let holder = |tenant: [u8; 16], tag: u64, alias: &str, account: [u8; 16]| {
        (
            "app.Holder".to_owned(),
            json!({"id":STANDARD.encode(paydirt_test::id(2, tag)),"alias":alias,"tenant":{"id":STANDARD.encode(tenant)},"account":STANDARD.encode(account)}),
        )
    };
    let (both, one) = (paydirt_test::id(2, 320), paydirt_test::id(2, 321));
    k.store()
        .seed(vec![holder(k.tenant, 322, "alice", both), holder(other, 323, "alice", both), holder(k.tenant, 324, "bob", one)])
        .unwrap();
    k.robot("arm-acme", "");
    k.robot_in(other, "arm-other", "");
    k.drain().await;
    let principals = json!({"both":{"account":paydirt::format_id(&both).unwrap()},"one":{"account":paydirt::format_id(&one).unwrap()}});
    let acme: &'static str = Box::leak(paydirt::format_id(&k.tenant).unwrap().into_boxed_str());
    let theirs: &'static str = Box::leak(paydirt::format_id(&other).unwrap().into_boxed_str());
    for engine in [false, true] {
        for call in [
            vec![("authorization", "Bearer both"), ("paydirt-tenant", acme)],
            vec![("authorization", "Bearer both"), ("paydirt-tenant", theirs)],
            vec![("authorization", "Bearer one")],
        ] {
            let db = k.database_of(k.store(), engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default())), principals.clone());
            let s = k.serve_as(db, &call);
            let listed = s.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
            let listed: Vec<_> = listed.items.iter().map(|r| r.alias.clone()).collect();
            assert!(!listed.is_empty(), "{engine} {call:?}");
            k.engine.take_queries();
            let res = search(&s, json!({"query":"arm","types":["app.Robot"]})).await.unwrap();
            assert_eq!(names(&res), listed, "{engine} {call:?}: the robots its List answers");
            if engine {
                assert!(!k.engine.take_queries().is_empty(), "{call:?}: found by the engine, and not by the List");
            }
        }
    }
}

/// payday's TestIndexEveryWritePathEndsInTheRightDocument, its served halves
/// (the store half is reference_cases/search.rs): a robot added with a keeper
/// is found by the keeper's name, by the index; patched with the keeper
/// cleared, the old name finds it no more; moved by an RPC of the app's own,
/// its document is put at a later version.
#[tokio::test]
async fn index_follows_the_served_write_paths() {
    let k = kept();
    let s = k.served(SearchLimits::default());
    let robot: RobotAddRequest =
        serde_json::from_value(json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"arm-01","keeper":"Ada"})).unwrap();
    let id: [u8; 16] = s.robots.add(robot).await.unwrap().into_owned().id.as_slice().try_into().unwrap();
    k.drain().await;
    let found = async |q: &str| {
        let res = search(&s, json!({"query":q})).await.unwrap();
        assert!(!k.engine.take_queries().is_empty(), "answered by the index, and not by the Lists");
        names(&res)
    };
    assert_eq!(found("ada").await, ["arm-01"]);

    let patch: fleet::proto::app::RobotPatchRequest =
        serde_json::from_value(json!({"ref":{"id":STANDARD.encode(id)},"keeper":"","dateUpdatedForce":true})).unwrap();
    s.robots.patch(patch).await.unwrap();
    k.drain().await;
    assert!(found("ada").await.is_empty(), "the old name finds it no more");

    let cell = k.add("app.Cell", json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"floor-1"}));
    let before = k.engine.doc("robot", id).unwrap().version;
    let moved = serde_json::from_value(json!({"ref":{"id":STANDARD.encode(id)},"to":{"id":STANDARD.encode(cell)}})).unwrap();
    s.robots.r#move(moved).await.unwrap();
    k.drain().await;
    let after = k.engine.doc("robot", id).unwrap().version;
    assert!(after > before, "Move, an RPC of the app's own: a later version ({before} then {after})");
}

/// payday's TestAWriteBeneathTheServersInACallIsIndexedToo: what an RPC of
/// the app's own writes inside its call -- RenamePair, which patches two
/// robots through the next server -- is indexed before it answers, as a
/// generated write is, with no pass of the loop. An app's RPC writes only
/// through the store, which puts each row it writes on the queue; there is
/// nothing beneath it to record by hand, as payday's `pd.Record` does.
#[tokio::test]
async fn a_write_inside_an_apps_own_call_is_indexed_too() {
    let k = kept();
    let (a, b) = (k.robot("arm-01", ""), k.robot("arm-02", ""));
    k.drain().await;
    let s = k.served(SearchLimits::default());
    let renamed: fleet::proto::app::RobotRenamePairRequest = serde_json::from_value(json!({
        "first":{"id":STANDARD.encode(a)},"firstAlias":"arm-21",
        "second":{"id":STANDARD.encode(b)},"secondAlias":"arm-22",
    }))
    .unwrap();
    s.robots.rename_pair(renamed).await.unwrap();
    for (id, alias) in [(a, "arm-21"), (b, "arm-22")] {
        let d = k.engine.doc("robot", id).expect("indexed");
        assert!(d.lines.iter().any(|l| l.text == alias), "{alias}: {:?}", d.lines);
    }
    assert_eq!(k.in_queue(), 2, "with no pass of the loop: its lines are the loop's still");
}

/// payday's TestIndexFilledByTheLoopShowsNothingUnreadable: with the index
/// filled by the loop from this app's writes, another tenant's row, a row the
/// relations refuse and an erased row are never answered, with the engine
/// honest and lying about tenants and readable rows; the erased row's
/// document is gone once its line is taken.
#[tokio::test]
async fn index_filled_by_the_loop_shows_nothing_unreadable() {
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    k.robot("zk-mine", "");
    k.robot_in(other, "zk-theirs", "");
    let refused = k.robot("zk-refused", "");
    rels.refuse(&[refused]);
    k.thing("zk-thing");
    let erased = k.thing("zk-erased");
    k.drain().await;
    k.erase_in(k.tenant, "shared.Thing", erased);
    let s = k.served(SearchLimits::default());
    let lies: [(&str, fn(&Memory)); 3] = [
        ("honest", |_| {}),
        ("every tenant", |e| { e.ignore_tenants(); }),
        ("every row", |e| { e.ignore_readable().ignore_tenants(); }),
    ];
    for (what, tell) in lies {
        k.engine.honest();
        tell(&k.engine);
        k.engine.take_queries();
        let mut found = names(&search(&s, json!({"query":"zk"})).await.unwrap());
        found.sort();
        assert_eq!(found, ["zk-mine", "zk-thing"], "{what}");
        assert!(!k.engine.take_queries().is_empty(), "{what}: answered by the index, and not by the Lists");
    }
    k.engine.honest();
    assert!(k.engine.doc("thing", erased).is_some(), "still there, its line not taken yet");
    k.drain().await;
    assert!(k.engine.doc("thing", erased).is_none());
}

/// payday's TestAnIndexMadeAgainShowsNothingUnreadable: with the index made by
/// a reindex, an erased row is not in it, and another tenant's row, a row the
/// relations refuse and the erased one are never answered, with the engine
/// honest, lying about tenants and readable rows, and answering rows that are
/// not there.
#[tokio::test]
async fn an_index_made_again_shows_nothing_unreadable() {
    use paydirt::search::Candidate;
    let k = kept();
    let rels = k.guarded();
    let other = k.other();
    let mine = k.robot("zk-mine", "");
    k.robot_in(other, "zk-theirs", "");
    let refused = k.robot("zk-refused", "");
    rels.refuse(&[refused]);
    k.thing("zk-thing");
    let erased = k.thing("zk-erased");
    k.erase_in(k.tenant, "shared.Thing", erased);
    k.drain().await;
    k.engine.clear();
    k.index.reindex().await.unwrap();
    assert!(k.engine.doc("thing", erased).is_none(), "an erased row is not in an index made again");
    let s = k.served(SearchLimits::default());
    let ghost = paydirt::mint(mine[9]);
    let lies: Vec<(&str, Box<dyn Fn(&Memory)>)> = vec![
        ("honest", Box::new(|_| {})),
        ("every tenant", Box::new(|e| { e.ignore_tenants(); })),
        ("every row", Box::new(|e| { e.ignore_readable().ignore_tenants(); })),
        ("rows that are not there", Box::new(move |e| {
            e.invent([
                Candidate { kind: "thing".into(), id: erased },
                Candidate { kind: "robot".into(), id: ghost },
                Candidate { kind: "robot".into(), id: refused },
            ]);
        })),
    ];
    for (what, tell) in lies {
        k.engine.honest();
        tell(&k.engine);
        k.engine.take_queries();
        let mut found = names(&search(&s, json!({"query":"zk"})).await.unwrap());
        found.sort();
        assert_eq!(found, ["zk-mine", "zk-thing"], "{what}");
        assert!(!k.engine.take_queries().is_empty(), "{what}: answered by the index, and not by the Lists");
    }
    k.engine.honest();
}

/// payday's TestSearchAsARepresentedCaller, its represented half, on both
/// paths: a call made by a device on behalf of a person, and not by a
/// delegation, is searched as that call's List reads -- what both parties
/// see. The device of the person's own tenant lists and finds the person's
/// robot; a device of another tenant lists and finds nothing, whether the
/// credential names both parties or the device names the person by a
/// presence its verifier lets in.
#[tokio::test]
async fn search_as_a_represented_caller_finds_what_both_parties_see() {
    let k = kept();
    let other = k.other();
    k.robot("rp-mine", "");
    k.robot_in(other, "rp-theirs", "");
    k.drain().await;
    let (device, person) = (paydirt_test::id(2, 304), paydirt_test::id(2, 303));
    let pair = |caller_tenant: [u8; 16]| {
        json!({"pair":{"tenant":hex::encode(k.tenant),"actor":hex::encode(person),"caller":hex::encode(device),"caller_tenant":hex::encode(caller_tenant)}})
    };
    fn asked(reference: &str, _: &str) -> Option<(bool, Option<Vec<String>>)> {
        (reference == "asked").then_some((false, None))
    }
    for engine in [false, true] {
        let fresh = || engine.then(|| (Fresh::new(k.index.clone()), SearchLimits::default()));
        for (who, s, want) in [
            ("the device of the person's tenant", k.serve_as(k.database_of(k.store(), fresh(), pair(k.tenant)), &[("authorization", "Bearer pair")]), vec!["rp-mine"]),
            ("a device of another tenant", k.serve_as(k.database_of(k.store(), fresh(), pair(other)), &[("authorization", "Bearer pair")]), vec![]),
            ("a device of another tenant, by a presence", k.serve_as(represented(&k, engine, asked), &presence("asked")), vec![]),
        ] {
            let listed = s.robots.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
            let listed: Vec<_> = listed.items.iter().map(|r| r.alias.clone()).collect();
            assert_eq!(listed, want, "{engine} {who}: what the List answers");
            let res = search(&s, json!({"query":"rp","types":["app.Robot"]})).await.unwrap();
            assert_eq!(names(&res), want, "{engine} {who}: what the search finds");
        }
    }
}

/// payday's TestSearchIsAskedOfTheRelationsAsSearch: over the wire, a row the
/// relations refuse is not found, and what the relations are asked -- the
/// listing a search narrows by, and the check of what it reads back -- names
/// `/payday.ResourceService/Search` as its method, the RPC served, and the
/// type's List as the operation. On both paths.
#[tokio::test]
async fn search_is_asked_of_the_relations_as_search() {
    let k = kept();
    let rels = k.guarded();
    k.robot("wr-mine", "");
    let refused = k.robot("wr-refused", "");
    rels.refuse(&[refused]);
    for (engine, s) in k.paths(SearchLimits::default()).await {
        rels.reset();
        let res = search(&s, json!({"query":"wr","types":["app.Robot"]})).await.unwrap();
        assert_eq!(names(&res), ["wr-mine"], "{engine}");
        let ls = rels.listings();
        assert!(!ls.is_empty(), "{engine}");
        for l in ls {
            assert_eq!((l.method.as_str(), l.by.as_str()), (SEARCH, ROBOT_LIST), "{engine}");
        }
        let qs = rels.queries();
        if engine {
            assert!(!qs.is_empty(), "what was read back was not checked");
        }
        for q in qs {
            assert_eq!(q.method, SEARCH, "{engine}");
        }
    }
}

/// payday's TestSearchUnderASkipOfSearchIsNotAskedOfTheRelations: the Guard's
/// skip is asked with the RPC served, so an app that skips
/// `/payday.ResourceService/Search` has its relations asked nothing for every
/// read a search makes, and a row they refuse is found. Skipping a type's List
/// skips that RPC alone, and a search still asks. On both paths.
#[tokio::test]
async fn search_under_a_skip_of_search_is_not_asked_of_the_relations() {
    let k = kept();
    let rels = k.guarded();
    k.robot("sk-mine", "");
    let refused = k.robot("sk-refused", "");
    rels.refuse(&[refused]);
    for skip in [SEARCH, ROBOT_LIST] {
        k.skip.set(Some(skip));
        for (engine, s) in k.paths(SearchLimits::default()).await {
            rels.reset();
            let res = search(&s, json!({"query":"sk","types":["app.Robot"]})).await.unwrap();
            let mut found = names(&res);
            found.sort();
            if skip == SEARCH {
                assert_eq!(found, ["sk-mine", "sk-refused"], "{skip} {engine}");
                assert!(rels.queries().is_empty() && rels.listings().is_empty(), "{skip} {engine}");
            } else {
                assert_eq!(found, ["sk-mine"], "{skip} {engine}");
            }
        }
    }
}

/// payday's TestSearchIsTheSameWithNoRelationsAndAnAllowingGuard: a server
/// whose relationship engine allows everything answers every search as one
/// with none does, on both paths.
#[tokio::test]
async fn search_is_the_same_with_no_relations_and_an_allowing_guard() {
    let k = kept();
    let other = k.other();
    k.robot("same-1", "Kim");
    k.robot_in(other, "same-2", "");
    k.thing("same-thing");
    let asks = [
        json!({"query":"same"}),
        json!({"query":"SAME-","limit":1}),
        json!({"query":"kim","fields":["keeper"]}),
        json!({"query":"acme"}),
        json!({"query":"same","types":["app.Robot"]}),
    ];
    let mut answers = Vec::new();
    for guarded in [false, true] {
        k.guarded.set(guarded);
        for (engine, s) in k.paths(SearchLimits::default()).await {
            for q in &asks {
                answers.push(((engine, q.clone()), search(&s, q.clone()).await.unwrap()));
            }
        }
    }
    assert!(!k.rels.listings().is_empty(), "the allowing Guard was asked nothing");
    let (plain, allowing) = answers.split_at(answers.len() / 2);
    for ((what, a), (_, b)) in plain.iter().zip(allowing) {
        assert_eq!(a, b, "{what:?}: {:?} and {:?}", names(a), names(b));
        assert!(!a.hits.is_empty(), "{what:?}");
    }
}

/// payday's TestSearchDropsACandidateTheRelationsRefuseWhenItIsRead: where the
/// relationship engine lists a row and then refuses a read of it -- the two
/// can disagree for a moment in a real engine -- the List the candidates are
/// read back by leaves that row out, as a List filtered by reference leaves
/// out a key it refuses, and answers the rest: the search is not failed by a
/// row the caller cannot read.
#[tokio::test]
async fn search_drops_a_candidate_the_relations_refuse_when_it_is_read() {
    use paydirt_store::relation::Readable;
    let k = kept();
    let rels = k.guarded();
    let a = k.robot("rr-a", "");
    let b = k.robot("rr-b", "");
    let refused = k.robot("rr-refused", "");
    rels.list_with(move |l| {
        Ok(if l.kind == "robot" { Readable::Ids(vec![a, b, refused]) } else { Readable::All })
    });
    rels.refuse_with(move |_, v| v.object == refused);
    k.drain().await;
    let s = k.served(SearchLimits::default());
    for q in [json!({"query":"rr","types":["app.Robot"]}), json!({"query":"rr"})] {
        let res = search(&s, q.clone()).await.unwrap();
        let mut found = names(&res);
        found.sort();
        assert_eq!(found, ["rr-a", "rr-b"], "{q}");
        assert!(!res.more, "{q}");
    }
    let checked = rels.queries().iter().any(|q| q.items.iter().any(|v| v.object == refused));
    assert!(checked, "the refused row was never asked about; the test is not about that");
}

/// The identifier of each row a search answered, in its order.
fn hit_ids(res: &SearchResponse) -> Vec<Vec<u8>> {
    res.hits
        .iter()
        .map(|h| {
            let any = h.value.as_option().unwrap();
            let bytes = &any.value[..];
            match any.type_url.rsplit('/').next().unwrap() {
                "app.Robot" => Robot::decode_from_slice(bytes).unwrap().id,
                "shared.Thing" => Thing::decode_from_slice(bytes).unwrap().id,
                "app.Tenant" => Tenant::decode_from_slice(bytes).unwrap().id,
                "app.Reading" => Reading::decode_from_slice(bytes).unwrap().id,
                other => panic!("a hit of {other}"),
            }
        })
        .collect()
}

/// A row of `entity`, of the fleet's own fixtures; none for a type it has no
/// fixture of.
fn row_of(k: &Kept, entity: &str) -> Option<[u8; 16]> {
    Some(match entity {
        "app.Robot" => k.robot("walked-robot", "Walker"),
        "app.Tenant" => k.tenant,
        "shared.Thing" => k.thing("walked-thing"),
        "app.Reading" => {
            let robot = k.robot("walked-reader", "");
            k.add("app.Reading", json!({"robot":{"id":STANDARD.encode(robot)},"celsius":21.5}))
        }
        _ => return None,
    })
}

/// payday's TestSearchAsksAboutEverySearchableType, the coverage walk's for
/// Search: for every type that declares a search, a row of it -- from the
/// fleet's own fixtures -- is found through a Guard that allows everything,
/// and not through one that refuses everything, which is asked; on both
/// paths. With no engine, a type with no List is said rather than read.
#[tokio::test]
async fn search_asks_about_every_searchable_type() {
    let table = Names::parse(SEARCH_TABLE.expect("the fleet declares a search")).unwrap();
    let types: Vec<_> = table.types().cloned().collect();
    assert!(!types.is_empty());
    for n in &types {
        for engine in [false, true] {
            let k = kept();
            let rels = k.guarded();
            let id = row_of(&k, &n.entity)
                .unwrap_or_else(|| panic!("no fixture of {}: write one in row_of", n.entity));
            let row = k
                .store()
                .call(
                    &Scope::Internal,
                    Call {
                        entity: n.entity.clone(),
                        method: "Get".into(),
                        request: json!({"ref":{"id":STANDARD.encode(id)}}),
                    },
                )
                .unwrap();
            let lines = n.lines(&row).unwrap();
            let line = lines.first().unwrap_or_else(|| panic!("{}: a row with no line", n.entity));
            let field = n
                .fields
                .iter()
                .find(|f| f.number == line.field)
                .map(|f| f.name.clone())
                .unwrap_or_default();
            let mut q = json!({"query":line.text,"types":[n.entity],"fields":[field],"match":EXACT});
            if !line.key.is_empty() {
                q["labelKeys"] = json!([line.key]);
            }
            for refuse in [false, true] {
                let what = format!("{} engine={engine} refuse={refuse}", n.entity);
                rels.allow().reset();
                if refuse {
                    rels.refuse_all();
                }
                let s = if engine {
                    k.drain().await;
                    k.served(SearchLimits::default())
                } else {
                    k.serve(k.store(), None)
                };
                let res = search(&s, q.clone()).await.unwrap();
                let found = hit_ids(&res).iter().any(|v| v[..] == id[..]);
                if !engine && n.list.is_empty() {
                    assert!(!found, "{what}");
                    assert_eq!(reasons(&res), [(n.entity.clone(), "REASON_NO_LIST".to_owned())], "{what}");
                } else if refuse {
                    assert!(!found, "{what}: a row the relations refuse is found");
                    assert!(
                        !rels.queries().is_empty() || !rels.listings().is_empty(),
                        "{what}: nothing was asked of the relations"
                    );
                } else {
                    assert!(found, "{what}: a row the relations allow is not found: {:?}", names(&res));
                }
            }
        }
    }
}
