#![cfg(feature = "client")]
//! payday's search with an engine (docs/guide/search.md §7 and §14) through this
//! app's own router, in-process: the engine pdtest's (`paydirt::search::memory`),
//! the index kept from the queue by `paydirt::search::Indexer`.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::{Robot, RobotAddRequest, Tenant},
        payday::{SearchRequest, SearchResponse},
        shared::Thing,
    },
    router,
    services::{app::RobotServiceClient, payday::ResourceServiceClient},
    storage::SEARCH_TABLE,
    transport::{Database, MODEL, POLICIES, SearchLimits},
};
use paydirt::search::{
    Error, Found, Fresh, Indexer, Names, memory::Memory, shape_of,
};
use paydirt_store::{Call, Scope, ScopeRule, Store, search::Source};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// A deployment of this app with an engine named, and the index kept for it.
struct Kept {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    engine: Memory,
    index: Indexer,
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
    };
    k.store()
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    k
}

/// Clients of a server of the app, as the tenant's member.
struct Served {
    resources: ResourceServiceClient<connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>>,
    robots: RobotServiceClient<connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>>,
}

impl Kept {
    /// The store every write goes through: a line on the queue for each.
    fn store(&self) -> Store {
        self.fixture.store(MODEL, POLICIES).unwrap().with_search(true).unwrap()
    }

    /// A server of `store` that asks `engine` and indexes what a call wrote
    /// with `fresh`; one with no engine when `engine` is none.
    fn serve(&self, store: Store, engine: Option<(Fresh, SearchLimits)>) -> Served {
        let mut db = Database::from_store(
            store,
            &json!({"member":hex::encode(self.tenant)}).to_string(),
        )
        .unwrap()
        .allow_general_writes(true);
        if let Some((fresh, limits)) = engine {
            db = db.with_search(fresh, limits);
        }
        let (transport, config) = paydirt_test::client(router(db, "search".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        );
        Served {
            resources: ResourceServiceClient::new(transport.clone(), config.clone()),
            robots: RobotServiceClient::new(transport, config),
        }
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
        id_of(&row["id"])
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
