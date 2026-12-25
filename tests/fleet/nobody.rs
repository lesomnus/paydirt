#![cfg(feature = "client")]
//! payday's cases of a caller with no credential on the resource stream
//! (`resource_callers_test.go`): a deployment's public set is one value, the
//! gate's, the search's and the stream's, and a stream serves nobody a row
//! only of a type whose Get the set names too.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::RobotAddRequest,
        payday::{WatchEvent, WatchRequest},
        shared::{Thing, ThingAddRequest, ThingGetRequest},
    },
    services::{app::RobotServiceClient, payday::ResourceServiceClient, shared::ThingServiceClient},
    proto::app::RobotPeekRequest,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_store::{Call, Packet, Scope, relation::{Guard, Options}};
use paydirt_test::relation::Engine;
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const WATCH: &str = "/payday.ResourceService/Watch";
const THING_GET: &str = "/shared.ThingService/Get";
const ROBOT_GET: &str = "/app.RobotService/Get";

/// A server of the fleet on a store of its own, serving `public` to callers
/// with no credential; its address, the tenant its member writes in, and
/// the server's task.
async fn served(public: &'static [&'static str]) -> (String, [u8; 16], tokio::task::JoinHandle<()>, paydirt_test::Fixture) {
    let s = served_with(public, None).await;
    (s.endpoint, s.tenant, s.task, s.fixture)
}

/// A server [served] makes, with `guard` installed, and what its store was
/// handed.
struct Served {
    endpoint: String,
    tenant: [u8; 16],
    task: tokio::task::JoinHandle<()>,
    fixture: paydirt_test::Fixture,
    tapped: Arc<Mutex<Vec<Packet>>>,
}

async fn served_with(public: &'static [&'static str], guard: Option<Guard>) -> Served {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let tenant = paydirt_test::id(1, 340);
    store
        .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
        .unwrap();
    let tapped: Arc<Mutex<Vec<Packet>>> = Default::default();
    let t = tapped.clone();
    let store = store.with_tap(Arc::new(move |p| t.lock().unwrap().push(p.clone())));
    // Its writes are the resource stream's events.
    let store = fleet::resource::record(store).unwrap();
    let principals = json!({"member":hex::encode(tenant)});
    let mut db = Database::from_store(store, &principals.to_string())
        .unwrap()
        .allow_general_writes(true);
    if let Some(g) = guard {
        db = db.with_relations(g);
    }
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let _ = server.serve(fleet::serve_public(db, "nobody".into(), public).0).await;
    });
    Served { endpoint, tenant, task, fixture, tapped }
}

impl Served {
    /// `method` of `entity` called beneath the servers.
    fn under(&self, entity: &str, method: &str, request: serde_json::Value) -> serde_json::Value {
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .call(&Scope::Tenant(self.tenant.to_vec()), Call { entity: entity.into(), method: method.into(), request })
            .unwrap_or_else(|e| panic!("{entity}.{method}: {e:?}"))
    }

    /// Whether the store was handed a transaction of nobody's since this was
    /// last asked.
    fn opened_for_nobody(&self) -> bool {
        std::mem::take(&mut *self.tapped.lock().unwrap()).iter().any(|p| match p {
            Packet::Begin { frame, .. } | Packet::BeginOrigin { frame, .. } => frame.is_nobody(),
            _ => false,
        })
    }
}

fn id_of(v: &serde_json::Value) -> Vec<u8> {
    STANDARD.decode(v["id"].as_str().unwrap()).unwrap()
}

/// A caller of `endpoint` who sends `token`, or no credential.
fn config(endpoint: &str, token: Option<&'static str>) -> ClientConfig {
    let c = ClientConfig::new(endpoint.parse().unwrap());
    match token {
        Some(t) => c.with_default_header("authorization", http::HeaderValue::from_static(t)),
        None => c,
    }
}

fn resources(endpoint: &str) -> ResourceServiceClient<connectrpc::client::HttpClient> {
    ResourceServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(endpoint, None))
}

/// What a stream answers as it opens: its refusal comes with its first read.
async fn refused_at_open(endpoint: &str) -> ConnectError {
    let opened = resources(endpoint).watch(WatchRequest::default()).await;
    let err = match opened {
        Ok(mut s) => tokio::time::timeout(Duration::from_secs(2), s.message())
            .await
            .expect("refused as it opens, not left open and silent")
            .expect_err("refused"),
        Err(e) => e,
    };
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err:?}");
    err
}

/// The Thing a stream sent next, or a failure naming what it sent instead.
macro_rules! thing_sent {
    ($s:expr) => {{
        let event = tokio::time::timeout(Duration::from_secs(5), $s.message())
            .await
            .expect("an event")
            .expect("the stream ended")
            .expect("an event")
            .to_owned_message();
        let event: WatchEvent = event;
        let any = event.value.as_option().expect("a value");
        assert!(any.type_url.ends_with("/shared.Thing"), "sent nobody: {}", any.type_url);
        Thing::decode_from_slice(&any.value[..]).unwrap()
    }};
}

/// payday's TestResourceWatchServesNobodyWhatThePublicSetNames: a deployment
/// that serves `ResourceService/Watch` to callers with no credential sends
/// them a row only of a type whose Get its public set names as well; a set
/// that names the stream and no type's Get is refused as it opens. A write of
/// a type nobody may read -- one behind the wall, even with its Get made
/// public, since nobody is in no tenant -- is not sent, and does not end the
/// stream.
#[tokio::test]
async fn resource_watch_serves_nobody_what_the_public_set_names() {
    const STREAM: &[&str] = &[WATCH];
    let (endpoint, _, task, _f) = served(STREAM).await;
    refused_at_open(&endpoint).await;
    task.abort();

    const THINGS: &[&str] = &[WATCH, THING_GET];
    const ROBOTS: &[&str] = &[WATCH, THING_GET, ROBOT_GET];
    for (i, public) in [THINGS, ROBOTS].into_iter().enumerate() {
        let (endpoint, tenant, task, _f) = served(public).await;
        let things = ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, Some("Bearer member")));
        let robots = RobotServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, Some("Bearer member")));
        let mut stream = resources(&endpoint).watch(WatchRequest::default()).await.unwrap();

        let add = |alias: String| serde_json::from_value::<ThingAddRequest>(json!({"alias":alias})).unwrap();
        let first = things.add(add(format!("pw-first-{i}"))).await.unwrap().into_owned();
        robots
            .add(serde_json::from_value::<RobotAddRequest>(json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":format!("pw-robot-{i}"),"keeper":"Ada Keeper"})).unwrap())
            .await
            .unwrap();
        let second = things.add(add(format!("pw-second-{i}"))).await.unwrap().into_owned();
        for want in [first, second] {
            let got = thing_sent!(stream);
            assert_eq!(got.id, want.id, "{public:?}");
        }
        task.abort();
    }
}

/// payday's TestThePublicSetIsOneValueForTheChainAndTheGuard: the app's
/// public set is one value, which the gate and the stream are both given, so
/// a method made public there reaches both -- a Thing is sent to nobody once
/// the stream and the Thing's Get are named, and the Thing's Get is served to
/// nobody too; and nothing is with the set that names neither.
#[tokio::test]
async fn the_public_set_is_one_value_for_the_chain_and_the_guard() {
    let (endpoint, _, task, _f) = served(fleet::PUBLIC).await;
    refused_at_open(&endpoint).await;
    task.abort();

    const PUBLIC: &[&str] = &[WATCH, THING_GET];
    let (endpoint, _, task, _f) = served(PUBLIC).await;
    let mut stream = resources(&endpoint).watch(WatchRequest::default()).await.unwrap();
    let things = ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, Some("Bearer member")));
    let added = things
        .add(serde_json::from_value::<ThingAddRequest>(json!({"alias":"one-value"})).unwrap())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(thing_sent!(stream).id, added.id);

    let nobody = ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, None));
    let got = nobody
        .get(serde_json::from_value::<ThingGetRequest>(json!({"ref":{"id":STANDARD.encode(&added.id)}})).unwrap())
        .await
        .expect("the Thing's Get is served to nobody too")
        .into_owned();
    assert_eq!(got.id, added.id);
    task.abort();
}

/// A caller with no credential writes nothing, whatever the set names: it is
/// nobody, and a write is somebody's. What it reads of a type in no tenant,
/// the List answers it.
#[tokio::test]
async fn nobody_writes_nothing() {
    const PUBLIC: &[&str] = &["/shared.ThingService/Add", "/shared.ThingService/List"];
    let (endpoint, _, task, _f) = served(PUBLIC).await;
    let member = ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, Some("Bearer member")));
    member.add(serde_json::from_value::<ThingAddRequest>(json!({"alias":"by-member"})).unwrap()).await.unwrap();
    let nobody = ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&endpoint, None));
    let err = nobody
        .add(serde_json::from_value::<ThingAddRequest>(json!({"alias":"by-nobody"})).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err:?}");
    let listed = nobody.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
    let aliases: Vec<_> = listed.items.iter().map(|t| t.alias.clone()).collect();
    assert_eq!(aliases, ["by-member"]);
    task.abort();
}

const THING_LIST: &str = "/shared.ThingService/List";
const SEARCH: &str = "/payday.ResourceService/Search";
const PEEK: &str = "/app.RobotService/Peek";

fn things(endpoint: &str, token: Option<&'static str>) -> ThingServiceClient<connectrpc::client::HttpClient> {
    ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(endpoint, token))
}

/// A method of a type in no tenant that the deployment did not make public
/// is refused a caller with no credential as it comes in: the store is not
/// opened for nobody. An RPC of the app's own made public reads, inside its
/// call, a type in no tenant as nobody -- as payday's generated layers serve
/// a frameless in-process read of one -- and a type behind the wall not at
/// all.
#[tokio::test]
async fn nobody_reaches_the_store_only_by_a_public_method() {
    const PUBLIC: &[&str] = &[THING_LIST, PEEK];
    let s = served_with(PUBLIC, None).await;
    let thing = id_of(&s.under("shared.Thing", "Add", json!({"alias":"global"})));
    let robot = id_of(&s.under("app.Robot", "Add", json!({"tenant":{"id":STANDARD.encode(s.tenant)},"alias":"walled"})));
    s.opened_for_nobody();

    let nobody = things(&s.endpoint, None);
    let err = nobody
        .get(serde_json::from_value::<ThingGetRequest>(json!({"ref":{"id":STANDARD.encode(&thing)}})).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err:?}");
    assert_eq!(err.message.as_deref(), Some("recognized credential required"));
    assert!(!s.opened_for_nobody(), "a Get nobody is not served opens nothing");

    let listed = nobody.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
    assert_eq!(listed.items.len(), 1);
    assert!(s.opened_for_nobody(), "the public List is served as nobody");

    let peek = RobotServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&s.endpoint, None));
    let read = peek
        .peek(serde_json::from_value::<RobotPeekRequest>(json!({"thing":STANDARD.encode(&thing)})).unwrap())
        .await
        .expect("a public RPC reads a type in no tenant as nobody")
        .into_owned();
    assert_eq!(read.value, 1);
    let err = peek
        .peek(serde_json::from_value::<RobotPeekRequest>(json!({"robot":STANDARD.encode(&robot)})).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "a type behind the wall is read by nobody not at all: {err:?}");
    s.task.abort();
}

/// payday's rule for nobody and the relations (`docs/guide/relationships.md`,
/// on the stream; `relation.Guard.Check` and `Readable` refuse a call with
/// no frame before the engine is asked): an entity the relations decide is
/// of somebody, so nobody's Get and List of it are `Unauthenticated`, a
/// search leaves it out or, naming it, is refused, and the stream sends none
/// of it -- with nothing asked of the engine. The same entity undecided is
/// read by nobody whole.
#[tokio::test]
async fn nobody_is_asked_of_no_relation() {
    const PUBLIC: &[&str] = &[THING_GET, THING_LIST, SEARCH, WATCH];
    let e = Engine::new();
    let guard = fleet::transport::relations(
        e.arc(),
        Options {
            entities: vec!["shared.Thing".into()],
            ..Default::default()
        },
    )
    .unwrap();
    let s = served_with(PUBLIC, Some(guard)).await;
    let thing = id_of(&s.under("shared.Thing", "Add", json!({"alias":"decided"})));
    let nobody = things(&s.endpoint, None);

    let err = nobody
        .get(serde_json::from_value::<ThingGetRequest>(json!({"ref":{"id":STANDARD.encode(&thing)}})).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "the Get: {err:?}");
    let err = nobody.list(serde_json::from_value(json!({})).unwrap()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "the List: {err:?}");

    let search = ResourceServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(&s.endpoint, None));
    let res = search
        .search(serde_json::from_value::<fleet::proto::payday::SearchRequest>(json!({"query":"decided"})).unwrap())
        .await
        .unwrap()
        .into_owned();
    assert!(res.hits.is_empty(), "left out of a search of every type");
    let err = search
        .search(serde_json::from_value::<fleet::proto::payday::SearchRequest>(json!({"query":"decided","types":["shared.Thing"]})).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "the search naming it: {err:?}");

    assert!(e.take().is_empty(), "the engine was asked nothing");
    assert!(e.take_listings().is_empty(), "the lister was asked nothing");

    let mut stream = resources(&s.endpoint).watch(WatchRequest::default()).await.unwrap();
    things(&s.endpoint, Some("Bearer member"))
        .add(serde_json::from_value::<ThingAddRequest>(json!({"alias":"decided-too"})).unwrap())
        .await
        .unwrap();
    let nothing = tokio::time::timeout(Duration::from_millis(800), stream.message()).await;
    assert!(nothing.is_err(), "the stream sends nobody none of it: {nothing:?}");

    // What the member's own write asked, if anything, is the member's: the
    // stream asked nothing.
    assert!(!e.take().iter().any(|q| q.method == WATCH), "the engine was asked nothing of the stream");
    s.task.abort();

    // Undecided, the same reads are nobody's.
    let s = served_with(PUBLIC, None).await;
    s.under("shared.Thing", "Add", json!({"alias":"undecided"}));
    let listed = things(&s.endpoint, None).list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
    assert_eq!(listed.items.len(), 1);
    s.task.abort();
}

/// payday's TestAStreamForNobodyIsSentNothingTheRelationsDecide: relations
/// are of somebody, and a stream for nobody is sent no image of an entity
/// they decide, without asking, and is not ended by one. A deployment that
/// names no public method refuses the stream as it opens; one that names the
/// stream and the Robot's Get and the Thing's opens, is not sent the Robot,
/// and is sent the Thing written after it, which the relations do not
/// decide. The engine is asked nothing for nobody.
///
/// The fleet's Robot stands behind its tenant's wall too, which nobody is in
/// no tenant of; that the Guard answers nobody without asking, wall or not,
/// is held by the runtime's `the_guard_asks_nothing_for_nobody`.
#[tokio::test]
async fn a_stream_for_nobody_is_sent_nothing_the_relations_decide() {
    let decides_robots = |e: &Engine| {
        fleet::transport::relations(
            e.arc(),
            Options {
                entities: vec!["app.Robot".into()],
                ..Default::default()
            },
        )
        .unwrap()
    };
    let e = Engine::new();
    let s = served_with(&[], Some(decides_robots(&e))).await;
    refused_at_open(&s.endpoint).await;
    assert!(e.take().is_empty(), "the engine was asked nothing");
    s.task.abort();

    const PUBLIC: &[&str] = &[WATCH, ROBOT_GET, THING_GET];
    let e = Engine::new();
    let s = served_with(PUBLIC, Some(decides_robots(&e))).await;
    let mut stream = resources(&s.endpoint).watch(WatchRequest::default()).await.unwrap();
    let member = |endpoint: &str| config(endpoint, Some("Bearer member"));
    RobotServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), member(&s.endpoint))
        .add(serde_json::from_value::<RobotAddRequest>(json!({"tenant":{"id":STANDARD.encode(s.tenant)},"alias":"nobody","keeper":"Ada Keeper"})).unwrap())
        .await
        .unwrap();
    let thing = things(&s.endpoint, Some("Bearer member"))
        .add(serde_json::from_value::<ThingAddRequest>(json!({"alias":"nobody-thing"})).unwrap())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(thing_sent!(stream).id, thing.id, "the first image sent is the Thing");

    // The member's own Add was asked about, as the member's; nothing was
    // asked for nobody or of the stream.
    let asked = e.take();
    assert!(!asked.is_empty(), "the member's Add was decided");
    for q in &asked {
        assert!(!q.frame.is_nobody(), "asked for nobody: {q:?}");
        assert_ne!(q.method, WATCH, "asked of the stream: {q:?}");
    }
    assert!(e.take_listings().is_empty(), "the lister was asked nothing");
    s.task.abort();
}

/// A token no principal of the deployment is named by is nobody's on a public
/// method and is told so on another, in payday's words (`auth/grpc_test.go`);
/// one that is known is served as who it names.
#[tokio::test]
async fn a_token_nothing_holds_is_nobody_on_a_public_method() {
    const PUBLIC: &[&str] = &[THING_LIST];
    let s = served_with(PUBLIC, None).await;
    let thing = id_of(&s.under("shared.Thing", "Add", json!({"alias":"global"})));
    s.opened_for_nobody();
    let unknown = things(&s.endpoint, Some("Bearer nope"));
    let listed = unknown.list(serde_json::from_value(json!({})).unwrap()).await.unwrap().into_owned();
    assert_eq!(listed.items.len(), 1);
    assert!(s.opened_for_nobody(), "read as nobody");
    let get = || serde_json::from_value::<ThingGetRequest>(json!({"ref":{"id":STANDARD.encode(&thing)}})).unwrap();
    let err = unknown.get(get()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err:?}");
    assert_eq!(err.message.as_deref(), Some("no such token"));

    let member = things(&s.endpoint, Some("Bearer member"));
    s.opened_for_nobody();
    member.list(serde_json::from_value(json!({})).unwrap()).await.unwrap();
    assert!(!s.opened_for_nobody(), "read as the member");
    s.task.abort();
}

/// payday's gate (`auth/grpc.go`): whom a caller says it represents is read
/// once there is a credential to represent them with, so a public method called
/// with a presence and no credential is nobody's; and of several
/// `authorization` headers the first of the scheme the server reads is the
/// credential, whatever the others are, and there is none where none is. Off
/// the public set the same calls are refused.
#[tokio::test]
async fn a_public_method_asks_nothing_of_what_comes_with_no_credential() {
    const PUBLIC: &[&str] = &[THING_LIST];
    let s = served_with(PUBLIC, None).await;
    let thing = id_of(&s.under("shared.Thing", "Add", json!({"alias":"global"})));
    let with = |headers: &[(&'static str, &'static str)]| {
        let mut c = config(&s.endpoint, None);
        for (k, v) in headers {
            c = c.with_default_header(*k, http::HeaderValue::from_static(v));
        }
        ThingServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), c)
    };
    let none: &[&[(&str, &str)]] = &[
        &[("payday-presence", "a-reference")],
        &[("payday-subject", "somebody")],
        &[("payday-recorded", "yes")],
        &[("authorization", "Bearer nope"), ("payday-presence", "a-reference")],
        &[("authorization", "Basic bWU="), ("authorization", "Digest x")],
        &[("authorization", "Bearer nope"), ("authorization", "Bearer member")],
        &[("authorization", "Basic bWU="), ("authorization", "Bearer nope")],
    ];
    for headers in none {
        s.opened_for_nobody();
        let c = with(headers);
        let listed = c
            .list(serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap_or_else(|e| panic!("{headers:?}: {e:?}"))
            .into_owned();
        assert_eq!(listed.items.len(), 1, "{headers:?}");
        assert!(s.opened_for_nobody(), "{headers:?}: read as nobody");
        let err = c
            .get(serde_json::from_value::<ThingGetRequest>(json!({"ref":{"id":STANDARD.encode(&thing)}})).unwrap())
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unauthenticated, "{headers:?}: {err:?}");
    }
    for headers in [
        &[("authorization", "Bearer member"), ("authorization", "Bearer nope")],
        &[("authorization", "Basic bWU="), ("authorization", "Bearer member")],
    ] {
        s.opened_for_nobody();
        with(headers).list(serde_json::from_value(json!({})).unwrap()).await.unwrap();
        assert!(!s.opened_for_nobody(), "{headers:?}: read as the member");
    }
    s.task.abort();
}
