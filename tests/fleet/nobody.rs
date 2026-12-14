#![cfg(feature = "client")]
//! payday's cases of a caller with no credential on the resource stream
//! (`resource_callers_test.go`): a deployment's public set is one value, the
//! gate's, the search's and the stream's, and a stream serves nobody a row
//! only of a type whose Get the set names too.
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::RobotAddRequest,
        payday::{WatchEvent, WatchRequest},
        shared::{Thing, ThingAddRequest, ThingGetRequest},
    },
    services::{app::RobotServiceClient, payday::ResourceServiceClient, shared::ThingServiceClient},
    transport::{Database, MODEL, POLICIES},
};
use serde_json::json;
use std::time::Duration;

const WATCH: &str = "/payday.ResourceService/Watch";
const THING_GET: &str = "/shared.ThingService/Get";
const ROBOT_GET: &str = "/app.RobotService/Get";

/// A server of the fleet on a store of its own, serving `public` to callers
/// with no credential; its address, the tenant its member writes in, and
/// the server's task.
async fn served(public: &'static [&'static str]) -> (String, [u8; 16], tokio::task::JoinHandle<()>, paydirt_test::Fixture) {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let tenant = paydirt_test::id(1, 340);
    store
        .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
        .unwrap();
    // Its writes are the resource stream's events.
    let store = fleet::resource::record(store).unwrap();
    let principals = json!({"member":hex::encode(tenant)});
    let db = Database::from_store(store, &principals.to_string())
        .unwrap()
        .allow_general_writes(true);
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let _ = server.serve(fleet::serve_public(db, "nobody".into(), public).0).await;
    });
    (endpoint, tenant, task, fixture)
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
