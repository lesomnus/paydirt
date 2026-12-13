#![cfg(feature = "client")]
//! payday's delegation cases (`gate/representation_test.go`,
//! `internal/apptest/cmd/representation_test.go`, `representing_guide_test.go`
//! and `resource_callers_test.go`), over a connection to the served stack: an
//! agent that calls by a delegation the verifier checked is asked nothing of
//! its own -- the person alone is -- and is held to what the delegation covers
//! for every method decided for the call: the one dispatched, unary or stream,
//! and each row a `ResourceService` Watch reads under its type's Get. A
//! verifier that says nothing of what it covers covers nothing. A call that is
//! represented and not delegated is not asked about what it covers.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::{RobotAddRequest, RobotGetRequest, RobotListRequest, RobotWatchRequest},
        payday::WatchRequest,
    },
    router,
    services::{app::RobotServiceClient, payday::ResourceServiceClient},
    transport::{
        Database, MODEL, POLICIES,
        presence::{Authentication, Lease, Person},
    },
};
use paydirt_store::{Call, Scope};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

const ADD: &str = "/app.RobotService/Add";
const GET: &str = "/app.RobotService/Get";
const LIST: &str = "/app.RobotService/List";
const WATCH: &str = "/app.RobotService/Watch";
const RESOURCES: &str = "/payday.ResourceService/Watch";

fn hex(id: &[u8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

/// What the verifier answers for each presence reference: whether the agent
/// is delegated, and what the delegation covers.
fn delegation(reference: &str) -> Option<(bool, Option<Vec<String>>)> {
    let some = |v: &[&str]| Some(v.iter().map(|m| m.to_string()).collect());
    Some(match reference {
        "asked" => (false, None),
        "covers-none" => (true, None),
        "covers-add-list" => (true, some(&[ADD, LIST])),
        "covers-watch" => (true, some(&[WATCH])),
        "covers-resources" => (true, some(&[RESOURCES])),
        "covers-resources-get" => (true, some(&[RESOURCES, GET])),
        _ => return None,
    })
}

fn refused<T: std::fmt::Debug>(r: Result<T, ConnectError>, method: &str) {
    let err = r.expect_err(method);
    assert_eq!(err.code, ErrorCode::PermissionDenied, "{method}: {err:?}");
    assert_eq!(
        err.message.as_deref(),
        Some(format!("{method}: a delegation is held to the methods it covers, and this one does not cover that").as_str()),
    );
}

/// What a stream answers as it opens: its refusal comes with its first read.
macro_rules! opened {
    ($s:expr) => {
        async {
            match $s {
                Ok(mut s) => s.message().await.map(|_| ()),
                Err(e) => Err(e),
            }
        }
    };
}

#[tokio::test]
async fn a_delegated_call_is_held_to_what_its_delegation_covers_and_asks_the_person_alone() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    // The agent's own tenant is not the person's, and the policy gives the
    // agent nothing: asked as a party, it is refused everything.
    let (hooli, acme) = (paydirt_test::id(1, 330), paydirt_test::id(1, 331));
    let (agent, person) = (paydirt_test::id(2, 332), paydirt_test::id(2, 333));
    store
        .seed(vec![
            ("app.Tenant".into(), json!({"id":STANDARD.encode(hooli),"alias":"hooli"})),
            ("app.Tenant".into(), json!({"id":STANDARD.encode(acme),"alias":"acme"})),
        ])
        .unwrap();
    let robot = store
        .call(
            &Scope::Tenant(acme.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":STANDARD.encode(acme)},"alias":"arm-01"}),
            },
        )
        .unwrap();
    let principals = json!({"agent":{"tenant":hex(&hooli),"actor":hex(&agent),"name":"@hooli/agent"}});
    let rules: paydirt::rbac::Rules = serde_json::from_value(json!({
        "roles":{"@acme/operator":{"methods":["/app.RobotService/*","/payday.ResourceService/*"]}},
        "bindings":[{"role":"@acme/operator","holder":"@acme/badge-user"}],
    }))
    .unwrap();
    let policy = paydirt::rbac::Policy::new(paydirt::rbac::Snapshot::new(rules).unwrap());
    // Its writes are the resource stream's events.
    let store = fleet::resource::record(store).unwrap();
    let db = Database::from_store(store, &principals.to_string())
        .unwrap()
        .allow_general_writes(true)
        .with_policy(policy)
        .with_presence(move |claim| {
            let (delegated, covers) = delegation(claim.reference)
                .ok_or_else(|| ConnectError::permission_denied("no such delegation"))?;
            let mut frame = claim.caller.clone();
            frame.actor = Some(person.to_vec());
            frame.tenant = acme.to_vec();
            frame.tenants = None;
            Ok(Person {
                frame,
                name: Some("@acme/badge-user".into()),
                methods: None,
                authentication: Authentication {
                    method: "delegation".into(),
                    at: None,
                },
                lease: Lease {
                    until: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
                    active: Arc::new(|| true),
                },
                delegated,
                covers,
            })
        });
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(server.serve(router(db, "delegation".into())));
    let config = |reference: &str| {
        ClientConfig::new(endpoint.parse().unwrap())
            .with_default_header("authorization", http::HeaderValue::from_static("Bearer agent"))
            .with_default_header("payday-presence", http::HeaderValue::from_str(reference).unwrap())
            .with_default_header("payday-subject", http::HeaderValue::from_str(&hex(&person)).unwrap())
    };
    let robots = |reference: &str| {
        RobotServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(reference))
    };
    let resources = |reference: &str| {
        ResourceServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config(reference))
    };
    let get: RobotGetRequest = serde_json::from_value(json!({"ref":{"id":robot["id"]}})).unwrap();
    let list: RobotListRequest = serde_json::from_value(json!({})).unwrap();
    let add = |alias: &str| -> RobotAddRequest {
        serde_json::from_value(json!({"tenant":{"id":STANDARD.encode(acme)},"alias":alias})).unwrap()
    };

    // Represented and not delegated: the agent is asked as a party, and has
    // no role and not the person's tenant.
    let err = robots("asked").list(list.clone()).await.expect_err("the agent is asked");
    assert_eq!(err.code, ErrorCode::PermissionDenied);
    assert_eq!(err.message.as_deref(), Some("presence claim refused"));
    // A call the policy refuses the agent is answered so, whatever the
    // verifier says of the claim.
    let err = robots("unknown").list(list.clone()).await.expect_err("the agent is asked");
    assert_eq!(err.message.as_deref(), Some("presence claim refused"));

    // Delegated: the person alone is asked, and the method is held to what
    // the delegation covers -- served where it covers it.
    let c = robots("covers-add-list");
    let page = c.list(list.clone()).await.unwrap().into_owned();
    assert_eq!(page.items.len(), 1);
    let added = c.add(add("delegated")).await.unwrap().into_owned();
    refused(c.get(get.clone()).await, GET);
    let watched = c.watch(serde_json::from_value::<RobotWatchRequest>(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap()).await;
    refused(opened!(watched).await, WATCH);
    // A method marked direct is refused to every represented call.
    let err = robots("covers-add-list").r#move(serde_json::from_value(json!({})).unwrap()).await.expect_err("direct");
    assert_eq!(err.code, ErrorCode::PermissionDenied);

    // A verifier that says nothing of what the delegation covers covers
    // nothing.
    refused(robots("covers-none").list(list.clone()).await, LIST);
    refused(robots("covers-none").get(get.clone()).await, GET);

    // The delegated write is recorded as an asked one is: the person the
    // actor, the agent the caller, in its own tenant, by the presence named.
    let trail = fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .call(
            &Scope::Tenant(acme.to_vec()),
            Call {
                entity: "app.Audit".into(),
                method: "List".into(),
                request: json!({}),
            },
        )
        .unwrap();
    let line = trail["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["objectId"] == Value::from(STANDARD.encode(&added.id)))
        .unwrap_or_else(|| panic!("the write's line: {trail}"))
        .clone();
    assert_eq!(line["actorId"], Value::from(STANDARD.encode(person)));
    assert_eq!(line["callerId"], Value::from(STANDARD.encode(agent)));
    assert_eq!(line["callerTenantId"], Value::from(STANDARD.encode(hooli)));
    assert_eq!(line["presence"], "covers-add-list");

    // A stream the delegation covers is served.
    let mut s = robots("covers-watch")
        .watch(serde_json::from_value::<RobotWatchRequest>(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap())
        .await
        .unwrap();
    s.message().await.unwrap().expect("the first message");
    drop(s);

    // ResourceService/Watch: refused as it opens where the delegation does
    // not cover it; a row is sent where it covers the row's Get, and not
    // where it covers the stream alone.
    refused(opened!(resources("covers-none").watch(WatchRequest::default()).await).await, RESOURCES);
    refused(opened!(resources("covers-watch").watch(WatchRequest::default()).await).await, RESOURCES);
    let mut bare = resources("covers-resources").watch(WatchRequest::default()).await.unwrap();
    let mut full = resources("covers-resources-get").watch(WatchRequest::default()).await.unwrap();
    robots("covers-add-list").add(add("watched")).await.unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), full.message())
        .await
        .expect("the row's event")
        .unwrap()
        .expect("an event");
    let _ = event;
    let nothing = tokio::time::timeout(Duration::from_millis(500), bare.message()).await;
    assert!(nothing.is_err(), "a row whose Get the delegation does not cover is not sent: {nothing:?}");
    task.abort();
}
