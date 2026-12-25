#![cfg(feature = "client")]
//! payday's `grpcx/recover_test.go`, over a connection to the served stack: a
//! call that panics, in the app's code or in the store's thread, is answered
//! `internal` in words of the server's own and said once on the log; what it
//! wrote before is not kept, and the same connection serves the next call.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{
    ErrorCode, Protocol,
    client::{ClientConfig, HttpClient},
};
use fleet::{
    proto::app::{RobotGetRequest, RobotRenamePairRequest},
    router,
    services::app::RobotServiceClient,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_server::{Serving, axum, connect_service};
use paydirt_store::{Call, Packet, Scope};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI32, Ordering},
};

const PAIR: &str = "/app.RobotService/RenamePair";

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// What the log said that holds `mark`, and no longer does.
fn heard(mark: &str) -> Vec<String> {
    let mut all = HEARD.lock().unwrap();
    let (said, rest) = std::mem::take(&mut *all).into_iter().partition(|l| l.contains(mark));
    *all = rest;
    said
}

#[tokio::test]
async fn a_panic_fails_its_call_and_the_connection_serves_the_next() {
    paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned()));
    let fixture = paydirt_test::Fixture::new().unwrap();
    // How many more patches the store takes before one panics.
    let patches = Arc::new(AtomicI32::new(i32::MAX));
    let left = patches.clone();
    let mut store = fixture.store(MODEL, POLICIES).unwrap().with_tap(Arc::new(move |p| {
        let (Packet::Call { call, .. } | Packet::Decided { call, .. }) = p else {
            return;
        };
        if call.method == "Patch" && left.fetch_sub(1, Ordering::SeqCst) == 0 {
            panic!("the store's thread panics")
        }
    }));
    let tenant = paydirt_test::id(1, 390);
    let within = json!({"id": STANDARD.encode(tenant)});
    store
        .seed(vec![("app.Tenant".into(), json!({"id": within["id"], "alias": "acme"}))])
        .unwrap();
    let mut robot = |alias: &str| -> Value {
        let call = Call {
            entity: "app.Robot".into(),
            method: "Add".into(),
            request: json!({"tenant": within, "alias": alias}),
        };
        json!({"id": store.call(&Scope::Tenant(tenant.to_vec()), call).unwrap()["id"]})
    };
    let (first, second) = (robot("first"), robot("second"));
    let armed = Arc::new(Mutex::new(false));
    let trap = armed.clone();
    let db = Database::from_store(store, &json!({"member": hex::encode(tenant)}).to_string())
        .unwrap()
        .with_tenant_policy(move |_, action| {
            let armed = std::mem::take(&mut *trap.lock().unwrap());
            if armed && action == PAIR {
                panic!("the app's policy panics")
            }
            Ok(None)
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let service = connect_service(Arc::new(router(db, "panics".into())), &Serving::default());
    tokio::spawn(async move { axum::serve(listener, service.unwrap()).await });

    for protocol in [Protocol::Connect, Protocol::Grpc, Protocol::GrpcWeb] {
        let config = ClientConfig::new(endpoint.parse().unwrap())
            .with_protocol(protocol)
            .with_default_header(
                "authorization",
                http::HeaderValue::from_static("Bearer member"),
            );
        // One connection, which every call here goes on.
        let c = RobotServiceClient::new(HttpClient::plaintext_http2_only(), config);
        let pair = || -> RobotRenamePairRequest {
            let ask = json!({"first": first, "second": second, "firstAlias": "one", "secondAlias": "two"});
            serde_json::from_value(ask).unwrap()
        };
        let alias = async |of: &Value| {
            let ask: RobotGetRequest = serde_json::from_value(json!({"ref": of})).unwrap();
            c.get(ask).await.expect("the next call is served").into_owned().alias
        };

        // In the app's own code, before the call has a transaction.
        *armed.lock().unwrap() = true;
        let err = c.rename_pair(pair()).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal, "{protocol:?}: {err:?}");
        assert_eq!(err.message.as_deref(), Some("internal error"), "{protocol:?}");
        let lines = heard("the app's policy panics");
        assert_eq!(lines.len(), 1, "said once: {lines:?}");
        assert!(lines[0].contains(PAIR), "{lines:?}");
        assert_eq!(alias(&first).await, "first");

        // In the store's thread, at the second of the call's two writes.
        patches.store(1, Ordering::SeqCst);
        let err = c.rename_pair(pair()).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal, "{protocol:?}: {err:?}");
        assert_eq!(err.message.as_deref(), Some(paydirt_store::FAILED), "{protocol:?}");
        let lines = heard("the store's thread panics");
        assert_eq!(lines.len(), 1, "said once: {lines:?}");
        assert!(lines[0].contains(PAIR), "{lines:?}");
        patches.store(i32::MAX, Ordering::SeqCst);
        assert_eq!(alias(&first).await, "first", "the first write went with it");
        assert_eq!(alias(&second).await, "second");
    }
}
