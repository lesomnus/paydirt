#![cfg(feature = "client")]
//! payday's statusless cases (`internal/apptest/cmd/statusless_test.go`), over
//! a connection to the served stack: a failure of the server's is answered
//! `internal` in words of its own and said once on the log with the method; a
//! status a caller acts on is answered as it is; a call cut by its deadline is
//! `DeadlineExceeded`; and a caller who leaves is no fault of the server's.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{
    ErrorCode,
    client::{ClientConfig, HttpClient},
};
use fleet::{
    proto::app::{RobotRef, RobotWatchRequest},
    router,
    services::app::RobotServiceClient,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_store::{Call, Scope};
use serde_json::json;
use std::{sync::Mutex, time::Duration};

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn heard(method: &str) -> Vec<String> {
    HEARD
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("level=ERROR") && l.contains(&format!("method={method} ")))
        .cloned()
        .collect()
}
/// Puts what the server logs where [`heard`] reads it, once for the binary.
fn listen() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned())));
}

#[tokio::test]
async fn a_failure_of_the_servers_is_answered_in_its_own_words_and_logged_once() {
    listen();
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let tenant = paydirt_test::id(1, 320);
    let hex: String = tenant.iter().map(|b| format!("{b:02x}")).collect();
    store
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    let robot = store
        .call(
            &Scope::Tenant(tenant.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":"arm-01"}),
            },
        )
        .unwrap();
    let db = Database::from_store(store, &json!({"member": hex}).to_string()).unwrap();
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(server.serve(router(db, "failures".into())));
    let config = || {
        ClientConfig::new(endpoint.parse().unwrap()).with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        )
    };
    let c = RobotServiceClient::new(HttpClient::plaintext_http2_only(), config());
    let named: RobotRef = serde_json::from_value(json!({"id":robot["id"]})).unwrap();
    let watched = || -> RobotWatchRequest {
        serde_json::from_value(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap()
    };

    // statusless_test.go:145: a status a caller acts on is answered as it is,
    // and is not the log's.
    let nobody: RobotRef =
        serde_json::from_value(json!({"id":STANDARD.encode(paydirt_test::id(4, 999))})).unwrap();
    let err = c.seal(nobody).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    assert_eq!(err.message.as_deref(), Some("Robot not found"));
    assert!(heard("/app.RobotService/Seal").is_empty());

    // statusless_test.go:157: a call cut by its deadline is DeadlineExceeded.
    let hurried = RobotServiceClient::new(
        HttpClient::plaintext_http2_only(),
        config().with_default_timeout(Duration::from_millis(300)),
    );
    let mut s = hurried.watch(watched()).await.unwrap();
    s.message().await.unwrap().expect("the first message");
    let err = loop {
        match s.message().await {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("the stream ended with no error"),
            Err(e) => break e,
        }
    };
    assert_eq!(err.code, ErrorCode::DeadlineExceeded, "{err:?}");

    // statusless_test.go:188: a caller who leaves while the server reads is
    // no fault of the server's: nothing is said at ERROR.
    let mut s = c.watch(watched()).await.unwrap();
    s.message().await.unwrap().expect("the first message");
    drop(s);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(heard("/app.RobotService/Watch").is_empty());

    // statusless_test.go:125 and :250: a stream whose first message went out
    // fails after it for a reason of the server's -- the table it reads is
    // gone -- and is answered `internal` in fixed words; the cause, which
    // names the table, is on the log once, with the method.
    let mut joint = c.joint().await.unwrap();
    joint.send(named.clone()).await.unwrap();
    joint.message().await.unwrap().expect("the first message");
    fixture.execute("DROP TABLE \"pd_app__Robot\"");
    joint.send(named.clone()).await.unwrap();
    let err = loop {
        match joint.message().await {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("the stream ended with no error"),
            Err(e) => break e,
        }
    };
    assert_eq!(err.code, ErrorCode::Internal, "{err:?}");
    assert_eq!(err.message.as_deref(), Some(paydirt_store::FAILED));
    let lines = heard("/app.RobotService/Joint");
    assert_eq!(lines.len(), 1, "said once: {lines:?}");
    assert!(
        lines[0].contains("pd_app__Robot"),
        "the cause is on the log: {}",
        lines[0]
    );

    // And a unary call the same.
    let err = c.seal(named.clone()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);
    assert_eq!(err.message.as_deref(), Some(paydirt_store::FAILED));
    assert_eq!(heard("/app.RobotService/Seal").len(), 1);

    task.abort();
    let _ = task.await;
}

/// payday's `watch.Next` and `watch.ErrBehind` (`watch/stream.go`): a Watch
/// takes every change already queued when it wakes and reads the rows once
/// for all of them, so a burst it could not read one change at a time does
/// not cut it off; and a stream that does fall behind is answered
/// ResourceExhausted in payday's words, as a status a caller acts on and not
/// a failure of the server's.
#[tokio::test]
async fn a_watch_takes_what_is_queued_and_one_that_fell_behind_is_told_to_ask_again() {
    use paydirt::watch::{BACKLOG, BEHIND, Broker, Change, Event, Memory};
    listen();
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let tenant = paydirt_test::id(1, 321);
    let hex: String = tenant.iter().map(|b| format!("{b:02x}")).collect();
    store
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    let robot = store
        .call(
            &Scope::Tenant(tenant.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":"arm-01"}),
            },
        )
        .unwrap();
    let broker = std::sync::Arc::new(Memory::default());
    let db = Database::from_store(store, &json!({"member": hex}).to_string())
        .unwrap()
        .allow_general_writes(true)
        .with_broker(Some(broker.clone()));
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(server.serve(router(db, "behind".into())));
    let c = RobotServiceClient::new(
        HttpClient::plaintext_http2_only(),
        ClientConfig::new(endpoint.parse().unwrap()).with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        ),
    );
    let watched = || -> RobotWatchRequest {
        serde_json::from_value(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap()
    };
    // A change about the robots that names no row: every Robot watch takes it.
    let touched = Event {
        method: "/app.RobotService/Patch".into(),
        changes: vec![Change {
            by: "/app.RobotService/Patch".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let aliases = |m: &fleet::proto::app::RobotWatchResponse| -> Vec<String> {
        m.items
            .iter()
            .filter_map(|i| i.value.as_option().map(|v| v.alias.clone()))
            .collect()
    };

    // Two bursts, each well short of the backlog, with the server given a
    // few turns of this one-thread runtime between them: what it took is
    // read, and the stream goes on to tell the change after them.
    let mut s = c.watch(watched()).await.unwrap();
    s.message().await.unwrap().expect("the snapshot");
    for _ in 0..2 {
        for _ in 0..BACKLOG - 8 {
            broker.publish(touched.clone()).await.unwrap();
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }
    let patch: fleet::proto::app::RobotPatchRequest = serde_json::from_value(
        json!({"ref":{"id":robot["id"]},"alias":"arm-02","dateUpdatedForce":true}),
    )
    .unwrap();
    c.patch(patch).await.unwrap();
    let seen = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let m = s.message().await.expect("the stream survived the bursts");
            let m = m.expect("the stream goes on").to_owned_message();
            if aliases(&m) == ["arm-02"] {
                break;
            }
        }
    })
    .await;
    assert!(seen.is_ok(), "the change after the bursts was told");
    drop(s);

    // More than the backlog at once, with no turn for the server to take
    // any: the stream is cut off, and told so as payday tells it.
    let mut s = c.watch(watched()).await.unwrap();
    s.message().await.unwrap().expect("the snapshot");
    for _ in 0..BACKLOG + 1 {
        broker.publish(touched.clone()).await.unwrap();
    }
    let err = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match s.message().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the stream ended with no error"),
                Err(e) => break e,
            }
        }
    })
    .await
    .expect("the stream was cut off");
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err:?}");
    assert_eq!(err.message.as_deref(), Some(BEHIND));
    assert!(
        heard("/app.RobotService/Watch").is_empty(),
        "falling behind is not the server's failure"
    );
    drop(s);

    // payday's watchRobotKeys: a watch that names its row by slug is resolved
    // to the row's key before it subscribes, so more than the backlog of
    // changes to other robots is none of its business, and the change to its
    // own row is told.
    let by_slug: RobotWatchRequest = serde_json::from_value(json!({"filters":[{"ref":{
        "slug":{"tenant":{"id":STANDARD.encode(tenant)},"alias":"arm-02"}
    }}]}))
    .unwrap();
    let mut s = c.watch(by_slug).await.unwrap();
    let first = s
        .message()
        .await
        .unwrap()
        .expect("the snapshot")
        .to_owned_message();
    assert_eq!(aliases(&first), ["arm-02"]);
    let elsewhere = Event {
        changes: vec![Change {
            key: paydirt::format_id(&paydirt_test::id(4, 321)).unwrap(),
            ..touched.changes[0].clone()
        }],
        ..touched.clone()
    };
    for _ in 0..BACKLOG + 1 {
        broker.publish(elsewhere.clone()).await.unwrap();
    }
    let patch: fleet::proto::app::RobotPatchRequest = serde_json::from_value(
        json!({"ref":{"id":robot["id"]},"alias":"arm-03","dateUpdatedForce":true}),
    )
    .unwrap();
    c.patch(patch).await.unwrap();
    let told = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let m = s.message().await.expect("other robots' changes left it be");
            let m = m.expect("the stream goes on").to_owned_message();
            if aliases(&m) == ["arm-03"] {
                break;
            }
        }
    })
    .await;
    assert!(told.is_ok(), "the change to the row it names was told");

    task.abort();
    let _ = task.await;
}
