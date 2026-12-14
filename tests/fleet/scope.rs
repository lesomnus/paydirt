#![cfg(feature = "client")]
//! payday's case of a token's scope (`internal/apptest/cmd/scope_test.go`): a
//! token may carry a word of the app's own -- its scope -- and the app's
//! handler reads it off the frame. Nothing here reads it, so what is shown is
//! only that it arrives, and that it is the token's: three tokens of one
//! person answer each its own, one after the other and at once.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::client::ClientConfig;
use fleet::{
    proto::app::RobotRef,
    router,
    services::app::RobotServiceClient,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_store::{Call, Scope};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
};

const SCOPES: [&str; 3] = ["cameras:01", "cameras:02", ""];

/// A store with the tenant and a robot in it, and the robot's ref.
fn robot(fixture: &paydirt_test::Fixture, tenant: [u8; 16]) -> (paydirt_store::Store, RobotRef) {
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    store
        .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
        .unwrap();
    let v = store
        .call(
            &Scope::Tenant(tenant.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":"arm-01"}),
            },
        )
        .unwrap();
    let r = serde_json::from_value(json!({"id": v["id"]})).unwrap();
    (store, r)
}

/// `db` served, and a client of it for each bearer token.
async fn serve(db: Database, tokens: &[String]) -> (Vec<RobotServiceClient<connectrpc::client::HttpClient>>, tokio::task::JoinHandle<()>) {
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let _ = server.serve(router(db, "scope".into())).await;
    });
    let clients = tokens
        .iter()
        .map(|t| {
            let config = ClientConfig::new(endpoint.parse().unwrap()).with_default_header(
                "authorization",
                http::HeaderValue::from_str(&format!("Bearer {t}")).unwrap(),
            );
            RobotServiceClient::new(connectrpc::client::HttpClient::plaintext_http2_only(), config)
        })
        .collect();
    (clients, task)
}

/// Each client held to its own scope: one after the other, twice round so
/// that the second of a person's tokens is asked after the first was, and
/// then all of them at once.
async fn each_its_own(clients: &[RobotServiceClient<connectrpc::client::HttpClient>], r: &RobotRef) {
    let ask = |c| async move {
        let c: &RobotServiceClient<connectrpc::client::HttpClient> = c;
        c.token_scope(r.clone()).await.map(|v| v.into_owned().scope.unwrap_or_default())
    };
    for _ in 0..2 {
        for (c, want) in clients.iter().zip(SCOPES) {
            assert_eq!(ask(c).await.unwrap(), want);
        }
    }
    let all = futures_util::future::join_all(clients.iter().map(ask)).await;
    for (got, want) in all.into_iter().zip(SCOPES) {
        assert_eq!(got.unwrap(), want, "at once");
    }
}

/// From the credentials the deployment configures: the tokens an app that
/// keeps its own has.
#[tokio::test]
async fn a_tokens_scope_is_what_its_handler_reads_from_the_configured_tokens() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, holder) = (paydirt_test::id(1, 340), paydirt_test::id(2, 341));
    let (store, r) = robot(&fixture, tenant);
    let tokens: Vec<String> = (0..SCOPES.len()).map(|i| format!("rk_{i}")).collect();
    let principals: HashMap<&String, Value> = tokens
        .iter()
        .zip(SCOPES)
        .map(|(t, s)| (t, json!({"tenant":hex::encode(tenant),"actor":hex::encode(holder),"scope":s})))
        .collect();
    let db = Database::from_store(store, &serde_json::to_string(&principals).unwrap()).unwrap();
    let (clients, task) = serve(db, &tokens).await;
    each_its_own(&clients, &r).await;
    task.abort();
}

/// The identity store in front of the app, as far as a token goes: it
/// answers `Introspect` for each token it minted, with its scope.
fn identity_store(tenant: [u8; 16], holder: [u8; 16], tokens: HashMap<String, &'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { return };
            let mut r = BufReader::new(conn.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    length = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            r.read_exact(&mut body).unwrap();
            let asked: Value = serde_json::from_slice(&body).unwrap();
            let (status, answer) = match tokens.get(asked["token"].as_str().unwrap_or_default()) {
                Some(scope) => (
                    "200 OK",
                    json!({
                        "id": STANDARD.encode(holder),
                        "tenantId": STANDARD.encode(tenant),
                        "grant": {"anyTenant": true, "anySet": true, "anyAction": true},
                        "scope": scope,
                    }),
                ),
                None => ("404 Not Found", json!({"code":"not_found","message":"no such token"})),
            };
            let answer = answer.to_string();
            let _ = write!(
                conn,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            );
        }
    });
    url
}

/// And from a store in another process, asked by `Introspect`: what an app
/// in front of an identity store has.
#[tokio::test]
async fn a_tokens_scope_is_what_its_handler_reads_from_a_store_asked_by_introspect() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, holder) = (paydirt_test::id(1, 342), paydirt_test::id(2, 343));
    let (store, r) = robot(&fixture, tenant);
    let tokens: Vec<String> = (0..SCOPES.len()).map(|i| format!("rk_remote_{i}")).collect();
    let url = identity_store(tenant, holder, tokens.iter().cloned().zip(SCOPES).collect());
    // SAFETY: set once, before the server that reads it is made, and read by
    // no other test.
    unsafe { std::env::set_var("FLEET_SCOPE_INTROSPECTION", "application-credential") };
    let config: paydirt_server::authentication::Config = serde_json::from_value(json!({
        "introspection": {"url": url, "bearer_env": "FLEET_SCOPE_INTROSPECTION"},
        "bindings": {
            format!("remote:{}/{}", hex::encode(tenant), hex::encode(holder)):
                {"tenant": hex::encode(tenant), "actor": hex::encode(holder)},
        },
    }))
    .unwrap();
    let db = Database::from_store(store, "{}").unwrap().with_authentication(config).unwrap();
    let (clients, task) = serve(db, &tokens).await;
    each_its_own(&clients, &r).await;
    task.abort();
}
