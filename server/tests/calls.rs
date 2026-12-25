//! What the listener makes of a request before and after a handler has it: a
//! handler that panics (payday's `grpcx/recover_test.go`), which requests are
//! calls beside a page, and a method an app's own route does not take
//! (`web/web_test.go`).
use axum::routing::{any, post};
use buffa_types::google::protobuf::{Empty, EmptyView};
use connectrpc::{
    ErrorCode, Protocol, Response, Router,
    client::{CallOptions, ClientConfig, HttpClient, call_server_stream, call_unary},
    handler_fn, streaming_handler_fn,
};
use futures_util::{StreamExt, stream};
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving, page};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};

static SAID: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn hear() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|l| SAID.lock().unwrap().push(l.to_owned())));
}
/// The lines said of a panic in `method`.
fn said(method: &str) -> Vec<String> {
    let of = format!("panic ({method})");
    let said = SAID.lock().unwrap();
    said.iter().filter(|l| l.contains(&of)).cloned().collect()
}

/// A server of `router` and an app's own `routes`, for as long as the test.
async fn served(router: Router, routes: axum::Router, spec: Serving) -> String {
    let host = Host::bind_with_routes("127.0.0.1:0".parse().unwrap(), spec, "", router, routes)
        .await
        .unwrap();
    let at = host.local_addr().unwrap().to_string();
    tokio::spawn(
        Workers::default().run(Lease::Local, std::future::pending(), |stop| async move {
            host.serve(stop).await.map_err(|e| e.to_string())
        }),
    );
    at
}

fn unchunked(mut b: &[u8]) -> Vec<u8> {
    let mut all = Vec::new();
    while let Some(at) = b.windows(2).position(|w| w == b"\r\n") {
        let n = usize::from_str_radix(std::str::from_utf8(&b[..at]).unwrap(), 16).unwrap();
        all.extend_from_slice(&b[at + 2..at + 2 + n]);
        b = &b[at + 4 + n..];
    }
    all
}

/// One HTTP/1.1 connection, kept.
struct Wire(TcpStream);
struct Got {
    status: u16,
    head: String,
    body: String,
}
impl Wire {
    async fn to(at: &str) -> Self {
        Self(TcpStream::connect(at).await.unwrap())
    }
    /// What `path` answers here, or `None` where the connection was closed
    /// before it answered.
    async fn ask(&mut self, method: &str, path: &str, headers: &str, body: &[u8]) -> Option<Got> {
        let head = format!(
            "{method} {path} HTTP/1.1\r\nhost: app.test\r\ncontent-length: {}\r\n{headers}\r\n",
            body.len()
        );
        self.0.write_all(head.as_bytes()).await.ok()?;
        self.0.write_all(body).await.ok()?;
        let mut all = Vec::new();
        loop {
            let n = self.0.read_buf(&mut all).await.ok()?;
            if n == 0 {
                return None;
            }
            let Some(at) = all.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8(all[..at].to_vec()).unwrap();
            let body = &all[at + 4..];
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .map(|n| n.parse::<usize>().unwrap());
            let whole = match length {
                Some(n) => body.len() >= n,
                None => body.ends_with(b"0\r\n\r\n"),
            };
            if whole {
                let status = head.split(' ').nth(1).unwrap().parse().unwrap();
                let body = match length {
                    Some(_) => body.to_vec(),
                    None => unchunked(body),
                };
                let body = String::from_utf8_lossy(&body).into_owned();
                return Some(Got { status, head, body });
            }
        }
    }
}
const CALL: &str = "content-type: application/json\r\nconnect-protocol-version: 1\r\n";
const STREAM: &str = "content-type: application/connect+json\r\n";

/// A call that answers, one that panics, a stream that panics as it is opened
/// and one that does after a message; and a stream that waits for `go`.
fn service(go: Arc<Notify>) -> Router {
    fn boom() -> Empty {
        panic!("the secret of the panic")
    }
    Router::new()
        .route(
            "unit.Calls",
            "Get",
            handler_fn(|_, v: Empty| async move { Response::ok(v) }),
        )
        .route(
            "unit.Calls",
            "Boom",
            handler_fn(|_, _: Empty| async move { Response::ok(boom()) }),
        )
        .route(
            "unit.Calls",
            "Crash",
            handler_fn(|_, _: Empty| async move { Response::ok(boom()) }),
        )
        .route_server_stream(
            "unit.Calls",
            "Open",
            streaming_handler_fn(|_, _: Empty| async move {
                let first = boom();
                Response::stream_ok(stream::iter([Ok(first)]))
            }),
        )
        .route_server_stream(
            "unit.Calls",
            "Late",
            streaming_handler_fn(|_, _: Empty| async move {
                Response::stream_ok(stream::iter(0..3).map(|n| match n {
                    0 => Ok(Empty::default()),
                    _ => Ok(boom()),
                }))
            }),
        )
        .route_server_stream(
            "unit.Calls",
            "Wait",
            streaming_handler_fn(move |_, _: Empty| {
                let go = go.clone();
                async move {
                    let last = stream::once(async move {
                        go.notified().await;
                        Ok(Empty::default())
                    });
                    Response::stream_ok(stream::iter([Ok(Empty::default())]).chain(last))
                }
            }),
        )
}

/// payday's TestRecoverUnary and TestRecoverStream, over a connection: the
/// caller is told `internal` and nothing of the panic, the log is told once,
/// and the same connection serves the next call.
#[tokio::test]
async fn a_call_that_panics_is_answered_and_its_connection_serves_the_next() {
    hear();
    let at = served(
        service(Default::default()),
        Default::default(),
        Serving::default(),
    )
    .await;
    let mut c = Wire::to(&at).await;

    let got = c.ask("POST", "/unit.Calls/Boom", CALL, b"{}").await;
    let got = got.expect("the call was answered");
    assert_eq!(got.status, 500);
    let told: serde_json::Value = serde_json::from_str(&got.body).unwrap();
    assert_eq!(
        told,
        serde_json::json!({"code":"internal","message":"internal error"})
    );
    let next = c.ask("POST", "/unit.Calls/Get", CALL, b"{}").await;
    assert_eq!(next.expect("the connection was kept").status, 200);

    for path in ["/unit.Calls/Open", "/unit.Calls/Late"] {
        let got = c.ask("POST", path, STREAM, b"\0\0\0\0\x02{}").await;
        let got = got.expect("the stream ended as a stream does");
        assert_eq!(got.status, 200, "{path}");
        assert!(got.body.contains(r#""code":"internal""#), "{}", got.body);
        assert!(!got.body.contains("secret"), "{}", got.body);
        let next = c.ask("POST", "/unit.Calls/Get", CALL, b"{}").await;
        assert_eq!(next.expect("the connection was kept").status, 200, "{path}");
    }

    for path in ["/unit.Calls/Boom", "/unit.Calls/Open", "/unit.Calls/Late"] {
        let lines = said(path);
        assert_eq!(lines.len(), 1, "said once: {lines:?}");
        assert!(lines[0].contains("the secret of the panic"), "{lines:?}");
    }
}

/// And on one HTTP/2 connection, a stream another caller has open goes on.
#[tokio::test]
async fn a_call_that_panics_leaves_what_shares_its_connection() {
    for protocol in [Protocol::Grpc, Protocol::GrpcWeb, Protocol::Connect] {
        let go = Arc::new(Notify::new());
        let at = served(service(go.clone()), Default::default(), Serving::default()).await;
        let c = HttpClient::plaintext_http2_only();
        let config =
            ClientConfig::new(format!("http://{at}").parse().unwrap()).with_protocol(protocol);
        let (empty, options) = (Empty::default, CallOptions::default);
        let mut open = call_server_stream::<_, _, EmptyView<'static>>(
            &c,
            &config,
            "unit.Calls",
            "Wait",
            empty(),
            options(),
        )
        .await
        .unwrap();
        open.message().await.unwrap().expect("the first message");

        let err = call_unary::<_, _, EmptyView<'static>>(
            &c,
            &config,
            "unit.Calls",
            "Crash",
            empty(),
            options(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal, "{protocol:?}: {err:?}");
        assert_eq!(
            err.message.as_deref(),
            Some("internal error"),
            "{protocol:?}"
        );
        go.notify_one();
        let next = open.message().await.unwrap();
        assert!(next.is_some(), "{protocol:?}: the stream beside it was cut");
        call_unary::<_, _, EmptyView<'static>>(
            &c,
            &config,
            "unit.Calls",
            "Get",
            empty(),
            options(),
        )
        .await
        .unwrap();
    }
}

/// payday's TestWhatNoRouteTakesIsJson: a method a route of the app's does not
/// take is said in the JSON every other failure is, and what the route itself
/// answers, a 405 among it, is the route's.
#[tokio::test]
async fn a_method_an_apps_route_does_not_take_is_json() {
    use axum::http::StatusCode;
    let routes = axum::Router::new()
        .route(
            "/login",
            post(|| async { (StatusCode::UNAUTHORIZED, "the app's own words") }),
        )
        .route("/both", post(|| async {}).get(|| async {}))
        .route("/own", any(|| async { StatusCode::METHOD_NOT_ALLOWED }));
    let at = served(service(Default::default()), routes, Serving::default()).await;
    let mut c = Wire::to(&at).await;
    for (method, path, takes) in [
        ("GET", "/login", "POST"),
        ("PUT", "/both", "POST, GET, HEAD"),
    ] {
        let got = c.ask(method, path, "", b"").await.unwrap();
        assert_eq!(got.status, 405, "{path}");
        assert!(
            got.head.contains("content-type: application/json"),
            "{}",
            got.head
        );
        assert!(got.head.contains("allow: "), "{}", got.head);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&got.body).unwrap_or_default(),
            serde_json::json!({
                "code": "unimplemented",
                "message": format!("{path} does not take {method}; it takes {takes}"),
            }),
            "{:?}",
            got.body
        );
    }
    let own = c.ask("POST", "/login", "", b"").await.unwrap();
    assert_eq!(
        (own.status, own.body.as_str()),
        (401, "the app's own words")
    );
    let own = c.ask("GET", "/own", "", b"").await.unwrap();
    assert_eq!((own.status, own.body.as_str()), (405, ""));
}

/// payday's TestAPageMayRouteOnAnythingIncludingAServiceName and
/// TestACallThatSaysNothingGetsTheApp: beside a page, a request is a call that
/// is addressed to a service and says it is a call.
#[tokio::test]
async fn beside_a_page_a_call_says_that_it_is_one() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("index.html"), "the page").unwrap();
    let page: page::Config =
        serde_json::from_value(serde_json::json!({"dir": tmp.path()})).unwrap();
    let spec = Serving {
        page: Some(page),
        ..Default::default()
    };
    let at = served(service(Default::default()), Default::default(), spec).await;
    let mut c = Wire::to(&at).await;
    let get = "/unit.Calls/Get";

    let got = c.ask("GET", get, "", b"").await.unwrap();
    assert_eq!((got.status, got.body.as_str()), (200, "the page"));
    let silent = "content-type: application/json\r\n";
    let got = c.ask("POST", get, silent, b"{}").await.unwrap();
    assert_eq!(got.status, 405, "{}", got.body);
    assert!(got.body.contains("it takes GET, HEAD"), "{}", got.body);

    // The page does not read what it refuses, which ends that connection.
    let mut c = Wire::to(&at).await;
    let got = c.ask("POST", get, CALL, b"{}").await.unwrap();
    assert_eq!((got.status, got.body.as_str()), (200, "{}"));
    let empty = b"\0\0\0\0\0";
    for (path, kind) in [
        ("/unit.Calls/Wait", "application/connect+proto"),
        (get, "application/grpc-web+proto"),
    ] {
        // The stream stays open: its head is what is asked about.
        let mut c = TcpStream::connect(&at).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nhost: a\r\ncontent-type: {kind}\r\ncontent-length: 5\r\n\r\n"
        );
        c.write_all(head.as_bytes()).await.unwrap();
        c.write_all(empty).await.unwrap();
        let mut b = [0; 512];
        let n = c.read(&mut b).await.unwrap();
        let head = String::from_utf8_lossy(&b[..n]).into_owned();
        assert!(head.contains(&format!("content-type: {kind}")), "{head}");
    }
    let asked = format!("{get}?connect=v1&encoding=json&message=%7B%7D");
    let got = c.ask("GET", &asked, "", b"").await.unwrap();
    assert_ne!(got.body, "the page", "a Connect GET is a call");
}

/// Where no page is served nothing else is at a service's name, and a request
/// by hand that does not say it is a call is served as one. payday answers it
/// 404 (README, "Probes, a stop, reflection and the page").
#[tokio::test]
async fn with_no_page_a_call_need_not_say_so() {
    let at = served(
        service(Default::default()),
        Default::default(),
        Serving::default(),
    )
    .await;
    let silent = "content-type: application/json\r\n";
    let got = Wire::to(&at)
        .await
        .ask("POST", "/unit.Calls/Get", silent, b"{}")
        .await
        .unwrap();
    assert_eq!((got.status, got.body.as_str()), (200, "{}"));
}
