//! payday's rules of a call over HTTP that nothing else here asks: what makes
//! a request a call (`web/csrf_test.go`), what an answer carries
//! (`web/forward_test.go`), how a body too long is told (`web/limit_test.go`),
//! the status a code has (`web/status_test.go`) and an app's own route
//! (`web/web_test.go`).
use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use buffa_types::Empty;
use connectrpc::{
    ConnectError, ErrorCode, Response, Router, ServiceStream, handler_fn, streaming_handler_fn,
};
use futures_util::StreamExt;
use paydirt::refusal::{Reason, reason_of};
use paydirt_server::{Host, Serving, connect_service, webcall};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tower::ServiceExt;

/// `Echo` answers a call and `Count` sends two messages, each with a header
/// and a trailer; and how many were called.
fn samples() -> (Router, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let (echo, count) = (calls.clone(), calls.clone());
    let router = Router::new()
        .route(
            "unit.Samples",
            "Echo",
            handler_fn(move |_, v: Empty| {
                echo.fetch_add(1, Ordering::SeqCst);
                async move {
                    Ok(Response::new(v)
                        .with_header("x-head", "h")
                        .with_trailer("x-tail", "t"))
                }
            }),
        )
        .route_server_stream(
            "unit.Samples",
            "Count",
            streaming_handler_fn(move |_, v: Empty| {
                count.fetch_add(1, Ordering::SeqCst);
                async move {
                    let sent: ServiceStream<Empty> =
                        futures_util::stream::iter([Ok(v.clone()), Ok(v)]).boxed();
                    Ok(Response::new(sent)
                        .with_header("x-head", "h")
                        .with_trailer("x-tail", "t"))
                }
            }),
        );
    (router, calls)
}
fn served(spec: &Serving) -> (axum::Router, Arc<AtomicUsize>) {
    let (router, calls) = samples();
    (connect_service(Arc::new(router), spec).unwrap(), calls)
}

struct Got {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}
impl Got {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|v| v.to_str().unwrap())
    }
}
/// A call to `method` of the samples, as `kind`.
async fn post(
    app: &axum::Router,
    method: &str,
    kind: &str,
    headers: &[(&str, &str)],
    body: impl Into<Body>,
) -> Got {
    let mut req = Request::post(format!("/unit.Samples/{method}"))
        .header(header::CONTENT_TYPE, kind)
        .header("connect-protocol-version", "1");
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let res = app.clone().oneshot(req.body(body.into()).unwrap()).await;
    let (parts, body) = res.unwrap().into_parts();
    Got {
        status: parts.status,
        headers: parts.headers,
        body: to_bytes(body, 1 << 20).await.unwrap().to_vec(),
    }
}
fn framed(message: &[u8]) -> Vec<u8> {
    let mut b = vec![0];
    b.extend((message.len() as u32).to_be_bytes());
    b.extend(message);
    b
}
/// Every envelope of `b`: its flags and what it holds.
fn frames(mut b: &[u8]) -> Vec<(u8, &[u8])> {
    let mut all = Vec::new();
    while !b.is_empty() {
        let n = u32::from_be_bytes(b[1..5].try_into().unwrap()) as usize;
        all.push((b[0], &b[5..5 + n]));
        b = &b[5 + n..];
    }
    all
}

/// payday's TestNoCallIsOneAPageMaySendUnasked: what a page of another site
/// may send with no preflight -- `GET`, `HEAD` and `POST`, and a form's three
/// content types -- reaches no handler. That the preflight is answered no is
/// `an_origin_nobody_named_gets_nothing` (cors.rs).
#[tokio::test]
async fn no_call_is_one_a_page_may_send_unasked() {
    let (app, calls) = served(&Serving::default());
    for method in [Method::POST, Method::GET, Method::HEAD] {
        for query in [
            "",
            "?connect=v1",
            "?connect=v1&encoding=json&message=%7B%7D",
        ] {
            for kind in [
                "",
                "text/plain",
                "text/plain;charset=UTF-8",
                "text/plain; application/grpc-web+proto",
                "application/x-www-form-urlencoded",
                "multipart/form-data; boundary=x",
            ] {
                let mut req = Request::builder()
                    .method(method.clone())
                    .uri(format!("/unit.Samples/Echo{query}"))
                    .header(header::ORIGIN, "https://elsewhere.example")
                    .header(header::COOKIE, "__Host-pd_session=a-key")
                    .header(header::ACCEPT, "application/connect+json")
                    .header(header::ACCEPT_LANGUAGE, "connect")
                    .header(header::CONTENT_LANGUAGE, "en");
                if !kind.is_empty() {
                    req = req.header(header::CONTENT_TYPE, kind);
                }
                let res = app
                    .clone()
                    .oneshot(req.body(Body::from("{}")).unwrap())
                    .await
                    .unwrap();
                let what = format!("{method}{query} as {kind:?}");
                assert!(!res.status().is_success(), "{what}: {}", res.status());
                assert_eq!(calls.load(Ordering::SeqCst), 0, "{what} was a call");
            }
        }
    }
    // The same as a call is one: what was asked above is the sign, and not
    // the address.
    let got = post(&app, "Echo", "application/json", &[], "{}").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// payday's TestWhatTheHandlerSetsIsTheResponses: a header and a trailer of
/// the handler's are where each protocol has them.
#[tokio::test]
async fn what_the_handler_sets_is_the_responses() {
    let (app, _) = served(&Serving::default());
    let got = post(&app, "Echo", "application/json", &[], "{}").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.header("x-head"), Some("h"));
    assert_eq!(got.header("trailer-x-tail"), Some("t"));

    let kind = "application/connect+json";
    let got = post(&app, "Count", kind, &[], framed(b"{}")).await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.header("x-head"), Some("h"));
    let all = frames(&got.body);
    assert_eq!(
        all.iter().map(|(f, _)| *f).collect::<Vec<_>>(),
        [0, 0, 2],
        "two messages and the end"
    );
    let end: serde_json::Value = serde_json::from_slice(all[2].1).unwrap();
    assert!(end.get("error").is_none(), "{end}");
    let tail: Vec<_> = end["metadata"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case("x-tail"))
        .map(|(_, v)| v.clone())
        .collect();
    assert_eq!(tail, [serde_json::json!(["t"])], "{end}");

    let kind = "application/grpc-web+proto";
    let got = post(&app, "Echo", kind, &[], framed(b"")).await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.header("x-head"), Some("h"));
    let all = frames(&got.body);
    let (flags, last) = all.last().unwrap();
    assert_eq!(flags & 0x80, 0x80, "the trailers come last");
    let last = std::str::from_utf8(last).unwrap().to_lowercase();
    let lines: Vec<_> = last
        .lines()
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k, v.trim()))
        .collect();
    for want in [("grpc-status", "0"), ("x-tail", "t")] {
        assert!(lines.contains(&want), "{last}");
    }
}

/// payday's TestAnAnswerIsAsItWasAsked: nothing is compressed on the way out,
/// whatever a client accepts, and a compressed request is refused and not
/// read.
#[tokio::test]
async fn an_answer_is_not_compressed_and_a_compressed_request_is_refused() {
    let (app, calls) = served(&Serving::default());
    let gzip = [("accept-encoding", "gzip")];
    let got = post(&app, "Echo", "application/json", &gzip, "{}").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.header("content-encoding"), None);
    assert_eq!(got.body, b"{}");

    let gzip = [("connect-accept-encoding", "gzip")];
    let kind = "application/connect+json";
    let got = post(&app, "Count", kind, &gzip, framed(b"{}")).await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.header("connect-content-encoding"), None);
    assert_eq!(frames(&got.body)[0], (0, &b"{}"[..]), "as it was written");

    let before = calls.load(Ordering::SeqCst);
    let gzip = [("content-encoding", "gzip")];
    for kind in ["application/json", "application/proto"] {
        let got = post(&app, "Echo", kind, &gzip, &b"\x1f\x8b"[..]).await;
        assert!(!got.status.is_success(), "{kind}: {}", got.status);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        before,
        "the handler was called"
    );
}

/// What this server takes in the tests of its limit, as payday's.
const LIMIT: usize = 1 << 20;
fn limited() -> Serving {
    Serving {
        max_message_bytes: Some(LIMIT),
        ..Default::default()
    }
}
/// The JSON of a message of no bytes, with whitespace after it to `size`.
fn padded(size: usize) -> Vec<u8> {
    let mut b = b"{}".to_vec();
    b.resize(size, b' ');
    b
}
/// The one sentence of a message too large, with the reason beside it.
fn is_too_large(err: &ConnectError, what: &str) {
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{what}: {err:?}");
    assert_eq!(reason_of(err), Some(Reason::TooLarge), "{what}: {err:?}");
    let words = format!("the request is larger than this server takes, {LIMIT} bytes");
    assert_eq!(err.message.as_deref(), Some(&*words), "{what}");
}

/// payday's TestAJsonBodyIsMeasuredAsItArrives: a JSON body over the limit is
/// refused though the message it spells is of no bytes.
#[tokio::test]
async fn a_json_body_is_measured_as_it_arrives() {
    let (app, calls) = served(&limited());
    let got = post(&app, "Echo", "application/json", &[], padded(LIMIT + 1)).await;
    assert_eq!(got.status, StatusCode::PAYLOAD_TOO_LARGE);
    is_too_large(&serde_json::from_slice(&got.body).unwrap(), "a call");

    let kind = "application/connect+json";
    let got = post(&app, "Count", kind, &[], framed(&padded(LIMIT + 1))).await;
    let all = frames(&got.body);
    assert_eq!((all.len(), all[0].0), (1, 2), "no message, and the end");
    let end: serde_json::Value = serde_json::from_slice(all[0].1).unwrap();
    let err = serde_json::from_value(end["error"].clone()).unwrap();
    is_too_large(&err, "a stream");
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let got = post(&app, "Echo", "application/json", &[], padded(LIMIT)).await;
    assert_eq!(got.status, StatusCode::OK, "one of the limit is taken");
}

/// A server on a port, with `app` the routes of its own.
async fn hosted(spec: Serving, app: axum::Router) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let (router, calls) = samples();
    let host = Host::bind_with_routes("127.0.0.1:0".parse().unwrap(), spec, "", router, app)
        .await
        .unwrap();
    let at = host.local_addr().unwrap();
    tokio::spawn(paydirt::spin::Workers::default().run(
        paydirt::spin::Lease::Local,
        std::future::pending(),
        |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));
    (at, calls)
}

/// The answer to a call whose body a client goes on sending until it is sent
/// or cannot be, reading beside it, as a browser does. An error is what the
/// connection ended with before the answer was whole.
async fn sending(
    at: std::net::SocketAddr,
    kind: &str,
    body: Arc<Vec<u8>>,
) -> std::io::Result<(u16, Vec<u8>)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut r, mut w) = tokio::net::TcpStream::connect(at).await?.into_split();
    let head = format!(
        "POST /unit.Samples/Echo HTTP/1.1\r\nhost: {at}\r\ncontent-type: {kind}\r\nconnect-protocol-version: 1\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    let sent = tokio::spawn(async move {
        w.write_all(head.as_bytes()).await?;
        w.write_all(&body).await?;
        Ok::<_, std::io::Error>(w)
    });
    let mut all = Vec::new();
    let answer = loop {
        if let Some(at) = all.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&all[..at]).to_lowercase();
            let length: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .expect("an answer of a length")
                .parse()
                .unwrap();
            if all.len() >= at + 4 + length {
                let status = head.split(' ').nth(1).unwrap().parse().unwrap();
                break (status, all[at + 4..].to_vec());
            }
        }
        if r.read_buf(&mut all).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
    };
    let _ = sent.await.unwrap();
    Ok(answer)
}

/// payday's TestABodyALittleOverTheLimitIsToldSo: a body of a byte and of a
/// mebibyte over the limit is told so every time. The refusal reaches a caller
/// who is still sending, and the connection is not reset under it.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_a_little_over_the_limit_is_told_so() {
    let (at, calls) = hosted(limited(), axum::Router::new()).await;
    let mut lost = Vec::new();
    for kind in ["application/json", "application/proto"] {
        for size in [LIMIT + 1, LIMIT + (1 << 20)] {
            let body = Arc::new(padded(size));
            for i in 0..50 {
                let what = format!("{kind} of {size} bytes, call {i}");
                let told =
                    tokio::time::timeout(Duration::from_secs(20), sending(at, kind, body.clone()));
                match told.await.unwrap_or_else(|_| panic!("{what}: no answer")) {
                    Err(e) => lost.push(format!("{what}: {e}")),
                    Ok((status, body)) => {
                        assert_eq!(status, 413, "{what}");
                        is_too_large(&serde_json::from_slice(&body).unwrap(), &what);
                    }
                }
            }
        }
    }
    assert!(
        lost.is_empty(),
        "{} of 200 calls were not told: {}",
        lost.len(),
        lost.join("\n")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// The table of payday's docs/guide/errors.md, which
/// `the_statuses_and_the_reasons_are_the_guides` reads the guide against.
const STATUSES: &[(ErrorCode, u16)] = &[
    (ErrorCode::Canceled, 499),
    (ErrorCode::Unknown, 500),
    (ErrorCode::InvalidArgument, 400),
    (ErrorCode::DeadlineExceeded, 504),
    (ErrorCode::NotFound, 404),
    (ErrorCode::AlreadyExists, 409),
    (ErrorCode::PermissionDenied, 403),
    (ErrorCode::ResourceExhausted, 429),
    (ErrorCode::FailedPrecondition, 400),
    (ErrorCode::Aborted, 409),
    (ErrorCode::OutOfRange, 400),
    (ErrorCode::Unimplemented, 501),
    (ErrorCode::Internal, 500),
    (ErrorCode::Unavailable, 503),
    (ErrorCode::DataLoss, 500),
    (ErrorCode::Unauthenticated, 401),
];

/// payday's TestACodeIsTheStatusTheGuideSays: of a call, and of an app's own
/// route that refuses with one.
#[tokio::test]
async fn a_code_is_the_status_the_guide_says() {
    assert_eq!(STATUSES.len(), 16);
    for &(code, want) in STATUSES {
        let err = ConnectError::new(code, "no");
        let told = err.clone();
        let router = Router::new().route(
            "unit.Samples",
            "Echo",
            handler_fn(move |_, _: Empty| {
                let err = told.clone();
                async move { Err::<Response<Empty>, _>(err) }
            }),
        );
        let app = connect_service(Arc::new(router), &Serving::default()).unwrap();
        let call = post(&app, "Echo", "application/json", &[], "{}").await;
        let route = webcall::refuse(err, &HeaderMap::new());
        let status = route.status();
        let body = to_bytes(route.into_body(), 1 << 20).await.unwrap();
        for (what, status, body) in [
            ("a call", call.status, &call.body[..]),
            ("a route", status, &body[..]),
        ] {
            assert_eq!(status.as_u16(), want, "{what}: {code:?}");
            let said: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(
                said,
                serde_json::json!({"code":code.as_str(),"message":"no"}),
                "{what}"
            );
        }
    }
}

/// payday's TestAnAppsOwnRouteIsNotACallHoweverItIsAsked.
#[tokio::test]
async fn an_apps_own_route_is_not_a_call_however_it_is_asked() {
    let app = axum::Router::new().route(
        "/session",
        axum::routing::post(|| async { StatusCode::NO_CONTENT }),
    );
    let (at, _) = hosted(Serving::default(), app).await;
    for (what, headers) in [
        ("plain", &[("content-type", "application/json")][..]),
        (
            "with Connect's header",
            &[
                ("content-type", "application/json"),
                ("connect-protocol-version", "1"),
            ],
        ),
        (
            "with gRPC-Web's content type",
            &[("content-type", "application/grpc-web+proto")],
        ),
    ] {
        let mut req = reqwest::Client::new()
            .post(format!("http://{at}/session"))
            .body("{}");
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        assert_eq!(req.send().await.unwrap().status().as_u16(), 204, "{what}");
    }
}

/// payday's TestTheListIsOneList and the table TestACodeIsTheStatusTheGuideSays
/// reads: the reasons this server refuses for are the ones of the page package
/// and the guide of the pinned payday checkout, with the same codes, and the
/// status of each code is the guide's.
#[test]
#[ignore = "reads the pinned payday's guide and page package: PAYDAY_CHECKOUT"]
fn the_statuses_and_the_reasons_are_the_guides() {
    let checkout = std::env::var_os("PAYDAY_CHECKOUT")
        .expect("PAYDAY_CHECKOUT names the pinned payday checkout");
    let read = |path: &str| {
        let at = std::path::Path::new(&checkout).join(path);
        std::fs::read_to_string(&at).unwrap_or_else(|e| panic!("{}: {e}", at.display()))
    };
    let guide = read("docs/guide/errors.md");
    let rows = |head: &str| -> Vec<Vec<String>> {
        let (_, table) = guide.split_once(head).expect("the table is there");
        table
            .lines()
            .take_while(|l| l.starts_with('|'))
            .map(|l| l.trim_matches('|').split('|').map(|c| c.trim().to_owned()))
            .map(Iterator::collect)
            .collect()
    };
    let mut statuses = BTreeMap::new();
    for row in rows("| code | status |\n| --- | --- |\n") {
        for code in row[0].split(", ") {
            let status: u16 = row[1].parse().unwrap();
            assert!(
                statuses
                    .insert(code.trim_matches('`').to_owned(), status)
                    .is_none()
            );
        }
    }
    let ours: BTreeMap<_, _> = STATUSES
        .iter()
        .map(|(c, s)| (c.as_str().to_owned(), *s))
        .collect();
    assert_eq!(statuses, ours);

    let ours: BTreeMap<_, _> = Reason::ALL
        .iter()
        .map(|r| (r.as_str().to_owned(), r.code().as_str().to_owned()))
        .collect();
    // `ErrorCode` in either's spelling: `FailedPrecondition`, `failed_precondition`.
    let snake = |code: &str| {
        let mut out = String::new();
        for (i, c) in code.chars().enumerate() {
            if c.is_ascii_uppercase() && i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        }
        out
    };
    let word = |s: &str| s.split('`').nth(1).map(str::to_owned);
    let mut told = BTreeMap::new();
    for line in guide.lines().filter(|l| l.starts_with("| `")) {
        let cells: Vec<_> = line.trim_matches('|').split('|').map(str::trim).collect();
        let Some(reason) = word(cells[0]) else {
            continue;
        };
        if cells.len() < 3 || !reason.bytes().all(|b| b.is_ascii_uppercase() || b == b'_') {
            continue;
        }
        let code = snake(&word(cells[1]).expect("a reason has a code"));
        assert!(told.insert(reason, code).is_none(), "said twice: {line}");
    }
    assert_eq!(told, ours, "the guide's");

    let mut told = BTreeMap::new();
    let page = read("ts/src/pderr/index.ts");
    let mut lines = page.lines().map(str::trim).peekable();
    while let Some(line) = lines.next() {
        let Some(code) = line.strip_prefix("/** `").and_then(|l| l.split_once("`: ")) else {
            continue;
        };
        let reason = lines
            .peek()
            .and_then(|l| l.split_once(": '"))
            .and_then(|(_, v)| v.strip_suffix("',"));
        if let Some(reason) = reason {
            assert!(
                told.insert(reason.to_owned(), snake(code.0)).is_none(),
                "said twice"
            );
        }
    }
    assert_eq!(told, ours, "the page package's");
}
