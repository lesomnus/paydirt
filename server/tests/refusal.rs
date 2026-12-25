//! What a refusal says beside its code reaches a page the same whichever way
//! the page calls: over Connect, in JSON and in protobuf, and over the frames
//! of a sandbox; from a call, and from a stream that ends with it.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa::Message;
use buffa_types::Empty;
use connectrpc::{
    ConnectError, ErrorCode, Response, Router, ServiceStream, handler_fn, streaming_handler_fn,
};
use drpc_rs::{
    Session,
    drpc::{Envelope, Frame},
};
use futures_util::StreamExt;
use paydirt::refusal::{Reason, reason_of, refuse, retry_after, violations};
use paydirt_server::{Limiter, Rate, Serving, connect_service};
use paydirt_store::{Fault, Violation};
use std::{cell::RefCell, rc::Rc, sync::Arc, time::Duration};
use tower::ServiceExt;

/// What a page reads off a refusal.
#[derive(Clone, Debug, PartialEq)]
struct Said {
    code: ErrorCode,
    reason: Option<Reason>,
    fields: Vec<(String, String)>,
    wait: Option<Duration>,
}

impl Said {
    fn of(err: &ConnectError) -> Self {
        Self {
            code: err.code,
            reason: reason_of(err),
            fields: violations(err),
            wait: retry_after(err),
        }
    }
}

/// A caller past `burst` calls who asks for `cost` more.
fn limited(burst: u32, cost: usize) -> ConnectError {
    let limiter = Limiter::new(Rate {
        per_second: 0.001,
        burst,
    })
    .unwrap();
    limiter.charge(b"tenant", 1).unwrap();
    limiter.charge(b"tenant", cost).unwrap_err()
}

/// The refusals a server makes, and what each has to say.
fn refusals() -> Vec<(ConnectError, Said)> {
    let said = |code, reason| Said {
        code,
        reason,
        fields: Vec::new(),
        wait: None,
    };
    let of = |r: Reason| said(r.code(), Some(r));
    let field = |f: &str, d: &str| (f.to_owned(), d.to_owned());
    let mut out = vec![
        (
            Fault::validation([
                Violation::new("alias", "is empty"),
                Violation::new("items[2].slug.tenant.alias", "이름이 아님"),
            ])
            .into_connect(),
            Said {
                fields: vec![
                    field("alias", "is empty"),
                    field("items[2].slug.tenant.alias", "이름이 아님"),
                ],
                ..said(ErrorCode::InvalidArgument, None)
            },
        ),
        (
            Fault::field("alias", "is empty").at("slug").into_connect(),
            Said {
                fields: vec![field("slug.alias", "is empty")],
                ..said(ErrorCode::InvalidArgument, None)
            },
        ),
        // About no field, and of a cause the code is enough for.
        (
            Fault::missing().into_connect(),
            said(ErrorCode::NotFound, None),
        ),
        // The words and the reason of a failure are the log's.
        (
            Fault {
                reason: Some(Reason::RowInUse),
                ..Fault::internal("a table is gone")
            }
            .into_connect(),
            said(ErrorCode::Internal, None),
        ),
        (limited(1, 2), of(Reason::CallTooCostly)),
    ];
    for r in Reason::ALL {
        out.push((Fault::refused(r, "no").into_connect(), of(r)));
        out.push((refuse(r, "no"), of(r)));
    }
    let slow = limited(1, 1);
    let wait = retry_after(&slow);
    assert!(
        wait.is_some_and(|w| w > Duration::from_secs(990) && w <= Duration::from_secs(1000)),
        "{wait:?}"
    );
    let mut told = of(Reason::RateLimited);
    told.wait = wait;
    out.push((slow, told));
    out
}

/// A service whose call is refused with `err`, and whose stream sends one
/// message and ends with it.
fn service(err: &ConnectError) -> Router {
    let (call, stream) = (err.clone(), err.clone());
    Router::new()
        .route(
            "unit.Refusals",
            "Call",
            handler_fn(move |_, _: Empty| {
                let err = call.clone();
                async move { Err::<Response<Empty>, _>(err) }
            }),
        )
        .route_server_stream(
            "unit.Refusals",
            "Watch",
            streaming_handler_fn(move |_, _: Empty| {
                let sent = vec![Ok(Empty::default()), Err(stream.clone())];
                async move {
                    let sent: ServiceStream<Empty> = futures_util::stream::iter(sent).boxed();
                    Response::ok(sent)
                }
            }),
        )
}

async fn post(
    app: &axum::Router,
    method: &str,
    kind: &str,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    let req = Request::post(format!("/unit.Refusals/{method}"))
        .header("content-type", kind)
        .header("connect-protocol-version", "1")
        .body(Body::from(body))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), 1 << 20).await.unwrap();
    (status, body.to_vec())
}

/// The error a Connect stream's last envelope says, after the messages.
fn ended(mut b: &[u8]) -> ConnectError {
    let mut messages = 0;
    loop {
        let n = u32::from_be_bytes(b[1..5].try_into().unwrap()) as usize;
        let (flags, data) = (b[0], &b[5..5 + n]);
        b = &b[5 + n..];
        if flags & 2 == 0 {
            messages += 1;
            continue;
        }
        assert_eq!((messages, b.len()), (1, 0));
        let end: serde_json::Value = serde_json::from_slice(data).unwrap();
        return serde_json::from_value(end["error"].clone()).unwrap();
    }
}

#[tokio::test]
async fn a_refusal_says_its_details_over_connect() {
    for (err, want) in refusals() {
        let app = connect_service(Arc::new(service(&err)), &Serving::default()).unwrap();
        for (codec, body) in [("json", b"{}".to_vec()), ("proto", Vec::new())] {
            let (status, b) =
                post(&app, "Call", &format!("application/{codec}"), body.clone()).await;
            let got: ConnectError = serde_json::from_slice(&b).unwrap();
            assert_eq!(Said::of(&got), want, "{codec}");
            assert_eq!(status, err.code.http_status(), "{codec}");

            let mut framed = vec![0];
            framed.extend((body.len() as u32).to_be_bytes());
            framed.extend(body);
            let kind = format!("application/connect+{codec}");
            let (status, b) = post(&app, "Watch", &kind, framed).await;
            assert_eq!(status, StatusCode::OK, "{codec}");
            assert_eq!(Said::of(&ended(&b)), want, "{codec}, a stream");
        }
    }
}

/// The frames a sandbox's server answers one call with.
async fn frames(router: Router, method: &str) -> Vec<Frame> {
    let sent = Rc::new(RefCell::new(Vec::new()));
    let sink = sent.clone();
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async move {
            let server = Session::new(
                19.try_into().unwrap(),
                router,
                move |b| {
                    let frames = Envelope::decode_from_slice(&b).unwrap().frames;
                    sink.borrow_mut().extend(frames);
                },
                |task| {
                    tokio::task::spawn_local(task);
                },
            );
            let open = Frame {
                epoch: 7,
                sid: 1,
                seq: 1,
                // Open and close: the one request is all of it.
                flags: 3,
                method: format!("/unit.Refusals/{method}"),
                payload: Some(Vec::new()),
                ..Default::default()
            };
            let open = Envelope {
                frames: vec![open],
                ..Default::default()
            };
            server.receive(&open.encode_to_vec()).unwrap();
            let closed = || sent.borrow().iter().any(|f| f.flags & 2 != 0);
            while !closed() {
                tokio::task::yield_now().await;
            }
            drop(server);
            sent.take()
        })
        .await
}

#[tokio::test]
async fn a_refusal_says_its_details_on_a_sandboxs_frame() {
    for (err, want) in refusals() {
        for (method, messages) in [("Call", 0), ("Watch", 1)] {
            let frames =
                tokio::time::timeout(Duration::from_secs(10), frames(service(&err), method))
                    .await
                    .expect("the call was answered");
            let (last, before) = frames.split_last().unwrap();
            let sent = before.iter().filter(|f| f.payload.is_some()).count();
            assert_eq!(sent, messages, "{method}");
            assert_eq!(last.code, Some(want.code.grpc_code()), "{method}");
            // Every detail made it to the frame, read back as Connect's.
            assert_eq!(last.details.len(), err.details.len(), "{method}: {err:?}");
            let mut got = ConnectError::new(want.code, last.desc.clone());
            for d in &last.details {
                got = got.with_detail(connectrpc::ErrorDetail {
                    type_url: d.type_url.clone(),
                    value: Some(STANDARD.encode(&d.value)),
                    debug: None,
                });
            }
            assert_eq!(Said::of(&got), want, "{method}");
        }
    }
}

/// The bytes are `google.rpc`'s, and not only what this server reads back.
#[test]
fn a_detail_is_the_message_google_rpc_has() {
    let err = paydirt::refusal::after(
        Duration::from_millis(1500),
        refuse(Reason::FellBehind, "again"),
    );
    let details: Vec<_> = err
        .details
        .iter()
        .map(|d| {
            let value = STANDARD.decode(d.value.as_ref().unwrap()).unwrap();
            (d.type_url.as_str(), value)
        })
        .collect();
    assert_eq!(
        details,
        [
            (
                "google.rpc.ErrorInfo",
                b"\x0a\x0bFELL_BEHIND\x12\x06payday".to_vec()
            ),
            // {seconds: 1, nanos: 500000000}
            (
                "google.rpc.RetryInfo",
                b"\x0a\x08\x08\x01\x10\x80\xca\xb5\xee\x01".to_vec()
            ),
        ]
    );
}

/// A body past the server's bound is refused before the service reads it, with
/// the status that tells it from the rate limit and the reason that says so.
#[tokio::test]
async fn a_message_too_large_says_so() {
    let spec = Serving {
        max_message_bytes: Some(16),
        ..Default::default()
    };
    let router = service(&ConnectError::internal("reached"));
    let app = connect_service(Arc::new(router), &spec).unwrap();
    for kind in ["application/json", "application/proto"] {
        let (status, b) = post(&app, "Call", kind, vec![b' '; 64]).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{kind}");
        let got: ConnectError = serde_json::from_slice(&b).unwrap();
        assert_eq!(reason_of(&got), Some(Reason::TooLarge), "{kind}");
        assert_eq!(retry_after(&got), None, "{kind}");
    }
}
