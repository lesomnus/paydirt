//! What a stop does to a call being answered and to a stream nobody ends:
//! payday's `internal/apptest/cmd/stop_test.go`, on the server's own listener.
//! That the call is on the access record is held on a generated app, in
//! `tests/fleet/process.rs`.
use buffa_types::google::protobuf::{Empty, EmptyView};
use connectrpc::{
    Protocol, Response, Router,
    client::{CallOptions, ClientConfig, HttpClient, call_server_stream, call_unary},
    handler_fn, streaming_handler_fn,
};
use futures_util::StreamExt;
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Notify;

/// What the server gives what it is answering, once it is told to stop.
const GRACE: Duration = Duration::from_secs(5);

struct Served {
    url: String,
    held: Arc<Notify>,
    release: Arc<Notify>,
    stop: tokio::sync::oneshot::Sender<()>,
    ended: tokio::task::JoinHandle<Result<(), String>>,
}
/// A server of one call, which says it is held and waits to be let go, and of
/// one stream, which says one thing and then nothing.
async fn served() -> Served {
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (h, r) = (held.clone(), release.clone());
    let router = Router::new()
        .route(
            "app.HolderService",
            "Get",
            handler_fn(move |_, v: Empty| {
                let (h, r) = (h.clone(), r.clone());
                async move {
                    h.notify_one();
                    r.notified().await;
                    Response::ok(v)
                }
            }),
        )
        .route_server_stream(
            "app.HolderService",
            "Watch",
            streaming_handler_fn(|_, _: Empty| async {
                Response::stream_ok(
                    futures_util::stream::iter([Ok(Empty::default())])
                        .chain(futures_util::stream::pending()),
                )
            }),
        );
    let host = Host::bind(
        "127.0.0.1:0".parse().unwrap(),
        Serving::default(),
        "",
        router,
    )
    .await
    .unwrap();
    let url = format!("http://{}", host.local_addr().unwrap());
    let (stop, told) = tokio::sync::oneshot::channel::<()>();
    let ended = tokio::spawn(Workers::default().run(
        Lease::Local,
        async {
            let _ = told.await;
        },
        |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));
    Served {
        url,
        held,
        release,
        stop,
        ended,
    }
}
fn ways(url: &str) -> [(&'static str, HttpClient, ClientConfig); 2] {
    let config = ClientConfig::new(url.parse().unwrap());
    [
        (
            "gRPC over HTTP/2",
            HttpClient::plaintext_http2_only(),
            config.clone().with_protocol(Protocol::Grpc),
        ),
        (
            "Connect over HTTP/1",
            HttpClient::plaintext(),
            config.with_protocol(Protocol::Connect),
        ),
    ]
}

#[tokio::test]
async fn a_call_being_answered_when_the_server_stops_is_answered() {
    for way in 0..2 {
        let v = served().await;
        let (name, client, config) = ways(&v.url)[way].clone();
        let call = tokio::spawn(async move {
            call_unary::<_, _, EmptyView<'static>>(
                &client,
                &config,
                "app.HolderService",
                "Get",
                Empty::default(),
                CallOptions::default(),
            )
            .await
            .map(|_| ())
        });
        v.held.notified().await;
        v.stop.send(()).unwrap();
        // The stop has begun once nothing new is let in.
        let at = v.url.strip_prefix("http://").unwrap();
        while tokio::net::TcpStream::connect(at).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!call.is_finished(), "{name}: the call did not wait");
        assert!(!v.ended.is_finished(), "{name}: the server did not wait");
        v.release.notify_one();
        call.await
            .unwrap()
            .unwrap_or_else(|e| panic!("{name}: the call was cut: {e}"));
        let answered = Instant::now();
        v.ended.await.unwrap().unwrap();
        assert!(
            answered.elapsed() < GRACE / 2,
            "{name}: everything was answered, and the server went on waiting"
        );
    }
}

#[tokio::test]
async fn a_stop_ends_a_stream_nobody_ends() {
    let mut all = Vec::new();
    for way in 0..2 {
        all.push(tokio::spawn(async move {
            let v = served().await;
            let (name, client, config) = ways(&v.url)[way].clone();
            let mut stream = call_server_stream::<_, _, EmptyView<'static>>(
                &client,
                &config,
                "app.HolderService",
                "Watch",
                Empty::default(),
                CallOptions::default(),
            )
            .await
            .unwrap();
            assert!(stream.message().await.unwrap().is_some());
            let began = Instant::now();
            v.stop.send(()).unwrap();
            tokio::time::timeout(GRACE + Duration::from_secs(2), v.ended)
                .await
                .unwrap_or_else(|_| panic!("{name}: the stream kept the server"))
                .unwrap()
                .unwrap();
            assert!(began.elapsed() >= GRACE, "{name}: the grace was cut short");
            let end = tokio::time::timeout(Duration::from_secs(2), stream.message())
                .await
                .unwrap_or_else(|_| panic!("{name}: the server is gone and the stream is open"));
            assert!(
                !matches!(end, Ok(Some(_))),
                "{name}: it said something more"
            );
        }));
    }
    for one in all {
        one.await.unwrap();
    }
}
