//! The file handler as the native server mounts it: over a real listener, the
//! request's body read as it arrives and the file written a chunk at a time,
//! at the store's path and at the path without its last slash, and on the web
//! listener with the CORS payday's `web.Cors` states for it.
use paydirt::asset::{
    Asset, Options, Store, flob,
    handler::{Admitted, Call, Door, Handler, Next, Said},
};
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving, Web};
use reqwest::{StatusCode, header};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

const TENANT: [u8; 16] = [7; 16];

/// A door that admits every call as of [TENANT], and keeps who sent it.
#[derive(Default)]
struct Admits {
    peers: Mutex<Vec<Option<SocketAddr>>>,
}

impl Door for Admits {
    fn call<'a>(
        &'a self,
        call: Call<'a>,
        next: Next<'a>,
    ) -> flob::BoxFuture<'a, (Result<Asset, connectrpc::ConnectError>, Said)> {
        self.peers.lock().unwrap().push(call.peer);
        Box::pin(async move {
            let admitted = Admitted {
                tenant: Some(TENANT),
            };
            (next(admitted, call.request).await, Said::default())
        })
    }
}

struct Served {
    primary: String,
    web: String,
    door: Arc<Admits>,
    store: Arc<Store>,
}

fn free_port() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn served(upload_limit: u64) -> Served {
    served_with(upload_limit, None).await
}

async fn served_with(upload_limit: u64, deadline_ms: Option<u64>) -> Served {
    let stores: Arc<dyn flob::Stores> = Arc::new(flob::MemStores::new());
    let store = Arc::new(
        Store::new(
            stores,
            Options {
                upload_limit,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let door = Arc::new(Admits::default());
    let handler = Handler::new(store.clone(), door.clone());
    let web = free_port();
    let host = Host::bind_with_routes(
        "127.0.0.1:0".parse().unwrap(),
        Serving {
            web: Some(Web {
                listen: web,
                origins: vec!["http://localhost:5173".into()],
                tls: None,
                account_header: None,
            }),
            deadline_ms,
            ..Default::default()
        },
        "assets-test",
        connectrpc::Router::new(),
        paydirt_server::assets::router(handler),
    )
    .await
    .unwrap();
    let primary = host.local_addr().unwrap();
    tokio::spawn(Workers::default().run(
        Lease::Local,
        std::future::pending(),
        move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));
    Served {
        primary: format!("http://{primary}"),
        web: format!("http://{web}"),
        door,
        store,
    }
}

fn tenant() -> String {
    paydirt::format_id(&TENANT).unwrap()
}

/// A file larger than a chunk goes up as it is sent and comes down whole, and
/// the handler is handed who sent it.
#[tokio::test]
async fn a_file_goes_up_and_comes_down_over_the_listener() {
    let s = served(0).await;
    let content: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let c = reqwest::Client::new();
    let res = c
        .post(format!("{}/assets/{}", s.primary, tenant()))
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(content.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let etag = res.headers()[header::ETAG].to_str().unwrap().to_owned();
    let v: serde_json::Value = res.json().await.unwrap();
    let digest = v["ref"]["digest"].as_str().unwrap().to_owned();
    let url = s.store.url(&TENANT, &digest);
    assert_eq!(
        etag,
        format!("\"{}\"", v["ref"]["digest"].as_str().unwrap())
    );
    assert_eq!(
        v["ref"]["size"],
        serde_json::json!(content.len().to_string())
    );

    let res = c.get(format!("{}{url}", s.primary)).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()[header::CONTENT_LENGTH],
        content.len().to_string()
    );
    assert_eq!(res.headers()["x-content-type-options"], "nosniff");
    assert_eq!(res.bytes().await.unwrap().to_vec(), content);

    let peers = s.door.peers.lock().unwrap().clone();
    assert_eq!(peers.len(), 2);
    assert!(
        peers
            .iter()
            .all(|p| p.is_some_and(|p| p.ip().is_loopback()))
    );
    assert!(s.store.path() == "/assets/");
}

/// A POST to the path without its last slash is the upload to the caller's
/// own tenant, and not a redirect a client follows with a GET.
#[tokio::test]
async fn the_path_without_its_slash_is_the_upload() {
    let s = served(0).await;
    let res = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .post(format!("{}/assets", s.primary))
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body("mine")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let v: serde_json::Value = res.json().await.unwrap();
    let digest = v["ref"]["digest"].as_str().unwrap();
    assert!(s.store.open(&TENANT, digest).await.is_ok());
}

/// An upload over the limit is refused before its body is read, and the
/// connection, whose rest is not read, is closed.
#[tokio::test]
async fn an_upload_over_the_limit_closes_the_connection() {
    let s = served(16).await;
    let res = reqwest::Client::new()
        .post(format!("{}/assets/{}", s.primary, tenant()))
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(vec![0u8; 1 << 20])
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(res.headers()[header::CONNECTION], "close");
    let v: serde_json::Value = res.json().await.unwrap();
    assert_eq!(v["code"], "resource_exhausted");
}

/// TestAPageOnAnotherOriginReadsTheDigest, and
/// TestAPageMaySendEveryMethodPaydaysHandlersTake and
/// TestAPageMaySendEveryHeaderThePagePackageSends for the file handler: what
/// it takes a browser sends without a preflight (`GET`, `HEAD`, `POST`), a
/// page asks with `Range` and `If-None-Match`, and it reads the `ETag`,
/// `Content-Range` and `Accept-Ranges` it is answered with.
#[tokio::test]
async fn a_page_on_a_named_origin_may_send_and_read_what_the_files_take() {
    let s = served(0).await;
    let c = reqwest::Client::new();
    let res = c
        .request(reqwest::Method::OPTIONS, format!("{}/assets/x", s.web))
        .header(header::ORIGIN, "http://localhost:5173")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            "range,if-none-match,authorization,content-type",
        )
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success());
    let allowed = res.headers()[header::ACCESS_CONTROL_ALLOW_HEADERS]
        .to_str()
        .unwrap()
        .to_lowercase();
    for h in ["range", "if-none-match", "authorization", "content-type"] {
        assert!(allowed.contains(h), "{h} is not allowed: {allowed}");
    }

    for m in [
        reqwest::Method::GET,
        reqwest::Method::HEAD,
        reqwest::Method::POST,
    ] {
        // An upload is sent to a tenant, a download to a file of one.
        let path = if m == reqwest::Method::POST {
            format!("/assets/{}", tenant())
        } else {
            format!("/assets/{}/sha256:{}", tenant(), "0".repeat(64))
        };
        let res = c
            .request(m.clone(), format!("{}{path}", s.web))
            .header(header::ORIGIN, "http://localhost:5173")
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body("x")
            .send()
            .await
            .unwrap();
        assert_ne!(res.status(), StatusCode::METHOD_NOT_ALLOWED, "{m}");
        let exposed = res.headers()[header::ACCESS_CONTROL_EXPOSE_HEADERS]
            .to_str()
            .unwrap()
            .to_lowercase();
        for h in ["etag", "content-range", "accept-ranges"] {
            assert!(exposed.contains(h), "{h} is not exposed on {m}: {exposed}");
        }
    }
}

/// TestAnUploadOutlastsTheCallTimeout: `deadline_ms` is the Connect
/// service's, and a file that takes longer to arrive than a call may is not
/// cut by it.
#[tokio::test]
async fn an_upload_outlasts_the_call_timeout() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let s = served_with(0, Some(100)).await;
    let mut c = tokio::net::TcpStream::connect(s.primary.trim_start_matches("http://"))
        .await
        .unwrap();
    c.write_all(
        format!(
            "POST /assets/{} HTTP/1.1\r\nhost: x\r\ncontent-type: application/octet-stream\r\ncontent-length: 30\r\nconnection: close\r\n\r\n",
            tenant()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    for _ in 0..6 {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        c.write_all(b"slow ").await.unwrap();
    }
    let mut answer = String::new();
    c.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
    let digest = flob::Digest::from_bytes(&b"slow ".repeat(6)).into_string();
    assert!(s.store.open(&TENANT, &digest).await.is_ok());
}
