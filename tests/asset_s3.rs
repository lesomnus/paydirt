//! The file handler on S3 (flob's `S3Stores`, on versitygw in CI):
//! uploaded through this server, for the tenant it is sent for (paydirt#204),
//! and downloaded from the bucket by a URL it signed -- payday#447, which Go
//! tried against MinIO in the pull request that brought it in, and
//! `asset/assetclient/direct_test.go` against a fake bucket.
//!
//! `PAYDIRT_TEST_S3` is `http://<key>:<secret>@<host:port>/<bucket>`, and the
//! bucket must exist; `scripts/versitygw.sh start` starts one and prints it.
//! Without it every test is skipped, unless `PAYDIRT_TEST_S3_REQUIRE` is set,
//! as CI sets it: then a missing service fails the test.
#![cfg(not(target_arch = "wasm32"))]

use paydirt::asset::{
    Options, Store, flob,
    handler::http::{HeaderMap, HeaderValue, Method, StatusCode},
    handler::{Body, Handler, Open, Request, Response},
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const TENANT: [u8; 16] = [9; 16];

/// The service `PAYDIRT_TEST_S3` names, under a prefix of the test's own.
fn config(test: &str, direct_add: flob::S3DirectAdd) -> Option<flob::S3Config> {
    let raw = std::env::var("PAYDIRT_TEST_S3")
        .ok()
        .filter(|s| !s.is_empty())?;
    let (scheme, rest) = raw.split_once("://").expect("scheme://");
    let (auth, rest) = rest.split_once('@').expect("key:secret@");
    let (key, secret) = auth.split_once(':').expect("key:secret");
    let (host, bucket) = rest.split_once('/').expect("host/bucket");
    static N: AtomicUsize = AtomicUsize::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    Some(flob::S3Config {
        endpoint: format!("{scheme}://{host}"),
        bucket: bucket.trim_end_matches('/').to_owned(),
        prefix: format!(
            "paydirt-{test}-{nanos}-{}",
            N.fetch_add(1, Ordering::Relaxed)
        ),
        path_style: true,
        credentials: Some(Arc::new(flob::Credentials {
            access_key_id: key.to_owned(),
            secret_access_key: secret.to_owned(),
            ..Default::default()
        })),
        direct_add,
        ..Default::default()
    })
}

fn skip(test: &str) {
    if std::env::var_os("PAYDIRT_TEST_S3_REQUIRE").is_some_and(|v| !v.is_empty()) {
        panic!("{test}: PAYDIRT_TEST_S3_REQUIRE is set and PAYDIRT_TEST_S3 is not");
    }
    eprintln!("{test}: skipped, PAYDIRT_TEST_S3 is not set");
}

fn store(c: flob::S3Config, upload_limit: u64) -> Arc<Store> {
    let stores: Arc<dyn flob::Stores> = Arc::new(flob::S3Stores::new(c).unwrap());
    Arc::new(
        Store::new(
            stores,
            Options {
                upload_limit,
                ..Default::default()
            },
        )
        .unwrap(),
    )
}

fn tenant() -> String {
    paydirt::format_id(&TENANT).unwrap()
}

async fn send(
    h: &Handler,
    method: Method,
    path: &str,
    hs: &[(&str, &str)],
    body: &[u8],
) -> Response {
    let mut headers = HeaderMap::new();
    for (k, v) in hs {
        headers.insert(
            paydirt::asset::handler::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            HeaderValue::from_str(v).unwrap(),
        );
    }
    h.serve(Request {
        method,
        path: path.into(),
        headers,
        length: Some(body.len() as u64),
        peer: None,
        body: Box::new(futures_util::io::Cursor::new(body.to_vec())),
    })
    .await
}

async fn json_of(res: Response) -> Value {
    serde_json::from_slice(&res.body.read_all().await.unwrap()).unwrap()
}

async fn ask(h: &Handler, content: &[u8]) -> (StatusCode, Value) {
    let d = flob::Digest::from_bytes(content).into_string();
    let res = send(
        h,
        Method::POST,
        &format!("/files/{}", tenant()),
        &[("content-type", "application/json")],
        json!({"ref":{"digest":d,"size":content.len().to_string()}})
            .to_string()
            .as_bytes(),
    )
    .await;
    (res.status, json_of(res).await)
}

/// A client for the URLs the bucket signed. reqwest here is flob's, built
/// with no TLS provider (`rustls-no-provider`), so the process names one --
/// ring, which flob's own client names -- before any client is built.
fn client() -> reqwest::Client {
    static PROVIDER: std::sync::Once = std::sync::Once::new();
    PROVIDER.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
    reqwest::Client::new()
}

/// TestADigestAloneReachesNothing, on a bucket that signs uploads: what flob.rs
/// signs is an upload to the bucket's pool, and bytes there are in no tenant's
/// namespace, so an ask is answered with the server's own upload path and a
/// claim takes nothing from the pool -- a digest there is one nobody holds.
/// Sent here, the file is the tenant's.
#[tokio::test]
async fn an_upload_to_the_pool_is_nobodys_and_an_ask_sends_it_here() {
    let Some(c) = config("ask", flob::S3DirectAdd::Probe) else {
        return skip("an_upload_to_the_pool_is_nobodys_and_an_ask_sends_it_here");
    };
    let s = store(c, 0);
    let h = Handler::new(s.clone(), Arc::new(Open));
    let content = b"straight to the bucket";
    let digest = flob::Digest::from_bytes(content);

    let held = s.stores().store(&paydirt::asset::namespace_of(&TENANT));
    let up = flob::as_upload_presigner(&*held)
        .unwrap()
        .presign_add(
            &digest,
            content.len() as u64,
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    let mut r = client().put(&up.url).body(content.to_vec());
    for (k, v) in &up.headers {
        r = r.header(k.as_str(), v.as_str());
    }
    let res = r.send().await.unwrap();
    assert!(res.status().is_success(), "{}", res.status());

    let d = digest.into_string();
    let a = paydirt::asset::Asset::from_json(&json!({"ref":{"digest":d}})).unwrap();
    let err = s.claim(&TENANT, Some(&a)).await.unwrap_err();
    assert_eq!(err.code, connectrpc::ErrorCode::FailedPrecondition, "{err}");
    let path = format!("/files/{}", tenant());
    let (status, v) = ask(&h, content).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v, json!({"upload":{"method":"POST","url":path}}));

    let kind = [("content-type", "application/octet-stream")];
    let res = send(&h, Method::POST, &path, &kind, content).await;
    assert_eq!(res.status, StatusCode::CREATED);
    let kept = s.claim(&TENANT, Some(&a)).await.unwrap().unwrap();
    assert_eq!(kept.reference().unwrap().size, content.len() as i64);
    let (status, v) = ask(&h, content).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["asset"]["ref"]["digest"], json!(d), "{v}");
}

/// TestADownloadToldWhereTheFileIs, on a bucket: a GET is sent to a URL the
/// bucket signed, `307`, or told it with `Accept: application/json`; either
/// is fetched with nothing of the caller's. A HEAD is answered with the file
/// here.
#[tokio::test]
async fn a_download_is_sent_to_the_bucket() {
    let Some(c) = config("download", flob::S3DirectAdd::Probe) else {
        return skip("a_download_is_sent_to_the_bucket");
    };
    let s = store(c, 0);
    let h = Handler::new(s.clone(), Arc::new(Open));
    let content = b"from the bucket";
    let res = send(
        &h,
        Method::POST,
        &format!("/files/{}", tenant()),
        &[("content-type", "application/octet-stream")],
        content,
    )
    .await;
    assert_eq!(res.status, StatusCode::CREATED);
    let d = flob::Digest::from_bytes(content).into_string();
    let path = s.url(&TENANT, &d);

    let res = send(&h, Method::GET, &path, &[], b"").await;
    assert_eq!(res.status, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(res.headers["cache-control"], "no-store");
    let location = res.headers["location"].to_str().unwrap().to_owned();
    let got = client().get(&location).send().await.unwrap();
    assert!(got.status().is_success(), "{}", got.status());
    assert_eq!(got.bytes().await.unwrap().as_ref(), content);

    let res = send(
        &h,
        Method::GET,
        &path,
        &[("accept", "application/json")],
        b"",
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    let v = json_of(res).await;
    assert!(v["expires"].is_string(), "{v}");
    let got = client()
        .get(v["url"].as_str().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(got.bytes().await.unwrap().as_ref(), content);

    let res = send(&h, Method::HEAD, &path, &[], b"").await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(
        res.headers["content-length"],
        content.len().to_string().as_str()
    );
    assert!(matches!(res.body, Body::Empty));
}

/// TestAnAskOfAStoreThatSignsNothing, on a bucket: a store that would not sign
/// an upload -- one told never to (`S3DirectAdd::Never`), or a file over the
/// 5 GiB one `PUT` takes -- sends the client to the server's own upload path,
/// and the upload there goes to the bucket through the store.
#[tokio::test]
async fn a_store_that_signs_no_upload_sends_it_here() {
    let Some(c) = config("never", flob::S3DirectAdd::Never) else {
        return skip("a_store_that_signs_no_upload_sends_it_here");
    };
    let s = store(c, 0);
    let h = Handler::new(s.clone(), Arc::new(Open));
    let content = b"through the server";
    let (status, v) = ask(&h, content).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        v,
        json!({"upload":{"method":"POST","url":format!("/files/{}", tenant())}})
    );
    let res = send(
        &h,
        Method::POST,
        &format!("/files/{}", tenant()),
        &[("content-type", "application/octet-stream")],
        content,
    )
    .await;
    assert_eq!(res.status, StatusCode::CREATED);
    assert!(
        s.open(&TENANT, &flob::Digest::from_bytes(content).into_string())
            .await
            .is_ok()
    );

    let Some(c) = config("large", flob::S3DirectAdd::Probe) else {
        return;
    };
    let h = Handler::new(store(c, 8 << 30), Arc::new(Open));
    let d = flob::Digest::from_bytes(b"too large to sign").into_string();
    let res = send(
        &h,
        Method::POST,
        &format!("/files/{}", tenant()),
        &[("content-type", "application/json")],
        json!({"ref":{"digest":d,"size":(6u64 << 30).to_string()}})
            .to_string()
            .as_bytes(),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(
        json_of(res).await,
        json!({"upload":{"method":"POST","url":format!("/files/{}", tenant())}})
    );
}
