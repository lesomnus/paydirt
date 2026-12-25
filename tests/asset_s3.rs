//! The file handler on S3 (flob's `S3Stores`, on versitygw in CI):
//! asked about first, sent straight to the bucket by a `PUT` the store
//! signed, and downloaded from it by a URL it signed -- payday#447, which Go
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

/// The `PUT` an ask was answered with, sent as a client sends it.
async fn put(up: &Value, body: &[u8]) -> reqwest::Response {
    assert_eq!(up["method"], "PUT", "{up}");
    let mut r = client()
        .put(up["url"].as_str().unwrap())
        .body(body.to_vec());
    for (k, v) in up["headers"].as_object().into_iter().flatten() {
        r = r.header(k.as_str(), v.as_str().unwrap());
    }
    r.send().await.unwrap()
}

/// TestAnAskOfAStoreThatSignsUploads, on a bucket: a file the store does not
/// hold is answered with a `PUT` the bucket signed for a place of the
/// tenant's own, whose signature covers the bytes; the bucket refuses others,
/// and keeps these, which a claim of that tenant and of no other then takes
/// into its namespace. Asked again, the file is there.
#[tokio::test]
async fn an_ask_is_answered_with_a_put_the_bucket_signed() {
    let Some(c) = config("ask", flob::S3DirectAdd::Probe) else {
        return skip("an_ask_is_answered_with_a_put_the_bucket_signed");
    };
    let s = store(c, 0);
    let h = Handler::new(s.clone(), Arc::new(Open)).with_tenant_rule(paydirt::asset::any_tenant());
    let content = b"straight to the bucket";
    let (status, v) = ask(&h, content).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let up = &v["upload"];
    let url = up["url"].as_str().unwrap();
    assert!(url.starts_with("http") && url.contains("/up/"), "{v}");
    assert!(up["expires"].is_string(), "{v}");
    assert_eq!(
        up["headers"]["content-type"], "application/octet-stream",
        "{v}"
    );

    // Of the length signed, and not the bytes.
    let wrong = put(up, b"STRAIGHT to the bucket").await;
    assert!(wrong.status().is_client_error(), "{}", wrong.status());
    let res = put(up, content).await;
    assert!(
        res.status().is_success(),
        "{}: {}",
        res.status(),
        res.text().await.unwrap()
    );

    let d = flob::Digest::from_bytes(content).into_string();
    let a = paydirt::asset::Asset::from_json(&json!({"ref":{"digest":d}})).unwrap();
    let other = s.claim(&[8; 16], Some(&a)).await.unwrap_err();
    assert_eq!(other.code, connectrpc::ErrorCode::FailedPrecondition);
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
    let h = Handler::new(s.clone(), Arc::new(Open)).with_tenant_rule(paydirt::asset::any_tenant());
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

/// A service on this machine that holds nothing and answers every write with
/// `status`, as payday's `s3test.Refusing`: 403 is a credential without the
/// right the store needs, and 503 a service that gives no answer.
fn refusing(status: u16) -> flob::S3Config {
    use std::io::{BufRead, BufReader, Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", l.local_addr().unwrap());
    std::thread::spawn(move || {
        for c in l.incoming() {
            let mut r = BufReader::new(c.unwrap());
            let (mut head, mut length, mut line) = (String::new(), 0, String::new());
            while r.read_line(&mut line).unwrap_or(0) > 2 {
                if head.is_empty() {
                    head = line.clone();
                }
                if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                    length = n.trim().parse().unwrap();
                }
                line.clear();
            }
            let _ = r.read_exact(&mut vec![0; length]);
            let status = if head.starts_with("PUT") { status } else { 404 };
            let _ = write!(
                r.get_mut(),
                "HTTP/1.1 {status} Refused\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
        }
    });
    flob::S3Config {
        endpoint,
        bucket: "files".into(),
        path_style: true,
        credentials: Some(Arc::new(flob::Credentials {
            access_key_id: "id".into(),
            secret_access_key: "secret".into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// TestCheckAsksABucketWhetherItSigns and
/// TestAnUploadABucketWillNotSignIsRefused, of flob's own client: a bucket
/// that will not sign is no start and `NO_DIRECT_UPLOAD`, one that gave no
/// answer is a start and Unavailable, and neither sends the client here,
/// unless the deployment takes the uploads itself.
#[tokio::test]
async fn a_bucket_that_signs_no_upload_is_refused() {
    use paydirt::refusal::{Reason, reason_of};
    let content = b"a file";
    let d = flob::Digest::from_bytes(content);
    for (c, reason, starts) in [
        (refusing(403), Some(Reason::NoDirectUpload), false),
        (refusing(503), None, true),
        (
            flob::S3Config {
                direct_add: flob::S3DirectAdd::Never,
                ..refusing(503)
            },
            Some(Reason::NoDirectUpload),
            false,
        ),
    ] {
        let s = store(c.clone(), 0);
        match s.check().await {
            Ok(()) => assert!(starts),
            Err(why) => {
                assert!(!starts, "{why}");
                assert!(why.contains("assets.upload_through_server: true"), "{why}");
            }
        }
        let err = s.ask(&TENANT, &d, 6).await.unwrap_err().into_connect();
        assert_eq!(reason_of(&err), reason, "{err}");
        if reason.is_none() {
            assert_eq!(err.code, connectrpc::ErrorCode::Unavailable, "{err}");
        }

        let through = Options {
            upload_through_server: true,
            ..Default::default()
        };
        let s = Store::new(Arc::new(flob::S3Stores::new(c).unwrap()), through).unwrap();
        s.check().await.unwrap();
        let h = Handler::new(Arc::new(s), Arc::new(Open))
            .with_tenant_rule(paydirt::asset::any_tenant());
        let (status, v) = ask(&h, content).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(
            v,
            json!({"upload":{"method":"POST","url":format!("/files/{}", tenant())}})
        );
    }
}

/// TestCheckOnS3, and TestAFileLargerThanABucketTakesIsTooLarge: a bucket that
/// signs starts, and is not asked for more than the 5 GiB one `PUT` takes.
#[tokio::test]
async fn a_bucket_that_signs_starts_and_takes_one_put() {
    let Some(c) = config("large", flob::S3DirectAdd::Probe) else {
        return skip("a_bucket_that_signs_starts_and_takes_one_put");
    };
    let s = store(c, 8 << 30);
    s.check().await.unwrap();
    let d = flob::Digest::from_bytes(b"too large to sign");
    let err = s.ask(&TENANT, &d, 6 << 30).await.unwrap_err();
    assert!(err.is_too_large(), "{err}");
}
