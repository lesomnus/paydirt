//! What answers a prober, gRPC's reflection and the page beside the calls, on
//! the server's own listeners: payday's `serve/ready_test.go`,
//! `serve/drain_test.go`, `internal/apptest/cmd/reflection_test.go` and
//! `web/page_test.go`.
use axum::http::{HeaderMap, StatusCode, header};
use buffa::{UnknownField, UnknownFieldData, UnknownFields};
use buffa_types::google::protobuf::Empty;
use connectrpc::{
    Response, Router,
    client::{CallOptions, ClientConfig, HttpClient, call_bidi_stream},
    handler_fn,
};
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving, page, ready::Ready};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const IMMUTABLE: &str = "public, max-age=31536000, immutable";
const INDEX: &str = "<!doctype html><title>the page</title>";
/// The app's schema this repository generates, as a generated app hands it in.
const SCHEMA: &[u8] = include_bytes!("../../generated/storage/descriptors.binpb");

/// A server with one RPC, and what stops it.
struct Served {
    url: String,
    stop: tokio::sync::oneshot::Sender<()>,
    ended: tokio::task::JoinHandle<Result<(), String>>,
}
async fn served(mut spec: Serving) -> Served {
    let router = Router::new().route(
        "app.TenantService",
        "Get",
        handler_fn(|_, v: Empty| async move { Response::ok(v) }),
    );
    let drain = Duration::from_millis(spec.drain_ms);
    let ready = spec.ready.clone().unwrap_or_default();
    spec.ready = Some(ready.clone());
    let host = Host::bind("127.0.0.1:0".parse().unwrap(), spec, "", router)
        .await
        .unwrap();
    let url = format!("http://{}", host.local_addr().unwrap());
    let (stop, told) = tokio::sync::oneshot::channel();
    let ended = tokio::spawn(async move {
        let told = async {
            let _ = told.await;
        };
        Workers::default()
            .run(Lease::Local, ready.stop(told, drain), |stop| async move {
                host.serve(stop).await.map_err(|e| e.to_string())
            })
            .await
    });
    Served { url, stop, ended }
}

struct Got {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}
impl Got {
    fn header(&self, name: header::HeaderName) -> &str {
        self.headers.get(name).map_or("", |v| v.to_str().unwrap())
    }
}
/// One request with its path as it is written, over a connection of its own.
async fn ask(url: &str, method: &str, path: &str, headers: &[(&str, &str)]) -> Got {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let at = url.strip_prefix("http://").unwrap();
    let mut c = tokio::net::TcpStream::connect(at).await.unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nhost: {at}\r\nconnection: close\r\n");
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    c.write_all(head.as_bytes()).await.unwrap();
    let mut all = Vec::new();
    c.read_to_end(&mut all).await.unwrap();
    let at = all.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(all[..at].to_vec()).unwrap();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap().split(' ').nth(1).unwrap();
    let mut headers = HeaderMap::new();
    for l in lines {
        let (k, v) = l.split_once(": ").unwrap();
        headers.append(header::HeaderName::try_from(k).unwrap(), v.parse().unwrap());
    }
    Got {
        status: status.parse().unwrap(),
        headers,
        body: String::from_utf8_lossy(&all[at + 4..]).into_owned(),
    }
}
async fn get(url: &str, path: &str) -> Got {
    ask(url, "GET", path, &[]).await
}

static SAID: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn hear() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|l| SAID.lock().unwrap().push(l.to_owned())));
}
fn said(what: &str) -> usize {
    SAID.lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains(what))
        .count()
}

#[tokio::test]
async fn ready_is_what_its_checks_say() {
    hear();
    let fails = Arc::new(AtomicBool::new(false));
    let slow = Arc::new(AtomicU64::new(0));
    let (f, s) = (fails.clone(), slow.clone());
    let v = served(Serving {
        ready: Some(Arc::new(
            Ready::default()
                .check(move || {
                    let ms = s.load(Ordering::SeqCst);
                    async move {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        Ok(())
                    }
                })
                .check(move || {
                    let fails = f.load(Ordering::SeqCst);
                    async move {
                        if fails {
                            Err("dial 10.0.0.1: refused".into())
                        } else {
                            Ok(())
                        }
                    }
                }),
        )),
        ..Default::default()
    })
    .await;
    let is = |status: u16, body: &'static str| {
        let url = v.url.clone();
        async move {
            let got = get(&url, "/readyz").await;
            assert_eq!((got.status.as_u16(), got.body.as_str()), (status, body));
            assert_eq!(got.header(header::CACHE_CONTROL), "no-store");
            assert_eq!(
                got.header(header::CONTENT_TYPE),
                "text/plain; charset=utf-8"
            );
        }
    };
    let down = || said("err=\"dial 10.0.0.1: refused\"");
    is(200, "ok\n").await;
    fails.store(true, Ordering::SeqCst);
    is(503, "not ready\n").await;
    is(503, "not ready\n").await;
    assert_eq!(down(), 1, "said once a probe");
    // It runs all the same: what probes that restarts the process.
    let live = get(&v.url, "/healthz").await;
    assert_eq!((live.status.as_u16(), live.body.as_str()), (200, "ok\n"));
    fails.store(false, Ordering::SeqCst);
    is(200, "ok\n").await;
    assert_eq!(said("ready again"), 1);

    // The checks have one bound between them.
    slow.store(5_000, Ordering::SeqCst);
    let began = Instant::now();
    is(503, "not ready\n").await;
    let took = began.elapsed();
    assert!(
        took > Duration::from_millis(700) && took < Duration::from_millis(2_000),
        "{took:?}"
    );

    let head = ask(&v.url, "HEAD", "/healthz", &[]).await;
    assert_eq!((head.status.as_u16(), head.body.as_str()), (200, ""));
    let post = ask(&v.url, "POST", "/readyz", &[("content-length", "0")]).await;
    assert_eq!(post.status, 405);
    assert_eq!(post.header(header::ALLOW), "GET, HEAD");
}

#[tokio::test]
async fn a_server_that_drains_still_answers_and_is_not_ready() {
    hear();
    let v = served(Serving {
        drain_ms: 1_500,
        ..Default::default()
    })
    .await;
    assert_eq!(get(&v.url, "/readyz").await.status, 200);
    // Made before the clock starts: reading its certificates takes a while.
    let client = reqwest::Client::new();
    let began = Instant::now();
    v.stop.send(()).unwrap();
    while get(&v.url, "/readyz").await.status == 200 {
        assert!(
            began.elapsed() < Duration::from_secs(1),
            "ready, and told to stop"
        );
    }
    let got = get(&v.url, "/readyz").await;
    assert_eq!(
        (got.status.as_u16(), got.body.as_str()),
        (503, "stopping\n")
    );
    let call = client
        .post(format!("{}/app.TenantService/Get", v.url))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(call.status().as_u16(), 200);
    assert!(
        began.elapsed() < Duration::from_millis(1_500),
        "too slow a machine to say anything"
    );
    v.ended.await.unwrap().unwrap();
    assert!(
        began.elapsed() >= Duration::from_millis(1_500),
        "the drain was cut short"
    );
    assert_eq!(said("stopping: draining"), 1);
}

#[tokio::test]
async fn a_server_with_no_drain_has_none() {
    let v = served(Serving::default()).await;
    assert_eq!(get(&v.url, "/readyz").await.status, 200);
    let began = Instant::now();
    v.stop.send(()).unwrap();
    v.ended.await.unwrap().unwrap();
    assert!(began.elapsed() < Duration::from_secs(1));
}

/// One question asked of the reflection service `version`.
async fn reflected(
    url: &str,
    version: &str,
    number: u32,
    body: Vec<u8>,
) -> Result<UnknownFields, connectrpc::ConnectError> {
    let config = ClientConfig::new(url.parse().unwrap()).with_protocol(connectrpc::Protocol::Grpc);
    let mut s = call_bidi_stream::<_, Empty, buffa_types::google::protobuf::EmptyView<'static>>(
        &HttpClient::plaintext_http2_only(),
        &config,
        &format!("grpc.reflection.{version}.ServerReflection"),
        "ServerReflectionInfo",
        CallOptions::default(),
    )
    .await?;
    let mut req = Empty::default();
    req.__buffa_unknown_fields.push(UnknownField {
        number,
        data: UnknownFieldData::LengthDelimited(body),
    });
    // A refusal is the stream's end, and what is read next says why.
    let _ = s.send(req).await;
    s.close_send();
    match s.message().await? {
        Some(m) => Ok(m.to_owned_message().__buffa_unknown_fields),
        None => Err(s
            .error()
            .cloned()
            .expect("ended with no answer and no error")),
    }
}
fn part(v: &UnknownFields, number: u32) -> Vec<Vec<u8>> {
    v.iter()
        .filter(|f| f.number == number)
        .map(|f| match &f.data {
            UnknownFieldData::LengthDelimited(b) => b.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}
fn within(v: &UnknownFields, number: u32) -> UnknownFields {
    UnknownFields::decode_from_slice(&part(v, number).pop().expect("not in the answer")).unwrap()
}

#[tokio::test]
async fn reflection_is_served_when_it_is_turned_on() {
    let on = served(Serving {
        allow_reflection: true,
        descriptors: Some(SCHEMA),
        ..Default::default()
    })
    .await;
    for version in ["v1", "v1alpha"] {
        let ask = |number, body: &str| reflected(&on.url, version, number, body.into());
        let v = ask(7, "").await.unwrap();
        let services: Vec<_> = part(&within(&v, 6), 1)
            .iter()
            .map(|s| {
                String::from_utf8(part(&UnknownFields::decode_from_slice(s).unwrap(), 1).remove(0))
                    .unwrap()
            })
            .collect();
        assert_eq!(services, ["app.TenantService"]);

        // By a service, a method and a message of it: the file, and every one
        // it imports after it.
        for symbol in [
            "app.TenantService",
            "app.TenantService.Get",
            "app.TenantGetRequest",
        ] {
            let files = part(&within(&ask(4, symbol).await.unwrap(), 4), 1);
            let names: Vec<_> = files
                .iter()
                .map(|f| {
                    String::from_utf8(
                        part(&UnknownFields::decode_from_slice(f).unwrap(), 1).remove(0),
                    )
                    .unwrap()
                })
                .collect();
            assert!(names[0].ends_with("tenant_svc.g.proto"), "{names:?}");
            assert!(
                names.iter().any(|n| n == "google/protobuf/timestamp.proto"),
                "{names:?}"
            );
            let mut once = names.clone();
            once.sort();
            once.dedup();
            assert_eq!(once.len(), names.len(), "{names:?}");
        }
        assert!(!part(&within(&ask(3, "payday.proto").await.unwrap(), 4), 1).is_empty());
        // The extensions of the options payday declares.
        let options = "google.protobuf.MessageOptions";
        let numbers: Vec<_> = within(&ask(6, options).await.unwrap(), 5)
            .iter()
            .filter_map(|f| match f.data {
                UnknownFieldData::Varint(n) => Some(n as u32),
                _ => None,
            })
            .collect();
        assert!(!numbers.is_empty());
        let mut of = UnknownFields::new();
        of.push(UnknownField {
            number: 1,
            data: UnknownFieldData::LengthDelimited(options.into()),
        });
        of.push(UnknownField {
            number: 2,
            data: UnknownFieldData::Varint(numbers[0].into()),
        });
        let mut bytes = Vec::new();
        of.write_to(&mut bytes);
        let v = reflected(&on.url, version, 5, bytes).await.unwrap();
        assert!(!part(&within(&v, 4), 1).is_empty());

        let e = within(&ask(4, "app.Nobody").await.unwrap(), 7);
        assert!(
            e.iter()
                .any(|f| f.number == 1 && f.data == UnknownFieldData::Varint(5)),
            "{e:?}"
        );
    }

    let off = served(Serving {
        descriptors: Some(SCHEMA),
        ..Default::default()
    })
    .await;
    let e = reflected(&off.url, "v1", 7, vec![]).await.unwrap_err();
    assert_eq!(e.code, connectrpc::ErrorCode::Unimplemented, "{e:?}");
}

fn write(dir: &Path, name: &str, text: &str) {
    let at = dir.join(name);
    std::fs::create_dir_all(at.parent().unwrap()).unwrap();
    std::fs::write(at, text).unwrap();
}
fn paged(dir: &Path, more: serde_json::Value) -> Serving {
    let mut page = serde_json::json!({ "dir": dir });
    page.as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    Serving {
        page: Some(serde_json::from_value::<page::Config>(page).unwrap()),
        ..Default::default()
    }
}
fn built(dir: &Path) {
    for (name, text) in [
        ("index.html", INDEX),
        ("favicon.svg", "<svg/>"),
        ("app.wasm", "\0asm"),
        (".well-known/thing", "a dot-file"),
        ("docs/index.html", "another page"),
        ("assets/main-1a2b.js", "main()"),
        ("assets/deep/font.woff2", "wOF2"),
        ("static/main-1a2b.js", "main()"),
        ("assetsish/not-hashed.js", "main()"),
    ] {
        write(dir, name, text);
    }
}

#[tokio::test]
async fn the_pages_files_are_kept_by_their_names() {
    let tmp = tempfile::tempdir().unwrap();
    built(tmp.path());
    let v = served(paged(tmp.path(), serde_json::json!({}))).await;
    for (at, body, cache, kind) in [
        (
            "/assets/main-1a2b.js",
            "main()",
            IMMUTABLE,
            "text/javascript; charset=utf-8",
        ),
        ("/assets/deep/font.woff2", "wOF2", IMMUTABLE, "font/woff2"),
        ("/", INDEX, "no-cache", "text/html; charset=utf-8"),
        ("/index.html", INDEX, "no-cache", "text/html; charset=utf-8"),
        ("/favicon.svg", "<svg/>", "no-cache", "image/svg+xml"),
        ("/app.wasm", "\0asm", "no-cache", "application/wasm"),
        (
            "/.well-known/thing",
            "a dot-file",
            "no-cache",
            "application/octet-stream",
        ),
        (
            "/docs/index.html",
            "another page",
            "no-cache",
            "text/html; charset=utf-8",
        ),
        // Not under the directory, only named like it.
        (
            "/assetsish/not-hashed.js",
            "main()",
            "no-cache",
            "text/javascript; charset=utf-8",
        ),
    ] {
        let got = get(&v.url, at).await;
        assert_eq!(
            (got.status.as_u16(), got.body.as_str()),
            (200, body),
            "{at}"
        );
        assert_eq!(got.header(header::CACHE_CONTROL), cache, "{at}");
        assert_eq!(got.header(header::CONTENT_TYPE), kind, "{at}");
        assert_eq!(
            got.header(header::X_CONTENT_TYPE_OPTIONS),
            "nosniff",
            "{at}"
        );
        assert_eq!(got.header(header::LAST_MODIFIED), "", "{at}");
        let etag = got.header(header::ETAG);
        assert!(!etag.is_empty(), "{at}");
        let head = ask(&v.url, "HEAD", at, &[]).await;
        assert_eq!(
            (head.status.as_u16(), head.body.as_str()),
            (200, ""),
            "{at}"
        );
        assert_eq!(head.header(header::ETAG), etag, "{at}");
        assert_eq!(
            head.header(header::CONTENT_LENGTH),
            body.len().to_string(),
            "{at}"
        );
    }

    let etag = get(&v.url, "/").await.header(header::ETAG).to_owned();
    for tag in [
        etag.clone(),
        format!("W/{etag}"),
        format!("\"other\", {etag}"),
    ] {
        let got = ask(&v.url, "GET", "/robots/42", &[("if-none-match", &tag)]).await;
        assert_eq!((got.status.as_u16(), got.body.as_str()), (304, ""), "{tag}");
        assert_eq!(got.header(header::CACHE_CONTROL), "no-cache");
    }
    let got = ask(
        &v.url,
        "GET",
        "/assets/main-1a2b.js",
        &[("range", "bytes=0-3")],
    )
    .await;
    assert_eq!((got.status.as_u16(), got.body.as_str()), (206, "main"));
}

#[tokio::test]
async fn a_path_that_is_no_file_is_the_pages() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("dist");
    built(&dir);
    write(tmp.path(), "secret", "the secret");
    let v = served(paged(&dir, serde_json::json!({}))).await;
    for at in [
        "/robots/42",
        "/robots/",
        "/foo.bar/baz.js",
        "/index.html/more",
        "/favicon.svg/",
        "/docs",
        "/docs/",
        "/assets",
        "/assets/",
        "/.well-known/",
        "/assets/../robots",
        // No spelling of the way out finds what is beside the build.
        "/../secret",
        "/assets/../../secret",
        "/..%2fsecret",
        "/%2e%2e/secret",
        "/%2e%2e%2fsecret",
        "/..%5csecret",
        "//../secret",
        "/secret%00",
        "/%2f..%2f..%2fsecret",
    ] {
        let got = get(&v.url, at).await;
        assert_eq!(
            (got.status.as_u16(), got.body.as_str()),
            (200, INDEX),
            "{at}"
        );
        assert_eq!(
            got.header(header::CONTENT_TYPE),
            "text/html; charset=utf-8",
            "{at}"
        );
    }
    for at in [
        "/assets/main-0000.js",
        "/assets/deep",
        "/assets/deep/",
        "/assets/main-1a2b.js/",
        "/assets%2Fmain-0000.js",
        "/robots/../assets/main-0000.js",
    ] {
        let got = get(&v.url, at).await;
        assert_eq!(
            (got.status.as_u16(), got.body.as_str()),
            (404, "there is no such file in the page\n"),
            "{at}"
        );
        assert_eq!(got.header(header::CACHE_CONTROL), "no-cache", "{at}");
    }
    assert_eq!(get(&v.url, "/%zz").await.status, 400);
}

/// The services, the probes and the app's own routes come before it, and a call
/// to a service this server does not have reads its refusal as JSON.
#[tokio::test]
async fn a_page_is_served_beside_the_rest() {
    let tmp = tempfile::tempdir().unwrap();
    built(tmp.path());
    let v = served(paged(
        tmp.path(),
        serde_json::json!({"assets":"/static/","headers":{"content-security-policy":"default-src 'self'"}}),
    ))
    .await;
    let c = reqwest::Client::new();
    let post = |path: &str| {
        c.post(format!("{}{path}", v.url))
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .body("{}")
            .send()
    };
    assert_eq!(
        post("/app.TenantService/Get")
            .await
            .unwrap()
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        post("/app.TenantService/None")
            .await
            .unwrap()
            .status()
            .as_u16(),
        404
    );
    let res = post("/app.NoService/Get").await.unwrap();
    assert_eq!(res.status().as_u16(), 405);
    assert_eq!(res.headers()["allow"], "GET, HEAD");
    assert_eq!(
        res.json::<serde_json::Value>().await.unwrap(),
        serde_json::json!({"code":"unimplemented","message":"/app.NoService/Get does not take POST; it takes GET, HEAD"})
    );
    assert_eq!(get(&v.url, "/healthz").await.body, "ok\n");

    // What the deployment said of it.
    for (at, status, cache) in [
        ("/", 200, "no-cache"),
        ("/static/main-1a2b.js", 200, IMMUTABLE),
        ("/static/none.js", 404, "no-cache"),
        ("/assets/main-1a2b.js", 200, "no-cache"),
        ("/assets/none.js", 200, "no-cache"),
    ] {
        let got = get(&v.url, at).await;
        assert_eq!(
            (got.status.as_u16(), got.header(header::CACHE_CONTROL)),
            (status, cache),
            "{at}"
        );
        assert_eq!(
            got.header(header::CONTENT_SECURITY_POLICY),
            "default-src 'self'",
            "{at}"
        );
    }
}

#[tokio::test]
async fn a_page_not_built_is_said_and_served_once_it_is() {
    hear();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("not-built");
    let v = served(paged(&dir, serde_json::json!({}))).await;
    for at in ["/", "/robots/42"] {
        let got = get(&v.url, at).await;
        assert_eq!(got.status, 503);
        assert_eq!(
            got.body,
            "the page is not built: there is no index.html where this server looks for it\n"
        );
    }
    assert_eq!(said(&format!("dir={dir:?}")), 1);
    // Built again under the server, of the same size.
    for text in ["main-1111.js", "main-2222.js"] {
        write(&dir, "index.html", text);
        assert_eq!(get(&v.url, "/").await.body, text);
    }
}
