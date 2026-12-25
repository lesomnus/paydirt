//! payday's `asset/handler_test.go` and `asset/ask_test.go`, a test for a
//! test, each named after the one it ports: the handler's core on its own,
//! on a memory store, with a door made by hand. `tests/fleet/assets.rs` has
//! it on the app, behind the app's own gate, and `paydirt-server` over HTTP.
use super::error::said;
use super::handler::*;
use super::tests::{
    Broken, Plain, SECRET, digest_of, each_stores, new_store, new_tenant, read, reference, upload,
};
use super::*;
use connectrpc::{ConnectError, ErrorCode};
use flob::{BoxFuture, MemStores, Meta, Store as _};
use futures_util::io::Cursor;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// A door made by hand, as Go's tests make a chain of interceptors: admits
/// every call as a caller of `tenant`, unless the request says `x-refuse`;
/// says `said` either way; closes `closed`; holds what runs inside to
/// `deadline`; and keeps what it saw.
#[derive(Default)]
pub(super) struct Chain {
    tenant: Option<Tenant>,
    scope: Vec<Tenant>,
    said: Said,
    closed: Option<&'static str>,
    deadline: Option<Duration>,
    calls: AtomicUsize,
    pub(super) seen: Mutex<Vec<String>>,
}

/// Go's `as(tenant, …)`: a caller of `tenant`.
pub(super) fn as_(tenant: Tenant) -> Chain {
    seeing(tenant, &[])
}

/// A caller of `tenant` whom the wall lets see `others` as well.
pub(super) fn seeing(tenant: Tenant, others: &[Tenant]) -> Chain {
    let mut scope = vec![tenant];
    scope.extend(others);
    Chain {
        tenant: Some(tenant),
        scope,
        ..Default::default()
    }
}

impl Door for Chain {
    fn call<'a>(
        &'a self,
        call: Call<'a>,
        next: Next<'a>,
    ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let r = call.request.reference().cloned().unwrap_or_default();
            let h = |k: &str| {
                call.headers
                    .get_all(k)
                    .iter()
                    .map(|v| v.to_str().unwrap().to_owned())
                    .collect::<Vec<_>>()
                    .join(",")
            };
            self.seen.lock().unwrap().extend([
                call.method.to_owned(),
                h("authorization"),
                call.peer.map(|p| p.to_string()).unwrap_or_default(),
                r.url.clone(),
                r.digest.clone(),
            ]);
            let said = self.said.clone();
            if call.headers.contains_key("x-refuse") {
                return (Err(ConnectError::permission_denied("no")), said);
            }
            if self.closed == Some(call.method) {
                return (
                    Err(ConnectError::unimplemented(format!(
                        "{} is closed",
                        call.method
                    ))),
                    said,
                );
            }
            let admitted = Admitted {
                tenant: self.tenant,
                scope: self.scope.clone(),
                nobody: false,
            };
            let res = match self.deadline {
                Some(d) => tokio::time::timeout(d, next(admitted, call.request))
                    .await
                    .unwrap_or_else(|_| Err(ConnectError::deadline_exceeded("deadline exceeded"))),
                None => next(admitted, call.request).await,
            };
            if let Ok(a) = &res
                && let Some(r) = a.reference()
                && !r.url.is_empty()
            {
                self.seen
                    .lock()
                    .unwrap()
                    .push(format!("answered {}", r.url));
            }
            (res, said)
        })
    }
}

pub(super) fn serve(s: Store, door: impl Door + 'static) -> Handler {
    Handler::new(Arc::new(s), Arc::new(door))
}

/// A request of `method` to `path` with `body` and the headers `h`, in
/// pairs; a POST is of the bytes unless it says otherwise.
pub(super) fn request(method: Method, path: &str, body: &[u8], h: &[(&str, &str)]) -> Request {
    let mut headers = HeaderMap::new();
    if method == Method::POST {
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/octet-stream"),
        );
    }
    for (k, v) in h {
        headers.append(
            http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            HeaderValue::from_str(v).unwrap(),
        );
    }
    Request {
        method,
        path: path.into(),
        headers,
        length: Some(body.len() as u64),
        peer: Some("127.0.0.1:4242".parse().unwrap()),
        body: Box::new(Cursor::new(body.to_vec())),
    }
}

/// What `h` answers `r`: the status, the headers, and the body read whole.
pub(super) async fn send(h: &Handler, r: Request) -> (StatusCode, HeaderMap, Vec<u8>, bool) {
    let res = h.serve(r).await;
    let close = res.close;
    (
        res.status,
        res.headers,
        res.body.read_all().await.unwrap(),
        close,
    )
}

pub(super) async fn do_(
    h: &Handler,
    method: Method,
    path: &str,
    body: &[u8],
    hs: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let (s, h, b, _) = send(h, request(method, path, body, hs)).await;
    (s, h, b)
}

fn header<'a>(h: &'a HeaderMap, k: &str) -> &'a str {
    h.get(k).map(|v| v.to_str().unwrap()).unwrap_or("")
}

/// The code and message of a Connect error's JSON.
pub(super) fn refusal(b: &[u8]) -> (String, String) {
    let v: Value =
        serde_json::from_slice(b).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(b)));
    (
        v["code"].as_str().unwrap().to_owned(),
        v["message"].as_str().unwrap_or("").to_owned(),
    )
}

pub(super) fn id(t: &Tenant) -> String {
    crate::format_id(t).unwrap()
}

/// TestHandlerUploadsClaimsAndDownloads.
#[tokio::test]
async fn test_handler_uploads_claims_and_downloads() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    let h = serve(s, as_(tenant));
    let content = b"hello, file";
    let digest = digest_of(content);

    let (st, hs, b) = do_(&h, Method::POST, "/files/", content, &[]).await;
    assert_eq!(st, StatusCode::CREATED, "{}", String::from_utf8_lossy(&b));
    assert_eq!(header(&hs, "content-type"), "application/json");
    assert_eq!(header(&hs, "etag"), format!("\"{digest}\""));
    assert_eq!(header(&hs, "location"), "");
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap(),
        json!({"ref": {"digest": digest, "size": "11"}}),
        "no url: a url is a row's"
    );

    // The same bytes again, which the namespace holds: the same answer, not new.
    let (st, _, _) = do_(
        &h,
        Method::POST,
        &format!("/files/{}", id(&tenant)),
        content,
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Downloaded by its digest at once: the digest is the access right.
    let url = format!("/files/{}/{digest}", id(&tenant));
    let (st, _, b) = do_(&h, Method::GET, &url, b"", &[]).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(b, content);

    let a = h
        .store()
        .claim(&tenant, Some(&reference(&digest, 0)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.reference().unwrap().url, url);

    let (st, hs, b) = do_(&h, Method::GET, &a.reference().unwrap().url, b"", &[]).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(b, content);
    assert_eq!(header(&hs, "content-type"), "application/octet-stream");
    assert_eq!(header(&hs, "x-content-type-options"), "nosniff");
    assert_eq!(header(&hs, "content-disposition"), "attachment");
    assert_eq!(
        header(&hs, "content-security-policy"),
        "default-src 'none'; sandbox"
    );
    assert_eq!(header(&hs, "cache-control"), "private, no-cache");
    assert_eq!(header(&hs, "etag"), format!("\"{digest}\""));
    assert_eq!(header(&hs, "accept-ranges"), "bytes");

    let (st, hs, b) = do_(&h, Method::GET, &url, b"", &[("range", "bytes=7-")]).await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(b, b"file");
    assert_eq!(header(&hs, "content-range"), "bytes 7-10/11");

    let (st, _, b) = do_(
        &h,
        Method::GET,
        &url,
        b"",
        &[("if-none-match", &format!("\"{digest}\""))],
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);
    assert!(b.is_empty());

    let (st, hs, b) = do_(&h, Method::HEAD, &url, b"", &[]).await;
    assert_eq!(st, StatusCode::OK);
    assert!(b.is_empty());
    assert_eq!(header(&hs, "content-length"), "11");
}

/// TestHandlerRoutes. The path without its last slash, which is the upload and
/// not a redirect, is the adapter's mount, and `paydirt-server` tests it.
#[tokio::test]
async fn test_handler_routes() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    let h = serve(s, as_(tenant));
    let digest = digest_of(b"x");
    let t = id(&tenant);
    for path in [
        format!("/files/{}", t.to_uppercase()),
        format!("/files/{}", t.replace('-', "")),
        format!("/files/{}", id(&[0; 16])),
        "/files/robots".into(),
        "/files/@acme".into(),
        format!("/files/@acme/{digest}"),
        "/files/@".into(),
        "/files/__".into(),
        "/files/_/".into(),
        format!("/files/{t}/"),
        format!("/files/{t}/{}", digest.to_uppercase()),
        format!("/files/{t}/{}", digest.trim_start_matches("sha256:")),
        format!("/files/{t}/{digest}/x"),
    ] {
        for m in [Method::GET, Method::POST] {
            let (st, _, b) = do_(&h, m.clone(), &path, b"x", &[]).await;
            assert_eq!(st, StatusCode::NOT_FOUND, "{m} {path}");
            assert_eq!(
                refusal(&b).0,
                "unimplemented",
                "a path that is no route is answered as the app's are"
            );
        }
    }

    let (st, hs, _) = do_(&h, Method::GET, "/files/", b"", &[]).await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(header(&hs, "allow"), "POST");

    let (st, hs, _) = do_(&h, Method::POST, &format!("/files/{t}/{digest}"), b"x", &[]).await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(header(&hs, "allow"), "GET, HEAD");

    let (st, _, _) = do_(
        &h,
        Method::DELETE,
        &format!("/files/{t}/{digest}"),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);

    let (st, _, _) = do_(&h, Method::POST, "/files", b"x", &[]).await;
    assert_eq!(
        st,
        StatusCode::CREATED,
        "the path without its last slash is the upload"
    );
}

/// A body a test fails if anything reads.
struct Unread;
impl futures_util::io::AsyncRead for Unread {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        panic!("the body was read");
    }
}

/// The namespaces `stores` holds anything in.
pub(super) async fn namespaces(stores: &MemStores) -> Vec<String> {
    use futures_util::StreamExt;
    let n = flob::as_namespacer(stores as &dyn Stores).expect("memory names its namespaces");
    n.namespaces().map(|r| r.unwrap()).collect().await
}

/// TestHandlerRefusesTheWrongBody.
#[tokio::test]
async fn test_handler_refuses_the_wrong_body() {
    let tenant = new_tenant();
    let s = new_store(
        Arc::new(MemStores::new()),
        Options {
            upload_limit: 8,
            ..Default::default()
        },
    );
    let h = serve(s, as_(tenant));

    // type
    for ct in [
        "",
        "text/plain",
        "multipart/form-data; boundary=x",
        "application/x-www-form-urlencoded",
        "application/xml",
    ] {
        let mut r = request(Method::POST, "/files/", b"x", &[]);
        r.headers
            .insert("content-type", HeaderValue::from_str(ct).unwrap());
        let (st, _, b, _) = send(&h, r).await;
        assert_eq!(st, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{ct}");
        assert_eq!(refusal(&b).0, "invalid_argument");
    }
    let (st, _, _) = do_(
        &h,
        Method::POST,
        "/files/",
        b"x",
        &[("content-type", "application/octet-stream; charset=binary")],
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "parameters are fine");
    // JSON is an ask, and a body that is not one is refused as one, and not
    // kept as a file.
    let mut r = request(Method::POST, "/files/", b"x", &[]);
    r.headers
        .insert("content-type", HeaderValue::from_static("application/json"));
    let (st, _, b, _) = send(&h, r).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&b)
    );
    assert_eq!(refusal(&b).0, "invalid_argument");
    h.store()
        .claim(&tenant, Some(&reference(&digest_of(b"x"), 0)))
        .await
        .expect("the bytes the upload above sent, and nothing else");

    // a length said to be too long is not read
    let mut r = request(Method::POST, "/files/", b"", &[]);
    r.length = Some(9);
    r.body = Box::new(Unread);
    let (st, _, b, close) = send(&h, r).await;
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
    let (code, msg) = refusal(&b);
    assert_eq!(
        code, "resource_exhausted",
        "the code a gRPC caller is told; the status is what tells it from the rate limit"
    );
    assert!(msg.contains("8 bytes"), "{msg}");
    assert!(
        close,
        "the connection is closed rather than the body drained"
    );

    // a body that is longer than it said
    let stores = Arc::new(MemStores::new());
    let h = serve(
        new_store(
            stores.clone(),
            Options {
                upload_limit: 8,
                ..Default::default()
            },
        ),
        as_(tenant),
    );
    // No length, which is what a stream from a client is: found out only by
    // reading, and nothing of it kept.
    let mut r = request(Method::POST, "/files/", b"0123456789more", &[]);
    r.length = None;
    let (st, _, b, close) = send(&h, r).await;
    assert_eq!(
        st,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        String::from_utf8_lossy(&b)
    );
    assert_eq!(refusal(&b).0, "resource_exhausted");
    assert!(
        close,
        "the server stops reading it and closes the connection rather than drain it"
    );
    assert!(namespaces(&stores).await.is_empty());

    let (st, _, _) = do_(&h, Method::POST, "/files/", b"01234567", &[]).await;
    assert_eq!(st, StatusCode::CREATED, "exactly the limit is taken");
}

/// TestHandlerIsACallToTheChain: what the door reads of a call and what it
/// says back. The metadata a door makes of the headers is the generated
/// door's, which `tests/fleet/assets.rs` holds.
#[tokio::test]
async fn test_handler_is_a_call_to_the_chain() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    let mut said = Said::default();
    said.headers
        .append("set-cookie", HeaderValue::from_static("s=1; Path=/"));
    said.trailers
        .append("x-after", HeaderValue::from_static("yes"));
    let chain = Arc::new(Chain {
        said,
        ..as_(tenant)
    });
    let h = Handler::new(Arc::new(s), chain.clone());
    let t = id(&tenant);

    let (st, hs, b) = do_(
        &h,
        Method::POST,
        &format!("/files/{t}"),
        b"x",
        &[("authorization", "Plain @a/b")],
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{}", String::from_utf8_lossy(&b));
    assert_eq!(header(&hs, "set-cookie"), "s=1; Path=/");
    assert_eq!(header(&hs, "trailer-x-after"), "yes");

    let digest = digest_of(b"x");
    let (st, hs, b) = do_(
        &h,
        Method::GET,
        &format!("/files/{t}/{digest}"),
        b"",
        &[("authorization", "Plain @a/b"), ("x-refuse", "1")],
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(refusal(&b), ("permission_denied".into(), "no".into()));
    assert_eq!(
        header(&hs, "set-cookie"),
        "s=1; Path=/",
        "a refusal carries what the door said as much as an answer does"
    );

    // The request names the namespace -- and for a download the digest --
    // so that an interceptor of the app's own can decide by either.
    assert_eq!(
        *chain.seen.lock().unwrap(),
        [
            METHOD_UPLOAD,
            "Plain @a/b",
            "127.0.0.1:4242",
            &format!("/files/{t}"),
            "",
            METHOD_DOWNLOAD,
            "Plain @a/b",
            "127.0.0.1:4242",
            &format!("/files/{t}/{digest}"),
            &digest,
        ]
    );
}

/// TestHandlerMovesTheBytesAfterTheDeadline: what the door holds a call to is
/// the door's, and a file that takes longer to send is not cut by it.
#[tokio::test]
async fn test_handler_moves_the_bytes_after_the_deadline() {
    each_stores(|stores, _| async move {
        let tenant = new_tenant();
        let chain = Chain {
            deadline: Some(Duration::from_millis(50)),
            ..as_(tenant)
        };
        let h = serve(new_store(stores, Options::default()), chain);
        let slow = async_stream::stream! {
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                yield Ok::<_, std::io::Error>(b"slow ".to_vec());
            }
        };
        use futures_util::TryStreamExt;
        let mut r = request(Method::POST, "/files/", b"", &[]);
        r.length = None;
        r.body = Box::new(Box::pin(slow).into_async_read());
        let (st, _, b, _) = send(&h, r).await;
        assert_eq!(st, StatusCode::CREATED, "{}", String::from_utf8_lossy(&b));
        h.store()
            .claim(
                &tenant,
                Some(&reference(&digest_of(&b"slow ".repeat(5)), 25)),
            )
            .await
            .expect("the whole of it was kept");
    })
    .await;
}

/// TestHandlerAsksNothingOfTheNamespace: with [any_tenant], the namespace in
/// the path says where a file is and not who may have it.
#[tokio::test]
async fn test_handler_asks_nothing_of_the_namespace() {
    let s = Arc::new(new_store(Arc::new(MemStores::new()), Options::default()));
    let (mine, other) = (new_tenant(), new_tenant());
    let content = b"theirs";
    let digest = upload(&s, &other, content).await;
    let missing = digest_of(b"nothing");

    let h = Handler::new(s.clone(), Arc::new(as_(mine))).with_tenant_rule(any_tenant());
    let (st, _, b) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{digest}", id(&other)),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::OK, "the digest is the access right");
    assert_eq!(b, content);

    let (theirs, _, theirs_body) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{missing}", id(&other)),
        b"",
        &[],
    )
    .await;
    let (none, _, none_body) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{missing}", id(&mine)),
        b"",
        &[],
    )
    .await;
    assert_eq!(theirs, StatusCode::NOT_FOUND);
    assert_eq!(none, theirs);
    assert_eq!(none_body, theirs_body);
    assert_eq!(
        refusal(&none_body),
        (
            "not_found".into(),
            "no file of this tenant has this digest".into()
        )
    );

    let more = b"into another namespace";
    let (st, _, b) = do_(
        &h,
        Method::POST,
        &format!("/files/{}", id(&other)),
        more,
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{}", String::from_utf8_lossy(&b));
    read(&s, &other, &digest_of(more))
        .await
        .expect("landed in the namespace the path named");
    assert_eq!(
        read(&s, &mine, &digest_of(more)).await.unwrap_err().code,
        ErrorCode::NotFound,
        "and in no other"
    );

    // A caller of no tenant names the one it means.
    let h = Handler::new(s.clone(), Arc::new(Chain::default())).with_tenant_rule(any_tenant());
    let (st, _, b) = do_(&h, Method::POST, "/files/", content, &[]).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(refusal(&b).0, "failed_precondition");
    let (st, _, _) = do_(
        &h,
        Method::POST,
        &format!("/files/{}", id(&mine)),
        content,
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // And with no door at all, there is nobody whose own tenant an upload
    // that names none could mean.
    let h = Handler::new(s, Arc::new(Open));
    let (st, _, _) = do_(&h, Method::POST, "/files/", content, &[]).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

/// Stores whose namespaces sign download and upload URLs, as flob's S3 stores
/// do, over a memory pool: a download URL names the namespace, the digest and
/// the time it is good for; an upload URL the same, and what is [Signing::put]
/// there waits for a claim of that namespace. `fail` makes every signature
/// fail, `unavailable` every upload's unavailable, and `held` has the store
/// say a file is held that is not.
#[derive(Default)]
pub(super) struct Signing {
    pool: MemStores,
    fail: std::sync::atomic::AtomicBool,
    unavailable: std::sync::atomic::AtomicBool,
    held: std::sync::atomic::AtomicBool,
    uploads: std::sync::Mutex<std::collections::BTreeMap<(String, String), Vec<u8>>>,
    signed: AtomicUsize,
}
impl Signing {
    /// `b` sent to the bucket by the URL of `up`, an ask's answer.
    fn put(&self, up: &Value, b: &[u8]) {
        assert_eq!(up["method"], "PUT", "{up}");
        let url = up["url"].as_str().unwrap();
        let (at, _) = url
            .strip_prefix("https://bucket.example/up/")
            .and_then(|v| v.split_once('?'))
            .unwrap();
        let (ns, d) = at.split_once('/').unwrap();
        assert_eq!(d, digest_of(b), "the signature covers the bytes");
        let key = (ns.to_owned(), d.to_owned());
        self.uploads.lock().unwrap().insert(key, b.to_vec());
    }
}
struct SigningStore {
    of: Arc<Signing>,
    id: String,
    store: Arc<dyn flob::Store>,
}
pub(super) struct Shared(pub(super) Arc<Signing>);
impl Stores for Shared {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        Arc::new(SigningStore {
            of: self.0.clone(),
            id: id.into(),
            store: self.0.pool.store(id),
        })
    }
}
impl flob::Store for SigningStore {
    fn add<'a>(
        &'a self,
        meta: AddMeta,
        reader: &'a mut dyn Source,
    ) -> BoxFuture<'a, flob::Result<Meta>> {
        self.store.add(meta, reader)
    }
    fn stat<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<flob::Info>> {
        self.store.stat(d)
    }
    fn open<'a>(
        &'a self,
        d: &'a flob::Digest,
    ) -> BoxFuture<'a, flob::Result<(Box<dyn BlobReader>, flob::Info)>> {
        self.store.open(d)
    }
    fn label<'a>(
        &'a self,
        d: &'a flob::Digest,
        l: flob::Labels,
    ) -> BoxFuture<'a, flob::Result<()>> {
        self.store.label(d, l)
    }
    fn erase<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<()>> {
        self.of.uploads.lock().unwrap().remove(&self.key(d));
        self.store.erase(d)
    }
    /// What has flob find the memory store's walker beneath this one,
    /// as it finds an S3 store's.
    fn inner(&self) -> Option<&dyn flob::Store> {
        Some(&*self.store)
    }
    fn presigner(&self) -> Option<&dyn flob::Presigner> {
        Some(self)
    }
    fn namespace_uploader(&self) -> Option<&dyn flob::NamespaceUploader> {
        Some(self)
    }
}
impl flob::Presigner for SigningStore {
    fn presign_open<'a>(
        &'a self,
        d: &'a flob::Digest,
        ttl: Duration,
    ) -> BoxFuture<'a, flob::Result<(String, Meta)>> {
        Box::pin(async move {
            if self.of.fail.load(Ordering::SeqCst) {
                return Err(flob::Error::other("the bucket is away"));
            }
            self.store.stat(d).await?;
            Ok((
                format!(
                    "https://bucket.example/{}/{d}?ttl={}s",
                    self.id,
                    ttl.as_secs()
                ),
                Meta {
                    digest: d.clone(),
                    size: 0,
                    labels: Default::default(),
                },
            ))
        })
    }
}
impl SigningStore {
    fn key(&self, d: &flob::Digest) -> (String, String) {
        (self.id.clone(), d.to_string())
    }
}
impl flob::NamespaceUploader for SigningStore {
    fn presign_upload<'a>(
        &'a self,
        d: &'a flob::Digest,
        size: u64,
        ttl: Duration,
    ) -> BoxFuture<'a, flob::Result<flob::PresignedUpload>> {
        Box::pin(async move {
            if self.of.fail.load(Ordering::SeqCst) {
                return Err(flob::Error::other("the bucket is away"));
            }
            if self.of.unavailable.load(Ordering::SeqCst) {
                return Err(flob::Error::PresignUnavailable("the probe: 403".into()));
            }
            if size > 5 << 30 {
                return Err(flob::Error::BlobTooLarge(5 << 30));
            }
            if self.of.held.load(Ordering::SeqCst) {
                return Err(flob::Error::AlreadyExists(d.clone()));
            }
            self.of.signed.fetch_add(1, Ordering::SeqCst);
            Ok(flob::PresignedUpload {
                pooled: false,
                method: "PUT".into(),
                url: format!(
                    "https://bucket.example/up/{}/{d}?ttl={}s",
                    self.id,
                    ttl.as_secs()
                ),
                headers: vec![
                    ("Content-Length".into(), size.to_string()),
                    ("X-Amz-Checksum-Sha256".into(), "c3VtCg==".into()),
                ],
            })
        })
    }
    fn take_upload<'a>(
        &'a self,
        d: &'a flob::Digest,
        size: Option<u64>,
        labels: flob::Labels,
    ) -> BoxFuture<'a, flob::Result<Meta>> {
        Box::pin(async move {
            let b = self.of.uploads.lock().unwrap().get(&self.key(d)).cloned();
            let b = b.ok_or(flob::Error::NotExist)?;
            if size.is_some_and(|n| n != b.len() as u64) {
                return Err(flob::Error::DigestMismatch);
            }
            self.of.uploads.lock().unwrap().remove(&self.key(d));
            let meta = AddMeta {
                labels,
                ..Default::default()
            };
            self.store
                .add(meta, &mut futures_util::io::Cursor::new(b))
                .await
        })
    }
    fn drop_uploads(&self) -> BoxFuture<'_, flob::Result<()>> {
        Box::pin(async move {
            let mut uploads = self.of.uploads.lock().unwrap();
            uploads.retain(|(ns, _), _| *ns != self.id);
            Ok(())
        })
    }
}

/// TestHandlerRedirectsToWhatTheStoreSigned.
#[tokio::test]
async fn test_handler_redirects_to_what_the_store_signed() {
    let signing = Arc::new(Signing::default());
    let s = new_store(
        Arc::new(Shared(signing.clone())),
        Options {
            redirect_ttl: Some(Duration::from_secs(90)),
            ..Default::default()
        },
    );
    let tenant = new_tenant();
    let content = b"from the bucket";
    let digest = upload(&s, &tenant, content).await;
    let path = format!("/files/{}/{digest}", id(&tenant));
    let h = serve(s, as_(tenant));

    let (st, hs, _) = do_(&h, Method::GET, &path, b"", &[]).await;
    assert_eq!(st, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        header(&hs, "location"),
        format!(
            "https://bucket.example/{}/{digest}?ttl=90s",
            namespace_of(&tenant)
        )
    );
    assert_eq!(header(&hs, "cache-control"), "no-store");

    let (st, hs, b) = do_(&h, Method::HEAD, &path, b"", &[]).await;
    assert_eq!(st, StatusCode::OK, "a HEAD is answered here");
    assert!(b.is_empty());
    assert_eq!(header(&hs, "content-length"), "15");

    let (st, hs, b) = do_(&h, Method::GET, &path, b"", &[("x-refuse", "1")]).await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "a refused call is signed nothing"
    );
    assert_eq!(header(&hs, "location"), "");
    assert_eq!(refusal(&b).0, "permission_denied");

    let (st, hs, _) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{}", id(&tenant), digest_of(b"never")),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(header(&hs, "location"), "");

    signing.fail.store(true, Ordering::SeqCst);
    let (st, hs, b) = do_(&h, Method::GET, &path, b"", &[]).await;
    assert_eq!(
        st,
        StatusCode::OK,
        "a store that failed to sign is served from"
    );
    assert_eq!(b, content);
    assert_eq!(header(&hs, "location"), "");

    assert_eq!(
        new_store(Arc::new(MemStores::new()), Options::default()).redirect_ttl(),
        DEFAULT_REDIRECT_TTL
    );
}

/// TestHandlerIsClosedAsACallIs: a method the door closes is answered as a
/// closed call is.
#[tokio::test]
async fn test_handler_is_closed_as_a_call_is() {
    let tenant = new_tenant();
    let chain = Chain {
        closed: Some(METHOD_UPLOAD),
        ..as_(tenant)
    };
    let h = serve(
        new_store(Arc::new(MemStores::new()), Options::default()),
        chain,
    );
    let (st, _, b) = do_(&h, Method::POST, "/files/", b"x", &[]).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(
        refusal(&b),
        ("unimplemented".into(), format!("{METHOD_UPLOAD} is closed"))
    );
}

/// TestHandlerLogsAStoreFailureAndSaysNothingOfIt.
#[tokio::test]
async fn test_handler_logs_a_store_failure_and_says_nothing_of_it() {
    let tenant = new_tenant();
    let h = serve(
        new_store(Arc::new(Broken(MemStores::new())), Options::default()),
        as_(tenant),
    );
    let (st, _, b) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{}", id(&tenant), digest_of(b"x")),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        refusal(&b),
        (
            "internal".into(),
            "the file store failed; it is on the server's log".into()
        )
    );
    assert!(!String::from_utf8_lossy(&b).contains("secret"));
    assert!(said().contains(SECRET), "the cause is for the log");
}

/// Stores whose files panic when one seeks in them.
struct Seekless(MemStores);
impl Stores for Seekless {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        Arc::new(SeeklessStore(Plain(self.0.store(id))))
    }
}
struct SeeklessStore(Plain);
impl flob::Store for SeeklessStore {
    fn add<'a>(
        &'a self,
        meta: AddMeta,
        reader: &'a mut dyn Source,
    ) -> BoxFuture<'a, flob::Result<Meta>> {
        self.0.add(meta, reader)
    }
    fn stat<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<flob::Info>> {
        self.0.stat(d)
    }
    fn open<'a>(
        &'a self,
        d: &'a flob::Digest,
    ) -> BoxFuture<'a, flob::Result<(Box<dyn BlobReader>, flob::Info)>> {
        Box::pin(async move {
            let (r, info) = self.0.open(d).await?;
            Ok((Box::new(Panicky(r)) as Box<dyn BlobReader>, info))
        })
    }
    fn label<'a>(
        &'a self,
        d: &'a flob::Digest,
        l: flob::Labels,
    ) -> BoxFuture<'a, flob::Result<()>> {
        self.0.label(d, l)
    }
    fn erase<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<()>> {
        self.0.erase(d)
    }
}
struct Panicky(Box<dyn BlobReader>);
impl futures_util::io::AsyncRead for Panicky {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
    }
}
impl futures_util::io::AsyncSeek for Panicky {
    fn poll_seek(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: std::io::SeekFrom,
    ) -> std::task::Poll<std::io::Result<u64>> {
        panic!("a seek that fails as a bug does")
    }
}

/// TestHandlerAnswersAPanicInTheTransfer: what panics after the door has
/// answered is a call's panic, logged and answered Internal.
#[tokio::test]
async fn test_handler_answers_a_panic_in_the_transfer() {
    let tenant = new_tenant();
    let s = new_store(Arc::new(Seekless(MemStores::new())), Options::default());
    let digest = upload(&s, &tenant, b"x").await;
    s.claim(&tenant, Some(&reference(&digest, 0)))
        .await
        .unwrap();
    let h = serve(s, as_(tenant));
    let (st, _, b) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{digest}", id(&tenant)),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(refusal(&b), ("internal".into(), "internal error".into()));
    assert!(said().contains(&format!(
        "asset: panic ({METHOD_DOWNLOAD}): a seek that fails as a bug does"
    )));
}

pub(super) fn ask_of(digest: &str, size: i64) -> String {
    json!({"ref": {"digest": digest, "size": size}}).to_string()
}

fn ask_body(content: &[u8]) -> String {
    ask_of(&digest_of(content), content.len() as i64)
}

/// A POST of an ask to `path`, and its answer read as a client reads one.
async fn ask(h: &Handler, path: &str, body: &str) -> (StatusCode, HeaderMap, Value, Vec<u8>) {
    let mut r = request(Method::POST, path, body.as_bytes(), &[]);
    r.headers
        .insert("content-type", HeaderValue::from_static("application/json"));
    let (st, hs, b, _) = send(h, r).await;
    let mut v = Value::Null;
    if st == StatusCode::OK {
        assert_eq!(header(&hs, "content-type"), "application/json");
        v = serde_json::from_slice(&b).unwrap();
        assert!(
            v.get("asset").is_some() != v.get("upload").is_some(),
            "one of the two: {v}"
        );
    }
    (st, hs, v, b)
}

/// TestAnAskOfAStoreThatSignsNothing.
#[tokio::test]
async fn test_an_ask_of_a_store_that_signs_nothing() {
    each_stores(|stores, _| async move {
        let s = Arc::new(new_store(stores, Options::default()));
        let (mine, other) = (new_tenant(), new_tenant());
        let h = Handler::new(s.clone(), Arc::new(as_(mine)));
        let content = b"asked about";
        let m = id(&mine);
        for p in [
            "/files/".to_owned(),
            "/files".into(),
            "/files/_".into(),
            format!("/files/{m}"),
        ] {
            let (st, hs, a, b) = ask(&h, &p, &ask_body(content)).await;
            assert_eq!(st, StatusCode::OK, "{p}: {}", String::from_utf8_lossy(&b));
            assert_eq!(a["upload"]["method"], "POST", "{p}");
            assert_eq!(
                a["upload"]["url"],
                format!("/files/{m}"),
                "the identifier, whatever the path said"
            );
            assert!(a["upload"].get("headers").is_none());
            assert!(a["upload"].get("expires").is_none());
            assert_eq!(header(&hs, "cache-control"), "no-store");
        }

        // Sent where it was told, as the bytes always were.
        let (st, _, _) = do_(&h, Method::POST, &format!("/files/{m}"), content, &[]).await;
        assert_eq!(st, StatusCode::CREATED);

        let (st, _, a, _) = ask(&h, "/files/", &ask_body(content)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            a,
            json!({"asset": {"ref": {"digest": digest_of(content), "size": "11"}}}),
            "nothing to send"
        );

        let (st, _, _, b) = ask(&h, "/files/", &ask_of(&digest_of(content), 12)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        let (code, msg) = refusal(&b);
        assert_eq!(code, "invalid_argument");
        assert!(msg.contains("ref.size"), "{msg}");

        // Held by another tenant's namespace alone: to be sent, as what
        // nobody holds is, and nothing taken into this one.
        let theirs = b"theirs, asked about";
        let d = upload(&s, &other, theirs).await;
        let (st, _, a, _) = ask(&h, "/files/", &ask_body(theirs)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            a,
            json!({"upload": {"method": "POST", "url": format!("/files/{m}")}})
        );
        assert_eq!(
            read(&s, &mine, &d).await.unwrap_err().code,
            ErrorCode::NotFound
        );
    })
    .await;
}

/// TestAnAskIsHeldToTheLimit.
#[tokio::test]
async fn test_an_ask_is_held_to_the_limit() {
    let signing = Arc::new(Signing::default());
    let s = new_store(
        Arc::new(Shared(signing.clone())),
        Options {
            upload_limit: 8,
            ..Default::default()
        },
    );
    let tenant = new_tenant();
    let chain = Arc::new(as_(tenant));
    let h = Handler::new(Arc::new(s), chain.clone());

    let (st, _, _, b) = ask(&h, "/files/", &ask_of(&digest_of(b"nine byte"), 9)).await;
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
    let (code, msg) = refusal(&b);
    assert_eq!(code, "resource_exhausted");
    assert!(msg.contains("8 bytes"));
    assert_eq!(
        chain.calls.load(Ordering::SeqCst),
        0,
        "refused before the door"
    );

    let (st, _, a, _) = ask(&h, "/files/", &ask_of(&digest_of(b"eight by"), 8)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(a["upload"]["method"], "PUT", "exactly the limit is signed");
    assert_eq!(chain.calls.load(Ordering::SeqCst), 1);

    let x = digest_of(b"x");
    for body in [
        String::new(),
        "{}".into(),
        r#"{"embedded": "eA=="}"#.into(),
        r#"{"ref": {"digest": "sha256:00", "size": "1"}}"#.into(),
        format!(r#"{{"ref": {{"digest": "{x}", "size": "-1"}}}}"#),
        format!(r#"{{"ref": {{"digest": "{x}", "size": "1", "url": "/elsewhere"}}}}"#),
        format!(r#"{{"ref": {}{{}}}}"#, " ".repeat(MAX_ASK)),
    ] {
        let (st, _, _, b) = ask(&h, "/files/", &body).await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "{body}: {}",
            String::from_utf8_lossy(&b)
        );
        assert_eq!(refusal(&b).0, "invalid_argument", "{body}");
    }
    assert_eq!(
        chain.calls.load(Ordering::SeqCst),
        1,
        "none of them reached the door"
    );
    assert!(namespaces(&signing.pool).await.is_empty(), "nor was kept");
}

/// TestAnAskWithAFieldThisServerDoesNotKnow.
#[tokio::test]
async fn test_an_ask_with_a_field_this_server_does_not_know() {
    let tenant = new_tenant();
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let h = Handler::new(Arc::new(s), Arc::new(as_(tenant)));
    let x = digest_of(b"x");
    let (st, _, want, _) = ask(&h, "/files/", &ask_of(&x, 1)).await;
    assert_eq!(st, StatusCode::OK);
    for body in [
        format!(r#"{{"ref": {{"digest": "{x}", "size": "1"}}, "mystery": 1}}"#),
        format!(r#"{{"ref": {{"digest": "{x}", "size": "1", "mystery": {{"of": ["it"]}}}}}}"#),
    ] {
        let (st, _, got, b) = ask(&h, "/files/", &body).await;
        assert_eq!(
            st,
            StatusCode::OK,
            "{body}: {}",
            String::from_utf8_lossy(&b)
        );
        assert_eq!(got, want, "{body}");
    }
    // What is known is held to what it was.
    for known in [
        r#"{"ref": {"digest": "sha256:00", "size": "1"}, "mystery": 1}"#.to_owned(),
        format!(r#"{{"ref": {{"digest": "{x}", "size": "one"}}, "mystery": 1}}"#),
        format!(r#"{{"ref": {{"digest": "{x}", "size": "1"}}, "embedded": "eA=="}}"#),
    ] {
        let (st, ..) = ask(&h, "/files/", &known).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{known}");
    }
}

/// TestAnAskOfAStoreThatSignsUploads.
#[tokio::test]
async fn test_an_ask_of_a_store_that_signs_uploads() {
    let signing = Arc::new(Signing::default());
    let s = Arc::new(new_store(
        Arc::new(Shared(signing.clone())),
        Options {
            upload_ttl: Some(Duration::from_secs(40)),
            ..Default::default()
        },
    ));
    let (tenant, other) = (new_tenant(), new_tenant());
    let h = Handler::new(s.clone(), Arc::new(as_(tenant)));
    let content = b"to the bucket";
    let digest = digest_of(content);

    // Held by nobody, and then by another tenant: signed alike.
    let before = std::time::SystemTime::now();
    for _ in 0..2 {
        let (st, _, a, _) = ask(&h, "/files/_", &ask_body(content)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(a["upload"]["method"], "PUT");
        let ns = namespace_of(&tenant);
        assert_eq!(
            a["upload"]["url"],
            format!("https://bucket.example/up/{ns}/{digest}?ttl=40s")
        );
        assert_eq!(
            a["upload"]["headers"],
            json!({"content-length": "13", "x-amz-checksum-sha256": "c3VtCg=="})
        );
        let expires = httpdate_of(a["upload"]["expires"].as_str().unwrap());
        let secs =
            |t: std::time::SystemTime| t.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        assert!(
            secs(expires) >= secs(before) + 40
                && secs(expires) <= secs(std::time::SystemTime::now()) + 40
        );
        upload(&s, &other, content).await;
    }

    // Sent for this one: nothing to send, and nothing signed.
    upload(&s, &tenant, content).await;
    signing.signed.store(0, Ordering::SeqCst);
    let (st, _, a, _) = ask(&h, "/files/", &ask_body(content)).await;
    assert_eq!(st, StatusCode::OK);
    assert!(a.get("asset").is_some(), "{a}");
    assert_eq!(signing.signed.load(Ordering::SeqCst), 0);
}

/// TestAnUploadStraightToTheBucketIsTheTenantsOwn: a claim of the tenant the
/// URL was signed for takes the bytes in, and one of another that knows the
/// digest finds nothing, before that claim and after it.
#[tokio::test]
async fn test_an_upload_straight_to_the_bucket_is_the_tenants_own() {
    let signing = Arc::new(Signing::default());
    let s = Arc::new(new_store(
        Arc::new(Shared(signing.clone())),
        Options::default(),
    ));
    let (b, c) = (new_tenant(), new_tenant());
    let h = Handler::new(s.clone(), Arc::new(as_(b)));
    let content = b"B's, straight to the bucket";
    let (d, n) = (digest_of(content), content.len() as i64);
    let refused = async |t: &Tenant, size: i64| {
        s.claim(t, Some(&reference(&d, size)))
            .await
            .unwrap_err()
            .violations[0]
            .field
            .clone()
    };

    let (_, _, a, _) = ask(&h, "/files/", &ask_body(content)).await;
    assert_eq!(refused(&b, 0).await, "ref.digest", "before the bytes");
    signing.put(&a["upload"], content);
    assert!(read(&s, &b, &d).await.is_err(), "not until a claim");
    let (_, _, again, _) = ask(&h, "/files/", &ask_body(content)).await;
    assert_eq!(again["upload"]["method"], "PUT", "signed again");

    assert_eq!(refused(&c, n).await, "ref.digest");
    for wrong in [n + 1, -1] {
        assert_eq!(refused(&b, wrong).await, "ref.size");
    }
    let got = s.claim(&b, Some(&reference(&d, 0))).await.unwrap().unwrap();
    assert_eq!(got.reference().unwrap().size, n);
    assert_eq!(read(&s, &b, &d).await.unwrap(), content);
    assert_eq!(refused(&c, 0).await, "ref.digest", "the pool has it now");

    // What no row claimed goes with an erasure of it, and with the tenant.
    let sent = async |content: &[u8]| {
        let (_, _, a, _) = ask(&h, "/files/", &ask_body(content)).await;
        signing.put(&a["upload"], content);
        digest_of(content)
    };
    let gone = sent(b"erased").await;
    s.erase(&b, &[&gone]).await.unwrap();
    assert!(s.claim(&b, Some(&reference(&gone, 0))).await.is_err());
    let gone = sent(b"emptied").await;
    assert_eq!(s.empty(&b).await.unwrap(), 1, "the one a claim took in");
    assert!(s.claim(&b, Some(&reference(&gone, 0))).await.is_err());
}

/// TestAnUploadABucketWillNotSignIsRefused,
/// TestAnUploadABucketGaveNoAnswerForIsWaitedFor and
/// TestADeploymentMayTakeTheUploadsItself: the client is not sent to this
/// server instead unless the deployment says so, and a file larger than the
/// bucket takes is too large either way.
#[tokio::test]
async fn test_an_upload_a_bucket_does_not_sign() {
    use crate::refusal::{Reason, reason_of, retry_after};
    let tenant = new_tenant();
    for through in [false, true] {
        let signing = Arc::new(Signing::default());
        let s = Arc::new(new_store(
            Arc::new(Shared(signing.clone())),
            Options {
                upload_limit: 1 << 40,
                upload_through_server: through,
                ..Default::default()
            },
        ));
        let h = Handler::new(s.clone(), Arc::new(as_(tenant)));
        let content = b"a file";
        let d = flob::Digest::from_bytes(content);
        for (not, reason, status) in [
            (
                &signing.unavailable,
                Some(Reason::NoDirectUpload),
                StatusCode::BAD_REQUEST,
            ),
            (&signing.fail, None, StatusCode::SERVICE_UNAVAILABLE),
            (&signing.held, None, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            not.store(true, Ordering::SeqCst);
            let (st, _, a, b) = ask(&h, "/files/", &ask_body(content)).await;
            if through {
                let path = format!("/files/{}", id(&tenant));
                assert_eq!(a, json!({"upload": {"method": "POST", "url": path}}));
            } else {
                assert_eq!(st, status);
                let b = String::from_utf8(b).unwrap();
                assert!(!b.contains("403") && !b.contains("away"), "{b}");
                let err = s.ask(&tenant, &d, 6).await.unwrap_err().into_connect();
                assert_eq!(reason_of(&err), reason);
                let wait = reason.is_none().then_some(super::direct::RETRY_UNANSWERED);
                assert_eq!(retry_after(&err), wait);
            }
            not.store(false, Ordering::SeqCst);
        }
        let (_, _, a, _) = ask(&h, "/files/", &ask_body(content)).await;
        assert_eq!(
            a["upload"]["method"], "PUT",
            "once it signs, through or not"
        );

        let huge = ask_of(&digest_of(b"huge"), (5 << 30) + 1);
        let (st, _, _, b) = ask(&h, "/files/", &huge).await;
        assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(!refusal(&b).1.contains(" bytes"));
    }
    for said_so in [
        "every upload is refused until it does: presigned upload unavailable: the probe: 403",
        "asks are refused until it does: the bucket is away",
        "uploads go through this server (assets.upload_through_server): the bucket is away",
    ] {
        assert!(said().contains(said_so), "{said_so}: {}", said());
    }
}

/// TestACauseIsSaidOnce: not for a request, and again once an hour.
#[test]
fn test_a_cause_is_said_once() {
    let u = super::direct::Unsigned::default();
    let now = flob::SystemTime::now();
    assert!(u.first("a", now));
    assert!(!u.first("a", now));
    assert!(u.first("another", now));
    assert!(u.first("a", now + Duration::from_secs(3600)));
}

/// An RFC 3339 time, as a client reads `expires`.
fn httpdate_of(v: &str) -> std::time::SystemTime {
    let p = |a: usize, b: usize| v[a..b].parse::<i64>().unwrap();
    let (y, m, d, hh, mm, ss) = (p(0, 4), p(5, 7), p(8, 10), p(11, 13), p(14, 16), p(17, 19));
    assert!(v.ends_with('Z'), "{v}");
    // days_from_civil.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    std::time::UNIX_EPOCH + Duration::from_secs((days * 86_400 + hh * 3600 + mm * 60 + ss) as u64)
}

/// TestADownloadToldWhereTheFileIs.
#[tokio::test]
async fn test_a_download_told_where_the_file_is() {
    let signing = Arc::new(Signing::default());
    let s = new_store(
        Arc::new(Shared(signing.clone())),
        Options {
            redirect_ttl: Some(Duration::from_secs(90)),
            ..Default::default()
        },
    );
    let tenant = new_tenant();
    let content = b"from the bucket";
    let digest = upload(&s, &tenant, content).await;
    let path = format!("/files/{}/{digest}", id(&tenant));
    let h = serve(s, as_(tenant));

    let before = std::time::SystemTime::now();
    let (st, hs, b) = do_(
        &h,
        Method::GET,
        &path,
        b"",
        &[("accept", "application/json")],
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hs, "content-type"), "application/json");
    assert_eq!(header(&hs, "cache-control"), "no-store");
    assert_eq!(header(&hs, "vary"), "Accept");
    let loc: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(
        loc["url"],
        format!(
            "https://bucket.example/{}/{digest}?ttl=90s",
            namespace_of(&tenant)
        )
    );
    let expires = httpdate_of(loc["expires"].as_str().unwrap());
    let secs =
        |t: std::time::SystemTime| t.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    assert!(
        secs(expires) >= secs(before) + 90
            && secs(expires) <= secs(std::time::SystemTime::now()) + 90
    );

    for accept in [
        vec![],
        vec![("accept", "*/*")],
        vec![("accept", "application/json, text/plain, */*")],
        vec![("accept", "application/json"), ("accept", "image/*")],
        vec![("accept", "image/avif,image/webp,*/*")],
    ] {
        let (st, _, _) = do_(&h, Method::GET, &path, b"", &accept).await;
        assert_eq!(st, StatusCode::TEMPORARY_REDIRECT, "{accept:?}");
    }

    // A store that signs nothing: the bytes, which the client tells from a
    // location by their type.
    let plain = new_store(Arc::new(MemStoresOf(signing.clone())), Options::default());
    let hp = serve(plain, as_(tenant));
    let (st, hs, b) = do_(
        &hp,
        Method::GET,
        &path,
        b"",
        &[("accept", "application/json")],
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hs, "content-type"), "application/octet-stream");
    assert_eq!(b, content);

    // And one that failed to: the bytes too.
    signing.fail.store(true, Ordering::SeqCst);
    let (st, hs, b) = do_(
        &h,
        Method::GET,
        &path,
        b"",
        &[("accept", "application/json")],
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(header(&hs, "content-type"), "application/octet-stream");
    assert_eq!(b, content);
}

/// The memory pool of a [Signing], with no signing of its own.
struct MemStoresOf(Arc<Signing>);
impl Stores for MemStoresOf {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        self.0.pool.store(id)
    }
}

/// A lookup of the tenants `by_alias` names, as an app's ungated read of a
/// tenant by alias answers: none for an alias of nobody. It keeps what it was
/// asked.
pub(super) fn aliases(
    by_alias: Vec<(&'static str, Tenant)>,
    asked: Arc<Mutex<Vec<String>>>,
) -> Aliases {
    Arc::new(move |alias: String| {
        asked.lock().unwrap().push(alias.clone());
        let found = by_alias.iter().find(|(a, _)| *a == alias).map(|(_, t)| *t);
        Box::pin(async move { Ok(found) })
    })
}

/// TestANameIsSpelledThreeWays.
#[tokio::test]
async fn test_a_name_is_spelled_three_ways() {
    let s = Arc::new(new_store(Arc::new(MemStores::new()), Options::default()));
    let (mine, theirs) = (new_tenant(), new_tenant());
    let asked = Arc::new(Mutex::new(Vec::new()));
    let chain = Arc::new(as_(mine));
    let h = Handler::new(s.clone(), chain.clone())
        .with_aliases(aliases(vec![("acme", theirs)], asked.clone()))
        .with_tenant_rule(any_tenant());
    let content = b"by name";
    let digest = digest_of(content);

    // An upload to `@acme` lands in its tenant's namespace, and one to `_` in
    // the caller's.
    let (st, _, b) = do_(&h, Method::POST, "/files/@acme", content, &[]).await;
    assert_eq!(st, StatusCode::CREATED, "{}", String::from_utf8_lossy(&b));
    read(&s, &theirs, &digest).await.unwrap();
    let (st, _, _) = do_(&h, Method::POST, "/files/_", content, &[]).await;
    assert_eq!(st, StatusCode::CREATED);
    read(&s, &mine, &digest).await.unwrap();

    // Downloaded by each.
    for p in [
        format!("@acme/{digest}"),
        format!("{}/{digest}", id(&theirs)),
        format!("_/{digest}"),
        format!("{}/{digest}", id(&mine)),
    ] {
        let (st, _, b) = do_(&h, Method::GET, &format!("/files/{p}"), b"", &[]).await;
        assert_eq!(st, StatusCode::OK, "{p}");
        assert_eq!(b, content);
    }

    // The door saw the path as sent, and the answer with the identifier.
    {
        let seen = chain.seen.lock().unwrap();
        assert!(seen.contains(&format!("/files/@acme/{digest}")));
        assert!(seen.contains(&format!("answered /files/{}/{digest}", id(&theirs))));
        assert!(seen.contains(&format!("answered /files/{}/{digest}", id(&mine))));
        for v in seen.iter() {
            assert!(
                !v.contains("answered /files/@"),
                "an alias in a URL the server wrote"
            );
            assert!(
                !v.contains("answered /files/_"),
                "`_` in a URL the server wrote"
            );
        }
    }

    // An ask's answer names the identifier.
    let (st, _, a, _) = ask(&h, "/files/@acme", &ask_body(b"asked by alias")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(a["upload"]["url"], format!("/files/{}", id(&theirs)));

    // An alias of nobody is a digest that is not there, in the same words.
    let missing = digest_of(b"nowhere");
    let (none, _, none_body) = do_(
        &h,
        Method::GET,
        &format!("/files/{}/{missing}", id(&mine)),
        b"",
        &[],
    )
    .await;
    let (nobody, _, nobody_body) = do_(
        &h,
        Method::GET,
        &format!("/files/@nobody/{digest}"),
        b"",
        &[],
    )
    .await;
    assert_eq!(nobody, StatusCode::NOT_FOUND);
    assert_eq!(none, nobody);
    assert_eq!(none_body, nobody_body);
    let (st, _, _) = do_(&h, Method::POST, "/files/@nobody", content, &[]).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Looked up only for a call the door admitted.
    asked.lock().unwrap().clear();
    let (st, _, _) = do_(
        &h,
        Method::GET,
        &format!("/files/@acme/{digest}"),
        b"",
        &[("x-refuse", "1")],
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _, _) = do_(
        &h,
        Method::POST,
        "/files/@acme",
        content,
        &[("x-refuse", "1")],
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(
        asked.lock().unwrap().is_empty(),
        "an alias looked up for a call the door refused"
    );

    // `_` is the caller's own, which only the door knows: with no caller, it
    // is nobody's.
    let bare = Handler::new(s.clone(), Arc::new(Open))
        .with_aliases(aliases(vec![("acme", theirs)], asked.clone()));
    for (m, p) in [
        (Method::GET, format!("/files/_/{digest}")),
        (Method::POST, "/files/_".into()),
    ] {
        let (st, _, b) = do_(&bare, m.clone(), &p, content, &[]).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{m} {p}");
        assert_eq!(refusal(&b).0, "failed_precondition");
    }
    let (st, _, _, _) = ask(&bare, "/files/_", &ask_body(content)).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // And without a lookup, `@alias` is no route.
    let plain = Handler::new(s, Arc::new(as_(mine)));
    let (st, _, b) = do_(
        &plain,
        Method::GET,
        &format!("/files/@acme/{digest}"),
        b"",
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(refusal(&b).0, "unimplemented");
}

/// `_` is resolved after the door admitted the call, not before: a caller the
/// door refuses is told so, and not that it is of no tenant.
#[tokio::test]
async fn own_tenant_is_resolved_after_admission() {
    struct Unauthenticated;
    impl Door for Unauthenticated {
        fn call<'a>(
            &'a self,
            _: Call<'a>,
            _: Next<'a>,
        ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
            Box::pin(async {
                (
                    Err(ConnectError::unauthenticated(
                        "recognized credential required",
                    )),
                    Said::default(),
                )
            })
        }
    }
    let h = serve(
        new_store(Arc::new(MemStores::new()), Options::default()),
        Unauthenticated,
    );
    for (m, p) in [
        (Method::POST, "/files/".to_owned()),
        (Method::POST, "/files/_".into()),
        (Method::GET, format!("/files/_/{}", digest_of(b"x"))),
    ] {
        let (st, _, b) = do_(&h, m, &p, b"x", &[]).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED, "{p}");
        assert_eq!(refusal(&b).0, "unauthenticated");
    }
}
