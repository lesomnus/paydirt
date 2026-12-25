//! payday's `asset/bridge_test.go`, a test for a test, each named after the
//! one it ports: the bridge on its own -- a stream of messages in, the
//! handler's response out, as a page's sandbox sends and reads them. The
//! browser tests (`scripts/test-asset-sandbox.sh`) have it in a page, against
//! the app's own gate.
use super::bridge::testing::{answer, head, json, message, unjson, value};
use super::bridge::{self, Bridged, CHUNK, MAX_HEAD, METHOD};
use super::handler::*;
use super::handler::{Body, Response};
use super::handler_tests::{Chain, as_, ask_of, id, namespaces, refusal, seeing, serve};
use super::tenants_tests::using;
use super::tests::{digest_of, new_store, new_tenant, upload};
use super::*;
use bytes::Bytes;
use connectrpc::dispatcher::{RequestStream, StreamingResult, UnaryResult};
use connectrpc::{CodecFormat, ConnectError, Dispatcher, ErrorCode, MethodDescriptor};
use flob::{BoxFuture, MemStores};
use futures_util::io::{AsyncRead, AsyncReadExt};
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

/// What one request over the bridge was answered with.
#[derive(Debug, Default)]
struct Bridged_ {
    status: u16,
    headers: BTreeMap<String, Vec<String>>,
    body: Vec<u8>,
    chunks: Vec<usize>,
    /// How the stream ended, if not OK.
    err: Option<ConnectError>,
    /// Whether anything was sent at all.
    sent: bool,
}

impl Bridged_ {
    fn header(&self, k: &str) -> &str {
        self.headers
            .get(&k.to_ascii_lowercase())
            .and_then(|v| v.first())
            .map(String::as_str)
            .unwrap_or("")
    }
}

/// The page's messages: `head`, then `body` in chunks of `chunk` bytes.
fn sent(head: Vec<u8>, body: &[u8], chunk: usize) -> RequestStream {
    let mut all = vec![message(&head)];
    if chunk > 0 {
        all.extend(body.chunks(chunk).map(message));
    }
    Box::pin(stream::iter(all.into_iter().map(Ok)))
}

/// Sends one request over the bridge to `serve`, and reads what it answered.
async fn fetch_with<F, Fut>(serve: F, messages: RequestStream, peer: Option<SocketAddr>) -> Bridged_
where
    F: FnOnce(Request) -> Fut,
    Fut: std::future::Future<Output = Response>,
{
    let mut out = Bridged_::default();
    let s = match bridge::fetch(serve, messages, CodecFormat::Proto, peer).await {
        Ok(s) => s,
        Err(e) => {
            out.err = Some(e);
            return out;
        }
    };
    let mut s = Box::pin(s);
    let mut first = true;
    while let Some(m) = s.next().await {
        let m = match m {
            Ok(m) => m,
            Err(e) => {
                out.err = Some(e);
                break;
            }
        };
        out.sent = true;
        if first {
            (out.status, out.headers) = answer(&m);
            first = false;
        } else {
            let b = value(&m);
            out.chunks.push(b.len());
            out.body.extend_from_slice(&b);
        }
    }
    out
}

async fn fetch(h: &Handler, head: Vec<u8>, body: &[u8], chunk: usize) -> Bridged_ {
    fetch_with(
        |r| h.serve(r),
        sent(head, body, chunk),
        Some(PAGE.parse().unwrap()),
    )
    .await
}

/// The connection a test's requests arrive on.
const PAGE: &str = "192.0.2.1:7";

const OCTETS: (&str, &str) = ("Content-Type", "application/octet-stream");

/// TestTheBridgeUploadsAndDownloadsThroughTheChain.
#[tokio::test]
async fn test_the_bridge_uploads_and_downloads_through_the_chain() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    // The door the handler was made with keeps what it was told: the method,
    // the headers of the head as the call's metadata, and the connection as
    // the peer.
    let chain = Arc::new(as_(tenant));
    struct Shared(Arc<Chain>);
    impl Door for Shared {
        fn call<'a>(
            &'a self,
            call: Call<'a>,
            next: Next<'a>,
        ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
            self.0.call(call, next)
        }
    }
    let h = serve(s, Shared(chain.clone()));

    // More than a chunk and not a whole number of them, so the body goes over
    // several messages each way and the last is short.
    let content = b"0123456789abcdef".repeat((3 * CHUNK + 100) / 16);
    let digest = digest_of(&content);

    let up = fetch(
        &h,
        head(
            "POST",
            "/files/",
            &[OCTETS, ("authorization", "Plain @acme/admin")],
            Some(content.len() as i64),
        ),
        &content,
        1000,
    )
    .await;
    assert!(up.err.is_none(), "{:?}", up.err);
    assert_eq!(up.status, 201, "{}", String::from_utf8_lossy(&up.body));
    assert_eq!(up.header("ETag"), format!("\"{digest}\""));
    assert_eq!(
        serde_json::from_slice::<Value>(&up.body).unwrap(),
        json!({"ref": {"digest": digest, "size": content.len().to_string()}})
    );

    let down = fetch(
        &h,
        head(
            "GET",
            &format!("/files/{}/{digest}", id(&tenant)),
            &[
                ("Accept", "application/json"),
                ("authorization", "Plain @acme/admin"),
            ],
            None,
        ),
        &[],
        0,
    )
    .await;
    assert!(down.err.is_none(), "{:?}", down.err);
    assert_eq!(down.status, 200);
    assert_eq!(down.header("Content-Type"), "application/octet-stream");
    assert_eq!(down.body, content);
    assert_eq!(
        down.chunks,
        vec![CHUNK, CHUNK, CHUNK, content.len() - 3 * CHUNK],
        "a chunk a message, none larger"
    );

    let seen = chain.seen.lock().unwrap().clone();
    let told: Vec<String> = seen
        .iter()
        .enumerate()
        .filter(|(_, m)| m.starts_with("/payday.AssetService/"))
        .map(|(i, m)| format!("{m} {} {}", seen[i + 1], seen[i + 2]))
        .collect();
    assert_eq!(
        told,
        vec![
            format!("{METHOD_UPLOAD} Plain @acme/admin {PAGE}"),
            format!("{METHOD_DOWNLOAD} Plain @acme/admin {PAGE}"),
        ]
    );
}

/// A door that refuses every call, as Go's `refuse` interceptor.
struct Refuse;
impl Door for Refuse {
    fn call<'a>(
        &'a self,
        _: Call<'a>,
        _: Next<'a>,
    ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
        Box::pin(async {
            (
                Err(ConnectError::unauthenticated("who is this")),
                Said::default(),
            )
        })
    }
}

/// TestTheBridgeAnswersARefusalAsTheHandlerWritesIt.
#[tokio::test]
async fn test_the_bridge_answers_a_refusal_as_the_handler_writes_it() {
    let stores = MemStores::new();
    let s = new_store(Arc::new(stores.clone()), Options::default());
    let h = serve(s, Refuse);

    let res = fetch(
        &h,
        head("POST", "/files/", &[OCTETS], Some(10)),
        b"never kept",
        4,
    )
    .await;
    // A response, and the stream OK: the refusal is the handler's answer,
    // which the page's client reads as it reads one over HTTP.
    assert!(res.err.is_none(), "{:?}", res.err);
    assert_eq!(res.status, 401);
    assert_eq!(refusal(&res.body).0, "unauthenticated");
    assert!(namespaces(&stores).await.is_empty());
}

/// TestTheBridgeHoldsAnUploadToTheLimit.
#[tokio::test]
async fn test_the_bridge_holds_an_upload_to_the_limit() {
    let stores = MemStores::new();
    let s = new_store(
        Arc::new(stores.clone()),
        Options {
            upload_limit: 100,
            ..Default::default()
        },
    );
    let tenant = new_tenant();
    let h = serve(s, as_(tenant));

    for (name, length, body) in [
        // Said, and refused before a byte is read.
        ("said", Some(101), vec![1u8; 101]),
        // Not said, and refused as the body passes the limit.
        ("unsaid", None, vec![1u8; 1000]),
    ] {
        let res = fetch(&h, head("POST", "/files/", &[OCTETS], length), &body, 10).await;
        assert!(res.err.is_none(), "{name}: {:?}", res.err);
        assert_eq!(
            res.status,
            413,
            "{name}: {}",
            String::from_utf8_lossy(&res.body)
        );
        assert_eq!(refusal(&res.body).0, "resource_exhausted", "{name}");
    }

    // And an ask, by the size it says.
    let said = ask_of(&digest_of(b"x"), 101);
    let res = fetch(
        &h,
        head(
            "POST",
            "/files/",
            &[("Content-Type", "application/json")],
            Some(said.len() as i64),
        ),
        said.as_bytes(),
        1000,
    )
    .await;
    assert_eq!(res.status, 413, "{}", String::from_utf8_lossy(&res.body));
    assert!(namespaces(&stores).await.is_empty());
}

/// A handler of a test's own, as Go's `http.HandlerFunc`: `f` of the request.
fn answered(status: StatusCode, headers: &[(&'static str, &str)], body: Body) -> Response {
    let mut h = HeaderMap::new();
    for (k, v) in headers {
        h.insert(*k, HeaderValue::from_str(v).unwrap());
    }
    Response {
        status,
        headers: h,
        body,
        close: false,
    }
}

/// TestTheBridgeReadsNoMoreThanTheLengthSaid.
#[tokio::test]
async fn test_the_bridge_reads_no_more_than_the_length_said() {
    let got = Arc::new(Mutex::new(Vec::new()));
    let serve = |r: Request| {
        let got = got.clone();
        async move {
            let mut b = Vec::new();
            let mut body = r.body;
            match body.read_to_end(&mut b).await {
                Err(e) => answered(
                    StatusCode::BAD_REQUEST,
                    &[],
                    Body::Full(e.to_string().into_bytes()),
                ),
                Ok(_) => {
                    *got.lock().unwrap() = b;
                    answered(StatusCode::NO_CONTENT, &[], Body::Empty)
                }
            }
        }
    };

    // Fewer than said is a body that did not arrive whole.
    let res = fetch_with(
        serve,
        sent(head("POST", "/x", &[], Some(10)), b"12345", 2),
        None,
    )
    .await;
    assert!(res.err.is_none(), "{:?}", res.err);
    assert_eq!(res.status, 400);
    assert_eq!(String::from_utf8_lossy(&res.body), "unexpected EOF");

    // More than said is not read.
    let res = fetch_with(
        serve,
        sent(head("POST", "/x", &[], Some(3)), b"12345", 2),
        None,
    )
    .await;
    assert!(res.err.is_none(), "{:?}", res.err);
    assert_eq!(res.status, 204);
    assert_eq!(*got.lock().unwrap(), b"123");
}

/// A reader that gives `0` bytes of what it holds and then fails, as a store
/// that failed half way.
struct Failing(std::io::Cursor<Vec<u8>>);
impl AsyncRead for Failing {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = std::io::Read::read(&mut self.0, buf)?;
        if n == 0 {
            return Poll::Ready(Err(std::io::Error::other("the store failed")));
        }
        Poll::Ready(Ok(n))
    }
}
impl futures_util::io::AsyncSeek for Failing {
    fn poll_seek(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: std::io::SeekFrom,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(0))
    }
}

/// TestTheBridgeSaysAResponseCutShort.
#[tokio::test]
async fn test_the_bridge_says_a_response_cut_short() {
    type Make = fn() -> Response;
    let cases: [(&str, Make); 3] = [
        // Fewer bytes than the head said.
        ("short", || {
            answered(
                StatusCode::OK,
                &[("content-length", "10")],
                Body::Full(b"123".to_vec()),
            )
        }),
        // A file whose reader failed half way: what Go's net/http cuts a
        // response with, as `webcall.Recover` does once some has left.
        ("failed", || {
            answered(
                StatusCode::OK,
                &[("content-length", "10")],
                Body::Reader {
                    reader: Box::new(Failing(std::io::Cursor::new(b"123".to_vec()))),
                    len: 10,
                },
            )
        }),
        // And one that ended before its size.
        ("ended", || {
            answered(
                StatusCode::OK,
                &[("content-length", "10")],
                Body::Reader {
                    reader: Box::new(futures_util::io::Cursor::new(b"123".to_vec())),
                    len: 10,
                },
            )
        }),
    ];
    for (name, make) in cases {
        let res = fetch_with(
            |_| async move { make() },
            sent(head("GET", "/x", &[], None), &[], 0),
            None,
        )
        .await;
        let err = res.err.unwrap_or_else(|| panic!("{name}: not cut"));
        assert_eq!(err.code, ErrorCode::Unavailable, "{name}: {err:?}");
        assert_eq!(res.status, 200, "{name}");
    }

    // A HEAD says a length and sends none, which is whole.
    let res = fetch_with(
        |_| async { answered(StatusCode::OK, &[("content-length", "10")], Body::Empty) },
        sent(head("HEAD", "/x", &[], None), &[], 0),
        None,
    )
    .await;
    assert!(res.err.is_none(), "{:?}", res.err);
}

async fn never(r: Request) -> Response {
    panic!("served {} {}", r.method, r.path)
}

/// TestTheBridgeRefusesWhatIsNotARequest.
#[tokio::test]
async fn test_the_bridge_refuses_what_is_not_a_request() {
    let big = format!(
        r#"{{"method":"GET","path":"/files/","headers":{{"x":["{}"]}}}}"#,
        "a".repeat(MAX_HEAD)
    );
    for (name, h) in [
        ("not json", "GET /"),
        (
            "another host",
            r#"{"method":"GET","path":"//example.com/files/"}"#,
        ),
        (
            "a url",
            r#"{"method":"GET","path":"https://example.com/files/"}"#,
        ),
        ("no method", r#"{"method":"","path":"/files/"}"#),
        ("a bad method", r#"{"method":"G T","path":"/files/"}"#),
        (
            "less than none",
            r#"{"method":"POST","path":"/files/","length":-1}"#,
        ),
        ("too large", big.as_str()),
    ] {
        let res = fetch_with(never, sent(h.as_bytes().to_vec(), &[], 0), None).await;
        let err = res.err.unwrap_or_else(|| panic!("{name}: served"));
        assert_eq!(err.code, ErrorCode::InvalidArgument, "{name}: {err:?}");
        assert!(!res.sent, "{name}");
    }

    // No head.
    let res = fetch_with(never, Box::pin(stream::empty()), None).await;
    assert_eq!(res.err.unwrap().code, ErrorCode::InvalidArgument);
}

/// What the services are mounted with, refusing everything, as Go's test's
/// `refuse` stream interceptors: and how many calls reached it.
#[derive(Clone, Default)]
struct Refusing(Arc<AtomicUsize>);
impl Dispatcher for Refusing {
    fn lookup(&self, _: &str) -> Option<MethodDescriptor> {
        Some(MethodDescriptor::bidi_streaming())
    }
    fn call_unary(
        &self,
        _: &str,
        _: connectrpc::RequestContext,
        _: connectrpc::Payload,
        _: CodecFormat,
    ) -> UnaryResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ConnectError::permission_denied("refused")) })
    }
    fn call_server_streaming(
        &self,
        _: &str,
        _: connectrpc::RequestContext,
        _: Bytes,
        _: CodecFormat,
    ) -> StreamingResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ConnectError::permission_denied("refused")) })
    }
    fn call_client_streaming(
        &self,
        _: &str,
        _: connectrpc::RequestContext,
        _: RequestStream,
        _: CodecFormat,
    ) -> UnaryResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ConnectError::permission_denied("refused")) })
    }
    fn call_bidi_streaming(
        &self,
        _: &str,
        _: connectrpc::RequestContext,
        _: RequestStream,
        _: CodecFormat,
    ) -> StreamingResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ConnectError::permission_denied("refused")) })
    }
}

/// What a dispatcher's stream answered: its messages, or why it failed.
async fn call(
    d: &impl Dispatcher,
    path: &str,
    ctx: connectrpc::RequestContext,
    m: RequestStream,
) -> Result<Vec<Bytes>, ConnectError> {
    let res = d
        .call_bidi_streaming(path, ctx, m, CodecFormat::Proto)
        .await?;
    res.body.collect::<Vec<_>>().await.into_iter().collect()
}

/// TestTheBridgeIsPassedByTheStreamInterceptors.
#[tokio::test]
async fn test_the_bridge_is_passed_by_the_stream_interceptors() {
    let next = Refusing::default();
    let h = serve(
        new_store(Arc::new(MemStores::new()), Options::default()),
        Refuse,
    );
    let d = Bridged::new(next.clone(), Some(h));
    let ctx = || connectrpc::RequestContext::new(HeaderMap::new());
    let asked = || sent(head("GET", "/nowhere", &[], None), &[], 0);

    // The bridge, by the path a server hands a dispatcher -- without its
    // first slash, as drpc's does -- and with it.
    for path in [&METHOD[1..], METHOD] {
        assert_eq!(
            d.lookup(path).map(|m| m.kind),
            Some(connectrpc::MethodKind::BidiStreaming)
        );
        let out = call(&d, path, ctx(), asked()).await.unwrap();
        assert_eq!(answer(&out[0]).0, 404, "the handler's own answer");
    }
    // Every other method is the services', refused.
    let err = call(&d, "app.RobotService/Watch", ctx(), asked())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::PermissionDenied);
    assert_eq!(next.0.load(Ordering::SeqCst), 1);

    // And the name the page sends to.
    assert_eq!(METHOD, "/payday.AssetBridge/Fetch");

    // With no files to serve, the method is the services' too.
    let d = Bridged::new(next.clone(), None);
    let _ = call(&d, &METHOD[1..], ctx(), asked()).await.unwrap_err();
    assert_eq!(next.0.load(Ordering::SeqCst), 2);
}

/// TestTheBridgeAddsNothingOfItsStreamToTheCall: the call is told the
/// headers the head names and nothing the stream carried.
#[tokio::test]
async fn test_the_bridge_adds_nothing_of_its_stream_to_the_call() {
    let stores = MemStores::new();
    let s = new_store(Arc::new(stores.clone()), Options::default());
    let tenant = new_tenant();
    struct Look(Chain, Mutex<Vec<String>>);
    impl Door for Look {
        fn call<'a>(
            &'a self,
            call: Call<'a>,
            next: Next<'a>,
        ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
            self.1.lock().unwrap().extend(
                call.headers
                    .keys()
                    .map(|k| k.as_str().to_owned())
                    .chain(call.peer.map(|p| p.to_string())),
            );
            self.0.call(call, next)
        }
    }
    let look = Arc::new(Look(as_(tenant), Mutex::default()));
    struct Shared(Arc<Look>);
    impl Door for Shared {
        fn call<'a>(
            &'a self,
            call: Call<'a>,
            next: Next<'a>,
        ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
            self.0.call(call, next)
        }
    }
    let d = Bridged::new(Refusing::default(), Some(serve(s, Shared(look.clone()))));

    let mut md = HeaderMap::new();
    md.insert("stream-only", HeaderValue::from_static("1"));
    md.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Plain @acme/admin"),
    );
    let ctx = connectrpc::RequestContext::new(md);
    let m: RequestStream = Box::pin(stream::iter([
        Ok(message(
            br#"{"method":"POST","path":"/files/","headers":{"Content-Type":["application/octet-stream"]},"length":1}"#,
        )),
        Ok(message(b"a")),
    ]));
    let out = call(&d, &METHOD[1..], ctx, m).await.unwrap();
    assert_eq!(answer(&out[0]).0, 201);
    assert_eq!(
        *look.1.lock().unwrap(),
        vec!["content-type".to_owned()],
        "the stream's own metadata is not the call's, and a stream of no connection has no peer"
    );
    assert_eq!(namespaces(&stores).await, vec![namespace_of(&tenant)]);
}

/// Not a port: a message is a `BytesValue` in either codec, and nothing
/// else.
#[test]
fn test_the_bridge_reads_and_writes_bytes_values() {
    for f in [CodecFormat::Proto, CodecFormat::Json] {
        for v in [&b""[..], b"a", &[0u8; 300]] {
            assert_eq!(unjson(f, &json(f, v)).unwrap(), Bytes::copy_from_slice(v));
        }
    }
    assert_eq!(&json(CodecFormat::Json, b"hi")[..], br#""aGk=""#);
    assert_eq!(&json(CodecFormat::Proto, b"hi")[..], b"\x0a\x02hi");
    // A field of another number is skipped; one that runs past the end is no
    // message.
    assert_eq!(
        unjson(CodecFormat::Proto, b"\x10\x05\x0a\x01z").unwrap(),
        Bytes::from_static(b"z")
    );
    assert!(unjson(CodecFormat::Proto, b"\x0a\x05ab").is_err());
    assert!(unjson(CodecFormat::Json, b"12").is_err());
}

/// TestTheBridgeHoldsTheRule: the same handler over the sandbox's bridge,
/// refusing as it refuses over HTTP.
#[tokio::test]
async fn test_the_bridge_holds_the_rule() {
    let (s, take) = using(MemStores::new());
    let (a, b) = (new_tenant(), new_tenant());
    let d = upload(&s, &b, b"B's").await;
    let nobody = digest_of(b"nobody's");
    let h = serve(s, seeing(a, &[b]));
    let get = |path: String| {
        let h = &h;
        async move {
            let got = fetch(h, head("GET", &path, &[], None), &[], 0).await;
            assert!(got.err.is_none(), "{:?}", got.err);
            (got.status, got.body)
        }
    };
    let not_held = get(format!("/files/{}/{nobody}", id(&a))).await;
    assert_eq!(not_held.0, 404);
    take();
    for digest in [&d, &nobody] {
        assert_eq!(get(format!("/files/{}/{digest}", id(&b))).await, not_held);
    }

    let theirs = format!("/files/{}", id(&b));
    let up = fetch(&h, head("POST", &theirs, &[OCTETS], Some(6)), b"into B", 4).await;
    assert_eq!(up.status, 404, "{}", String::from_utf8_lossy(&up.body));
    let json = ("Content-Type", "application/json");
    let ask = ask_of(&d, 3);
    let asked = fetch(&h, head("POST", &theirs, &[json], None), ask.as_bytes(), 64).await;
    assert_eq!((asked.status, asked.body), (404, up.body));
    assert_eq!(take(), 0, "no store was asked anything for a refused call");

    let mine = fetch(
        &h,
        head("POST", "/files/_", &[OCTETS], Some(6)),
        b"into A",
        4,
    )
    .await;
    assert_eq!(mine.status, 201, "{}", String::from_utf8_lossy(&mine.body));
}
