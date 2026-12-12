//! The bridge (payday's `asset/bridge.go`): how a page reaches the [Handler] of
//! the server it runs inside -- the sandbox, an app compiled to `wasm32` --
//! which has no listener to serve it on. Each HTTP request the page's file
//! client would have sent is one stream of [METHOD] on the connection the
//! page's calls already travel, and on this side it is handed to the handler
//! as a [Request]: the same core the native server serves over HTTP, so the
//! same routes, the same gate admitting it as [handler::METHOD_UPLOAD] or
//! [handler::METHOD_DOWNLOAD], the same limit, the same store and the same
//! answers.
//!
//! On the wire, every message each way is a `google.protobuf.BytesValue`:
//!
//! ```text
//! page -> server   {"method": "POST", "path": "/assets/…", "headers": {"k": ["v"]}, "length": 12}
//!                  the body, a chunk a message, then the half-close
//! server -> page   {"status": 201, "headers": {"k": ["v"]}}
//!                  the body, a chunk a message, then the stream's status
//! ```
//!
//! The stream ends OK once a response was written whole; one cut short -- a
//! store that failed half way -- ends `Unavailable`, which is what the page's
//! client (`@lesomnus/payday/sandbox`, `assets.ts`) says of an HTTP response
//! that ended early.
//!
//! # Not on a real server
//!
//! [Bridged] serves it, in the sandbox's worker only: a server with a listener
//! serves the handler on it. And it is served outside the interceptors the
//! services are mounted with (payday's `SkipBridge`): the stream is not a
//! request of the app's, it carries one, and the request it carries is a call
//! of the upload or the download method through the handler's door, which is
//! what authenticates it, asks the policy and is recorded -- once, as over
//! HTTP, where the connection a request arrives on is not asked anything
//! either. Nothing of the stream's own metadata reaches that call: its
//! headers are the ones the head names.
use super::handler::{self, Handler, Request, Response};
use bytes::Bytes;
use connectrpc::dispatcher::{RequestStream, StreamingResult, UnaryResult};
use connectrpc::{CodecFormat, ConnectError, Dispatcher, MethodDescriptor, RequestContext};
use futures_util::io::{AsyncRead, AsyncReadExt};
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// The bridge's one method, of no declared service: what the page's
/// `assets.ts` describes by hand rather than in a `.proto`.
pub const METHOD: &str = "/payday.AssetBridge/Fetch";

/// The most one message of the bridge carries of a body, each way.
pub const CHUNK: usize = 64 << 10;

/// The most the head of a request may be: a method, a path and headers,
/// which a page's file client writes in a few hundred bytes.
pub const MAX_HEAD: usize = 64 << 10;

/// The head of a request over the bridge.
#[derive(Deserialize, Serialize, Default)]
struct Ask {
    #[serde(default)]
    method: String,
    #[serde(default)]
    path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, Vec<String>>>,
    /// The body's, as `Content-Length` says one; none is a body of a length
    /// nobody said, read to its end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    length: Option<i64>,
}

/// The head of a response over the bridge.
#[derive(Deserialize, Serialize)]
struct Answer {
    status: u16,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, Vec<String>>,
}

fn invalid(message: impl Into<String>) -> ConnectError {
    ConnectError::invalid_argument(message.into())
}

/// A response that ended before all of it was written.
pub fn cut() -> ConnectError {
    ConnectError::unavailable("the answer was cut short")
}

/// The value of one message, a `BytesValue` in `format`.
fn decode(format: CodecFormat, m: &[u8]) -> Result<Bytes, ConnectError> {
    let bad = || invalid("the bridge carries google.protobuf.BytesValue");
    match format {
        CodecFormat::Json => {
            use base64::Engine;
            let s: String = serde_json::from_slice(m).map_err(|_| bad())?;
            let e = base64::engine::general_purpose::GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                base64::engine::GeneralPurposeConfig::new()
                    .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
            );
            let url = base64::engine::general_purpose::GeneralPurpose::new(
                &base64::alphabet::URL_SAFE,
                base64::engine::GeneralPurposeConfig::new()
                    .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
            );
            e.decode(&s)
                .or_else(|_| url.decode(&s))
                .map(Bytes::from)
                .map_err(|_| bad())
        }
        _ => {
            // Field 1, length-delimited; the last one wins, and any other
            // field is skipped, as a decoder of the message does.
            let mut value = Bytes::new();
            let mut at = 0;
            let varint = |at: &mut usize| -> Option<u64> {
                let mut v = 0u64;
                for shift in (0..64).step_by(7) {
                    let b = *m.get(*at)?;
                    *at += 1;
                    v |= u64::from(b & 0x7f) << shift;
                    if b < 0x80 {
                        return Some(v);
                    }
                }
                None
            };
            while at < m.len() {
                let key = varint(&mut at).ok_or_else(bad)?;
                let skip = match key & 7 {
                    0 => {
                        varint(&mut at).ok_or_else(bad)?;
                        0
                    }
                    1 => 8,
                    5 => 4,
                    2 => {
                        let n =
                            usize::try_from(varint(&mut at).ok_or_else(bad)?).map_err(|_| bad())?;
                        if key >> 3 == 1 {
                            let end = at
                                .checked_add(n)
                                .filter(|&e| e <= m.len())
                                .ok_or_else(bad)?;
                            value = Bytes::copy_from_slice(&m[at..end]);
                        }
                        n
                    }
                    _ => return Err(bad()),
                };
                at = at
                    .checked_add(skip)
                    .filter(|&e| e <= m.len())
                    .ok_or_else(bad)?;
            }
            Ok(value)
        }
    }
}

/// `value` as one message, a `BytesValue` in `format`.
fn encode(format: CodecFormat, value: &[u8]) -> Bytes {
    match format {
        CodecFormat::Json => {
            use base64::Engine;
            let s = base64::engine::general_purpose::STANDARD.encode(value);
            Bytes::from(serde_json::to_vec(&s).unwrap_or_default())
        }
        _ => {
            if value.is_empty() {
                return Bytes::new();
            }
            let mut out = Vec::with_capacity(value.len() + 11);
            out.push(0x0a);
            let mut n = value.len() as u64;
            while n >= 0x80 {
                out.push((n as u8) | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
            out.extend_from_slice(value);
            Bytes::from(out)
        }
    }
}

/// What the stream's messages say, after its head: the body of the request,
/// as the handler reads it. No more than the length the head said -- the rest
/// is not read -- and a body that ends before it is an unexpected EOF.
struct Pipe<S> {
    messages: S,
    format: CodecFormat,
    buf: Bytes,
    /// What is left of the length said; none for a length nobody said.
    rest: Option<u64>,
    done: bool,
}

impl<S> AsyncRead for Pipe<S>
where
    S: Stream<Item = Result<Bytes, ConnectError>> + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = &mut *self;
        if out.is_empty() || this.rest == Some(0) {
            return Poll::Ready(Ok(0));
        }
        loop {
            if !this.buf.is_empty() {
                let mut n = out.len().min(this.buf.len());
                if let Some(rest) = this.rest {
                    n = n.min(usize::try_from(rest).unwrap_or(usize::MAX));
                }
                out[..n].copy_from_slice(&this.buf[..n]);
                let _ = this.buf.split_to(n);
                if let Some(rest) = &mut this.rest {
                    *rest -= n as u64;
                }
                return Poll::Ready(Ok(n));
            }
            if this.done {
                return Poll::Ready(match this.rest {
                    Some(_) => Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF",
                    )),
                    None => Ok(0),
                });
            }
            match this.messages.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => this.done = true,
                Poll::Ready(Some(Err(e))) => {
                    this.done = true;
                    return Poll::Ready(Err(std::io::Error::other(e)));
                }
                Poll::Ready(Some(Ok(m))) => match decode(this.format, &m) {
                    Ok(b) => this.buf = b,
                    Err(e) => {
                        this.done = true;
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            e,
                        )));
                    }
                },
            }
        }
    }
}

/// The request the head `messages` begins with says, with the rest of the
/// stream as its body.
async fn request<S>(
    mut messages: S,
    format: CodecFormat,
    peer: Option<SocketAddr>,
) -> Result<Request, ConnectError>
where
    S: Stream<Item = Result<Bytes, ConnectError>> + Unpin + flob::MaybeSend + 'static,
{
    let Some(head) = messages.next().await else {
        return Err(invalid(
            "the bridge carries a request, and this stream ended before its head",
        ));
    };
    let head = decode(format, &head?)?;
    if head.len() > MAX_HEAD {
        return Err(invalid(format!(
            "the head of a request is at most {MAX_HEAD} bytes"
        )));
    }
    let ask: Ask = serde_json::from_slice(&head).map_err(|e| {
        invalid(format!(
            "the head of a request is JSON of its method, path and headers: {e}"
        ))
    })?;
    // A path on this server and nothing else, as the page's client only ever
    // sends: the bridge is not a way to name another host.
    if !ask.path.starts_with('/') || ask.path.starts_with("//") {
        return Err(invalid(format!(
            "the path {:?} is not a path on this server",
            ask.path
        )));
    }
    // Said, since a request is what was sent.
    if ask.method.is_empty() {
        return Err(invalid("the head of a request says its method"));
    }
    let length = match ask.length {
        Some(n) if n < 0 => {
            return Err(invalid("the length of a body is not less than nothing"));
        }
        n => n.map(|n| n as u64),
    };
    let bad = |e: &dyn std::fmt::Display| invalid(format!("the head of a request: {e}"));
    let method = Method::from_bytes(ask.method.as_bytes()).map_err(|e| bad(&e))?;
    let uri: http::Uri = ask.path.parse().map_err(|e| bad(&e))?;
    let mut headers = HeaderMap::new();
    for (k, vs) in ask.headers.unwrap_or_default() {
        let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| bad(&e))?;
        for v in vs {
            headers.append(
                name.clone(),
                HeaderValue::from_str(&v).map_err(|e| bad(&e))?,
            );
        }
    }
    Ok(Request {
        method,
        path: uri.path().to_owned(),
        headers,
        length,
        // The connection is the peer, as it is of a call on it, where the
        // server knows one.
        peer,
        body: Box::new(Pipe {
            messages,
            format,
            buf: Bytes::new(),
            rest: length,
            done: false,
        }),
    })
}

/// The stream of messages `res` is written back as: its head, and then its
/// body in chunks of [CHUNK]; a body shorter than the `Content-Length` the
/// head said ends the stream [cut].
fn written(
    res: Response,
    method: Method,
    format: CodecFormat,
) -> impl Stream<Item = Result<Bytes, ConnectError>> {
    let Response {
        status,
        headers,
        body,
        close: _,
    } = res;
    // What the head says the body is: none for a HEAD, a 204 and a 304,
    // which have none whatever the header says.
    let length = (method != Method::HEAD
        && status != StatusCode::NO_CONTENT
        && status != StatusCode::NOT_MODIFIED)
        .then(|| headers.get(header::CONTENT_LENGTH))
        .flatten()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    let mut said: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in &headers {
        said.entry(k.as_str().to_owned())
            .or_default()
            .push(String::from_utf8_lossy(v.as_bytes()).into_owned());
    }
    let head = serde_json::to_vec(&Answer {
        status: status.as_u16(),
        headers: said,
    })
    .unwrap_or_default();
    async_stream::stream! {
        yield Ok(encode(format, &head));
        let mut sent = 0u64;
        let mut failed = false;
        match body {
            handler::Body::Empty => {}
            handler::Body::Full(b) => {
                for c in b.chunks(CHUNK) {
                    sent += c.len() as u64;
                    yield Ok(encode(format, c));
                }
            }
            handler::Body::Reader { mut reader, len } => {
                let mut left = len;
                while left > 0 && !failed {
                    let want = CHUNK.min(usize::try_from(left).unwrap_or(CHUNK));
                    let mut buf = vec![0; want];
                    let mut n = 0;
                    // A message a chunk, whole but for the last.
                    while n < want {
                        match reader.read(&mut buf[n..]).await {
                            Ok(0) => break,
                            Ok(k) => n += k,
                            Err(e) => {
                                super::error::log(&format!("asset: the bridge's answer: {e}"));
                                failed = true;
                                break;
                            }
                        }
                    }
                    if n == 0 {
                        break;
                    }
                    buf.truncate(n);
                    left -= n as u64;
                    sent += n as u64;
                    yield Ok(encode(format, &buf));
                    if n < want {
                        break;
                    }
                }
            }
        }
        if failed || length.is_some_and(|l| l != sent) {
            yield Err(cut());
        }
    }
}

/// Serves the request the stream `messages` carries with `serve`, and answers
/// the stream it is written back as; a head that is no request is refused
/// InvalidArgument before anything is served.
pub async fn fetch<S, F, Fut>(
    serve: F,
    messages: S,
    format: CodecFormat,
    peer: Option<SocketAddr>,
) -> Result<impl Stream<Item = Result<Bytes, ConnectError>>, ConnectError>
where
    S: Stream<Item = Result<Bytes, ConnectError>> + Unpin + flob::MaybeSend + 'static,
    F: FnOnce(Request) -> Fut,
    Fut: Future<Output = Response>,
{
    let r = request(messages, format, peer).await?;
    let method = r.method.clone();
    let res = serve(r).await;
    Ok(written(res, method, format))
}

#[cfg(not(target_arch = "wasm32"))]
type Held = Arc<Handler>;
#[cfg(target_arch = "wasm32")]
type Held = send_wrapper::SendWrapper<Arc<Handler>>;

/// `next`, with [METHOD] served by a handler in front of it: what a sandbox's
/// worker serves its connections with. Every other method is `next`'s; and
/// this one is never `next`'s, so none of the interceptors `next` mounted its
/// services with is asked of it (payday's `SkipBridge`).
pub struct Bridged<D> {
    next: D,
    handler: Option<Held>,
}

impl<D> Bridged<D> {
    /// `next`, with `handler`'s files served on [METHOD]; without one, as
    /// `next` is, and the page is told the method is not one of the server's.
    pub fn new(next: D, handler: Option<Handler>) -> Self {
        Self {
            next,
            handler: handler.map(|h| wrap(Arc::new(h))),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn wrap(h: Arc<Handler>) -> Held {
    h
}
#[cfg(target_arch = "wasm32")]
fn wrap(h: Arc<Handler>) -> Held {
    send_wrapper::SendWrapper::new(h)
}
#[cfg(not(target_arch = "wasm32"))]
fn held(h: &Held) -> Arc<Handler> {
    h.clone()
}
#[cfg(target_arch = "wasm32")]
fn held(h: &Held) -> Arc<Handler> {
    Arc::clone(h)
}

fn is_bridge(path: &str) -> bool {
    path.strip_prefix('/').unwrap_or(path) == &METHOD[1..]
}

impl<D: Dispatcher> Dispatcher for Bridged<D> {
    fn lookup(&self, path: &str) -> Option<MethodDescriptor> {
        if self.handler.is_some() && is_bridge(path) {
            return Some(MethodDescriptor::bidi_streaming());
        }
        self.next.lookup(path)
    }
    fn call_unary(
        &self,
        path: &str,
        ctx: RequestContext,
        request: connectrpc::Payload,
        format: CodecFormat,
    ) -> UnaryResult {
        self.next.call_unary(path, ctx, request, format)
    }
    fn call_server_streaming(
        &self,
        path: &str,
        ctx: RequestContext,
        request: Bytes,
        format: CodecFormat,
    ) -> StreamingResult {
        self.next.call_server_streaming(path, ctx, request, format)
    }
    fn call_client_streaming(
        &self,
        path: &str,
        ctx: RequestContext,
        requests: RequestStream,
        format: CodecFormat,
    ) -> UnaryResult {
        self.next.call_client_streaming(path, ctx, requests, format)
    }
    fn call_bidi_streaming(
        &self,
        path: &str,
        ctx: RequestContext,
        requests: RequestStream,
        format: CodecFormat,
    ) -> StreamingResult {
        let Some(h) = self.handler.as_ref().filter(|_| is_bridge(path)) else {
            return self.next.call_bidi_streaming(path, ctx, requests, format);
        };
        let h = held(h);
        // Only what the server knows of the connection: nothing of the
        // stream's metadata is the call's.
        let peer = ctx.extensions().get::<SocketAddr>().copied();
        let work = async move {
            let out = fetch(|r| async move { h.serve(r).await }, requests, format, peer).await?;
            Ok(connectrpc::response::Response::new(boxed(out)))
        };
        #[cfg(target_arch = "wasm32")]
        let work = send_wrapper::SendWrapper::new(work);
        Box::pin(work)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn boxed(
    s: impl Stream<Item = Result<Bytes, ConnectError>> + Send + 'static,
) -> connectrpc::handler::BoxStream<Result<Bytes, ConnectError>> {
    Box::pin(s)
}
#[cfg(target_arch = "wasm32")]
fn boxed(
    s: impl Stream<Item = Result<Bytes, ConnectError>> + 'static,
) -> connectrpc::handler::BoxStream<Result<Bytes, ConnectError>> {
    Box::pin(send_wrapper::SendWrapper::new(s))
}

#[cfg(test)]
pub(crate) mod testing {
    //! What the tests of the bridge send and read.
    use super::*;

    /// A head, as the page's client writes one.
    pub fn head(
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        length: Option<i64>,
    ) -> Vec<u8> {
        let mut h: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (k, v) in headers {
            h.entry((*k).to_owned()).or_default().push((*v).to_owned());
        }
        serde_json::to_vec(&Ask {
            method: method.into(),
            path: path.into(),
            headers: Some(h),
            length,
        })
        .unwrap()
    }

    pub fn message(value: &[u8]) -> Bytes {
        encode(CodecFormat::Proto, value)
    }

    pub fn value(m: &[u8]) -> Bytes {
        decode(CodecFormat::Proto, m).unwrap()
    }

    /// The status and headers of an answer's head.
    pub fn answer(m: &[u8]) -> (u16, BTreeMap<String, Vec<String>>) {
        let a: Answer = serde_json::from_slice(&value(m)).unwrap();
        (a.status, a.headers)
    }

    pub fn json(format: CodecFormat, value: &[u8]) -> Bytes {
        encode(format, value)
    }
    pub fn unjson(format: CodecFormat, m: &[u8]) -> Result<Bytes, ConnectError> {
        decode(format, m)
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
fn bridged_anywhere(h: Arc<Handler>, m: RequestStream) {
    fn send<T: Send>(_: T) {}
    send(fetch(
        |r| async move { h.serve(r).await },
        m,
        CodecFormat::Proto,
        None,
    ));
}
