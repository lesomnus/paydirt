//! The file handler (`paydirt::asset::handler`) on the native server: an axum
//! router at the store's path, and at the path without its last slash.
//!
//! The request's body is read as the handler reads it, as it arrives, and
//! the answer's is written as the store reads it; neither is held whole. Only
//! the Connect service is held to `deadline_ms` and `max_message_bytes`: a
//! file has its own limit, the store's `max_upload_size`.
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderValue, header};
use axum::response::Response;
use futures_util::{StreamExt, TryStreamExt};
use paydirt::asset::handler::{self, Handler};
use std::net::SocketAddr;
use std::sync::Arc;

/// How much of a file is written at a time.
const CHUNK: usize = 64 << 10;

/// The routes of `h`: its store's path, everything under it, and the path
/// without its last slash -- a POST there is the upload, and not a redirect a
/// client follows with a GET.
pub fn router(h: Handler) -> Router {
    let h = Arc::new(h);
    let (path, bare) = h.paths();
    let route = move |req: Request| {
        let h = h.clone();
        async move { serve(&h, req).await }
    };
    let mut r = Router::new()
        .route(
            &format!("{path}{{*rest}}"),
            axum::routing::any(route.clone()),
        )
        .route(&path, axum::routing::any(route.clone()));
    if !bare.is_empty() {
        r = r.route(&bare, axum::routing::any(route));
    }
    r
}

/// Answers `req` with `h`.
pub async fn serve(h: &Handler, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());
    let body = body
        .into_data_stream()
        .map_err(std::io::Error::other)
        .into_async_read();
    let res = h
        .serve(handler::Request {
            method: parts.method,
            path: parts.uri.path().to_owned(),
            headers: parts.headers,
            length,
            // The server's own listener says who sent it; `axum::serve` does
            // with `ConnectInfo`.
            peer: parts.extensions.get::<SocketAddr>().copied().or_else(|| {
                parts
                    .extensions
                    .get::<axum::extract::ConnectInfo<SocketAddr>>()
                    .map(|c| c.0)
            }),
            body: Box::new(body),
        })
        .await;
    written(res)
}

/// `res` as the server writes it.
pub(crate) fn written(res: handler::Response) -> Response {
    let mut out = Response::new(match res.body {
        handler::Body::Empty => Body::empty(),
        handler::Body::Full(b) => Body::from(b),
        handler::Body::Reader { reader, len } => Body::from_stream(chunks(reader, len)),
    });
    *out.status_mut() = res.status;
    *out.headers_mut() = res.headers;
    if res.close {
        // The rest of the request's body is not read, so the connection is
        // closed rather than drained.
        out.headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    out
}

/// `len` bytes of `r`, a chunk at a time.
fn chunks(
    r: Box<dyn paydirt::asset::flob::BlobReader>,
    len: u64,
) -> impl futures_util::Stream<Item = std::io::Result<Bytes>> + Send {
    use futures_util::io::AsyncReadExt;
    futures_util::stream::unfold((r, len), |(mut r, left)| async move {
        if left == 0 {
            return None;
        }
        let mut buf = vec![0; CHUNK.min(left as usize)];
        match r.read(&mut buf).await {
            Ok(0) => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the file ended before its size",
                )),
                (r, 0),
            )),
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), (r, left - n as u64)))
            }
            Err(e) => Some((Err(e), (r, 0))),
        }
    })
    .boxed()
}
