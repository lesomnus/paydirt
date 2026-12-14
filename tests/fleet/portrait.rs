//! A holder's picture as an image a page puts in `<img src>` (payday's
//! `internal/apptest/cmd/portrait.go`): a route of this app's own,
//! `GET /holders/{id}/portrait`, served as `HolderService/Get` through the
//! router the calls are served with (`paydirt_server::webcall`).
//!
//! As the RPC and not as a method of its own, because there is an RPC to
//! name: a picture of somebody is a read of the holder that asked for the
//! picture. So whoever may not read the holder may not see it, the wall hides
//! a holder of another tenant here as it does there, the limiter counts it
//! from the caller's bucket, and the access record files it under the RPC. A
//! download of `/assets/` asks nothing of the tenant in its path -- the digest
//! is the access right; this asks the row.
use crate::{proto::app::Holder, transport::Database};
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::ConnectError;
use futures_util::{AsyncReadExt, StreamExt};
use paydirt_server::{
    axum::{
        Router,
        body::{Body, Bytes},
        extract::{Path, Request},
        http::{HeaderValue, header},
        response::Response,
        routing::get,
    },
    webcall::{self, Door},
};

/// The RPC the route is served as.
pub const METHOD: &str = "/app.HolderService/Get";

/// The route, on `db`'s files, through `door`.
pub fn routes(db: &Database, door: &Door) -> Router {
    let (db, door) = (db.clone(), door.clone());
    Router::new().route(
        "/holders/{id}/portrait",
        get(move |Path(id): Path<String>, r: Request| {
            let (db, door) = (db.clone(), door.clone());
            webcall::recover(METHOD, async move { portrait(&db, &door, &id, r).await })
        }),
    )
}

async fn portrait(db: &Database, door: &Door, id: &str, r: Request) -> Response {
    let none = Default::default();
    // The one spelling, as `/assets/` takes a tenant: another would be a
    // second URL of the same picture.
    let Some(holder) = paydirt::parse_id(id).filter(|h| paydirt::format_id(h).as_deref() == Some(id)) else {
        return webcall::refuse(ConnectError::invalid_argument("a holder is named by its identifier"), &none);
    };
    let req: crate::proto::app::HolderGetRequest = match serde_json::from_value(serde_json::json!({
        "ref": {"id": STANDARD.encode(holder)},
        "select": {"portrait": true},
    })) {
        Ok(v) => v,
        Err(e) => return webcall::refuse(ConnectError::internal(format!("portrait: {e}")), &none),
    };
    let (parts, _) = r.into_parts();
    let called = match door.call(&parts, METHOD, Bytes::from(req.encode_to_vec())).await {
        Ok(c) => c,
        Err(refused) => return paydirt_server::axum::response::IntoResponse::into_response(refused),
    };
    let said = called.said;
    let v = match Holder::decode_from_slice(&called.message) {
        Ok(v) => v,
        Err(e) => return webcall::refuse(ConnectError::internal(format!("portrait: {e}")), &said),
    };
    let held = serde_json::to_value(&v)
        .ok()
        .and_then(|v| paydirt::asset::Asset::from_json(&v["portrait"]).ok())
        .and_then(|a| paydirt::asset::ref_of(&a).ok().flatten());
    let (Some(held), Some(store)) = (held, db.assets()) else {
        // A holder with no picture, or one this server did not write: the
        // holder is there, and the caller was allowed to know that much.
        return webcall::refuse(ConnectError::not_found("this holder has no portrait"), &said);
    };
    let Some(tenant) = held.tenant else {
        return webcall::refuse(ConnectError::not_found("this holder has no portrait"), &said);
    };
    // The file is opened once the chain has answered, outside the call.
    let (mut f, size, _) = match store.open(&tenant, &held.digest).await {
        Ok(v) => v,
        Err(e) => return webcall::refuse(e.into_connect(), &said),
    };
    // What the bytes are, and not what the upload said they were: a type a
    // request names is the uploader's word, and `image/svg+xml` is a
    // document that runs script. Only the kinds an `<img>` renders and
    // nothing executes are said; anything else is bytes.
    let mut head = vec![0; 512.min(size as usize)];
    if f.read_exact(&mut head).await.is_err() {
        return webcall::refuse(ConnectError::internal("the portrait could not be read"), &said);
    }
    let kind = image_kind(&head).unwrap_or("application/octet-stream");
    let rest = futures_util::stream::unfold(f, |mut f| async move {
        let mut buf = vec![0; 64 << 10];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<_, std::io::Error>(Bytes::from(buf)), f))
            }
            Err(e) => Some((Err(e), f)),
        }
    });
    let body = futures_util::stream::once(async move { Ok(Bytes::from(head)) }).chain(rest);
    let mut res = Response::new(Body::from_stream(body));
    let h = res.headers_mut();
    for (k, v) in said.iter() {
        h.append(k.clone(), v.clone());
    }
    // The rest is `/assets/`'s: told not to be sniffed or framed, run nothing
    // if opened as a document, and asked for again each time, since whoever
    // asks next may not be somebody who sees this holder.
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; sandbox"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-cache"));
    if let Ok(tag) = HeaderValue::from_str(&format!("\"{}\"", held.digest)) {
        h.insert(header::ETAG, tag);
    }
    res
}

/// The image the bytes begin as, of the kinds an `<img>` renders and nothing
/// executes: what `http.DetectContentType` says of them.
fn image_kind(b: &[u8]) -> Option<&'static str> {
    if b.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if b.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if b.starts_with(b"GIF87a") || b.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if b.len() >= 14 && &b[..4] == b"RIFF" && &b[8..14] == b"WEBPVP" {
        Some("image/webp")
    } else {
        None
    }
}
