//! A built single-page app served beside the calls, after payday's
//! `web.Page`: one origin for both, so the page asks nothing of another.
//!
//! A path is answered with:
//!
//! - a regular file of the build, with that file;
//! - nothing by that name under the asset directory, with 404: a script
//!   answered with HTML would hide that its bundle is gone;
//! - anything else, a directory and a path that ends in `/` among them, with
//!   `index.html`, since the path is the page's router's. Nothing is listed.
//!
//! The probes, the app's own routes, the files' and every service of this
//! server are asked first ([beside]).
//!
//! Everything in the directory is served to whoever asks, a file whose name
//! begins with a dot too: name the build and not the project. A path cannot
//! name what is outside it; a symbolic link in it is followed.
//!
//! A file is read whole for each request, and its `ETag` is a digest of what
//! was read, so a directory built again under a running server is served as it
//! now is. Nothing is compressed, no `.br` or `.gz` beside a file is chosen,
//! and nothing is rendered: a proxy in front does the first two.
use crate::edge;
use axum::{
    Router,
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use paydirt::asset::handler;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tower::ServiceExt;

/// `serving.page` of `app.json`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// What the build left, with `index.html` in it: a path from where the
    /// server was started, or an absolute one.
    pub dir: PathBuf,
    /// The directory in it whose files are named by a digest of their content,
    /// which a browser keeps for a year without asking. Vite's, `assets`, when
    /// nothing is said; empty is none.
    pub assets: Option<String>,
    /// Headers put on every answer of the page: `content-security-policy`,
    /// who may frame it, `cross-origin-opener-policy`. They depend on what the
    /// page loads, so none is put unasked.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

const INDEX: &str = "index.html";

pub(crate) struct Page {
    dir: PathBuf,
    assets: String,
    headers: HeaderMap,
}

impl Page {
    pub(crate) fn new(config: Config) -> crate::Result<Self> {
        if config.dir.as_os_str().is_empty() {
            return Err("serving.page.dir: name the directory the page is built in".into());
        }
        let mut headers = HeaderMap::new();
        for (name, value) in &config.headers {
            let bad = |e: &dyn std::fmt::Display| format!("serving.page.headers {name}: {e}");
            headers.insert(
                HeaderName::try_from(name.as_str()).map_err(|e| bad(&e))?,
                HeaderValue::try_from(value.as_str()).map_err(|e| bad(&e))?,
            );
        }
        let page = Self {
            assets: clean(config.assets.as_deref().unwrap_or("assets")),
            dir: config.dir,
            headers,
        };
        if !page.dir.join(INDEX).is_file() {
            paydirt::log::say(&format!(
                "level=WARN msg=\"web: there is no page to serve until it is built\" dir={:?}",
                page.dir
            ));
        }
        Ok(page)
    }

    async fn serve(&self, req: Request<Body>) -> Response {
        let (parts, _) = req.into_parts();
        let mut res = if parts.method == Method::GET || parts.method == Method::HEAD {
            self.answer(parts.uri.path(), &parts.method, &parts.headers)
                .await
        } else {
            // As a call to a service that is not here is answered elsewhere:
            // its client reads JSON.
            edge::refused_method(parts.uri.path(), &parts.method)
        };
        for (name, value) in &self.headers {
            res.headers_mut().insert(name.clone(), value.clone());
        }
        res
    }

    async fn answer(&self, path: &str, method: &Method, headers: &HeaderMap) -> Response {
        let Some(path) = unescaped(path) else {
            return text(StatusCode::BAD_REQUEST, "the path is not one");
        };
        let mut name = clean(&path);
        let asset = !self.assets.is_empty()
            && name
                .strip_prefix(&self.assets)
                .is_some_and(|rest| rest.starts_with('/'));
        // The page's relative URLs would resolve against a directory that is not.
        let mut found = if path.ends_with('/') {
            None
        } else {
            self.read(&name).await
        };
        if found.is_none() {
            if asset {
                return text(StatusCode::NOT_FOUND, "there is no such file in the page");
            }
            name = INDEX.into();
            found = self.read(INDEX).await;
        }
        let Some((bytes, digest)) = found else {
            return text(
                StatusCode::SERVICE_UNAVAILABLE,
                "the page is not built: there is no index.html where this server looks for it",
            );
        };
        let mut h = base();
        if asset {
            h.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=31536000, immutable"),
            );
        }
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(media_type(&name)),
        );
        h.insert(
            header::ETAG,
            HeaderValue::try_from(format!("\"{digest}\"")).expect("base64 is a header's"),
        );
        let size = bytes.len() as u64;
        let file = Box::new(futures_util::io::Cursor::new(bytes));
        crate::assets::written(handler::serve_file(method, headers, h, file, size).await)
    }

    /// The regular file `name` and its digest. Whatever keeps it from being
    /// read makes it a file that is not there.
    async fn read(&self, name: &str) -> Option<(Vec<u8>, String)> {
        // Only names go under the directory: on a system where `\` or `c:`
        // means something in a path, a segment with one is no file's.
        let names = |s: &str| {
            let mut all = Path::new(s).components();
            matches!((all.next(), all.next()), (Some(Component::Normal(v)), None) if v == s)
        };
        if !name.split('/').all(names) {
            return None;
        }
        let path = self.dir.join(name);
        tokio::task::spawn_blocking(move || {
            // Asked before it is opened: opening a pipe waits for its writer.
            if !std::fs::metadata(&path).ok()?.is_file() {
                return None;
            }
            let bytes = std::fs::read(&path).ok()?;
            let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(&bytes));
            Some((bytes, digest))
        })
        .await
        .ok()?
    }
}

/// What every answer says: not to be read as another type, and to be asked
/// about before it is used again. With nothing said a browser guesses how long
/// to keep a file, and draws yesterday's page after a deploy.
fn base() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    h
}

fn text(status: StatusCode, say: &str) -> Response {
    let mut res = Response::new(Body::from(format!("{say}\n")));
    *res.status_mut() = status;
    *res.headers_mut() = base();
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    res
}

/// `path` rooted and then cleaned, so that no `..` is left in it, without the
/// `/` in front.
fn clean(path: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for s in path.split('/') {
        match s {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            s => out.push(s),
        }
    }
    out.join("/")
}

/// `path` with its `%` escapes read, and none for one that is not UTF-8 or
/// holds a `%` that is no escape.
fn unescaped(path: &str) -> Option<String> {
    let mut out = Vec::with_capacity(path.len());
    let mut rest = path.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            let mut byte = [0];
            hex::decode_to_slice(tail.get(..2)?, &mut byte).ok()?;
            out.push(byte[0]);
            rest = &tail[2..];
        } else {
            out.push(b);
            rest = tail;
        }
    }
    String::from_utf8(out).ok()
}

/// The type of a file by its name: what a build of a page holds. Another is
/// bytes, and with `nosniff` is not guessed at.
fn media_type(name: &str) -> &'static str {
    let ext = name.rsplit_once('.').map_or("", |(_, e)| e);
    match ext.to_ascii_lowercase().as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "webmanifest" => "application/manifest+json",
        "wasm" => "application/wasm",
        "txt" => "text/plain; charset=utf-8",
        "xml" => "text/xml; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "pdf" => "application/pdf",
        _ => "application/octet-stream",
    }
}

/// Whether `req` says that it is a call, as payday's `web.Rpc` reads it: the
/// content type of a protocol whose requests have one of their own, Connect's
/// version header, or the query of a Connect GET.
fn says_call(req: &Request<Body>) -> bool {
    let header = |name: &str| req.headers().get(name).map_or(&b""[..], |v| v.as_bytes());
    let kind = header("content-type");
    kind.starts_with(b"application/connect+")
        || kind.starts_with(b"application/grpc")
        || !header("connect-protocol-version").is_empty()
        || req.method() == Method::GET
            && req.uri().query().is_some_and(|q| {
                q.split('&')
                    .any(|p| p.strip_prefix("connect=").is_some_and(|v| !v.is_empty()))
            })
}

/// `page` at every path `calls` has no service at, and at a service's for a
/// request that does not say it is a call: a page may name its own paths what
/// it likes. A gRPC client's call goes to `calls` whatever it names, which
/// refuses it as gRPC does.
pub(crate) fn beside(calls: Router, services: HashSet<String>, page: Page) -> Router {
    let page = Arc::new(page);
    let services = Arc::new(services);
    Router::new().fallback(move |req: Request<Body>| {
        let (calls, services, page) = (calls.clone(), services.clone(), page.clone());
        async move {
            let service = req.uri().path().split('/').nth(1).unwrap_or("");
            let grpc = req
                .headers()
                .get(header::CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
            if grpc || services.contains(service) && says_call(&req) {
                match calls.oneshot(req).await {
                    Ok(res) => res,
                    Err(never) => match never {},
                }
            } else {
                page.serve(req).await
            }
        }
    })
}
