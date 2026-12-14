//! The files of a server from Rust (payday's `asset/assetclient`): the other
//! end of [super::handler], for an operator's command line, a service calling
//! another, or a test.
//!
//! ```no_run
//! # async fn f() -> Result<(), connectrpc::ConnectError> {
//! use paydirt::asset::client::{Client, Upload};
//! let files = Client::new("https://acme.example")?.with_header("authorization", "Bearer key")?;
//! let a = files
//!     .upload_file("manual.pdf", Upload::default().name("manual.pdf").media_type("application/pdf"))
//!     .await?;
//! // write the row with `a`, by a call like any other
//! # Ok(()) }
//! ```
//!
//! # The same credential as a call
//!
//! An upload and a download are calls of the app's chain
//! ([super::handler::METHOD_UPLOAD] and [super::handler::METHOD_DOWNLOAD]),
//! and the handler reads a request's headers as the metadata of a call. So
//! the credential is what a call carries -- the headers a Connect client puts
//! on each call -- and goes out on each request to the server.
//!
//! # Where the bytes go
//!
//! An upload of a file, which can be read twice, asks the server first, with
//! its digest and size, computed here: the server answers that it holds the
//! file already, or with a URL its store signed -- a bucket's, where the bytes
//! are sent straight to it -- or with its own upload path. A download asks
//! where the file is, and is answered with a URL the store signed, or with the
//! bytes. A request to a URL the store signed is made anew, and carries
//! nothing of the app's: no credential, only what the server said to send.
//!
//! A server that does not know the ask refuses it as a body of the wrong type
//! (415), and the bytes are sent to it as they always were.
//!
//! # A refusal is a [ConnectError]
//!
//! The handler answers a refusal as Connect's JSON of an error, and this reads
//! it back into one, details and all: its code is the code the server refused
//! with, and its `google.rpc.BadRequest` names the fields. An answer that is
//! not the handler's -- a proxy's page, a body cut short -- is an error too,
//! of the code its HTTP status means, so that one `match` on the code reads
//! every failure.
use super::{Asset, Body, Ref};
use connectrpc::{ConnectError, ErrorCode};
use futures_util::StreamExt;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::path::Path;

/// Where a server serves its files unless its `assets.path` says otherwise.
pub const DEFAULT_PATH: &str = super::DEFAULT_PATH;

/// The one type the handler takes an upload as.
const OCTETS: &str = "application/octet-stream";

/// The files of one server. Cheap to clone; safe for concurrent use.
#[derive(Clone, Debug)]
pub struct Client {
    /// The server's address with no `/` at its end, which a path is appended to.
    base: String,
    http: reqwest::Client,
    headers: HeaderMap,
    path: String,
}

/// What an upload says of the file.
#[derive(Clone, Debug, Default)]
pub struct Upload {
    tenant: Option<[u8; 16]>,
    name: String,
    media_type: String,
}

impl Upload {
    /// The tenant whose namespace the file goes to, for a row of a tenant
    /// other than the caller's own, or for a caller of none -- an account
    /// calling as itself, which has no namespace an upload could mean.
    pub fn tenant(mut self, id: [u8; 16]) -> Self {
        self.tenant = Some(id);
        self
    }
    /// What the answer calls the file, `name` on the asset.
    pub fn name(mut self, n: impl Into<String>) -> Self {
        self.name = n.into();
        self
    }
    /// What the answer says the file is, `media_type` on the asset.
    pub fn media_type(mut self, t: impl Into<String>) -> Self {
        self.media_type = t.into();
        self
    }
}

impl Client {
    /// The files of the server whose HTTP address is `base`: a URL with a
    /// scheme and a host, and no query or fragment. An address with a path
    /// of its own -- the app behind a proxy at `https://example.com/acme` --
    /// is one address for the calls and the files.
    pub fn new(base: &str) -> Result<Self, ConnectError> {
        let u = reqwest::Url::parse(base)
            .map_err(|e| ConnectError::invalid_argument(format!("asset client: {base:?}: {e}")))?;
        if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none_or(str::is_empty) {
            return Err(ConnectError::invalid_argument(format!(
                "asset client: {base:?}: the server's HTTP address is a URL with a scheme and a host, as http://localhost:8080"
            )));
        }
        if u.query().is_some() || u.fragment().is_some() {
            return Err(ConnectError::invalid_argument(format!(
                "asset client: {base:?}: the server's HTTP address has no query or fragment"
            )));
        }
        Ok(Self {
            base: u.as_str().trim_end_matches('/').to_owned(),
            http: reqwest::Client::new(),
            headers: HeaderMap::new(),
            path: DEFAULT_PATH.into(),
        })
    }

    /// Sends the requests with `c`: a transport of its own, a timeout.
    pub fn with_http(mut self, c: reqwest::Client) -> Self {
        self.http = c;
        self
    }

    /// Carries `name: value` on every request to the server, as a call
    /// carries it: the credential, above all. Never on a request to a URL a
    /// store signed.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self, ConnectError> {
        let n = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
            ConnectError::invalid_argument(format!("asset client: header {name}: {e}"))
        })?;
        let v = HeaderValue::from_str(value).map_err(|e| {
            ConnectError::invalid_argument(format!("asset client: header {name}: {e}"))
        })?;
        self.headers.append(n, v);
        Ok(self)
    }

    /// Carries every header of `h` on every request to the server.
    pub fn with_headers(mut self, h: &http::HeaderMap) -> Self {
        for (k, v) in h {
            if let (Ok(k), Ok(v)) = (
                HeaderName::from_bytes(k.as_str().as_bytes()),
                HeaderValue::from_bytes(v.as_bytes()),
            ) {
                self.headers.append(k, v);
            }
        }
        self
    }

    /// Where the server serves its files, for one whose `assets.path` is not
    /// [DEFAULT_PATH]. It begins and ends with a `/`.
    pub fn with_path(mut self, p: &str) -> Result<Self, ConnectError> {
        if !p.starts_with('/') || !p.ends_with('/') {
            return Err(ConnectError::invalid_argument(format!(
                "asset client: path {p:?}: it begins and ends with a `/`, as the server's `assets.path` does"
            )));
        }
        self.path = p.into();
        Ok(self)
    }

    /// Sends `bytes` to the namespace of the caller's tenant, or of the one
    /// [Upload::tenant] names, and answers with the file to write a row with:
    /// its digest and size, and the name and the type given. Asked about
    /// first, as a file is.
    pub async fn upload_bytes(&self, bytes: &[u8], o: Upload) -> Result<Asset, ConnectError> {
        let digest = digest_of(bytes);
        let p = self.namespace(&o);
        let body = || reqwest::Body::from(bytes.to_vec());
        let a = self.upload(&p, &digest, bytes.len() as u64, body).await?;
        Ok(named(a, o))
    }

    /// Sends the file at `path`, read once for its digest and again to send
    /// it, or not at all for a file the server holds already; see
    /// [Client::upload_bytes].
    pub async fn upload_file(
        &self,
        path: impl AsRef<Path>,
        o: Upload,
    ) -> Result<Asset, ConnectError> {
        let path = path.as_ref().to_owned();
        let unread = |e: std::io::Error| {
            ConnectError::invalid_argument(format!(
                "{}: the file could not be read: {e}",
                path.display()
            ))
        };
        let (digest, size) = {
            use tokio::io::AsyncReadExt;
            let mut f = tokio::fs::File::open(&path).await.map_err(unread)?;
            let mut h = Sha256::new();
            let mut buf = vec![0; 64 << 10];
            let mut size = 0u64;
            loop {
                let n = f.read(&mut buf).await.map_err(unread)?;
                if n == 0 {
                    break;
                }
                h.update(&buf[..n]);
                size += n as u64;
            }
            (format!("sha256:{}", hex::encode(h.finalize())), size)
        };
        let p = self.namespace(&o);
        let body = || file_body(path.clone(), size);
        let a = self.upload(&p, &digest, size, body).await?;
        Ok(named(a, o))
    }

    fn namespace(&self, o: &Upload) -> String {
        match o.tenant {
            Some(t) => format!("{}{}", self.path, crate::format_id(&t).unwrap_or_default()),
            None => self.path.clone(),
        }
    }

    /// The bytes `body` makes, `digest` and `size`, to the namespace `p`
    /// names: asked about, and then sent where the answer says.
    async fn upload(
        &self,
        p: &str,
        digest: &str,
        size: u64,
        body: impl Fn() -> reqwest::Body,
    ) -> Result<Asset, ConnectError> {
        let ask = json!({"ref":{"digest":digest,"size":size.to_string()}});
        let req = self
            .request(Method::POST, p)
            .header(CONTENT_TYPE, "application/json")
            .body(ask.to_string());
        let res = self.send(req, p).await?;
        if res.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE {
            // A server before the ask, which took it for an upload of the
            // wrong type and kept nothing.
            return self.post(p, body(), size).await;
        }
        if res.status() != StatusCode::OK {
            return Err(refusal(res, "POST", p).await);
        }
        let b = read_limited(res, 1 << 20, "POST", p).await?;
        let to: Value = serde_json::from_slice(&b).unwrap_or(Value::Null);
        let (asset, upload) = (&to["asset"], &to["upload"]);
        if asset.is_null() == upload.is_null() {
            return Err(ConnectError::internal(format!(
                "POST {p} answered an ask with what is not an answer to one: {:?}",
                clip(&b)
            )));
        }
        if !asset.is_null() {
            return match Asset::from_json(asset) {
                Ok(a) if a.reference().is_some_and(|r| r.digest == digest) => Ok(a),
                _ => Err(ConnectError::internal(format!(
                    "POST {p} answered an ask about {digest} with another file: {:?}",
                    clip(&b)
                ))),
            };
        }
        let method = upload["method"].as_str().unwrap_or_default();
        let url = upload["url"].as_str().unwrap_or_default();
        if let Some(here) = server_path(url) {
            if method != "POST" {
                return Err(ConnectError::internal(format!(
                    "POST {p} answered an ask with {method} {here}, and this server takes the bytes by POST"
                )));
            }
            return self.post(&here, body(), size).await;
        }
        self.direct(upload, body(), size).await?;
        Ok(Asset {
            body: Some(Body::Ref(Ref {
                digest: digest.into(),
                size: size as i64,
                url: String::new(),
            })),
            ..Default::default()
        })
    }

    /// Sends `body`, `size` bytes, by the request a store signed: made anew,
    /// with exactly the headers the server said and nothing of the app's. A
    /// 412 is the store holding the bytes already.
    async fn direct(&self, to: &Value, body: reqwest::Body, size: u64) -> Result<(), ConnectError> {
        let url = to["url"].as_str().unwrap_or_default();
        store_url(url)?;
        let method = match to["method"].as_str() {
            Some("PUT") => Method::PUT,
            Some("POST") => Method::POST,
            m => {
                return Err(ConnectError::internal(format!(
                    "the server answered an ask with {}, which is not a method a file is sent by",
                    m.unwrap_or_default()
                )));
            }
        };
        let mut req = self
            .http
            .request(method.clone(), url)
            .header(CONTENT_LENGTH, size);
        for (k, v) in to["headers"].as_object().into_iter().flatten() {
            let v = v.as_str().unwrap_or_default();
            if k.eq_ignore_ascii_case("content-length") {
                if v != size.to_string() {
                    return Err(ConnectError::internal(format!(
                        "the server signed an upload of {v} bytes, and the file is {size}"
                    )));
                }
                continue;
            }
            req = req.header(k.as_str(), v);
        }
        let res = req
            .body(body)
            .send()
            .await
            .map_err(|e| unreachable(method.as_str(), url, e))?;
        let status = res.status();
        drop(res);
        if status.is_success() || status == StatusCode::PRECONDITION_FAILED {
            return Ok(());
        }
        Err(ConnectError::new(
            code_of(status),
            format!("{method} {} answered {status}", redacted(url)),
        ))
    }

    /// The bytes of `body` to the server's upload path `p`, and the file it
    /// answers with.
    async fn post(&self, p: &str, body: reqwest::Body, size: u64) -> Result<Asset, ConnectError> {
        let req = self
            .request(Method::POST, p)
            .header(CONTENT_TYPE, OCTETS)
            .header(CONTENT_LENGTH, size)
            .body(body);
        let res = self.send(req, p).await?;
        let status = res.status();
        if status != StatusCode::OK && status != StatusCode::CREATED {
            return Err(refusal(res, "POST", p).await);
        }
        let b = read_limited(res, 1 << 20, "POST", p).await?;
        match serde_json::from_slice::<Value>(&b)
            .ok()
            .and_then(|v| Asset::from_json(&v).ok())
        {
            Some(a) if a.reference().is_some_and(|r| !r.digest.is_empty()) => Ok(a),
            _ => Err(ConnectError::internal(format!(
                "POST {p} answered {status} with what is not a file: {:?}",
                clip(&b)
            ))),
        }
    }

    /// The bytes of `a`: what it carries, for an `embedded` one, without a
    /// request; and for a `ref`, the body of a GET of its URL -- or, where
    /// the server answers with where its store keeps the file, of a GET of
    /// that, which carries nothing of the app's.
    pub async fn download(&self, a: &Asset) -> Result<Vec<u8>, ConnectError> {
        if let Some(Body::Embedded(b)) = &a.body {
            return Ok(b.clone());
        }
        let p = path_of(a)?;
        let req = self
            .request(Method::GET, &p)
            .header("accept", "application/json");
        let res = self.send(req, &p).await?;
        if res.status() != StatusCode::OK {
            return Err(refusal(res, "GET", &p).await);
        }
        let json = res
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|t| t.split(';').next().unwrap_or("").trim() == "application/json");
        if !json {
            return read_all(res, "GET", &p).await;
        }
        let b = read_limited(res, 64 << 10, "GET", &p).await?;
        let at: Value = serde_json::from_slice(&b).unwrap_or(Value::Null);
        let Some(url) = at["url"].as_str().filter(|u| !u.is_empty()) else {
            return Err(ConnectError::internal(format!(
                "GET {p} answered with what is not where the file is: {:?}",
                clip(&b)
            )));
        };
        store_url(url)?;
        let res = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| unreachable("GET", url, e))?;
        if res.status() != StatusCode::OK {
            return Err(ConnectError::new(
                code_of(res.status()),
                format!("GET {} answered {}", redacted(url), res.status()),
            ));
        }
        read_all(res, "GET", url).await
    }

    /// Where `a` is downloaded from: its `ref.url` on the server's address. A
    /// file with no URL -- `embedded`, or an upload's answer, which no row has
    /// claimed -- is an error, and so is a URL that is anything but a path.
    pub fn url(&self, a: &Asset) -> Result<String, ConnectError> {
        Ok(self.at(&path_of(a)?))
    }

    fn at(&self, p: &str) -> String {
        let mut u = reqwest::Url::parse("http://x").expect("a URL");
        u.set_path(p);
        format!("{}{}", self.base, u.path())
    }

    fn request(&self, method: Method, p: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, self.at(p))
            .headers(self.headers.clone())
    }

    async fn send(
        &self,
        req: reqwest::RequestBuilder,
        p: &str,
    ) -> Result<reqwest::Response, ConnectError> {
        req.send().await.map_err(|e| unreachable("", p, e))
    }
}

fn named(mut a: Asset, o: Upload) -> Asset {
    a.name = o.name;
    a.media_type = o.media_type;
    a
}

fn digest_of(b: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(b)))
}

/// The file at `path`, `size` bytes of it, as a body read as it is sent.
fn file_body(path: std::path::PathBuf, size: u64) -> reqwest::Body {
    use tokio::io::AsyncReadExt;
    let chunks = futures_util::stream::unfold(
        (None::<tokio::fs::File>, path, size),
        |(f, path, left)| async move {
            if left == 0 {
                return None;
            }
            let mut f = match f {
                Some(f) => f,
                None => match tokio::fs::File::open(&path).await {
                    Ok(f) => f,
                    Err(e) => return Some((Err(e), (None, path, 0))),
                },
            };
            let mut buf = vec![0; (64 << 10).min(left as usize)];
            match f.read(&mut buf).await {
                Ok(0) => Some((
                    Err(std::io::Error::other(
                        "the file was shorter the second time it was read",
                    )),
                    (None, path, 0),
                )),
                Ok(n) => {
                    buf.truncate(n);
                    Some((
                        Ok(bytes::Bytes::from(buf)),
                        (Some(f), path, left - n as u64),
                    ))
                }
                Err(e) => Some((Err(e), (None, path, 0))),
            }
        },
    );
    reqwest::Body::wrap_stream(chunks)
}

/// The path `a`'s URL is, which is all a server writes.
fn path_of(a: &Asset) -> Result<String, ConnectError> {
    let Some(r) = a.reference().filter(|r| !r.url.is_empty()) else {
        return Err(ConnectError::failed_precondition(
            "the file has no URL: a file is downloaded by the URL a row that claimed it holds, and this is not one",
        ));
    };
    server_path(&r.url).ok_or_else(|| {
        ConnectError::invalid_argument(format!(
            "the file's URL {:?} is not a path on the server, which is all a server writes",
            r.url
        ))
    })
}

/// `u` when it is a path on the server: no scheme, no host, no query, no
/// fragment, beginning with `/`.
fn server_path(u: &str) -> Option<String> {
    if !u.starts_with('/') || u.starts_with("//") || u.contains(['?', '#']) {
        return None;
    }
    let p = reqwest::Url::parse("http://x").ok()?.join(u).ok()?;
    (p.host_str() == Some("x")).then(|| percent_decoded(p.path()))
}

fn percent_decoded(p: &str) -> String {
    let b = p.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) =
                u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Refuses a URL the server answered with as a store's that is not one a
/// request can be sent to.
fn store_url(u: &str) -> Result<(), ConnectError> {
    match reqwest::Url::parse(u) {
        Ok(v)
            if matches!(v.scheme(), "http" | "https")
                && v.host_str().is_some_and(|h| !h.is_empty()) =>
        {
            Ok(())
        }
        _ => Err(ConnectError::internal(format!(
            "the server answered with {u:?} as where its store is, and that is not a URL of one"
        ))),
    }
}

fn redacted(u: &str) -> String {
    match reqwest::Url::parse(u) {
        Ok(mut v) => {
            v.set_query(None);
            let _ = v.set_password(None);
            v.to_string()
        }
        Err(_) => u.split('?').next().unwrap_or(u).to_owned(),
    }
}

/// A request that got no answer: Unavailable, as a call that could not reach
/// its server is, or DeadlineExceeded for one that timed out.
fn unreachable(method: &str, at: &str, e: reqwest::Error) -> ConnectError {
    let code = if e.is_timeout() {
        ErrorCode::DeadlineExceeded
    } else {
        ErrorCode::Unavailable
    };
    ConnectError::new(
        code,
        format!("{method} {}: {e}", redacted(at)).trim().to_owned(),
    )
}

async fn read_limited(
    res: reqwest::Response,
    max: usize,
    method: &str,
    at: &str,
) -> Result<Vec<u8>, ConnectError> {
    let mut out = Vec::new();
    let mut s = res.bytes_stream();
    while let Some(c) = s.next().await {
        let c = c.map_err(|e| unreachable(method, at, e))?;
        let room = max.saturating_sub(out.len());
        out.extend_from_slice(&c[..c.len().min(room)]);
        if out.len() >= max {
            break;
        }
    }
    Ok(out)
}

async fn read_all(res: reqwest::Response, method: &str, at: &str) -> Result<Vec<u8>, ConnectError> {
    res.bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| unreachable(method, at, e))
}

/// An answer that is not the file, as an error: the handler's is Connect's
/// JSON of the error it refused with, read back into it, details and all.
/// Anything else is the code its HTTP status means, and the beginning of what
/// it said.
async fn refusal(res: reqwest::Response, method: &str, at: &str) -> ConnectError {
    let status = res.status();
    let json = res
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.split(';').next().unwrap_or("").trim() == "application/json");
    let b = read_limited(res, 64 << 10, method, at)
        .await
        .unwrap_or_default();
    if json && let Ok(e) = serde_json::from_slice::<ConnectError>(&b) {
        return e;
    }
    let mut msg = format!("{method} {at} answered {status}, and not as a payday server does");
    let s = clip(&b);
    if !s.is_empty() {
        msg += ": ";
        msg += &s;
    }
    ConnectError::new(code_of(status), msg)
}

/// The code an HTTP status is read as when the answer says no code of its
/// own: Connect's reading, and 413 as the too large the handler says it is.
fn code_of(s: StatusCode) -> ErrorCode {
    match s.as_u16() {
        400 => ErrorCode::Internal,
        401 => ErrorCode::Unauthenticated,
        403 => ErrorCode::PermissionDenied,
        404 => ErrorCode::Unimplemented,
        413 => ErrorCode::ResourceExhausted,
        429 | 502 | 503 | 504 => ErrorCode::Unavailable,
        _ => ErrorCode::Unknown,
    }
}

/// The start of a body, for a message.
fn clip(b: &[u8]) -> String {
    let s = String::from_utf8_lossy(b);
    let s = s.trim();
    let s = s.split('\n').next().unwrap_or("");
    if s.len() > 200 {
        format!("{}...", &s[..s.floor_char_boundary(200)])
    } else {
        s.to_owned()
    }
}

/// The type a file name's extension says, without parameters, and nothing for
/// an extension this table does not know: payday's command line reads Go's
/// `mime.TypeByExtension`, whose own table this is, with the text types a
/// system's table adds.
pub fn media_type_of(name: &str) -> &'static str {
    let Some((_, ext)) = name.rsplit_once('.') else {
        return "";
    };
    match ext.to_ascii_lowercase().as_str() {
        "avif" => "image/avif",
        "css" => "text/css",
        "csv" => "text/csv",
        "gif" => "image/gif",
        "htm" | "html" => "text/html",
        "jpeg" | "jpg" => "image/jpeg",
        "js" | "mjs" => "text/javascript",
        "json" => "application/json",
        "md" => "text/markdown",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "txt" => "text/plain",
        "wasm" => "application/wasm",
        "webp" => "image/webp",
        "xml" => "text/xml",
        "zip" => "application/zip",
        _ => "",
    }
}

/// The field violations of `e`, from its `google.rpc.BadRequest`: each field
/// and what is wrong with it.
pub fn violations(e: &ConnectError) -> Vec<(String, String)> {
    use base64::Engine;
    fn varint(b: &[u8], i: &mut usize) -> Option<u64> {
        let (mut v, mut shift) = (0u64, 0);
        loop {
            let byte = *b.get(*i)?;
            *i += 1;
            v |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(v);
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
    }
    /// The length-delimited fields of `b`, by number.
    fn fields(b: &[u8]) -> Vec<(u64, &[u8])> {
        let (mut i, mut out) = (0, Vec::new());
        while i < b.len() {
            let Some(tag) = varint(b, &mut i) else { break };
            if tag & 7 != 2 {
                break;
            }
            let Some(n) = varint(b, &mut i) else { break };
            let Some(v) = b.get(i..i + n as usize) else {
                break;
            };
            out.push((tag >> 3, v));
            i += n as usize;
        }
        out
    }
    let mut vs = Vec::new();
    for d in e
        .details
        .iter()
        .filter(|d| d.type_url.ends_with("google.rpc.BadRequest"))
    {
        let Ok(b) = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(d.value.as_deref().unwrap_or("").trim_end_matches('='))
        else {
            continue;
        };
        for (n, v) in fields(&b) {
            if n != 1 {
                continue;
            }
            let fs = fields(v);
            let text = |k: u64| {
                fs.iter()
                    .find(|(t, _)| *t == k)
                    .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
                    .unwrap_or_default()
            };
            vs.push((text(1), text(2)));
        }
    }
    vs
}
