//! The files of a [Store] over HTTP (payday's `asset.Handler`,
//! `asset/handler.go`): an upload to a tenant's namespace, an ask where to
//! send one, and a download of what one holds.
//!
//! ```text
//! POST <path>                        the namespace of the caller's own tenant
//! POST <path><name>                  the namespace `name` names
//! GET, HEAD <path><name>/<digest>    a file the namespace `name` names holds
//! ```
//!
//! A name is one of three spellings of a tenant: its identifier, as payday
//! writes one; `_`, the caller's own; and `@alias`, the tenant of that alias,
//! on a handler given [Handler::with_aliases]. A path that is none of these is
//! 404 and a method a path does not take is 405.
//!
//! This is the handler's core, of no server: a [Request] in -- the method, the
//! path, the headers and a body to read -- and a [Response] out, its body to
//! write. The native server's adapter is `paydirt_server::assets`; the page's
//! sandbox serves the same core over its bridge.
//!
//! # Through the app's gate
//!
//! Each request is a call of [METHOD_UPLOAD] or [METHOD_DOWNLOAD] through a
//! [Door]: the generated one runs the gate a call runs -- the credential, the
//! grants, the rate limit, the roles, the tenant policy, the access record and
//! the app's interceptors -- for the method, as payday's `webcall` does. What
//! it sees as the request is a `payday.Asset` whose `ref.url` is the path as
//! it was sent, and for a download its digest too. `_` and `@alias` are
//! resolved inside the door, as the call's last word, once it was admitted.
//! The bytes are moved once the door has answered, outside anything a call
//! is held to.
//!
//! # Which tenants
//!
//! The door admits a caller to the method; whether that caller may name the
//! tenant in the path is asked next, inside the door and before the store: the
//! caller's own, unless the app gives another rule
//! ([Handler::with_tenant_rule]). A tenant the rule refuses is `NotFound`, in
//! the words of one that is not there. Within a tenant the digest is the access
//! right.
use super::ask::Ticket;
use super::claim::parse_media_type;
use super::error::{log, not_found};
use super::tenants::{Refused, TenantRule, own_tenant};
use super::{Asset, Body as AssetBody, Error, Ref, Store, Tenant, check_digest, is_zero};
use crate::refusal;
use connectrpc::ConnectError;
use flob::SystemTime;
use flob::{BlobReader, BoxFuture, Digest, Source};
use futures_util::io::{AsyncRead, AsyncReadExt, AsyncSeekExt};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// The `http` the interface is written in, for a door that needs more of it.
pub use ::http;

/// The names an upload and a download are asked about by: what a policy and
/// a grant name, what the limiter and the access record file them under.
/// Methods of no declared service, in gRPC's shape.
pub const METHOD_UPLOAD: &str = "/payday.AssetService/Upload";
pub const METHOD_DOWNLOAD: &str = "/payday.AssetService/Download";

/// The most an ask's body may be: a digest and a size are a hundred bytes,
/// and this is room for a client that writes them with white space.
pub const MAX_ASK: usize = 4 << 10;

/// A request, as a server hands it over.
pub struct Request {
    pub method: Method,
    /// The path, without the query.
    pub path: String,
    pub headers: HeaderMap,
    /// The length the request said, where it said one.
    pub length: Option<u64>,
    /// Who sent it, where the server knows.
    pub peer: Option<SocketAddr>,
    pub body: Box<dyn Source>,
}

/// An answer, for a server to write.
pub struct Response {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Body,
    /// The request's body was left unread, and the connection is to be closed
    /// rather than drained.
    pub close: bool,
}

/// What an answer's body is.
pub enum Body {
    Empty,
    Full(Vec<u8>),
    /// `len` bytes of `reader`, from where it is.
    Reader {
        reader: Box<dyn BlobReader>,
        len: u64,
    },
}

impl Body {
    /// The whole of it, read: for a test, and a server with nothing to stream.
    pub async fn read_all(self) -> std::io::Result<Vec<u8>> {
        match self {
            Body::Empty => Ok(Vec::new()),
            Body::Full(b) => Ok(b),
            Body::Reader { reader, len } => {
                let mut out = Vec::new();
                reader.take(len).read_to_end(&mut out).await?;
                Ok(out)
            }
        }
    }
}

/// A call the door is asked to run.
pub struct Call<'a> {
    pub method: &'static str,
    /// The request's headers, which are the call's metadata.
    pub headers: &'a HeaderMap,
    pub peer: Option<SocketAddr>,
    /// What the call's interceptors see as its request.
    pub request: Asset,
}

/// What the door admitted the call as: all a [TenantRule] knows of the caller.
/// A door writes what it knows and leaves the rest as [Default] has it.
#[derive(Clone, Debug, Default)]
pub struct Admitted {
    /// The caller's own tenant: none for a caller of none.
    pub tenant: Option<Tenant>,
    /// The tenants the wall lets the call see, for this method: none for a
    /// caller of no tenant.
    pub scope: Vec<Tenant>,
    /// Nobody vouched for the call: a public method, asked with no credential.
    pub nobody: bool,
}

/// What the door said on the answer, admitted or refused: written on the
/// response before anything else.
#[derive(Clone, Debug, Default)]
pub struct Said {
    pub headers: HeaderMap,
    /// Written as `Trailer-<name>`, as a call's trailers are over HTTP/1.
    pub trailers: HeaderMap,
}

/// The rest of the call, inside the door: handed what it admitted and the
/// request as the door leaves it.
#[cfg(not(target_arch = "wasm32"))]
pub type Next<'a> =
    Box<dyn FnOnce(Admitted, Asset) -> BoxFuture<'a, Result<Asset, ConnectError>> + Send + 'a>;
#[cfg(target_arch = "wasm32")]
pub type Next<'a> =
    Box<dyn FnOnce(Admitted, Asset) -> BoxFuture<'a, Result<Asset, ConnectError>> + 'a>;

/// What a request is run through as a call: the app's gate.
pub trait Door: flob::MaybeSend + flob::MaybeSync {
    /// Runs `next` as `call`, and answers what it answered or why it was
    /// refused, with what the door said either way.
    fn call<'a>(
        &'a self,
        call: Call<'a>,
        next: Next<'a>,
    ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)>;
}

/// No door at all: every request admitted, and with nobody on it, so a handler
/// behind it serves a file only by a rule that asks for nobody ([any_tenant]).
///
/// [any_tenant]: super::any_tenant
pub struct Open;

impl Door for Open {
    fn call<'a>(
        &'a self,
        call: Call<'a>,
        next: Next<'a>,
    ) -> BoxFuture<'a, (Result<Asset, ConnectError>, Said)> {
        Box::pin(async move {
            let admitted = Admitted {
                nobody: true,
                ..Default::default()
            };
            (next(admitted, call.request).await, Said::default())
        })
    }
}

/// The tenant of an alias, as the app's ungated read of a tenant answers:
/// `None` for an alias of nobody.
#[cfg(not(target_arch = "wasm32"))]
pub type Aliases =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<Option<Tenant>, ConnectError>> + Send + Sync>;
#[cfg(target_arch = "wasm32")]
pub type Aliases = Arc<dyn Fn(String) -> BoxFuture<'static, Result<Option<Tenant>, ConnectError>>>;

/// The files of a [Store], through a [Door].
pub struct Handler {
    store: Arc<Store>,
    door: Arc<dyn Door>,
    aliases: Option<Aliases>,
    tenants: TenantRule,
}

/// The tenant a path names, in one of its three spellings.
#[derive(Clone, Debug, PartialEq)]
enum Name {
    Id(Tenant),
    Alias(String),
    /// The caller's own, which is also what a path that names none means.
    Own,
}

impl Handler {
    pub fn new(store: Arc<Store>, door: Arc<dyn Door>) -> Self {
        Self {
            store,
            door,
            aliases: None,
            tenants: own_tenant(),
        }
    }

    /// Resolves `@alias` in a path by `resolve`, inside the door, after it
    /// admitted the call. Without it, `@alias` is no route.
    pub fn with_aliases(mut self, resolve: Aliases) -> Self {
        self.aliases = Some(resolve);
        self
    }

    /// Asks `rule` which tenants a call may name, in place of the caller's own
    /// alone ([own_tenant]). The rule is asked of the tenant itself, whichever
    /// way the path spelled it.
    pub fn with_tenant_rule(mut self, rule: TenantRule) -> Self {
        self.tenants = rule;
        self
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// The paths a server mounts the handler at: [Store::path], and the path
    /// without its last slash, for an upload to the caller's own tenant
    /// written either way -- a client that follows a redirect to a POST
    /// follows it with a GET, and the upload is lost.
    pub fn paths(&self) -> (String, String) {
        let path = self.store.path().to_owned();
        let bare = path.trim_end_matches('/').to_owned();
        (path, bare)
    }

    /// Answers `r`. A panic in it is answered Internal, and said on the log
    /// as a call's panic is.
    pub async fn serve(&self, r: Request) -> Response {
        use futures_util::FutureExt;
        let method = if r.method == Method::POST {
            METHOD_UPLOAD
        } else {
            METHOD_DOWNLOAD
        };
        match std::panic::AssertUnwindSafe(self.route(r))
            .catch_unwind()
            .await
        {
            Ok(res) => res,
            Err(p) => {
                let what = p
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| p.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                log(&format!("asset: panic ({method}): {what}"));
                refuse(ConnectError::internal("internal error"))
            }
        }
    }

    async fn route(&self, r: Request) -> Response {
        let Some((n, digest)) = self.parse(&r.path) else {
            return answer(
                StatusCode::NOT_FOUND,
                ConnectError::unimplemented(format!("{} is not a route of this server", r.path)),
            );
        };
        match digest {
            None => {
                if r.method != Method::POST {
                    return refuse_method(&r, "POST");
                }
                self.upload(r, n).await
            }
            Some(digest) => {
                if r.method != Method::GET && r.method != Method::HEAD {
                    return refuse_method(&r, "GET, HEAD");
                }
                self.download(r, n, digest).await
            }
        }
    }

    /// What `path` names: a tenant, and a digest, or none for an upload. A
    /// path that names neither shape is none.
    fn parse(&self, path: &str) -> Option<(Name, Option<String>)> {
        let (prefix, bare) = self.paths();
        let rest = match path.strip_prefix(&prefix) {
            Some(rest) => rest,
            None if !bare.is_empty() && path == bare => "",
            None => return None,
        };
        if rest.is_empty() {
            return Some((Name::Own, None));
        }
        let (t, digest) = match rest.split_once('/') {
            Some((t, d)) => {
                if check_digest(d).is_some() {
                    return None;
                }
                (t, Some(d.to_owned()))
            }
            None => (rest, None),
        };
        if t == "_" {
            return Some((Name::Own, digest));
        }
        if let Some(alias) = t.strip_prefix('@') {
            if self.aliases.is_none() || alias.is_empty() {
                return None;
            }
            return Some((Name::Alias(alias.to_owned()), digest));
        }
        // The one spelling: an identifier parsed from another -- upper case,
        // no dashes -- would be a second URL of the same files, and a URL is
        // what a row keeps.
        let id = crate::parse_id(t)?;
        if is_zero(&id) || crate::format_id(&id).as_deref() != Some(t) {
            return None;
        }
        Some((Name::Id(id), digest))
    }

    /// The tenant `n` names, inside the door: the caller's own, which only
    /// the door knows; and an alias's, by the app's lookup. `missing` is what
    /// an alias that names no tenant is answered with.
    async fn resolve(
        &self,
        admitted: &Admitted,
        n: &Name,
        missing: fn() -> ConnectError,
    ) -> Result<Tenant, ConnectError> {
        match n {
            Name::Id(id) => Ok(*id),
            Name::Alias(alias) => {
                let resolve = self
                    .aliases
                    .as_ref()
                    .expect("an alias is a route only with a lookup");
                match resolve(alias.clone()).await {
                    Ok(Some(id)) if !is_zero(&id) => Ok(id),
                    Ok(_) => Err(missing()),
                    Err(e) if e.code == connectrpc::ErrorCode::NotFound => Err(missing()),
                    Err(e) => Err(e),
                }
            }
            Name::Own => admitted
                .tenant
                .filter(|t| !is_zero(t))
                .ok_or_else(no_own_tenant),
        }
    }

    /// The tenant `n` names, which the call may reach: resolved, and then
    /// asked of the rule. One it may not is `missing`, as one not there.
    async fn reach(
        &self,
        admitted: &Admitted,
        n: &Name,
        method: &'static str,
        missing: fn() -> ConnectError,
    ) -> Result<Tenant, ConnectError> {
        let t = self.resolve(admitted, n, missing).await?;
        match (self.tenants)(admitted, &t, method).await {
            Ok(()) => Ok(t),
            Err(Refused::Tenant) => Err(missing()),
            Err(Refused::Error(e)) => Err(e),
        }
    }

    /// A POST: the bytes, or an ask where to send them.
    async fn upload(&self, r: Request, n: Name) -> Response {
        // What the request is before who sent it, as a call's body that does
        // not parse is refused before anything is asked of the caller. Two
        // types, neither of which a page on another origin sends without
        // asking first.
        let ct = r
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        match parse_media_type(ct).as_deref() {
            Some("application/octet-stream") => self.upload_bytes(r, n).await,
            Some("application/json") => self.ask(r, n).await,
            _ => answer(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                ConnectError::invalid_argument(format!(
                    "{} takes a body of application/octet-stream, or application/json to ask where to send one, and this is {ct:?}",
                    r.path
                )),
            ),
        }
    }

    async fn upload_bytes(&self, r: Request, n: Name) -> Response {
        let limit = self.store.upload_limit();
        if r.length.is_some_and(|l| l > limit) {
            let mut res = fail(Error::too_large(limit));
            res.close = true;
            return res;
        }
        let request = asset_ref("", 0, &r.path);
        let mut target = None;
        let slot = &mut target;
        let n = &n;
        let next: Next<'_> = Box::new(move |admitted, _| {
            Box::pin(async move {
                *slot = Some(
                    self.reach(&admitted, n, METHOD_UPLOAD, no_tenant_named)
                        .await?,
                );
                // The answer the door sees has no file in it: the bytes are
                // not read until it has answered, so there is no digest yet.
                Ok(Asset::default())
            })
        });
        let (result, said) = self
            .door
            .call(
                Call {
                    method: METHOD_UPLOAD,
                    headers: &r.headers,
                    peer: r.peer,
                    request,
                },
                next,
            )
            .await;
        if let Err(e) = result {
            return said.on(refuse(e));
        }
        let target = target.expect("admitted with a tenant");

        // The store holds to the limit whatever the request said; a body cut
        // at the limit closes the connection rather than drain a body of any
        // length.
        let mut body = Watched {
            r: r.body,
            failed: false,
        };
        match self.store.upload(&target, &mut body).await {
            Ok((a, created)) => {
                let digest = match &a.body {
                    Some(AssetBody::Ref(r)) => r.digest.clone(),
                    _ => String::new(),
                };
                let mut res = json_response(
                    if created {
                        StatusCode::CREATED
                    } else {
                        StatusCode::OK
                    },
                    &a.to_json(),
                );
                res.headers
                    .insert(header::ETAG, value(&format!("\"{digest}\"")));
                said.on(res)
            }
            Err(e) if e.is_too_large() => {
                let mut res = fail(e);
                res.close = true;
                said.on(res)
            }
            Err(_) if body.failed => {
                // The request's body and not the store: the client went away
                // or sent less than it said.
                let mut res = refuse(ConnectError::invalid_argument(
                    "the body could not be read whole",
                ));
                res.close = true;
                said.on(res)
            }
            Err(e) => said.on(fail(e)),
        }
    }

    /// A POST of a JSON `payday.Asset` whose `ref` says the digest and the
    /// size of a file: answered with where its bytes go, or that they need
    /// not go anywhere.
    async fn ask(&self, r: Request, n: Name) -> Response {
        // Read and checked before the door, as a call's body is parsed before
        // any interceptor is called; and held to the limit by the size it
        // says, as the bytes are held by the length they say.
        let mut b = Vec::new();
        let read = r.body.take(MAX_ASK as u64 + 1).read_to_end(&mut b).await;
        if read.is_err() || b.len() > MAX_ASK {
            let mut res = refuse(ConnectError::invalid_argument(
                "an ask is a file's digest and size, and this body is longer than one or could not be read whole",
            ));
            res.close = true;
            return res;
        }
        let said = match parse_ask(&b) {
            Ok(a) => a,
            Err(e) => return fail(e),
        };
        let Some(AssetBody::Ref(said)) = said.body else {
            unreachable!("checked")
        };
        let d = Digest::parse(&said.digest).expect("checked");
        let limit = self.store.upload_limit();
        if said.size > limit as i64 {
            return fail(Error::too_large(limit));
        }

        let request = asset_ref(&said.digest, said.size, &r.path);
        let mut ticket = None;
        let slot = &mut ticket;
        let (n, d) = (&n, &d);
        let size = said.size;
        let next: Next<'_> = Box::new(move |admitted, _| {
            Box::pin(async move {
                let t = self
                    .reach(&admitted, n, METHOD_UPLOAD, no_tenant_named)
                    .await?;
                let answer = self
                    .store
                    .ask(&t, d, size)
                    .await
                    .map_err(Error::into_connect)?;
                let a = match &answer {
                    Ticket::Held(a) => a.clone(),
                    Ticket::Upload { .. } => asset_ref(d.as_str(), size, ""),
                };
                *slot = Some(answer);
                Ok(a)
            })
        });
        let (result, said) = self
            .door
            .call(
                Call {
                    method: METHOD_UPLOAD,
                    headers: &r.headers,
                    peer: r.peer,
                    request,
                },
                next,
            )
            .await;
        if let Err(e) = result {
            // As the server's own limit is answered, whoever's limit it was.
            if crate::refusal::reason_of(&e) == Some(crate::refusal::Reason::TooLarge) {
                return said.on(answer(StatusCode::PAYLOAD_TOO_LARGE, e));
            }
            return said.on(refuse(e));
        }
        let out = match ticket.expect("answered") {
            Ticket::Held(a) => json!({ "asset": a.to_json() }),
            Ticket::Upload {
                method,
                url,
                headers,
                expires,
            } => {
                let mut up = serde_json::Map::new();
                up.insert("method".into(), method.into());
                up.insert("url".into(), url.into());
                if !headers.is_empty() {
                    up.insert(
                        "headers".into(),
                        Value::Object(
                            headers
                                .into_iter()
                                .map(|(k, v)| (k, Value::String(v)))
                                .collect(),
                        ),
                    );
                }
                if let Some(t) = expires {
                    up.insert("expires".into(), rfc3339(t).into());
                }
                json!({ "upload": up })
            }
        };
        said.on(no_store(json_response(StatusCode::OK, &out)))
    }

    /// A GET or a HEAD of the file `digest` of the namespace `n` names.
    async fn download(&self, r: Request, n: Name, digest: String) -> Response {
        let request = asset_ref(&digest, 0, &r.path);
        let mut tenant = None;
        let slot = &mut tenant;
        let (n, d) = (&n, digest.as_str());
        let next: Next<'_> = Box::new(move |admitted, _| {
            Box::pin(async move {
                // An alias that names no tenant, and a tenant the call may
                // not name, are a digest that is not there, in the same words:
                // none is a file to download.
                let t = self
                    .reach(&admitted, n, METHOD_DOWNLOAD, not_found_connect)
                    .await?;
                // Whether it is there, as the call's last word; opened again
                // once the door has answered.
                let size = self.store.held(&t, d).await.map_err(Error::into_connect)?;
                *slot = Some(t);
                Ok(asset_ref(d, size as i64, &self.store.url(&t, d)))
            })
        });
        let (result, said) = self
            .door
            .call(
                Call {
                    method: METHOD_DOWNLOAD,
                    headers: &r.headers,
                    peer: r.peer,
                    request,
                },
                next,
            )
            .await;
        if let Err(e) = result {
            return said.on(refuse(e));
        }
        let tenant = tenant.expect("admitted with a tenant");

        let mut vary = false;
        if r.method == Method::GET {
            // What is answered depends on what was accepted, so a cache keeps
            // the two apart.
            vary = true;
            // A HEAD is answered here: it moves no bytes, and a redirect
            // would send it to the bucket for headers this handler writes.
            match self.store.presign(&tenant, &digest).await {
                Ok(Some((loc, expires))) if wants_location(&r.headers) => {
                    let mut res = no_store(json_response(
                        StatusCode::OK,
                        &json!({ "url": loc, "expires": rfc3339(expires) }),
                    ));
                    res.headers
                        .append(header::VARY, HeaderValue::from_static("Accept"));
                    return said.on(res);
                }
                Ok(Some((loc, _))) => {
                    let mut res = redirect(&loc);
                    res.headers
                        .append(header::VARY, HeaderValue::from_static("Accept"));
                    return said.on(res);
                }
                Ok(None) => {}
                Err(e) => {
                    // The bytes are here as well, and a client given them late
                    // is better off than one refused.
                    let cause = e.cause().map(|c| c.to_string()).unwrap_or(e.message);
                    log(&format!(
                        "asset: the file store did not sign a download; serving it ({METHOD_DOWNLOAD}): {cause}"
                    ));
                }
            }
        }

        let (f, size, added) = match self.store.open(&tenant, &digest).await {
            Ok(v) => v,
            // Erased between the two: NotFound, as it would have been a
            // moment earlier.
            Err(e) => return said.on(fail(e)),
        };
        // Each of these is the handler's own, and none is from the request or
        // from what the file is: the type a page would render by is the one no
        // page renders, the file is a download and not a document, and if a
        // browser opened it anyway it would run nothing and load nothing.
        let mut h = HeaderMap::new();
        if vary {
            h.append(header::VARY, HeaderValue::from_static("Accept"));
        }
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        h.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        h.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment"),
        );
        h.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("default-src 'none'; sandbox"),
        );
        h.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-cache"),
        );
        h.insert(header::ETAG, value(&format!("\"{digest}\"")));
        said.on(serve_content(
            Head {
                method: &r.method,
                headers: &r.headers,
            },
            h,
            f,
            size,
            added,
        )
        .await)
    }
}

impl Said {
    /// `res` with what the door said on it, before anything else is.
    fn on(self, mut res: Response) -> Response {
        let mut h = self.headers;
        for (k, v) in self.trailers.iter() {
            if let Ok(name) = HeaderName::from_bytes(format!("trailer-{}", k.as_str()).as_bytes()) {
                h.append(name, v.clone());
            }
        }
        for (k, v) in res.headers.iter() {
            h.append(k.clone(), v.clone());
        }
        res.headers = h;
        res
    }
}

/// An ask's body: a `payday.Asset` as JSON, strictly, whose `ref` says a
/// digest and a size and nothing else.
fn parse_ask(b: &[u8]) -> Result<Asset, Error> {
    let invalid =
        |why: String| Error::invalid_field("", &format!("an ask is a payday.Asset as JSON: {why}"));
    let v: Value = serde_json::from_slice(b).map_err(|e| invalid(e.to_string()))?;
    let o = v
        .as_object()
        .ok_or_else(|| invalid("not an object".into()))?;
    for (k, v) in o {
        match k.as_str() {
            "ref" => {
                if let Some(r) = v.as_object() {
                    if let Some(k) = r
                        .keys()
                        .find(|k| !matches!(k.as_str(), "digest" | "size" | "url"))
                    {
                        return Err(invalid(format!("unknown field {k:?}")));
                    }
                }
            }
            "embedded" | "name" | "mediaType" | "media_type" => {}
            _ => return Err(invalid(format!("unknown field {k:?}"))),
        }
    }
    let a = Asset::from_json(&v).map_err(|e| invalid(e.message))?;
    let Some(AssetBody::Ref(r)) = &a.body else {
        return Err(Error::invalid_field(
            "ref",
            "an ask says the file's digest and size, in `ref`",
        ));
    };
    let mut vs = Vec::new();
    if let Some(why) = check_digest(&r.digest) {
        vs.push(super::Violation::new("ref.digest", why));
    }
    if r.size < 0 {
        vs.push(super::Violation::new("ref.size", "is less than nothing"));
    }
    if !r.url.is_empty() {
        vs.push(super::Violation::new("ref.url", "is the server's to write"));
    }
    if !vs.is_empty() {
        return Err(Error::invalid(vs));
    }
    Ok(a)
}

fn asset_ref(digest: &str, size: i64, url: &str) -> Asset {
    Asset {
        body: Some(AssetBody::Ref(Ref {
            digest: digest.into(),
            size,
            url: url.into(),
        })),
        ..Default::default()
    }
}

/// A path that named the caller's own tenant -- `_`, or nothing for an
/// upload -- from a caller who is of none.
fn no_own_tenant() -> ConnectError {
    refusal::refuse(
        refusal::Reason::NoTenant,
        "this call is of no tenant, so a path names the tenant it is for: <path><tenant>",
    )
}

/// An upload to an alias that names no tenant, or to a tenant the call may not
/// name.
fn no_tenant_named() -> ConnectError {
    ConnectError::not_found("the path names no tenant")
}

fn not_found_connect() -> ConnectError {
    not_found().into_connect()
}

/// Whether a GET asks where the file is rather than for it: `Accept:
/// application/json`, and no other type.
fn wants_location(h: &HeaderMap) -> bool {
    let mut vs = h.get_all(header::ACCEPT).iter();
    let (Some(v), None) = (vs.next(), vs.next()) else {
        return false;
    };
    v.to_str()
        .ok()
        .and_then(parse_media_type)
        .is_some_and(|t| t == "application/json")
}

fn value(v: &str) -> HeaderValue {
    HeaderValue::from_str(v).unwrap_or_else(|_| HeaderValue::from_static(""))
}

/// `t` as std's, which `httpdate` reads and writes.
fn std_time(t: SystemTime) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default()
}

fn rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default();
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn json_response(status: StatusCode, v: &Value) -> Response {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Response {
        status,
        headers: h,
        body: Body::Full(serde_json::to_vec(v).unwrap_or_default()),
        close: false,
    }
}

/// A signed URL is a bearer's for as long as it is good, so nothing keeps it.
fn no_store(mut res: Response) -> Response {
    res.headers
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

/// A 307 to `loc`, as Go's `http.Redirect` writes one.
fn redirect(loc: &str) -> Response {
    let mut h = HeaderMap::new();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(header::LOCATION, value(loc));
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    let escaped = loc
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&#34;")
        .replace('\'', "&#39;");
    Response {
        status: StatusCode::TEMPORARY_REDIRECT,
        headers: h,
        body: Body::Full(format!("<a href=\"{escaped}\">Temporary Redirect</a>.\n\n").into_bytes()),
        close: false,
    }
}

/// `err` as a call's refusal is answered over HTTP: the status its code is
/// given, and Connect's JSON of it.
pub fn refuse(err: ConnectError) -> Response {
    answer(err.code.http_status(), err)
}

/// `err` with the status `status`, as Connect's JSON; what the error carries
/// as headers and trailers on the response.
pub fn answer(status: StatusCode, err: ConnectError) -> Response {
    let mut h = HeaderMap::new();
    for (k, v) in err.response_headers().iter() {
        h.append(k.clone(), v.clone());
    }
    for (k, v) in err.trailers().iter() {
        if let Ok(name) = HeaderName::from_bytes(format!("trailer-{}", k.as_str()).as_bytes()) {
            h.append(name, v.clone());
        }
    }
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Response {
        status,
        headers: h,
        body: Body::Full(err.to_json().to_vec()),
        close: false,
    }
}

/// A refusal of the store's: its cause said on the log and never answered;
/// and an upload larger than the store takes is 413, not the 429 its code is
/// given, since a client told 429 waits and sends the same request again.
fn fail(e: Error) -> Response {
    let large = e.is_too_large();
    let err = e.into_connect();
    if large {
        answer(StatusCode::PAYLOAD_TOO_LARGE, err)
    } else {
        refuse(err)
    }
}

fn refuse_method(r: &Request, allow: &'static str) -> Response {
    let mut res = answer(
        StatusCode::METHOD_NOT_ALLOWED,
        ConnectError::unimplemented(format!(
            "{} does not take {}; it takes {allow}",
            r.path, r.method
        )),
    );
    res.headers
        .insert(header::ALLOW, HeaderValue::from_static(allow));
    res
}

/// A request's body as the store reads it: whether it failed, to be told
/// from the store's own failure.
struct Watched {
    r: Box<dyn Source>,
    failed: bool,
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let res = Pin::new(&mut self.r).poll_read(cx, buf);
        if let Poll::Ready(Err(_)) = &res {
            self.failed = true;
        }
        res
    }
}

/// What of a request its file is served by. A `Request` is not shared
/// between threads, its body being read by one; these are.
#[derive(Clone, Copy)]
struct Head<'a> {
    method: &'a Method,
    headers: &'a HeaderMap,
}

/// A file that is no store's, as [Handler] serves a stored one: a range, a
/// conditional request on the `ETag` of `h`, `HEAD`. What a server's built page
/// is served by.
pub async fn serve_file(
    method: &Method,
    headers: &HeaderMap,
    h: HeaderMap,
    f: Box<dyn BlobReader>,
    size: u64,
) -> Response {
    serve_content(Head { method, headers }, h, f, size, None).await
}

/// The file as Go's `http.ServeContent` serves one: a range, a conditional
/// request on the ETag and the time it was added, `HEAD`.
async fn serve_content(
    r: Head<'_>,
    mut h: HeaderMap,
    mut f: Box<dyn BlobReader>,
    size: u64,
    added: Option<SystemTime>,
) -> Response {
    let modified = added.filter(|t| *t > SystemTime::UNIX_EPOCH);
    if let Some(t) = modified {
        h.insert(
            header::LAST_MODIFIED,
            value(&httpdate::fmt_http_date(std_time(t))),
        );
    }
    let etag = h
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    match preconditions(r, &etag, modified) {
        Precondition::Failed => {
            return Response {
                status: StatusCode::PRECONDITION_FAILED,
                headers: h,
                body: Body::Empty,
                close: false,
            };
        }
        Precondition::NotModified => {
            h.remove(header::CONTENT_TYPE);
            h.remove(header::CONTENT_LENGTH);
            h.remove(header::CONTENT_ENCODING);
            if h.contains_key(header::ETAG) {
                h.remove(header::LAST_MODIFIED);
            }
            return Response {
                status: StatusCode::NOT_MODIFIED,
                headers: h,
                body: Body::Empty,
                close: false,
            };
        }
        Precondition::Ranged(ranged) => {
            let (mut status, mut start, mut len) = (StatusCode::OK, 0, size);
            if ranged {
                if let Some(spec) = r.headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                    match parse_range(spec, size) {
                        Err(why) => {
                            h.insert(header::CONTENT_RANGE, value(&format!("bytes */{size}")));
                            let mut res = answer_text(StatusCode::RANGE_NOT_SATISFIABLE, why);
                            for (k, v) in h.iter() {
                                if k != header::CONTENT_TYPE {
                                    res.headers.append(k.clone(), v.clone());
                                }
                            }
                            return res;
                        }
                        // More than the file is asked for: the file whole.
                        Ok(ranges) if ranges.iter().map(|r| r.1).sum::<u64>() > size => {}
                        // A single range is the part; several are answered
                        // with the whole, rather than in parts.
                        Ok(ranges) if ranges.len() == 1 => {
                            let (s, l) = ranges[0];
                            (status, start, len) = (StatusCode::PARTIAL_CONTENT, s, l);
                            h.insert(
                                header::CONTENT_RANGE,
                                value(&format!("bytes {s}-{}/{size}", s + l - 1)),
                            );
                        }
                        Ok(_) => {}
                    }
                }
            }
            h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            h.insert(header::CONTENT_LENGTH, value(&len.to_string()));
            let head = *r.method == Method::HEAD;
            if let Err(e) = f.seek(std::io::SeekFrom::Start(start)).await {
                return fail(super::error::failed(flob::Error::Io(e)));
            }
            Response {
                status,
                headers: h,
                body: if head {
                    Body::Empty
                } else {
                    Body::Reader { reader: f, len }
                },
                close: false,
            }
        }
    }
}

fn answer_text(status: StatusCode, text: &str) -> Response {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    Response {
        status,
        headers: h,
        body: Body::Full(format!("{text}\n").into_bytes()),
        close: false,
    }
}

enum Precondition {
    Failed,
    NotModified,
    /// Served; with whether a `Range` is to be honoured.
    Ranged(bool),
}

/// Go's `checkPreconditions`, over a strong ETag and a time to the second.
fn preconditions(r: Head<'_>, etag: &str, modified: Option<SystemTime>) -> Precondition {
    let get = |k: header::HeaderName| r.headers.get(k).and_then(|v| v.to_str().ok());
    let time = |k| {
        get(k)
            .and_then(|v| httpdate::parse_http_date(v).ok())
            .map(|t| {
                SystemTime::UNIX_EPOCH + t.duration_since(std::time::UNIX_EPOCH).unwrap_or_default()
            })
    };
    let secs = |t: SystemTime| {
        t.duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default()
    };
    let head_or_get = *r.method == Method::GET || *r.method == Method::HEAD;

    let if_match = match get(header::IF_MATCH) {
        Some(v) => Some(etag_match(v, etag, true)),
        None => match (time(header::IF_UNMODIFIED_SINCE), modified) {
            (Some(since), Some(m)) => Some(secs(m) <= secs(since)),
            _ => None,
        },
    };
    if if_match == Some(false) {
        return Precondition::Failed;
    }
    match get(header::IF_NONE_MATCH) {
        Some(v) => {
            if etag_match(v, etag, false) {
                return if head_or_get {
                    Precondition::NotModified
                } else {
                    Precondition::Failed
                };
            }
        }
        None => {
            if let (true, Some(since), Some(m)) =
                (head_or_get, time(header::IF_MODIFIED_SINCE), modified)
                && secs(m) <= secs(since)
            {
                return Precondition::NotModified;
            }
        }
    }
    // If-Range: a range only of the file it names.
    let ranged = match get(header::IF_RANGE) {
        Some(v) if head_or_get && r.headers.contains_key(header::RANGE) => {
            if v.starts_with('"') || v.starts_with("W/") {
                etag_match(v, etag, true) && !v.starts_with("W/")
            } else {
                let at = httpdate::parse_http_date(v).ok().map(|t| {
                    SystemTime::UNIX_EPOCH
                        + t.duration_since(std::time::UNIX_EPOCH).unwrap_or_default()
                });
                match (at, modified) {
                    (Some(t), Some(m)) => secs(t) == secs(m),
                    _ => false,
                }
            }
        }
        _ => true,
    };
    Precondition::Ranged(ranged)
}

/// Whether the list `v` of an `If-Match` or `If-None-Match` names `etag`:
/// `*` any, and a weak tag only where `strong` is not asked.
fn etag_match(v: &str, etag: &str, strong: bool) -> bool {
    if etag.is_empty() {
        return false;
    }
    v.split(',').map(str::trim).any(|t| {
        if t == "*" {
            return true;
        }
        match t.strip_prefix("W/") {
            Some(weak) => !strong && weak == etag,
            None => t == etag,
        }
    })
}

/// Go's `parseRange`: each range a start and a length within `size`.
fn parse_range(s: &str, size: u64) -> Result<Vec<(u64, u64)>, &'static str> {
    const INVALID: &str = "invalid range";
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let spec = s.strip_prefix("bytes=").ok_or(INVALID)?;
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for ra in spec.split(',') {
        let ra = ra.trim_matches(|c| c == ' ' || c == '\t');
        if ra.is_empty() {
            continue;
        }
        let (start, end) = ra.split_once('-').ok_or(INVALID)?;
        let (start, end) = (
            start.trim_matches([' ', '\t']),
            end.trim_matches([' ', '\t']),
        );
        if start.is_empty() {
            // The last `end` bytes.
            if end.is_empty() || end.starts_with('-') {
                return Err(INVALID);
            }
            let mut n: u64 = end.parse().map_err(|_| INVALID)?;
            if n > size {
                n = size;
            }
            ranges.push((size - n, n));
        } else {
            let i: u64 = start.parse().map_err(|_| INVALID)?;
            if i >= size {
                no_overlap = true;
                continue;
            }
            let len = if end.is_empty() {
                size - i
            } else {
                let mut j: u64 = end.parse().map_err(|_| INVALID)?;
                if i > j {
                    return Err(INVALID);
                }
                if j >= size {
                    j = size - 1;
                }
                j - i + 1
            };
            ranges.push((i, len));
        }
    }
    if no_overlap && ranges.is_empty() {
        return Err("invalid range: failed to overlap");
    }
    Ok(ranges)
}

/// A handler's answer is sent from any thread of a server.
#[cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
fn served_anywhere(h: &Handler, r: Request) {
    fn send<T: Send>(_: T) {}
    send(h.serve(r));
}
