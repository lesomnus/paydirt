//! A browser's session: the cookie it is carried in, and the endpoint a page
//! signs in to, asks and signs out of (payday's `authsession.Sessions.Serve`).
//!
//! ```text
//! POST    signs in: 204 and the cookie
//! GET     says which session this browser holds: 200 and an identity
//! DELETE  ends it: 204 and the cookie cleared
//! ```
//!
//! A page's own calls are read by the app's resolver, off the same cookie:
//! [Cookies::key] and [Sessions::open], or [crate::authentication::session].
use crate::authentication::SESSION_COOKIE;
use axum::{
    Router,
    body::{Bytes, to_bytes},
    extract::Request,
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::get,
};
use connectrpc::{ConnectError, ErrorCode};
use paydirt_store::{Fault, auth::Sessions};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};

pub use paydirt_store::auth::Who;

/// How long a session lasts when nothing says: payday's.
pub const LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);
/// The most a sign-in's body may be. It is a form.
const FORM: usize = 64 << 10;

/// The sessions of a server and the cookie they are carried in: one value for
/// the end that sets the cookie and the end that reads it.
#[derive(Clone)]
pub struct Cookies {
    sessions: Sessions,
    secure: bool,
    lifetime: Duration,
    origins: Arc<[String]>,
}

impl Cookies {
    /// `sessions` in [SESSION_COOKIE], for [LIFETIME].
    pub fn new(sessions: Sessions) -> Self {
        Self {
            sessions,
            secure: true,
            lifetime: LIFETIME,
            origins: Arc::default(),
        }
    }
    /// In `pd_session`, which is not `Secure`: for a test server that serves
    /// plain HTTP, and nothing a person signs in to.
    pub fn insecure(mut self) -> Self {
        self.secure = false;
        self
    }
    /// How long a session lasts, used or not. There is no idle timeout.
    pub fn lifetime(mut self, lifetime: Duration) -> Self {
        self.lifetime = lifetime;
        self
    }
    /// Pages of these origins sign in and out here too, besides the server's
    /// own: the origins the deployment lets call with credentials
    /// ([crate::webcall::Door::origins]).
    pub fn origins(mut self, origins: &[String]) -> Self {
        self.origins = origins.into();
        self
    }
    pub fn sessions(&self) -> &Sessions {
        &self.sessions
    }
    /// The cookie's name.
    pub fn name(&self) -> &'static str {
        if self.secure {
            SESSION_COOKIE
        } else {
            "pd_session"
        }
    }
    pub(super) fn is_secure(&self) -> bool {
        self.secure
    }
    pub(super) fn named(&self, origin: &HeaderValue) -> bool {
        self.origins
            .iter()
            .any(|o| o.as_bytes() == origin.as_bytes())
    }
    /// The key a request carries: none where the cookie is not there, is
    /// there twice, or is not a cookie's value.
    pub fn key<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        one(headers, self.name())
    }
    /// A session for `who`, and the `Set-Cookie` that carries it. A `who`
    /// with no principal or no identity is refused.
    pub fn mint(&self, who: Who) -> Result<HeaderValue, Fault> {
        let (key, expires) = self.sessions.begin(who, self.lifetime)?;
        let age = (expires - chrono::Utc::now()).num_seconds().max(0);
        Ok(set(self.name(), &key, self.secure, age))
    }
    /// Ends the session a request carries, if it does, and answers the
    /// `Set-Cookie` that clears it.
    pub fn end(&self, headers: &HeaderMap) -> HeaderValue {
        if let Some(key) = self.key(headers) {
            self.sessions.revoke(key);
        }
        self.cleared()
    }
    pub(super) fn cleared(&self) -> HeaderValue {
        set(self.name(), "", self.secure, 0)
    }
    /// Whether a request is from a page of this app's, or from no page at
    /// all. No cookie is needed to sign in, so the cookie's `SameSite` is no
    /// defence of it: a page of another site could sign its visitor in as
    /// somebody of its own choosing.
    fn ours(&self, r: &Parts) -> bool {
        let origin = r.headers.get(header::ORIGIN);
        if origin.is_some_and(|o| self.named(o)) {
            return true;
        }
        match r.headers.get("sec-fetch-site").map(HeaderValue::as_bytes) {
            Some(b"same-origin" | b"none") => true,
            Some(v) if !v.is_empty() => false,
            // A browser that does not say, or no browser.
            _ => origin.is_none_or(|o| {
                let host = match r.uri.authority() {
                    Some(a) => Some(a.as_str()),
                    None => r.headers.get(header::HOST).and_then(|h| h.to_str().ok()),
                };
                let from = o.to_str().ok().and_then(|o| o.split_once("://"));
                matches!((from, host), (Some((_, from)), Some(host)) if from == host)
            }),
        }
    }
}

/// The value of the cookie `name`, carried once.
pub(super) fn one<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut found = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|h| h.to_str().ok())
        .flat_map(|h| h.split(';'))
        .filter_map(|c| c.trim().split_once('='))
        .filter(|(n, _)| *n == name)
        .map(|(_, v)| v);
    let v = found.next()?;
    let sound = !v.is_empty() && !v.contains(['"', '\\']);
    (found.next().is_none() && sound).then_some(v)
}

/// A `Set-Cookie`. `Lax` and not `Strict`: a browser comes back from an issuer
/// by a redirect from another site, which carries a `Lax` cookie alone.
pub(super) fn set(name: &str, value: &str, secure: bool, age: i64) -> HeaderValue {
    let secure = if secure { "Secure; " } else { "" };
    HeaderValue::try_from(format!(
        "{name}={value}; Path=/; {secure}HttpOnly; SameSite=Lax; Max-Age={age}"
    ))
    .expect("a cookie of this server's own making")
}

/// A plain answer: what the endpoints of a sign-in refuse with.
pub(super) fn said(status: StatusCode, text: &str) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::CACHE_CONTROL, "no-store"),
    ];
    (status, headers, format!("{text}\n")).into_response()
}

/// `/session`, over `cookies`. `verify` answers whom a sign-in's request --
/// its head and its body, 64 KiB at most -- is, and is where an app reads a
/// form of its own.
///
/// A page of another origin is refused, 403, before `verify` is asked. What
/// `verify` refuses is 401 and never says why; `Unavailable` alone is 503,
/// for a sign-in that could not be checked.
pub fn routes<F, Fut>(cookies: Cookies, verify: F) -> Router
where
    F: Fn(Parts, Bytes) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Who, ConnectError>> + Send,
{
    let (which, end) = (cookies.clone(), cookies.clone());
    let sign_in = move |req: Request| {
        let (cookies, verify) = (cookies.clone(), verify.clone());
        async move {
            let (head, body) = req.into_parts();
            if !cookies.ours(&head) {
                let why = "a sign-in is posted from this app's own pages";
                return said(StatusCode::FORBIDDEN, why);
            }
            let Ok(body) = to_bytes(body, FORM).await else {
                return said(StatusCode::PAYLOAD_TOO_LARGE, "too long for a sign-in");
            };
            let later = || said(StatusCode::SERVICE_UNAVAILABLE, "cannot sign in just now");
            let who = match verify(head, body).await {
                Ok(who) => who,
                Err(e) if e.code == ErrorCode::Unavailable => return later(),
                Err(_) => return said(StatusCode::UNAUTHORIZED, "unauthorized"),
            };
            match cookies.mint(who) {
                Ok(cookie) => {
                    (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response()
                }
                Err(f) if f.code == "invalid_argument" => {
                    said(StatusCode::UNAUTHORIZED, "unauthorized")
                }
                Err(_) => later(),
            }
        }
    };
    let which = move |headers: HeaderMap| async move { held(&which, &headers) };
    let sign_out = move |headers: HeaderMap| async move {
        let cleared = end.end(&headers);
        (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cleared)])
    };
    Router::new().route("/session", get(which).post(sign_in).delete(sign_out))
}

/// Which session the browser holds, and nothing about the person. A key that
/// names none is cleared, so the browser stops sending it.
fn held(cookies: &Cookies, headers: &HeaderMap) -> Response {
    let mut out = said(StatusCode::UNAUTHORIZED, "unauthorized");
    let Some(key) = cookies.key(headers) else {
        return out;
    };
    let Ok(s) = cookies.sessions.open(key, []) else {
        out.headers_mut()
            .insert(header::SET_COOKIE, cookies.cleared());
        return out;
    };
    let body = serde_json::json!({"identity": s.identity, "id": s.id, "tenantId": s.tenant});
    let headers = [
        (header::CONTENT_TYPE, "application/json"),
        (header::CACHE_CONTROL, "no-store"),
    ];
    (headers, body.to_string()).into_response()
}

/// The name of the store a page keeps for a session (payday's
/// `authsession.IdentityOf`): of what the session lets its caller see -- the
/// actor, the tenant, and each way it is narrowed, `None` for not at all --
/// and never of its key. The next sign-in that sees the same opens the same
/// store, and one that sees less does not.
pub fn identity(
    id: &str,
    tenant: &str,
    tenants: Option<Vec<String>>,
    sets: Option<Vec<String>>,
    actions: Option<Vec<String>>,
) -> String {
    #[derive(Serialize)]
    struct Seen<'a> {
        id: &'a str,
        tenant: &'a str,
        tenants: Option<Vec<String>>,
        sets: Option<Vec<String>>,
        actions: Option<Vec<String>>,
    }
    let axis = |v: Option<Vec<String>>| {
        v.map(|mut v| {
            v.sort();
            v.dedup();
            v
        })
    };
    let seen = Seen {
        id,
        tenant,
        tenants: axis(tenants),
        sets: axis(sets),
        actions: axis(actions),
    };
    let json = serde_json::to_vec(&seen).expect("strings encode");
    hex::encode(&Sha256::digest(json)[..8])
}
