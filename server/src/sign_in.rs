//! A page's sign-in: the session it ends in ([session]), and the way there
//! through an OpenID Connect issuer ([Page], payday's `authoidc.Page`).
//!
//! ```text
//! GET   /oidc/login?next=/somewhere   to the issuer: state, nonce, PKCE
//! GET   /oidc/callback                the code exchanged, the ID token checked, a session
//! POST  /oidc/logout                  the session ended here, then at the issuer
//! ```
//!
//! # What a sign-in is held to
//!
//! The round trip is carried in a cookie of its own, sealed under a key drawn
//! from the client's secret: the state the issuer sends back, the nonce the ID
//! token carries, the PKCE verifier its code is redeemed with, and where to
//! land. A callback in a browser that did not begin it finds no flow there,
//! which is what stops somebody else's callback signing this browser in as
//! them. The callback clears the cookie whatever it answers. It is one cookie,
//! so one sign-in at a time in a browser: the last one begun.
//!
//! The answer names this issuer where it names one (`iss`, RFC 9207), and has
//! to where discovery says it always does. The ID token's signature, issuer,
//! audience and times hold, with a minute of skew; `azp` is this client where
//! it is said, and is said where there are several audiences; the nonce is the
//! flow's; `at_hash`, where it is said, is the access token's.
//!
//! What a refused browser is told is one sentence. Why goes to the log, with
//! no code, token or verifier in it.
//!
//! # Its limits
//!
//! - One issuer and one confidential client, by `client_secret_basic`. The
//!   scope asked for is `openid`: who somebody is, and the app's rows say the
//!   rest. The access token is dropped, and nothing is refreshed.
//! - ID tokens are RS256 or ES256, under a key with a `kid`.
//! - No `max_age`, `prompt`, `login_hint` or other parameter of the app's, and
//!   no page of the app's for a refusal.
//! - The paths are `/oidc/`, and a sign-out lands on `/`.
//! - The issuer's certificate is one the system trusts.
//! - What discovery answered is kept for the life of the process. Keys rotate
//!   under it; an endpoint that moves takes a restart.
//! - Any replica finishes a flow another began, but the session it ends in is
//!   the process's own ([paydirt_store::auth::Sessions]): replicas need a
//!   balancer that keeps a browser on one, and a restart signs everybody out.
pub mod session;

use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, Nonce, RandomizedNonceKey},
    constant_time::verify_slices_are_equal,
    hmac,
};
use axum::{
    Router,
    extract::Request,
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use chrono::{DateTime, Utc};
use connectrpc::{ConnectError, ErrorCode};
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{Jwk, JwkSet, KeyOperations, PublicKeyUse},
};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use session::{Cookies, Who, one, said, set};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

/// How long a browser has between leaving for the issuer and coming back.
const FLOW: i64 = 600;
/// How long an issuer that did not answer is taken to be down, so that the
/// sign-ins that come meanwhile are told at once.
const RETRY: Duration = Duration::from_secs(5);

/// The issuer and this app's client there. The client is a confidential one
/// with the authorization code grant, registered with `client_secret_basic`,
/// `<origin>/oidc/callback` as its redirect and `<origin>/` as where a
/// sign-out comes back to.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// As its `iss` spells it: HTTPS, or HTTP on a loopback address.
    pub issuer: String,
    pub client_id: String,
    /// The environment variable that holds the client's secret.
    pub client_secret_env: String,
    /// Where a browser reaches this app, scheme and host. Said here and not
    /// read off a request: a proxy may have rewritten the `Host`, and the
    /// issuer compares the redirect exactly.
    pub origin: String,
}

/// What the issuer said of whom it signed in: an ID token's claims, verified.
#[derive(Clone, Debug)]
pub struct Claims {
    /// `sub`.
    pub subject: String,
    /// `auth_time`, where the issuer says it.
    pub authenticated_at: Option<DateTime<Utc>>,
    /// Every claim.
    pub all: Value,
}

/// A page's sign-in through an issuer. Nothing is asked of the issuer until
/// the first browser comes, so an app whose issuer is down still starts.
#[derive(Clone)]
pub struct Page(Arc<Inner>);

struct Inner {
    issuer: String,
    client_id: String,
    secret: String,
    origin: String,
    redirect: String,
    client: Client,
    seal: RandomizedNonceKey,
    found: Mutex<Found>,
    keys: Mutex<Option<(JwkSet, Instant)>>,
}
#[derive(Default)]
struct Found {
    published: Option<Arc<Published>>,
    down: Option<Instant>,
}
/// What discovery answered.
struct Published {
    authorization: Url,
    token: Url,
    jwks: Url,
    end_session: Option<Url>,
    /// Every answer of the issuer's names it (RFC 9207).
    names_itself: bool,
}
/// One round trip, as the cookie carries it.
#[derive(Serialize, Deserialize)]
struct Flow {
    state: String,
    nonce: String,
    verifier: String,
    next: String,
    expires: i64,
}
/// A sign-in that did not end in a session, with why for the log.
enum Refused {
    /// A callback that is not one.
    Forged(String),
    /// The issuer could not be asked, or a session not made.
    Unavailable(String),
    /// Somebody the issuer knows and this app does not serve.
    Unserved(String),
}
use Refused::{Forged, Unavailable, Unserved};
fn forged(why: &str) -> Refused {
    Forged(why.into())
}

/// `url`, which the client's secret or a browser may be sent to: HTTPS, or
/// HTTP on a loopback address unless `https`.
fn secure(url: &str, https: bool) -> Result<Url, String> {
    let u = Url::parse(url).map_err(|e| format!("{url:?}: {e}"))?;
    let loopback = matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if u.scheme() != "https" && (https || u.scheme() != "http" || !loopback) {
        return Err(format!("{url:?}: HTTPS, or HTTP on a loopback address"));
    }
    if !u.username().is_empty() || u.password().is_some() || u.fragment().is_some() {
        return Err(format!("{url:?}: a URL with a user or a fragment"));
    }
    Ok(u)
}
fn random() -> Result<String, Refused> {
    let mut b = [0; 32];
    aws_lc_rs::rand::fill(&mut b).map_err(|_| Unavailable("no randomness".into()))?;
    Ok(B64.encode(b))
}
/// `pairs`, as a form is encoded.
fn form(pairs: &[(&str, &str)]) -> String {
    let mut u = Url::parse("http://form").expect("a URL");
    u.query_pairs_mut().extend_pairs(pairs);
    u.query().unwrap_or_default().to_owned()
}
/// The first parameter `name` of a request.
fn param(r: &Parts, name: &str) -> Option<String> {
    let mut u = Url::parse("http://query").expect("a URL");
    u.set_query(r.uri.query());
    let found = u.query_pairs().find(|(k, _)| k == name);
    found.map(|(_, v)| v.into_owned())
}
fn same(a: &str, b: &str) -> bool {
    verify_slices_are_equal(a.as_bytes(), b.as_bytes()).is_ok()
}
/// A word the issuer sent, kept to what an error code is made of, so that a
/// line of the log is not somebody else's text.
fn word(v: &str) -> String {
    let sound = |c: char| if c.is_ascii_graphic() { c } else { '?' };
    v.chars().take(64).map(sound).collect()
}
/// An answer of the issuer's, up to a mebibyte.
async fn read<T: DeserializeOwned>(mut r: reqwest::Response) -> Result<T, String> {
    let mut body = Vec::new();
    while let Some(chunk) = r.chunk().await.map_err(|_| "it stopped answering")? {
        if body.len() + chunk.len() > 1 << 20 {
            return Err("its answer is too long".into());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| "its answer does not read".into())
}

impl Page {
    pub fn new(config: Config) -> Result<Self, String> {
        secure(&config.issuer, false).map_err(|e| format!("sign_in.issuer: {e}"))?;
        let origin = secure(&config.origin, false).map_err(|e| format!("sign_in.origin: {e}"))?;
        if origin.path() != "/" || origin.query().is_some() {
            return Err("sign_in.origin: a scheme and a host, and no path".into());
        }
        if config.client_id.is_empty() {
            return Err("sign_in.client_id: the issuer knows this app as something".into());
        }
        let env = &config.client_secret_env;
        let secret = std::env::var(env).unwrap_or_default();
        if secret.is_empty() {
            return Err(format!(
                "sign_in.client_secret_env: {env:?} holds no secret"
            ));
        }
        let origin = origin.origin().ascii_serialization();
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
        let key = hmac::sign(&key, b"paydirt sign_in flow cookie");
        let seal = RandomizedNonceKey::new(&AES_256_GCM, key.as_ref());
        Ok(Self(Arc::new(Inner {
            redirect: format!("{origin}/oidc/callback"),
            origin,
            issuer: config.issuer,
            client_id: config.client_id,
            secret,
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()
                .map_err(|e| e.to_string())?,
            seal: seal.map_err(|_| "sign_in: no key for the flow's cookie")?,
            found: Default::default(),
            keys: Default::default(),
        })))
    }

    /// The redirect the client is registered with at the issuer.
    pub fn redirect(&self) -> &str {
        &self.0.redirect
    }

    /// The three routes, ending in a session of `cookies`. `who` answers whom
    /// a sign-in is here, and refuses somebody the issuer knows and this app
    /// does not serve: 403, or 502 for `Unavailable`.
    pub fn routes<F, Fut>(&self, cookies: Cookies, who: F) -> Router
    where
        F: Fn(Claims) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<Who, ConnectError>> + Send,
    {
        let (page, c) = (self.0.clone(), cookies.clone());
        let login = move |req: Request| {
            let (page, c) = (page.clone(), c.clone());
            async move { answer(page.login(&c, &req.into_parts().0).await) }
        };
        let (page, c) = (self.0.clone(), cookies.clone());
        let callback = move |req: Request| {
            let (page, c, who) = (page.clone(), c.clone(), who.clone());
            async move {
                let mut out = answer(page.callback(&c, who, &req.into_parts().0).await);
                // Whatever was answered: a flow is finished once.
                let cleared = set(flow_cookie(&c), "", c.is_secure(), 0);
                out.headers_mut().append(header::SET_COOKIE, cleared);
                out
            }
        };
        let page = self.0.clone();
        let logout = move |headers: HeaderMap| {
            let (page, c) = (page.clone(), cookies.clone());
            async move { page.logout(&c, &headers).await }
        };
        Router::new()
            .route("/oidc/login", get(login))
            .route("/oidc/callback", get(callback))
            .route("/oidc/logout", post(logout))
    }
}

fn flow_cookie(c: &Cookies) -> &'static str {
    if c.is_secure() {
        "__Host-pd_oidc"
    } else {
        "pd_oidc"
    }
}
fn answer(r: Result<Response, Refused>) -> Response {
    let (status, text, why) = match r {
        Ok(out) => return out,
        Err(Forged(why)) => (
            StatusCode::BAD_REQUEST,
            "The sign-in did not complete. Start again.",
            why,
        ),
        Err(Unavailable(why)) => (
            StatusCode::BAD_GATEWAY,
            "The sign-in service is not answering. Try again in a moment.",
            why,
        ),
        Err(Unserved(why)) => (
            StatusCode::FORBIDDEN,
            "This account cannot sign in here.",
            why,
        ),
    };
    paydirt::log::say(&format!("a sign-in did not complete: {why}"));
    said(status, text)
}
/// Sends the browser on to `to`, with a cookie.
fn go(status: StatusCode, to: &str, cookie: Option<HeaderValue>) -> Response {
    let Ok(to) = HeaderValue::from_str(to) else {
        return said(StatusCode::BAD_GATEWAY, "nowhere to go");
    };
    let headers = [
        (header::LOCATION, to),
        (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
    ];
    let mut out = (status, headers).into_response();
    if let Some(cookie) = cookie {
        out.headers_mut().append(header::SET_COOKIE, cookie);
    }
    out
}

impl Inner {
    async fn login(&self, cookies: &Cookies, r: &Parts) -> Result<Response, Refused> {
        let mut to = self.discover().await?.authorization.clone();
        let flow = Flow {
            state: random()?,
            nonce: random()?,
            verifier: random()?,
            next: self.landing(&param(r, "next").unwrap_or_default()),
            expires: Utc::now().timestamp() + FLOW,
        };
        to.query_pairs_mut().extend_pairs([
            ("response_type", "code"),
            ("client_id", &self.client_id),
            ("redirect_uri", &self.redirect),
            ("scope", "openid"),
            ("state", &flow.state),
            ("nonce", &flow.nonce),
            (
                "code_challenge",
                &B64.encode(Sha256::digest(&flow.verifier)),
            ),
            ("code_challenge_method", "S256"),
        ]);
        let sealed = self
            .sealed(&flow)
            .ok_or_else(|| Unavailable("the flow was not sealed".into()))?;
        let cookie = set(flow_cookie(cookies), &sealed, cookies.is_secure(), FLOW);
        Ok(go(StatusCode::FOUND, to.as_str(), Some(cookie)))
    }

    async fn callback<F, Fut>(
        &self,
        cookies: &Cookies,
        who: F,
        r: &Parts,
    ) -> Result<Response, Refused>
    where
        F: Fn(Claims) -> Fut,
        Fut: Future<Output = Result<Who, ConnectError>>,
    {
        let flow = one(&r.headers, flow_cookie(cookies))
            .and_then(|v| self.opened(v))
            .ok_or_else(|| forged("no flow in this browser"))?;
        if Utc::now().timestamp() >= flow.expires {
            return Err(forged("the flow is too old"));
        }
        if !same(&param(r, "state").unwrap_or_default(), &flow.state) {
            return Err(forged("the state is not this browser's flow's"));
        }
        let published = self.discover().await?;
        match param(r, "iss") {
            Some(iss) if iss != self.issuer => {
                return Err(forged("the answer names another issuer"));
            }
            None if published.names_itself => {
                return Err(forged(
                    "the answer names no issuer, which says it always does",
                ));
            }
            _ => {}
        }
        if let Some(e) = param(r, "error") {
            return Err(Forged(format!("the issuer answered {}", word(&e))));
        }
        let code = param(r, "code").ok_or_else(|| forged("no code"))?;
        let (id_token, access) = self
            .exchange(&published.token, &code, &flow.verifier)
            .await?;
        let claims = self
            .verify(&published.jwks, &id_token, &access, &flow.nonce)
            .await?;
        let mut who = who(claims).await.map_err(|e| {
            let why = e.message.clone().unwrap_or_default();
            match e.code {
                ErrorCode::Unavailable => Unavailable(why),
                _ => Unserved(why),
            }
        })?;
        who.held = id_token;
        let session = cookies
            .mint(who)
            .map_err(|f| Unavailable(format!("no session: {}", f.message)))?;
        // The session the browser held before is ended, not left beside this
        // one: whoever had its key does not go on holding it.
        if let Some(old) = cookies.key(&r.headers) {
            cookies.sessions().revoke(old);
        }
        Ok(go(StatusCode::SEE_OTHER, &flow.next, Some(session)))
    }

    /// Two hops: the session here, then the issuer's own, without which the
    /// next sign-in would come back signed in and ask nobody.
    ///
    /// Only from a page of this app's. Another site's POST carries no `Lax`
    /// cookie, but its answer would still clear it, which is a sign-out any
    /// page can cause.
    async fn logout(&self, cookies: &Cookies, headers: &HeaderMap) -> Response {
        let ours = match headers.get(header::ORIGIN) {
            Some(o) if o != "null" => o.as_bytes() == self.origin.as_bytes() || cookies.named(o),
            // `null` is this app's own form under `no-referrer`, and a
            // sandboxed frame's: what no page writes tells them apart.
            _ => headers
                .get("sec-fetch-site")
                .is_some_and(|v| v == "same-origin"),
        };
        if !ours {
            let why = "a sign-out is posted from this app's own pages";
            return said(StatusCode::FORBIDDEN, why);
        }
        let ended = cookies
            .key(headers)
            .and_then(|key| cookies.sessions().take(key));
        let home = format!("{}/", self.origin);
        let mut to = home.clone();
        if let Some(s) = ended.filter(|s| !s.held.is_empty())
            && let Ok(published) = self.discover().await
            && let Some(mut end) = published.end_session.clone()
        {
            end.query_pairs_mut().extend_pairs([
                ("client_id", &self.client_id),
                ("id_token_hint", &s.held),
                ("post_logout_redirect_uri", &home),
            ]);
            to = end.into();
        }
        go(StatusCode::SEE_OTHER, &to, Some(cookies.cleared()))
    }

    /// Where a browser may be sent after signing in: a path on this origin,
    /// and `/` for anything else -- a URL, `//elsewhere`, and what a browser
    /// reads as one.
    fn landing(&self, next: &str) -> String {
        let path = next.starts_with('/')
            && !next.starts_with("//")
            && !next.contains(|c: char| c == '\\' || c.is_control());
        let url = Url::parse(&self.origin).and_then(|o| o.join(next));
        match url {
            Ok(u) if path && u.origin().ascii_serialization() == self.origin => {
                let to = match u.query() {
                    Some(q) => format!("{}?{q}", u.path()),
                    None => u.path().to_owned(),
                };
                // `/.//elsewhere` is `//elsewhere` once its dots are gone.
                if to.starts_with("//") { "/".into() } else { to }
            }
            _ => "/".into(),
        }
    }

    /// Sealed to the redirect as well: a flow of one origin's is none of
    /// another's with the same client.
    fn sealed(&self, flow: &Flow) -> Option<String> {
        let mut b = serde_json::to_vec(flow).ok()?;
        let aad = Aad::from(self.redirect.as_bytes());
        let nonce = self.seal.seal_in_place_append_tag(aad, &mut b).ok()?;
        Some(B64.encode([nonce.as_ref().as_slice(), &b].concat()))
    }
    fn opened(&self, v: &str) -> Option<Flow> {
        let b = B64.decode(v).ok()?;
        let (nonce, sealed) = b.split_at_checked(12)?;
        let nonce = Nonce::try_assume_unique_for_key(nonce).ok()?;
        let aad = Aad::from(self.redirect.as_bytes());
        let mut sealed = sealed.to_vec();
        let plain = self.seal.open_in_place(nonce, aad, &mut sealed).ok()?;
        serde_json::from_slice(plain).ok()
    }

    async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T, String> {
        let r = self.client.get(url).send().await;
        let r = r.map_err(|_| "it does not answer")?;
        if !r.status().is_success() {
            return Err(format!("it answered {}", r.status().as_u16()));
        }
        read(r).await
    }

    /// What the issuer publishes, asked once for every sign-in waiting on it.
    async fn discover(&self) -> Result<Arc<Published>, Refused> {
        let mut found = self.found.lock().await;
        if let Some(p) = &found.published {
            return Ok(p.clone());
        }
        if found.down.is_some_and(|t| t.elapsed() < RETRY) {
            return Err(Unavailable("the issuer did not answer a moment ago".into()));
        }
        match self.ask().await {
            Ok(p) => Ok(found.published.insert(Arc::new(p)).clone()),
            Err(why) => {
                found.down = Some(Instant::now());
                Err(Unavailable(format!("the issuer's discovery: {why}")))
            }
        }
    }
    async fn ask(&self) -> Result<Published, String> {
        #[derive(Deserialize)]
        struct Discovery {
            issuer: String,
            authorization_endpoint: String,
            token_endpoint: String,
            jwks_uri: String,
            end_session_endpoint: Option<String>,
            #[serde(default)]
            authorization_response_iss_parameter_supported: bool,
        }
        let https = self.issuer.starts_with("https://");
        let at = format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        );
        let d: Discovery = self.get(secure(&at, https)?).await?;
        if d.issuer != self.issuer {
            return Err("it is another issuer's".into());
        }
        Ok(Published {
            authorization: secure(&d.authorization_endpoint, https)?,
            token: secure(&d.token_endpoint, https)?,
            jwks: secure(&d.jwks_uri, https)?,
            end_session: d
                .end_session_endpoint
                .map(|u| secure(&u, https))
                .transpose()?,
            names_itself: d.authorization_response_iss_parameter_supported,
        })
    }

    /// The ID token and the access token `code` is good for.
    async fn exchange(
        &self,
        at: &Url,
        code: &str,
        verifier: &str,
    ) -> Result<(String, String), Refused> {
        // RFC 6749 §2.3.1: the two halves are form-encoded before they are
        // the header's.
        let half = |v: &str| form(&[("", v)])[1..].to_owned();
        let body = form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &self.redirect),
            ("code_verifier", verifier),
        ]);
        let r = self
            .client
            .post(at.clone())
            .basic_auth(half(&self.client_id), Some(half(&self.secret)))
            .header(header::ACCEPT, "application/json")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|_| Unavailable("the issuer did not exchange the code".into()))?;
        let status = r.status();
        if status.is_server_error() {
            return Err(Unavailable(format!(
                "the issuer did not exchange the code: {}",
                status.as_u16()
            )));
        }
        let v: Value = read(r)
            .await
            .map_err(|why| Unavailable(format!("the issuer's tokens: {why}")))?;
        if !status.is_success() {
            return Err(Forged(format!(
                "the issuer did not exchange the code: {} {}",
                status.as_u16(),
                word(v["error"].as_str().unwrap_or_default())
            )));
        }
        let id = v["id_token"].as_str().filter(|t| !t.is_empty());
        let id = id.ok_or_else(|| forged("the issuer answered no ID token"))?;
        let access = v["access_token"].as_str().unwrap_or_default();
        Ok((id.into(), access.into()))
    }

    /// The key `kid`, fetched again when it is not among those kept.
    async fn key(&self, at: &Url, kid: &str) -> Result<Option<Jwk>, Refused> {
        let mut keys = self.keys.lock().await;
        let stale = keys.as_ref().is_none_or(|(set, loaded)| {
            loaded.elapsed() > Duration::from_secs(300)
                || (set.find(kid).is_none() && loaded.elapsed() > Duration::from_secs(1))
        });
        if stale {
            let set = self.get(at.clone()).await;
            let set = set.map_err(|why| Unavailable(format!("the issuer's keys: {why}")))?;
            *keys = Some((set, Instant::now()));
        }
        Ok(keys.as_ref().and_then(|(set, _)| set.find(kid)).cloned())
    }

    async fn verify(
        &self,
        jwks: &Url,
        raw: &str,
        access: &str,
        nonce: &str,
    ) -> Result<Claims, Refused> {
        let head = decode_header(raw).map_err(|_| forged("the ID token does not read"))?;
        if !matches!(head.alg, Algorithm::RS256 | Algorithm::ES256) {
            return Err(forged("the ID token is signed neither RS256 nor ES256"));
        }
        let kid = head.kid.unwrap_or_default();
        let jwk = self
            .key(jwks, &kid)
            .await?
            .filter(|k| {
                let k = &k.common;
                k.public_key_use
                    .as_ref()
                    .is_none_or(|u| *u == PublicKeyUse::Signature)
                    && k.key_operations
                        .as_ref()
                        .is_none_or(|ops| ops.contains(&KeyOperations::Verify))
                    && k.key_algorithm
                        .is_none_or(|a| Algorithm::try_from(a).ok() == Some(head.alg))
            })
            .ok_or_else(|| forged("the ID token is signed by no key of the issuer's"))?;
        let key = DecodingKey::from_jwk(&jwk).map_err(|_| forged("the issuer's key is not one"))?;
        let mut rules = Validation::new(head.alg);
        rules.leeway = 60;
        rules.validate_nbf = true;
        rules.set_issuer(&[&self.issuer]);
        rules.set_audience(&[&self.client_id]);
        rules.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        let all = decode::<Value>(raw, &key, &rules)
            .map_err(|e| Forged(format!("the ID token does not verify: {e}")))?
            .claims;
        // OIDC Core §3.1.3.7, 4 and 5.
        match all.get("azp") {
            Some(azp) if azp.as_str() != Some(&self.client_id) => {
                return Err(forged("the ID token was issued to another party"));
            }
            None if all["aud"].as_array().is_some_and(|a| a.len() > 1) => {
                return Err(forged("the ID token does not say which party it is for"));
            }
            _ => {}
        }
        if !same(all["nonce"].as_str().unwrap_or_default(), nonce) {
            return Err(forged("the ID token's nonce is not the flow's"));
        }
        if let Some(hash) = all.get("at_hash") {
            let half = B64.encode(&Sha256::digest(access)[..16]);
            if !same(hash.as_str().unwrap_or_default(), &half) {
                return Err(forged("the ID token's at_hash is not the access token's"));
            }
        }
        let subject = all["sub"].as_str().unwrap_or_default().to_owned();
        if subject.is_empty() {
            return Err(forged("the ID token names nobody"));
        }
        let at = all["auth_time"].as_i64();
        let authenticated_at = at.and_then(|t| DateTime::from_timestamp(t, 0));
        if authenticated_at.is_some_and(|t| t > Utc::now() + chrono::TimeDelta::minutes(1)) {
            return Err(forged("the ID token's auth_time has not come"));
        }
        Ok(Claims {
            subject,
            authenticated_at,
            all,
        })
    }
}
