//! Verified native identity evidence. Deployment bindings supply application roles.
pub(crate) mod issuer;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use connectrpc::{ConnectError, RequestContext};
use issuer::{Issuer, read, secure};
use jsonwebtoken::{Algorithm, Validation, decode, decode_header};
use paydirt::refusal::{Reason, refuse};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
type Result<T> = std::result::Result<T, ConnectError>;
fn bad() -> ConnectError {
    ConnectError::unauthenticated("invalid or expired credential")
}
fn unavailable() -> ConnectError {
    ConnectError::unavailable("identity provider unavailable")
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Oidc {
    pub issuer: String,
    pub audience: String,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Remote {
    pub url: String,
    pub bearer_env: String,
}
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub oidc: Option<Oidc>,
    pub introspection: Option<Remote>,
    pub bindings: BTreeMap<String, Value>,
    pub sessions: bool,
    /// How long a session lives unused, in milliseconds: half an hour when
    /// it is not said, and for ever, up to its lifetime, at zero.
    pub session_idle_ms: Option<u64>,
    /// `POST /session` takes an introspected token and a client certificate
    /// too. The session is not asked about again: it goes on after the token
    /// is revoked or the certificate has run out, for as long as a session
    /// lasts, and without the certificate's key.
    pub sessions_outlive_credentials: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Evidence {
    pub binding: String,
    pub method: String,
    pub authenticated_at: Option<DateTime<Utc>>,
    pub expires: Option<DateTime<Utc>>,
    pub actions: Option<Vec<String>>,
    pub tenants: Option<Vec<Vec<u8>>>,
    pub sets: Option<Vec<Vec<u8>>>,
    /// The app's own word about the token (`TokenIntrospectResponse.scope`),
    /// answered back as the identity store was given it: carried to the
    /// app's handlers, and read by nothing here. Empty for a token that
    /// carries none, and for an OIDC token, whose `scope` is the provider's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
}
impl Evidence {
    fn new(binding: String, method: &str) -> Self {
        Self {
            binding,
            method: method.into(),
            authenticated_at: None,
            expires: None,
            actions: None,
            tenants: None,
            sets: None,
            scope: String::new(),
        }
    }
    pub fn live(&self) -> Result<()> {
        if self.expires.is_some_and(|v| v <= Utc::now()) {
            Err(bad())
        } else {
            Ok(())
        }
    }
}
/// The cookie a browser's session is carried in. `__Host-` makes a browser
/// refuse it unless it is `Secure`, has no `Domain` and is at `Path=/`.
pub const SESSION_COOKIE: &str = "__Host-pd_session";
/// The `Set-Cookie` that makes a browser drop the session cookie `name`.
///
/// The attributes it is set with: a browser matches the cookie to replace by
/// name, path and domain, so one cleared at another path leaves the original
/// where it was, and a `__Host-` one without `Secure` or `Path=/` is not
/// stored at all. A name without that prefix is not `Secure`, as
/// [crate::sign_in::session::Cookies::insecure] sets it.
pub fn cleared(name: &str) -> String {
    let secure = if name.starts_with("__") {
        "Secure; "
    } else {
        ""
    };
    format!("{name}=; Path=/; {secure}HttpOnly; SameSite=Lax; Max-Age=0")
}
/// The evidence the session `key`, read from the cookie `name`, was signed
/// in with: payday's `Sessions.Handler`.
///
/// A key that names no session this server holds -- never issued, signed
/// out, expired, or holding evidence that has -- is refused
/// `Unauthenticated` with [cleared] on the answer, so the browser stops
/// sending it rather than being refused for it on every call until its own
/// `Max-Age` runs out. A live session refused for anything else keeps its
/// cookie: one that a page's `payday-identity` does not name is still the
/// browser's, and only the page was left behind by it. Nor is a value that
/// is not a cookie's cleared, which payday reads as no cookie at all.
pub fn session(
    sessions: &paydirt_store::auth::Sessions,
    name: &str,
    ctx: &RequestContext,
    key: &str,
) -> Result<Evidence> {
    evidence(sessions.open(key, []), name, ctx, key)
}
/// [session], for a stream that asks whether it still stands: not a use of
/// the session, so a page left open does not keep it from going idle.
pub fn session_stands(
    sessions: &paydirt_store::auth::Sessions,
    name: &str,
    ctx: &RequestContext,
    key: &str,
) -> Result<Evidence> {
    evidence(sessions.peek(key, []), name, ctx, key)
}
fn evidence(
    found: std::result::Result<paydirt_store::auth::Session, paydirt_store::auth::Refusal>,
    name: &str,
    ctx: &RequestContext,
    key: &str,
) -> Result<Evidence> {
    use axum::http::{HeaderValue, header::SET_COOKIE};
    let gone = || {
        let mut err = ConnectError::unauthenticated("session expired");
        if !key.is_empty()
            && key
                .bytes()
                .all(|b| (0x20..0x7f).contains(&b) && !matches!(b, b'"' | b';' | b'\\'))
            && let Ok(v) = HeaderValue::from_str(&cleared(name))
        {
            err.response_headers_mut().append(SET_COOKIE, v);
        }
        err
    };
    // The session before the identity a page expects of it, so a dead one is
    // cleared whatever the page was made for.
    let s = found.map_err(|_| gone())?;
    for h in ctx.headers().get_all("payday-identity") {
        let expected = h
            .to_str()
            .map_err(|_| ConnectError::unauthenticated("invalid expected identity"))?;
        if expected != s.identity {
            return Err(ConnectError::unauthenticated(
                "session belongs to another identity",
            ));
        }
    }
    let e: Evidence = serde_json::from_str(&s.principal)
        .map_err(|_| ConnectError::internal("invalid stored session"))?;
    // What it was signed in with has run out, so it never works again.
    e.live().map_err(|_| gone())?;
    Ok(e)
}
pub struct Verifier {
    client: Client,
    oidc: Option<(Issuer, String)>,
    remote: Option<(Url, String)>,
}
impl Verifier {
    pub fn new(config: &Config) -> std::result::Result<Self, String> {
        let oidc = config
            .oidc
            .as_ref()
            .map(|o| {
                if o.audience.is_empty() {
                    return Err("OIDC requires audience".to_string());
                }
                Ok((Issuer::new(&o.issuer)?, o.audience.clone()))
            })
            .transpose()?;
        let remote = config
            .introspection
            .as_ref()
            .map(|r| {
                let u = secure(
                    &format!(
                        "{}/payday.TokenService/Introspect",
                        r.url.trim_end_matches('/')
                    ),
                    false,
                )?;
                if u.query().is_some() {
                    return Err("introspection.url has no query".to_string());
                }
                let token = std::env::var(&r.bearer_env)
                    .map_err(|_| "missing introspection service credential")?;
                if token.is_empty() {
                    return Err("empty introspection service credential".to_string());
                }
                Ok((u, token))
            })
            .transpose()?;
        Ok(Self {
            client: issuer::client()?,
            oidc,
            remote,
        })
    }
    async fn jwt(&self, issuer: &Issuer, audience: &str, token: &str) -> Result<Evidence> {
        let h = decode_header(token).map_err(|_| bad())?;
        if !matches!(h.alg, Algorithm::RS256 | Algorithm::ES256)
            || !matches!(h.typ.as_deref(), Some("at+jwt" | "application/at+jwt"))
        {
            return Err(bad());
        }
        let kid = h
            .kid
            .as_deref()
            .filter(|s| !s.is_empty() && s.len() < 256)
            .ok_or_else(bad)?;
        let key = issuer
            .key(kid, h.alg, None)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(bad)?;
        let mut validation = Validation::new(h.alg);
        validation.leeway = 0;
        validation.validate_nbf = true;
        validation.set_issuer(&[&issuer.url]);
        validation.set_audience(&[audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        let c = decode::<Value>(token, &key, &validation)
            .map_err(|_| bad())?
            .claims;
        let timestamp = |k: &str| {
            c[k].as_i64()
                .and_then(|n| DateTime::from_timestamp(n, 0))
                .ok_or_else(bad)
        };
        for k in ["sub", "client_id", "jti"] {
            if c[k].as_str().is_none_or(str::is_empty) {
                return Err(bad());
            }
        }
        let issued = timestamp("iat")?;
        let expires = timestamp("exp")?;
        if issued > Utc::now() || expires <= issued {
            return Err(bad());
        }
        let mut id = Evidence::new(format!("oidc:{}", c["sub"].as_str().unwrap()), "oidc");
        id.expires = Some(expires);
        id.authenticated_at = c
            .get("auth_time")
            .map(|_| timestamp("auth_time"))
            .transpose()?;
        if id.authenticated_at.is_some_and(|t| t > issued) {
            return Err(bad());
        }
        Ok(id)
    }
    async fn introspect(&self, url: &Url, application: &str, token: &str) -> Result<Evidence> {
        let reply = self
            .client
            .post(url.clone())
            .bearer_auth(application)
            .header("Connect-Protocol-Version", "1")
            .json(&json!({"token":token}))
            .send()
            .await
            .map_err(|_| unavailable())?;
        if !reply.status().is_success() {
            let err: Value = read(reply, 32768).await.map_err(|_| unavailable())?;
            return Err(if err["code"] == "not_found" {
                refuse(Reason::UnknownToken, "no such token")
            } else {
                unavailable()
            });
        }
        let c: Value = read(reply, 65536).await.map_err(|_| unavailable())?;
        let id = |v: &Value| {
            STANDARD
                .decode(v.as_str().ok_or_else(unavailable)?)
                .ok()
                .filter(|b| b.len() == 16)
                .ok_or_else(unavailable)
        };
        let text = |k: &str| c[k].as_str().filter(|s| !s.is_empty());
        let binding = match (text("tenantId"), text("id"), text("tenant"), text("alias")) {
            (Some(_), Some(_), None, None) => format!(
                "remote:{}/{}",
                hex::encode(id(&c["tenantId"])?),
                hex::encode(id(&c["id"])?)
            ),
            (None, None, Some(t), Some(a)) if !t.contains('/') && !a.contains('/') => {
                format!("remote:{t}/{a}")
            }
            _ => return Err(unavailable()),
        };
        let mut e = Evidence::new(binding, "token");
        let g = &c["grant"];
        let array = |key: &str| {
            g.get(key)
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default()
        };
        let ids = |flag: &str, k: &str| {
            if g[flag] == true {
                Ok(None)
            } else {
                array(k)
                    .iter()
                    .map(id)
                    .collect::<Result<Vec<_>>>()
                    .map(Some)
            }
        };
        e.tenants = ids("anyTenant", "tenants")?;
        e.sets = ids("anySet", "sets")?;
        if g["anyAction"] != true {
            e.actions = Some(
                array("actions")
                    .iter()
                    .map(|v| v.as_str().map(str::to_owned).ok_or_else(unavailable))
                    .collect::<Result<_>>()?,
            )
        }
        let stamp = |k: &str| {
            c.get(k)
                .map(|v| {
                    v.as_str()
                        .ok_or_else(unavailable)?
                        .parse::<DateTime<Utc>>()
                        .map_err(|_| unavailable())
                })
                .transpose()
        };
        e.scope = match c.get("scope") {
            None | Some(Value::Null) => String::new(),
            Some(v) => v.as_str().ok_or_else(unavailable)?.to_owned(),
        };
        e.authenticated_at = stamp("dateAuthenticated")?;
        e.expires = stamp("dateExpired")?;
        e.live()?;
        Ok(e)
    }
    pub async fn resolve(&self, ctx: &RequestContext) -> Result<Option<Evidence>> {
        if let Some(raw) = ctx.header("authorization") {
            let token = raw
                .to_str()
                .ok()
                .and_then(|s| s.split_once(' '))
                .filter(|(s, t)| {
                    s.eq_ignore_ascii_case("bearer") && !t.is_empty() && t.len() < 16384
                })
                .map(|(_, t)| t)
                .ok_or_else(bad)?;
            if let Some((issuer, audience)) = &self.oidc
                && (self.remote.is_none() || token.matches('.').count() == 2)
            {
                return self.jwt(issuer, audience, token).await.map(Some);
            }
            if let Some((u, t)) = &self.remote {
                return self.introspect(u, t, token).await.map(Some);
            }
            return Err(bad());
        }
        Ok(ctx
            .extensions()
            .get::<crate::PeerCertificate>()
            .map(|p| Evidence::new(format!("mtls:{}", p.0), "mtls")))
    }
}
