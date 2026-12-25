use super::{Database, Principal, tokens};
use connectrpc::{ConnectError, RequestContext};
use paydirt_server::{
    authentication::{Config, Evidence, SESSION_COOKIE, Verifier},
    axum::Router,
    sign_in::{self, Claims, session::{self, Cookies, Who}},
    webcall::Door,
};
use paydirt_store::{Packet, auth::Sessions};
use serde_json::json;
use std::{collections::HashMap, sync::Arc, time::Duration};
#[derive(Clone)]
pub(super) struct Verified(pub Evidence);
pub(super) struct Providers {
    verifier: Verifier,
    bindings: HashMap<String, Principal>,
    cookies: Option<Cookies>,
    /// Whether `POST /session` takes what can be revoked.
    outlive: bool,
    /// The issuer whose access tokens are taken.
    issuer: Option<String>,
    /// Whether a subject may be a holder's identifier.
    holders: bool,
    /// A page's sign-in through an issuer ([Database::with_sign_in]).
    page: Option<sign_in::Page>,
}
/// A holder an issuer named by their identifier, as a session is bound to
/// them: no credential's binding is spelled so.
const HOLDER: &str = "holder:";
impl Providers {
    /// The sessions, and the key of the one a call is made in.
    fn session<'a>(&'a self, ctx: &'a RequestContext) -> Option<(&'a Cookies, &'a str)> {
        let cookies = self.cookies.as_ref().filter(|_| ctx.header("authorization").is_none())?;
        Some((cookies, cookies.key(ctx.headers())?))
    }
    pub(super) fn uses_session(&self, ctx: &RequestContext) -> Result<bool, ConnectError> {
        Ok(self.session(ctx).is_some())
    }
    pub(super) async fn verify(
        &self,
        ctx: &RequestContext,
    ) -> Result<Option<Evidence>, ConnectError> {
        if let Some((cookies, key)) = self.session(ctx) {
            // A call already admitted asks whether it still is: a stream, whose
            // being open is not a use of the session.
            let read = match ctx.extensions().get::<Verified>() {
                Some(_) => paydirt_server::authentication::session_stands,
                None => paydirt_server::authentication::session,
            };
            // A session this server no longer has is refused with its cookie cleared.
            return read(cookies.sessions(), cookies.name(), ctx, key).map(Some);
        }
        self.verifier.resolve(ctx).await
    }
    pub(super) fn principal(&self, e: &Evidence, action: &str) -> Result<Principal, ConnectError> {
        let p = self.bound(e)?;
        if e.actions
            .as_ref()
            .is_some_and(|v| !v.iter().any(|a| paydirt::tenant::covers(a, action)))
        {
            return Err(ConnectError::permission_denied(
                "method outside token grant",
            ));
        }
        Ok(p)
    }
    /// Who `e` is here, narrowed as its credential is.
    fn bound(&self, e: &Evidence) -> Result<Principal, ConnectError> {
        let mut p = self
            .bindings
            .get(&e.binding)
            .cloned()
            .or_else(|| {
                let (tenant, actor) = e.binding.strip_prefix(HOLDER)?.split_once('/')?;
                let one = json!({HOLDER: {"tenant": tenant, "actor": actor}});
                tokens(&one.to_string()).ok()?.remove(HOLDER)
            })
            .ok_or_else(|| ConnectError::unauthenticated("identity has no application binding"))?;
        let narrow = |current: &mut Option<Vec<Vec<u8>>>, remote: &Option<Vec<Vec<u8>>>| {
            if let Some(allowed) = remote {
                *current = Some(match current.take() {
                    Some(ids) => ids.into_iter().filter(|i| allowed.contains(i)).collect(),
                    None => allowed.clone(),
                })
            }
        };
        // An unqualified local identity has one tenant, even if the external
        // credential can name more. Intersect both boundaries.
        if e.tenants.is_some() && p.frame.tenants.is_none() {
            p.frame.tenants = Some(vec![p.frame.tenant.clone()])
        }
        narrow(&mut p.frame.tenants, &e.tenants);
        narrow(&mut p.frame.sets, &e.sets);
        p.frame.token_scope = e.scope.clone();
        Ok(p)
    }
    /// The session `e` signs a browser in to.
    fn who(&self, e: &Evidence) -> Result<Who, ConnectError> {
        let p = self.bound(e)?;
        let name = |v: &[u8]| paydirt::format_id(v).unwrap_or_default();
        let names = |v: &Option<Vec<Vec<u8>>>| v.as_ref().map(|v| v.iter().map(|id| name(id)).collect());
        // Two narrowings of what it may call, kept apart: a name says both.
        let actions = match (&p.methods, &e.actions) {
            (None, None) => None,
            (held, token) => Some(
                (held.iter().flatten().cloned())
                    .chain(token.iter().flatten().map(|a| format!("token:{a}")))
                    .chain(token.iter().map(|_| "token:".to_owned()))
                    .collect(),
            ),
        };
        let id = name(p.frame.actor.as_ref().or(p.frame.account.as_ref()).map_or(&[], |v| v));
        let tenant = name(&p.frame.tenant);
        Ok(Who {
            principal: serde_json::to_string(e).map_err(|_| ConnectError::internal("session encoding"))?,
            identity: session::identity(&id, &tenant, names(&p.frame.tenants), names(&p.frame.sets), actions),
            id,
            tenant,
            until: e.expires,
            ..Default::default()
        })
    }
}
impl Database {
    pub fn with_authentication(mut self, config: Config) -> Result<Self, String> {
        let verifier = Verifier::new(&config)?;
        let bindings =
            tokens(&serde_json::to_string(&config.bindings).map_err(|e| e.to_string())?)?;
        self.providers = Some(Arc::new(Providers {
            verifier,
            bindings,
            cookies: config.sessions.then(|| {
                let idle = config.session_idle_ms.map_or(session::IDLE, Duration::from_millis);
                Cookies::new(Sessions::default()).idle((!idle.is_zero()).then_some(idle))
            }),
            outlive: config.sessions_outlive_credentials,
            holders: false,
            issuer: config.oidc.map(|o| o.issuer),
            page: None,
        }));
        Ok(self)
    }
    /// Changes the cookie a session is carried in: `Cookies::insecure`, for a
    /// server whose pages are served over plain HTTP. After
    /// [Self::with_authentication], and before this is cloned.
    #[allow(dead_code)]
    pub fn with_session_cookies(mut self, change: impl FnOnce(Cookies) -> Cookies) -> Result<Self, String> {
        let providers = self.providers.as_mut().and_then(Arc::get_mut);
        let held = providers.and_then(|p| p.cookies.as_mut()).ok_or("there are no sessions")?;
        *held = change(held.clone());
        Ok(self)
    }
    /// A page's sign-in through the issuer `config` names, which
    /// [Self::sign_in_routes] serves. After [Self::with_authentication], and
    /// before this is cloned.
    pub fn with_sign_in(mut self, config: sign_in::Config) -> Result<Self, String> {
        let providers = self
            .providers
            .as_mut()
            .and_then(Arc::get_mut)
            .filter(|p| p.cookies.is_some())
            .ok_or("sign_in ends in a session: set authentication.sessions")?;
        // `oidc:SUBJECT` in `bindings` names a subject and not whose.
        if providers.issuer.as_ref().is_some_and(|i| *i != config.issuer) {
            return Err("sign_in.issuer and authentication.oidc.issuer are not one issuer".into());
        }
        providers.holders = config.subject_is_holder;
        providers.page = Some(sign_in::Page::new(config)?);
        Ok(self)
    }
    /// Where a page signs in, for `routes::http` to mount: `/session`, and
    /// `/oidc/` through the issuer [Self::with_sign_in] named. Nothing
    /// without `authentication.sessions`.
    ///
    /// A `POST /session` signs in whoever its access token says, for as long
    /// as the token lasts. A token that is asked about at each call and a
    /// client certificate are refused, since a session is not asked about
    /// again, unless `authentication.sessions_outlive_credentials` says
    /// otherwise. An app with a form of its own mounts
    /// `sign_in::session::routes` itself, and reads the form there.
    pub fn sign_in_routes(&self, door: &Door) -> Router {
        let Some(providers) = self.providers.clone() else {
            return Router::new();
        };
        let Some(cookies) = &providers.cookies else {
            return Router::new();
        };
        let cookies = cookies.clone().origins(door.origins());
        let mut routes = Router::new();
        if let Some(page) = &providers.page {
            let db = self.clone();
            routes = page.routes(cookies.clone(), move |c| {
                let db = db.clone();
                async move { db.signed_in(c).await }
            });
        }
        routes.merge(session::routes(cookies, move |head, _| {
            let providers = providers.clone();
            async move {
                let ctx = RequestContext::new(head.headers).with_extensions(head.extensions);
                let e = providers.verifier.resolve(&ctx).await?;
                let e = e.ok_or_else(|| ConnectError::unauthenticated("no credential"))?;
                if e.method != "oidc" && !providers.outlive {
                    return Err(ConnectError::unauthenticated("a session would outlive this credential"));
                }
                providers.who(&e)
            }
        }))
    }
    /// Who somebody the issuer signed in is here: whom `bindings` has for
    /// `oidc:SUBJECT`, or, with `sign_in.subject_is_holder`, the holder whose
    /// identifier the subject is, with the whole of what they may do. Anybody
    /// else is refused. An app that finds its people by another column asks
    /// its rows here.
    async fn signed_in(&self, c: Claims) -> Result<Who, ConnectError> {
        let providers = self.providers.as_ref().ok_or_else(|| ConnectError::internal("no providers"))?;
        let mut e = Evidence {
            binding: format!("oidc:{}", c.subject),
            method: "oidc".into(),
            authenticated_at: c.authenticated_at,
            expires: None,
            actions: None,
            tenants: None,
            sets: None,
            scope: String::new(),
        };
        if !providers.bindings.contains_key(&e.binding) {
            let nobody = || ConnectError::permission_denied("the subject is nobody here");
            let holder = paydirt::parse_id(&c.subject)
                .filter(|id| providers.holders && paydirt::has_domain(id, 2))
                // As this app spells it, and no other way: another spelling is
                // another subject, which a binding of this one says nothing of.
                .filter(|id| paydirt::format_id(id).as_deref() == Some(c.subject.as_str()))
                .ok_or_else(nobody)?;
            let tenant = {
                let _guard = self.lock.lock_arc().await;
                self.send(Packet::TenantOfHolder { holder: holder.to_vec() }).await?
            };
            use base64::Engine;
            let tenant = tenant
                .as_str()
                .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
                .ok_or_else(nobody)?;
            e.binding = format!("{HOLDER}{}/{}", hex::encode(tenant), hex::encode(holder));
        }
        providers.who(&e)
    }
    /// Called by an application's login handler after its normal authentication gate.
    pub fn login_cookie(
        &self,
        ctx: &RequestContext,
        identity: &str,
        ttl: Duration,
    ) -> Result<String, ConnectError> {
        let evidence = &ctx
            .extensions()
            .get::<Verified>()
            .ok_or_else(|| ConnectError::unauthenticated("login requires a verified provider"))?
            .0;
        if self.providers.as_ref().is_some_and(|p| p.session(ctx).is_some()) {
            return Err(ConnectError::unauthenticated(
                "login requires fresh credentials",
            ));
        }
        let (providers, cookies) = self
            .providers
            .as_ref()
            .and_then(|p| Some((p, p.cookies.clone()?)))
            .ok_or_else(|| ConnectError::failed_precondition("sessions are disabled"))?;
        evidence.live()?;
        let who = Who { identity: identity.into(), ..providers.who(evidence)? };
        let cookie = cookies.lifetime(ttl).mint(who).map_err(super::error)?;
        cookie.to_str().map(str::to_owned).map_err(|_| ConnectError::internal("session cookie"))
    }
    pub fn logout_cookie(&self, ctx: &RequestContext) -> Result<String, ConnectError> {
        let cookies = self.providers.as_ref().and_then(|p| p.cookies.as_ref());
        let cookie = match cookies {
            Some(cookies) => cookies.end(ctx.headers()),
            None => return Ok(paydirt_server::authentication::cleared(SESSION_COOKIE)),
        };
        cookie.to_str().map(str::to_owned).map_err(|_| ConnectError::internal("session cookie"))
    }
    pub fn evidence<'a>(&self, ctx: &'a RequestContext) -> Option<&'a Evidence> {
        ctx.extensions().get::<Verified>().map(|v| &v.0)
    }
}
