//! App-verified authority to represent a person. Header values are claims, not proof.
use super::{Database, Principal};
use chrono::{DateTime, Utc};
use connectrpc::{ConnectError, RequestContext, ServiceStream};
use futures_util::{FutureExt, StreamExt};
use paydirt_store::Frame;
use serde_json::Value;
use std::{sync::Arc, time::Duration};

#[derive(Clone, Debug, Default)]
pub struct Authentication {
    pub method: String,
    pub at: Option<DateTime<Utc>>,
}
/// How often what this process knows of an open stream's caller is looked at.
const EVERY: Duration = Duration::from_millis(100);
impl Authentication {
    pub fn fresh(&self, now: DateTime<Utc>, window: Duration) -> bool {
        !window.is_zero()
            && self.at.is_some_and(|at| {
                now.signed_duration_since(at)
                    .to_std()
                    .is_ok_and(|age| age <= window)
            })
    }
}
#[derive(Clone, Debug)]
pub struct Parties {
    pub actor: Authentication,
    pub caller: Option<Authentication>,
    pub recorded: Option<DateTime<Utc>>,
}
pub struct Claim<'a> {
    pub caller: &'a Frame,
    pub authentication: &'a Authentication,
    pub reference: &'a str,
    pub subject: [u8; 16],
    pub method: &'a str,
    pub request: Option<&'a Value>,
    pub recorded: Option<DateTime<Utc>>,
}
#[derive(Clone)]
pub struct Lease {
    pub until: DateTime<Utc>,
    pub active: Arc<dyn Fn() -> bool + Send + Sync>,
}
impl Lease {
    pub fn check(&self) -> Result<(), ConnectError> {
        if self.until <= Utc::now() || !(self.active)() {
            return Err(ConnectError::permission_denied(
                "presence expired or revoked",
            ));
        }
        Ok(())
    }
}
#[derive(Clone)]
pub struct Person {
    pub frame: Frame,
    pub name: Option<String>,
    pub methods: Option<Vec<String>>,
    pub authentication: Authentication,
    pub lease: Lease,
    /// The agent calls by a delegation this verifier checked -- issued to it,
    /// by this person, method by method, with an end and a revocation -- and
    /// has no authority of its own. The person alone is then asked: the
    /// agent's roles, tenants and sets are not, and only the credential's own
    /// grant still narrows the call. What bounds the agent instead is
    /// `covers`. Left false, both parties are asked.
    pub delegated: bool,
    /// The methods the delegation covers, by the names the transport knows
    /// them by (patterns as a role names them). A delegated call is held to it
    /// for every method decided for it: the one dispatched, and each read a
    /// `ResourceService` Watch or Search makes under a type's Get or List.
    /// `None` covers nothing. Not asked of a call that is not delegated.
    pub covers: Option<Vec<String>>,
}
pub type Verify = dyn Fn(Claim<'_>) -> Result<Person, ConnectError> + Send + Sync;
/// What bounds a call's tenants besides what the actor holds: the
/// credential's grant (`None`: any), and the caller of a represented call
/// that is not delegated, which is asked as a party as the actor is.
pub(super) struct Bound {
    pub grant: Option<Vec<Vec<u8>>>,
    pub caller: Option<Frame>,
}
#[derive(Clone)]
struct Request(Value);
/// What the verifier said of the call, asked once: a search's read of each
/// type's List and a stream's of each row are decided under the call it was
/// asked about, and held to what it said then (payday's gate asks once, of
/// the method dispatched).
#[derive(Clone)]
pub struct Asked(Person);
fn header<'a>(ctx: &'a RequestContext, key: &str) -> Result<Option<&'a str>, ConnectError> {
    let mut all = ctx.headers().get_all(key).iter();
    let value = all
        .next()
        .map(|h| h.to_str())
        .transpose()
        .map_err(|_| denied())?;
    if all.next().is_some() || value.is_some_and(|s| s.is_empty() || s.len() > 512) {
        return Err(denied());
    }
    Ok(value)
}
fn denied() -> ConnectError {
    ConnectError::permission_denied("presence claim refused")
}
impl Database {
    pub fn with_presence(
        mut self,
        verify: impl Fn(Claim<'_>) -> Result<Person, ConnectError> + Send + Sync + 'static,
    ) -> Self {
        self.presence = Some(Arc::new(verify));
        self
    }
    pub fn presence_request<I: serde::Serialize>(
        mut ctx: RequestContext,
        req: impl FnOnce() -> I,
    ) -> Result<RequestContext, ConnectError> {
        if ctx.header("payday-presence").is_some() {
            ctx.extensions_mut()
                .insert(Request(paydirt::any::to_value(&req()).map_err(|_| denied())?));
        }
        Ok(ctx)
    }
    pub(super) fn represented(
        &self,
        ctx: &mut RequestContext,
        mut device: Principal,
        method: &str,
        direct: bool,
    ) -> Result<(Principal, Bound), ConnectError> {
        // Every credential passes here, and its own list stays on the call.
        device.frame.methods = device.methods.clone();
        let mut auth = Authentication {
            method: "credential".into(),
            at: None,
        };
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(e) = self.evidence(ctx) {
            auth = Authentication {
                method: e.method.clone(),
                at: e.authenticated_at,
            };
        }
        let presence = header(ctx, "payday-presence")?.map(str::to_owned);
        let subject = header(ctx, "payday-subject")?;
        let recorded = header(ctx, "payday-recorded")?
            .map(|t| t.parse::<DateTime<Utc>>().map_err(|_| denied()))
            .transpose()?;
        if presence.is_none() && subject.is_none() && recorded.is_none() {
            ctx.extensions_mut().insert(Parties {
                actor: auth,
                caller: None,
                recorded: None,
            });
            // A credential that is itself a represented principal names its
            // caller and the caller's tenant: that party is asked as well.
            let caller = device.frame.caller.as_ref().map(|actor| Frame {
                actor: Some(actor.clone()),
                tenant: device.frame.caller_tenant.clone().unwrap_or_default(),
                row: device.frame.caller_row.clone(),
                tenants: None,
                sets: None,
                account: None,
                caller: None,
                caller_tenant: None,
                caller_row: None,
                presence: None,
                counterpart: None,
                ..device.frame.clone()
            });
            let grant = self.grant(ctx, &device.frame);
            return Ok((device, Bound { grant, caller }));
        }
        let subject = subject
            .and_then(paydirt::parse_id)
            .filter(|id| *id != [0; 16])
            .ok_or_else(denied)?;
        if direct
            || device.frame.caller.is_some()
            || device.frame.tenant.is_empty()
            || device.frame.actor.is_none()
        {
            return Err(denied());
        }
        // The caller asked as a party: decided first, so that a call it may not
        // make is answered so whatever the verifier says. The verifier is
        // still asked, since only it says whether the caller is delegated, and
        // a delegated caller is not asked as a party.
        let refused = self.policy.as_ref().is_some_and(|policy| {
            !device
                .name
                .as_deref()
                .is_some_and(|n| policy.pin().1.allows(n, method))
        });
        let who = match ctx.extensions().get::<Asked>() {
            Some(Asked(who)) => who.clone(),
            None => {
                let who = self.presence.as_ref().ok_or_else(denied)?(Claim {
                    caller: &device.frame,
                    authentication: &auth,
                    reference: presence.as_deref().ok_or_else(denied)?,
                    subject,
                    method,
                    request: ctx.extensions().get::<Request>().map(|v| &v.0),
                    recorded,
                })
                .map_err(|e| if refused { denied() } else { e })?;
                ctx.extensions_mut().insert(Asked(who.clone()));
                who
            }
        };
        if refused && !who.delegated {
            return Err(denied());
        }
        if who.frame.actor.as_deref() != Some(subject.as_slice())
            || who.frame.caller.is_some()
            || who.frame.tenant.is_empty()
            || who.frame.account.is_some()
        {
            return Err(denied());
        }
        if who.delegated {
            if !who
                .covers
                .as_ref()
                .is_some_and(|v| v.iter().any(|m| paydirt::tenant::covers(m, method)))
            {
                return Err(ConnectError::permission_denied(format!(
                    "{method}: a delegation is held to the methods it covers, and this one does not cover that"
                )));
            }
        }
        if who
            .methods
            .as_ref()
            .is_some_and(|v| !v.iter().any(|m| paydirt::tenant::covers(m, method)))
        {
            return Err(denied());
        }
        who.lease.check()?;
        let mut frame = who.frame;
        // The tenants are met in `authorize`, once the tenant policy has
        // answered for each party asked; here each party's frame is kept.
        let grant = self.grant(ctx, &device.frame);
        let mut caller = None;
        if who.delegated {
            // The credential's grant, and not what the agent holds: from the
            // provider that verified it, or a static token's own lists.
            #[allow(unused_mut)]
            let mut sets = device.frame.sets.clone();
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(e) = self.evidence(ctx) {
                sets = e.sets.clone();
            }
            if let Some(granted) = sets {
                frame.sets = Some(match frame.sets.take() {
                    Some(own) => own.into_iter().filter(|s| granted.contains(s)).collect(),
                    None => granted,
                });
            }
        } else {
            caller = Some(device.frame.clone());
            if let Some(device_sets) = device.frame.sets {
                frame.sets = Some(
                    frame
                        .sets
                        .take()
                        .map(|sets| {
                            sets.into_iter()
                                .filter(|s| device_sets.contains(s))
                                .collect()
                        })
                        .unwrap_or(device_sets),
                )
            }
        }
        frame.presence = presence;
        frame.delegated = who.delegated;
        frame.methods = device.frame.methods;
        frame.caller = device.frame.actor;
        frame.caller_row = device.frame.row;
        frame.caller_tenant = Some(device.frame.tenant);
        ctx.extensions_mut().insert(who.lease);
        ctx.extensions_mut().insert(Parties {
            actor: who.authentication,
            caller: Some(auth),
            recorded,
        });
        Ok((
            Principal {
                name: who.name,
                frame,
                methods: who.methods,
            },
            Bound { grant, caller },
        ))
    }
    /// The tenants the credential was made for (`None`: any): what the
    /// provider that verified it says, or a static token's own list.
    fn grant(&self, ctx: &RequestContext, credential: &Frame) -> Option<Vec<Vec<u8>>> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(e) = self.evidence(ctx) {
            return e.tenants.clone();
        }
        let _ = ctx;
        credential.tenants.clone()
    }
    /// Ends an open stream whose caller may not have it any more: whose
    /// presence was withdrawn, or who is refused when asked about again, with
    /// what a call made now would be answered (payday's `gate.Recheck`). A
    /// store that could not be asked ends nothing.
    pub fn enforce_presence<T: Send + 'static>(
        ctx: &RequestContext,
        mut upstream: ServiceStream<T>,
    ) -> ServiceStream<T> {
        let lease = ctx.extensions().get::<Lease>().cloned();
        let standing = ctx
            .extensions()
            .get::<super::Standing>()
            .filter(|s| !s.public || s.db.looks(ctx))
            .cloned();
        if lease.is_none() && standing.is_none() {
            return upstream;
        }
        let ctx = ctx.clone();
        let leased = lease.is_some();
        let present = move || lease.as_ref().map_or(Ok(()), Lease::check);
        Box::pin(async_stream::try_stream! {
            // Asked beside the stream, so that an answer that is long in coming
            // holds nothing up.
            let refused = async {
                match standing {
                    Some(s) => s.db.refused(&ctx, &s).await,
                    None => std::future::pending().await,
                }
            }.fuse();
            futures_util::pin_mut!(refused);
            loop{
                present()?;
                let next=upstream.next().fuse();
                let tick=every(leased).fuse();
                futures_util::pin_mut!(next,tick);
                let message=futures_util::select_biased! {
                    e=refused=>Some(Err(e)),
                    v=next=>v,
                    _=tick=>continue,
                };
                match message{None=>break,Some(v)=>{present()?;yield v?;}}
            }
        })
    }
    /// Whether this process knows by itself anything of the caller of `ctx`
    /// that can change while a stream is open.
    fn looks(&self, ctx: &RequestContext) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        let verified = self.evidence(ctx).is_some();
        #[cfg(target_arch = "wasm32")]
        let verified = false;
        verified
            || self.policy.is_some()
            || ctx.extensions().get::<super::ResolvedKey>().is_some()
    }
    /// Asks about the caller of `ctx` for as long as nobody refuses it, and
    /// answers with the refusal: what this process knows each [EVERY], and
    /// everything a new call would be asked each `with_recheck`. That nobody
    /// could say is said on the log once, and once more when somebody could.
    async fn refused(&self, ctx: &RequestContext, standing: &super::Standing) -> ConnectError {
        let looks = self.looks(ctx);
        let ask = || {
            async {
                if standing.public {
                    return std::future::pending().await;
                }
                futures_timer::Delay::new(self.recheck).await;
                self.ask_again(ctx, standing).await
            }
            .fuse()
        };
        let asked = ask();
        futures_util::pin_mut!(asked);
        let mut unanswered = false;
        loop {
            let tick = every(looks).fuse();
            futures_util::pin_mut!(tick);
            let answer = futures_util::select_biased! {
                v = asked => v,
                _ = tick => {
                    if let Err(e) = self.check_credential(ctx).await
                        && super::stands_refused(&e)
                    {
                        return e;
                    }
                    continue;
                }
            };
            asked.set(ask());
            let method = format!("/{}Service/{}", standing.entity, standing.method);
            match answer {
                Err(e) if super::stands_refused(&e) => return e,
                Err(e) if !unanswered => {
                    unanswered = true;
                    paydirt::log::say(&format!(
                        "level=ERROR msg=\"could not say whether an open stream's caller may still have it; it is left open\" method={method} cause={:?}",
                        e.message.as_deref().unwrap_or_default()
                    ));
                }
                Err(_) => {}
                Ok(()) if unanswered => {
                    unanswered = false;
                    paydirt::log::say(&format!(
                        "level=INFO msg=\"an open stream's caller could be asked about again\" method={method}"
                    ));
                }
                Ok(()) => {}
            }
        }
    }
}
/// The next [EVERY], and never where nothing is looked at.
async fn every(looks: bool) {
    if looks {
        futures_timer::Delay::new(EVERY).await
    } else {
        std::future::pending().await
    }
}
