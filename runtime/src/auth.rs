//! Revocable session credentials for an application-owned sign-in endpoint.
use crate::{Fault, Result};
use chrono::{DateTime, Utc};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
#[derive(Clone)]
pub struct Sessions(Arc<Mutex<HashMap<String, Session>>>);
/// Whom a sign-in found, as [Sessions::begin] keeps it.
#[derive(Clone, Default)]
pub struct Who {
    /// What the app reads the caller of a call from: its own text, and never
    /// told to the browser.
    pub principal: String,
    /// The name of the store a page keeps for this session, which its calls
    /// say in `payday-identity`.
    pub identity: String,
    /// The actor and the tenant, as `GET /session` tells a page. Empty for a
    /// session that names none.
    pub id: String,
    pub tenant: String,
    /// Kept for the sign-out and for nothing else: an issuer's ID token.
    pub held: String,
    /// When what it was signed in with runs out, which ends the session where
    /// that is before its lifetime does.
    pub until: Option<DateTime<Utc>>,
}
#[derive(Clone)]
pub struct Session {
    pub principal: String,
    pub identity: String,
    pub id: String,
    pub tenant: String,
    pub held: String,
    expires: DateTime<Utc>,
    idle: Option<Idle>,
}
/// How long a session lives unused, and when that is over.
#[derive(Clone)]
struct Idle {
    of: chrono::TimeDelta,
    until: DateTime<Utc>,
}
impl Session {
    fn live(&self, now: DateTime<Utc>) -> bool {
        self.expires > now && self.idle.as_ref().is_none_or(|i| i.until > now)
    }
}
impl Default for Sessions {
    fn default() -> Self {
        Self(Default::default())
    }
}
impl Sessions {
    pub fn issue(&self, principal: String, identity: String, ttl: Duration) -> Result<String> {
        let who = Who {
            principal,
            identity,
            ..Default::default()
        };
        self.begin(who, ttl, None).map(|(key, _)| key)
    }
    /// A session for `who`: its key, and when it ends however much it is
    /// used. With `idle` it ends that long after its last use, too.
    pub fn begin(
        &self,
        who: Who,
        ttl: Duration,
        idle: Option<Duration>,
    ) -> Result<(String, DateTime<Utc>)> {
        if who.identity.is_empty() || who.principal.is_empty() || ttl.is_zero() {
            return Err(Fault::invalid(
                "principal, identity and session lifetime required",
            ));
        }
        let now = Utc::now();
        let expires = now
            .checked_add_signed(
                chrono::TimeDelta::from_std(ttl)
                    .map_err(|_| Fault::invalid("invalid session lifetime"))?,
            )
            .ok_or_else(|| Fault::invalid("invalid session lifetime"))?;
        let expires = who.until.map_or(expires, |t| t.min(expires));
        let idle = idle
            .map(|d| {
                let of = chrono::TimeDelta::from_std(d)
                    .ok()
                    .filter(|d| !d.is_zero() && now.checked_add_signed(*d).is_some())
                    .ok_or_else(|| Fault::invalid("invalid idle timeout"))?;
                Ok::<_, Fault>(Idle {
                    of,
                    until: now + of,
                })
            })
            .transpose()?;
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|e| Fault::internal(e.to_string()))?;
        let key = hex::encode(secret);
        let mut sessions = self.0.lock().unwrap();
        sessions.retain(|_, v| v.live(now));
        sessions.insert(
            key.clone(),
            Session {
                principal: who.principal,
                identity: who.identity,
                id: who.id,
                tenant: who.tenant,
                held: who.held,
                expires,
                idle,
            },
        );
        Ok((key, expires))
    }
    pub fn revoke(&self, key: &str) {
        self.take(key);
    }
    /// The session `key` names, ended: what a sign-out reads before it ends
    /// what the session held. One that expired and is still kept is answered
    /// too, since its sign-in at an issuer may outlive it.
    pub fn take(&self, key: &str) -> Option<Session> {
        self.0.lock().unwrap().remove(key)
    }
    /// [Sessions::open], refused as a [Fault].
    pub fn read<'a>(
        &self,
        key: &str,
        expected: impl IntoIterator<Item = &'a str>,
    ) -> Result<Session> {
        self.open(key, expected).map_err(Fault::from)
    }
    /// The live session `key` names, which every identity in `expected`
    /// (the `payday-identity` a page sent) must be. Asking is using it: its
    /// idle time starts again.
    pub fn open<'a>(
        &self,
        key: &str,
        expected: impl IntoIterator<Item = &'a str>,
    ) -> std::result::Result<Session, Refusal> {
        self.find(key, expected, true)
    }
    /// [Sessions::open], and not a use of it: what asks whether a stream's
    /// session still stands. A stream left open is not somebody there.
    pub fn peek<'a>(
        &self,
        key: &str,
        expected: impl IntoIterator<Item = &'a str>,
    ) -> std::result::Result<Session, Refusal> {
        self.find(key, expected, false)
    }
    fn find<'a>(
        &self,
        key: &str,
        expected: impl IntoIterator<Item = &'a str>,
        used: bool,
    ) -> std::result::Result<Session, Refusal> {
        let now = Utc::now();
        let mut s = self.0.lock().unwrap();
        let Some(found) = s.get_mut(key).filter(|v| v.live(now)) else {
            s.remove(key);
            return Err(Refusal::Gone);
        };
        if used && let Some(idle) = &mut found.idle {
            idle.until = now + idle.of;
        }
        let found = found.clone();
        if expected.into_iter().any(|v| v != found.identity) {
            return Err(Refusal::OtherIdentity);
        }
        Ok(found)
    }
}
/// Why [Sessions::open] refused a key.
///
/// Told apart because only the first is a key the browser should stop
/// sending: payday answers it with the cookie cleared, and leaves the cookie
/// of a live session alone whatever else refuses the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No session this server holds: never issued, signed out, or expired.
    Gone,
    /// A live session, and not the one the page's store was made for.
    OtherIdentity,
}
impl From<Refusal> for Fault {
    fn from(r: Refusal) -> Self {
        Fault::unauthenticated(match r {
            Refusal::Gone => "session expired",
            Refusal::OtherIdentity => "session belongs to another identity",
        })
    }
}
