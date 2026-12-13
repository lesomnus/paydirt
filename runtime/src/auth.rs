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
#[derive(Clone)]
pub struct Session {
    pub principal: String,
    pub identity: String,
    expires: DateTime<Utc>,
}
impl Default for Sessions {
    fn default() -> Self {
        Self(Default::default())
    }
}
impl Sessions {
    pub fn issue(&self, principal: String, identity: String, ttl: Duration) -> Result<String> {
        if identity.is_empty() || principal.is_empty() || ttl.is_zero() {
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
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|e| Fault::internal(e.to_string()))?;
        let key = hex::encode(secret);
        let mut sessions = self.0.lock().unwrap();
        sessions.retain(|_, v| v.expires > now);
        sessions.insert(
            key.clone(),
            Session {
                principal,
                identity,
                expires,
            },
        );
        Ok(key)
    }
    pub fn revoke(&self, key: &str) {
        self.0.lock().unwrap().remove(key);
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
    /// (the `payday-identity` a page sent) must be.
    pub fn open<'a>(
        &self,
        key: &str,
        expected: impl IntoIterator<Item = &'a str>,
    ) -> std::result::Result<Session, Refusal> {
        let mut s = self.0.lock().unwrap();
        let found = s.get(key).filter(|v| v.expires > Utc::now()).cloned();
        let Some(found) = found else {
            s.remove(key);
            return Err(Refusal::Gone);
        };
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
