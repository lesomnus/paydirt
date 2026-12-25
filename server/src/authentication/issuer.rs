//! An OpenID Connect issuer as this server asks it: its discovery and its
//! keys, for the access tokens a call carries ([super::Verifier]) and for a
//! page's sign-in ([crate::sign_in::Page]).
use jsonwebtoken::{
    Algorithm, DecodingKey,
    jwk::{Jwk, JwkSet, KeyOperations, PublicKeyUse},
};
use reqwest::{Client, Url};
use serde::{Deserialize, de::DeserializeOwned};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// How long an issuer that did not answer is taken to be down, so that what
/// is asked meanwhile is answered at once.
pub(crate) const RETRY: Duration = Duration::from_secs(5);
/// How long keys are used before they are asked for again.
const FRESH: Duration = Duration::from_secs(300);

/// `url`, which a secret or a browser may be sent to: HTTPS, or HTTP on a
/// loopback address unless `https`.
pub(crate) fn secure(url: &str, https: bool) -> Result<Url, String> {
    let u = Url::parse(url).map_err(|e| format!("{url:?}: {e}"))?;
    if !u.username().is_empty() || u.password().is_some() || u.fragment().is_some() {
        // Not said which: a password would be in it.
        return Err("a URL with a user or a fragment".into());
    }
    let loopback = matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if u.scheme() != "https" && (https || u.scheme() != "http" || !loopback) {
        return Err(format!("{url:?}: HTTPS, or HTTP on a loopback address"));
    }
    Ok(u)
}
/// A client that waits five seconds and follows no redirect.
pub(crate) fn client() -> Result<Client, String> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())
}
/// An answer, up to `limit` bytes.
pub(crate) async fn read<T: DeserializeOwned>(
    mut r: reqwest::Response,
    limit: usize,
) -> Result<T, String> {
    let mut body = Vec::new();
    while let Some(chunk) = r.chunk().await.map_err(|_| "it stopped answering")? {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err("its answer is too long".into());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| "its answer does not read".into())
}

/// What an issuer publishes of itself.
#[derive(Deserialize)]
pub(crate) struct Discovery {
    pub issuer: String,
    pub jwks_uri: String,
    pub authorization_endpoint: Option<String>,
    pub token_endpoint: Option<String>,
    pub end_session_endpoint: Option<String>,
    #[serde(default)]
    pub authorization_response_iss_parameter_supported: bool,
}

pub(crate) struct Issuer {
    pub url: String,
    pub client: Client,
    keys: Mutex<Keys>,
}
#[derive(Default)]
struct Keys {
    set: Option<(JwkSet, Instant)>,
    failed: Option<Instant>,
}

impl Issuer {
    pub fn new(url: &str) -> Result<Self, String> {
        if secure(url, false)?.query().is_some() {
            return Err(format!("{url:?}: an issuer has no query"));
        }
        Ok(Self {
            url: url.into(),
            client: client()?,
            keys: Default::default(),
        })
    }
    /// An endpoint it publishes, which is HTTPS where it is.
    pub fn endpoint(&self, url: &str) -> Result<Url, String> {
        secure(url, self.url.starts_with("https://"))
    }
    async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T, String> {
        let r = self.client.get(url).send().await;
        let r = r.map_err(|_| "it does not answer")?;
        if !r.status().is_success() {
            return Err(format!("it answered {}", r.status().as_u16()));
        }
        read(r, 1 << 20).await
    }
    pub async fn discover(&self) -> Result<Discovery, String> {
        let base = self.url.trim_end_matches('/');
        let at = self.endpoint(&format!("{base}/.well-known/openid-configuration"))?;
        let d: Discovery = self.get(at).await?;
        if d.issuer != self.url {
            return Err("it is another issuer's".into());
        }
        Ok(d)
    }
    /// The key `kid` that signs with `alg`, at `jwks` or where discovery says.
    ///
    /// Keys are asked for again after five minutes, and for one that is not
    /// among them. Where that fails, a key that is already here still
    /// verifies: an issuer briefly down has not withdrawn it.
    pub async fn key(
        &self,
        kid: &str,
        alg: Algorithm,
        jwks: Option<&Url>,
    ) -> Result<Option<DecodingKey>, String> {
        let mut keys = self.keys.lock().await;
        let held = |k: &Keys| k.set.as_ref().and_then(|(set, _)| set.find(kid)).cloned();
        let mut found = held(&keys);
        let age = keys.set.as_ref().map(|(_, loaded)| loaded.elapsed());
        let stale = match (&found, age) {
            (_, None) => true,
            (None, Some(age)) => age > Duration::from_secs(1),
            (Some(_), Some(age)) => age > FRESH && keys.failed.is_none_or(|t| t.elapsed() >= RETRY),
        };
        if stale {
            match self.keys(jwks).await {
                Ok(set) => {
                    keys.set = Some((set, Instant::now()));
                    keys.failed = None;
                    found = held(&keys);
                }
                Err(why) if found.is_none() => return Err(why),
                Err(why) => {
                    keys.failed = Some(Instant::now());
                    paydirt::log::say(&format!("the issuer's keys were not refreshed: {why}"));
                }
            }
        }
        let signs = found.filter(|k| signs(k, alg));
        signs
            .map(|k| DecodingKey::from_jwk(&k).map_err(|_| "a key of its is not one".into()))
            .transpose()
    }
    async fn keys(&self, jwks: Option<&Url>) -> Result<JwkSet, String> {
        let at = match jwks {
            Some(at) => at.clone(),
            None => self.endpoint(&self.discover().await?.jwks_uri)?,
        };
        self.get(at).await
    }
}
/// Whether `k` is a key to verify `alg` with, by what it says of itself.
fn signs(k: &Jwk, alg: Algorithm) -> bool {
    let k = &k.common;
    k.public_key_use
        .as_ref()
        .is_none_or(|u| *u == PublicKeyUse::Signature)
        && k.key_operations
            .as_ref()
            .is_none_or(|ops| ops.contains(&KeyOperations::Verify))
        && k.key_algorithm
            .is_none_or(|a| Algorithm::try_from(a).ok() == Some(alg))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Five minutes on, with the issuer down: what is here still verifies,
    /// what is not cannot be said, and the issuer is asked again once it is
    /// up.
    #[tokio::test]
    async fn a_key_that_is_here_outlives_an_issuer_that_is_briefly_down() {
        let at = paydirt_test::oidc::Issuer::start().await;
        let issuer = Issuer::new(&at.url).unwrap();
        let find = async |kid: &str| issuer.key(kid, Algorithm::ES256, None).await;
        assert!(find("key-0").await.unwrap().is_some());
        assert!(
            issuer
                .key("key-0", Algorithm::RS256, None)
                .await
                .unwrap()
                .is_none()
        );
        let age = async |by: Duration| {
            let mut keys = issuer.keys.lock().await;
            let old = Instant::now().checked_sub(by).unwrap();
            keys.set.as_mut().unwrap().1 = old;
            keys.failed = keys.failed.map(|_| old);
        };
        at.down(true);
        at.rotate();
        age(FRESH + RETRY).await;
        assert!(find("key-0").await.unwrap().is_some());
        assert!(find("key-1").await.is_err());
        // Up again, and it has withdrawn the key.
        at.down(false);
        age(FRESH + RETRY).await;
        assert!(find("key-0").await.unwrap().is_none());
        assert!(find("key-1").await.unwrap().is_some());
    }
}
