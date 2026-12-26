//! The cluster's HTTP API: a handful of calls -- make an index, move aliases,
//! write in bulk, search -- which is why there is no client library under it.
//! Several nodes, and a request one of them does not answer goes to the next.
use super::{Config, Error};
use futures_util::future::BoxFuture;
use reqwest::{Method, Url, header};
use serde_json::Value;
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

/// A request the adapter sends, as [`Wrap`] sees it.
#[derive(Clone, Debug)]
pub struct Sent {
    pub method: String,
    /// The path, without the node's address.
    pub path: String,
    /// What follows `?`, or nothing.
    pub query: String,
    pub body: Vec<u8>,
}

/// What every request the adapter sends goes through, in a test: told of it
/// before it is sent -- and answering whether it is sent at all; one that is
/// not fails as a node that did not answer -- and once it was answered,
/// before the adapter reads the answer.
pub trait Wrap: Send + Sync {
    fn before<'a>(&'a self, sent: &'a Sent) -> BoxFuture<'a, bool> {
        let _ = sent;
        Box::pin(async { true })
    }
    fn after<'a>(&'a self, sent: &'a Sent) -> BoxFuture<'a, ()> {
        let _ = sent;
        Box::pin(async {})
    }
}

/// Why a request failed: the cluster's refusal, whose text is the cluster's
/// own and can hold what was asked -- which is why nothing here logs it -- or
/// anything else.
#[derive(Clone, Debug)]
pub(super) enum Fail {
    Refused {
        status: u16,
        /// What OpenSearch calls it, such as
        /// `resource_already_exists_exception`; empty when it did not say.
        kind: String,
        reason: String,
    },
    /// No node said anything, which [`super::OpenSearch::open`] asks again for.
    Unreached(String),
    Other(String),
}

impl Fail {
    pub(super) fn is_status(&self, s: u16) -> bool {
        matches!(self, Self::Refused { status, .. } if *status == s)
    }
    pub(super) fn is_type(&self, t: &str) -> bool {
        matches!(self, Self::Refused { kind, .. } if kind == t)
    }
    /// The same failure, said of what was being done.
    pub(super) fn context(self, what: impl fmt::Display) -> Self {
        Self::Other(format!("{what}: {self}"))
    }
}

impl fmt::Display for Fail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused {
                status,
                kind,
                reason,
            } if kind.is_empty() => {
                write!(f, "opensearch: {status}: {reason}")
            }
            Self::Refused {
                status,
                kind,
                reason,
            } => {
                write!(f, "opensearch: {status} {kind}: {reason}")
            }
            Self::Unreached(why) | Self::Other(why) => f.write_str(why),
        }
    }
}

impl From<Fail> for Error {
    fn from(f: Fail) -> Self {
        Error::Failed(f.to_string())
    }
}

/// The refusal in an answer's body, which OpenSearch writes either as an
/// object or, for a few calls, as a sentence.
fn refusal(status: u16, body: &[u8]) -> Fail {
    let (kind, reason) = match serde_json::from_slice::<Value>(body) {
        Ok(v) if !v["error"].is_null() => match &v["error"] {
            Value::Object(o) => (
                o.get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                o.get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            ),
            Value::String(s) => (String::new(), s.clone()),
            e => (String::new(), e.to_string()),
        },
        _ => (
            String::new(),
            String::from_utf8_lossy(body).trim().to_owned(),
        ),
    };
    Fail::Refused {
        status,
        kind,
        reason,
    }
}

pub(super) struct Client {
    nodes: Vec<String>,
    user: String,
    pass: String,
    http: reqwest::Client,
    pub(super) timeout: Duration,
    /// The node a request tries first: the one after the last that did not
    /// answer, so that a node which is down is not every request's first try.
    next: AtomicUsize,
    wrap: Option<Arc<dyn Wrap>>,
}

/// Whether `u` is this host itself: `localhost`, or an address of the
/// loopback network. A name is not looked up -- what it resolves to is the
/// resolver's to say, and can change.
fn loopback(u: &Url) -> bool {
    let host = u.host_str().unwrap_or_default();
    host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `e` and every error under it: what reqwest says of a request is that it
/// failed, and why -- a certificate no root knows, a connection refused -- is
/// further down.
fn chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut under = e.source();
    while let Some(e) = under {
        out = format!("{out}: {e}");
        under = e.source();
    }
    out
}

/// Whether nothing answered a request: not a connection refused by its
/// certificate, which reqwest says as it says one nothing took. An answer cut
/// off before its status is hyper's, in words alone.
fn unreached(e: &reqwest::Error) -> bool {
    e.is_timeout()
        || crate::reach::unreached(e)
        || chain(e).ends_with("connection closed before message completed")
}

/// `u` with its password, if any, said as `xxxxx`.
fn redacted(u: &Url) -> String {
    let mut u = u.clone();
    if u.password().is_some() {
        let _ = u.set_password(Some("xxxxx"));
    }
    u.to_string()
}

impl Client {
    pub(super) fn new(c: &Config) -> Result<Self, String> {
        if c.addrs.is_empty() {
            return Err(
                "addrs: names no node; say where the cluster is, such as [https://search-0:9200]"
                    .into(),
            );
        }
        let mut nodes = Vec::with_capacity(c.addrs.len());
        let mut urls = Vec::with_capacity(c.addrs.len());
        for v in &c.addrs {
            let u = Url::parse(v.trim())
                .ok()
                .filter(|u| {
                    matches!(u.scheme(), "http" | "https")
                        && u.host_str().is_some_and(|h| !h.is_empty())
                })
                .ok_or_else(|| {
                    format!("addrs: {v:?} is not a node's address such as https://search-0:9200")
                })?;
            if !u.username().is_empty() || u.password().is_some() {
                // An address is printed with the configuration and in errors;
                // a password in it would be printed too.
                return Err(format!(
                    "addrs: {:?} signs in in the address; say who in username and password",
                    redacted(&u)
                ));
            }
            nodes.push(u.as_str().trim_end_matches('/').to_owned());
            urls.push(u);
        }
        if !c.password.is_empty() && c.username.is_empty() {
            return Err(
                "password: is set and username is not; a password signs in as somebody".into(),
            );
        }
        if !c.password.is_empty() {
            // Basic authentication sends the password with every request, as
            // it is: over `http://` it crosses the network in the clear, but
            // to this host's loopback.
            if let Some(u) = urls.iter().find(|u| u.scheme() == "http" && !loopback(u)) {
                return Err(format!(
                    "addrs: {} is plain http, and the password would cross the network in the clear; use https:// (a node on this host's loopback may be http)",
                    u.as_str().trim_end_matches('/')
                ));
            }
        }
        // How long a node may take is the call's; what is bounded here is a
        // node that does not answer at all.
        let mut b = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(16);
        if !c.ca.is_empty() {
            let certs = reqwest::Certificate::from_pem_bundle(c.ca.as_bytes())
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or(
                    "ca: holds no PEM certificate; write the bundle, or name its file in ca_file",
                )?;
            b = b.tls_certs_only(certs);
        }
        let http = b.build().map_err(|e| format!("opensearch: {e}"))?;
        Ok(Self {
            nodes,
            user: c.username.clone(),
            pass: c.password.clone(),
            http,
            timeout: if c.timeout.is_zero() {
                super::DEFAULT_TIMEOUT
            } else {
                c.timeout
            },
            next: AtomicUsize::new(0),
            wrap: c.wrap.clone(),
        })
    }

    /// Sends one request -- a JSON body, or the NDJSON a bulk write is, by
    /// `ctype` -- and answers the answer's body.
    ///
    /// A node that does not answer is passed over for the next one, and every
    /// node is tried once. A node that answers with a refusal is not: the
    /// next one would refuse the same. A 503 is a refusal too -- a shard not
    /// yet allocated, a cluster with no manager -- which the next node would
    /// say as well.
    pub(super) async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<(Vec<u8>, &'static str)>,
    ) -> Result<Vec<u8>, Fail> {
        let (bare, query) = path.split_once('?').unwrap_or((path, ""));
        let sent = Sent {
            method: method.to_string(),
            path: bare.into(),
            query: query.into(),
            body: body.as_ref().map(|b| b.0.clone()).unwrap_or_default(),
        };
        let first = self.next.load(Ordering::Relaxed);
        let mut last = String::new();
        // One node that was heard from, if only to be refused, is an answer.
        let mut nothing = true;
        for i in 0..self.nodes.len() {
            let n = (first + i) % self.nodes.len();
            let node = &self.nodes[n];
            let mut req = self
                .http
                .request(method.clone(), format!("{node}{path}"))
                .header(header::ACCEPT, "application/json");
            if let Some((b, ctype)) = &body {
                req = req.header(header::CONTENT_TYPE, *ctype).body(b.clone());
            }
            if !self.user.is_empty() {
                req = req.basic_auth(&self.user, Some(&self.pass));
            }
            let sends = match &self.wrap {
                Some(w) => w.before(&sent).await,
                None => true,
            };
            let res = if sends {
                req.send().await.map_err(|e| (chain(&e), unreached(&e)))
            } else {
                Err(("the request was not sent".into(), true))
            };
            let res = match res {
                Ok(res) => res,
                Err((why, unreached)) => {
                    nothing &= unreached;
                    last = format!("opensearch {node} did not answer: {why}");
                    self.next
                        .store((n + 1) % self.nodes.len(), Ordering::Relaxed);
                    continue;
                }
            };
            let status = res.status().as_u16();
            let b = res
                .bytes()
                .await
                .map_err(|e| Fail::Other(format!("opensearch {node}: {e}")))?;
            if let Some(w) = &self.wrap {
                w.after(&sent).await;
            }
            if status >= 300 {
                return Err(refusal(status, &b));
            }
            return Ok(b.to_vec());
        }
        Err(if nothing {
            Fail::Unreached(last)
        } else {
            Fail::Other(last)
        })
    }

    /// A request with a JSON body, or none, answered with JSON: `null` for
    /// an answer with no body.
    pub(super) async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, Fail> {
        let body = body.map(|v| {
            (
                serde_json::to_vec(v).expect("a JSON value is JSON"),
                "application/json",
            )
        });
        let what = format!("{method} {}", path.split('?').next().unwrap_or(path));
        let b = self.send(method, path, body).await?;
        if b.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&b)
            .map_err(|e| Fail::Other(format!("opensearch: {what} answered what is not JSON: {e}")))
    }
}

/// The `timeout` of a bulk request: how long the cluster may wait, for a
/// shard to be there, before it gives up a write -- what is left of the call,
/// so that a write the client stopped waiting for is not applied a minute
/// later. It bounds that wait and not the rest: a bulk the cluster has begun
/// to apply is applied, whether or not anybody still waits for its answer.
pub(super) fn bulk_timeout(until: Instant) -> String {
    let left = until
        .saturating_duration_since(Instant::now())
        .as_millis()
        .max(1);
    format!("{left}ms")
}
