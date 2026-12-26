//! Core NATS adapter. Each native interest is installed before a Watch becomes ready.
use super::{
    Broker, Change, Event, Interest, Result, Subscription, backlog, route_key, service_of, wire,
};
use crate::reach::{Failed, reach, unreached};
use async_nats::ConnectErrorKind;
use futures_util::{StreamExt, future::BoxFuture, stream::SelectAll};
use rustls::{ClientConfig, RootCertStore};
use std::sync::Arc;
use uuid::Uuid;
pub struct Nats {
    client: async_nats::Client,
    prefix: String,
    generation: tokio::sync::watch::Receiver<u64>,
}
fn token(value: &str) -> String {
    route_key(&["payday.watch.nats", value])
}
fn tokens(values: &[String]) -> Vec<String> {
    if values.is_empty() {
        return vec!["*".into()];
    }
    let mut result = vec!["u".into()];
    result.extend(values.iter().map(|v| token(v)));
    result.sort();
    result.dedup();
    result
}
impl Nats {
    /// Connects as the server starts, and while nothing answers tries again for
    /// a moment ([`crate::reach`]).
    pub async fn connect(url: &str, namespace: &str) -> Result<Self> {
        const WHAT: &str = "watch.broker: nats";
        if namespace.is_empty() || url.is_empty() {
            return Err("NATS needs a URL and deployment namespace".into());
        }
        let tls = tls().map_err(|e| format!("{WHAT}: {e}"))?;
        let (client, generation) = reach(WHAT, || Self::dial(url, tls.clone()))
            .await
            .map_err(|e| format!("{WHAT}: {}", e.said))?;
        if client.server_info().max_payload < 1048 {
            return Err("NATS max_payload below 1048 bytes".into());
        }
        Ok(Self {
            client,
            prefix: format!("payday.w1.{}", token(namespace)),
            generation,
        })
    }
    async fn dial(
        url: &str,
        tls: ClientConfig,
    ) -> std::result::Result<(async_nats::Client, tokio::sync::watch::Receiver<u64>), Failed> {
        let (changed, generation) = tokio::sync::watch::channel(0u64);
        let client = async_nats::ConnectOptions::new()
            .event_callback(move |event| {
                let changed = changed.clone();
                async move {
                    if !matches!(
                        event,
                        async_nats::Event::Connected | async_nats::Event::LameDuckMode
                    ) {
                        changed.send_modify(|n| *n = n.wrapping_add(1));
                    }
                }
            })
            .tls_client_config(tls)
            .connect(url);
        // The client bounds the connection it makes, and not its wait for what
        // the server says first.
        let client = tokio::time::timeout(std::time::Duration::from_secs(5), client)
            .await
            .map_err(|_| Failed {
                said: "the server said nothing for 5s".into(),
                unreached: true,
            })?
            .map_err(|e| Failed {
                said: e.to_string(),
                unreached: silent(&e),
            })?;
        Ok((client, generation))
    }
    // async-nats flush completes when bytes reach the socket. A Watch has to
    // wait until the server actually installs its SUBs, including after a reconnect.
    async fn registered(&self) -> Result<()> {
        let subject = format!("{}.sync.{}", self.prefix, Uuid::now_v7());
        let mut probe = self
            .client
            .subscribe(subject.clone())
            .await
            .map_err(|e| e.to_string())?;
        self.client
            .publish(subject, bytes::Bytes::new())
            .await
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(std::time::Duration::from_secs(5), probe.next())
            .await
            .map_err(|_| "NATS subscription confirmation timed out".to_string())?
            .ok_or_else(|| "NATS connection lost during registration".to_string())?;
        Ok(())
    }
    fn patterns(&self, i: &Interest) -> Result<Vec<String>> {
        let services = if i.service.is_empty() {
            vec!["*".into()]
        } else {
            vec![token(&i.service), "u".into()]
        };
        let keys = tokens(&i.keys);
        let routes = tokens(&i.routes);
        if keys.len() > 8192 / services.len() / routes.len() {
            return Err("NATS interest exceeds 8192 bindings".into());
        }
        let mut subjects = Vec::new();
        for s in &services {
            for k in &keys {
                for r in &routes {
                    subjects.push(format!("{}.{s}.{k}.{r}", self.prefix));
                }
            }
        }
        Ok(subjects)
    }
    fn subjects(&self, c: &Change) -> Vec<String> {
        let service = if c.by.is_empty() {
            "u".into()
        } else {
            token(service_of(&c.by))
        };
        let key = if c.key.is_empty() || c.key == "00000000-0000-0000-0000-000000000000" {
            "u".into()
        } else {
            token(&c.key)
        };
        let mut routes = match &c.routes {
            None => vec!["u".into()],
            Some(r) if r.is_empty() => vec!["n".into()],
            Some(r) => r.iter().map(|s| token(s)).collect(),
        };
        routes.sort();
        routes.dedup();
        routes
            .into_iter()
            .map(|r| format!("{}.{service}.{key}.{r}", self.prefix))
            .collect()
    }
}
/// How the client speaks TLS, when the URL or the server asks for it: with the
/// system's roots, as it would by itself. The provider is named, since a server
/// has aws-lc-rs beside ring and rustls, asked for the process's, would panic.
fn tls() -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    // Without any, a server that speaks TLS is refused, and another is not.
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth())
}
/// Whether nothing answered an attempt to connect. The client says a server
/// that closed the connection without a word in words alone.
fn silent(err: &async_nats::ConnectError) -> bool {
    let closed = |e: &(dyn std::error::Error + 'static)| {
        ["expected INFO, got nothing", "broken pipe"].contains(&e.to_string().as_str())
    };
    err.kind() == ConnectErrorKind::TimedOut
        || unreached(err)
        || std::error::Error::source(err).is_some_and(closed)
}
/// The event a message completes, if it does.
fn read(parts: &mut wire::Receiver, data: &[u8]) -> Result<Option<Event>> {
    if data.len() <= 24 {
        return Err("short NATS fragment".into());
    }
    let id = Uuid::from_bytes(data[0..16].try_into().unwrap());
    let index = u32::from_be_bytes(data[16..20].try_into().unwrap()) as usize;
    let count = u32::from_be_bytes(data[20..24].try_into().unwrap()) as usize;
    parts.accept(id, index, count, &data[24..])
}
/// What reads for one subscriber, and unsubscribes as it leaves.
struct Pump(tokio::task::JoinHandle<()>);
impl Drop for Pump {
    fn drop(&mut self) {
        self.0.abort();
    }
}
impl Broker for Nats {
    fn subscribe(&self, interest: Interest) -> BoxFuture<'_, Result<Subscription>> {
        Box::pin(async move {
            let mut generation = self.generation.clone();
            generation.borrow_and_update();
            let mut streams = SelectAll::new();
            for s in self.patterns(&interest)? {
                streams.push(self.client.subscribe(s).await.map_err(|e| e.to_string())?)
            }
            self.registered().await?;
            if generation.has_changed().unwrap_or(true) {
                return Err("NATS registration interrupted".into());
            }
            let (feed, waiting) = backlog();
            // Read whether or not the subscriber takes, so that what waits is
            // counted here and not in the client, where a message that finds
            // no room is a gap for every stream of this connection.
            let pump = tokio::spawn(async move {
                let mut parts = wire::Receiver::default();
                let cause = loop {
                    let msg = tokio::select! {
                        biased;
                        _=generation.changed()=>break "NATS connection interrupted".to_owned(),
                        _=wire::expiration(parts.deadline())=>break "incomplete NATS publication".to_owned(),
                        msg=streams.next()=>msg,
                    };
                    let Some(msg) = msg else {
                        break "NATS subscription ended".to_owned();
                    };
                    match read(&mut parts, &msg.payload) {
                        Ok(Some(event)) if interest.accepts(&event) => {
                            if !feed.put(Arc::new(event)) {
                                return;
                            }
                        }
                        Ok(_) => {}
                        Err(e) => break e,
                    }
                };
                feed.lost("nats", &cause);
            });
            Ok(waiting.holding(Pump(pump)))
        })
    }
    fn publish(&self, event: Event) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut generation = self.generation.clone();
            generation.borrow_and_update();
            let chunk = (self.client.server_info().max_payload - 24).min(64 << 10);
            let mut budget = 0;
            for c in event.changes.iter() {
                let single = Event {
                    actor: event.actor.clone(),
                    tenant: event.tenant.clone(),
                    method: event.method.clone(),
                    changes: vec![c.clone()],
                };
                let data = wire::encode(&single)?;
                let count = data.len().div_ceil(chunk) as u32;
                let subjects = self.subjects(c);
                budget += (data.len() + count as usize * 24) * subjects.len();
                if budget > wire::MAX {
                    return Err("NATS publication exceeds queue budget".into());
                }
                let id = Uuid::now_v7();
                for (i, part) in data.chunks(chunk).enumerate() {
                    let mut packet = Vec::with_capacity(24 + part.len());
                    packet.extend(id.as_bytes());
                    packet.extend((i as u32).to_be_bytes());
                    packet.extend(count.to_be_bytes());
                    packet.extend(part);
                    let payload = bytes::Bytes::from(packet);
                    for subject in &subjects {
                        self.client
                            .publish(subject.clone(), payload.clone())
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                }
            }
            self.client.flush().await.map_err(|e| e.to_string())?;
            if generation.has_changed().unwrap_or(true) {
                return Err("NATS publication interrupted".into());
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::refusing::{Address, Does::*};

    #[tokio::test]
    async fn an_answer_is_told_from_nothing_there() {
        const INFO: &str = "INFO {\"server_id\":\"test\",\"max_payload\":1048576}\r\n";
        for (what, scheme, does, nothing) in [
            ("refused", "nats", None, true),
            ("refused, over TLS", "tls", None, true),
            ("closed", "nats", Some(Close), true),
            ("hung", "nats", Some(Hang), true),
            ("closed after its INFO", "nats", Some(Says(INFO, "")), true),
            (
                "who",
                "nats",
                Some(Says(INFO, "-ERR 'Authorization Violation'\r\n")),
                false,
            ),
            ("no NATS", "nats", Some(Says("HTTP/1.1 400\r\n", "")), false),
            ("no TLS", "tls", Some(Says(INFO, "this is not TLS")), false),
        ] {
            let at = does.map_or_else(Address::refusing, Address::that);
            let url = format!("{scheme}://127.0.0.1:{}", at.port);
            let failed = match Nats::dial(&url, tls().unwrap()).await {
                Ok(_) => panic!("{what}: connected"),
                Err(e) => e,
            };
            println!("{what}: {}", failed.said);
            assert_eq!(failed.unreached, nothing, "{what}: {}", failed.said);
        }
    }
}
