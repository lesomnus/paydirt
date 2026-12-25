//! PostgreSQL adapter for the Go payday_watch channel and wire envelope.
use super::{Broker, Event, Interest, Result, Subscription, backlog, wire};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::{BoxFuture, poll_fn};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_postgres::{AsyncMessage, NoTls};
use uuid::Uuid;
const CHUNK: usize = 4500;
#[derive(Serialize, Deserialize)]
struct Fragment {
    f: String,
    i: usize,
    n: usize,
    d: String,
}
pub struct Postgres {
    url: String,
}
impl Postgres {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into() }
    }
}
/// The event a notification completes, if it does.
fn read(parts: &mut wire::Receiver, payload: &str) -> Result<Option<Event>> {
    let packet: serde_json::Value = serde_json::from_str(payload).map_err(|e| e.to_string())?;
    if packet.get("f").is_none() {
        return wire::decode(payload.as_bytes()).map(Some);
    }
    let f: Fragment = serde_json::from_value(packet).map_err(|e| e.to_string())?;
    let bytes = STANDARD.decode(&f.d).map_err(|e| e.to_string())?;
    if bytes.len() > CHUNK {
        return Err("oversized PostgreSQL watch fragment".into());
    }
    let id = Uuid::parse_str(&f.f).map_err(|e| e.to_string())?;
    parts.accept(id, f.i, f.n, &bytes)
}
impl Broker for Postgres {
    fn subscribe(&self, interest: Interest) -> BoxFuture<'_, Result<Subscription>> {
        Box::pin(async move {
            let (client, mut connection) = tokio_postgres::connect(&self.url, NoTls)
                .await
                .map_err(|e| e.to_string())?;
            let (feed, waiting) = backlog();
            // Read whether or not the subscriber takes: what waits is counted
            // in changes, which a notification does not say.
            tokio::spawn(async move {
                let mut parts = wire::Receiver::default();
                let cause = loop {
                    let message = tokio::select! {
                        m=poll_fn(|ctx| connection.poll_message(ctx))=>match m {
                            Some(Ok(m))=>m,
                            Some(Err(e))=>break e.to_string(),
                            None=>break "PostgreSQL watch connection interrupted".to_owned(),
                        },
                        _=wire::expiration(parts.deadline())=>break "incomplete PostgreSQL watch publication".to_owned(),
                    };
                    let AsyncMessage::Notification(n) = message else {
                        continue;
                    };
                    match read(&mut parts, n.payload()) {
                        Ok(Some(event)) if interest.accepts(&event) => {
                            if !feed.put(Arc::new(event)) {
                                return;
                            }
                        }
                        Ok(_) => {}
                        Err(e) => break e,
                    }
                };
                feed.lost("postgres", &cause);
            });
            client
                .batch_execute("LISTEN payday_watch")
                .await
                .map_err(|e| e.to_string())?;
            // The connection ends with its client.
            Ok(waiting.holding(client))
        })
    }
    fn publish(&self, event: Event) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if event.changes.is_empty() {
                return Ok(());
            }
            let data = wire::encode(&event)?;
            let (mut client, connection) = tokio_postgres::connect(&self.url, NoTls)
                .await
                .map_err(|e| e.to_string())?;
            tokio::spawn(connection);
            let tx = client.transaction().await.map_err(|e| e.to_string())?;
            let id = Uuid::now_v7().to_string();
            let packets = if data.len() < 7900 {
                vec![String::from_utf8(data).map_err(|e| e.to_string())?]
            } else {
                data.chunks(CHUNK)
                    .enumerate()
                    .map(|(i, part)| {
                        serde_json::to_string(&Fragment {
                            f: id.clone(),
                            i,
                            n: data.len().div_ceil(CHUNK),
                            d: STANDARD.encode(part),
                        })
                        .map_err(|e| e.to_string())
                    })
                    .collect::<Result<Vec<_>>>()?
            };
            for packet in packets {
                tx.execute("SELECT pg_notify('payday_watch',$1)", &[&packet])
                    .await
                    .map_err(|e| e.to_string())?;
            }
            tx.commit().await.map_err(|e| e.to_string())
        })
    }
}
