//! PostgreSQL adapter for the Go payday_watch channel and wire envelope.
use super::{Broker, Event, Interest, Result, Subscription, backlog, wire};
use crate::{
    postgres::{Server, describe},
    reach::reach,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::{BoxFuture, poll_fn};
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_postgres::{AsyncMessage, Client};
use uuid::Uuid;
const CHUNK: usize = 4500;
#[derive(Serialize, Deserialize)]
struct Fragment {
    f: String,
    i: usize,
    n: usize,
    d: String,
}
/// How long a kept connection has to take a publication before it is given up
/// for a new one: one whose other end is gone may never say so.
const KEPT: Duration = Duration::from_secs(5);
/// The broker on the database `url` names, over the TLS it asks for as libpq
/// reads it; README.md says what is honoured and what is refused.
pub struct Postgres {
    server: Result<Server>,
    /// The connection the last publication was sent on, or [`Self::open`] made.
    idle: Mutex<Option<Client>>,
}
impl Postgres {
    /// Connects to nothing yet: a URL that cannot be honoured, or a server that
    /// cannot be reached, is refused at every call.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            server: Server::new(&url.into()),
            idle: Mutex::default(),
        }
    }
    /// Connects once, so that a server whose broker cannot be reached, or whose
    /// certificate is refused, says so as it starts and does not start (payday's
    /// `watchpg.New`). While nothing answers it is tried again for a moment
    /// ([`crate::reach`]). The connection is kept for the first publication.
    pub async fn open(url: &str) -> Result<Self> {
        const WHAT: &str = "watch.broker: postgres";
        let connect = async {
            let server = Server::new(url)?;
            let (client, connection) = reach(WHAT, || server.connect()).await?;
            tokio::spawn(connection);
            Ok((server, client))
        };
        let (server, client) = connect.await.map_err(|e: String| format!("{WHAT}: {e}"))?;
        Ok(Self {
            server: Ok(server),
            idle: Mutex::new(Some(client)),
        })
    }
    fn server(&self) -> Result<&Server> {
        self.server.as_ref().map_err(Clone::clone)
    }
}
/// Notifies of `packets` together.
async fn send(client: &mut Client, packets: &[String]) -> Result<()> {
    let tx = client.transaction().await.map_err(|e| describe(&e))?;
    for packet in packets {
        tx.execute("SELECT pg_notify('payday_watch',$1)", &[packet])
            .await
            .map_err(|e| describe(&e))?;
    }
    tx.commit().await.map_err(|e| describe(&e))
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
            let (client, mut connection) = self.server()?.connect().await?;
            let (feed, waiting) = backlog();
            // Read whether or not the subscriber takes: what waits is counted
            // in changes, which a notification does not say.
            tokio::spawn(async move {
                let mut parts = wire::Receiver::default();
                let cause = loop {
                    let message = tokio::select! {
                        m=poll_fn(|ctx| connection.poll_message(ctx))=>match m {
                            Some(Ok(m))=>m,
                            Some(Err(e))=>break describe(&e),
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
                .map_err(|e| describe(&e))?;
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
            // Taken while it is used: publications at once have one each, and
            // one that is given up part way leaves none behind.
            let kept = self.idle.lock().unwrap().take();
            if let Some(mut client) = kept.filter(|c| !c.is_closed())
                && let Ok(Ok(())) = tokio::time::timeout(KEPT, send(&mut client, &packets)).await
            {
                *self.idle.lock().unwrap() = Some(client);
                return Ok(());
            }
            // The server may have ended the kept one since. If it had already
            // taken the publication, a subscriber hears it twice and reads the
            // same rows again.
            let (mut client, connection) = self.server()?.connect().await?;
            tokio::spawn(connection);
            send(&mut client, &packets).await?;
            *self.idle.lock().unwrap() = Some(client);
            Ok(())
        })
    }
}
