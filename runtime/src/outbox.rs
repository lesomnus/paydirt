//! Host-side publishing of committed writes. Acknowledgement is a separate
//! transaction so a crash between publish and deletion leaves the row retryable.
use crate::{
    Fault, Result, Scope, Store,
    driver::{Bind, Query},
    value,
};
#[cfg(not(target_arch = "wasm32"))]
use paydirt::watch::{BACKLOG_BYTES, Broker, Weight};
use paydirt::watch::{Change, Event};
use paydirt_model::quote;
#[cfg(not(target_arch = "wasm32"))]
use std::{future::Future, time::Duration};
/// How many rows one pass of the drain takes, as payday's generated
/// `DrainSize`: bounded, because a queue that has been building since a broker
/// went down is exactly when a pass must not try to hold all of it, and small
/// enough that a pass which fails republishes little.
pub const DRAIN_SIZE: u32 = 256;
/// How many queued changes a second the drain publishes, as payday's
/// `watch.DrainRate`.
///
/// What it publishes reaches the subscribers at once, and a queue that has been
/// building since a broker went down holds any number of changes: published as
/// fast as they are read, they would cut every subscriber there is, one that
/// keeps up included. No broker tells how far behind the subscribers of
/// another replica are, so it is a rate. It is also the most a deployment can
/// go on writing without its queue growing, which [`warn_late`] says.
pub const DRAIN_RATE: u32 = 2000;
/// The same of what the changes hold: a `BACKLOG_BYTES` takes two seconds, as
/// a `BACKLOG` does.
#[cfg(not(target_arch = "wasm32"))]
const DRAIN_BYTES: u32 = (BACKLOG_BYTES / 2) as u32;
/// How long a queued change may wait, past the interval the queue is drained
/// at, before [`warn_late`] says so, as payday's `watch.Late`: a failover, a
/// broker's restart and the queue those leave are over with nothing said.
#[cfg(not(target_arch = "wasm32"))]
pub const LATE: Duration = Duration::from_secs(5 * 60);

/// Holds one drain to [`DRAIN_RATE`], from one batch and one pass to the next.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Default)]
pub struct Pace(Option<tokio::time::Instant>);
#[cfg(not(target_arch = "wasm32"))]
impl Pace {
    /// Takes what was published just now, and returns once the next may be. It
    /// waits for a few at a time, and not after each.
    async fn published(&mut self, w: Weight) {
        let seconds = |n: usize, rate: u32| Duration::from_secs(n as u64) / rate;
        let cost = seconds(w.changes, DRAIN_RATE).max(seconds(w.bytes, DRAIN_BYTES));
        let now = tokio::time::Instant::now();
        let next = self.0.map_or(now, |at| at.max(now)) + cost;
        self.0 = Some(next);
        if next - now >= Duration::from_millis(10) {
            tokio::time::sleep_until(next).await;
        }
    }
}
#[derive(Debug)]
pub struct QueuedEvent {
    pub id: Vec<u8>,
    pub created: chrono::DateTime<chrono::Utc>,
    pub event: Event,
}
impl Store {
    pub fn queued_events(&mut self, limit: u32) -> Result<Vec<QueuedEvent>> {
        self.transaction(&Scope::Internal, |tx| {
            let e = tx.owned_entity("OWN_OUTBOX")?;
            let key = e.key().map_err(Fault::internal)?;
            let query = Query::new(format!(
                "SELECT {} AS value FROM {} r ORDER BY r.{} LIMIT {}",
                tx.project_sql(e)?,
                quote(&e.table()),
                quote(&key.column()),
                limit
            ));
            let rows = tx.db.rows(query)?;
            rows.iter()
                .map(|raw| {
                    let e = tx.owned_entity("OWN_OUTBOX")?;
                    let row = tx.decode_row(e, raw)?;
                    let id = value::bytes(&row["id"])?;
                    let uuid = |field: &str| {
                        value::bytes(&row[field])
                            .ok()
                            .and_then(|v| paydirt::format_id(&v))
                            .unwrap_or_default()
                    };
                    let routing = row
                        .get("routes")
                        .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                        .map(value::bytes)
                        .transpose()?;
                    let routes = routing
                        .map(|v| {
                            serde_json::from_slice(&v).map_err(|e| Fault::internal(e.to_string()))
                        })
                        .transpose()?
                        .flatten();
                    let method = row["method"].as_str().unwrap_or_default().to_owned();
                    let change = Change {
                        key: uuid("objectId"),
                        by: row["by"].as_str().unwrap_or_default().into(),
                        method: method.clone(),
                        routes,
                        signal: row["signal"].as_str().unwrap_or_default().into(),
                        resource: row["event"].as_str().unwrap_or_default().into(),
                    };
                    let created = row["dateCreated"].as_str().unwrap_or_default();
                    let created = chrono::DateTime::parse_from_rfc3339(created)
                        .map_err(|e| Fault::internal(e.to_string()))?
                        .to_utc();
                    Ok(QueuedEvent {
                        id,
                        created,
                        event: Event {
                            actor: uuid("actorId"),
                            tenant: uuid("tenantId"),
                            method,
                            changes: vec![change],
                        },
                    })
                })
                .collect()
        })
    }
    /// Deletes the rows `ids`, in one statement.
    pub fn acknowledge_events(&mut self, ids: &[Vec<u8>]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.transaction(&Scope::Internal, |tx| {
            let e = tx.owned_entity("OWN_OUTBOX")?;
            let table = quote(&e.table());
            let key = quote(&e.key().map_err(Fault::internal)?.column());
            let mut q = Query::default();
            let params: Vec<_> = ids
                .iter()
                .map(|id| q.param(Bind::Bytes(id.clone()), tx.db.dialect()))
                .collect();
            q.sql = format!("DELETE FROM {table} WHERE {key} IN ({})", params.join(","));
            tx.db.exec(q)?;
            Ok(())
        })
    }
}
#[cfg(not(target_arch = "wasm32"))]
impl Store {
    /// Publishes one batch of at most `limit` rows, oldest first and no faster
    /// than `pace`, and answers with how many it held. Every row of the batch
    /// is published before any is deleted, and then the batch is deleted at
    /// once (payday's generated drain): a pass that fails part way deletes
    /// nothing, and publishes those rows again on the next one -- at least
    /// once, since what travels is state and not a delta.
    pub async fn drain_once(
        &mut self,
        broker: &dyn Broker,
        limit: u32,
        pace: &mut Pace,
    ) -> Result<usize> {
        let batch = self.queued_events(limit)?;
        let mut ids = Vec::with_capacity(batch.len());
        for record in batch {
            let weight = Weight::of(&record.event);
            broker
                .publish(record.event)
                .await
                .map_err(Fault::internal)?;
            pace.published(weight).await;
            ids.push(record.id);
        }
        self.acknowledge_events(&ids)?;
        Ok(ids.len())
    }
    /// One pass of the drain: a batch of `limit`, and another for as long as
    /// the last was full -- a queue that built up while the broker was away
    /// drains in one pass, not one batch per tick. Answers with how many rows
    /// it published.
    pub async fn drain(
        &mut self,
        broker: &dyn Broker,
        limit: u32,
        pace: &mut Pace,
    ) -> Result<usize> {
        let mut total = 0;
        loop {
            let n = self.drain_once(broker, limit, pace).await?;
            total += n;
            if n == 0 || n < limit as usize {
                return Ok(total);
            }
        }
    }
}
/// The drain: a pass every `every` until `stop`, which it answers after the
/// batch in hand. A pass that fails is said on the log and tried again at the
/// next, since a broker that is down is no reason to stop serving.
#[cfg(not(target_arch = "wasm32"))]
pub async fn spin(
    store: &mut Store,
    broker: &dyn Broker,
    every: Duration,
    stop: impl Future<Output = ()>,
) {
    tokio::pin!(stop);
    let mut pace = Pace::default();
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {_=&mut stop=>return,_=tick.tick()=>{}}
        loop {
            match store.drain_once(broker, DRAIN_SIZE, &mut pace).await {
                Ok(n) if n == DRAIN_SIZE as usize => {}
                Ok(_) => break,
                Err(e) => {
                    paydirt::log::say(&format!("outbox drain failed: {e}"));
                    break;
                }
            }
            tokio::select! {biased;_=&mut stop=>return,_=std::future::ready(())=>{}}
        }
    }
}
/// Warns, once every `late` ([`LATE`]) until `stop`, for as long as the oldest
/// queued change has waited longer than `every` and `late` (payday's
/// `watch.WarnLate`).
///
/// Every process of a deployment that has the drain runs it, and not only the
/// one that holds its lease: that none drains is seen in the queue alone.
#[cfg(not(target_arch = "wasm32"))]
pub async fn warn_late(
    store: &mut Store,
    every: Duration,
    late: Duration,
    stop: impl Future<Output = ()>,
) {
    tokio::pin!(stop);
    loop {
        tokio::select! {_=&mut stop=>return,_=tokio::time::sleep(late)=>{}}
        let oldest = match store
            .queued_events(1)
            .map(|vs| vs.first().map(|v| v.created))
        {
            Ok(Some(at)) => at,
            Ok(None) => continue,
            Err(e) => {
                paydirt::log::say(&format!(
                    "level=WARN msg=\"outbox: cannot tell how long its changes have waited\" cause={:?}",
                    e.to_string()
                ));
                continue;
            }
        };
        let waited = ((store.inputs.clock)() - oldest)
            .to_std()
            .unwrap_or_default();
        if waited > every + late {
            paydirt::log::say(&format!(
                "level=WARN msg=\"outbox: queued changes are not being published: no process drains the queue, the broker does not take them, or more is written than is drained\" oldest={} waited={}s",
                oldest.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                waited.as_secs()
            ));
        }
    }
}
