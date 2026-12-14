//! Host-side publishing of committed writes. Acknowledgement is a separate
//! transaction so a crash between publish and deletion leaves the row retryable.
use crate::{
    Fault, Result, Scope, Store,
    driver::{Bind, Query},
    value,
};
use paydirt::watch::{Broker, Change, Event};
use paydirt_model::quote;
/// How many rows one pass of the drain takes, as payday's generated
/// `DrainSize`: bounded, because a queue that has been building since a broker
/// went down is exactly when a pass must not try to hold all of it, and small
/// enough that a pass which fails republishes little.
pub const DRAIN_SIZE: u32 = 256;
#[derive(Debug)]
pub struct QueuedEvent {
    pub id: Vec<u8>,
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
                    Ok(QueuedEvent {
                        id,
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
    /// Publishes one batch of at most `limit` rows, oldest first, and answers
    /// with how many it held. Every row of the batch is published before any
    /// is deleted, and then the batch is deleted at once (payday's generated
    /// drain): a pass that fails part way deletes nothing, and publishes
    /// those rows again on the next one -- at least once, since what travels
    /// is state and not a delta.
    pub async fn drain_once(&mut self, broker: &dyn Broker, limit: u32) -> Result<usize> {
        let batch = self.queued_events(limit)?;
        let mut ids = Vec::with_capacity(batch.len());
        for record in batch {
            broker
                .publish(record.event)
                .await
                .map_err(Fault::internal)?;
            ids.push(record.id);
        }
        self.acknowledge_events(&ids)?;
        Ok(ids.len())
    }
    /// One pass of the drain: a batch of `limit`, and another for as long as
    /// the last was full -- a queue that built up while the broker was away
    /// drains in one pass, not one batch per tick. Answers with how many rows
    /// it published.
    pub async fn drain(&mut self, broker: &dyn Broker, limit: u32) -> Result<usize> {
        let mut total = 0;
        loop {
            let n = self.drain_once(broker, limit).await?;
            total += n;
            if n == 0 || n < limit as usize {
                return Ok(total);
            }
        }
    }
}
