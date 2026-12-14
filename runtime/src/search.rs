//! The search queue (docs/guide/search.md §12): a line in the write's own
//! transaction for every write of a row of an entity that declares a search,
//! when the deployment has an engine; and the queue and the rows as the loop
//! of §13 reads them, with no wall.
use crate::{
    Fault, Result, Scope, Store, Transaction,
    driver::{Bind, Query},
    value,
};
use chrono::{DateTime, SecondsFormat};
use heck::ToSnakeCase;
use paydirt::search::{self, Id, Names, PutOffFor, QueueCount, Row, Stale, StaleKind};
use paydirt_model::{Entity, quote};
use serde_json::Value;
use std::sync::Mutex;

type Said<T> = std::result::Result<T, String>;

/// The most lines one statement writes, puts off or takes out.
const LINES: usize = 1000;

/// The type a search knows an entity's rows by: its message's name in snake
/// case, as `paydirt gen` writes it in `search.json`.
fn search_type(entity: &str) -> String {
    entity.rsplit('.').next().unwrap_or(entity).to_snake_case()
}

fn micros(text: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.timestamp_micros())
        .map_err(|_| Fault::internal(format!("corrupt stored time {text:?}")))
}

fn stamp(us: i64) -> Result<String> {
    DateTime::from_timestamp_micros(us)
        .map(|t| t.to_rfc3339_opts(SecondsFormat::Nanos, true))
        .ok_or_else(|| Fault::invalid(format!("no time is {us} microseconds")))
}

fn id_of(v: &Value) -> Result<Id> {
    let bytes = value::bytes(v)?;
    if bytes.is_empty() {
        return Ok([0; 16]);
    }
    bytes
        .try_into()
        .map_err(|_| Fault::internal("an identifier is not sixteen bytes"))
}

/// The key of the line saying a server runs with no engine: the least of the
/// queue's domain, so that the database keeps it to one row however many
/// servers write it at once.
fn unkept(domain: u8) -> Id {
    let mut v = [0; 16];
    v[6] = 0x80;
    v[8] = 0x80;
    v[9] = domain;
    v
}

impl<'a> Transaction<'a> {
    fn queue(&self) -> Result<(&'a Entity, u8)> {
        let model = self.model;
        let (name, p) = self
            .policies
            .iter()
            .find(|(_, p)| p.entity["own"] == "OWN_SEARCH_STALE")
            .ok_or_else(|| Fault::unsupported("application has no search queue"))?;
        let domain = p.entity["domain"]
            .as_u64()
            .and_then(|n| u8::try_from(n).ok())
            .ok_or_else(|| Fault::internal("the search queue has no domain"))?;
        Ok((model.entity(name).map_err(Fault::internal)?, domain))
    }

    /// A line for each of `objects`, of `kind`, in this transaction, when the
    /// deployment has an engine; each noted into the call.
    fn search_stale(&mut self, kind: StaleKind, of: &str, objects: &[Id]) -> Result<()> {
        if self.searched.is_none() || objects.is_empty() {
            return Ok(());
        }
        let (e, domain) = self.queue()?;
        let at = self.inputs.stamp();
        let at_text = at.as_str().unwrap_or_default().to_owned();
        let at_us = micros(&at_text)?;
        let column = |name: &str| -> Result<String> {
            Ok(quote(&e.field(name).map_err(Fault::internal)?.column()))
        };
        let columns = [
            "id",
            "kind",
            "object_type",
            "object_id",
            "failed",
            "date_created",
        ]
        .map(column)
        .into_iter()
        .collect::<Result<Vec<_>>>()?
        .join(",");
        let d = self.db.dialect();
        for part in objects.chunks(LINES) {
            let mut q = Query::default();
            let mut rows = Vec::with_capacity(part.len());
            let mut noted = Vec::with_capacity(part.len());
            for object in part {
                let id = (self.inputs.mint)(domain);
                rows.push(format!(
                    "({},{},{},{},0,{})",
                    q.param(Bind::Bytes(id.to_vec()), d),
                    q.param(Bind::Text(kind.name().into()), d),
                    q.param(Bind::Text(of.into()), d),
                    q.param(Bind::Bytes(object.to_vec()), d),
                    q.param(Bind::Text(at_text.clone()), d),
                ));
                noted.push(Stale {
                    id,
                    kind,
                    of: of.into(),
                    object: *object,
                    at: at_us,
                    due: 0,
                    failed: 0,
                });
            }
            q.sql = format!(
                "INSERT INTO {} ({columns}) VALUES {}",
                quote(&e.table()),
                rows.join(",")
            );
            self.db
                .exec(q)
                .map_err(|f| Fault::internal(format!("search: queue {} lines: {f}", part.len())))?;
            if let Some(sink) = self.searched.as_deref_mut() {
                sink.extend(noted);
            }
        }
        Ok(())
    }

    /// The line of a write of `row`, when its entity declares a search.
    pub(crate) fn search_written(&mut self, e: &Entity, row: &Value) -> Result<()> {
        if self.searched.is_none()
            || self
                .policies
                .get(&e.name)
                .is_none_or(|p| p.entity.get("search").is_none())
        {
            return Ok(());
        }
        let id = id_of(&row[&e.key().map_err(Fault::internal)?.json])?;
        self.search_stale(StaleKind::Row, &search_type(&e.name), &[id])
    }

    /// The lines of rows a host records (`record_objects`), when their
    /// entity declares a search; a row gone is a line like any other.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn search_recorded(&mut self, e: &Entity, objects: &[Id]) -> Result<()> {
        if self
            .policies
            .get(&e.name)
            .is_none_or(|p| p.entity.get("search").is_none())
        {
            return Ok(());
        }
        self.search_stale(StaleKind::Row, &search_type(&e.name), objects)
    }

    fn search_tenant(&mut self, kind: StaleKind, tenant: Id) -> Result<()> {
        if self.searched.is_none() {
            return Ok(());
        }
        let is_tenant = self
            .policies
            .values()
            .find(|p| p.entity["own"] == "OWN_TENANT")
            .and_then(|p| p.entity["domain"].as_u64())
            .and_then(|d| u8::try_from(d).ok())
            .is_none_or(|d| paydirt::has_domain(&tenant, d));
        if !is_tenant {
            return Err(Fault::invalid(format!(
                "search: {} is no tenant",
                paydirt::format_id(&tenant).unwrap_or_default()
            )));
        }
        self.search_stale(kind, "", &[tenant])
    }

    /// One line saying every document of `tenant` is to be removed, for a
    /// host that took the tenant out of the deployment whole in this
    /// transaction, beneath the calls that would each have written one.
    pub fn search_tenant_erased(&mut self, tenant: Id) -> Result<()> {
        self.search_tenant(StaleKind::TenantErased, tenant)
    }

    /// One line saying every document of `tenant` is to be made again from
    /// its rows, for a host that put the tenant back whole in this
    /// transaction.
    pub fn search_tenant_restored(&mut self, tenant: Id) -> Result<()> {
        self.search_tenant(StaleKind::TenantRestored, tenant)
    }

    /// How a search with an engine may ask it about `e` for this caller
    /// (payday's docs/guide/search.md §7): `narrowed` when a read of it is
    /// narrowed by more than the tenants an engine's query says -- an
    /// account's own reads, the caller's sets, a host's scope rule -- and is
    /// searched by its List instead; otherwise `tenants`, the tenants the wall
    /// narrows it to, or null where it narrows by none.
    pub(crate) fn search_narrowing(&self, e: &Entity) -> Result<Value> {
        let mut narrowed = match self.scope {
            Scope::Internal => false,
            Scope::Account { .. } => true,
            // Nobody reads a type in no tenant whole, and refuses the rest
            // below, as its List does.
            Scope::Nobody => false,
            Scope::Tenant(_) => false,
            Scope::Granted { sets, .. } => sets.is_some() && self.set_field(e).is_some(),
        };
        if !matches!(self.scope, Scope::Internal) {
            for rule in self.scope_rules {
                narrowed = narrowed || !rule(&e.name, self.frame)?.is_empty();
            }
        }
        if narrowed {
            return Ok(serde_json::json!({"narrowed": true}));
        }
        let global = self
            .policies
            .get(&e.name)
            .is_some_and(|p| p.entity.get("global").is_some());
        if !global && matches!(self.scope, Scope::Nobody) {
            return Err(Fault::unauthenticated(crate::NOBODY));
        }
        let tenants = (!global)
            .then(|| self.scope.tenants())
            .flatten()
            .map(|ids| {
                ids.iter()
                    .filter_map(|id| paydirt::format_id(id))
                    .collect::<Vec<_>>()
            });
        Ok(serde_json::json!({"narrowed": false, "tenants": tenants}))
    }
}

/// The rows each line names noted into a call, once each, at the latest
/// moment one was written: what is indexed before the call answers.
pub(crate) fn noted(lines: &[Stale]) -> Vec<Stale> {
    let mut out: Vec<Stale> = Vec::new();
    for v in lines.iter().filter(|v| v.kind == StaleKind::Row) {
        match out
            .iter_mut()
            .find(|w| w.of == v.of && w.object == v.object)
        {
            Some(w) => w.at = w.at.max(v.at),
            None => out.push(v.clone()),
        }
    }
    out
}

impl Store {
    /// Whether the deployment has an engine (§12, with no engine): every
    /// write of a searched row then puts a line on the queue in its own
    /// transaction. With none, no path writes one.
    pub fn with_search(mut self, engine: bool) -> Result<Self> {
        if engine
            && !self
                .policies
                .values()
                .any(|p| p.entity["own"] == "OWN_SEARCH_STALE")
        {
            return Err(Fault::invalid(
                "search: an engine is named, and the app declares no search queue to keep its index from: option (payday.app) = {search: {queue: N}}",
            ));
        }
        self.search = engine;
        Ok(self)
    }
}

/// The search queue and the rows of the entities that declare a search, as
/// the loop of §13 reads them: on a store of their own, with no wall.
pub struct Source {
    store: Mutex<Store>,
    names: Names,
}

impl Source {
    pub fn new(store: Store, names: Names) -> Result<Self> {
        if !store
            .policies
            .values()
            .any(|p| p.entity["own"] == "OWN_SEARCH_STALE")
        {
            return Err(Fault::invalid("search: the app declares no search queue"));
        }
        for n in names.types() {
            store.model.entity(&n.entity).map_err(Fault::invalid)?;
        }
        Ok(Self {
            store: Mutex::new(store),
            names,
        })
    }

    fn run<T>(&self, f: impl FnOnce(&mut Transaction<'_>) -> Result<T>) -> Said<T> {
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        store
            .transaction(&Scope::Internal, f)
            .map_err(|f| f.to_string())
    }

    fn entity<'a>(
        &'a self,
        store_model: &'a paydirt_model::Model,
        kind: &str,
    ) -> Result<(&'a search::Name, &'a Entity)> {
        let name = self
            .names
            .of(kind)
            .ok_or_else(|| Fault::invalid(format!("search: {kind:?} is no type a search finds")))?;
        Ok((
            name,
            store_model.entity(&name.entity).map_err(Fault::internal)?,
        ))
    }

    fn rows(
        &self,
        kind: &str,
        clause: impl FnOnce(&Transaction<'_>, &Entity, &mut Query) -> Result<Option<String>>,
        page: Option<usize>,
    ) -> Said<Vec<Row>> {
        self.run(|tx| {
            let model = tx.model;
            let (name, e) = self.entity(model, kind)?;
            let mut q = Query::default();
            let Some(clause) = clause(tx, e, &mut q)? else {
                return Ok(Vec::new());
            };
            let tail = match page {
                Some(n) => format!(
                    " ORDER BY r.{} LIMIT {n}",
                    quote(&e.key().map_err(Fault::internal)?.column())
                ),
                None => String::new(),
            };
            q.sql = format!(
                "SELECT {} AS value FROM {} r WHERE {clause}{tail}",
                tx.project_sql(e)?,
                quote(&e.table())
            );
            let raw = tx.db.rows(q)?;
            raw.iter()
                .map(|raw| {
                    let row = tx.decode_row(e, raw)?;
                    tx.search_row(name, e, &row)
                })
                .collect()
        })
    }

    fn after(tx: &Transaction<'_>, e: &Entity, q: &mut Query, after: Id) -> Result<String> {
        let key = quote(&e.key().map_err(Fault::internal)?.column());
        Ok(if after == [0; 16] {
            "1=1".into()
        } else {
            format!(
                "r.{key}>{}",
                q.param(Bind::Bytes(after.to_vec()), tx.db.dialect())
            )
        })
    }

    fn lines(
        &self,
        sql: impl FnOnce(&Transaction<'_>, &Entity, &mut Query, &str) -> Result<String>,
    ) -> Said<Vec<Stale>> {
        self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let mut q = Query::default();
            let id = quote(&e.key().map_err(Fault::internal)?.column());
            let unkept = format!(
                "r.{id}<>{}",
                q.param(Bind::Bytes(unkept(domain).to_vec()), tx.db.dialect())
            );
            let where_ = sql(tx, e, &mut q, &unkept)?;
            q.sql = format!(
                "SELECT {} AS value FROM {} r WHERE {where_}",
                tx.project_sql(e)?,
                quote(&e.table())
            );
            let raw = tx.db.rows(q)?;
            raw.iter()
                .map(|raw| stale_of(&tx.decode_row(e, raw)?))
                .collect()
        })
    }

    fn count_where(tx: &mut Transaction<'_>, e: &Entity, q: Query, where_: &str) -> Result<usize> {
        let mut q = q;
        q.sql = format!(
            "SELECT CAST(COUNT(*) AS TEXT) AS value FROM {} r WHERE {where_}",
            quote(&e.table())
        );
        tx.db
            .rows(q)?
            .first()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| Fault::internal("search: no count"))
    }
}

fn stale_of(row: &Value) -> Result<Stale> {
    Ok(Stale {
        id: id_of(&row["id"])?,
        kind: StaleKind::of(
            &row["kind"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| row["kind"].to_string()),
        ),
        of: row["objectType"].as_str().unwrap_or_default().into(),
        object: id_of(&row["objectId"])?,
        at: micros(row["dateCreated"].as_str().unwrap_or_default())?,
        due: row["dateDue"]
            .as_str()
            .map(micros)
            .transpose()?
            .unwrap_or(0),
        failed: row["failed"]
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(0),
    })
}

impl Transaction<'_> {
    /// `row` as its document, or said erased.
    fn search_row(&mut self, name: &search::Name, e: &Entity, row: &Value) -> Result<Row> {
        let id = id_of(&row[&e.key().map_err(Fault::internal)?.json])?;
        let version = match e.fields.iter().find(|f| f.version) {
            Some(f) => row[&f.json].as_str().map(micros).transpose()?.unwrap_or(0),
            None => 0,
        };
        if let Some(f) = e.erased()
            && let Some(at) = row[&f.json].as_str()
        {
            return Ok(Row {
                doc: search::Doc {
                    kind: name.kind.clone(),
                    id,
                    version,
                    ..Default::default()
                },
                erased: micros(at)?,
            });
        }
        let lines = name.lines(row).map_err(Fault::internal)?;
        let tenant = id_of(&self.object_tenant(e, row)?).unwrap_or([0; 16]);
        Ok(Row {
            doc: search::Doc {
                kind: name.kind.clone(),
                id,
                tenant,
                version,
                lines,
            },
            erased: 0,
        })
    }
}

impl search::Queue for Source {
    fn now(&self) -> Said<i64> {
        self.run(|tx| {
            let sql = match tx.db.dialect() {
                paydirt_model::Dialect::Postgres => {
                    "SELECT CAST(CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000) AS BIGINT) AS TEXT) AS value"
                }
                paydirt_model::Dialect::Sqlite => {
                    "SELECT CAST(CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER) * 1000 AS TEXT) AS value"
                }
            };
            tx.db
                .rows(Query::new(sql))?
                .first()
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| Fault::internal("search: the database's clock: no row"))
        })
    }

    fn due(&self, now: i64, n: usize) -> Said<Vec<Stale>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        let column = |e: &Entity, name: &str| -> Result<String> {
            Ok(format!(
                "r.{}",
                quote(&e.field(name).map_err(Fault::internal)?.column())
            ))
        };
        let fresh = self.lines(|_, e, _, unkept| {
            Ok(format!(
                "{} IS NULL AND {unkept} ORDER BY {} LIMIT {n}",
                column(e, "date_due")?,
                column(e, "id")?
            ))
        })?;
        let at = stamp(now).map_err(|f| f.to_string())?;
        let again = self.lines(|tx, e, q, unkept| {
            let at = q.param(Bind::Text(at), tx.db.dialect());
            Ok(format!(
                "{} <= {at} AND {unkept} ORDER BY {}, {} LIMIT {n}",
                column(e, "date_due")?,
                column(e, "date_due")?,
                column(e, "id")?
            ))
        })?;
        let (f, a) = search::due_split(fresh.len(), again.len(), n);
        let mut out: Vec<_> = fresh
            .into_iter()
            .take(f)
            .chain(again.into_iter().take(a))
            .collect();
        out.sort_by_key(|v| v.id);
        Ok(out)
    }

    fn of_kind(&self, kind: StaleKind) -> Said<Vec<Stale>> {
        if !matches!(
            kind,
            StaleKind::Row | StaleKind::TenantErased | StaleKind::TenantRestored
        ) {
            return Ok(Vec::new());
        }
        self.lines(|tx, e, q, unkept| {
            let k = q.param(Bind::Text(kind.name().into()), tx.db.dialect());
            Ok(format!(
                "r.{}={k} AND {unkept} ORDER BY r.{}",
                quote(&e.field("kind").map_err(Fault::internal)?.column()),
                quote(&e.key().map_err(Fault::internal)?.column())
            ))
        })
    }

    fn put_off(&self, ids: &[Id], until: i64, why: PutOffFor) -> Said<()> {
        let until = stamp(until).map_err(|f| f.to_string())?;
        self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let d = tx.db.dialect();
            let table = quote(&e.table());
            let key = quote(&e.key().map_err(Fault::internal)?.column());
            let due = quote(&e.field("date_due").map_err(Fault::internal)?.column());
            let failed = quote(&e.field("failed").map_err(Fault::internal)?.column());
            let none = unkept(domain);
            for part in ids.chunks(LINES) {
                let keys: Vec<_> = part.iter().filter(|id| **id != none).collect();
                if keys.is_empty() {
                    continue;
                }
                let mut q = Query::default();
                let list: Vec<_> = keys
                    .iter()
                    .map(|id| q.param(Bind::Bytes(id.to_vec()), d))
                    .collect();
                let list = list.join(",");
                if why == PutOffFor::Failed {
                    let mut reset = Query {
                        sql: String::new(),
                        args: q.args.clone(),
                    };
                    reset.sql = format!(
                        "UPDATE {table} SET {failed}=0 WHERE {key} IN ({list}) AND {failed}<0"
                    );
                    tx.db.exec(reset)?;
                }
                let at = q.param(Bind::Text(until.clone()), d);
                let count = match why {
                    PutOffFor::Second => format!(",{failed}=0"),
                    PutOffFor::Failed => format!(",{failed}={failed}+1"),
                    PutOffFor::Fill => format!(",{failed}={failed}-1"),
                    PutOffFor::Held => String::new(),
                };
                q.sql = format!("UPDATE {table} SET {due}={at}{count} WHERE {key} IN ({list})");
                tx.db.exec(q)?;
            }
            Ok(())
        })
    }

    fn remove(&self, ids: &[Id]) -> Said<usize> {
        self.run(|tx| {
            let (e, _) = tx.queue()?;
            let d = tx.db.dialect();
            let mut n = 0;
            for part in ids.chunks(LINES) {
                let mut q = Query::default();
                let list: Vec<_> = part
                    .iter()
                    .map(|id| q.param(Bind::Bytes(id.to_vec()), d))
                    .collect();
                q.sql = format!(
                    "DELETE FROM {} WHERE {} IN ({})",
                    quote(&e.table()),
                    quote(&e.key().map_err(Fault::internal)?.column()),
                    list.join(",")
                );
                n += tx.db.exec(q)?;
            }
            Ok(n)
        })
    }

    fn count(&self, now: i64) -> Said<QueueCount> {
        let at = stamp(now).map_err(|f| f.to_string())?;
        let mut out = self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let d = tx.db.dialect();
            let key = quote(&e.key().map_err(Fault::internal)?.column());
            let due = quote(&e.field("date_due").map_err(Fault::internal)?.column());
            let failed = quote(&e.field("failed").map_err(Fault::internal)?.column());
            let base = |q: &mut Query| {
                let none = q.param(Bind::Bytes(unkept(domain).to_vec()), d);
                let now = q.param(Bind::Text(at.clone()), d);
                (format!("r.{key}<>{none}"), now)
            };
            let mut out = QueueCount::default();
            let mut q = Query::default();
            let (not, now) = base(&mut q);
            out.due = Source::count_where(
                tx,
                e,
                q,
                &format!("{not} AND (r.{due} IS NULL OR r.{due}<={now})"),
            )?;
            let first = |tx: &mut Transaction<'_>,
                         where_: &dyn Fn(&str, &str) -> String,
                         order: &str|
             -> Result<Option<Value>> {
                let mut q = Query::default();
                let (not, now) = base(&mut q);
                q.sql = format!(
                    "SELECT {} AS value FROM {} r WHERE {} ORDER BY {order} LIMIT 1",
                    tx.project_sql(e)?,
                    quote(&e.table()),
                    where_(&not, &now)
                );
                tx.db
                    .rows(q)?
                    .first()
                    .map(|raw| tx.decode_row(e, raw))
                    .transpose()
            };
            if out.due > 0 {
                out.oldest = first(
                    tx,
                    &|not, now| format!("{not} AND (r.{due} IS NULL OR r.{due}<={now})"),
                    &format!("r.{key}"),
                )?
                .map(|v| stale_of(&v))
                .transpose()?;
            }
            let failing =
                |not: &str, now: &str| format!("{not} AND r.{due}>{now} AND r.{failed}>0");
            let mut q = Query::default();
            let (not, now) = base(&mut q);
            out.put_off = Source::count_where(tx, e, q, &failing(&not, &now))?;
            if out.put_off > 0 {
                out.put_off_oldest = first(tx, &failing, &format!("r.{key}"))?
                    .map(|v| stale_of(&v))
                    .transpose()?;
                out.put_off_most = first(tx, &failing, &format!("r.{failed} DESC"))?
                    .map(|v| stale_of(&v))
                    .transpose()?
                    .map_or(0, |v| v.failed);
            }
            let mut q = Query::default();
            let (not, now) = base(&mut q);
            out.waiting = Source::count_where(
                tx,
                e,
                q,
                &format!("{not} AND r.{due}>{now} AND r.{failed}=0"),
            )?;
            let mut q = Query::default();
            let (not, now) = base(&mut q);
            out.waiting_on_fill = Source::count_where(
                tx,
                e,
                q,
                &format!("{not} AND r.{due}>{now} AND r.{failed}<0"),
            )?;
            Ok(out)
        })?;
        out.unkept = self.marked()?.unwrap_or(0);
        Ok(out)
    }

    fn mark(&self) -> Said<()> {
        let at = stamp(self.now()?).map_err(|f| f.to_string())?;
        self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let d = tx.db.dialect();
            let table = quote(&e.table());
            let column = |name: &str| -> Result<String> {
                Ok(quote(&e.field(name).map_err(Fault::internal)?.column()))
            };
            let (key, due) = (column("id")?, column("date_due")?);
            let none = unkept(domain);
            let forward = |tx: &mut Transaction<'_>| -> Result<usize> {
                let mut q = Query::default();
                let now = q.param(Bind::Text(at.clone()), d);
                let id = q.param(Bind::Bytes(none.to_vec()), d);
                q.sql = format!(
                    "UPDATE {table} SET {due}={now} WHERE {key}={id} AND ({due} IS NULL OR {due}<{now})"
                );
                tx.db.exec(q)
            };
            if forward(tx)? > 0 {
                return Ok(());
            }
            let mut q = Query::default();
            let values = [
                q.param(Bind::Bytes(none.to_vec()), d),
                q.param(Bind::Text(StaleKind::Everything.name().into()), d),
                q.param(Bind::Text(String::new()), d),
                q.param(Bind::Bytes(vec![0; 16]), d),
                "0".into(),
                q.param(Bind::Text(at.clone()), d),
                q.param(Bind::Text(at.clone()), d),
            ];
            q.sql = format!(
                "INSERT INTO {table} ({key},{},{},{},{},{},{due}) VALUES ({}) ON CONFLICT ({key}) DO NOTHING",
                column("kind")?,
                column("object_type")?,
                column("object_id")?,
                column("failed")?,
                column("date_created")?,
                values.join(",")
            );
            if tx.db.exec(q)? == 0 {
                // Another process wrote it first.
                forward(tx)?;
            }
            Ok(())
        })
    }

    fn marked(&self) -> Said<Option<i64>> {
        self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let Some(row) = tx.stored_object(e, &unkept(domain), false)? else {
                return Ok(None);
            };
            let v = stale_of(&row)?;
            Ok(Some(if v.due == 0 { v.at } else { v.due }))
        })
    }

    fn unmark(&self, at: i64) -> Said<bool> {
        let at = stamp(at).map_err(|f| f.to_string())?;
        self.run(|tx| {
            let (e, domain) = tx.queue()?;
            let d = tx.db.dialect();
            let key = quote(&e.key().map_err(Fault::internal)?.column());
            let due = quote(&e.field("date_due").map_err(Fault::internal)?.column());
            let mut q = Query::default();
            let id = q.param(Bind::Bytes(unkept(domain).to_vec()), d);
            let at = q.param(Bind::Text(at), d);
            q.sql = format!(
                "DELETE FROM {} WHERE {key}={id} AND ({due} IS NULL OR {due}<={at})",
                quote(&e.table())
            );
            Ok(tx.db.exec(q)? > 0)
        })
    }
}

impl search::Rows for Source {
    fn types(&self) -> Vec<String> {
        self.names.types().map(|n| n.kind.clone()).collect()
    }

    fn read(&self, kind: &str, ids: &[Id]) -> Said<Vec<Row>> {
        let mut out = Vec::with_capacity(ids.len());
        for part in ids.chunks(LINES) {
            out.extend(self.rows(
                kind,
                |tx, e, q| {
                    let list: Vec<_> = part
                        .iter()
                        .map(|id| q.param(Bind::Bytes(id.to_vec()), tx.db.dialect()))
                        .collect();
                    Ok(Some(format!(
                        "r.{} IN ({})",
                        quote(&e.key().map_err(Fault::internal)?.column()),
                        list.join(",")
                    )))
                },
                None,
            )?);
        }
        Ok(out)
    }

    fn tenant(&self, kind: &str, tenant: Id, after: Id, n: usize) -> Said<Vec<Row>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        self.rows(
            kind,
            |tx, e, q| {
                let Some(clause) = tx.tenant_clause(e, &[tenant.to_vec()], q, "r")? else {
                    // In no tenant.
                    return Ok(None);
                };
                Ok(Some(format!(
                    "{clause} AND {}",
                    Self::after(tx, e, q, after)?
                )))
            },
            Some(n),
        )
    }

    fn all(&self, kind: &str, after: Id, n: usize) -> Said<Vec<Row>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        self.rows(
            kind,
            |tx, e, q| Ok(Some(Self::after(tx, e, q, after)?)),
            Some(n),
        )
    }

    fn count(&self, kind: &str) -> Said<usize> {
        self.run(|tx| {
            let model = tx.model;
            let (_, e) = self.entity(model, kind)?;
            let where_ = match e.erased() {
                Some(f) => format!("r.{} IS NULL", quote(&f.column())),
                None => "1=1".into(),
            };
            Source::count_where(tx, e, Query::default(), &where_)
        })
    }
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let types: Vec<_> = self.names.types().map(|n| n.kind.as_str()).collect();
        write!(f, "Source({})", types.join(", "))
    }
}
