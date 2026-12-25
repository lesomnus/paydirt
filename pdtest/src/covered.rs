//! Whether every RPC an app serves is asked of its relations: payday's
//! `pdtest.Covered`.
//!
//! [covered] asks of an app the one question its own tests can answer: is
//! every RPC it serves asked about, and is the answer used? Whether the
//! store behaves rightly is held by Paydirt's own tests of one entity in
//! depth; an app has no copy of those, and relies on them because its gate
//! comes from the same generator. This is the part that is the app's.
//!
//! It walks every service of the app's descriptors -- not a list -- and calls
//! each generated operation of an entity the Guard decides with a key of that
//! entity's domain that nobody made: a call that names a row by key asks the
//! engine before it looks for the row, so what it asks and what it answers
//! are there to see with no row behind the key. Every walk holds each call
//! to:
//!
//! - one Check by the operation's own method (`Query::by`; a Watch's by its
//!   entity's Get), under the RPC dispatched (`Query::method`), whose items
//!   are, by action, entity and object: a Get a read; a Patch and an Apply a
//!   read and a patch; an Erase a read and an erase; an Add an add of the key,
//!   and an AddMany of two items an add of each. Each add carries the edge to
//!   the caller's tenant the walk set ([Served::tenant]); no other edge is
//!   held, which is Paydirt's own tests'. Any other Check of the call reads,
//!   and nothing of the key but a Watch's snapshot, a List bounded by the
//!   key, which asks it by the List as such a List does;
//! - nothing written by a call refused, by the row counts ([Served::rows]).
//!
//! A write the schema refuses to every caller -- a verb `closed` names, and
//! every write of a `global` entity that does not say `writes` -- asks nothing,
//! so no walk makes it and no exception has to name it. The first walk calls
//! each once and holds it to that: Unimplemented or PermissionDenied, with
//! nothing asked of the engine and nothing written; and names them.
//!
//! The walks:
//!
//! - **refusing**, through [Coverage::engine]: the by-key calls and a Watch
//!   opened on the key are the refused read; an Add and an AddMany the refused
//!   write -- or, when the tenant they name is an entity the relations decide,
//!   the refused read of it; an open List an empty page that asked the
//!   Lister, and Unimplemented when the walk is made again with no Lister;
//! - **allowing**, through an engine that allows everything: nothing is
//!   PermissionDenied, so the refusals were the relations';
//! - **reads allowed, writes refused**: an Add and an AddMany are the refused
//!   write, and every other call answers with the code the allowing walk got;
//! - **with rows**, when [Served::row] is given, for each entity it makes a
//!   row of, through an engine scripted case by case: a read refused, by key
//!   and by the row's name where it has one, is the refused read; a write
//!   refused of the row, its read allowed, by key and by name, is the refused
//!   write; each of those wrote nothing, by the row counts and, where the
//!   entity has a Get, by a Get of the row; a List naming the row by key shows
//!   it allowed and not refused; an open List's first page, the Lister
//!   listing the row alone, is that row and, listing nothing, empty; and a
//!   Watch opened on the row refused is refused.
//!
//! Not held at all, and the app's to test: the RPCs it excepts, which read
//! and write whatever their code does; the resource stream, which reads
//! through no Get; paging past the first page; the rows a read carries; and
//! an open Watch's read-back of a row refused after it opened.
use crate::relation::Engine;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa_reflect::{DescriptorPool, DynamicMessage, Kind, MethodDescriptor};
use connectrpc::ConnectRpcService;
use futures_util::future::BoxFuture;
use paydirt_store::relation::{
    Action, Checker, Failed, Guard, Id, Lister, Listing, Query, REFUSED, Readable, UNREAD,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

/// What [covered] is given of an app.
pub struct Coverage<'a> {
    /// What the first walk asks: one that refuses everything --
    /// `Engine::new().refuse_all()`, or the adapter of a real engine that
    /// holds no relationships. When it lists too, the walk is made again with
    /// it as a Checker alone. The other walks are asked of an [Engine] the
    /// walk scripts, unless `engine_only` leaves them out.
    pub engine: Arc<dyn Checker>,
    /// Serves the app on a database of its own, with a Guard made from the
    /// engine it is handed for every entity it may select (`*.*`) installed,
    /// as the app installs one. It is called once a walk.
    pub serve: &'a dyn Fn(Arc<dyn Checker>) -> Served,
    /// The app's descriptors (`generated/storage/descriptors.binpb`): every
    /// service in them is what is walked.
    pub descriptors: &'a [u8],
    /// Every RPC the walk does not call, each with why. By full method
    /// (`/app.RobotService/Move`), any RPC. By service (`app.AuditService`),
    /// only the generated operations of an entity the relations do not
    /// decide: any other method of that service needs a line of its own. The
    /// walk fails for an RPC that is neither walked nor excepted, and for an
    /// exception that excepts nothing.
    pub except: &'a [(&'a str, &'a str)],
    /// Makes only the walks asked of `engine`: for the adapter of a real
    /// engine, which no walk can script.
    pub engine_only: bool,
}

/// An app [Coverage::serve] served.
pub struct Served {
    /// What is walked: the app's router, as its callers reach it.
    pub service: ConnectRpcService,
    /// The Guard installed, asked which entities it decides.
    pub guard: Guard,
    /// The `authorization` header of an ordinary authenticated caller.
    pub authorization: String,
    /// The caller's tenant. An Add's reference to the tenant entity is set
    /// to it: an Add of an entity that must name its tenant is refused for
    /// want of one before the relations are asked. No other reference is set.
    pub tenant: Option<Id>,
    /// How many rows the database holds, of every table: the same before and
    /// after a refused call, or it wrote.
    pub rows: Box<dyn Fn() -> usize + Send + Sync>,
    /// Makes a row of the entity the caller can see, with the app's own
    /// fixtures, and `None` for an entity it has none for.
    pub row: Option<Box<dyn Fn(&str) -> Option<Row> + Send + Sync>>,
}

/// A row [Served::row] made.
pub struct Row {
    pub key: Id,
    /// A reference of its entity's naming it by anything but its key, as
    /// JSON (`{"slug":{...}}`), when it has one.
    pub name: Option<Value>,
}

/// The operations a store generates of an entity, and the request each takes
/// after the entity's name.
const VERBS: [(&str, &str); 8] = [
    ("Get", "GetRequest"),
    ("Patch", "PatchRequest"),
    ("Apply", "ApplyRequest"),
    ("Erase", "Ref"),
    ("Add", "AddRequest"),
    ("AddMany", "AddManyRequest"),
    ("List", "ListRequest"),
    ("Watch", "WatchRequest"),
];

/// A generated operation of an entity.
#[derive(Clone)]
struct Operation {
    method: MethodDescriptor,
    svc: String,
    full: String,
    entity: String,
    verb: String,
}
impl Operation {
    fn sibling(&self, verb: &str) -> String {
        format!("/{}/{verb}", self.svc)
    }
}

/// What a call was answered: its message, or the error's code and words.
#[derive(Clone, Debug, PartialEq)]
enum Answer {
    Ok(Value),
    Err(String, String),
}
impl Answer {
    fn code(&self) -> &str {
        match self {
            Answer::Ok(_) => "ok",
            Answer::Err(c, _) => c,
        }
    }
    fn is(&self, code: &str, message: &str) -> bool {
        matches!(self, Answer::Err(c, m) if c == code && m == message)
    }
    fn unread(&self) -> bool {
        self.is("permission_denied", UNREAD)
    }
    fn ids(&self, field: &str) -> Vec<Id> {
        let Answer::Ok(v) = self else { return vec![] };
        let mut out = vec![];
        let items = v[field].as_array().cloned().unwrap_or_default();
        for it in items {
            let it = if it.get("value").is_some_and(Value::is_object) {
                it["value"].clone()
            } else {
                it
            };
            if let Some(id) = it["id"].as_str().and_then(|s| STANDARD.decode(s).ok()) {
                if let Ok(id) = <Id>::try_from(id.as_slice()) {
                    out.push(id);
                }
            }
        }
        if let Some(id) = v["id"].as_str().and_then(|s| STANDARD.decode(s).ok()) {
            if let Ok(id) = <Id>::try_from(id.as_slice()) {
                out.push(id);
            }
        }
        out
    }
}

/// The engine of a walk, with what it was asked recorded.
struct Recorded {
    inner: Arc<dyn Checker>,
    lists: bool,
    asked: Mutex<Vec<Query>>,
    listed: Mutex<Vec<Listing>>,
}
impl Checker for Recorded {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        self.asked.lock().unwrap().push(q.clone());
        self.inner.check(q)
    }
    fn lister(&self) -> Option<&dyn Lister> {
        (self.lists && self.inner.lister().is_some()).then_some(self as &dyn Lister)
    }
}
impl Lister for Recorded {
    fn readable<'a>(&'a self, l: &'a Listing) -> BoxFuture<'a, Result<Readable, Failed>> {
        self.listed.lock().unwrap().push(l.clone());
        match self.inner.lister() {
            Some(v) => v.readable(l),
            None => Box::pin(async { Err(Failed("no lister".into())) }),
        }
    }
}
/// A Checker for [Recorded]'s sake: an `Arc` it can be handed as.
struct Shared(Arc<Recorded>);
impl Checker for Shared {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        self.0.check(q)
    }
    fn lister(&self) -> Option<&dyn Lister> {
        self.0.lister()
    }
}

/// One walk: an app served with one engine.
struct Walker<'a> {
    c: &'a Coverage<'a>,
    s: Served,
    rec: Arc<Recorded>,
    e: Option<Engine>,
    ops: Vec<Operation>,
    /// The writes the schema refuses to every caller, each with the code it
    /// is refused with.
    shut: Vec<(Operation, &'static str)>,
    pool: &'a DescriptorPool,
    tenant_entity: Option<String>,
    errors: &'a Mutex<Vec<String>>,
    name: &'static str,
}

/// Every RPC the app's descriptors hold, walks it, and panics with every
/// failure found.
pub async fn covered(c: Coverage<'_>) {
    let pool = DescriptorPool::decode(c.descriptors).expect("the app's descriptors");
    let errors = Mutex::new(Vec::new());
    let mut answered = BTreeMap::new();
    let lists = c.engine.lister().is_some();
    let mut runs: Vec<(&'static str, Option<Arc<dyn Checker>>, bool)> =
        vec![("refusing", Some(c.engine.clone()), true)];
    if lists {
        runs.push(("refusing, with no Lister", Some(c.engine.clone()), false));
    }
    if !c.engine_only {
        runs.push(("allowing", None, true));
        runs.push(("reads allowed, writes refused", None, true));
        runs.push(("with rows", None, true));
    }
    for (i, (name, engine, listing)) in runs.into_iter().enumerate() {
        let (inner, e): (Arc<dyn Checker>, Option<Engine>) = match engine {
            Some(v) => (v, None),
            None => {
                let e = Engine::new();
                (e.arc(), Some(e))
            }
        };
        let rec = Arc::new(Recorded {
            inner,
            lists: listing,
            asked: Default::default(),
            listed: Default::default(),
        });
        let s = (c.serve)(Arc::new(Shared(rec.clone())));
        let tenant_entity = s
            .tenant
            .and_then(|t| s.guard.names().entity_of(&t).map(str::to_owned));
        let mut w = Walker {
            c: &c,
            s,
            rec,
            e,
            ops: vec![],
            shut: vec![],
            pool: &pool,
            tenant_entity,
            errors: &errors,
            name,
        };
        w.classify(i == 0);
        if i == 0 {
            w.refused_to_all().await;
        }
        match name {
            "refusing" => w.refusing(true).await,
            "refusing, with no Lister" => w.refusing(false).await,
            "allowing" => w.allowing(&mut answered).await,
            "reads allowed, writes refused" => w.writes_refused(&answered).await,
            _ => w.with_rows().await,
        }
    }
    let errors = errors.into_inner().unwrap();
    if !errors.is_empty() {
        panic!("{} failures:\n{}", errors.len(), errors.join("\n"));
    }
}

impl Walker<'_> {
    fn fail(&self, what: String) {
        self.errors
            .lock()
            .unwrap()
            .push(format!("{}: {what}", self.name));
    }

    /// Sorts every RPC into the walked and the excepted, saying -- in the
    /// first walk -- what is neither, and which exception excepts nothing.
    fn classify(&mut self, report: bool) {
        let names = self.s.guard.names().clone();
        let except: BTreeMap<&str, &str> = self.c.except.iter().copied().collect();
        let mut used: BTreeMap<&str, usize> = BTreeMap::new();
        let mut unproven = vec![];
        let mut errors = vec![];
        for sd in self.pool.services() {
            let svc = sd.full_name().to_owned();
            let entity = svc
                .strip_suffix("Service")
                .filter(|e| names.get(e).is_some())
                .map(str::to_owned);
            for m in sd.methods() {
                let full = format!("/{svc}/{}", m.name());
                let op = entity.as_ref().and_then(|e| generated(&svc, e, &m));
                let decided = op
                    .as_ref()
                    .is_some_and(|op| self.s.guard.decides(&full, &op.entity));
                let named = except.contains_key(full.as_str());
                let whole = except.contains_key(svc.as_str());
                if named {
                    *used
                        .entry(except.get_key_value(full.as_str()).unwrap().0)
                        .or_default() += 1;
                    if decided {
                        unproven.push(format!("{full}: {}", except[full.as_str()]));
                    }
                } else if let Some(code) = op
                    .as_ref()
                    .filter(|_| decided || !whole)
                    .and_then(|op| shut(self.pool, op))
                {
                    self.shut.push((op.unwrap(), code));
                } else if decided {
                    self.ops.push(op.unwrap());
                } else if op.is_some() && whole {
                    *used
                        .entry(except.get_key_value(svc.as_str()).unwrap().0)
                        .or_default() += 1;
                } else if let Some(op) = op {
                    errors.push(format!("{full} is neither walked nor excepted: a {} of {}, which the relations do not decide; except it, or its service, saying so", op.verb, op.entity));
                } else if let Some(e) = &entity {
                    errors.push(format!("{full} is neither walked nor excepted, and is a method of {e}'s service that is no generated operation: except it by its full method, saying what decides who may call it and what it reads"));
                } else {
                    errors.push(format!("{full} is neither walked nor excepted: no operation generated of an entity; except it by its full method, saying what decides who may call it"));
                }
            }
        }
        for (k, why) in &except {
            if why.trim().is_empty() {
                errors.push(format!("{k} is excepted with no reason"));
            } else if !used.contains_key(k) {
                errors.push(format!("the exception {k} excepts nothing served -- it is gone, or it is a service holding no generated operation of an entity the relations do not decide: take it out ({why})"));
            }
        }
        if report {
            for e in errors {
                self.fail(e);
            }
            if !unproven.is_empty() {
                eprintln!(
                    "not proven here -- operations of entities the relations decide, excepted: {}",
                    unproven.join("; ")
                );
            }
        }
        if self.ops.is_empty() {
            self.fail("no operation of an entity the relations decide is served, so the walk proved nothing".into());
        }
    }

    /// Holds each write the schema closes to being refused, and before
    /// anything is asked or written.
    async fn refused_to_all(&self) {
        for (op, code) in &self.shut {
            let req = self.request(op, &[fresh(0), fresh(0)], None);
            let before = (self.s.rows)();
            self.reset();
            let res = self.call(op, &req).await;
            if res.code() != *code {
                self.fail(format!(
                    "{}: the schema closes it to callers, and it is answered {res:?}, and not {code}",
                    op.full
                ));
            }
            if !self.asked().is_empty() || before != (self.s.rows)() {
                self.fail(format!(
                    "{}: the schema closes it to callers, and the call asked or wrote something",
                    op.full
                ));
            }
        }
        if !self.shut.is_empty() {
            let names: Vec<_> = self.shut.iter().map(|(op, _)| op.full.as_str()).collect();
            eprintln!("not walked -- refused to every caller by the schema: {names:?}");
        }
    }

    /// The field of `op`'s Add request -- an AddMany's item's -- that refers
    /// to the tenant entity: its proto name and its JSON name.
    fn tenant_field(&self, op: &Operation) -> Option<(String, String)> {
        if !matches!(op.verb.as_str(), "Add" | "AddMany") || self.s.tenant.is_none() {
            return None;
        }
        let tenant = format!("{}Ref", self.tenant_entity.as_ref()?);
        let mut input = op.method.input();
        if op.verb == "AddMany" {
            input = match input.get_field_by_name("items")?.kind() {
                Kind::Message(m) => m,
                _ => return None,
            };
        }
        input.fields().find_map(|f| match f.kind() {
            Kind::Message(m) if !f.is_list() && m.full_name() == tenant => {
                Some((f.name().to_owned(), f.json_name().to_owned()))
            }
            _ => None,
        })
    }

    /// The caller's tenant, when `op` is an Add that sets a reference to it
    /// and the relations decide the tenant: it is read before the Add is
    /// asked, and refused, the call stops there.
    fn stops(&self, op: &Operation) -> Option<Id> {
        self.tenant_field(op)?;
        let tenant = self.tenant_entity.as_ref()?;
        self.s
            .guard
            .decides(&op.full, tenant)
            .then(|| self.s.tenant.unwrap())
    }

    /// A request of `op` naming `keys[0]` -- or `name`, when given -- by the
    /// field names a generated request has: `ref`, `id`, `items`, `filters`.
    fn request(&self, op: &Operation, keys: &[Id], name: Option<&Value>) -> Value {
        let key = json!({"id": STANDARD.encode(keys[0])});
        let reference = name.cloned().unwrap_or(key.clone());
        let added = |k: Id| {
            let mut v = json!({"id": STANDARD.encode(k)});
            if let (Some((_, json)), Some(t)) = (self.tenant_field(op), self.s.tenant) {
                v[json] = json!({"id": STANDARD.encode(t)});
            }
            v
        };
        match op.verb.as_str() {
            "Get" | "Patch" => json!({"ref": reference}),
            // A document of one test of the key: an empty one is refused as
            // invalid before anything.
            "Apply" => json!({"ref": reference, "patch": {"delta": {"entries": [{
                "targets": {"selectors": [{"key": {"field": {"name": "id"}}}]},
                "test": {"value": {"x": STANDARD.encode(keys[0])}},
            }]}}}),
            "Erase" => reference,
            "Add" => added(keys[0]),
            "AddMany" => json!({"items": [added(keys[0]), added(keys[1])]}),
            "Watch" => json!({"filters": [{"ref": reference}]}),
            _ => json!({}),
        }
    }

    /// `op` called as the walk's caller with `request`.
    async fn call(&self, op: &Operation, request: &Value) -> Answer {
        call(
            &self.s.service,
            &self.s.authorization,
            &op.full,
            op.verb == "Watch",
            request,
        )
        .await
    }

    fn asked(&self) -> Vec<Query> {
        self.rec.asked.lock().unwrap().clone()
    }
    fn reset(&self) {
        self.rec.asked.lock().unwrap().clear();
        self.rec.listed.lock().unwrap().clear();
    }

    /// What `op` naming `keys` asks, and by which operation: nothing, for an
    /// open List, which lists.
    fn expected(op: &Operation, keys: &[Id]) -> Option<(String, Vec<(String, String, Id)>)> {
        let read = |k: Id| ("read".to_owned(), op.entity.clone(), k);
        let of = |a: &str, k: Id| (a.to_owned(), op.entity.clone(), k);
        let key = keys[0];
        Some(match op.verb.as_str() {
            "Get" => (op.full.clone(), vec![read(key)]),
            "Patch" | "Apply" => (op.full.clone(), vec![read(key), of("patch", key)]),
            "Erase" => (op.full.clone(), vec![read(key), of("erase", key)]),
            "Add" => (op.full.clone(), vec![of("add", key)]),
            // Two items, so that one asked about the first alone is seen.
            "AddMany" => (op.full.clone(), vec![of("add", key), of("add", keys[1])]),
            // The keys it watches are resolved through its entity's Get.
            "Watch" => (op.sibling("Get"), vec![read(key)]),
            _ => return None,
        })
    }

    /// Fails unless every Check of the call was under `op`'s RPC, and exactly
    /// one was by `by`, of exactly `items`; each add carries the edge to the
    /// caller's tenant; any other Check reads, and nothing of `key`.
    fn asked_exactly(&self, op: &Operation, by: &str, items: &[(String, String, Id)], key: Id) {
        let mut got = vec![];
        let mut raw = vec![];
        for q in self.asked() {
            if q.method != op.full {
                self.fail(format!(
                    "{}: asked under {}, by {}, where the RPC dispatched is {}",
                    op.full, q.method, q.by, op.full
                ));
            }
            let vs: Vec<_> = q
                .items
                .iter()
                .map(|v| (v.action.0.clone(), v.entity.clone(), v.object))
                .collect();
            if q.by == by {
                got.push(vs);
                raw = q.items.clone();
                continue;
            }
            // A Watch's snapshot is a List bounded by the keys it names, asked
            // of them before the rows are looked for, as such a List is.
            let snapshot = op.verb == "Watch" && q.by == op.sibling("List");
            for v in vs {
                if v.0 != "read" || (v.2 == key && !snapshot) {
                    self.fail(format!(
                        "{}: {v:?} was asked by {}, which is not {by}",
                        op.full, q.by
                    ));
                }
            }
        }
        if got.len() != 1 {
            self.fail(format!(
                "{}: asked {} Checks by {by}, and not one: {got:?}",
                op.full,
                got.len()
            ));
            return;
        }
        let sorted = |vs: &[(String, String, Id)]| vs.iter().cloned().collect::<BTreeSet<_>>();
        if sorted(items) != sorted(&got[0]) || items.len() != got[0].len() {
            self.fail(format!(
                "{}: asked {:?}, and not {items:?}",
                op.full, got[0]
            ));
        }
        if let (Some((field, _)), Some(tenant), Some(entity)) =
            (self.tenant_field(op), self.s.tenant, &self.tenant_entity)
        {
            for v in raw.iter().filter(|v| v.action == Action::add()) {
                if !v
                    .edges
                    .iter()
                    .any(|l| l.field == field && l.entity == *entity && l.object == tenant)
                {
                    self.fail(format!("{}: asked about {:?} without the edge {field} to the tenant its request sets: {:?}", op.full, v.object, v.edges));
                }
            }
        }
    }

    /// Fails unless the Lister was asked of `op`'s entity, under `op`.
    fn listed_by(&self, op: &Operation) {
        let listed = self.rec.listed.lock().unwrap().clone();
        if !listed
            .iter()
            .any(|v| v.entity == op.entity && v.by == op.full && v.method == op.full)
        {
            self.fail(format!(
                "{}: an open List of {} did not ask the Lister, by {}",
                op.full, op.entity, op.full
            ));
        }
    }

    /// Calls every walked operation with a key nobody made and hands `check`
    /// its answer; fails a call refused that wrote.
    async fn each(&self, mut check: impl FnMut(&Self, &Operation, &[Id], &Answer)) {
        for op in &self.ops {
            let domain = self
                .s
                .guard
                .names()
                .get(&op.entity)
                .map(|n| n.domain)
                .unwrap_or_default();
            let keys = [fresh(domain), fresh(domain)];
            let req = self.request(op, &keys, None);
            let before = (self.s.rows)();
            self.reset();
            let res = self.call(op, &req).await;
            check(self, op, &keys, &res);
            let after = (self.s.rows)();
            if before != after && res.code() != "ok" {
                self.fail(format!(
                    "{}: a refused {} wrote: {before} rows before, {after} after",
                    op.full, op.verb
                ));
            }
        }
    }

    async fn refusing(&self, lists: bool) {
        self.each(|w, op, keys, res| {
            let key = keys[0];
            let expected = Self::expected(op, keys);
            match op.verb.as_str() {
                "Get" | "Patch" | "Apply" | "Erase" | "Watch" => {
                    if !res.unread() {
                        w.fail(format!("{}: a key the engine refuses is answered {res:?}, and not the refused read", op.full));
                    }
                    let (by, items) = expected.unwrap();
                    w.asked_exactly(op, &by, &items, key);
                }
                "Add" | "AddMany" => {
                    let prefix = if op.verb == "AddMany" { "items[0]: " } else { "" };
                    if let Some(tenant) = w.stops(op) {
                        if !res.is("permission_denied", &format!("{prefix}{UNREAD}")) {
                            w.fail(format!("{}: an {} naming a tenant the engine refuses is answered {res:?}, and not the refused read of it", op.full, op.verb));
                        }
                        if !w.asked().iter().any(|q| q.items.iter().any(|v| v.action.is_read() && v.object == tenant)) {
                            w.fail(format!("{}: the tenant an {} names was not asked about", op.full, op.verb));
                        }
                        return;
                    }
                    if !res.is("permission_denied", &format!("{prefix}{REFUSED}")) {
                        w.fail(format!("{}: an {} the engine refuses is answered {res:?}, and not the refused write", op.full, op.verb));
                    }
                    let (by, items) = expected.unwrap();
                    w.asked_exactly(op, &by, &items, key);
                }
                _ => {
                    if !lists {
                        if res.code() != "unimplemented" {
                            w.fail(format!("{}: an open List with no Lister is answered {res:?}, and not Unimplemented", op.full));
                        }
                        return;
                    }
                    if res.code() != "ok" {
                        w.fail(format!("{}: an open List is answered {res:?}, and not an empty page", op.full));
                        return;
                    }
                    if !res.ids("items").is_empty() {
                        w.fail(format!("{}: an open List the engine lists nothing of answers {res:?}", op.full));
                    }
                    w.listed_by(op);
                }
            }
        })
        .await
    }

    async fn allowing(&self, answered: &mut BTreeMap<String, String>) {
        self.each(|w, op, keys, res| {
            answered.insert(op.full.clone(), res.code().to_owned());
            if res.code() == "permission_denied" {
                w.fail(format!("{}: an engine that allows everything was answered {res:?}: the refusal is not only the relations'", op.full));
            }
            match Self::expected(op, keys) {
                Some((by, items)) => w.asked_exactly(op, &by, &items, keys[0]),
                None => w.listed_by(op),
            }
        })
        .await
    }

    async fn writes_refused(&self, answered: &BTreeMap<String, String>) {
        let e = self.e.as_ref().unwrap();
        e.refuse_action(Action::add())
            .refuse_action(Action::patch())
            .refuse_action(Action::erase());
        self.each(|w, op, keys, res| {
            match op.verb.as_str() {
                "Add" | "AddMany" => {
                    let prefix = if op.verb == "AddMany" { "items[0]: " } else { "" };
                    if !res.is("permission_denied", &format!("{prefix}{REFUSED}")) {
                        w.fail(format!("{}: an {} the engine refuses, its reads allowed, is answered {res:?}, and not the refused write", op.full, op.verb));
                    }
                }
                _ => match answered.get(&op.full) {
                    None => w.fail(format!("{}: the allowing walk did not run it first", op.full)),
                    Some(want) if want != res.code() => w.fail(format!(
                        "{}: answered {res:?}, where everything allowed answered {want}: a write refused of a row the caller cannot see is told",
                        op.full
                    )),
                    _ => {}
                },
            }
            match Self::expected(op, keys) {
                Some((by, items)) => w.asked_exactly(op, &by, &items, keys[0]),
                None => w.listed_by(op),
            }
        })
        .await
    }

    async fn with_rows(&self) {
        let Some(row) = &self.s.row else {
            eprintln!(
                "the app makes no rows (Served::row): no entity was held to what only a row shows"
            );
            return;
        };
        let mut by: BTreeMap<String, BTreeMap<String, Operation>> = BTreeMap::new();
        for op in &self.ops {
            by.entry(op.entity.clone())
                .or_default()
                .insert(op.verb.clone(), op.clone());
        }
        let (mut with, mut without, mut unnamed, mut unbounded, mut unseen) =
            (vec![], vec![], vec![], vec![], vec![]);
        for (entity, ops) in &by {
            let Some(r) = row(entity) else {
                without.push(entity.clone());
                continue;
            };
            with.push(entity.clone());
            if r.name.is_none() && nameable(ops) {
                unnamed.push(entity.clone());
            }
            if !bounded(ops) {
                unbounded.push(entity.clone());
            }
            if !ops.contains_key("Get") {
                unseen.push(entity.clone());
            }
            self.row(ops, entity, &r).await;
        }
        eprintln!("walked with a row: {with:?}");
        eprintln!(
            "walked without a row -- held to what they ask and under which method; nothing in the walk shows the answer is used: {without:?}"
        );
        eprintln!(
            "with a row that can be named, and given no name -- no call by name was made: {unnamed:?}"
        );
        eprintln!(
            "with a row, no List naming it by key -- no bounded List was held: {unbounded:?}"
        );
        eprintln!(
            "with a row, no Get -- that a refused call changed nothing is seen by the row counts alone: {unseen:?}"
        );
    }

    /// Holds the operations `ops` of `entity` to what they answer of `r`.
    async fn row(&self, ops: &BTreeMap<String, Operation>, entity: &str, r: &Row) {
        let e = self.e.as_ref().unwrap();
        let has = |verb: &str| ops.contains_key(verb);
        let do_ = |verb: &str, name: Option<&Value>, edit: Option<&dyn Fn(&mut Value)>| {
            let op = ops[verb].clone();
            let mut req = self.request(&op, &[r.key, r.key], name);
            if let Some(f) = edit {
                f(&mut req);
            }
            self.reset();
            async move { self.call(&op, &req).await }
        };
        // What it is with everything allowed, to hold every refusal to.
        e.allow().heal();
        let was = if has("Get") {
            let v = do_("Get", None, None).await;
            if v.code() != "ok" {
                self.fail(format!(
                    "{entity}: the row the app made is not one the caller can read: {v:?}"
                ));
                return;
            }
            Some(v)
        } else {
            None
        };
        // A call that is to be refused: it wrote nothing, by the row counts,
        // and nothing of this row, by its Get.
        let refused = |what: String, res: Answer, before: usize| {
            let after = (self.s.rows)();
            if after != before {
                self.fail(format!(
                    "{entity}: {what} wrote: {before} rows before, {after} after"
                ));
            }
            res
        };
        let unchanged = |what: String| {
            let was = was.clone();
            async move {
                if let Some(was) = was {
                    e.allow();
                    let now = do_("Get", None, None).await;
                    if now != was {
                        self.fail(format!("{entity}: {what} changed the row: {now:?}"));
                    }
                }
            }
        };

        // A read refused, by key and by its name.
        for verb in ["Get", "Patch", "Apply", "Erase", "Watch"] {
            if !has(verb) {
                continue;
            }
            let mut names = vec![None];
            if verb != "Watch" {
                if let Some(n) = &r.name {
                    names.push(Some(n));
                }
            }
            for name in names {
                let how = if name.is_some() {
                    "by its name"
                } else {
                    "by key"
                };
                e.allow().refuse(&[r.key]);
                let before = (self.s.rows)();
                let res = refused(
                    format!("a {verb} {how} refused"),
                    do_(verb, name, None).await,
                    before,
                );
                if !res.unread() {
                    self.fail(format!("{entity}: a {verb} {how} of a row the engine refuses a read of is answered {res:?}, and not the refused read"));
                }
                unchanged(format!("a {verb} {how} refused")).await;
            }
        }
        if let (Some(name), true) = (&r.name, has("Get")) {
            e.allow();
            let v = do_("Get", Some(name), None).await;
            if !v.ids("").contains(&r.key) {
                self.fail(format!(
                    "{entity}: a Get of the row by its name, allowed, is answered {v:?}"
                ));
            }
        }

        // Its read allowed and its write refused, by key and by its name.
        for verb in ["Patch", "Apply", "Erase"] {
            if !has(verb) {
                continue;
            }
            let mut names = vec![None];
            if let Some(n) = &r.name {
                names.push(Some(n));
            }
            for name in names {
                let how = if name.is_some() {
                    "by its name"
                } else {
                    "by key"
                };
                e.allow()
                    .refuse_action(Action::patch())
                    .refuse_action(Action::erase());
                let before = (self.s.rows)();
                let res = refused(
                    format!("a {verb} {how} whose write was refused"),
                    do_(verb, name, None).await,
                    before,
                );
                if !res.is("permission_denied", REFUSED) {
                    self.fail(format!("{entity}: a {verb} {how} of a row the caller may read and not write is answered {res:?}, and not the refused write"));
                }
                unchanged(format!("a {verb} {how} whose write was refused")).await;
            }
        }

        if has("List") {
            if bounded(ops) {
                let key = STANDARD.encode(r.key);
                let bound = move |v: &mut Value| v["filters"] = json!([{"ref":{"id":key}}]);
                e.allow().refuse(&[r.key]);
                let v = do_("List", None, Some(&bound)).await;
                if v.code() != "ok" || v.ids("items").contains(&r.key) {
                    self.fail(format!("{entity}: a List naming a row the engine refuses answers {v:?}: it is in it"));
                }
                e.allow();
                let v = do_("List", None, Some(&bound)).await;
                if v.code() != "ok" || !v.ids("items").contains(&r.key) {
                    self.fail(format!("{entity}: a List naming a row the engine allows answers {v:?}: it is not in it"));
                }
            }
            // An open one: what the Lister lists, and nothing else.
            e.allow().list_with(|_| Ok(Readable::Ids(vec![])));
            let v = do_("List", None, None).await;
            if v.code() != "ok" || !v.ids("items").is_empty() {
                self.fail(format!(
                    "{entity}: an open List the Lister lists nothing of answers {v:?}"
                ));
            }
            let (only, of) = (r.key, entity.to_owned());
            e.list_with(move |l| {
                Ok(if l.entity == of {
                    Readable::Ids(vec![only])
                } else {
                    Readable::All
                })
            });
            let v = do_("List", None, None).await;
            if v.code() != "ok" || v.ids("items") != [r.key] {
                self.fail(format!("{entity}: an open List the Lister lists the row of answers {v:?}, and not the row alone"));
            }
            e.list_with(|_| Ok(Readable::All));
        }
        e.allow();
    }
}

/// The operation `m` of `svc` is, when it is one generated of `entity`: a
/// method of the entity's own service, named for a verb and taking that
/// verb's request of that entity.
fn generated(svc: &str, entity: &str, m: &MethodDescriptor) -> Option<Operation> {
    let (verb, input) = VERBS.iter().find(|(v, _)| *v == m.name())?;
    if m.input().full_name() != format!("{entity}{input}")
        || m.is_client_streaming()
        || m.is_server_streaming() != (*verb == "Watch")
    {
        return None;
    }
    Some(Operation {
        method: m.clone(),
        svc: svc.to_owned(),
        full: format!("/{svc}/{verb}"),
        entity: entity.to_owned(),
        verb: (*verb).to_owned(),
    })
}

/// The code `op` is refused with to every caller, when the schema says it is:
/// `closed` names its verb, or it writes an entity that is `global` and does
/// not say `writes`.
fn shut(pool: &DescriptorPool, op: &Operation) -> Option<&'static str> {
    let verb = match op.verb.as_str() {
        "Add" | "AddMany" => "add",
        "Patch" => "patch",
        "Apply" => "apply",
        "Erase" => "erase",
        _ => return None,
    };
    let entity = declared(pool, &op.entity)?;
    let sub = |m: &DynamicMessage, field: &str| {
        m.has_field_by_name(field)
            .then(|| m.get_field_by_name(field)?.as_message().cloned())?
    };
    if sub(&entity, "closed").is_some_and(|c| c.has_field_by_name(verb)) {
        return Some("unimplemented");
    }
    sub(&entity, "global")
        .is_some_and(|g| !g.has_field_by_name("writes"))
        .then_some("permission_denied")
}

/// What `(payday.entity)` says of `entity`. The pool resolves no extension, so
/// the option is read out of the fields its message's options do not know.
fn declared(pool: &DescriptorPool, entity: &str) -> Option<DynamicMessage> {
    use bytes::Buf;
    /// `extend google.protobuf.MessageOptions { Entity entity = 46001; }`
    const ENTITY: u32 = 46001;
    let message = pool.get_message_by_name(entity)?;
    let mut options =
        DynamicMessage::new(pool.get_message_by_name("google.protobuf.MessageOptions")?);
    options
        .transcode_from(&*message.descriptor_proto().options)
        .ok()?;
    let mut wire = bytes::BytesMut::new();
    let (_, set) = options.unknown_fields().find(|(n, _)| *n == ENTITY)?;
    set.encode(ENTITY, &mut wire);
    // Its tag, then its length: the message is what is left.
    for _ in 0..2 {
        while wire.get_u8() & 0x80 != 0 {}
    }
    DynamicMessage::decode(pool.get_message_by_name("payday.Entity")?, wire).ok()
}

/// Whether a reference of the entity `ops` are of can name a row by anything
/// but its key: a field of its reference beside `id`.
fn nameable(ops: &BTreeMap<String, Operation>) -> bool {
    ops.values()
        .find_map(|op| {
            let reference = match op.verb.as_str() {
                "Erase" => Some(op.method.input()),
                "Get" | "Patch" | "Apply" => {
                    match op.method.input().get_field_by_name("ref")?.kind() {
                        Kind::Message(m) => Some(m),
                        _ => None,
                    }
                }
                _ => None,
            }?;
            Some(reference.fields().len() > 1)
        })
        .unwrap_or(false)
}

/// Whether `ops` have a List that can name its rows by key.
fn bounded(ops: &BTreeMap<String, Operation>) -> bool {
    let Some(op) = ops.get("List") else {
        return false;
    };
    match op
        .method
        .input()
        .get_field_by_name("filters")
        .map(|f| f.kind())
    {
        Some(Kind::Message(m)) => m.get_field_by_name("ref").is_some(),
        _ => false,
    }
}

/// A key of `domain` nobody made.
fn fresh(domain: u8) -> Id {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1 << 40);
    crate::id(domain, N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// `path` of `service` asked `request`, in Connect's JSON, as `authorization`:
/// a unary call's answer, or a stream's first message or the end it ended
/// with. A stream that says nothing for a while is answered `{}`: open.
async fn call(
    service: &ConnectRpcService,
    authorization: &str,
    path: &str,
    stream: bool,
    request: &Value,
) -> Answer {
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let body = serde_json::to_vec(request).unwrap();
    let (content, body) = if stream {
        let mut framed = vec![0u8];
        framed.extend((body.len() as u32).to_be_bytes());
        framed.extend(body);
        ("application/connect+json", framed)
    } else {
        ("application/json", body)
    };
    let r = http::Request::builder()
        .method("POST")
        .uri(format!("http://app.test{path}"))
        .header("content-type", content)
        .header("connect-protocol-version", "1")
        .header("authorization", authorization)
        .body(http_body_util::Full::new(bytes::Bytes::from(body)))
        .unwrap();
    let res = service
        .clone()
        .oneshot(r)
        .await
        .unwrap_or_else(|e| panic!("the router: {e:?}"));
    let (parts, mut body) = res.into_parts();
    let error = |v: &Value| {
        Answer::Err(
            v["code"].as_str().unwrap_or_default().to_owned(),
            v["message"].as_str().unwrap_or_default().to_owned(),
        )
    };
    if !stream {
        let bytes = body
            .collect()
            .await
            .map(|b| b.to_bytes())
            .unwrap_or_default();
        let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        return if parts.status.is_success() {
            Answer::Ok(v)
        } else {
            error(&v)
        };
    }
    if !parts.status.is_success() {
        let bytes = body
            .collect()
            .await
            .map(|b| b.to_bytes())
            .unwrap_or_default();
        return error(&serde_json::from_slice(&bytes).unwrap_or(Value::Null));
    }
    let mut buf = Vec::new();
    loop {
        if buf.len() >= 5 {
            let n = u32::from_be_bytes(buf[1..5].try_into().unwrap()) as usize;
            if buf.len() >= 5 + n {
                let v: Value = serde_json::from_slice(&buf[5..5 + n]).unwrap_or(Value::Null);
                return if buf[0] & 2 != 0 {
                    match v.get("error") {
                        Some(e) => error(e),
                        None => Answer::Ok(json!({})),
                    }
                } else {
                    Answer::Ok(v)
                };
            }
        }
        match tokio::time::timeout(Duration::from_secs(2), body.frame()).await {
            Err(_) | Ok(None) => return Answer::Ok(json!({})),
            Ok(Some(frame)) => {
                if let Ok(data) = frame.expect("a frame of the body").into_data() {
                    buf.extend_from_slice(&data);
                }
            }
        }
    }
}
