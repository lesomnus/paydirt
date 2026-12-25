//! A call decided: what the request side asks the Guard about a call to the
//! store before it is sent, and about what the store answered before it is
//! returned. payday's generated `own`, `adds`, `decideList`, `pdNamed` and
//! `Guard.Carried`, read from the model rather than generated per entity.
//!
//! The order is payday's: the names a request carries of rows the relations
//! decide are resolved under the wall alone (`$relation_names`) and asked
//! about; then the rows the call names of its own entity, by key and by
//! name, in one Check, a write beside its read; then, for a list that names
//! no rows, what the Lister says the caller may read. What was refused is
//! sent with the call as a [Verdict] the store meets in every wall. Nothing
//! here reads a row: a key is asked about whether or not a row has it.
//!
//! A name is asked about once in a call, whether it names a row or not: a
//! name of no row the wall lets the caller see is asked about as the
//! entity's [none], and sent on as it, so the store never resolves the name a
//! second time and cannot land on a row it was moved to meanwhile.
//!
//! A reference that could name no row whatever the database holds -- no key,
//! an empty slug, a slug whose tenant names nothing -- is neither resolved
//! nor asked about, and nothing more of its call is: the call is sent on as
//! it is, and the store refuses it by validation, in its own words, before it
//! reads a row, as it does with no Guard.
use super::{Action, Guard, Item, Link, Readable, Verdict, none};
use crate::{Call, Fault, Frame, Result, Transaction};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::future::BoxFuture;
use paydirt_model::{Entity, Model};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};

/// The store's calls a Guard decides: payday's verbs, a Watch's start and
/// poll, a row's past, held to the row it is of -- a read of it as the
/// row's Get, a write to it as the row's Patch -- and an Add's input checked,
/// decided as the Add.
pub const DECIDED: &[&str] = &[
    "Get",
    "List",
    "Patch",
    "Apply",
    "Erase",
    "Add",
    "AddMany",
    "$check_add",
    "$check_add_many",
    "$watch_start",
    "$watch_poll",
    "$state",
    "$statements",
    "$event",
    "$begin_event",
    "$event_facts",
    "$event_children",
    "$correct_fact",
    "$correct_event",
    "$redact_reason",
];

/// The store's calls that are sent as they are, each with why: none reads or
/// writes a row of its entity for the caller. Every other call -- the rest of
/// a row's past, a tenant's past expired -- is refused, [super::UNHELD], where
/// a Guard decides its entity.
pub const UNDECIDED: &[(&str, &str)] = &[
    (
        "$relation_names",
        "the Guard's own reads of names, under the wall alone",
    ),
    (
        "$resource_visible",
        "the wall's read of a resource stream's image; the relations are asked of it after, on the stream's own slots",
    ),
    (
        "$past_subjects",
        "the Guard's own reads of whose past a call touches, under the wall alone",
    ),
    (
        "$entitlement",
        "a deployment's allowance of a key, which is no row of the entity",
    ),
    (
        "$session_holder",
        "the caller's own holder, read to know who calls before any call",
    ),
    (
        "$search_narrowing",
        "the tenants a search asks its engine in, under the wall alone; the rows the relations let it read are asked of the Lister after",
    ),
];

/// The store's calls the relations hold no decision of, refused
/// ([super::UNHELD]) where a Guard decides their entity: the expiry of a
/// tenant's past, which is the deployment's and no caller's.
pub const UNHELD_CALLS: &[&str] = &["$expire_past"];

/// How the request side reaches the store within the call's transaction: a
/// call sent as it is, answered as the store answers it.
pub type Reach<'a> = &'a (dyn Fn(Call) -> BoxFuture<'static, Result<Value>> + Sync);

/// A call to the store with what the relations decided of it, and what is
/// asked of its answer.
pub struct Decided {
    /// The call, its names rewritten to the keys they were decided as.
    pub call: Call,
    /// What every read of it is held to.
    pub verdict: Verdict,
    after: After,
    method: String,
}

enum After {
    Nothing,
    /// The rows a select carried, asked about by the read of `by`.
    Carried {
        by: String,
        list: bool,
    },
    /// A Watch's snapshot or poll: each row it re-read asked about by its Get,
    /// and a refused one sent as one gone; of a snapshot, the rows its List
    /// refused, by key in hex, left out.
    Watched {
        by: String,
        pages: bool,
        hidden: BTreeSet<String>,
    },
}

/// What a call's request says of a row it names: its key, or what the wall
/// answered of its name.
#[derive(Clone, Debug)]
struct Resolved {
    /// The key of the row the wall let the caller see by the name.
    key: Option<Vec<u8>>,
    /// What a reference by the name to a row of another entity is sent on as,
    /// once decided.
    to: Option<Vec<u8>>,
}

/// How a row a call names of its own entity is answered when the relations
/// refuse its read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// PermissionDenied, before the row is looked for: a call naming one row.
    Deny,
    /// Kept out of every query the call makes: a List's.
    Leave,
}

/// What a write asks beside the read of the row it names.
#[derive(Clone, Default)]
struct Write {
    action: Option<Action>,
    edges: Vec<Link>,
    cleared: Vec<String>,
}

struct Deciding<'a> {
    g: &'a Guard,
    model: &'a Model,
    frame: Option<&'a Frame>,
    method: String,
    by: String,
    send: Reach<'a>,
    entity: String,
    verdict: Verdict,
    names: HashMap<(String, String), Resolved>,
    /// Whether the request holds a reference that names nothing: it is sent
    /// on as it is, and the store refuses it, in its own words, before it
    /// reads anything -- so nothing more of it is asked.
    nothing: bool,
}

impl Guard {
    /// Decides `call`, made by `frame` in the request's transaction, before
    /// it is sent: see the module. `send` reaches the store in the same
    /// transaction, and reads names through the wall alone.
    pub async fn decide(
        &self,
        model: &Model,
        frame: Option<&Frame>,
        mut call: Call,
        send: Reach<'_>,
    ) -> Result<Decided> {
        let verb = match call.method.as_str() {
            "$watch_start" | "$watch_poll" => "Watch",
            // An Add's input checked, which reads the rows it names: decided
            // as the Add.
            "$check_add" => "Add",
            "$check_add_many" => "AddMany",
            v => v,
        };
        let by = format!("/{}Service/{verb}", call.entity);
        let method = match frame.map(|f| f.action.as_str()) {
            Some(v) if !v.is_empty() => v.to_owned(),
            _ => by.clone(),
        };
        let mut d = Deciding {
            g: self,
            model,
            frame,
            method: method.clone(),
            by,
            send,
            entity: call.entity.clone(),
            verdict: Verdict::default(),
            names: HashMap::new(),
            nothing: false,
        };
        // No row is the identifier of no row, decided or not.
        for name in self.0.names.entities() {
            if let Some(v) = self.0.names.get(&name).filter(|v| v.eligible) {
                d.verdict.exclude(&name, &none(v.domain));
            }
        }
        let e = model.entity(&call.entity).map_err(Fault::invalid)?;
        if !DECIDED.contains(&call.method.as_str()) {
            if UNDECIDED.iter().any(|(m, _)| *m == call.method) || !self.decides(&method, &e.name) {
                return Ok(Decided {
                    call,
                    verdict: d.verdict,
                    after: After::Nothing,
                    method,
                });
            }
            return Err(Fault::unsupported(super::UNHELD));
        }
        let after = match call.method.as_str() {
            "Get" => {
                d.own_ref(e, &mut call.request, "ref", Refusal::Deny, Write::default())
                    .await?;
                After::Carried {
                    by: d.by.clone(),
                    list: false,
                }
            }
            "Erase" => {
                let w = Write {
                    action: Some(Action::erase()),
                    ..Default::default()
                };
                if !d.names_nothing(e, &call.request) {
                    d.named_within(e, &mut call.request, "").await?;
                }
                let mut refs = [std::mem::take(&mut call.request)];
                d.own(e, &mut refs, "", Refusal::Deny, w).await?;
                let [r] = refs;
                call.request = r;
                After::Nothing
            }
            "Patch" => {
                let edges = d.write_edges(e, &mut call.request).await?;
                // With an edge that names nothing the store refuses the write
                // for it before it reads the row, as the gate's read of the
                // edge refuses it first: nothing more is asked.
                if !d.nothing {
                    let w = Write {
                        action: Some(Action::patch()),
                        edges: edges.0,
                        cleared: edges.1,
                    };
                    d.own_ref(e, &mut call.request, "ref", Refusal::Deny, w)
                        .await?;
                }
                After::Nothing
            }
            "Apply" => {
                let (mut moved, mut cleared) =
                    crate::apply::moves(model, e, &call.request["patch"])?;
                // In the order of the entity's edges, as a Patch's are.
                let order = |f: &str| {
                    let edges = self.0.names.edges(&e.name);
                    edges
                        .iter()
                        .position(|v| v.field == f)
                        .unwrap_or(edges.len())
                };
                moved.sort_by_key(|(f, _)| order(f));
                cleared.sort_by_key(|f| order(f));
                let mut edges = Vec::new();
                for (field, key) in moved {
                    let Some(edge) = self
                        .0
                        .names
                        .edges(&e.name)
                        .iter()
                        .find(|v| v.field == field)
                    else {
                        continue;
                    };
                    let key = key.as_ref().and_then(Value::as_str).and_then(decode);
                    if let Some(k) = &key {
                        d.edge_target(&edge.entity, k).await?;
                    }
                    edges.push(Link {
                        field,
                        entity: edge.entity.clone(),
                        kind: String::new(),
                        object: key
                            .and_then(|k| self.identifies(&edge.entity, &k))
                            .unwrap_or_default(),
                    });
                }
                let w = Write {
                    action: Some(Action::patch()),
                    edges,
                    cleared,
                };
                d.own_ref(e, &mut call.request, "ref", Refusal::Deny, w)
                    .await?;
                After::Nothing
            }
            "Add" | "$check_add" => {
                d.adds(e, std::slice::from_mut(&mut call.request), false)
                    .await?;
                After::Nothing
            }
            "AddMany" | "$check_add_many" => {
                match call.request["items"].as_array_mut() {
                    Some(items) if items.len() <= crate::MOST_ITEMS => {
                        d.adds(e, items, true).await?
                    }
                    // Refused by the store, before any row is written.
                    _ => d.nothing = true,
                }
                After::Nothing
            }
            "$state" => {
                // A read of a row's past, asked as the read of the row.
                d.by = format!("/{}Service/Get", e.name);
                d.own_ref(e, &mut call.request, "ref", Refusal::Deny, Write::default())
                    .await?;
                After::Nothing
            }
            "$begin_event" | "$event_facts" => {
                // An event begun of a row, and the facts an event says of
                // one, held to a write of the row.
                let subject = match call.method.as_str() {
                    "$begin_event" => call.request["subject"].as_str(),
                    _ => call.request["after"]["id"]
                        .as_str()
                        .or_else(|| call.request["before"]["id"].as_str()),
                };
                d.held(subject.and_then(decode).into_iter().collect(), true)
                    .await?;
                After::Nothing
            }
            "$event_children" => {
                let subjects = call.request["children"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|c| c["subject"].as_str().and_then(decode))
                    .collect();
                d.held(subjects, true).await?;
                After::Nothing
            }
            "$statements" => {
                // What was said of a row, held to a read of it; of an event,
                // to a read of every row it said something of.
                let subjects = match call.request["subject"].as_str() {
                    Some(v) => decode(v).into_iter().collect(),
                    None => d.past_subjects("events", &call.request["event"]).await?,
                };
                d.held(subjects, false).await?;
                After::Nothing
            }
            "$correct_fact" | "$correct_event" | "$redact_reason" => {
                // A change to what was said, held to a write of every row it
                // was said of.
                let (of, target) = match call.method.as_str() {
                    "$correct_fact" => ("facts", &call.request["target"]),
                    "$correct_event" => ("events", &call.request["target"]),
                    _ => ("events", &call.request["ref"]["id"]),
                };
                let subjects = d.past_subjects(of, target).await?;
                d.held(subjects, true).await?;
                After::Nothing
            }
            "$event" => {
                // An event written of a row, asked as a write of the row: the
                // subject is the row it was written after.
                if self.decides(&method, &e.name) {
                    d.by = format!("/{}Service/Patch", e.name);
                    let Some(subject) = call.request["after"]["id"]
                        .as_str()
                        .filter(|v| !v.is_empty())
                    else {
                        return Err(Fault::unsupported(super::UNHELD));
                    };
                    let w = Write {
                        action: Some(Action::patch()),
                        ..Default::default()
                    };
                    let mut refs = [json!({ "id": subject })];
                    d.own(e, &mut refs, "", Refusal::Deny, w).await?;
                }
                After::Nothing
            }
            "List" => {
                d.list(e, &mut call.request, true).await?;
                After::Carried {
                    by: d.by.clone(),
                    list: true,
                }
            }
            "$watch_start" => {
                let opened = call
                    .request
                    .as_object_mut()
                    .and_then(|o| o.remove(OPENED))
                    .is_some_and(|v| v == true);
                let mut taken = true;
                if !opened {
                    // Opened: the rows it names, as its Get would.
                    d.by = format!("/{}Service/Get", e.name);
                    taken = d.watch_open(e, &mut call.request).await?;
                }
                let mut hidden = BTreeSet::new();
                if taken && call.request["skipSnapshot"] != true {
                    // Its snapshot, as its List would: a row refused is left
                    // out of it. The rows it names were found when it was
                    // opened, as its Get finds them; the snapshot is held to
                    // its List alone.
                    d.by = format!("/{}Service/List", e.name);
                    let before = d.verdict.out.get(&e.name).cloned().unwrap_or_default();
                    d.list(e, &mut call.request.clone(), false).await?;
                    let after = d.verdict.out.remove(&e.name).unwrap_or_default();
                    hidden = after.difference(&before).cloned().collect();
                    if !before.is_empty() {
                        d.verdict.out.insert(e.name.clone(), before);
                    }
                }
                After::Watched {
                    by: format!("/{}Service/Get", e.name),
                    pages: true,
                    hidden,
                }
            }
            "$watch_poll" => After::Watched {
                by: format!("/{}Service/Get", e.name),
                pages: false,
                hidden: BTreeSet::new(),
            },
            _ => unreachable!("{} is decided", call.method),
        };
        d.verdict.invalid = d.nothing;
        Ok(Decided {
            call,
            verdict: d.verdict,
            after,
            method,
        })
    }

    /// Asks about what the store answered `d`, `value`: the rows a select
    /// carried, a refused one answered as its reference or left out of a
    /// list; and of a Watch, each row it re-read, a refused one sent as gone.
    pub async fn answered(
        &self,
        frame: Option<&Frame>,
        d: &Decided,
        value: &mut Value,
    ) -> Result<()> {
        match &d.after {
            After::Nothing => Ok(()),
            After::Carried { by, list } => {
                let mut rows: Vec<(&str, &mut Value)> = Vec::new();
                let entity = d.call.entity.as_str();
                if *list {
                    for v in value["items"].as_array_mut().into_iter().flatten() {
                        rows.push((entity, v));
                    }
                } else {
                    rows.push((entity, value));
                }
                self.carried(frame, &d.method, by, rows).await
            }
            After::Watched { by, pages, hidden } => {
                let entity = d.call.entity.as_str();
                let mut items: Vec<&mut Value> = Vec::new();
                if *pages {
                    if let Some(ps) = value["pages"].as_array_mut() {
                        for p in ps.iter_mut() {
                            if let Some(vs) = p["items"].as_array_mut() {
                                vs.retain(|v| {
                                    let k = v["id"].as_str().and_then(decode).unwrap_or_default();
                                    !hidden.contains(&hex::encode(k))
                                });
                            }
                        }
                        ps.retain(|p| p["items"].as_array().is_some_and(|v| !v.is_empty()));
                    }
                    for p in value["pages"].as_array_mut().into_iter().flatten() {
                        items.extend(p["items"].as_array_mut().into_iter().flatten());
                    }
                } else {
                    items.extend(value["items"].as_array_mut().into_iter().flatten());
                }
                if !*pages && self.decides(&d.method, entity) {
                    // Each row a poll re-read is read again as its Get reads
                    // it: one refused is said as one gone.
                    let mut asked = Vec::new();
                    let mut at = Vec::new();
                    for (i, v) in items.iter_mut().enumerate() {
                        if v.get("value").is_none() {
                            continue;
                        }
                        let key = v["id"].as_str().and_then(decode).unwrap_or_default();
                        match self.identifies(entity, &key) {
                            Some(id) if id != none(id[9]) => {
                                asked.push(Item::read(entity, id));
                                at.push(i);
                            }
                            _ => {
                                v.as_object_mut().map(|o| o.remove("value"));
                            }
                        }
                    }
                    if !asked.is_empty() {
                        let allowed = self.check(frame, &d.method, by, &asked).await?;
                        for (j, i) in at.into_iter().enumerate() {
                            if !allowed[j] {
                                items[i].as_object_mut().map(|o| o.remove("value"));
                            }
                        }
                    }
                }
                let rows = items
                    .into_iter()
                    .filter_map(|v| v.get_mut("value"))
                    .map(|v| (entity, v))
                    .collect();
                self.carried(frame, &d.method, by, rows).await
            }
        }
    }

    /// payday's `Guard.Carried`: every row of an entity asked about that the
    /// rows carry at an edge, asked about in one Check. A refused row of a
    /// single edge is answered as its reference, `{id}`; one of a list edge is
    /// left out. A row of a single edge that is its key alone is a reference
    /// already, and not asked about. A row whose key is no identifier of its
    /// entity cannot be named to the engine and is hidden without asking; so
    /// is one under the identifier of no row.
    pub(crate) async fn carried(
        &self,
        frame: Option<&Frame>,
        method: &str,
        by: &str,
        rows: Vec<(&str, &mut Value)>,
    ) -> Result<()> {
        if self.skips(method) {
            return Ok(());
        }
        // Where each row carried is, as a path of steps from its root.
        #[derive(Clone)]
        enum Step {
            Field(String),
            At(usize),
        }
        struct Held {
            root: usize,
            path: Vec<Step>,
            list: bool,
            at: Option<usize>,
            shown: bool,
        }
        let mut items = Vec::new();
        let mut held = Vec::new();
        // Walk each root: what it carries at each edge the name table knows.
        fn walk(
            g: &Guard,
            root: usize,
            entity: &str,
            v: &Value,
            path: Vec<Step>,
            items: &mut Vec<Item>,
            held: &mut Vec<Held>,
        ) {
            let Some(o) = v.as_object() else { return };
            for (k, child) in o {
                let Some(target) = g.0.names.carried(entity, k).map(str::to_owned) else {
                    continue;
                };
                let ask = |c: &Value, list: bool, p: Vec<Step>, items: &mut Vec<Item>| {
                    let mut h = Held {
                        root,
                        path: p,
                        list,
                        at: None,
                        shown: true,
                    };
                    if g.selects(&target) {
                        let key = c["id"].as_str().and_then(decode).unwrap_or_default();
                        match g.identifies(&target, &key) {
                            Some(id) if id != none(id[9]) => {
                                items.push(Item::read(&target, id));
                                h.at = Some(items.len() - 1);
                            }
                            _ => h.shown = false,
                        }
                    }
                    h
                };
                match child {
                    Value::Array(vs) => {
                        for (i, c) in vs.iter().enumerate() {
                            let mut p = path.clone();
                            p.push(Step::Field(k.clone()));
                            p.push(Step::At(i));
                            let h = ask(c, true, p.clone(), items);
                            held.push(h);
                            walk(g, root, &target, c, p, items, held);
                        }
                    }
                    Value::Object(m) if m.keys().any(|f| f != "id") => {
                        let mut p = path.clone();
                        p.push(Step::Field(k.clone()));
                        let h = ask(child, false, p.clone(), items);
                        held.push(h);
                        walk(g, root, &target, child, p, items, held);
                    }
                    _ => {}
                }
            }
        }
        let mut rows = rows;
        for (i, (entity, v)) in rows.iter().enumerate() {
            walk(self, i, entity, v, Vec::new(), &mut items, &mut held);
        }
        if items.is_empty() && held.iter().all(|h| h.shown) {
            return Ok(());
        }
        let allowed = if items.is_empty() {
            Vec::new()
        } else {
            self.check(frame, method, by, &items).await?
        };
        // Deepest first, and a list's later children before its earlier, so
        // a path still leads where it did when it was taken.
        held.sort_by(|a, b| {
            b.path
                .len()
                .cmp(&a.path.len())
                .then_with(|| match (a.path.last(), b.path.last()) {
                    (Some(Step::At(x)), Some(Step::At(y))) => y.cmp(x),
                    _ => std::cmp::Ordering::Equal,
                })
        });
        for h in held {
            let shown = h.shown && h.at.is_none_or(|j| allowed[j]);
            if shown {
                continue;
            }
            let mut v: &mut Value = rows[h.root].1;
            let (last, lead) = h.path.split_last().unwrap();
            for s in lead {
                v = match s {
                    Step::Field(k) => &mut v[k.as_str()],
                    Step::At(i) => &mut v[*i],
                };
            }
            match (last, h.list) {
                (Step::At(i), true) => {
                    if let Some(a) = v.as_array_mut()
                        && *i < a.len()
                    {
                        a.remove(*i);
                    }
                }
                (Step::Field(k), false) => {
                    let id = v[k.as_str()]["id"].clone();
                    v[k.as_str()] = json!({ "id": id });
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// The key the template marks a Watch's snapshot call with once its rows were
/// asked about when it was opened. A caller cannot set it: the request the
/// store is handed is serialized from the RPC's typed message, which has no
/// field of this name, and the template sets it only after it asked the
/// opening call itself.
pub const OPENED: &str = "$relationsOpened";

/// The key a reference holds, as the answer and the request write one.
fn decode(v: &str) -> Option<Vec<u8>> {
    STANDARD.decode(v).ok()
}
fn encode(v: &[u8]) -> Value {
    json!(STANDARD.encode(v))
}

/// A reference by key: its key, when it has a nonempty one.
fn key_of(r: &Value) -> Option<Option<Vec<u8>>> {
    let o = r.as_object()?;
    if o.len() != 1 {
        return None;
    }
    let v = o.get("id")?;
    match v.as_str() {
        Some("") => None,
        Some(s) => Some(decode(s)),
        None => Some(None),
    }
}

impl Deciding<'_> {
    /// Whether `r`, a reference to a row of `e`, could name no row whatever
    /// the database holds; see [Deciding::nothing].
    fn names_nothing(&mut self, e: &Entity, r: &Value) -> bool {
        let nothing = crate::crud::check_reference(self.model, e, r, "").is_err();
        self.nothing |= nothing;
        nothing
    }

    async fn check(&self, items: &[Item]) -> Result<Vec<bool>> {
        self.g
            .check(self.frame, &self.method, &self.by, items)
            .await
    }

    /// What the wall answers of the name `r`, a reference to `entity` at `at`
    /// in the request, read once in the call.
    /// The rows the past `of` (`events` or `facts`) the identifier `id`
    /// names is of, as the wall lets the caller see that past.
    async fn past_subjects(&mut self, of: &str, id: &Value) -> Result<Vec<Vec<u8>>> {
        if id.as_str().is_none_or(str::is_empty) {
            return Ok(Vec::new());
        }
        let answer = (self.send)(Call {
            entity: self.entity.clone(),
            method: "$past_subjects".into(),
            request: json!({ of: [id] }),
        })
        .await?;
        Ok(answer["subjects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().and_then(decode))
            .collect())
    }

    /// `subjects`, keys of rows of any entity, held to: a read of each as its
    /// entity's Get, a write as its Patch -- of an entity the Guard decides,
    /// refused as those are. A key of no entity's is no row to hold.
    async fn held(&mut self, subjects: Vec<Vec<u8>>, write: bool) -> Result<()> {
        let mut of: std::collections::BTreeMap<String, Vec<Value>> = Default::default();
        for k in subjects {
            let Some(entity) = self.g.0.names.entity_of(&k).map(str::to_owned) else {
                continue;
            };
            if self.g.decides(&self.method, &entity) {
                of.entry(entity)
                    .or_default()
                    .push(json!({ "id": encode(&k) }));
            }
        }
        for (entity, mut refs) in of {
            let e = self.model.entity(&entity).map_err(Fault::invalid)?;
            let verb = if write { "Patch" } else { "Get" };
            let by = std::mem::replace(&mut self.by, format!("/{entity}Service/{verb}"));
            let w = Write {
                action: write.then(Action::patch),
                ..Default::default()
            };
            let held = self.own(e, &mut refs, "", Refusal::Deny, w).await;
            self.by = by;
            held?;
        }
        Ok(())
    }

    async fn lookup(&mut self, entity: &str, r: &Value, at: &str) -> Result<Resolved> {
        let slot = (entity.to_owned(), r.to_string());
        if let Some(v) = self.names.get(&slot) {
            return Ok(v.clone());
        }
        let answer = (self.send)(Call {
            entity: self.entity.clone(),
            method: "$relation_names".into(),
            request: json!({"refs":[{"entity":entity,"ref":r,"at":at}]}),
        })
        .await?;
        let v = &answer["names"][0];
        let resolved = Resolved {
            key: v["key"].as_str().and_then(decode),
            to: None,
        };
        self.names.insert(slot, resolved.clone());
        Ok(resolved)
    }

    /// payday's `pdNamers`: what a reference by name to a row of `entity`,
    /// not the call's own, is sent on as -- its key when the wall lets the
    /// caller see it and the relations let it read it, the entity's [none]
    /// otherwise -- asked about once in the call. `None` for a reference that
    /// names nothing, which is refused as the store refuses it.
    async fn rewritten(&mut self, entity: &str, r: &Value, at: &str) -> Result<Vec<u8>> {
        let v = self.lookup(entity, r, at).await?;
        if let Some(to) = v.to {
            return Ok(to);
        }
        let domain = self.g.0.names.get(entity).map(|v| v.domain).unwrap_or(0);
        let nothing = none(domain);
        let id = v
            .key
            .as_deref()
            .and_then(|k| self.g.identifies(entity, k))
            .unwrap_or(nothing);
        let allowed = self.check(&[Item::read(entity, id)]).await?;
        let to = if id == nothing || !allowed[0] {
            nothing.to_vec()
        } else {
            v.key.clone().unwrap_or_default()
        };
        if let Some(slot) = self.names.get_mut(&(entity.to_owned(), r.to_string())) {
            slot.to = Some(to.clone());
        }
        Ok(to)
    }

    /// Resolves every name `r`, a reference to a row of `e`, carries of a row
    /// the relations decide -- a slug's tenant -- other than `r` itself, and
    /// writes each as the key it was decided as.
    fn named_within<'b>(
        &'b mut self,
        e: &'b Entity,
        r: &'b mut Value,
        at: &'b str,
    ) -> BoxFuture<'b, Result<()>> {
        Box::pin(async move {
            let Some(o) = r.as_object_mut() else {
                return Ok(());
            };
            if o.len() != 1 {
                return Ok(());
            }
            let (name, v) = o.iter_mut().next().unwrap();
            if e.fields.iter().any(|f| f.json == *name) {
                return Ok(());
            }
            let Some(idx) = e.indexes.iter().find(|i| {
                i.unique
                    && !i.hidden
                    && (i.name == *name || heck::AsLowerCamelCase(&i.name).to_string() == *name)
            }) else {
                return Ok(());
            };
            let base = if at.is_empty() {
                name.clone()
            } else {
                format!("{at}.{name}")
            };
            for n in &idx.fields {
                let Ok(f) = e.field(n) else { continue };
                if f.target.is_empty() || idx.fields.len() == 1 {
                    continue;
                }
                let Some(child) = v.get_mut(&f.json) else {
                    continue;
                };
                let path = format!("{base}.{}", f.json);
                let target = self.model.entity(&f.target).map_err(Fault::invalid)?;
                self.named(target, child, &path).await?;
            }
            Ok(())
        })
    }

    /// `r`, a reference to a row of `e` that is not the call's own: its names
    /// within resolved, and, by a name of a row the relations decide, itself
    /// rewritten to the key it was decided as.
    fn named<'b>(
        &'b mut self,
        e: &'b Entity,
        r: &'b mut Value,
        at: &'b str,
    ) -> BoxFuture<'b, Result<()>> {
        Box::pin(async move {
            if self.names_nothing(e, r) {
                return Ok(());
            }
            self.named_within(e, r, at).await?;
            if key_of(r).is_some() || !self.g.decides(&self.method, &e.name) {
                return Ok(());
            }
            let to = self.rewritten(&e.name, r, at).await?;
            *r = json!({ "id": encode(&to) });
            Ok(())
        })
    }

    /// payday's `own` over the call's own reference, at `field` of `req`.
    async fn own_ref(
        &mut self,
        e: &Entity,
        req: &mut Value,
        field: &str,
        r: Refusal,
        w: Write,
    ) -> Result<()> {
        let Some(slot) = req.get_mut(field) else {
            return Ok(());
        };
        if self.names_nothing(e, slot) {
            return Ok(());
        }
        self.named_within(e, slot, field).await?;
        let mut refs = [std::mem::take(slot)];
        self.own(e, &mut refs, field, r, w).await?;
        let [v] = refs;
        req[field] = v;
        Ok(())
    }

    /// payday's `own`: decides each row `refs` names of `e`, the call's own
    /// entity, before anything of it is read. Every key and every name is asked
    /// about in one Check whether or not a row has it, a write's `w` beside
    /// each read. A key that is no identifier is kept out unasked; a reference
    /// that names nothing is refused as the store refuses it.
    async fn own(
        &mut self,
        e: &Entity,
        refs: &mut [Value],
        at: &str,
        r: Refusal,
        w: Write,
    ) -> Result<()> {
        if !self.g.decides(&self.method, &e.name) {
            return Ok(());
        }
        let domain = self.g.0.names.get(&e.name).map(|v| v.domain).unwrap_or(0);
        let nothing = none(domain);
        // keys[i] is what refs[i] is asked about as; by_key[i] whether it
        // named its row by key; seen[i] whether the wall let the caller see a
        // row by its name.
        let mut keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(refs.len());
        let mut by_key = Vec::with_capacity(refs.len());
        let mut seen = Vec::with_capacity(refs.len());
        if refs
            .iter()
            .any(|v| crate::crud::check_reference(self.model, e, v, "").is_err())
        {
            // Refused by the store, before any row is read.
            self.nothing = true;
            return Ok(());
        }
        for v in refs.iter_mut() {
            if let Some(k) = key_of(v) {
                keys.push(k);
                by_key.push(true);
                seen.push(false);
                continue;
            }
            let found = self.lookup(&e.name, v, at).await?;
            let k = match found
                .key
                .as_deref()
                .and_then(|k| self.g.identifies(&e.name, k))
            {
                Some(_) => {
                    seen.push(true);
                    found.key.clone().unwrap()
                }
                None => {
                    seen.push(false);
                    nothing.to_vec()
                }
            };
            *v = json!({ "id": encode(&k) });
            keys.push(Some(k));
            by_key.push(false);
        }
        // One Check: each identifier's read, and a write's beside it.
        let mut items = Vec::new();
        let mut asked: Vec<Option<(usize, Option<usize>)>> = Vec::with_capacity(keys.len());
        for k in &keys {
            let Some(id) = k.as_deref().and_then(|k| self.g.identifies(&e.name, k)) else {
                // No identifier of the entity's: left out of the call, and the
                // store answers it as a key nobody has, or a malformed one.
                if let Some(k) = k.as_deref().filter(|k| k.len() == 16) {
                    self.verdict.exclude(&e.name, k);
                }
                asked.push(None);
                continue;
            };
            items.push(Item::read(&e.name, id));
            let read = items.len() - 1;
            let write = w.action.as_ref().map(|a| {
                items.push(Item {
                    action: a.clone(),
                    entity: e.name.clone(),
                    kind: String::new(),
                    object: id,
                    edges: w.edges.clone(),
                    cleared: w.cleared.clone(),
                });
                items.len() - 1
            });
            asked.push(Some((read, write)));
        }
        let allowed = if items.is_empty() {
            Vec::new()
        } else {
            self.check(&items).await?
        };
        let refused = |i: usize| asked[i].is_some_and(|(read, _)| !allowed[read]);
        for i in 0..keys.len() {
            if refused(i) {
                self.verdict.exclude(&e.name, keys[i].as_deref().unwrap());
            }
        }
        if r == Refusal::Deny {
            for i in 0..keys.len() {
                // By key, the engine's word alone: the row was not looked for.
                // By name, only of a row the wall let the caller see.
                if refused(i) && (by_key[i] || seen[i]) {
                    return Err(Guard::unread());
                }
            }
        }
        for i in 0..keys.len() {
            let Some((read, Some(write))) = asked[i] else {
                continue;
            };
            let k = keys[i].as_deref().unwrap();
            if !allowed[read] || allowed[write] || k == nothing {
                continue;
            }
            // A write refused of a row the caller may read is PermissionDenied
            // only when the caller can see the row; any other is kept out of
            // the call, and answered as a row behind the wall.
            if !seen[i] {
                let found = self.lookup(&e.name, &json!({"id": encode(k)}), at).await?;
                if found.key.is_none() {
                    self.verdict.exclude(&e.name, k);
                    continue;
                }
            }
            let item = &items[write];
            return Err(self.g.refused(self.frame, &self.method, &self.by, item));
        }
        for (i, v) in refs.iter_mut().enumerate() {
            if !by_key[i] && (refused(i) || keys[i].as_deref() == Some(&nothing[..])) {
                *v = json!({ "id": encode(&nothing) });
            }
        }
        Ok(())
    }

    /// The edges a Patch or an Add request sets of `e`, and the fields of
    /// those a Patch clears, after the names of their targets were decided;
    /// each target read as the gate reads it first.
    async fn write_edges(
        &mut self,
        e: &Entity,
        req: &mut Value,
    ) -> Result<(Vec<Link>, Vec<String>)> {
        let mut edges = Vec::new();
        let mut cleared = Vec::new();
        for edge in self.g.0.names.edges(&e.name).to_vec() {
            let Ok(f) = e.field(&edge.field) else {
                continue;
            };
            if req[format!("{}Null", f.json)] == true {
                cleared.push(edge.field.clone());
                continue;
            }
            let Some(r) = req.get_mut(&f.json).filter(|v| v.is_object()) else {
                continue;
            };
            let target = self.model.entity(&edge.entity).map_err(Fault::invalid)?;
            let by_key = key_of(r);
            match &by_key {
                Some(Some(k)) => self.edge_target(&edge.entity, k).await?,
                Some(None) => {}
                None => self.edge_named(target, r, &f.json).await?,
            }
            if self.nothing {
                // The store refuses the write for it, as the gate reads it
                // before the edges after it and the write itself.
                break;
            }
            let object = key_of(r)
                .flatten()
                .and_then(|k| self.g.identifies(&edge.entity, &k))
                .unwrap_or_default();
            edges.push(Link {
                field: edge.field.clone(),
                entity: edge.entity.clone(),
                kind: String::new(),
                object,
            });
        }
        Ok((edges, cleared))
    }

    /// The target of an edge a write sets by key, read as the gate reads it:
    /// refused, the write is PermissionDenied whether or not the row is there.
    /// A key that is no identifier of the target's is kept out of the call.
    async fn edge_target(&mut self, entity: &str, key: &[u8]) -> Result<()> {
        if !self.g.decides(&self.method, entity) {
            return Ok(());
        }
        let Some(id) = self.g.identifies(entity, key) else {
            if key.len() == 16 {
                self.verdict.exclude(entity, key);
            }
            return Ok(());
        };
        let by = std::mem::replace(&mut self.by, format!("/{entity}Service/Get"));
        let allowed = self.check(&[Item::read(entity, id)]).await;
        self.by = by;
        if !allowed?[0] {
            self.verdict.exclude(entity, key);
            return Err(Guard::unread());
        }
        Ok(())
    }

    /// The target of an edge a write sets by name: resolved once, asked about
    /// once (where payday asks twice, at the gate and below it), and refused
    /// PermissionDenied when the wall lets the caller see the row and the
    /// relations do not let it read it; sent on as its key, or as the
    /// entity's [none] when nobody the caller can see has the name.
    async fn edge_named(&mut self, e: &Entity, r: &mut Value, at: &str) -> Result<()> {
        if self.names_nothing(e, r) {
            return Ok(());
        }
        self.named_within(e, r, at).await?;
        if !self.g.decides(&self.method, &e.name) {
            return Ok(());
        }
        let found = self.lookup(&e.name, r, at).await?;
        let to = self.rewritten(&e.name, r, at).await?;
        let visible = found
            .key
            .as_deref()
            .is_some_and(|k| self.g.identifies(&e.name, k).is_some());
        if visible && found.key.as_deref() != Some(&to[..]) {
            if let Some(k) = &found.key {
                self.verdict.exclude(&e.name, k);
            }
            return Err(Guard::unread());
        }
        *r = json!({ "id": encode(&to) });
        Ok(())
    }

    /// payday's `adds`: each item's names decided, and, of an entity the
    /// relations decide, every item asked about in one Check as an Add of the
    /// key it supplies, or of [none], with the edges it sets. The row an Add
    /// makes is not asked a read of: it did not exist a moment ago.
    async fn adds(&mut self, e: &Entity, items: &mut [Value], many: bool) -> Result<()> {
        let mut asked = Vec::with_capacity(items.len());
        for (i, v) in items.iter_mut().enumerate() {
            let (edges, _) = self
                .write_edges(e, v)
                .await
                .map_err(|f| Transaction::item_error(f, i, many))?;
            if self.nothing {
                return Ok(());
            }
            asked.push(edges);
        }
        if !self.g.decides(&self.method, &e.name) {
            return Ok(());
        }
        let domain = self.g.0.names.get(&e.name).map(|v| v.domain).unwrap_or(0);
        let items: Vec<Item> = items
            .iter()
            .zip(asked)
            .map(|(v, edges)| Item {
                action: Action::add(),
                entity: e.name.clone(),
                kind: String::new(),
                object: v["id"]
                    .as_str()
                    .and_then(decode)
                    .and_then(|k| self.g.identifies(&e.name, &k))
                    .unwrap_or(none(domain)),
                edges,
                cleared: Vec::new(),
            })
            .collect();
        let allowed = self.check(&items).await?;
        if let Some(i) = allowed.iter().position(|v| !v) {
            let f = self
                .g
                .refused(self.frame, &self.method, &self.by, &items[i]);
            return Err(Transaction::item_error(f, i, many));
        }
        Ok(())
    }

    /// payday's `decideList`: the names its filters carry decided, the rows
    /// its `ref` filters name asked about in one Check and kept out when
    /// refused, and, for a list that does not name its rows, what the Lister
    /// says the caller may read. A request the List refuses for its number of
    /// filters is sent on as it is.
    async fn list(&mut self, e: &Entity, req: &mut Value, open_asks: bool) -> Result<()> {
        let Some(fs) = req["filters"].as_array_mut() else {
            if open_asks {
                return self.limit(e).await;
            }
            return Ok(());
        };
        if fs.len() > crate::MOST_FILTERS {
            // Refused by the store, before any row is read.
            self.nothing = true;
            return Ok(());
        }
        let mut open = fs.is_empty();
        let mut refs = Vec::new();
        for (i, f) in fs.iter_mut().enumerate() {
            let Some(o) = f.as_object_mut() else {
                open = true;
                continue;
            };
            for (k, v) in o.iter_mut() {
                if k == "ref" {
                    continue;
                }
                let Some(field) = e
                    .fields
                    .iter()
                    .find(|f| f.json == *k && !f.target.is_empty())
                else {
                    continue;
                };
                let target = self.model.entity(&field.target).map_err(Fault::invalid)?;
                let at = format!("filters[{i}].{k}");
                self.named(target, v, &at).await?;
                if self.nothing {
                    return Ok(());
                }
            }
            match o.get_mut("ref") {
                Some(r) => {
                    if self.names_nothing(e, r) {
                        return Ok(());
                    }
                    let at = format!("filters[{i}].ref");
                    self.named_within(e, r, &at).await?;
                    refs.push((i, std::mem::take(r)));
                }
                None => open = true,
            }
        }
        if !refs.is_empty() {
            let mut vs: Vec<Value> = refs.iter_mut().map(|(_, v)| std::mem::take(v)).collect();
            self.own(e, &mut vs, "", Refusal::Leave, Write::default())
                .await?;
            for ((i, _), v) in refs.into_iter().zip(vs) {
                fs[i]["ref"] = v;
            }
        }
        if open && open_asks {
            self.limit(e).await?;
        }
        Ok(())
    }

    /// payday's `pdLimit`: the call narrowed to the rows of `e` the Lister says
    /// the caller may read, asked once for the call.
    async fn limit(&mut self, e: &Entity) -> Result<()> {
        if self.verdict.limited(&e.name) {
            return Ok(());
        }
        match self
            .g
            .readable(self.frame, &self.method, &self.by, &e.name)
            .await?
        {
            Readable::All => {}
            Readable::Ids(ids) => self.verdict.limit(&e.name, ids.iter().map(|v| &v[..])),
        }
        Ok(())
    }

    /// A Watch opened: each row its filters name decided as its Get decides
    /// one, a refused read PermissionDenied. False when the store refuses the
    /// call by validation, at a filter nothing is asked of from there on: the
    /// refusal is the filter's and not the caller's. The rows of the filters
    /// before it are decided and read first, as payday goes through them.
    async fn watch_open(&mut self, e: &Entity, req: &mut Value) -> Result<bool> {
        let Some(fs) = req["filters"].as_array_mut() else {
            return Ok(true);
        };
        if fs.len() > crate::MOST_FILTERS {
            // Refused by the store, before any row is read.
            self.nothing = true;
            return Ok(false);
        }
        for (i, f) in fs.iter_mut().enumerate() {
            if !crate::watch::takes(e, f)
                || crate::crud::check_reference(self.model, e, &f["ref"], "").is_err()
            {
                self.nothing = i == 0;
                return Ok(false);
            }
            let r = &mut f["ref"];
            let at = format!("filters[{i}].ref");
            self.named_within(e, r, &at).await?;
            let mut v = [std::mem::take(r)];
            self.own(e, &mut v, &at, Refusal::Deny, Write::default())
                .await?;
            let [v] = v;
            *r = v;
        }
        Ok(true)
    }
}
