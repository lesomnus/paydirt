//! Ask an external relationship engine -- SpiceDB, OpenFGA, anything
//! Zanzibar-shaped -- whether the caller may do an action to an object: payday's
//! `relation` package.
//!
//! An adapter implements [Checker], and, when its engine can say which objects
//! of an entity a caller may read, answers [Checker::lister] with a [Lister].
//! What the request side asks through is a [Guard], made once from the adapter,
//! its [Options] and the app's name table ([Names]), which is read from the
//! app's model and policies: nothing about relations is generated per entity.
//!
//! The Guard is asked above the store, where every generated operation and
//! every operation an app's own RPC makes is dispatched; the store resolves
//! names under the caller's scope (the wall alone) and applies what the Guard
//! decided as a predicate. The engine is never called from the store: a store
//! call is synchronous, and in a browser it runs in a Worker of its own.
//!
//! What a Guard answers is payday's contract, word for word where a caller
//! reads it:
//!
//! - A failure is not an answer. Any error a Checker or a Lister returns, and
//!   a panic, is `Unavailable`; a slow one `DeadlineExceeded`; a Guard with
//!   every slot taken `Unavailable` too; an answer of the wrong length
//!   `Unavailable` rather than a yes for the items it left out.
//! - Items of entities [Options::entities] does not select, and calls whose
//!   outer method [Options::skip] says yes to, are allowed without asking.
//! - One question asked twice in a call -- the same action, object, edges set
//!   and edges cleared -- is put to the Checker once.
//! - The frame the adapter is handed is a copy with the secret fields of the
//!   caller's rows removed.
//!
//! A timed-out Checker is dropped, which is how a Rust future is cancelled:
//! its slot is free again at once. An adapter whose client does its work on a
//! task of its own (a gRPC call already sent) answers into nothing once
//! dropped, as payday's abandoned goroutine does.
mod bound;
mod call;
mod names;
mod packets;
mod resolve;
#[cfg(feature = "relations-spicedb")]
pub mod spicedb;
mod verdict;

pub use bound::Sleep;
pub use call::{DECIDED, Decided, OPENED, Reach, UNDECIDED, UNHELD_CALLS};
pub use names::{Edge, Name, Names};
pub use packets::{GUARDED_PACKETS, GUARDS_OWN_READS, NOT_SENT, UNGUARDED_PACKETS, sendable};
pub use verdict::Verdict;

use crate::{Fault, Frame, Result};
use bound::Bound;
use futures_util::future::BoxFuture;
use paydirt::refusal::Reason;
use std::{collections::HashMap, sync::Arc, time::Duration};

/// An identifier: 16 bytes, a payday UUIDv8 whose ninth byte is its domain.
pub type Id = [u8; 16];

/// The identifier of no row of `domain` (payday's `pdid.None`): what a name
/// of no row the caller can see is asked about as, and sent on as.
pub fn none(domain: u8) -> Id {
    let mut v = [0; 16];
    v[6] = 0x80;
    v[8] = 0x80;
    v[9] = domain;
    v
}

/// What is done to an object. Open: payday asks the four below, and an
/// adapter answers an action it does not know with no.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Action(pub String);
impl Action {
    pub fn read() -> Self {
        Self("read".into())
    }
    pub fn add() -> Self {
        Self("add".into())
    }
    pub fn patch() -> Self {
        Self("patch".into())
    }
    pub fn erase() -> Self {
        Self("erase".into())
    }
    pub fn is_read(&self) -> bool {
        self.0 == "read"
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One object a call touches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub action: Action,
    /// The full name of the object's message, such as `app.Robot`.
    pub entity: String,
    /// The object's type as the engine is told it, from [Names]. The Guard
    /// sets it; what a caller puts here is replaced.
    pub kind: String,
    /// The identifier of the object: for an Add, the one the caller supplied,
    /// or the entity's [none] when the server will mint one.
    pub object: Id,
    /// For a write, the edges its request sets, in the order of the entity's
    /// edges; empty for a read and an Erase.
    pub edges: Vec<Link>,
    /// For a Patch or an Apply, the fields of the edges its request clears, in
    /// the order of the entity's edges. An edge is here or in `edges`, never
    /// both: one set and cleared in one request is cleared, as it is written.
    pub cleared: Vec<String>,
}
impl Item {
    /// A read of `object`, a row of `entity`.
    pub fn read(entity: &str, object: Id) -> Self {
        Self {
            action: Action::read(),
            entity: entity.into(),
            kind: String::new(),
            object,
            edges: Vec::new(),
            cleared: Vec::new(),
        }
    }
}

/// One edge a write sets: the relation the new or moved object will have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    /// The edge's proto field name, which is the relation's name (`cell`).
    pub field: String,
    /// The full name of the message the edge points at, and its type.
    pub entity: String,
    pub kind: String,
    /// The row the edge points at. Two values are no row, and an adapter reads
    /// each as "not a parent this caller may put anything under": all zeroes,
    /// for a reference nothing resolved or that names nothing, and the target
    /// entity's [none], for a name of no row the caller can see.
    pub object: Id,
}

/// One call's every object, asked at once.
#[derive(Clone, Debug)]
pub struct Query {
    /// The verified caller: a copy, with its rows' secrets removed.
    pub frame: Frame,
    /// The outer RPC (`/app.RobotService/Move`): the one the server
    /// dispatched, or `by` when there was none.
    pub method: String,
    /// The generated operation that reads or writes the objects
    /// (`/app.RobotService/Patch`).
    pub by: String,
    pub items: Vec<Item>,
}

/// What a [Lister] is asked: which objects of one entity.
#[derive(Clone, Debug)]
pub struct Listing {
    pub frame: Frame,
    pub method: String,
    pub by: String,
    pub entity: String,
    pub kind: String,
    /// The domain the entity's identifiers carry.
    pub domain: u8,
    /// How many identifiers the Guard takes before it refuses the list. A
    /// Lister need not read past one more than this, and must never answer a
    /// list it cut short as if it were whole.
    pub most: usize,
}

/// What a [Lister] answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Readable {
    /// Every object of the entity.
    All,
    /// These, and no other; empty is none.
    Ids(Vec<Id>),
}

/// Why a Checker or a Lister could not say. Whatever it holds, the call is
/// refused `Unavailable` and its text is not logged nor told.
#[derive(Debug)]
pub struct Failed(pub String);
impl<E: std::fmt::Display> From<E> for Failed {
    fn from(e: E) -> Self {
        Self(e.to_string())
    }
}

/// Answers whether each item of a query is allowed.
///
/// It gets no more methods: apps and adapters implement it, and a method added
/// breaks every one of them. A new capability is a trait of its own.
pub trait Checker: Send + Sync + 'static {
    /// `allowed[i]` for `q.items[i]`. An error means it could not say.
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, std::result::Result<Vec<bool>, Failed>>;
    /// The same adapter as a [Lister], when its engine can list.
    fn lister(&self) -> Option<&dyn Lister> {
        None
    }
}

/// Which objects of an entity a caller may read -- SpiceDB's
/// `LookupResources`, OpenFGA's `ListObjects`. It answers only objects a read
/// check would allow, in the spelling the check asks about.
pub trait Lister: Send + Sync {
    fn readable<'a>(
        &'a self,
        q: &'a Listing,
    ) -> BoxFuture<'a, std::result::Result<Readable, Failed>>;
}

/// Which outer methods are not asked about.
pub type Skip = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Configured once, on the Guard reads and writes are both asked through.
#[derive(Clone)]
pub struct Options {
    /// Which entities are asked about, as admission's patterns: `app.Robot`,
    /// `app.*`, `*.*`. Required; a pattern that selects nothing is refused.
    pub entities: Vec<String>,
    /// Defaults to two seconds.
    pub timeout: Duration,
    /// Calls to the Checker outstanding at once; 32 by default. The resource
    /// stream has as many again, of its own, and waits for one.
    pub limit: usize,
    /// How many identifiers a Lister may answer before a list is refused
    /// `FailedPrecondition`; 5000 by default.
    pub most: usize,
    /// Says which calls are not asked about, by the outer method. A call it
    /// says yes to has the relations off entirely: its reads and writes are
    /// not asked about and the names in it are not resolved by them.
    pub skip: Option<Skip>,
    /// What the Guard waits with. Native builds with the `relations` feature
    /// default to tokio's timer; a browser build hands its own.
    pub sleep: Option<Sleep>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            entities: Vec::new(),
            timeout: Duration::ZERO,
            limit: 0,
            most: 0,
            skip: None,
            sleep: None,
        }
    }
}

/// [Options::most] when it is not set.
pub const DEFAULT_MOST: usize = 5000;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_LIMIT: usize = 32;

/// What a read the relations refuse is answered with, every row alike.
pub const UNREAD: &str = "relations: this caller may not read this";
/// What a write the relations refuse is answered with, every row alike.
pub const REFUSED: &str = "relations: this caller may not make this write";
/// What a call of a kind the relations hold no decision of is answered with,
/// where a Guard decides its entity.
pub const UNHELD: &str = "relations: the relations decide no call of this kind";
/// What a call the store was to refuse by validation is answered with when
/// it reaches a row instead.
pub const UNDECIDED_ROW: &str = "relations: this call was not decided";

/// What generated paths ask through. Cheap to clone; may be called
/// concurrently.
#[derive(Clone)]
pub struct Guard(Arc<Inner>);
struct Inner {
    checker: Arc<dyn Checker>,
    entities: std::collections::BTreeSet<String>,
    skip: Option<Skip>,
    most: usize,
    names: Names,
    bound: Bound,
    stream: Bound,
}

impl Guard {
    /// The Guard of `checker` over the app's `names`.
    pub fn new(checker: Arc<dyn Checker>, o: Options, names: Names) -> Result<Self> {
        let timeout = if o.timeout.is_zero() {
            DEFAULT_TIMEOUT
        } else {
            o.timeout
        };
        let limit = if o.limit == 0 { DEFAULT_LIMIT } else { o.limit };
        let most = if o.most == 0 { DEFAULT_MOST } else { o.most };
        let sleep = match o.sleep {
            Some(v) => v,
            None => bound::default_sleep().ok_or_else(|| {
                Fault::invalid(
                    "relation: no timer; give Options.sleep, or build with the relations feature",
                )
            })?,
        };
        let entities = names.select(&o.entities)?;
        Ok(Self(Arc::new(Inner {
            checker,
            entities,
            skip: o.skip,
            most,
            names,
            bound: Bound::new(timeout, limit, sleep.clone()),
            stream: Bound::new(timeout, limit, sleep),
        })))
    }

    pub fn names(&self) -> &Names {
        &self.0.names
    }

    /// Whether a call whose outer method is `method` is skipped.
    pub fn skips(&self, method: &str) -> bool {
        self.0.skip.as_ref().is_some_and(|f| f(method))
    }

    /// Whether a call of outer method `method` is asked about rows of `entity`:
    /// the entity is selected and the call is not skipped.
    pub fn decides(&self, method: &str, entity: &str) -> bool {
        self.0.entities.contains(entity) && !self.skips(method)
    }

    /// Whether `entity` is selected, whatever the method.
    pub fn selects(&self, entity: &str) -> bool {
        self.0.entities.contains(entity)
    }

    /// The identifier `key` is, as an object of `entity`: a payday identifier
    /// of that entity's domain. Any other key names nothing an engine can be
    /// asked about, and what cannot be named to it is not shown.
    pub fn identifies(&self, entity: &str, key: &[u8]) -> Option<Id> {
        let domain = self.0.names.get(entity)?.domain;
        paydirt::has_domain(key, domain)
            .then(|| key.try_into().ok())
            .flatten()
    }

    /// `allowed[i]` for `items[i]`, asking the Checker about those it asks
    /// about at most once, in one call. `method` is the outer method, or empty
    /// for a call with none (then `by` is it).
    pub async fn check(
        &self,
        frame: Option<&Frame>,
        method: &str,
        by: &str,
        items: &[Item],
    ) -> Result<Vec<bool>> {
        self.ask(&self.0.bound, false, frame, method, by, items)
            .await
    }

    /// [Guard::check] for the resource stream: on slots of its own, waiting
    /// for one up to the timeout rather than failing at once. Past that it is
    /// `Unavailable` in the words a busy Check has.
    pub async fn streamed(
        &self,
        frame: Option<&Frame>,
        method: &str,
        by: &str,
        items: &[Item],
    ) -> Result<Vec<bool>> {
        self.ask(&self.0.stream, true, frame, method, by, items)
            .await
    }

    async fn ask(
        &self,
        bound: &Bound,
        wait: bool,
        frame: Option<&Frame>,
        method: &str,
        by: &str,
        items: &[Item],
    ) -> Result<Vec<bool>> {
        let method = if method.is_empty() { by } else { method };
        let mut allowed = vec![true; items.len()];
        if self.skips(method) {
            return Ok(allowed);
        }
        // at[i] is which asked item answers items[i]. An item is the same
        // question as another only when its edges and what it clears are too:
        // every row an AddMany mints is asked about as one object, None, and
        // each under a parent of its own.
        let mut at = vec![usize::MAX; items.len()];
        let mut asked: Vec<Item> = Vec::new();
        let mut index: HashMap<(String, Id, Vec<(String, String, Id)>, Vec<String>), usize> =
            HashMap::new();
        for (i, v) in items.iter().enumerate() {
            if !self.0.entities.contains(&v.entity) {
                continue;
            }
            let key = if v.action.is_read() {
                (v.action.0.clone(), v.object, Vec::new(), Vec::new())
            } else {
                (
                    v.action.0.clone(),
                    v.object,
                    v.edges
                        .iter()
                        .map(|l| (l.field.clone(), l.entity.clone(), l.object))
                        .collect(),
                    v.cleared.clone(),
                )
            };
            let j = *index.entry(key).or_insert_with(|| {
                let mut v = v.clone();
                v.kind = self.0.names.kind(&v.entity).unwrap_or_default().into();
                if v.action.is_read() {
                    // A read sets nothing and clears nothing.
                    v.edges.clear();
                    v.cleared.clear();
                } else {
                    for l in &mut v.edges {
                        l.kind = self.0.names.kind(&l.entity).unwrap_or_default().into();
                    }
                }
                asked.push(v);
                asked.len() - 1
            });
            at[i] = j;
        }
        if asked.is_empty() {
            return Ok(allowed);
        }
        let result = async {
            let Some(frame) = somebody(frame) else {
                return Err(Fault::unauthenticated(
                    "relation check requires an authenticated frame",
                ));
            };
            let q = Query {
                frame: self.0.names.principal(frame),
                method: method.into(),
                by: by.into(),
                items: asked,
            };
            let n = q.items.len();
            let checker = self.0.checker.clone();
            let answer = bound
                .run(wait, async move { checker.check(&q).await })
                .await?;
            if answer.len() != n {
                // Read as a yes for what it left out, a short answer would let
                // through what the engine was never asked to allow.
                return Err(Fault::unavailable(bound::FAILED));
            }
            Ok(answer)
        }
        .await;
        let answer = match result {
            Ok(v) => v,
            Err(e) => {
                log_failure(
                    "relation check failed",
                    frame,
                    method,
                    by,
                    &[("items", n_of(&at))],
                    &e,
                );
                return Err(e);
            }
        };
        for (i, j) in at.into_iter().enumerate() {
            if j != usize::MAX {
                allowed[i] = answer[j];
            }
        }
        Ok(allowed)
    }

    /// Which objects of `entity` the caller may read, asked of the Lister
    /// inside the protections a Check is asked inside. An entity not asked
    /// about, and a skipped call, are [Readable::All] without asking.
    ///
    /// With no Lister it is `Unimplemented`, the same for every caller: a
    /// list that names none of its rows cannot be narrowed without reading
    /// what it must not. More identifiers than [Options::most] is
    /// `FailedPrecondition`, counted before anything is left out.
    pub async fn readable(
        &self,
        frame: Option<&Frame>,
        method: &str,
        by: &str,
        entity: &str,
    ) -> Result<Readable> {
        let method = if method.is_empty() { by } else { method };
        if !self.decides(method, entity) {
            return Ok(Readable::All);
        }
        if self.0.checker.lister().is_none() {
            return Err(Fault::unsupported(format!(
                "relations: a list of {entity} that names no rows needs a relation.Lister to narrow it; name the rows by ref, or narrow the list by a set or a scope and Skip {method}"
            )));
        }
        let result = async {
            let Some(frame) = somebody(frame) else {
                return Err(Fault::unauthenticated(
                    "relation check requires an authenticated frame",
                ));
            };
            let q = Listing {
                frame: self.0.names.principal(frame),
                method: method.into(),
                by: by.into(),
                entity: entity.into(),
                kind: self.0.names.kind(entity).unwrap_or_default().into(),
                domain: self.0.names.get(entity).map(|v| v.domain).unwrap_or_default(),
                most: self.0.most,
            };
            let checker = self.0.checker.clone();
            let got = self
                .0
                .bound
                .run(false, async move {
                    match checker.lister() {
                        Some(l) => l.readable(&q).await,
                        None => Err(Failed("no lister".into())),
                    }
                })
                .await?;
            let Readable::Ids(ids) = got else {
                return Ok(Readable::All);
            };
            if ids.len() > self.0.most {
                return Err(Fault::refused(Reason::TooManyReadable, format!(
                    "relations: this caller may read more than {} of {entity}, more than a list can be narrowed to by identifier; narrow it by a set or a scope",
                    self.0.most
                )));
            }
            // An identifier the Guard could not name to the engine could not
            // have been asked about, and is not one it answers for.
            Ok(Readable::Ids(
                ids.into_iter()
                    .filter(|v| self.identifies(entity, v).is_some())
                    .collect(),
            ))
        }
        .await;
        result.inspect_err(|e| {
            log_failure(
                "relation listing failed",
                frame,
                method,
                by,
                &[("entity", entity.into())],
                e,
            )
        })
    }

    /// The answer to a read the relations refused: `PermissionDenied`, in one
    /// fixed message that names nothing of what was asked about. Not logged:
    /// refusing what a caller may not see is the ordinary outcome of a read.
    pub fn unread() -> Fault {
        Fault::denied(UNREAD)
    }

    /// Whether `f` is [Guard::unread]'s answer exactly -- not the same words
    /// with an AddMany item's prefix.
    pub fn is_unread(f: &Fault) -> bool {
        f.code == "permission_denied" && f.message == UNREAD
    }

    /// The answer to a write the relations refused, `v`: `PermissionDenied`,
    /// in one fixed message, logged at Warn with the entity, the object and the
    /// action. Answered only for a write the caller is told was refused.
    pub fn refused(&self, frame: Option<&Frame>, method: &str, by: &str, v: &Item) -> Fault {
        let method = if method.is_empty() { by } else { method };
        paydirt::log::say(&format!(
            "level=WARN msg=\"relation refused\" method={method} operation={by} entity={} object={} action={}{}",
            v.entity,
            paydirt::format_id(&v.object).unwrap_or_default(),
            v.action.0,
            parties(frame)
        ));
        Fault::denied(REFUSED)
    }
}

/// The frame the engine may be asked about: a caller's. Relations are of
/// somebody, so nobody's frame -- a caller with no credential, served a public
/// read -- is none: what the relations decide is `Unauthenticated` to it, as
/// to a call with no frame, and the engine is not asked.
fn somebody(frame: Option<&Frame>) -> Option<&Frame> {
    frame.filter(|f| !f.is_nobody())
}

fn n_of(at: &[usize]) -> String {
    let mut v: Vec<_> = at.iter().filter(|j| **j != usize::MAX).collect();
    v.sort();
    v.dedup();
    v.len().to_string()
}

fn parties(frame: Option<&Frame>) -> String {
    let Some(f) = frame else {
        return String::new();
    };
    let mut out = String::new();
    if let Some(a) = f.actor.as_deref().and_then(paydirt::format_id) {
        out += &format!(" actor={a}");
    }
    if let Some(c) = f.caller.as_deref().and_then(paydirt::format_id) {
        out += &format!(" caller={c}");
    }
    out
}

/// A failure is logged at Warn with the method, the operation, the caller and
/// the code; never a Checker's error text, a request value or a row.
fn log_failure(
    msg: &str,
    frame: Option<&Frame>,
    method: &str,
    by: &str,
    extra: &[(&str, String)],
    e: &Fault,
) {
    let extra: String = extra.iter().map(|(k, v)| format!(" {k}={v}")).collect();
    paydirt::log::say(&format!(
        "level=WARN msg=\"{msg}\" method={method} operation={by}{}{extra} code={}",
        parties(frame),
        e.code
    ));
}

#[cfg(test)]
mod tests;
