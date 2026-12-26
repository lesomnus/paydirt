//! What an engine is handed and answers (docs/guide/search.md §5), the queue
//! an engine's index is kept from (§12), and the rows a document is made of
//! again (§13), as payday's `search` package says them.
//!
//! Every time here is microseconds since the Unix epoch, UTC; `0` is none.
use super::{Line, Mode, Names};
use futures_util::future::BoxFuture;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, RwLock},
};

/// A row's key, or a tenant's; all zeros is none.
pub type Id = [u8; 16];

/// What an engine answers, later.
pub type Answer<'a, T> = BoxFuture<'a, Result<T, Error>>;

/// Why an engine did not do what it was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// It has no index to answer from or to count: none was made yet, or it
    /// was removed.
    NoIndex,
    /// It cannot do what it was asked, and never will: an ability it lacks.
    Unsupported(String),
    /// Anything else, said as it was.
    Failed(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoIndex => f.write_str("search: the engine has no index yet"),
            Self::Unsupported(why) => write!(f, "search: the engine cannot do this: {why}"),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl From<Error> for String {
    fn from(e: Error) -> Self {
        e.to_string()
    }
}

/// A search engine. Each method answers later; what it may also do is said
/// by the abilities below, each `None` where it has none.
///
/// A write is idempotent and ordered by version: a document of a version
/// older than the one held is dropped, and of the same version replaces it.
pub trait Engine: Send + Sync {
    /// Puts and removes documents, in order. Each op is whole: a later op of
    /// the same row is the one that holds.
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()>;
    /// Finds what `query` asks: at most `query.limit` candidates, the best
    /// first, and whether there may be more.
    fn find<'a>(&'a self, query: &'a Query) -> Answer<'a, Found>;
    /// Removes every document of a tenant at once.
    fn tenant_remover(&self) -> Option<&dyn TenantRemover> {
        None
    }
    /// Makes its index again beside the one that answers.
    fn reindexer(&self) -> Option<&dyn Reindexer> {
        None
    }
    /// Says how many documents of each type it holds.
    fn counter(&self) -> Option<&dyn Counter> {
        None
    }
    /// Removes every index this deployment made in it.
    fn index_remover(&self) -> Option<&dyn IndexRemover> {
        None
    }
}

/// Every document of one tenant removed at once (§13, a whole tenant).
pub trait TenantRemover: Send + Sync {
    fn remove_tenant(&self, tenant: Id) -> Answer<'_, ()>;
}

/// An index made again beside the one that answers, and swapped in (§14).
pub trait Reindexer: Send + Sync {
    /// Which index answers, of what shape, and whether another is being
    /// filled beside it.
    fn index_state(&self) -> Answer<'_, IndexState>;
    /// Begins a new index of `shape` beside the one that answers. From now
    /// until it is swapped in or abandoned, every [`Engine::write`] is
    /// written to both. A new Begin abandons a fill left before it.
    fn begin<'a>(&'a self, shape: &'a str) -> Answer<'a, Box<dyn Fill>>;
}

/// A new index being filled.
pub trait Fill: Send + Sync {
    /// Writes documents to the new index alone, as [`Engine::write`] does.
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()>;
    /// Makes the new index the one that answers, and removes the old.
    fn swap(&self) -> Answer<'_, ()>;
    /// Removes the new index; the old one answers as before.
    fn abandon(&self) -> Answer<'_, ()>;
}

/// How many documents of each type the index that answers holds; an engine
/// with none answers [`Error::NoIndex`].
pub trait Counter: Send + Sync {
    fn count(&self) -> Answer<'_, BTreeMap<String, usize>>;
}

/// Every index this deployment made, removed (§14, taking search out).
pub trait IndexRemover: Send + Sync {
    fn remove_indexes(&self) -> Answer<'_, ()>;
}

/// Which index an engine answers from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexState {
    pub exists: bool,
    /// The shape it was made for: [`shape_of`] when it was begun.
    pub shape: String,
    /// Another index is being filled beside it.
    pub filling: bool,
}

/// A row's document: its type, its key, its tenant, its version, and the
/// lines it is found by.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Doc {
    /// The type ([`super::Name::kind`]).
    pub kind: String,
    pub id: Id,
    /// All zeros for a type in no tenant.
    pub tenant: Id,
    /// Microseconds; what orders two writes of the row.
    pub version: i64,
    pub lines: Vec<Line>,
}

/// A document put, or removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    /// For a removal, only its type, its key and its version.
    pub doc: Doc,
    pub remove: bool,
}

impl Op {
    pub fn put(doc: Doc) -> Self {
        Self { doc, remove: false }
    }
    pub fn remove(kind: &str, id: Id, version: i64) -> Self {
        Self {
            doc: Doc {
                kind: kind.into(),
                id,
                version,
                ..Default::default()
            },
            remove: true,
        }
    }
}

/// Some identifiers, or every one. The default is none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Set {
    pub all: bool,
    pub ids: Vec<Id>,
}

impl Set {
    pub fn every() -> Self {
        Self {
            all: true,
            ids: Vec::new(),
        }
    }
    pub fn only(ids: impl IntoIterator<Item = Id>) -> Self {
        Self {
            all: false,
            ids: ids.into_iter().collect(),
        }
    }
    pub fn has(&self, id: &Id) -> bool {
        self.all || self.ids.contains(id)
    }
}

/// What a search asks an engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    /// Folded.
    pub text: String,
    pub mode: Mode,
    /// A kind for each type asked about, in the order asked.
    pub kinds: Vec<Kind>,
    /// At most this many candidates.
    pub limit: usize,
}

/// One type a query asks about, and what of it the caller may be answered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Kind {
    pub kind: String,
    /// The tenants whose documents may be answered.
    pub tenants: Set,
    /// The documents that may be answered, by key.
    pub readable: Set,
    /// The fields matched.
    pub fields: Vec<i32>,
    /// For a map field, the keys matched; none is every key.
    pub keys: Vec<String>,
}

/// A row an engine answers: what a search reads back as the caller.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Candidate {
    pub kind: String,
    pub id: Id,
}

/// What [`Engine::find`] answers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Found {
    pub hits: Vec<Candidate>,
    /// Whether there may be more than were answered.
    pub more: bool,
}

/// The queue an engine's index is kept from (§12), as what takes it reads
/// it. Every time is the database's.
pub trait Queue: Send + Sync {
    /// The database's clock.
    fn now(&self) -> Result<i64, String>;
    /// At most `n` lines due at `now`: half never looked at, the least keys
    /// first, and half put off and due again, the earliest first, either
    /// taking what the other leaves ([`due_split`]); in the order of keys.
    fn due(&self, now: i64, n: usize) -> Result<Vec<Stale>, String>;
    /// Every line of a kind, in the order of keys.
    fn of_kind(&self, kind: StaleKind) -> Result<Vec<Stale>, String>;
    /// Those lines due at `until`, their count changed as `why` says.
    fn put_off(&self, ids: &[Id], until: i64, why: PutOffFor) -> Result<(), String>;
    /// Those lines taken out; how many were there.
    fn remove(&self, ids: &[Id]) -> Result<usize, String>;
    fn count(&self, now: i64) -> Result<QueueCount, String>;
    /// The one line saying a server runs with no engine, at the database's
    /// now, or moved forward to it.
    fn mark(&self) -> Result<(), String>;
    /// When that line was last moved, if it is there.
    fn marked(&self) -> Result<Option<i64>, String>;
    /// That line taken out, if it was last moved no later than `at`.
    fn unmark(&self, at: i64) -> Result<bool, String>;
}

/// How many lines a batch of `n` takes of those never looked at and of those
/// due again: half each, either taking what the other leaves.
pub fn due_split(fresh: usize, again: usize, n: usize) -> (usize, usize) {
    let (mut f, mut a) = (fresh.min(n / 2), again.min(n / 2));
    if fresh >= again {
        f = fresh.min(n - a);
        a = again.min(n - f);
    } else {
        a = again.min(n - f);
        f = fresh.min(n - a);
    }
    (f, a)
}

/// Why a line is put off, which says what becomes of its count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PutOffFor {
    /// A removal's second write: the count set back to none.
    Second,
    /// A failure: the count up by one, from none if it was below.
    Failed,
    /// A wait on a fill: the count down by one.
    Fill,
    /// Held back by what failed beside it: the count left as it is.
    Held,
}

/// What [`Queue::count`] says.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueCount {
    /// Lines due now, and the least of them by key.
    pub due: usize,
    pub oldest: Option<Stale>,
    /// Lines put off for failing, the least of them by key, and the most
    /// times one failed.
    pub put_off: usize,
    pub put_off_oldest: Option<Stale>,
    pub put_off_most: i32,
    /// Lines put off for a removal's second write.
    pub waiting: usize,
    /// Lines whose second write waits on a fill.
    pub waiting_on_fill: usize,
    /// When a server with no engine last said it runs; 0 if none has.
    pub unkept: i64,
}

/// A line of the queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stale {
    pub id: Id,
    pub kind: StaleKind,
    /// The type of the row, for a line of a row; empty otherwise.
    pub of: String,
    /// The row, or the tenant.
    pub object: Id,
    /// When it was written.
    pub at: i64,
    /// When it is next looked at; 0 as it is written.
    pub due: i64,
    /// How many times it was put off for failing; below none, how many times
    /// its second write waited on a fill.
    pub failed: i32,
}

/// What a line asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StaleKind {
    /// A row's document made again from the row.
    Row,
    /// Every document of a tenant removed.
    TenantErased,
    /// Every document of a tenant made again from its rows.
    TenantRestored,
    /// The line saying a server runs with no engine.
    Everything,
    /// A kind this build does not know.
    Unknown,
}

impl StaleKind {
    /// Its name as the queue's table holds it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Row => "SEARCH_STALE_KIND_ROW",
            Self::TenantErased => "SEARCH_STALE_KIND_TENANT_ERASED",
            Self::TenantRestored => "SEARCH_STALE_KIND_TENANT_RESTORED",
            Self::Everything => "SEARCH_STALE_KIND_EVERYTHING",
            Self::Unknown => "SEARCH_STALE_KIND_UNSPECIFIED",
        }
    }
    pub fn of(name: &str) -> Self {
        match name {
            "SEARCH_STALE_KIND_ROW" | "1" => Self::Row,
            "SEARCH_STALE_KIND_TENANT_ERASED" | "2" => Self::TenantErased,
            "SEARCH_STALE_KIND_TENANT_RESTORED" | "3" => Self::TenantRestored,
            "SEARCH_STALE_KIND_EVERYTHING" | "4" => Self::Everything,
            _ => Self::Unknown,
        }
    }
}

impl std::fmt::Display for StaleKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Row => "row",
            Self::TenantErased => "tenant erased",
            Self::TenantRestored => "tenant restored",
            Self::Everything => "everything",
            Self::Unknown => "unknown",
        })
    }
}

/// The rows each line names, as they are now (§12): each made into its
/// document, or said erased. No wall: a line is about a row of any tenant.
pub trait Rows: Send + Sync {
    fn types(&self) -> Vec<String>;
    /// The rows of `ids` there are, erased ones too; a row gone is not.
    fn read(&self, kind: &str, ids: &[Id]) -> Result<Vec<Row>, String>;
    /// At most `n` rows of `tenant` after the key `after`, in the order of keys.
    fn tenant(&self, kind: &str, tenant: Id, after: Id, n: usize) -> Result<Vec<Row>, String>;
    /// At most `n` rows after the key `after`, in the order of keys.
    fn all(&self, kind: &str, after: Id, n: usize) -> Result<Vec<Row>, String>;
    /// How many rows of a type are not erased.
    fn count(&self, kind: &str) -> Result<usize, String>;
}

/// A row as a document: for one erased, its type, key and version alone,
/// and when it was erased.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Row {
    pub doc: Doc,
    /// 0 for a row that is not erased.
    pub erased: i64,
}

const DOC_FORMAT: &str = "1";

/// The shape of the documents `names` makes: an index made for one shape is
/// made again for another. Payday's `search.ShapeOf`, to the byte.
pub fn shape_of(names: &Names) -> String {
    let mut b = format!("payday.search.doc/{DOC_FORMAT}\n");
    for n in names.types() {
        let mut fields = n.fields.clone();
        fields.sort_by_key(|f| f.number);
        b.push_str(&n.kind);
        if !n.tenant.is_empty() {
            b.push_str(&format!(" tenant({})", n.tenant));
        }
        for f in fields {
            let kind = if f.id {
                "id"
            } else if f.map {
                "map"
            } else {
                "text"
            };
            b.push_str(&format!(" {}:{kind}", f.number));
        }
        b.push('\n');
    }
    let sum = Sha256::digest(b.as_bytes());
    format!("{DOC_FORMAT}-{}", hex::encode(&sum[..8]))
}

/// What an engine registered under a name is built from: the deployment's
/// `search.options`.
pub type Options = serde_json::Map<String, serde_json::Value>;
type Factory = dyn Fn(Options) -> BoxFuture<'static, Result<Arc<dyn Engine>, String>> + Send + Sync;
static ENGINES: LazyLock<RwLock<BTreeMap<String, Arc<Factory>>>> =
    LazyLock::new(|| RwLock::new(BTreeMap::new()));

/// Registers an engine a deployment names in `search.engine`, linked in like
/// a database driver. `build` is called once, as the server starts; one that
/// connects then may wait for its engine as `opensearch` does
/// (`paydirt::reach::reach`).
pub fn register_engine(
    name: &str,
    build: impl Fn(Options) -> BoxFuture<'static, Result<Arc<dyn Engine>, String>>
    + Send
    + Sync
    + 'static,
) -> Result<(), String> {
    if name.is_empty() {
        return Err("search: an engine is registered under a name".into());
    }
    let mut engines = ENGINES
        .write()
        .map_err(|_| "search engine registry poisoned")?;
    if engines.contains_key(name) {
        return Err(format!("search: {name:?} is registered twice"));
    }
    engines.insert(name.into(), Arc::new(build));
    Ok(())
}

/// The engines this binary has, by name.
pub fn engine_names() -> Vec<String> {
    ENGINES
        .read()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default()
}

/// The engine `name` says, built from `options`; none for no name.
pub async fn named_engine(name: &str, options: Options) -> Result<Option<Arc<dyn Engine>>, String> {
    if name.is_empty() {
        if !options.is_empty() {
            let keys: Vec<_> = options.keys().cloned().collect();
            return Err(format!(
                "search.options: says {}, and search.engine names no engine to be told them; name one, or take the options out",
                keys.join(", ")
            ));
        }
        return Ok(None);
    }
    let build = ENGINES
        .read()
        .map_err(|_| "search engine registry poisoned")?
        .get(name)
        .cloned();
    let Some(build) = build else {
        let has = engine_names();
        return Err(format!(
            "search.engine: {name:?} is not one this binary has; it has {}. An engine is linked in, like a database driver: register it with paydirt::search::register_engine",
            if has.is_empty() {
                "none".into()
            } else {
                has.join(", ")
            }
        ));
    };
    build(options)
        .await
        .map(Some)
        .map_err(|e| format!("search.engine: {name}: {e}"))
}
