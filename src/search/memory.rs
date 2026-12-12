//! An engine held in memory, for tests (docs/guide/search.md §13, testing
//! with an engine): payday's `pdtest.SearchEngine`. It answers as an engine
//! that does what [`super::Engine`] says, and is told to lie, to fail, or to
//! wait, so that what is built on an engine can be shown to hold whatever
//! one answers.
use super::{Degree, Line, Mode, engine::*, fold, id as id_text};
use futures_util::future::BoxFuture;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

/// What runs before a write, a find or a fill, and fails it when it errs.
pub type Before = Arc<dyn Fn() -> BoxFuture<'static, Result<(), Error>> + Send + Sync>;
/// What answers a find in place of the index.
pub type FindWith = Arc<dyn Fn(&Query) -> Found + Send + Sync>;

#[derive(Clone, Default)]
struct Faults {
    before: Option<Before>,
    err: Option<Error>,
    panic: Option<String>,
    delay: Duration,
}

#[derive(Clone)]
struct Held {
    doc: Doc,
    removed: bool,
}

#[derive(Clone)]
struct Index {
    made: u64,
    shape: String,
    held: BTreeMap<(String, Id), Held>,
}

impl Index {
    fn apply(&mut self, ops: &[Op]) {
        for op in ops {
            let k = (op.doc.kind.clone(), op.doc.id);
            if self
                .held
                .get(&k)
                .is_some_and(|h| op.doc.version < h.doc.version)
            {
                continue;
            }
            if op.remove {
                let tenant = self.held.get(&k).map_or([0; 16], |h| h.doc.tenant);
                let doc = Doc {
                    kind: op.doc.kind.clone(),
                    id: op.doc.id,
                    tenant,
                    version: op.doc.version,
                    lines: Vec::new(),
                };
                self.held.insert(k, Held { doc, removed: true });
                continue;
            }
            self.held.insert(
                k,
                Held {
                    doc: op.doc.clone(),
                    removed: false,
                },
            );
        }
    }
    fn docs(&self) -> Vec<Doc> {
        let mut out: Vec<_> = self
            .held
            .values()
            .filter(|h| !h.removed)
            .map(|h| h.doc.clone())
            .collect();
        out.sort_by(|a, b| a.kind.cmp(&b.kind).then(a.id.cmp(&b.id)));
        out
    }
}

#[derive(Default)]
struct State {
    answering: Option<Index>,
    filling: Option<Index>,
    made: u64,
    invented: Vec<Candidate>,
    ignore_tenants: bool,
    ignore_readable: bool,
    ignore_text: bool,
    ignore_limit: bool,
    flip_more: bool,
    find_with: Option<FindWith>,
    write: Faults,
    find: Faults,
    fill: Faults,
    ops: Vec<Op>,
    queries: Vec<Query>,
    tenants: Vec<Id>,
    begun: usize,
    misused: Vec<String>,
}

impl State {
    fn index(&mut self, shape: &str) -> Index {
        self.made += 1;
        Index {
            made: self.made,
            shape: shape.into(),
            held: BTreeMap::new(),
        }
    }
    /// The indexes a write begun now is written to.
    fn targets(&self) -> Vec<u64> {
        [&self.answering, &self.filling]
            .into_iter()
            .flatten()
            .map(|ix| ix.made)
            .collect()
    }
    fn apply(&mut self, to: &[u64], f: impl Fn(&mut Index)) {
        for ix in [&mut self.answering, &mut self.filling]
            .into_iter()
            .flatten()
        {
            if to.contains(&ix.made) {
                f(ix);
            }
        }
    }
}

/// An engine in memory, with every ability: it removes a tenant's documents,
/// makes its index again, counts, and removes its indexes. It starts with an
/// index made for the shape `""`, which answers; [`Memory::made`] says it was
/// made for another.
#[derive(Clone)]
pub struct Memory(Arc<Mutex<State>>);

impl Default for Memory {
    fn default() -> Self {
        Self::new()
    }
}

/// What the engine is told to do when it is asked to write, find or fill.
pub struct Faulting<'a> {
    engine: &'a Memory,
    which: fn(&mut State) -> &mut Faults,
}

impl<'a> Faulting<'a> {
    fn set(self, f: impl FnOnce(&mut Faults)) -> &'a Memory {
        f((self.which)(&mut self.engine.state()));
        self.engine
    }
    /// Answers `err`.
    pub fn fail(self, err: Error) -> &'a Memory {
        self.set(|v| v.err = Some(err))
    }
    /// Panics with `why`.
    pub fn panic(self, why: &str) -> &'a Memory {
        self.set(|v| v.panic = Some(why.into()))
    }
    /// Waits `d` before it answers.
    pub fn delay(self, d: Duration) -> &'a Memory {
        self.set(|v| v.delay = d)
    }
    /// Runs `f` before it answers, and answers what `f` does when it errs.
    pub fn before(self, f: Before) -> &'a Memory {
        self.set(|v| v.before = Some(f))
    }
    /// Does as it is asked again.
    pub fn heal(self) -> &'a Memory {
        self.set(|v| *v = Faults::default())
    }
}

impl Memory {
    pub fn new() -> Self {
        let mut state = State::default();
        state.answering = Some(state.index(""));
        Self(Arc::new(Mutex::new(state)))
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn misused(&self, why: String) -> Error {
        let why = format!("paydirt: the search engine was handed what no caller hands one: {why}");
        self.state().misused.push(why.clone());
        Error::Failed(why)
    }
    /// What it was handed that no caller hands an engine: a test that ends
    /// with any of it failed.
    pub fn misuses(&self) -> Vec<String> {
        self.state().misused.clone()
    }
    async fn failing(&self, which: fn(&mut State) -> &mut Faults) -> Result<(), Error> {
        let f = which(&mut self.state()).clone();
        if let Some(before) = f.before {
            before().await?;
        }
        if let Some(why) = f.panic {
            panic!("{why}");
        }
        if !f.delay.is_zero() {
            tokio::time::sleep(f.delay).await;
        }
        match f.err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Answers these before what it finds, whatever was asked.
    pub fn invent(&self, cs: impl IntoIterator<Item = Candidate>) -> &Self {
        self.state().invented.extend(cs);
        self
    }
    /// Answers documents of every tenant.
    pub fn ignore_tenants(&self) -> &Self {
        self.state().ignore_tenants = true;
        self
    }
    /// Answers documents the caller may not read.
    pub fn ignore_readable(&self) -> &Self {
        self.state().ignore_readable = true;
        self
    }
    /// Answers documents the text does not match.
    pub fn ignore_text(&self) -> &Self {
        self.state().ignore_text = true;
        self
    }
    /// Says there is more where there is none, and none where there is.
    pub fn flip_more(&self) -> &Self {
        self.state().flip_more = true;
        self
    }
    /// Answers more than the limit.
    pub fn ignore_limit(&self) -> &Self {
        self.state().ignore_limit = true;
        self
    }
    /// Answers what `f` says in place of the index.
    pub fn find_with(&self, f: FindWith) -> &Self {
        self.state().find_with = Some(f);
        self
    }
    /// Tells no lie any more.
    pub fn honest(&self) -> &Self {
        let mut s = self.state();
        s.invented.clear();
        s.ignore_tenants = false;
        s.ignore_readable = false;
        s.ignore_text = false;
        s.ignore_limit = false;
        s.flip_more = false;
        s.find_with = None;
        drop(s);
        self
    }

    pub fn on_write(&self) -> Faulting<'_> {
        Faulting {
            engine: self,
            which: |s| &mut s.write,
        }
    }
    pub fn on_find(&self) -> Faulting<'_> {
        Faulting {
            engine: self,
            which: |s| &mut s.find,
        }
    }
    pub fn on_fill(&self) -> Faulting<'_> {
        Faulting {
            engine: self,
            which: |s| &mut s.fill,
        }
    }
    /// Fails every write and find with `err`.
    pub fn fail(&self, err: Error) -> &Self {
        self.on_write().fail(err.clone());
        self.on_find().fail(err)
    }
    pub fn panic(&self, why: &str) -> &Self {
        self.on_write().panic(why);
        self.on_find().panic(why)
    }
    pub fn delay(&self, d: Duration) -> &Self {
        self.on_write().delay(d);
        self.on_find().delay(d)
    }
    pub fn before(&self, f: Before) -> &Self {
        self.on_write().before(f.clone());
        self.on_find().before(f)
    }
    /// Does as it is asked again: writes, finds and fills.
    pub fn heal(&self) -> &Self {
        self.on_write().heal();
        self.on_fill().heal();
        self.on_find().heal()
    }

    /// The tenants it was asked to remove, in order.
    pub fn removed_tenants(&self) -> Vec<Id> {
        self.state().tenants.clone()
    }
    /// The documents of the index that answers, by type and key.
    pub fn docs(&self) -> Vec<Doc> {
        self.state()
            .answering
            .as_ref()
            .map(Index::docs)
            .unwrap_or_default()
    }
    /// The documents of the index being filled, and whether one is.
    pub fn filling(&self) -> (Vec<Doc>, bool) {
        let s = self.state();
        (
            s.filling.as_ref().map(Index::docs).unwrap_or_default(),
            s.filling.is_some(),
        )
    }
    /// A document of the index that answers.
    pub fn doc(&self, kind: &str, id: Id) -> Option<Doc> {
        let s = self.state();
        let h = s.answering.as_ref()?.held.get(&(kind.to_owned(), id))?;
        (!h.removed).then(|| h.doc.clone())
    }
    /// Every document taken out of the index that answers, which stays of
    /// the shape it was.
    pub fn clear(&self) {
        let mut s = self.state();
        match &mut s.answering {
            Some(ix) => ix.held.clear(),
            None => s.answering = Some(s.index("")),
        }
    }
    /// Says the index that answers was made for `shape`.
    pub fn made(&self, shape: &str) -> &Self {
        let mut s = self.state();
        if s.answering.is_none() {
            s.answering = Some(s.index(shape));
        }
        s.answering.as_mut().unwrap().shape = shape.into();
        drop(s);
        self
    }
    /// How many fills were begun.
    pub fn begun(&self) -> usize {
        self.state().begun
    }
    /// Every op it was handed, in order.
    pub fn ops(&self) -> Vec<Op> {
        self.state().ops.clone()
    }
    pub fn queries(&self) -> Vec<Query> {
        self.state().queries.clone()
    }
    pub fn take_ops(&self) -> Vec<Op> {
        std::mem::take(&mut self.state().ops)
    }
    pub fn take_queries(&self) -> Vec<Query> {
        std::mem::take(&mut self.state().queries)
    }
    /// Forgets the ops, the queries and the tenants it was handed.
    pub fn reset(&self) {
        let mut s = self.state();
        s.ops.clear();
        s.queries.clear();
        s.tenants.clear();
    }
}

fn misused_op(op: &Op) -> Option<String> {
    let d = &op.doc;
    if d.kind.is_empty() {
        return Some("no type".into());
    }
    if d.id == [0; 16] {
        return Some("no identifier".into());
    }
    if op.remove {
        return None;
    }
    for l in &d.lines {
        if l.field <= 0 {
            return Some(format!("a line at field {}, which is no field", l.field));
        }
        if l.field == super::ID_FIELD && (!l.key.is_empty() || l.text != id_text(&d.id)) {
            return Some(format!(
                "the identifier's line holds {:?}, not {:?}",
                l.text,
                id_text(&d.id)
            ));
        }
        if fold(&l.text) != l.text {
            return Some(format!(
                "field {} holds {:?}, which is not folded",
                l.field, l.text
            ));
        }
    }
    None
}

fn matched(d: &Doc, k: &Kind, text: &str, mode: Mode) -> Degree {
    d.lines
        .iter()
        .filter(|l: &&Line| k.fields.contains(&l.field))
        .filter(|l| l.key.is_empty() || k.keys.is_empty() || k.keys.contains(&l.key))
        .map(|l| l.degree(mode, text))
        .max()
        .unwrap_or(Degree::Missed)
}

impl Engine for Memory {
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        Box::pin(async move {
            let to = {
                let mut s = self.state();
                s.ops.extend(ops.iter().cloned());
                s.targets()
            };
            for (i, op) in ops.iter().enumerate() {
                if let Some(why) = misused_op(op) {
                    return Err(self.misused(format!(
                        "op {i} of {}, of {} {}: {why}",
                        ops.len(),
                        op.doc.kind,
                        id_text(&op.doc.id)
                    )));
                }
            }
            self.failing(|s| &mut s.write).await?;
            self.state().apply(&to, |ix| ix.apply(ops));
            Ok(())
        })
    }

    fn find<'a>(&'a self, q: &'a Query) -> Answer<'a, Found> {
        Box::pin(async move {
            self.state().queries.push(q.clone());
            if fold(&q.text) != q.text {
                return Err(self.misused(format!("the query {:?} is not folded", q.text)));
            }
            self.failing(|s| &mut s.find).await?;
            let with = self.state().find_with.clone();
            if let Some(with) = with {
                return Ok(with(q));
            }
            let s = self.state();
            let Some(answering) = &s.answering else {
                return Err(Error::NoIndex);
            };
            let mut found: Vec<(Candidate, Degree)> = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for kind in &q.kinds {
                for ((kind_of, id), h) in &answering.held {
                    if *kind_of != kind.kind || h.removed || seen.contains(&(kind_of, id)) {
                        continue;
                    }
                    if !s.ignore_tenants && !kind.tenants.has(&h.doc.tenant) {
                        continue;
                    }
                    if !s.ignore_readable && !kind.readable.has(id) {
                        continue;
                    }
                    let deg = matched(&h.doc, kind, &q.text, q.mode);
                    if deg == Degree::Missed && !s.ignore_text {
                        continue;
                    }
                    seen.insert((kind_of, id));
                    found.push((
                        Candidate {
                            kind: kind_of.clone(),
                            id: *id,
                        },
                        deg,
                    ));
                }
            }
            found.sort_by_key(|f| std::cmp::Reverse(f.1));
            let mut hits = s.invented.clone();
            hits.extend(found.into_iter().map(|(c, _)| c));
            let mut more = false;
            if !s.ignore_limit && hits.len() > q.limit {
                hits.truncate(q.limit);
                more = true;
            }
            if s.flip_more {
                more = !more;
            }
            Ok(Found { hits, more })
        })
    }

    fn tenant_remover(&self) -> Option<&dyn TenantRemover> {
        Some(self)
    }
    fn reindexer(&self) -> Option<&dyn Reindexer> {
        Some(self)
    }
    fn counter(&self) -> Option<&dyn Counter> {
        Some(self)
    }
    fn index_remover(&self) -> Option<&dyn IndexRemover> {
        Some(self)
    }
}

impl TenantRemover for Memory {
    fn remove_tenant(&self, tenant: Id) -> Answer<'_, ()> {
        Box::pin(async move {
            let to = {
                let mut s = self.state();
                s.tenants.push(tenant);
                s.targets()
            };
            self.failing(|s| &mut s.write).await?;
            self.state()
                .apply(&to, |ix| ix.held.retain(|_, h| h.doc.tenant != tenant));
            Ok(())
        })
    }
}

impl Reindexer for Memory {
    fn index_state(&self) -> Answer<'_, IndexState> {
        Box::pin(async move {
            self.failing(|s| &mut s.find).await?;
            let s = self.state();
            Ok(IndexState {
                exists: s.answering.is_some(),
                shape: s
                    .answering
                    .as_ref()
                    .map(|ix| ix.shape.clone())
                    .unwrap_or_default(),
                filling: s.filling.is_some(),
            })
        })
    }
    fn begin<'a>(&'a self, shape: &'a str) -> Answer<'a, Box<dyn Fill>> {
        Box::pin(async move {
            self.failing(|s| &mut s.fill).await?;
            let mut s = self.state();
            let ix = s.index(shape);
            let made = ix.made;
            s.filling = Some(ix);
            s.begun += 1;
            Ok(Box::new(MemoryFill {
                engine: self.clone(),
                made,
            }) as Box<dyn Fill>)
        })
    }
}

struct MemoryFill {
    engine: Memory,
    made: u64,
}

impl MemoryFill {
    fn gone() -> Error {
        Error::Failed("paydirt: this index is not being filled any more: it was swapped in, abandoned, or replaced by another begin".into())
    }
}

impl Fill for MemoryFill {
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        Box::pin(async move {
            for (i, op) in ops.iter().enumerate() {
                if let Some(why) = misused_op(op) {
                    return Err(self.engine.misused(format!(
                        "a fill's op {i} of {}, of {} {}: {why}",
                        ops.len(),
                        op.doc.kind,
                        id_text(&op.doc.id)
                    )));
                }
            }
            self.engine.failing(|s| &mut s.fill).await?;
            let mut s = self.engine.state();
            match &mut s.filling {
                Some(ix) if ix.made == self.made => {
                    ix.apply(ops);
                    Ok(())
                }
                _ => Err(Self::gone()),
            }
        })
    }
    fn swap(&self) -> Answer<'_, ()> {
        Box::pin(async move {
            self.engine.failing(|s| &mut s.fill).await?;
            let mut s = self.engine.state();
            if s.filling.as_ref().is_none_or(|ix| ix.made != self.made) {
                return Err(Self::gone());
            }
            s.answering = s.filling.take();
            Ok(())
        })
    }
    fn abandon(&self) -> Answer<'_, ()> {
        Box::pin(async move {
            let mut s = self.engine.state();
            if s.filling.as_ref().is_some_and(|ix| ix.made == self.made) {
                s.filling = None;
            }
            Ok(())
        })
    }
}

impl Counter for Memory {
    fn count(&self) -> Answer<'_, BTreeMap<String, usize>> {
        Box::pin(async move {
            self.failing(|s| &mut s.find).await?;
            let s = self.state();
            let Some(ix) = &s.answering else {
                return Err(Error::NoIndex);
            };
            let mut out = BTreeMap::new();
            for ((kind, _), h) in &ix.held {
                if !h.removed {
                    *out.entry(kind.clone()).or_insert(0) += 1;
                }
            }
            Ok(out)
        })
    }
}

impl IndexRemover for Memory {
    fn remove_indexes(&self) -> Answer<'_, ()> {
        Box::pin(async move {
            self.failing(|s| &mut s.write).await?;
            let mut s = self.state();
            s.answering = None;
            s.filling = None;
            Ok(())
        })
    }
}
