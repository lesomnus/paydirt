//! The loop that keeps an engine's index from the queue (docs/guide/search.md
//! §13), the index made again (§14), what a call wrote indexed before it
//! answers (§14), and the line a server with no engine keeps (§12): payday's
//! `search.Indexer`, `search.Fresh` and `search.Unkept`.
use super::engine::*;
use futures_util::{FutureExt, future::BoxFuture};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

/// The loop's name on the worker list: one process at a time, under the lease.
pub const INDEXER_NAME: &str = "payday.search.index";
/// What a reindex holds on the lease, so that two never fill at once.
pub const REINDEX_NAME: &str = "payday.search.reindex";
/// The loop of a server with no engine, in every process.
pub const UNKEPT_NAME: &str = "payday.search.unkept";

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;

pub const DEFAULT_INDEX_EVERY: Duration = Duration::from_secs(1);
pub const DEFAULT_INDEX_BATCH: usize = 256;
pub const DEFAULT_INDEX_RETRY: Duration = Duration::from_secs(1);
pub const DEFAULT_INDEX_GRACE: Duration = Duration::from_secs(300);
pub const DEFAULT_FRESH_WAIT: Duration = Duration::from_secs(2);
pub const DEFAULT_FRESH_MOST: usize = CHUNK;

const RETRY_MOST: Duration = Duration::from_secs(60);
const CHUNK: usize = 500;
const SAY: i64 = MINUTE;
const CHECK: i64 = MINUTE;
const PUT_OFF_LONG: i64 = 10 * MINUTE;
const WRITE_MOST: i64 = MINUTE;
const PROBE: usize = 4;
const HELD: i64 = 15 * SECOND;
const HELD_REMOVAL: i64 = 2 * WRITE_MOST;
const FAIL_FIRST: i64 = 2 * SECOND;
const FAIL_MOST: i64 = 5 * MINUTE;
const UNKNOWN_WAIT: i64 = MINUTE;
const FILL_WAIT: i64 = 10 * SECOND;
const FILL_WAIT_MOST: i64 = MINUTE;
const FILL_LONG: i64 = 10 * MINUTE;
const UNKEPT_EVERY: Duration = Duration::from_secs(60);
const UNKEPT_STALE: i64 = 3 * MINUTE;

/// How loud a line of the log is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

/// Where the loop says what it does.
pub type Log = Arc<dyn Fn(Level, &str) + Send + Sync>;

/// The process's standard error, below Info said nothing.
pub fn stderr() -> Log {
    Arc::new(|level, line| {
        if level >= Level::Info {
            eprintln!("{} {line}", format!("{level:?}").to_uppercase());
        }
    })
}

/// What a reindex holds so that no other process fills an index at once:
/// held until what it answers is dropped.
pub trait Lease: Send + Sync {
    fn hold<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Held, String>>;
}

/// A hold on the lease, released as it is dropped.
pub type Held = Box<dyn Send + Sync>;

/// The process's clock, in microseconds.
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// The loop of §13. Clones share what says a reindex runs in this process.
#[derive(Clone)]
pub struct Indexer {
    pub queue: Arc<dyn Queue>,
    pub rows: Arc<dyn Rows>,
    pub engine: Arc<dyn Engine>,
    /// How long a pass that found nothing to do waits for the next.
    pub every: Duration,
    /// The most lines one pass takes.
    pub batch: usize,
    /// The first wait after a pass that failed, doubled to a minute.
    pub retry: Duration,
    /// How long after a removal its second write is made; at least twice
    /// the minute a write to the engine is waited on.
    pub grace: Duration,
    /// The process's clock; the system's when none.
    pub now: Option<Clock>,
    pub log: Log,
    /// The shape of the documents ([`shape_of`]); with none, the index is
    /// never made again.
    pub shape: String,
    /// What a reindex holds across processes; with none, this process alone.
    pub lease: Option<Arc<dyn Lease>>,
    reindexing: Arc<Semaphore>,
}

/// How the index stands (§14).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    pub shape: String,
    pub index: IndexState,
    /// Whether the engine said which index it has.
    pub known: bool,
    pub types: Vec<TypeStatus>,
    pub behind: Behind,
}

impl Status {
    pub fn reindexing(&self) -> bool {
        self.known && self.index.filling
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypeStatus {
    pub kind: String,
    /// Rows not erased.
    pub rows: usize,
    pub docs: usize,
    /// Whether the engine counted its documents.
    pub counted: bool,
}

/// How far behind the database the index is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Behind {
    pub due: usize,
    pub oldest: i64,
    pub put_off: usize,
    pub put_off_oldest: i64,
    pub put_off_most: i32,
    pub waiting: usize,
    pub waiting_on_fill: usize,
    pub unkept: i64,
}

/// What a reindex made.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reindexed {
    pub shape: String,
    /// Documents put, by type.
    pub docs: BTreeMap<String, usize>,
    pub took: Duration,
}

#[derive(Default)]
struct Spun {
    checked: i64,
    said: i64,
    behind: bool,
    fill_at: i64,
}

#[derive(Default)]
struct Passed {
    read: usize,
    taken: usize,
    wrote: bool,
}

#[derive(Clone, Copy)]
struct Fate {
    taken: bool,
    until: i64,
    why: PutOffFor,
}

type RowKey = (String, Id);

struct Turn<'a> {
    x: &'a Indexer,
    now: i64,
    fates: HashMap<Id, Fate>,
    order: Vec<Id>,
    failed: HashSet<Id>,
    wrote: bool,
    tried: Vec<(Stale, bool)>,
    misses: usize,
    filling: Option<bool>,
    erased: Option<Vec<Stale>>,
    reindexed: bool,
}

fn doubled(first: i64, most: i64, n: i32) -> i64 {
    let mut d = first;
    let mut i = 1;
    while i < n && d < most {
        d *= 2;
        i += 1;
    }
    d.min(most)
}
fn fail_wait(n: i32) -> i64 {
    doubled(FAIL_FIRST, FAIL_MOST, n)
}
fn fill_wait(n: i32) -> i64 {
    doubled(FILL_WAIT, FILL_WAIT_MOST, n)
}
fn age(t: i64, now: i64) -> i64 {
    if t == 0 { 0 } else { (now - t).max(0) }
}
fn put_off(v: &Stale) -> i32 {
    i32::from(v.due != 0)
}
fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}
fn span(us: i64) -> String {
    format!("{:?}", Duration::from_micros(us.max(0) as u64))
}
fn uuid(id: &Id) -> String {
    crate::format_id(id).unwrap_or_default()
}

fn panicked(v: Box<dyn std::any::Any + Send>) -> String {
    let why = v
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| v.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a value that says nothing".into());
    format!("the engine panicked: {why}")
}

/// What an engine answers, a panic in it said as an error.
async fn guard<T>(f: Answer<'_, T>) -> Result<T, Error> {
    match AssertUnwindSafe(f).catch_unwind().await {
        Ok(v) => v,
        Err(p) => Err(Error::Failed(panicked(p))),
    }
}

/// [`guard`], waited on for at most the minute a write is given.
async fn call<T>(f: Answer<'_, T>) -> Result<T, String> {
    match tokio::time::timeout(Duration::from_micros(WRITE_MOST as u64), guard(f)).await {
        Ok(v) => v.map_err(|e| e.to_string()),
        Err(_) => Err("the engine did not answer in a minute".into()),
    }
}

impl Stale {
    /// Put off with no failure: a removal's second write.
    fn second(&self) -> bool {
        self.due != 0 && self.failed <= 0
    }
    fn failures(&self) -> i32 {
        self.failed.max(0)
    }
}

impl Turn<'_> {
    fn decide(&mut self, v: &Stale, f: Fate) {
        if self.fates.insert(v.id, f).is_none() {
            self.order.push(v.id);
        }
    }
    fn take(&mut self, v: &Stale) {
        self.decide(
            v,
            Fate {
                taken: true,
                until: 0,
                why: PutOffFor::Held,
            },
        );
    }
    fn put_off(&mut self, v: &Stale, until: i64, why: PutOffFor) {
        self.decide(
            v,
            Fate {
                taken: false,
                until,
                why,
            },
        );
    }
    fn second(&mut self, v: &Stale) {
        let until = self.now + self.x.grace();
        self.put_off(v, until, PutOffFor::Second);
    }
    fn wait_fill(&mut self, v: &Stale) {
        let until = self.now + fill_wait(1 - v.failed.min(0));
        self.put_off(v, until, PutOffFor::Fill);
    }
    fn took(&mut self) -> Result<(), String> {
        self.wrote = true;
        self.misses = 0;
        if self.tried.is_empty() {
            return Ok(());
        }
        let vs: Vec<_> = std::mem::take(&mut self.tried)
            .into_iter()
            .map(|(v, _)| v)
            .collect();
        self.fail(&vs)
    }
    fn missed(&mut self, removal: bool, vs: &[Stale]) -> Result<(), String> {
        if self.wrote {
            return self.fail(vs);
        }
        for v in vs {
            self.tried.push((v.clone(), removal));
            self.put_off(v, 0, PutOffFor::Held);
        }
        Ok(())
    }
    fn fail(&mut self, vs: &[Stale]) -> Result<(), String> {
        self.fail_for(|v| fail_wait(v.failures() + 1), vs)
    }
    fn fail_for(&mut self, wait: impl Fn(&Stale) -> i64, vs: &[Stale]) -> Result<(), String> {
        let mut by: BTreeMap<i64, Vec<Id>> = BTreeMap::new();
        for v in vs {
            let until = self.now + wait(v);
            by.entry(until).or_default().push(v.id);
            self.put_off(v, until, PutOffFor::Failed);
            self.failed.insert(v.id);
        }
        for (until, ids) in by {
            self.x
                .queue
                .put_off(&ids, until, PutOffFor::Failed)
                .map_err(|e| format!("search: put off {} lines that failed: {e}", ids.len()))?;
        }
        Ok(())
    }
    fn done(&self, v: &Stale) -> bool {
        self.fates.contains_key(&v.id)
    }
    async fn is_filling(&mut self) -> Result<bool, String> {
        if let Some(v) = self.filling {
            return Ok(v);
        }
        let mut filling = self.x.reindexing();
        if !filling && let Some(r) = self.x.engine.reindexer() {
            filling = guard(r.index_state())
                .await
                .map_err(|e| format!("search: what index the engine has: {e}"))?
                .filling;
        }
        self.filling = Some(filling);
        Ok(filling)
    }
    fn flush(&mut self) -> Result<usize, String> {
        for (v, removal) in std::mem::take(&mut self.tried) {
            let wait = if removal { HELD_REMOVAL } else { HELD };
            self.put_off(&v, self.now + wait, PutOffFor::Held);
        }
        let mut take = Vec::new();
        let mut offs: BTreeMap<(i64, PutOffFor), Vec<Id>> = BTreeMap::new();
        for id in &self.order {
            let f = self.fates[id];
            if self.failed.contains(id) {
                continue;
            }
            if f.taken {
                take.push(*id);
            } else {
                offs.entry((f.until, f.why)).or_default().push(*id);
            }
        }
        for ((until, why), ids) in offs {
            self.x
                .queue
                .put_off(&ids, until, why)
                .map_err(|e| format!("search: put off {} lines: {e}", ids.len()))?;
        }
        if take.is_empty() {
            return Ok(0);
        }
        self.x
            .queue
            .remove(&take)
            .map_err(|e| format!("search: take {} lines out of the queue: {e}", take.len()))?;
        Ok(take.len())
    }
}

/// A document's op from its row as read: a put at the row's version, or the
/// moment it was read for a row with none; a removal just after whatever the
/// row last said, so that it follows every put of it.
fn op(r: Row, read: i64, stale: i64, now: i64) -> Op {
    let mut d = r.doc;
    if r.erased == 0 {
        if d.version == 0 {
            d.version = read;
        }
        return Op::put(d);
    }
    if d.version != 0 {
        return Op::remove(&d.kind, d.id, d.version.max(r.erased) + 1);
    }
    Op::remove(&d.kind, d.id, r.erased.max(stale.max(now)) + 1)
}

impl Indexer {
    pub fn new(queue: Arc<dyn Queue>, rows: Arc<dyn Rows>, engine: Arc<dyn Engine>) -> Self {
        Self {
            queue,
            rows,
            engine,
            every: DEFAULT_INDEX_EVERY,
            batch: DEFAULT_INDEX_BATCH,
            retry: DEFAULT_INDEX_RETRY,
            grace: DEFAULT_INDEX_GRACE,
            now: None,
            log: stderr(),
            shape: String::new(),
            lease: None,
            reindexing: Arc::new(Semaphore::new(1)),
        }
    }
    fn say(&self, level: Level, line: impl AsRef<str>) {
        (self.log)(level, line.as_ref())
    }
    fn now(&self) -> i64 {
        match &self.now {
            Some(now) => now(),
            None => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros() as i64)
                .unwrap_or_default(),
        }
    }
    fn batch(&self) -> usize {
        if self.batch == 0 {
            DEFAULT_INDEX_BATCH
        } else {
            self.batch
        }
    }
    fn grace(&self) -> i64 {
        micros(self.grace)
    }
    fn reindexes(&self) -> bool {
        self.engine.reindexer().is_some() && !self.shape.is_empty()
    }
    /// A reindex runs in this process now.
    fn reindexing(&self) -> bool {
        self.reindexing.available_permits() == 0
    }
    fn check(&self) -> Result<(), String> {
        if self.grace() < 2 * WRITE_MOST {
            return Err(format!(
                "search: an indexer's grace of {:?} is shorter than twice the minute it waits on a write to the engine, so a removal's second write could land before a put it is to follow",
                self.grace
            ));
        }
        Ok(())
    }

    /// Takes the queue until `stop` ends, making the index again as it
    /// starts when it is missing, of another shape, or missed what a server
    /// with no engine wrote.
    pub async fn spin(&self, stop: impl Future<Output = ()>) -> Result<(), String> {
        self.check()?;
        if self.engine.tenant_remover().is_none() {
            if self.reindexes() {
                self.say(Level::Warn, "search: the engine cannot take out a tenant's documents at once; a tenant taken out of the deployment whole is the index made again, once its line is older than the grace");
            } else {
                self.say(Level::Error, "search: the engine can neither take out a tenant's documents nor make its index again; a tenant taken out of the deployment whole keeps its documents in the index, and its line in the queue, until an operator removes them");
            }
        }
        if self.engine.reindexer().is_none() && !self.shape.is_empty() {
            self.say(Level::Warn, "search: the engine cannot make its index again; an index of another shape, or none, stays as it is until it is made with the engine's own tools");
        }
        tokio::pin!(stop);
        let mut s = Spun::default();
        let (mut down, mut said) = (0i64, 0i64);
        let mut backoff = Duration::ZERO;
        loop {
            let turn = async {
                let mut err = None;
                let now = self.now();
                if s.checked == 0 || now - s.checked >= CHECK {
                    match self.ensure(&mut s).await {
                        Ok(()) => s.checked = now,
                        Err(e) => err = Some(e),
                    }
                }
                let mut p = Passed::default();
                if err.is_none() {
                    let (passed, result) = self.turn().await;
                    p = passed;
                    err = result.err();
                }
                (p, err)
            };
            let (p, err) = tokio::select! {
                _ = &mut stop => return Ok(()),
                v = turn => v,
            };
            let now = self.now();
            if p.wrote && down != 0 {
                self.say(
                    Level::Info,
                    format!(
                        "search: the index is kept current again after {}",
                        span(now - down)
                    ),
                );
                down = 0;
                backoff = Duration::ZERO;
            }
            let mut wait = self.every;
            match err {
                Some(err) => {
                    if down == 0 {
                        (down, said) = (now, now);
                        self.say(Level::Warn, format!("search: the index is not kept current; what changed waits in the queue: {err}"));
                    } else if now - said >= micros(RETRY_MOST) {
                        said = now;
                        self.say(Level::Warn, format!("search: the index is still not kept current after {}; what changed waits in the queue: {err}", span(now - down)));
                    }
                    if backoff.is_zero() {
                        backoff = self.retry;
                    }
                    wait = backoff;
                    backoff = (2 * backoff).min(RETRY_MOST);
                }
                None => {
                    if down == 0 {
                        backoff = Duration::ZERO;
                    }
                    if p.read >= self.batch() {
                        wait = Duration::ZERO;
                    }
                }
            }
            self.say_queue(&mut s, now);
            tokio::select! {
                _ = &mut stop => return Ok(()),
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    fn say_queue(&self, s: &mut Spun, at: i64) {
        if s.said != 0 && at - s.said < SAY {
            return;
        }
        let Ok(now) = self.queue.now() else { return };
        let Ok(c) = self.queue.count(now) else {
            return;
        };
        s.said = at;
        let oldest = age(c.oldest.as_ref().map_or(0, |v| v.at), now);
        if c.due > 0 && oldest >= SAY {
            s.behind = true;
            self.say(
                Level::Warn,
                format!(
                    "search: the index is behind the database: {} lines, the oldest {}",
                    c.due,
                    span(oldest)
                ),
            );
        } else if s.behind {
            s.behind = false;
            self.say(
                Level::Info,
                "search: the index has caught up with the database",
            );
        }
        if c.put_off == 0 {
            return;
        }
        let Some(v) = c.put_off_oldest else { return };
        let age = age(v.at, now);
        let line = format!(
            "search: lines are put off in the queue: rows whose documents could not be made or were refused by themselves, kinds this build does not know, or what the engine cannot do: {} lines, the oldest of kind {} of type {:?}, failed {} times (the most {}), {} ago, line {}",
            c.put_off,
            v.kind,
            v.of,
            v.failed,
            c.put_off_most,
            span(age),
            uuid(&v.id)
        );
        self.say(
            if age >= PUT_OFF_LONG {
                Level::Error
            } else {
                Level::Warn
            },
            line,
        );
    }

    /// How far behind the database the index is.
    pub fn behind(&self) -> Result<Behind, String> {
        let now = self.queue.now()?;
        let c = self.queue.count(now)?;
        Ok(Behind {
            due: c.due,
            oldest: c.oldest.map_or(0, |v| v.at),
            put_off: c.put_off,
            put_off_oldest: c.put_off_oldest.map_or(0, |v| v.at),
            put_off_most: c.put_off_most,
            waiting: c.waiting,
            waiting_on_fill: c.waiting_on_fill,
            unkept: c.unkept,
        })
    }

    /// One pass: at most a batch of the lines due, each taken out, or put
    /// off. How many it took out.
    pub async fn pass(&self) -> Result<usize, String> {
        self.check()?;
        let (p, result) = self.turn().await;
        result.map(|_| p.taken)
    }

    async fn turn(&self) -> (Passed, Result<(), String>) {
        let now = match self.queue.now() {
            Ok(v) => v,
            Err(e) => {
                return (
                    Passed::default(),
                    Err(format!("search: the queue's clock: {e}")),
                );
            }
        };
        let lines = match self.queue.due(now, self.batch()) {
            Ok(v) => v,
            Err(e) => return (Passed::default(), Err(format!("search: the queue: {e}"))),
        };
        if lines.is_empty() {
            return (Passed::default(), Ok(()));
        }
        let mut t = Turn {
            x: self,
            now,
            fates: HashMap::new(),
            order: Vec::new(),
            failed: HashSet::new(),
            wrote: false,
            tried: Vec::new(),
            misses: 0,
            filling: None,
            erased: None,
            reindexed: false,
        };
        let result = self.lines(&mut t, &lines).await;
        let flushed = t.flush();
        let taken = *flushed.as_ref().unwrap_or(&0);
        let result = result.and(flushed.map(|_| ()));
        (
            Passed {
                read: lines.len(),
                taken,
                wrote: t.wrote,
            },
            result,
        )
    }

    async fn lines(&self, t: &mut Turn<'_>, lines: &[Stale]) -> Result<(), String> {
        let known: HashSet<String> = self.rows.types().into_iter().collect();
        let mut run: Vec<Stale> = Vec::new();
        for v in lines {
            if t.done(v) {
                continue;
            }
            match v.kind {
                StaleKind::Row => {
                    if !known.contains(&v.of) {
                        self.say(
                            Level::Warn,
                            format!(
                                "search: a line of a type this build does not search; taken out: {} {}",
                                v.of,
                                uuid(&v.object)
                            ),
                        );
                        t.take(v);
                        continue;
                    }
                    run.push(v.clone());
                }
                StaleKind::TenantErased | StaleKind::TenantRestored => {
                    self.run(t, std::mem::take(&mut run)).await?;
                    self.whole(t, v).await?;
                }
                StaleKind::Everything => {}
                StaleKind::Unknown => t.fail_for(|_| UNKNOWN_WAIT, std::slice::from_ref(v))?,
            }
        }
        self.run(t, run).await
    }

    async fn decide_row(&self, t: &mut Turn<'_>, v: &Stale, removal: bool) -> Result<(), String> {
        if !removal {
            t.take(v);
        } else if v.second() {
            if t.is_filling().await? {
                t.wait_fill(v);
            } else {
                t.take(v);
            }
        } else {
            t.second(v);
        }
        Ok(())
    }

    async fn run(&self, t: &mut Turn<'_>, mut run: Vec<Stale>) -> Result<(), String> {
        if run.is_empty() {
            return Ok(());
        }
        if run.iter().any(Stale::second) && t.is_filling().await? {
            let mut kept = Vec::new();
            for v in run {
                if v.second() {
                    t.wait_fill(&v);
                } else {
                    kept.push(v);
                }
            }
            run = kept;
        }
        if run.is_empty() {
            return Ok(());
        }
        let (removed, result) = self.refresh_rows(&run).await;
        match result {
            Ok(()) => {
                t.took()?;
                self.decided(t, &run, &removed).await
            }
            Err(err) => self.alone(t, &run, err).await,
        }
    }

    async fn decided(
        &self,
        t: &mut Turn<'_>,
        lines: &[Stale],
        removed: &HashMap<RowKey, bool>,
    ) -> Result<(), String> {
        for v in lines {
            let removal = removed
                .get(&(v.of.clone(), v.object))
                .copied()
                .unwrap_or(false);
            self.decide_row(t, v, removal).await?;
        }
        Ok(())
    }

    /// A batch the engine refused, tried a row at a time: each refused alone
    /// held back until one is taken, so that an engine that is down puts off
    /// nothing for failing.
    async fn alone(&self, t: &mut Turn<'_>, run: &[Stale], err: String) -> Result<(), String> {
        let mut by_row: HashMap<RowKey, Vec<Stale>> = HashMap::new();
        let mut order: Vec<RowKey> = Vec::new();
        for v in run {
            let k = (v.of.clone(), v.object);
            if !by_row.contains_key(&k) {
                order.push(k.clone());
            }
            by_row.entry(k).or_default().push(v.clone());
        }
        let first = |k: &RowKey| {
            let vs = &by_row[k];
            let mut v = vs[0].clone();
            for w in &vs[1..] {
                v.failed = v.failed.min(w.failed);
                if v.due == 0 || (w.due != 0 && w.due < v.due) {
                    v.due = w.due;
                }
            }
            v
        };
        order.sort_by(|a, b| {
            let (va, vb) = (first(a), first(b));
            va.failures()
                .cmp(&vb.failures())
                .then(put_off(&va).cmp(&put_off(&vb)))
                .then(va.due.cmp(&vb.due))
        });
        for (i, k) in order.iter().enumerate() {
            if t.wrote {
                return self.halves(t, &order[i..], &by_row).await;
            }
            let lines = &by_row[k];
            let (r, result) = self.refresh_rows(lines).await;
            if result.is_ok() {
                t.took()?;
                self.decided(t, lines, &r).await?;
                continue;
            }
            let (removal, read) = match r.get(k) {
                Some(v) => (*v, true),
                None => (false, false),
            };
            t.missed(removal || !read, lines)?;
            t.misses += 1;
            if t.misses >= PROBE {
                return Err(err);
            }
        }
        if !t.wrote {
            return Err(err);
        }
        Ok(())
    }

    fn halves<'a>(
        &'a self,
        t: &'a mut Turn<'_>,
        keys: &'a [RowKey],
        by_row: &'a HashMap<RowKey, Vec<Stale>>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let lines: Vec<Stale> = keys.iter().flat_map(|k| by_row[k].clone()).collect();
            let (r, result) = self.refresh_rows(&lines).await;
            let Err(err) = result else {
                t.took()?;
                return self.decided(t, &lines, &r).await;
            };
            if keys.len() == 1 {
                t.fail(&lines)?;
                t.misses += 1;
                if t.misses >= PROBE {
                    return Err(err);
                }
                return Ok(());
            }
            let mid = keys.len() / 2;
            self.halves(t, &keys[..mid], by_row).await?;
            self.halves(t, &keys[mid..], by_row).await
        })
    }

    async fn whole(&self, t: &mut Turn<'_>, v: &Stale) -> Result<(), String> {
        match v.kind {
            StaleKind::TenantRestored => {
                if let Err(err) = self.tenant(v).await {
                    t.missed(false, std::slice::from_ref(v))?;
                    return Err(err);
                }
                t.took()?;
                match self.held_by(t, v)? {
                    Some(until) => t.put_off(v, until, PutOffFor::Second),
                    None => t.take(v),
                }
                Ok(())
            }
            StaleKind::TenantErased => {
                if let Some(r) = self.engine.tenant_remover() {
                    if v.second() && t.is_filling().await? {
                        t.wait_fill(v);
                        return Ok(());
                    }
                    if let Err(err) = call(r.remove_tenant(v.object)).await {
                        t.missed(true, std::slice::from_ref(v))?;
                        return Err(format!(
                            "search: take out the documents of tenant {}: {err}",
                            uuid(&v.object)
                        ));
                    }
                    t.took()?;
                    if v.second() {
                        t.take(v);
                    } else {
                        t.second(v);
                    }
                    return Ok(());
                }
                if !self.reindexes() {
                    t.fail_for(|_| UNKNOWN_WAIT, std::slice::from_ref(v))?;
                    self.say(Level::Error, format!(
                        "search: a tenant was taken out of the deployment whole, and the engine can neither take out its documents nor make its index again: its documents stay in the index, and its line in the queue, until an operator removes them: tenant {}, failed {} times, {} ago",
                        uuid(&v.object), v.failures() + 1, span(age(v.at, t.now))
                    ));
                    return Ok(());
                }
                if !v.second() {
                    t.second(v);
                    return Ok(());
                }
                if t.is_filling().await? {
                    t.wait_fill(v);
                    return Ok(());
                }
                if t.reindexed {
                    t.put_off(v, t.now + FILL_WAIT, PutOffFor::Second);
                    return Ok(());
                }
                self.reindex_erased(t).await
            }
            _ => Ok(()),
        }
    }

    /// A tenant erased whole, on an engine that cannot take out its
    /// documents: the index made again, which takes every such line whose
    /// second write is due before the fill began.
    async fn reindex_erased(&self, t: &mut Turn<'_>) -> Result<(), String> {
        let vs = self
            .queue
            .of_kind(StaleKind::TenantErased)
            .map_err(|e| format!("search: the queue: {e}"))?;
        let began = t.now;
        let covered: Vec<_> = vs
            .into_iter()
            .filter(|v| v.second() && v.due - self.grace() <= began - WRITE_MOST)
            .collect();
        self.reindex().await?;
        t.reindexed = true;
        t.took()?;
        for v in &covered {
            t.take(v);
        }
        Ok(())
    }

    /// When a tenant restored is to be made again, if a line erasing it
    /// before is still to be written: no sooner than that one.
    fn held_by(&self, t: &mut Turn<'_>, v: &Stale) -> Result<Option<i64>, String> {
        if t.erased.is_none() {
            t.erased = Some(
                self.queue
                    .of_kind(StaleKind::TenantErased)
                    .map_err(|e| format!("search: the queue: {e}"))?,
            );
        }
        let mut until = None::<i64>;
        for e in t.erased.as_ref().unwrap() {
            if e.object != v.object || e.id >= v.id {
                continue;
            }
            let mut due = e.due;
            if let Some(f) = t.fates.get(&e.id) {
                due = if f.taken { t.now + WRITE_MOST } else { f.until };
            }
            let at = due.max(t.now);
            until = Some(until.map_or(at, |u| u.max(at)));
        }
        Ok(until)
    }

    /// The documents of these lines' rows made again from the rows as they
    /// are now, and written.
    pub async fn refresh(&self, lines: &[Stale]) -> Result<(), String> {
        self.refresh_rows(lines).await.1
    }

    async fn refresh_rows(&self, lines: &[Stale]) -> (HashMap<RowKey, bool>, Result<(), String>) {
        let mut removed = HashMap::new();
        let mut at: HashMap<RowKey, i64> = HashMap::new();
        let mut by_type: BTreeMap<String, Vec<Id>> = BTreeMap::new();
        for v in lines {
            if v.kind != StaleKind::Row {
                continue;
            }
            let k = (v.of.clone(), v.object);
            if let Some(t) = at.get_mut(&k) {
                *t = (*t).max(v.at);
                continue;
            }
            at.insert(k, v.at);
            by_type.entry(v.of.clone()).or_default().push(v.object);
        }
        for (kind, ids) in by_type {
            for ids in ids.chunks(CHUNK) {
                let read = self.now();
                let rows = match self.read(&kind, ids).await {
                    Ok(v) => v,
                    Err(e) => {
                        return (
                            removed,
                            Err(format!("search: read {} rows of {kind}: {e}", ids.len())),
                        );
                    }
                };
                let after = self.now();
                let mut found = HashSet::new();
                let mut ops = Vec::with_capacity(ids.len());
                for r in rows {
                    let id = r.doc.id;
                    found.insert(id);
                    let o = op(r, read, at[&(kind.clone(), id)], after);
                    removed.insert((kind.clone(), id), o.remove);
                    ops.push(o);
                }
                for id in ids {
                    if !found.contains(id) {
                        let stale = at[&(kind.clone(), *id)];
                        ops.push(Op::remove(&kind, *id, stale.max(after) + 1));
                        removed.insert((kind.clone(), *id), true);
                    }
                }
                if let Err(e) = self.write(&ops).await {
                    return (removed, Err(e));
                }
            }
        }
        (removed, Ok(()))
    }

    /// [`Rows::read`], off the threads that answer calls: SQLite has it wait
    /// on its thread for the write lock a call holds, and that call needs one
    /// of theirs to end.
    async fn read(&self, kind: &str, ids: &[Id]) -> Result<Vec<Row>, String> {
        let (rows, kind, ids) = (self.rows.clone(), kind.to_owned(), ids.to_vec());
        match tokio::task::spawn_blocking(move || rows.read(&kind, &ids)).await {
            Ok(read) => read,
            Err(e) => match e.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(e) => Err(e.to_string()),
            },
        }
    }

    async fn tenant(&self, v: &Stale) -> Result<(), String> {
        for kind in self.rows.types() {
            let mut after = [0; 16];
            loop {
                let read = self.now();
                let rows = self
                    .rows
                    .tenant(&kind, v.object, after, CHUNK)
                    .map_err(|e| {
                        format!(
                            "search: read the rows of {kind} in tenant {}: {e}",
                            uuid(&v.object)
                        )
                    })?;
                let now = self.now();
                let n = rows.len();
                let last = rows.last().map(|r| r.doc.id);
                let ops: Vec<_> = rows.into_iter().map(|r| op(r, read, v.at, now)).collect();
                self.write(&ops).await?;
                match last {
                    Some(id) if n >= CHUNK => after = id,
                    _ => break,
                }
            }
        }
        Ok(())
    }

    async fn write(&self, ops: &[Op]) -> Result<(), String> {
        for part in ops.chunks(CHUNK) {
            call(self.engine.write(part))
                .await
                .map_err(|e| format!("search: write {} documents: {e}", part.len()))?;
        }
        Ok(())
    }

    async fn hold(&self) -> Result<(tokio::sync::SemaphorePermit<'_>, Option<Held>), String> {
        let permit = self.reindexing.acquire().await.map_err(|e| e.to_string())?;
        let Some(lease) = &self.lease else {
            return Ok((permit, None));
        };
        let held = lease
            .hold(REINDEX_NAME)
            .await
            .map_err(|e| format!("search: hold {REINDEX_NAME}: {e}"))?;
        Ok((permit, Some(held)))
    }

    /// Makes the index again from the rows beside the one that answers, and
    /// swaps it in: one at a time across the deployment. An engine that makes
    /// no index beside the one that answers is [`Error::Unsupported`], told
    /// apart from a reindex that failed ([`Error::Failed`]).
    pub async fn reindex(&self) -> Result<Reindexed, Error> {
        if self.shape.is_empty() {
            return Err(Error::Failed("search: an indexer has no shape to make an index for: paydirt::search::shape_of(names)".into()));
        }
        let Some(r) = self.engine.reindexer() else {
            return Err(Error::Unsupported(
                "the engine makes no index beside the one that answers; the loop keeps the index it has current from the queue".into(),
            ));
        };
        let _held = self.hold().await?;
        let began = Instant::now();
        let f = guard(r.begin(&self.shape))
            .await
            .map_err(|e| format!("search: begin a new index: {e}"))?;
        let mut out = Reindexed {
            shape: self.shape.clone(),
            ..Default::default()
        };
        if let Err(e) = self.fill(&*f, &mut out.docs).await {
            self.abandon(&*f).await;
            return Err(e.into());
        }
        if let Err(e) = guard(f.swap()).await {
            self.abandon(&*f).await;
            return Err(format!("search: swap the new index in: {e}").into());
        }
        out.took = began.elapsed();
        let counts: Vec<_> = out.docs.iter().map(|(k, n)| format!("{k}={n}")).collect();
        self.say(
            Level::Info,
            format!(
                "search: made the index again and swapped it in: shape {}, took {:?}, {}",
                self.shape,
                out.took,
                counts.join(" ")
            ),
        );
        Ok(out)
    }

    async fn fill(&self, f: &dyn Fill, docs: &mut BTreeMap<String, usize>) -> Result<(), String> {
        for kind in self.rows.types() {
            docs.insert(kind.clone(), 0);
            let mut after = [0; 16];
            loop {
                let read = self.now();
                let rows = self.rows.all(&kind, after, CHUNK).map_err(|e| {
                    format!(
                        "search: read the rows of {kind} after {}: {e}",
                        uuid(&after)
                    )
                })?;
                let now = self.now();
                let n = rows.len();
                let last = rows.last().map(|r| r.doc.id);
                let mut ops = Vec::with_capacity(n);
                for r in rows {
                    if r.erased == 0 {
                        *docs.get_mut(&kind).unwrap() += 1;
                    }
                    ops.push(op(r, read, 0, now));
                }
                if !ops.is_empty() {
                    guard(f.write(&ops)).await.map_err(|e| {
                        format!(
                            "search: write {} documents of {kind} to the new index: {e}",
                            ops.len()
                        )
                    })?;
                }
                match last {
                    Some(id) if n >= CHUNK => after = id,
                    _ => break,
                }
            }
        }
        Ok(())
    }

    async fn abandon(&self, f: &dyn Fill) {
        let gone = tokio::time::timeout(Duration::from_secs(30), guard(f.abandon())).await;
        if !matches!(gone, Ok(Ok(()))) {
            self.say(Level::Error, "search: a new index that was not swapped in could not be removed; the next reindex removes it");
        }
    }

    /// Reads the line a server with no engine keeps, and which index the
    /// engine has, and makes the index again when it must.
    async fn ensure(&self, s: &mut Spun) -> Result<(), String> {
        let mark = self
            .queue
            .marked()
            .map_err(|e| format!("search: the queue: {e}"))?;
        let now = self
            .queue
            .now()
            .map_err(|e| format!("search: the queue's clock: {e}"))?;
        let running = mark.is_some_and(|m| now - m < UNKEPT_STALE);
        if running {
            self.say(Level::Error, "search: a replica is running with no search engine named; what it writes is not indexed, and the index is made again once no such replica has said it runs for a few minutes");
        }
        let Some(r) = self.engine.reindexer().filter(|_| !self.shape.is_empty()) else {
            if mark.is_some() && !running {
                self.say(Level::Error, "search: the deployment ran with no engine named, and the engine cannot make its index again: what changed meanwhile is not in the index, and the line saying so stays in the queue until an operator makes it again");
            }
            return Ok(());
        };
        let st = guard(r.index_state())
            .await
            .map_err(|e| format!("search: what index the engine has: {e}"))?;
        self.say_filling(s, now, st.filling);
        let missed = mark.is_some() && !running;
        if st.exists && st.shape == self.shape && !missed {
            return Ok(());
        }
        if !st.exists {
            self.say(Level::Info, format!("search: the engine has no index; making one from the rows, and a search is Unavailable until it is swapped in: shape {}", self.shape));
        } else if st.shape != self.shape {
            self.say(Level::Info, format!("search: the index is of another shape; making it again from the rows, and the old one answers until then: index {}, shape {}", st.shape, self.shape));
        } else {
            self.say(Level::Warn, "search: the deployment ran with no engine named, and the index missed what was written meanwhile; making it again from the rows, and the old one answers until then");
        }
        self.reindex().await?;
        let Some(mark) = mark.filter(|_| missed) else {
            return Ok(());
        };
        let gone = self.queue.unmark(mark).map_err(|e| {
            format!("search: take the line saying the deployment ran with no engine out of the queue: {e}")
        })?;
        if !gone {
            self.say(Level::Warn, "search: a server with no engine named said it runs while the index was made again; the line saying so is left");
        }
        Ok(())
    }

    fn say_filling(&self, s: &mut Spun, now: i64, filling: bool) {
        if !filling {
            s.fill_at = 0;
            return;
        }
        if s.fill_at == 0 {
            s.fill_at = now;
            return;
        }
        let beside = now - s.fill_at;
        if beside < CHECK {
            return;
        }
        if beside >= FILL_LONG && !self.reindexing() {
            self.say(Level::Error, format!("search: another index has been beside the one that answers for {}, and this process is not filling it: the second write of each removal waits on it. If no reindex is running in any process, one stopped part way; `search reindex` makes the index again, and its begin removes what that one left", span(beside)));
            return;
        }
        self.say(Level::Warn, format!("search: another index has been beside the one that answers for {}, and the second write of each removal waits until it is swapped in or removed; if no reindex is running, one stopped part way, and the next reindex removes what it left", span(beside)));
    }

    /// How the index stands: which the engine has, how many documents of
    /// each type beside how many rows, and how far behind it is.
    pub async fn status(&self) -> Result<Status, String> {
        let mut s = Status {
            shape: self.shape.clone(),
            ..Default::default()
        };
        s.behind = self
            .behind()
            .map_err(|e| format!("search: the queue: {e}"))?;
        if let Some(r) = self.engine.reindexer() {
            s.index = guard(r.index_state())
                .await
                .map_err(|e| format!("search: what index the engine has: {e}"))?;
            s.known = true;
        }
        let mut docs = BTreeMap::new();
        let mut counted = false;
        if let Some(c) = self.engine.counter()
            && (!s.known || s.index.exists)
        {
            match guard(c.count()).await {
                Ok(v) => {
                    docs = v;
                    counted = true;
                }
                Err(Error::NoIndex) => {}
                Err(e) => {
                    return Err(format!("search: how many documents the engine holds: {e}"));
                }
            }
        }
        for kind in self.rows.types() {
            let rows = self
                .rows
                .count(&kind)
                .map_err(|e| format!("search: count the rows of {kind}: {e}"))?;
            s.types.push(TypeStatus {
                docs: docs.get(&kind).copied().unwrap_or(0),
                kind,
                rows,
                counted,
            });
        }
        Ok(s)
    }

    /// Removes every index this deployment made in the engine. An engine that
    /// cannot say which of its indexes are this deployment's is
    /// [`Error::Unsupported`].
    pub async fn remove_indexes(&self) -> Result<(), Error> {
        let Some(r) = self.engine.index_remover() else {
            return Err(Error::Unsupported(
                "the engine cannot say which of its indexes are this deployment's; remove them with the engine's own tools".into(),
            ));
        };
        let _held = self.hold().await?;
        guard(r.remove_indexes())
            .await
            .map_err(|e| format!("search: remove the indexes: {e}"))?;
        self.say(
            Level::Info,
            "search: removed every index this deployment made in its engine",
        );
        Ok(())
    }
}

/// What a call wrote, indexed before it answers (§14): never failing the
/// call, the lines left in the queue for the loop whatever becomes of it.
#[derive(Clone)]
pub struct Fresh {
    pub indexer: Indexer,
    /// The longest a call waits on the engine.
    pub wait: Duration,
    /// The most rows a call has indexed before it answers; one that wrote
    /// more leaves them to the loop.
    pub most: usize,
}

impl Fresh {
    pub fn new(indexer: Indexer) -> Self {
        Self {
            indexer,
            wait: DEFAULT_FRESH_WAIT,
            most: DEFAULT_FRESH_MOST,
        }
    }

    /// After `method` succeeded, having written the rows of `lines`.
    pub async fn after(&self, method: &str, lines: &[Stale]) {
        let x = &self.indexer;
        if lines.len() > self.most {
            x.say(Level::Debug, format!("search: a call wrote more rows than are indexed before it answers; the loop indexes them: {method}, most {}", self.most));
            return;
        }
        if lines.is_empty() {
            return;
        }
        let refreshed = AssertUnwindSafe(x.refresh(lines)).catch_unwind();
        let err = match tokio::time::timeout(self.wait, refreshed).await {
            Ok(Ok(Ok(()))) => return,
            Ok(Ok(Err(e))) => e,
            Ok(Err(p)) => format!(
                "search: refreshing what a call wrote panicked: {}",
                panicked(p)
            ),
            Err(_) => format!("search: the engine did not answer in {:?}", self.wait),
        };
        x.say(
            Level::Warn,
            format!(
                "search: what a call wrote waits for the loop: {method}, {} rows: {err}",
                lines.len()
            ),
        );
    }
}

/// A server with no engine says so on the queue as it starts and once a
/// minute until `stop` ends (§12).
pub async fn unkept(queue: Arc<dyn Queue>, log: Log, stop: impl Future<Output = ()>) {
    tokio::pin!(stop);
    let mut failing = false;
    loop {
        match queue.mark() {
            Err(e) if !failing => {
                failing = true;
                log(
                    Level::Warn,
                    &format!(
                        "search: could not say on the queue that this server runs with no engine; a loop with an engine may take it that none does: {e}"
                    ),
                );
            }
            Ok(()) if failing => {
                failing = false;
                log(
                    Level::Info,
                    "search: said on the queue again that this server runs with no engine",
                );
            }
            _ => {}
        }
        tokio::select! {
            _ = &mut stop => return,
            _ = tokio::time::sleep(UNKEPT_EVERY) => {}
        }
    }
}
