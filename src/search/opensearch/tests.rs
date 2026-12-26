//! The adapter against a real OpenSearch, at the address `PDTEST_OPENSEARCH`
//! names -- payday's `scripts/with-opensearch.sh` starts one, with nori and
//! the security plugin, and signs the tests in as an account narrowed to the
//! prefix `PDTEST_OPENSEARCH_PREFIX` names. A test that needs a cluster says
//! so and passes without one; CI names one, so that a skip is not taken for a
//! pass there. First the contract every engine is held to, and then what is
//! this adapter's own: nori, the order, the requests it sends, its limits, its
//! options, and what it does with a cluster that is not there or answers late.
//! payday's `search/searchopensearch` tests, one for one.
use super::{
    Config, DEFAULT_TIMEOUT, MAPPING_VERSION, OpenSearch, Sent, Wrap, YEAR1, find::RESULT_WINDOW,
    register, version, write::uuid,
};
use crate::search::{
    ID_FIELD, Line, Mode, contract,
    engine::{
        Candidate, Doc, Engine, Error, Fill, Id, IndexRemover, IndexState, Kind, Op, Options,
        Query, Reindexer, Set, TenantRemover, named_engine,
    },
    fold, id,
};
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

/// Every index a test makes begins with this, unless
/// `PDTEST_OPENSEARCH_PREFIX` says otherwise: what the account the script
/// makes is narrowed to.
const PREFIX: &str = "pdtest";

/// The cluster `PDTEST_OPENSEARCH` names, for one test: who it signs in as,
/// the CA, and a prefix of the test's own -- `<prefix>-<8 hex digits>` --
/// under which each deployment the test names is a prefix of its own, every
/// index of which is removed when the test ends, failed or not.
struct Cluster {
    base: Config,
    made: Mutex<Vec<String>>,
}

impl Cluster {
    /// None, said, when no cluster is named.
    fn new() -> Option<Self> {
        let Some(v) = std::env::var("PDTEST_OPENSEARCH")
            .ok()
            .filter(|v| !v.is_empty())
        else {
            eprintln!(
                "PDTEST_OPENSEARCH names no cluster to search on; payday's scripts/with-opensearch.sh starts one"
            );
            return None;
        };
        let mut u = reqwest::Url::parse(&v).expect("PDTEST_OPENSEARCH is an address");
        let prefix = std::env::var("PDTEST_OPENSEARCH_PREFIX")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| PREFIX.into());
        let mut c = Config {
            index: format!("{prefix}-{}", &hex::encode(new_id())[24..]),
            ..Config::default()
        };
        if let Some(p) = std::env::var("PDTEST_OPENSEARCH_CA")
            .ok()
            .filter(|v| !v.is_empty())
        {
            c.ca = std::fs::read_to_string(p).expect("PDTEST_OPENSEARCH_CA names a file");
        }
        if !u.username().is_empty() {
            c.username = u.username().into();
            c.password = u.password().unwrap_or_default().into();
            let _ = u.set_username("");
            let _ = u.set_password(None);
        }
        c.addrs = vec![u.as_str().trim_end_matches('/').into()];
        Some(Self {
            base: c,
            made: Mutex::new(Vec::new()),
        })
    }

    /// The configuration of the deployment `name`, the test's own prefix
    /// itself when `name` is empty.
    fn config(&self, name: &str) -> Config {
        let mut c = self.base.clone();
        if !name.is_empty() {
            c.index = format!("{}-{name}", c.index);
        }
        self.made.lock().unwrap().push(c.index.clone());
        c
    }

    /// An engine of the deployment `name`, its configuration as `f` changes
    /// it.
    fn engine(&self, name: &str, f: impl FnOnce(&mut Config)) -> OpenSearch {
        let mut c = self.config(name);
        f(&mut c);
        OpenSearch::new(c).expect("an engine of the test's cluster")
    }

    /// An engine of the deployment `name` whose indexes are made with
    /// `settings` laid over `index.json`, and which asks no more of one search
    /// than `window`.
    fn engine_with(&self, name: &str, settings: Value, window: usize) -> OpenSearch {
        let Value::Object(settings) = settings else {
            panic!("settings are an object")
        };
        OpenSearch::with(self.config(name), settings, window)
            .expect("an engine of the test's cluster")
    }
}

impl Drop for Cluster {
    /// Removes every index of every deployment the test named, on a runtime
    /// of its own: the test's may be what is ending.
    fn drop(&mut self) {
        let mut names = std::mem::take(&mut *self.made.lock().unwrap());
        names.sort();
        names.dedup();
        let base = self.base.clone();
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            rt.block_on(async {
                for n in names {
                    let mut c = base.clone();
                    c.index = n;
                    let e = OpenSearch::new(c).expect("an engine of the test's cluster");
                    if let Err(err) = e.remove_indexes().await {
                        eprintln!("opensearch: remove {}'s indexes: {err}", e.prefix);
                    }
                }
            });
        })
        .join();
    }
}

/// Microseconds since 1970 of 2026-12-05T09:00:00Z.
const T0: i64 = 1_796_461_200_000_000;

/// A version `n` microseconds past [`T0`].
fn at(n: i64) -> i64 {
    T0 + n
}

/// A new identifier: time-ordered, as payday's are.
fn new_id() -> Id {
    *uuid::Uuid::now_v7().as_bytes()
}

/// A robot in `tenant` with the identifier's line and `lines`.
fn doc(row: Id, tenant: Id, v: i64, lines: impl IntoIterator<Item = Line>) -> Doc {
    let mut ls = vec![Line {
        field: ID_FIELD,
        key: String::new(),
        text: id(&row),
    }];
    ls.extend(lines);
    Doc {
        kind: "robot".into(),
        id: row,
        tenant,
        version: v,
        lines: ls,
    }
}

fn line(field: i32, text: &str) -> Line {
    Line {
        field,
        key: String::new(),
        text: fold(text),
    }
}
fn name(text: &str) -> Line {
    line(5, text)
}
fn alias(text: &str) -> Line {
    line(4, text)
}
fn desc(text: &str) -> Line {
    line(6, text)
}
fn serial(text: &str) -> Line {
    line(9, text)
}
fn entry(field: i32, key: &str, text: &str) -> Line {
    Line {
        field,
        key: key.into(),
        text: text.into(),
    }
}

/// Robots of every tenant, every one readable, matched in `fields` -- or in
/// every field a robot here has.
fn robots(fields: &[i32]) -> Kind {
    let fields = if fields.is_empty() {
        vec![ID_FIELD, 4, 5, 6, 7, 9]
    } else {
        fields.to_vec()
    };
    Kind {
        kind: "robot".into(),
        tenants: Set::every(),
        readable: Set::every(),
        fields,
        keys: Vec::new(),
    }
}

/// Begins an index for `shape` and swaps it in, empty.
async fn made(e: &OpenSearch, shape: &str) {
    let f = e.begin_fill(shape).await;
    f.swap().await.expect("swap");
}

impl OpenSearch {
    async fn begin_fill(&self, shape: &str) -> Box<dyn Fill> {
        self.begin(shape).await.expect("begin")
    }
    async fn put(&self, ops: Vec<Op>) {
        self.write(&ops).await.expect("write");
    }
}

/// What the unspecified mode answers for `text`, in order.
async fn find(e: &dyn Engine, text: &str, kinds: &[Kind]) -> Vec<Id> {
    let kinds = if kinds.is_empty() {
        vec![robots(&[])]
    } else {
        kinds.to_vec()
    };
    let found = e
        .find(&Query {
            text: fold(text),
            mode: Mode::Unspecified,
            kinds,
            limit: 50,
        })
        .await
        .expect("find");
    found.hits.into_iter().map(|c| c.id).collect()
}

async fn find_in(
    e: &dyn Engine,
    text: &str,
    mode: Mode,
    kinds: Vec<Kind>,
    limit: usize,
) -> Result<(Vec<Id>, bool), Error> {
    let f = e
        .find(&Query {
            text: text.into(),
            mode,
            kinds,
            limit,
        })
        .await?;
    Ok((f.hits.into_iter().map(|c| c.id).collect(), f.more))
}

fn robot(row: Id) -> Candidate {
    Candidate {
        kind: "robot".into(),
        id: row,
    }
}

/// What every request the adapter sends is told to a test: kept, held
/// before it is sent, lost, or followed by what a test does once it was
/// answered.
#[derive(Default)]
struct Script {
    s: Mutex<Scripted>,
}

type Then = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// Which requests a step of a script is for.
type Pick = fn(&Sent) -> bool;

#[derive(Default)]
struct Scripted {
    keep: bool,
    sent: Vec<Sent>,
    /// The next request this says yes to is not sent: lost, its body kept.
    lose: Option<Pick>,
    lost: Vec<u8>,
    /// The next request this says yes to waits for `held` first.
    hold: Option<(Pick, Then)>,
    /// What runs as the cluster answers the next search after a bulk of
    /// deletes, before the engine reads the answer.
    after_deletes: Option<Then>,
    deleted: bool,
}

impl Script {
    fn new() -> Arc<Self> {
        Arc::default()
    }
    fn recording() -> Arc<Self> {
        let s = Self::new();
        s.s.lock().unwrap().keep = true;
        s
    }
    fn take(&self) -> Vec<Sent> {
        std::mem::take(&mut self.s.lock().unwrap().sent)
    }
    fn lose_next(&self, when: Pick) {
        self.s.lock().unwrap().lose = Some(when);
    }
    fn lost(&self) -> Vec<u8> {
        self.s.lock().unwrap().lost.clone()
    }
    fn hold_next(&self, when: Pick, then: Then) {
        self.s.lock().unwrap().hold = Some((when, then));
    }
    fn after_deletes(&self, then: Then) {
        self.s.lock().unwrap().after_deletes = Some(then);
    }
}

impl Wrap for Script {
    fn before<'a>(&'a self, sent: &'a Sent) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let (lose, held) = {
                let mut s = self.s.lock().unwrap();
                if s.keep {
                    s.sent.push(sent.clone());
                }
                let lose = s.lose.is_some_and(|f| f(sent));
                if lose {
                    s.lose = None;
                    s.lost = sent.body.clone();
                }
                let held = match s.hold.take() {
                    Some((when, then)) if when(sent) => Some(then),
                    other => {
                        s.hold = other;
                        None
                    }
                };
                (lose, held)
            };
            if lose {
                return false;
            }
            if let Some(then) = held {
                // On a task of its own, so that it runs to its end whether or
                // not the call that waits for it does.
                let _ = tokio::spawn(then()).await;
            }
            true
        })
    }
    fn after<'a>(&'a self, sent: &'a Sent) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let then = {
                let mut s = self.s.lock().unwrap();
                if sent.path.ends_with("/_bulk")
                    && sent.query.split('&').any(|q| q == "refresh=true")
                {
                    s.deleted = true;
                    None
                } else if s.deleted && sent.path.ends_with("/_search") {
                    s.deleted = false;
                    s.after_deletes.take()
                } else {
                    None
                }
            };
            if let Some(then) = then {
                then().await;
            }
        })
    }
}

fn deleting(s: &Sent) -> bool {
    s.method == "DELETE"
}
fn aliasing(s: &Sent) -> bool {
    s.method == "POST" && s.path == "/_aliases"
}
fn not_listing(s: &Sent) -> bool {
    !(s.method == "GET" && s.path.ends_with("/_alias"))
}

/// A log a test reads.
fn logged() -> (super::Log, Arc<Mutex<Vec<String>>>) {
    let said = Arc::new(Mutex::new(Vec::new()));
    let to = said.clone();
    (
        Arc::new(move |line: &str| to.lock().unwrap().push(line.into())),
        said,
    )
}

impl OpenSearch {
    /// Says the generation that answers was made with mapping `v`, as a
    /// build with another mapping would have made it.
    async fn made_with_mapping(&self, v: i64) {
        let s = self.list().await.unwrap();
        let a = s.answer().expect("a generation answers");
        let name = self.marker(&a.gen_);
        let m = self
            .c
            .call(reqwest::Method::GET, &format!("/{name}/_mapping"), None)
            .await
            .unwrap();
        let mut meta = m[&name]["mappings"]["_meta"].clone();
        meta["payday"]["mapping"] = json!(v);
        self.c
            .call(
                reqwest::Method::PUT,
                &format!("/{name}/_mapping"),
                Some(&json!({"_meta": meta})),
            )
            .await
            .unwrap();
    }

    /// The name of every index of this deployment's, by generation.
    async fn indexes(&self) -> BTreeMap<String, Vec<String>> {
        let s = self.list().await.unwrap();
        s.gens
            .iter()
            .map(|g| (g.gen_.clone(), g.names(self)))
            .collect()
    }

    /// Takes the aliases of the generation that answers off its index of
    /// `kind`, as a write that made the index while the generation was being
    /// swapped in leaves it, until a write or a swap heals it.
    async fn unaliased(&self, kind: &str) {
        let s = self.list().await.unwrap();
        let a = s.answer().expect("a generation answers");
        let ix = self.index(kind, &a.gen_);
        self.c
            .call(
                reqwest::Method::POST,
                "/_aliases",
                Some(&json!({"actions": [
                    {"remove": {"index": ix, "alias": self.answering()}},
                    {"remove": {"index": ix, "alias": self.type_alias(kind)}},
                ]})),
            )
            .await
            .unwrap();
    }
}

/// A seeded sequence of numbers, the same every run.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, n: usize) -> usize {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}

// --- The contract ------------------------------------------------------------

/// The deployments of one case of the contract, on the test's cluster, each a
/// prefix of its own under the case's; two engines of one name are two
/// processes of one deployment.
struct Deployments {
    cluster: Cluster,
    opts: fn(&mut Config),
}

impl contract::Scope for Deployments {
    fn engine(&mut self, name: &str) -> BoxFuture<'_, contract::Proc> {
        let script = Script::new();
        let e = self.cluster.engine(name, |c| {
            (self.opts)(c);
            c.wrap = Some(script.clone());
        });
        Box::pin(async move {
            contract::Proc {
                engine: Arc::new(e),
                // The first request after it is told to, but a list of the
                // indexes -- which every call that writes or begins starts
                // with -- so that the call is held once it has read which
                // indexes it acts on and before it acts on any.
                hold: Box::new(move |held| {
                    let held = Mutex::new(Some(held));
                    script.hold_next(
                        not_listing,
                        Box::new(move || {
                            held.lock()
                                .unwrap()
                                .take()
                                .unwrap_or_else(|| Box::pin(async {}))
                        }),
                    );
                }),
            }
        })
    }
    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        drop(self);
        Box::pin(async {})
    }
}

async fn keeps_the_contract(opts: fn(&mut Config)) {
    if Cluster::new().is_none() {
        return;
    }
    contract::run(move || {
        Box::new(Deployments {
            cluster: Cluster::new().expect("a cluster"),
            opts,
        }) as Box<dyn contract::Scope>
    })
    .await;
}

/// The contract against the cluster.
#[tokio::test]
async fn contract() {
    keeps_the_contract(|_| {}).await;
}

/// The contract with `every_word`: what it asks of the unspecified mode holds
/// without the tier it leaves out.
#[tokio::test]
async fn contract_finding_by_every_word() {
    keeps_the_contract(finding_by_every_word).await;
}

/// The contract with `force_refresh`: a write that refreshes at once keeps
/// every promise one that waits for a refresh does.
#[tokio::test]
async fn contract_refreshing_at_once() {
    keeps_the_contract(refreshing_at_once).await;
}

fn finding_by_every_word(c: &mut Config) {
    c.every_word = true;
}
fn refreshing_at_once(c: &mut Config) {
    c.force_refresh = true;
}

// --- nori, the order, the requests --------------------------------------------

/// nori in the unspecified mode -- a compound written together found by a
/// part, a word with a particle, part of a given name of two letters, and a
/// name with a letter wrong.
#[tokio::test]
async fn korean_is_found_by_its_words() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("ko", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let (chair, server, person, other) = (new_id(), new_id(), new_id(), new_id());
    e.put(vec![
        Op::put(doc(chair, tn, at(1), [name("회의실의자")])),
        Op::put(doc(server, tn, at(1), [name("웹서버")])),
        Op::put(doc(person, tn, at(1), [name("김민수")])),
        Op::put(doc(other, tn, at(1), [name("책상")])),
    ])
    .await;

    assert_eq!(
        find(&e, "의자", &[]).await,
        [chair],
        "a compound by its part"
    );
    assert_eq!(find(&e, "서버", &[]).await, [server]);
    assert_eq!(
        find(&e, "의자를", &[]).await,
        [chair],
        "a word with a particle"
    );
    assert_eq!(
        find(&e, "민수", &[]).await,
        [person],
        "part of a given name of two letters"
    );
    assert_eq!(
        find(&e, "김민주", &[]).await,
        [person],
        "a name with a letter wrong"
    );
    assert_eq!(find(&e, "회의실", &[]).await, [chair]);
    assert!(
        find(&e, "의", &[]).await.is_empty(),
        "one letter is matched by prefix only, not inside a word"
    );
    assert_eq!(
        find(&e, "회", &[]).await,
        [chair],
        "and is matched as a prefix"
    );

    // The analyzer says the same, for an operator who asks why.
    let ws = e.analyze("ko", "회의실의자").await.unwrap();
    for w in ["회의실", "의자"] {
        assert!(ws.contains(&w.to_owned()), "{ws:?}");
    }
    assert_eq!(e.analyze("ko_search", "의자를").await.unwrap(), ["의자"]);
}

/// The whole value before every word, before a prefix, before a fragment; a
/// name before long text at one tier; within one, the identifiers' order --
/// and nothing of another tenant's documents moves it.
#[tokio::test]
async fn the_order_is_tiers_then_identifiers() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("order", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let (equal, words, begun, fragment, in_desc) =
        (new_id(), new_id(), new_id(), new_id(), new_id());
    e.put(vec![
        Op::put(doc(fragment, tn, at(1), [name("bigpumpkin")])),
        Op::put(doc(begun, tn, at(1), [name("pumpkins galore")])),
        Op::put(doc(words, tn, at(1), [name("one pumpkin field")])),
        Op::put(doc(equal, tn, at(1), [name("pumpkin")])),
        Op::put(doc(
            in_desc,
            tn,
            at(1),
            [name("nothing"), desc("a pumpkin field")],
        )),
    ])
    .await;
    let got = find(&e, "pumpkin", &[]).await;
    assert_eq!(got, [equal, words, in_desc, begun, fragment]);

    // Many documents of another tenant holding the word, and none of the
    // caller's, change nothing of the caller's order: no term statistics.
    let ops = (0..50)
        .map(|_| {
            Op::put(doc(
                new_id(),
                new_id(),
                at(1),
                [name("one pumpkin"), desc("pumpkin")],
            ))
        })
        .collect();
    e.put(ops).await;
    let mut k = robots(&[]);
    k.tenants = Set::only([tn]);
    assert_eq!(find(&e, "pumpkin", &[k.clone()]).await, got);

    // Within a tier, by identifier.
    let (a, b) = (new_id(), new_id());
    e.put(vec![
        Op::put(doc(b, tn, at(1), [name("squash")])),
        Op::put(doc(a, tn, at(1), [name("squash")])),
    ])
    .await;
    assert_eq!(find(&e, "squash", &[k]).await, [a, b]);
}

/// An engine of the test's whose requests a script keeps, with an index
/// made.
async fn recording(t: &Cluster, f: impl FnOnce(&mut Config)) -> (OpenSearch, Arc<Script>) {
    let r = Script::recording();
    let e = t.engine("", |c| {
        f(c);
        c.wrap = Some(r.clone());
    });
    made(&e, "s").await;
    (e, r)
}

/// What the cluster is asked carries each kind's type, tenants and readable
/// rows as filters, and the text only over the fields the kind names;
/// identifiers alone are asked back, and nothing is counted.
#[tokio::test]
async fn every_condition_is_sent_as_a_filter() {
    let Some(t) = Cluster::new() else { return };
    let (e, r) = recording(&t, |_| {}).await;
    let (tn, row) = (new_id(), new_id());
    let mut k = robots(&[5]);
    k.tenants = Set::only([tn]);
    k.readable = Set::only([row]);
    k.keys = vec!["cad/file".into()];
    r.take();
    find_in(&e, "arm", Mode::Contains, vec![k], 7)
        .await
        .unwrap();

    let reqs = r.take();
    assert_eq!(reqs.len(), 1, "one request");
    let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
    assert_eq!(body["size"], 8, "the limit and one more");
    assert_eq!(body["_source"], false);
    assert_eq!(body["track_total_hits"], false);
    let should = body["query"]["bool"]["should"].as_array().unwrap();
    assert_eq!(should.len(), 1);
    assert_eq!(
        should[0]["bool"]["filter"],
        json!([
            {"term": {"type": {"value": "robot"}}},
            {"terms": {"tenant": [id(&tn)]}},
            {"ids": {"values": [id(&row)]}},
        ])
    );
    let must = should[0]["bool"]["must"].to_string();
    assert!(!must.contains("tenant"));
    assert!(!must.contains("\"ids\""));
    assert!(must.contains("\"f5.gram\""));
    assert!(must.contains("\"m5.k\":[\"cad/file\"]"));
    for f in ["f4", "f6", "f7", "\"id"] {
        assert!(!must.contains(f), "a field the kind does not name: {f}");
    }
}

/// A relationship engine can answer thousands of readable rows, and they are
/// one `ids` filter in one request, which the cluster takes and holds.
#[tokio::test]
async fn five_thousand_identifiers_are_one_filter() {
    let Some(t) = Cluster::new() else { return };
    let (e, r) = recording(&t, |_| {}).await;
    let tn = new_id();
    let mut readable = Vec::new();
    let mut ops = Vec::new();
    for i in 0..6000 {
        let row = new_id();
        if i % 6 != 0 {
            readable.push(row);
        }
        ops.push(Op::put(doc(row, tn, at(1), [name("same")])));
    }
    assert_eq!(readable.len(), 5000);
    for part in ops.chunks(500) {
        e.write(part).await.unwrap();
    }
    r.take();

    let mut k = robots(&[5]);
    k.readable = Set::only(readable.iter().copied());
    let (got, more) = find_in(&e, "same", Mode::Exact, vec![k], 1000)
        .await
        .unwrap();
    assert!(more);
    assert_eq!(got.len(), 1000);
    assert!(got.iter().all(|row| readable.contains(row)));
    let reqs = r.take();
    assert_eq!(reqs.len(), 1);
    eprintln!(
        "a search of 5000 readable identifiers is {} bytes",
        reqs[0].body.len()
    );
    assert!(reqs[0].body.len() < 300_000);
}

/// A put older than a removal, landing after OpenSearch would have forgotten
/// a delete -- `gc_deletes`, which these indexes set to the least there is --
/// is still dropped: a removal is a document, not a delete.
#[tokio::test]
async fn a_removal_outlives_opensearchs_delete_window() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("gc", |_| {});
    made(&e, "s").await;
    let (row, tn) = (new_id(), new_id());
    e.put(vec![Op::put(doc(row, tn, at(1), [name("ghost")]))])
        .await;
    e.put(vec![Op::remove("robot", row, at(3))]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    e.put(vec![Op::put(doc(row, tn, at(2), [name("ghost")]))])
        .await;
    assert!(find(&e, "ghost", &[]).await.is_empty());
}

/// The contract's ATenantPutBackAtOnceIsFound with the put as soon as a
/// caller could send it -- by another process, as the cluster answers
/// RemoveTenant's last request, a moment after its deletes. A delete's
/// version is remembered while the node's clock has not moved on by
/// `gc_deletes`, and the clock moves every 200 milliseconds: a put in that
/// tick older than the delete was refused, so a client close to the node lost
/// the rows it put back, and one far from it did not.
#[tokio::test]
async fn a_tenant_put_back_the_moment_it_was_taken_out_is_found() {
    let Some(t) = Cluster::new() else { return };
    let a = Script::new();
    let e = t.engine("", |c| c.wrap = Some(a.clone()));
    made(&e, "s").await;
    let two = t.engine("", |_| {});
    for i in 0..10 {
        let (row, tn) = (new_id(), new_id());
        e.put(vec![Op::put(doc(row, tn, at(1), [name("gone")]))])
            .await;
        e.put(vec![Op::remove("robot", row, at(2))]).await;
        let back = format!("back{i}");
        let (two, text) = (two.clone(), back.clone());
        a.after_deletes(Box::new(move || {
            Box::pin(async move {
                two.put(vec![Op::put(doc(row, tn, at(1), [name(&text)]))])
                    .await;
            })
        }));
        e.remove_tenant(tn).await.unwrap();
        let found = e
            .find(&Query {
                text: back,
                mode: Mode::Exact,
                kinds: vec![robots(&[5])],
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(found.hits, [robot(row)], "row {i}");
    }
}

/// A version is microseconds since the start of year one, the zero time 0,
/// and order is kept to the microsecond.
#[test]
fn versions_keep_their_order() {
    assert_eq!(version(-YEAR1), Ok(0));
    let (a, b) = (version(T0).unwrap(), version(T0 + 1).unwrap());
    assert_eq!(a + 1, b);
    // 9999-12-31T23:59:59.999999Z
    assert!(version(253_402_300_799_999_999).unwrap() > b);
    assert!(version(-YEAR1 - 1).is_err());
}

/// A document of the zero time is written, and any later one replaces it.
#[tokio::test]
async fn the_zero_version_is_a_version() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("zero", |_| {});
    made(&e, "s").await;
    let (row, tn) = (new_id(), new_id());
    e.put(vec![Op::put(doc(row, tn, -YEAR1, [name("zero")]))])
        .await;
    assert_eq!(find(&e, "zero", &[]).await, [row]);
    e.put(vec![Op::put(doc(row, tn, at(1), [name("one")]))])
        .await;
    assert!(find(&e, "zero", &[]).await.is_empty());
}

/// An index made by a build whose mapping is not this one's says a shape that
/// is not the one it was made for, so that payday makes it again.
#[tokio::test]
async fn an_index_of_another_mapping_is_another_shape() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("mapping", |_| {});
    made(&e, "1-abcd").await;
    let r = e.reindexer().unwrap();
    assert_eq!(r.index_state().await.unwrap().shape, "1-abcd");
    e.made_with_mapping(MAPPING_VERSION - 1).await;
    let st = r.index_state().await.unwrap();
    assert!(st.exists);
    assert_ne!(st.shape, "1-abcd");
}

/// Of two nodes, one not there, every request reaches the other.
#[tokio::test]
async fn a_node_that_does_not_answer_is_passed_over() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("", |c| c.addrs.insert(0, "https://127.0.0.1:1".into()));
    made(&e, "s").await;
    let row = new_id();
    e.put(vec![Op::put(doc(row, new_id(), at(1), [name("passed")]))])
        .await;
    assert_eq!(find(&e, "passed", &[]).await, [row]);
}

/// Every call answers an error, and a search's is not "no index".
#[tokio::test]
async fn a_cluster_that_is_not_there_is_an_error() {
    let c = Config {
        addrs: vec!["http://127.0.0.1:1".into()],
        index: "app".into(),
        timeout: Duration::from_secs(5),
        ..Config::default()
    };
    let e = OpenSearch::new(c.clone()).unwrap();
    let err = find_in(&e, "a", Mode::Unspecified, vec![robots(&[])], 1)
        .await
        .unwrap_err();
    assert_ne!(err, Error::NoIndex);
    assert!(
        e.write(&[Op::put(doc(new_id(), new_id(), at(1), [name("x")]))])
            .await
            .is_err()
    );
    assert!(e.reindexer().unwrap().index_state().await.is_err());
    let opened = tokio::time::timeout(Duration::from_secs(5), OpenSearch::open(c)).await;
    assert!(
        !matches!(opened, Ok(Ok(_))),
        "opened a cluster that is not there"
    );
}

// --- Configuration --------------------------------------------------------------

fn registered() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| register().expect("registered once"));
}

fn options(v: Value) -> Options {
    let Value::Object(o) = v else {
        panic!("options are an object")
    };
    o
}

/// The adapter registers `opensearch`, and reads its options strictly -- a
/// key it has no field for, an address with a password in it, a password to a
/// node over plain http on another host, no prefix, a prefix ending in a dash
/// or a dot or holding a pattern, a CA with no certificate, and a timeout
/// longer than the minute payday holds a write to are each refused as the
/// process starts.
#[tokio::test]
async fn a_deployment_names_it() {
    registered();
    assert!(crate::search::engine_names().contains(&super::NAME.to_owned()));

    for (o, says) in [
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app", "indexes": "app"}),
            "indexes",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"]}),
            "index: names no prefix",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "_app"}),
            "is not the start of an index name",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "App"}),
            "is not the start of an index name",
        ),
        (json!({"index": "app"}), "addrs: names no node"),
        (
            json!({"addrs": ["https://app:hunter2@search-0:9200"], "index": "app"}),
            "signs in in the address",
        ),
        (
            json!({"addrs": ["search-0:9200"], "index": "app"}),
            "is not a node's address",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app", "ca": "not a certificate"}),
            "ca: holds no PEM certificate",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app", "password": "x"}),
            "username is not",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app", "timeout": "2m"}),
            "longer than the minute a write must land within",
        ),
        (
            json!({"addrs": ["https://search-0:9200", "http://search-1:9200"], "index": "app", "username": "app", "password": "hunter2"}),
            "http://search-1:9200 is plain http, and the password would cross the network in the clear",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app-"}),
            "not ending in `-` or `.`",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app."}),
            "not ending in `-` or `.`",
        ),
        (
            json!({"addrs": ["http://127.0.0.1:1"], "index": "app*"}),
            "is not the start of an index name",
        ),
    ] {
        let err = match named_engine(super::NAME, options(o.clone())).await {
            Ok(_) => panic!("{o}: built"),
            Err(e) => e,
        };
        assert!(err.contains(says), "{o}: {err}");
        assert!(
            !err.contains("hunter2"),
            "a password is not repeated: {err}"
        );
    }

    // A password to a node on this host's loopback over plain http is not
    // sent across any network, and is taken.
    for addr in [
        "http://127.0.0.1:9200",
        "http://localhost:9200",
        "http://[::1]:9200",
        "https://search-0:9200",
    ] {
        let c = Config {
            addrs: vec![addr.into()],
            index: "app".into(),
            username: "app".into(),
            password: "hunter2".into(),
            ..Config::default()
        };
        assert!(OpenSearch::new(c).is_ok(), "{addr}");
    }
    let c = Config {
        addrs: vec!["http://search-0:9200".into()],
        index: "app".into(),
        username: "app".into(),
        ..Config::default()
    };
    assert!(
        OpenSearch::new(c).is_ok(),
        "a name with no password says nothing worth keeping from the network"
    );

    let v = Config::decode(&options(
        json!({"addrs": ["https://search-0:9200"], "index": "app", "timeout": "30s"}),
    ))
    .unwrap();
    assert_eq!(v.timeout, Duration::from_secs(30));
    assert!(DEFAULT_TIMEOUT >= v.timeout);
}

/// A node whose certificate chains to the CA the configuration names is
/// reached; with none named, the system's roots do not know it and the
/// request is refused; and a password that is not the account's is the
/// cluster's 401. (payday's test stands up a TLS server of its own; the
/// cluster's demo certificate is one no system root knows either.)
#[tokio::test]
async fn the_ca_is_what_the_node_is_verified_by() {
    let Some(t) = Cluster::new() else { return };
    let c = t.config("");
    if c.ca.is_empty() || !c.addrs[0].starts_with("https://") {
        eprintln!("the cluster is not reached over https with a CA of its own");
        return;
    }
    OpenSearch::open(c.clone()).await.expect("with its CA");

    let mut none = c.clone();
    none.ca = String::new();
    let err = OpenSearch::open(none).await.err().expect("with no CA");
    assert!(err.contains("certificate"), "{err}");

    let mut wrong = c.clone();
    wrong.password = "wrong".into();
    let err = OpenSearch::open(wrong)
        .await
        .err()
        .expect("with a wrong password");
    assert!(err.contains("401"), "{err}");
}

/// What a deployment writes, built through the registry, reaches the
/// cluster.
#[tokio::test]
async fn it_is_built_from_configuration() {
    let Some(t) = Cluster::new() else { return };
    registered();
    let c = t.config("");
    let e = named_engine(
        super::NAME,
        options(json!({
            "addrs": c.addrs, "username": c.username, "password": c.password, "ca": c.ca, "index": c.index,
        })),
    )
    .await
    .unwrap()
    .expect("an engine");
    assert!(
        e.reindexer().is_some()
            && e.counter().is_some()
            && e.index_remover().is_some()
            && e.tenant_remover().is_some()
    );
    assert!(!e.reindexer().unwrap().index_state().await.unwrap().exists);
}

/// `every_word` and `force_refresh` are read as booleans, false unless said,
/// and a value that is not one is refused, by the option it is for;
/// `password_file` and `ca_file` are read as paths.
#[test]
fn the_options_are_options() {
    let base = |more: Value| {
        let mut o = options(json!({"addrs": ["https://search-0:9200"], "index": "app"}));
        o.extend(options(more));
        o
    };
    let v = Config::decode(&base(json!({}))).unwrap();
    assert!(!v.every_word && !v.force_refresh);
    let v = Config::decode(&base(json!({"every_word": false}))).unwrap();
    assert!(!v.every_word);
    let v = Config::decode(&base(json!({
        "every_word": true, "force_refresh": true, "password_file": "/run/secrets/search", "ca_file": "/etc/ca.pem",
    })))
    .unwrap();
    assert!(v.every_word && v.force_refresh);
    assert_eq!(v.password_file, "/run/secrets/search");
    assert_eq!(v.ca_file, "/etc/ca.pem");
    for k in ["every_word", "force_refresh"] {
        let mut o = Map::new();
        o.insert(k.into(), json!("yes-please"));
        let err = Config::decode(&base(Value::Object(o))).err().unwrap();
        assert!(
            err.contains(&format!("search.options.{k}")) && err.contains("is not true or false"),
            "{err}"
        );
    }
}

/// A file of `content`, in a directory of the test's own.
fn file(dir: &std::path::Path, content: &[u8]) -> String {
    let p = dir.join(format!("f{}", hex::encode(new_id())));
    std::fs::write(&p, content).unwrap();
    p.to_string_lossy().into_owned()
}

fn temp_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("paydirt-opensearch-{}", hex::encode(new_id())));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// What `password_file` and `ca_file` name signs in and verifies the node,
/// through the options a deployment writes; a password's file is read
/// without one trailing newline, "\n" or "\r\n", and nothing else is trimmed.
#[tokio::test]
async fn a_password_and_a_ca_are_read_from_their_files() {
    let Some(t) = Cluster::new() else { return };
    let c = t.config("");
    if c.ca.is_empty() || c.password.is_empty() {
        eprintln!("the cluster is not reached with a CA and a password of its own");
        return;
    }
    registered();
    let dir = temp_dir();
    let open = async |password: String| {
        named_engine(
            super::NAME,
            options(json!({
                "addrs": c.addrs, "index": c.index, "username": c.username,
                "password_file": file(&dir, password.as_bytes()), "ca_file": file(&dir, format!("{}\n", c.ca).as_bytes()),
            })),
        )
        .await
        .map(drop)
    };
    let pw = &c.password;
    open(pw.clone()).await.unwrap();
    open(format!("{pw}\n")).await.expect("a newline echo left");
    open(format!("{pw}\r\n")).await.unwrap();
    for (v, why) in [
        (format!("{pw}\n\n"), "one newline, not every one"),
        (format!("{pw} \n"), "a space is the password's"),
        (format!(" {pw}"), "nor one before it"),
    ] {
        let Err(err) = open(v).await else {
            panic!("{why}")
        };
        assert!(err.contains("401"), "{why}: {err}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A file named beside the value it stands for, a file that is not there, is
/// not a regular file, holds nothing or is over 1 MiB, and a CA file with no
/// certificate, are each refused as the engine is built, naming the option
/// and the path -- and never what a file holds.
#[test]
fn a_file_that_cannot_be_the_value_is_refused() {
    let dir = temp_dir();
    let missing = dir.join("missing").to_string_lossy().into_owned();
    let big = file(&dir, &vec![b'a'; (1 << 20) + 1]);
    let not_pem = file(&dir, b"hunter2\n");
    let d = dir.to_string_lossy().into_owned();
    let user = |c: Config| Config {
        username: "app".into(),
        ..c
    };
    for (c, says) in [
        (
            user(Config {
                password: "hunter2".into(),
                password_file: not_pem.clone(),
                ..Config::default()
            }),
            vec!["password and password_file: both are said".to_owned()],
        ),
        (
            Config {
                ca: "x".into(),
                ca_file: not_pem.clone(),
                ..Config::default()
            },
            vec!["ca and ca_file: both are said".into()],
        ),
        (
            user(Config {
                password_file: missing.clone(),
                ..Config::default()
            }),
            vec!["password_file".into(), missing.clone()],
        ),
        (
            user(Config {
                password_file: d.clone(),
                ..Config::default()
            }),
            vec![
                "password_file".into(),
                d.clone(),
                "is not a regular file".into(),
            ],
        ),
        (
            user(Config {
                password_file: file(&dir, b""),
                ..Config::default()
            }),
            vec!["password_file".into(), "holds nothing".into()],
        ),
        (
            user(Config {
                password_file: file(&dir, b"\n"),
                ..Config::default()
            }),
            vec!["password_file".into(), "holds nothing".into()],
        ),
        (
            user(Config {
                password_file: big.clone(),
                ..Config::default()
            }),
            vec![
                "password_file".into(),
                big.clone(),
                "over the 1048576 bytes".into(),
            ],
        ),
        (
            Config {
                password_file: not_pem.clone(),
                ..Config::default()
            },
            vec!["password_file: is set and username is not".into()],
        ),
        (
            Config {
                ca_file: missing.clone(),
                ..Config::default()
            },
            vec!["ca_file".into(), missing.clone()],
        ),
        (
            Config {
                ca_file: not_pem.clone(),
                ..Config::default()
            },
            vec![format!("ca_file: {not_pem} holds no PEM certificate")],
        ),
    ] {
        let c = Config {
            addrs: vec!["https://search-0:9200".into()],
            index: "app".into(),
            ..c
        };
        let err = OpenSearch::new(c).err().expect("refused");
        for s in says {
            assert!(err.contains(&s), "{s:?} in {err}");
        }
        assert!(
            !err.contains("hunter2"),
            "what a file holds is not repeated: {err}"
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A password read from a file is sent over plain http to no host but this
/// one's loopback, as one written out.
#[test]
fn a_password_from_a_file_is_held_to_what_a_password_is() {
    let dir = temp_dir();
    let p = file(&dir, b"hunter2\n");
    let c = |addr: &str| Config {
        addrs: vec![addr.into()],
        index: "app".into(),
        username: "app".into(),
        password_file: p.clone(),
        ..Config::default()
    };
    let err = OpenSearch::new(c("http://search-0:9200")).err().unwrap();
    assert!(err.contains("http://search-0:9200 is plain http, and the password would cross the network in the clear"), "{err}");
    assert!(!err.contains("hunter2"));
    assert!(OpenSearch::new(c("http://127.0.0.1:9200")).is_ok());
    let _ = std::fs::remove_dir_all(dir);
}

// --- Limits -------------------------------------------------------------------------

fn entries(mut d: Doc, n: usize) -> Doc {
    for i in 0..n {
        d.lines
            .push(entry(7, &format!("k{i:05}"), &format!("v{i:05}")));
    }
    d
}

/// Ten thousand entries are a document, found by the last of them; one more
/// is refused by the adapter, before anything of the call is written, in a
/// sentence that names the row and the limit -- and the rows beside it are
/// written once it is not among them, as the loop writes them when it tries a
/// refused batch again row by row.
#[tokio::test]
async fn a_row_of_more_map_entries_than_a_document_holds_is_refused() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("nest", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let most = new_id();
    e.put(vec![Op::put(entries(
        doc(most, tn, at(1), [name("most")]),
        10_000,
    ))])
    .await;
    let mut k = robots(&[7]);
    k.keys = vec!["k09999".into()];
    let (got, _) = find_in(&e, "v09999", Mode::Exact, vec![k], 10)
        .await
        .unwrap();
    assert_eq!(
        got,
        [most],
        "ten thousand entries are one document, the last found"
    );

    let (too_many, beside) = (new_id(), new_id());
    let ops = vec![
        Op::put(doc(beside, tn, at(1), [name("beside")])),
        Op::put(entries(doc(too_many, tn, at(1), [name("toomany")]), 10_001)),
    ];
    let err = e.write(&ops).await.unwrap_err().to_string();
    assert!(
        err.contains(&format!("robot {} has 10001 map entries", uuid(&too_many))),
        "{err}"
    );
    assert!(err.contains("index.mapping.nested_objects.limit"), "{err}");
    assert!(
        find(&e, "beside", &[]).await.is_empty(),
        "nothing of the call is written"
    );

    e.write(&ops[..1]).await.unwrap();
    assert_eq!(find(&e, "beside", &[]).await, [beside]);
}

/// An index maps at most a thousand fields, and each string field a row has
/// is five of them beside six of every index's own, so a type has room for
/// 198. A row with a field past that is refused by the cluster, an error that
/// says so, and nothing of it is written.
#[tokio::test]
async fn a_type_of_more_fields_than_an_index_maps_is_refused() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("fields", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let wide = |n: i32| {
        Op::put(doc(
            new_id(),
            tn,
            at(1),
            (0..n).map(|f| line(100 + f, "wide")),
        ))
    };
    e.put(vec![wide(198)]).await;
    let err = e.write(&[wide(199)]).await.unwrap_err().to_string();
    assert!(err.contains("Limit of total fields [1000]"), "{err}");
    assert!(err.contains("1 of 1 writes refused"), "{err}");
}

/// A key is kept whole, to be filtered on, and Lucene keeps no term longer
/// than 32,766 bytes; a row with such a key is refused by the cluster, an
/// error that says so.
#[tokio::test]
async fn a_map_key_longer_than_a_term_is_refused() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("key", |_| {});
    made(&e, "s").await;
    let d = doc(
        new_id(),
        new_id(),
        at(1),
        [entry(7, &"k".repeat(32_767), "v")],
    );
    let err = e.write(&[Op::put(d)]).await.unwrap_err().to_string();
    assert!(err.contains("immense term"), "{err}");
}

/// Every searched map field is a nested field of its type's index, and an
/// index holds at most fifty. A row with a 51st is refused by the cluster, an
/// error that names the limit, and nothing of it is written.
#[tokio::test]
async fn a_type_of_more_maps_than_an_index_nests_is_refused() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("nested", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let maps = |n: i32, text: &str| {
        doc(
            new_id(),
            tn,
            at(1),
            std::iter::once(name(text)).chain((0..n).map(|f| entry(100 + f, "k", "v"))),
        )
    };
    let fifty = maps(50, "fifty");
    e.put(vec![Op::put(fifty.clone())]).await;
    assert_eq!(find(&e, "fifty", &[]).await, [fifty.id]);

    let err = e
        .write(&[Op::put(maps(51, "more"))])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Limit of nested fields [50]"), "{err}");
    assert!(err.contains("1 of 1 writes refused"), "{err}");
    assert!(find(&e, "more", &[]).await.is_empty());
}

/// The most a query folds to that payday sends an engine: the generated
/// resource server refuses more before any engine is asked.
const MAX_FOLDED_QUERY: usize = 1024;

/// A query of exactly that many bytes, each a UTF-16 unit, is answered in
/// each literal mode with every line it matches -- one equal to it, one that
/// begins with it, one that holds it -- and a unit more is refused, as only a
/// caller that is not payday sends.
#[tokio::test]
async fn a_query_payday_lets_through_is_matched_literally() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("bound", |_| {});
    made(&e, "s").await;
    let tn = new_id();
    let q = "ab".repeat(MAX_FOLDED_QUERY / 2);
    let (equal, begins, holds) = (new_id(), new_id(), new_id());
    e.put(vec![
        Op::put(doc(equal, tn, at(1), [name(&q)])),
        Op::put(doc(begins, tn, at(1), [name(&format!("{q}z"))])),
        Op::put(doc(holds, tn, at(1), [name(&format!("z{q}"))])),
    ])
    .await;
    for (mode, want) in [
        (Mode::Exact, vec![equal]),
        (Mode::Prefix, vec![equal, begins]),
        (Mode::Contains, vec![equal, begins, holds]),
    ] {
        let (got, _) = find_in(&e, &q, mode, vec![robots(&[5])], 10).await.unwrap();
        // Every row a match matches, and perhaps more, which payday reads
        // back and drops: the line that begins with it is whole as far as
        // `head` keeps, and so equal to it there.
        assert!(want.iter().all(|w| got.contains(w)), "{mode:?}");
    }
    let err = find_in(&e, &format!("{q}a"), Mode::Exact, vec![robots(&[5])], 10)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("a query of 1025 UTF-16 units"),
        "{err}"
    );
}

/// A limit of OpenSearch's result window, and one far past it, are answered
/// with every row that matches and no more, rather than refused whole by the
/// cluster -- the window is what is asked for, and counted to one past it.
#[tokio::test]
async fn a_limit_past_the_result_window_is_answered() {
    let Some(t) = Cluster::new() else { return };
    let (e, r) = recording(&t, |_| {}).await;
    let tn = new_id();
    let rows = [new_id(), new_id(), new_id()];
    for row in rows {
        e.put(vec![Op::put(doc(row, tn, at(1), [name("windowed")]))])
            .await;
    }
    r.take();
    for limit in [RESULT_WINDOW, RESULT_WINDOW + 1, usize::MAX] {
        let (got, more) = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], limit)
            .await
            .unwrap();
        assert!(!more, "limit {limit}");
        assert_eq!(got.len(), rows.len(), "limit {limit}");
        let reqs = r.take();
        assert_eq!(reqs.len(), 1);
        let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert_eq!(body["size"], 10_000, "limit {limit}");
        assert_eq!(body["track_total_hits"], 10_001, "limit {limit}");
    }
}

/// With a window of ten -- an index made with a window that short, and an
/// engine asking no more of it -- ten rows matching a limit of ten or more
/// are answered whole and no more said; an eleventh is said, and the ten are
/// the first ten. A limit below the window is the limit and one, as always.
#[tokio::test]
async fn a_window_of_matches_says_whether_there_were_more() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine_with("window", json!({"max_result_window": 10}), 10);
    made(&e, "s").await;
    let tn = new_id();
    let mut rows = Vec::new();
    async fn put(e: &OpenSearch, tn: Id, rows: &mut Vec<Id>) {
        let row = new_id();
        rows.push(row);
        e.put(vec![Op::put(doc(row, tn, at(1), [name("windowed")]))])
            .await;
        rows.sort_by_key(id);
    }
    for _ in 0..10 {
        put(&e, tn, &mut rows).await;
    }
    for limit in [10, 11, 1000] {
        let (got, more) = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], limit)
            .await
            .unwrap();
        assert_eq!(got, rows, "limit {limit}");
        assert!(!more, "limit {limit}");
    }
    put(&e, tn, &mut rows).await;
    for limit in [10, 11, 1000] {
        let (got, more) = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], limit)
            .await
            .unwrap();
        assert_eq!(got, rows[..10], "limit {limit}");
        assert!(more, "limit {limit}");
    }
    let (got, more) = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], 5)
        .await
        .unwrap();
    assert_eq!(got, rows[..5]);
    assert!(more);
}

/// An index whose window is shorter than OpenSearch's default -- an
/// operator's setting, which this adapter does not read -- refuses a search
/// past it, and the search is the cluster's error, not an answer cut short.
#[tokio::test]
async fn an_index_whose_window_was_lowered_refuses_a_search_past_it() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine_with("lowered", json!({"max_result_window": 10}), RESULT_WINDOW);
    made(&e, "s").await;
    e.put(vec![Op::put(doc(
        new_id(),
        new_id(),
        at(1),
        [name("windowed")],
    ))])
    .await;
    let (got, _) = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], 9)
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    let err = find_in(&e, "windowed", Mode::Unspecified, vec![robots(&[])], 10)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("400 search_phase_execution_exception"),
        "{err}"
    );
    assert_ne!(err, Error::NoIndex);
}

// --- every_word -----------------------------------------------------------------------

/// A tenant's rows each of whose values shares a piece of a word with
/// another's.
struct Pieces {
    e: OpenSearch,
    code: Id,
    server: Id,
    kb1: Id,
    kb2: Id,
    dev_team: Id,
    platform_team: Id,
}

async fn pieces_of(t: &Cluster, opts: fn(&mut Config)) -> Pieces {
    let e = t.engine("pieces", opts);
    made(&e, "s").await;
    let tn = new_id();
    let p = Pieces {
        e,
        code: new_id(),
        server: new_id(),
        kb1: new_id(),
        kb2: new_id(),
        dev_team: new_id(),
        platform_team: new_id(),
    };
    p.e.put(vec![
        Op::put(doc(p.code, tn, at(1), [name("E2E-ABC12")])),
        Op::put(doc(p.server, tn, at(1), [name("웹 서버 2")])),
        Op::put(doc(p.kb1, tn, at(1), [serial("KB-1")])),
        Op::put(doc(p.kb2, tn, at(1), [serial("KB-2")])),
        Op::put(doc(p.dev_team, tn, at(1), [name("개발팀")])),
        Op::put(doc(p.platform_team, tn, at(1), [name("플랫폼팀")])),
    ])
    .await;
    p
}

/// A code typed whole finds the row it is the value of, and not one holding
/// a piece of it; `kb-1` finds `KB-1` and not `KB-2`; and a compound finds no
/// other compound that shares one of its words.
#[tokio::test]
async fn every_word_finds_no_row_by_one_piece_of_a_word() {
    let Some(t) = Cluster::new() else { return };
    let p = pieces_of(&t, finding_by_every_word).await;
    assert_eq!(find(&p.e, "e2e-abc12", &[]).await, [p.code]);
    assert_eq!(find(&p.e, "kb-1", &[]).await, [p.kb1]);
    assert_eq!(find(&p.e, "개발팀", &[]).await, [p.dev_team]);
}

/// The same queries, the tier left in, find the row of the whole value first
/// and the rows holding a piece of it after, a name weighing more.
#[tokio::test]
async fn without_every_word_one_piece_of_a_word_finds() {
    let Some(t) = Cluster::new() else { return };
    let p = pieces_of(&t, |_| {}).await;
    assert_eq!(
        find(&p.e, "e2e-abc12", &[]).await,
        [p.code, p.server, p.kb2]
    );
    assert_eq!(find(&p.e, "kb-1", &[]).await, [p.kb1, p.kb2]);
    assert_eq!(
        find(&p.e, "개발팀", &[]).await,
        [p.dev_team, p.platform_team]
    );
}

/// With the option, a value is still found by a word with a particle, a
/// compound by its last word, a letter wrong, its start, a word begun, a
/// fragment, and both words of two in another order.
#[tokio::test]
async fn every_word_finds_what_every_other_tier_finds() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("every", finding_by_every_word);
    made(&e, "s").await;
    let tn = new_id();
    let (chair, server, monitor, garden, rack) = (new_id(), new_id(), new_id(), new_id(), new_id());
    e.put(vec![
        Op::put(doc(chair, tn, at(1), [name("회의실의자")])),
        Op::put(doc(server, tn, at(1), [name("웹서버")])),
        Op::put(doc(monitor, tn, at(1), [name("모니터")])),
        Op::put(doc(garden, tn, at(1), [name("the garden robot")])),
        Op::put(doc(rack, tn, at(1), [name("gpu 랙")])),
    ])
    .await;
    assert_eq!(
        find(&e, "의자를", &[]).await,
        [chair],
        "a word with a particle"
    );
    assert_eq!(
        find(&e, "서버", &[]).await,
        [server],
        "a compound by its last word"
    );
    assert_eq!(find(&e, "모니떠", &[]).await, [monitor], "a letter wrong");
    assert_eq!(
        find(&e, "회의실의", &[]).await,
        [chair],
        "the start of the value"
    );
    assert_eq!(find(&e, "gard", &[]).await, [garden], "a word begun");
    assert_eq!(find(&e, "rden ro", &[]).await, [garden], "a fragment");
    assert_eq!(find(&e, "랙 gpu", &[]).await, [rack], "both words of two");
}

/// Two engines of one deployment, one told to find by every word and one
/// not, ask one index each in its own way -- the option is the engine's, and
/// changes nothing of what was indexed.
#[tokio::test]
async fn every_word_is_the_engines_and_an_index_answers_both() {
    let Some(t) = Cluster::new() else { return };
    let p = pieces_of(&t, |_| {}).await;
    let every = t.engine("pieces", finding_by_every_word);
    for _ in 0..2 {
        assert_eq!(find(&every, "e2e-abc12", &[]).await, [p.code]);
        assert_eq!(
            find(&p.e, "e2e-abc12", &[]).await,
            [p.code, p.server, p.kb2]
        );
    }
}

// --- Refresh -------------------------------------------------------------------------

/// The bulk a write sends asks for the index's next refresh, and with
/// `force_refresh` for one at once.
#[tokio::test]
async fn a_write_waits_for_a_refresh_or_forces_one() {
    let Some(t) = Cluster::new() else { return };
    for (opts, want) in [
        (None, "wait_for"),
        (Some(refreshing_at_once as fn(&mut Config)), "true"),
    ] {
        let (e, r) = recording(&t, |c| {
            if let Some(o) = opts {
                o(c)
            }
        })
        .await;
        r.take();
        e.put(vec![Op::put(doc(new_id(), new_id(), at(1), [name("x")]))])
            .await;
        let bulks: Vec<_> = r
            .take()
            .into_iter()
            .filter(|s| s.path.ends_with("/_bulk"))
            .collect();
        assert_eq!(bulks.len(), 1);
        assert!(
            bulks[0]
                .query
                .split('&')
                .any(|q| q == format!("refresh={want}")),
            "{}",
            bulks[0].query
        );
        e.remove_indexes().await.unwrap();
    }
}

/// On an index refreshed every thirty seconds, a write with `force_refresh`
/// answers well inside that, and a search right after finds what it wrote.
#[tokio::test]
async fn a_forced_refresh_does_not_wait_for_the_interval() {
    let Some(t) = Cluster::new() else { return };
    let mut c = t.config("forced");
    refreshing_at_once(&mut c);
    let e = OpenSearch::with(
        c,
        options(json!({"refresh_interval": "30s"})),
        RESULT_WINDOW,
    )
    .unwrap();
    made(&e, "s").await;
    let tn = new_id();
    for i in 0..3 {
        let row = new_id();
        let start = Instant::now();
        e.put(vec![Op::put(doc(row, tn, at(1), [name("forced")]))])
            .await;
        let took = start.elapsed();
        eprintln!("write {i} answered in {took:?}");
        assert!(took < Duration::from_secs(10));
        let (got, _) = find_in(&e, "forced", Mode::Exact, vec![robots(&[5])], 10)
            .await
            .unwrap();
        assert_eq!(got.len(), i + 1);
        assert!(got.contains(&row));
    }
}

// --- Reindexing when requests fail --------------------------------------------------

/// The old generation's removal after a Swap fails -- the node blinked --
/// and the Swap is still a success, since the new one answers; what is left,
/// with what it holds, is said in the log, and the next index state removes
/// it rather than answer it as a fill that stopped.
#[tokio::test]
async fn a_generation_a_swap_could_not_remove_is_said_and_removed_after() {
    let Some(t) = Cluster::new() else { return };
    let s = Script::new();
    let (log, said) = logged();
    let e = t.engine("", |c| {
        c.wrap = Some(s.clone());
        c.log = Some(log);
    });
    made(&e, "s1").await;
    e.put(vec![Op::put(doc(new_id(), new_id(), at(1), [name("old")]))])
        .await;
    let f = e.begin_fill("s2").await;
    f.write(&[Op::put(doc(new_id(), new_id(), at(1), [name("new")]))])
        .await
        .unwrap();

    s.lose_next(deleting);
    f.swap().await.unwrap();
    let said = said.lock().unwrap().clone();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("left behind"), "{said:?}");
    assert_eq!(
        e.indexes().await.len(),
        2,
        "the generation put out is there, with what it holds"
    );

    let st = e.reindexer().unwrap().index_state().await.unwrap();
    assert_eq!(
        st,
        IndexState {
            exists: true,
            shape: "s2".into(),
            filling: false
        },
        "and is no fill"
    );
    assert_eq!(e.indexes().await.len(), 1, "removed");
}

/// A Swap's request of aliases whose answer is lost, so that the Swap lists
/// the aliases, finds the old generation answering and answers an error --
/// and which the cluster applies only after the Abandon that follows has
/// listed the same, before it removes anything. Something answers after: the
/// generation swapped in, which the Abandon then leaves.
#[tokio::test]
async fn a_late_swap_and_an_abandon_leave_an_index_answering() {
    let Some(t) = Cluster::new() else { return };
    let s = Script::new();
    let e = t.engine("", |c| c.wrap = Some(s.clone()));
    let plain = t.engine("", |_| {});
    made(&e, "s1").await;
    let tn = new_id();
    e.put(vec![Op::put(doc(new_id(), tn, at(1), [name("old")]))])
        .await;
    let f = e.begin_fill("s2").await;
    let filled = new_id();
    f.write(&[Op::put(doc(filled, tn, at(1), [name("new")]))])
        .await
        .unwrap();

    s.lose_next(aliasing);
    assert!(
        f.swap().await.is_err(),
        "the swap's answer lost, and the old generation answering as far as it can tell"
    );

    // The lost request, applied as the Abandon has listed and acts next.
    let body: Value = serde_json::from_slice(&s.lost()).unwrap();
    s.hold_next(
        not_listing,
        Box::new(move || {
            Box::pin(async move {
                plain
                    .c
                    .call(reqwest::Method::POST, "/_aliases", Some(&body))
                    .await
                    .expect("the swap applied, late");
            })
        }),
    );
    f.abandon().await.unwrap();

    assert_eq!(
        find(&e, "new", &[]).await,
        [filled],
        "the generation swapped in answers"
    );
    let st = e.reindexer().unwrap().index_state().await.unwrap();
    assert_eq!(
        st,
        IndexState {
            exists: true,
            shape: "s2".into(),
            filling: false
        }
    );
}

/// A write lists the generation that answers, one of whose indexes has not
/// got its aliases yet, and is held before it gives them; meanwhile a Swap
/// puts the generation out and could not remove it. The write gives nothing:
/// the index put out does not answer beside the one swapped in, with what it
/// held.
#[tokio::test]
async fn an_index_put_out_is_not_given_the_aliases_of_one_that_answers() {
    let Some(t) = Cluster::new() else { return };
    let s = Script::new();
    let e = t.engine("", |c| c.wrap = Some(s.clone()));
    made(&e, "s1").await;
    let tn = new_id();
    let stale = new_id();
    let mut m = doc(stale, tn, at(1), [name("stale")]);
    m.kind = "machine".into();
    e.put(vec![
        Op::put(doc(new_id(), tn, at(1), [name("r")])),
        Op::put(m),
    ])
    .await;
    e.unaliased("machine").await;
    let f: Arc<dyn Fill> = Arc::from(e.begin_fill("s2").await);

    let script = s.clone();
    s.hold_next(
        not_listing,
        Box::new(move || {
            Box::pin(async move {
                script.lose_next(deleting);
                f.swap().await.unwrap();
            })
        }),
    );
    e.put(vec![Op::put(doc(new_id(), tn, at(2), [name("held")]))])
        .await;

    let machines = Kind {
        kind: "machine".into(),
        tenants: Set::every(),
        readable: Set::every(),
        fields: vec![5],
        keys: Vec::new(),
    };
    let (got, _) = find_in(&e, "stale", Mode::Exact, vec![machines], 10)
        .await
        .unwrap();
    assert!(
        got.is_empty(),
        "what the generation put out held does not answer"
    );
}

// --- Bounds ---------------------------------------------------------------------------

/// A cluster that is not there: a server on this host's loopback that
/// answers every request after `wait` with what a cluster holding one
/// generation that answers and no index of any type would say, and keeps
/// what it was asked. What the tests below are about is how many requests a
/// call makes and how long it is allowed, which no running cluster says as
/// plainly.
struct Canned {
    addr: String,
    wait: Arc<Mutex<Duration>>,
    asked: Arc<Mutex<Vec<(String, String)>>>,
}

impl Canned {
    async fn start(wait: Duration) -> Self {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", l.local_addr().unwrap());
        let wait = Arc::new(Mutex::new(wait));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (w, a) = (wait.clone(), asked.clone());
        tokio::spawn(async move {
            while let Ok((conn, _)) = l.accept().await {
                let (w, a) = (w.clone(), a.clone());
                tokio::spawn(async move {
                    let mut conn = BufReader::new(conn);
                    loop {
                        let mut head = String::new();
                        if conn.read_line(&mut head).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let mut parts = head.split_whitespace();
                        let (method, target) = (
                            parts.next().unwrap_or_default().to_owned(),
                            parts.next().unwrap_or_default().to_owned(),
                        );
                        let mut length = 0;
                        loop {
                            let mut h = String::new();
                            conn.read_line(&mut h).await.unwrap();
                            let h = h.trim_end();
                            if h.is_empty() {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                length = v.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        conn.read_exact(&mut body).await.unwrap();
                        a.lock().unwrap().push((method.clone(), target.clone()));
                        let d = *w.lock().unwrap();
                        tokio::time::sleep(d).await;
                        let path = target.split('?').next().unwrap_or_default();
                        let answer = if method == "GET" && path.ends_with("/_alias") {
                            json!({"app-_00000000000000000001": {"aliases": {"app-_answering": {}}}})
                        } else if method == "GET" && path.ends_with("/_mapping") {
                            json!({"app-_00000000000000000001": {"mappings": {"_meta": {"payday": {"shape": "s", "mapping": MAPPING_VERSION}}}}})
                        } else if method == "PUT" {
                            json!({"acknowledged": true, "shards_acknowledged": true})
                        } else if path.ends_with("/_bulk") {
                            json!({"errors": false, "items": []})
                        } else {
                            json!({})
                        };
                        let b = answer.to_string();
                        let res = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{b}",
                            b.len()
                        );
                        if conn.get_mut().write_all(res.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self { addr, wait, asked }
    }
    fn engine(&self, timeout: Duration) -> OpenSearch {
        OpenSearch::new(Config {
            addrs: vec![self.addr.clone()],
            index: "app".into(),
            timeout,
            ..Config::default()
        })
        .unwrap()
    }
    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }
}

/// A write is bounded by the configured timeout as a whole -- every request
/// it makes -- and not each request by it: a write of a type new to the
/// index is four requests, each well inside the timeout, which together are
/// not. payday stands on a write landing within a minute of when it began,
/// and a timeout per request would allow several.
#[tokio::test]
async fn a_call_is_bounded_whole() {
    let c = Canned::start(Duration::from_millis(400)).await;
    let e = c.engine(Duration::from_secs(1));
    let op = Op::put(doc(new_id(), new_id(), at(1), [name("bounded")]));
    let began = Instant::now();
    let err = e.write(std::slice::from_ref(&op)).await.unwrap_err();
    assert!(err.to_string().contains("deadline"), "{err}");
    assert!(began.elapsed() < Duration::from_millis(1500));

    // And with time enough, the same call is those four.
    tokio::time::sleep(Duration::from_millis(500)).await;
    c.take();
    *c.wait.lock().unwrap() = Duration::ZERO;
    e.write(&[op]).await.unwrap();
    assert_eq!(c.take().len(), 4, "list, make the index, list again, write");
}

/// A bulk write carries what is left of its call as its `timeout` -- the
/// time the cluster may wait for a shard before it gives the write up -- so
/// that a write the client stopped waiting for is not applied a minute later,
/// when the cluster's default would have it.
#[tokio::test]
async fn the_cluster_is_told_how_long_a_bulk_may_wait() {
    let c = Canned::start(Duration::ZERO).await;
    let e = c.engine(Duration::from_secs(2));
    e.put(vec![Op::put(doc(new_id(), new_id(), at(1), [name("w")]))])
        .await;
    let bulks: Vec<_> = c
        .take()
        .into_iter()
        .filter(|(_, t)| t.split('?').next().unwrap().ends_with("/_bulk"))
        .collect();
    assert_eq!(bulks.len(), 1);
    let q = bulks[0].1.split_once('?').unwrap().1;
    let v = q
        .split('&')
        .find_map(|kv| kv.strip_prefix("timeout="))
        .unwrap();
    let ms: u64 = v
        .strip_suffix("ms")
        .expect("in milliseconds")
        .parse()
        .unwrap();
    assert!(ms > 0 && ms <= 2000, "{v}");
}

/// The index state is two small reads, whatever the index holds: the list of
/// indexes a write begins with too, and the marker's mapping.
#[tokio::test]
async fn index_state_is_two_requests() {
    let c = Canned::start(Duration::ZERO).await;
    let e = c.engine(Duration::ZERO);
    let st = e.reindexer().unwrap().index_state().await.unwrap();
    assert_eq!(
        st,
        IndexState {
            exists: true,
            shape: "s".into(),
            filling: false
        }
    );
    assert_eq!(c.take().len(), 2);
}

// --- What a caller's conditions exclude ----------------------------------------------

/// Every word one edit -- a letter put in, taken out or changed -- from `w`,
/// of the letters of `alphabet`, but `w` and `skip`.
fn near(w: &str, skip: &str, alphabet: &str) -> Vec<String> {
    let rs: Vec<char> = w.chars().collect();
    let mut seen: std::collections::HashSet<String> = [w.to_owned(), skip.to_owned()].into();
    let mut out = Vec::new();
    let mut add = |v: Vec<char>| {
        let s: String = v.into_iter().collect();
        if !s.is_empty() && seen.insert(s.clone()) {
            out.push(s);
        }
    };
    for i in 0..=rs.len() {
        for c in alphabet.chars() {
            add([&rs[..i], &[c], &rs[i..]].concat());
            if i < rs.len() {
                add([&rs[..i], &[c], &rs[i + 1..]].concat());
            }
        }
        if i < rs.len() {
            add([&rs[..i], &rs[i + 1..]].concat());
        }
    }
    out
}

const LATIN: &str = "0123456789abcdefghijklmnopqrstuvwxyz";
const HANGUL: &str = "가나다라마바사아자차카타파하서버의자회실민수김주";

fn alphabet_of(w: &str) -> &'static str {
    if w.chars().any(|c| HANGUL.contains(c)) {
        HANGUL
    } else {
        LATIN
    }
}

/// A row of one tenant found by a letter wrong is found so still once
/// another tenant has written every word a letter from the query. OpenSearch
/// keeps fifty of the terms a fuzzy word expands to by default, chosen across
/// the index.
#[tokio::test]
async fn a_typo_finds_the_same_whatever_other_tenants_wrote() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("fz", |_| {});
    made(&e, "s").await;
    let (mine, theirs, row) = (new_id(), new_id(), new_id());
    e.put(vec![Op::put(doc(row, mine, at(1), [name("abce")]))])
        .await;
    let kind = Kind {
        kind: "robot".into(),
        tenants: Set::only([mine]),
        readable: Set::every(),
        fields: vec![5],
        keys: Vec::new(),
    };
    let before = find(&e, "abcd", std::slice::from_ref(&kind)).await;
    assert_eq!(before, [row], "the caller's row is found by a letter wrong");

    let words = near("abcd", "abce", LATIN);
    let ops = words
        .chunks(20)
        .map(|part| Op::put(doc(new_id(), theirs, at(1), [name(&part.join(" "))])))
        .collect();
    e.put(ops).await;
    assert_eq!(
        find(&e, "abcd", &[kind]).await,
        before,
        "{} words of another tenant one letter from it",
        words.len()
    );
}

/// Every term near a word is taken rather than fifty, and ten thousand of
/// them two letters from a word of seven -- another tenant's -- are an
/// answer, the caller's row in it, and not an error: a rewrite to every term
/// is a filter over their documents, not a clause each.
#[tokio::test]
async fn a_typo_of_ten_thousand_near_terms_is_an_answer() {
    let Some(t) = Cluster::new() else { return };
    let e = t.engine("fz", |_| {});
    made(&e, "s").await;
    let (mine, theirs, row) = (new_id(), new_id(), new_id());
    e.put(vec![Op::put(doc(row, mine, at(1), [name("abxdefh")]))])
        .await;

    let mut seen: std::collections::HashSet<String> = ["abcdefg".into(), "abxdefh".into()].into();
    let mut words = Vec::new();
    for w in near("abcdefg", "", LATIN) {
        for v in near(&w, "", LATIN) {
            if words.len() < 10_000 && seen.insert(v.clone()) {
                words.push(v);
            }
        }
    }
    assert_eq!(words.len(), 10_000);
    let ops: Vec<Op> = words
        .chunks(100)
        .map(|part| Op::put(doc(new_id(), theirs, at(1), [name(&part.join(" "))])))
        .collect();
    for part in ops.chunks(50) {
        e.write(part).await.unwrap();
    }

    let kind = Kind {
        kind: "robot".into(),
        tenants: Set::only([mine]),
        readable: Set::every(),
        fields: vec![5],
        keys: Vec::new(),
    };
    let start = Instant::now();
    let (got, _) = find_in(&e, "abcdefg", Mode::Unspecified, vec![kind.clone()], 10)
        .await
        .unwrap();
    eprintln!(
        "a word two letters from ten thousand terms is answered in {:?}",
        start.elapsed()
    );
    assert_eq!(got, [row]);

    let every = Kind {
        tenants: Set::every(),
        ..kind
    };
    let (got, more) = find_in(&e, "abcdefg", Mode::Unspecified, vec![every], 200)
        .await
        .unwrap();
    assert!(!more);
    assert_eq!(
        got.len(),
        1 + ops.len(),
        "and every row of every tenant holding a term near it is found as well"
    );
}

/// Two deployments that hold the same rows of a caller's, one of them beside
/// hundreds of terms near each word asked for -- in another tenant's rows, in
/// rows of the caller's tenant it may not read, in rows removed, in another
/// type -- answer every query in every mode with the same candidates, in the
/// same order, and say the same of whether there were more.
#[tokio::test]
async fn the_answer_is_the_same_whatever_the_conditions_exclude() {
    the_answer_is_the_same(|_| {}).await;
}

/// The same, with `every_word`.
#[tokio::test]
async fn the_answer_is_the_same_whatever_the_conditions_exclude_finding_by_every_word() {
    the_answer_is_the_same(finding_by_every_word).await;
}

/// The same, with `force_refresh`.
#[tokio::test]
async fn the_answer_is_the_same_whatever_the_conditions_exclude_refreshing_at_once() {
    the_answer_is_the_same(refreshing_at_once).await;
}

async fn the_answer_is_the_same(opts: fn(&mut Config)) {
    let Some(t) = Cluster::new() else { return };
    let alone = t.engine("alone", opts);
    let crowded = t.engine("crowded", opts);
    made(&alone, "s").await;
    made(&crowded, "s").await;
    let (mine, theirs) = (new_id(), new_id());
    let mut r = Seeded(380);

    let words = [
        "pump",
        "pumpkin",
        "squash",
        "garden",
        "gardener",
        "robotarm",
        "widget",
        "서버",
        "의자",
        "회의실",
        "민수",
    ];
    let mut pick = || words[r.below(words.len())].to_owned();

    // The caller's rows, in both: names of a word or two, some a letter off,
    // long text, labels under two keys.
    let mut ops = Vec::new();
    let mut readable = Vec::new();
    let mut r2 = Seeded(381);
    for i in 0..40 {
        let row = new_id();
        readable.push(row);
        let mut n = pick();
        if i % 3 == 0 {
            n = format!("{n} {}", pick());
        }
        if i % 5 == 0 {
            n = near(&n, "", alphabet_of(&n))[r2.below(20)].clone();
        }
        let label = fold(&pick());
        let d = doc(
            row,
            mine,
            at(1),
            [
                name(&n),
                desc(&format!("a {} for the {}", pick(), pick())),
                entry(7, &format!("k{}", i % 2), &label),
            ],
        );
        ops.push(Op::put(d));
    }
    alone.write(&ops).await.unwrap();
    crowded.write(&ops).await.unwrap();

    // What is asked: each word, a letter off, its start, a piece of it, and
    // two words.
    let mut queries = Vec::new();
    for w in words {
        let rs: Vec<char> = w.chars().collect();
        let ns = near(w, "", alphabet_of(w));
        queries.extend([
            w.to_owned(),
            ns[r2.below(ns.len())].clone(),
            ns[r2.below(ns.len())].clone(),
            rs[..rs.len().min(2)].iter().collect(),
        ]);
        if rs.len() > 3 {
            queries.push(rs[..3].iter().collect());
            queries.push(rs[1..rs.len() - 1].iter().collect());
        }
    }
    for _ in 0..6 {
        queries.push(format!("{} {}", pick(), pick()));
    }

    // What only the crowded one holds, every document of it one the
    // conditions exclude: for each word asked, the words a letter from it and
    // words that begin with it.
    let mut excluded = Vec::new();
    for q in queries.iter().filter(|q| !q.contains(' ')) {
        let alt: Vec<char> = alphabet_of(q).chars().collect();
        excluded.extend(near(q, "", alphabet_of(q)));
        for (i, c) in alt.iter().enumerate() {
            excluded.push(format!("{q}{c}"));
            excluded.push(format!("{q}{c}{}", alt[(i * 7) % alt.len()]));
        }
    }
    eprintln!(
        "{} queries; {} excluded words beside them",
        queries.len(),
        excluded.len()
    );
    let mut others = Vec::new();
    let mut removed = Vec::new();
    for part in excluded.chunks(60) {
        let text = part.join(" ");
        let label = entry(7, "k1", &fold(&text));
        let theirs_doc = doc(
            new_id(),
            theirs,
            at(1),
            [name(&text), desc(&text), label.clone()],
        );
        let unreadable = doc(new_id(), mine, at(1), [name(&text), alias(&text), label]);
        let gone = doc(new_id(), mine, at(1), [name(&text)]);
        let mut machine = doc(new_id(), mine, at(1), [name(&text)]);
        machine.kind = "machine".into();
        removed.push(Op::remove("robot", gone.id, at(2)));
        others.extend([
            Op::put(theirs_doc),
            Op::put(unreadable),
            Op::put(gone),
            Op::put(machine),
        ]);
    }
    for part in others.chunks(200) {
        crowded.write(part).await.unwrap();
    }
    for part in removed.chunks(200) {
        crowded.write(part).await.unwrap();
    }

    let all = Kind {
        kind: "robot".into(),
        tenants: Set::only([mine]),
        readable: Set::only(readable.iter().copied()),
        fields: vec![ID_FIELD, 4, 5, 6, 7],
        keys: Vec::new(),
    };
    let keyed = Kind {
        fields: vec![7],
        keys: vec!["k1".into()],
        ..all.clone()
    };
    let (mut answered, mut compared) = (0, 0);
    for q in &queries {
        for mode in [Mode::Unspecified, Mode::Exact, Mode::Prefix, Mode::Contains] {
            for kinds in [vec![all.clone()], vec![keyed.clone(), all.clone()]] {
                for limit in [3, 50] {
                    let query = Query {
                        text: fold(q),
                        mode,
                        kinds: kinds.clone(),
                        limit,
                    };
                    let a = alone.find(&query).await.unwrap();
                    let b = crowded.find(&query).await.unwrap();
                    assert_eq!(a, b, "{mode:?} {q:?}, {} kinds, limit {limit}", kinds.len());
                    compared += 1;
                    if !a.hits.is_empty() {
                        answered += 1;
                    }
                }
            }
        }
    }
    eprintln!("{compared} answers compared, {answered} of them not empty");
    assert!(
        answered > compared / 4,
        "what was compared was mostly answers, not nothing against nothing"
    );
}

/// What the first contact is made again for: nothing said by any node. An
/// account refused and a certificate nobody vouches for are answers.
#[tokio::test]
async fn an_answer_is_told_from_nothing_there() {
    use crate::refusing::{Address, Does::*};
    const NO: &str = "HTTP/1.1 401 Unauthorized\r\ncontent-length: 12\r\n\r\nUnauthorized";
    for (what, scheme, does, nothing) in [
        ("refused", "http", vec![None], true),
        ("reset", "http", vec![Some(Reset)], true),
        ("closed", "http", vec![Some(HangUp)], true),
        ("hung", "http", vec![Some(Hang)], true),
        ("refused twice", "http", vec![None, None], true),
        ("who", "http", vec![Some(Says("", NO))], false),
        (
            "refused, and who",
            "http",
            vec![None, Some(Says("", NO))],
            false,
        ),
        ("no TLS", "https", vec![Some(Says("", NO))], false),
        (
            "no TLS, and refused",
            "https",
            vec![Some(Says("", NO)), None],
            false,
        ),
    ] {
        let nodes: Vec<_> = does
            .into_iter()
            .map(|v| v.map_or_else(Address::refusing, Address::that))
            .collect();
        let c = Config {
            addrs: nodes
                .iter()
                .map(|v| format!("{scheme}://127.0.0.1:{}", v.port))
                .collect(),
            index: "app".into(),
            timeout: Duration::from_secs(1),
            ..Config::default()
        };
        let failed = OpenSearch::new(c).unwrap().contact().await.unwrap_err();
        println!("{what}: {}", failed.said);
        assert_eq!(failed.unreached, nothing, "{what}: {}", failed.said);
    }
}

/// A cluster that comes up as the first refusal is said is opened.
#[tokio::test]
async fn a_cluster_that_comes_up_late_is_opened() {
    use crate::refusing::{Address, Does, logged, when};
    const NONE: &str = "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}";
    let at = Arc::new(Address::refusing());
    let c = Config {
        addrs: vec![format!("http://127.0.0.1:{}", at.port)],
        index: "app".into(),
        ..Config::default()
    };
    let port = format!("127.0.0.1:{} did not answer", at.port);
    let up = at.clone();
    when(&port, move || up.open(Does::Says("", NONE)));
    OpenSearch::open(c).await.unwrap();
    let said = logged(&port);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].starts_with("level=WARN msg=\"search.engine: opensearch: cannot be reached; trying again\" attempt=1 wait=200ms err="),
        "{said:?}"
    );
}
