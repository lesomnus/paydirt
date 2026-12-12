//! What `search` asks of an engine, as cases any engine can be put through:
//! payday's `internal/searchcontract`. One case for each thing the contract on
//! [`Engine`] and on the abilities beside it says an engine guarantees, named
//! for it.
//!
//! The engine in memory ([`super::memory::Memory`]) is the contract stated as
//! code, and an adapter is the contract kept by something else; the two are
//! put through the same cases (this module's tests put the engine in memory
//! through them, an adapter's tests put itself), so that where they disagree
//! one of them is wrong and a case says which. A behaviour the engine in
//! memory models and no case here holds an adapter to is a behaviour the two
//! may differ in unseen.
//!
//! Public, beside the engine in memory, so that an adapter's tests and an
//! app's can put an engine through it.
use super::{Degree, ID_FIELD, Line, Mode, degree, engine::*, fold, id as id_text};
use crate::{has_domain, mint};
use futures_util::{FutureExt, future::BoxFuture};
use std::{
    any::Any, collections::BTreeSet, future::Future, panic::AssertUnwindSafe, sync::Arc,
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep, timeout_at},
};

/// One engine of a deployment, as one process has it. Its engine has every
/// ability `search` asks for beside [`Engine`]: [`TenantRemover`],
/// [`Reindexer`], [`Counter`] and [`IndexRemover`].
pub struct Proc {
    pub engine: Arc<dyn Engine>,
    /// Makes the next call of this engine that writes or begins -- write,
    /// remove_tenant, begin, a fill's write or swap -- wait for `held` once it
    /// has read which indexes it acts on, and before it changes anything. Only
    /// the first such call is held.
    ///
    /// A call dropped while it waits is a call that ended, and changes
    /// nothing. It is how a case puts another call -- a swap, a begin, a
    /// remove_indexes -- between a call's beginning and its acting, which is
    /// where "chosen as it begins" is a promise and not a race.
    pub hold: Box<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>,
}

/// The deployments of one case.
pub trait Scope: Send {
    /// An engine of the deployment `name` (lower-case letters and dashes; one
    /// may begin with another and a dash): two calls with one name are two
    /// processes of one deployment, sharing its index; two names are two
    /// deployments on one engine. `one` and `one-two` are a deployment and one
    /// the first must never reach.
    fn engine(&mut self, name: &str) -> BoxFuture<'_, Proc>;
    /// Ends the case: removes what it made.
    fn close(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// One case: what it asks of the engines `scope` makes.
pub type Case = for<'a> fn(&'a mut dyn Scope) -> BoxFuture<'a, ()>;

/// Puts the engines `scope` makes through every case, one after another, each
/// case with a scope of its own; panics naming the cases that failed.
pub async fn run(scope: impl Fn() -> Box<dyn Scope>) {
    let mut failed = Vec::new();
    for (name, case) in CASES {
        if let Err(why) = attempt(*case, scope()).await {
            failed.push(format!("{name}: {why}"));
        }
    }
    assert!(
        failed.is_empty(),
        "the engine breaks the search contract in {} of {} cases:\n{}",
        failed.len(),
        CASES.len(),
        failed.join("\n")
    );
}

/// Puts the engines `scope` makes through `case` alone, as [`run`] does each:
/// for a test of each case of its own.
pub async fn run_one(case: Case, scope: Box<dyn Scope>) {
    if let Err(why) = attempt(case, scope).await {
        panic!("{why}");
    }
}

/// `case` in `scope`, and `scope` closed whether it failed or not; why it
/// failed.
async fn attempt(case: Case, mut scope: Box<dyn Scope>) -> Result<(), String> {
    let ran = AssertUnwindSafe(case(&mut *scope)).catch_unwind().await;
    let closed = AssertUnwindSafe(scope.close()).catch_unwind().await;
    ran.and(closed).map_err(said)
}

/// What a panic said.
fn said(why: Box<dyn Any + Send>) -> String {
    match why.downcast::<String>() {
        Ok(why) => *why,
        Err(why) => why
            .downcast_ref::<&str>()
            .map_or("a panic that said nothing", |why| why)
            .into(),
    }
}

macro_rules! cases {
    ($($case:ident),* $(,)?) => {
        /// Every case, by name, in the order [`run`] puts an engine through them.
        pub const CASES: &[(&str, Case)] = &[$((stringify!($case), |s| Box::pin($case(s)))),*];
    };
}

cases![
    write_with_no_index_writes_nothing,
    find_with_no_index_answers_err_no_index,
    write_applies_ops_in_order,
    an_older_write_never_replaces_a_newer,
    of_two_writes_of_one_version_the_later_is_kept,
    a_removal_is_remembered,
    removing_what_is_not_there_is_no_error,
    write_reaches_every_live_index,
    write_from_every_process_reaches_a_fill_begun_in_another,
    find_never_answers_from_an_index_being_filled,
    the_new_index_remembers_removals,
    index_state_says_what_answers_and_what_is_beside,
    begin_removes_what_an_earlier_fill_left,
    swap_puts_the_new_in_place_of_the_old,
    abandon_removes_the_new_and_the_old_answers,
    find_holds_every_tenants_condition,
    find_holds_every_readable_condition,
    find_searches_only_the_named_fields,
    find_searches_only_the_named_keys,
    find_holds_the_limit_across_kinds_and_says_whether_there_were_more,
    find_answers_a_row_once_however_many_kinds_let_it_through,
    find_matches_the_identifier_after_id_query,
    find_compares_no_identifier_with_a_short_query,
    literal_modes_answer_a_superset_of_match,
    count_counts_the_index_that_answers,
    remove_indexes_removes_this_deployments_and_no_others,
    remove_tenant_takes_out_every_document_and_removal_of_it,
    remove_tenant_reaches_every_live_index_chosen_as_it_begins,
    a_tenant_put_back_at_once_is_found,
    a_removal_of_a_row_put_in_the_same_write_goes_with_its_tenant,
    a_removal_of_a_fills_put_goes_with_its_tenant,
    a_write_held_across_a_swap_lands_in_the_index_that_answers_after,
    two_fills_at_once_are_work_wasted_and_neither_removes_the_others,
    a_begin_held_across_a_swap_leaves_the_index_swapped_in_answering,
    a_swap_removes_no_fill_begun_meanwhile,
    a_write_held_past_its_deadline_lands_not_at_all,
    a_removal_written_twice_is_harmless,
    a_write_after_the_indexes_were_removed_makes_none,
];

/// The domains the cases' identifiers are minted in; any will do.
const ROBOT_DOMAIN: u8 = 91;
const MACHINE_DOMAIN: u8 = 92;
const TENANT_DOMAIN: u8 = 93;

/// The fields of a document here: the identifier, a name, long text and a map.
const FIELD_NAME: i32 = 5;
const FIELD_DESC: i32 = 6;
const FIELD_LABELS: i32 = 7;

/// 2026-12-05T09:00:00Z, in microseconds since the Unix epoch.
const T0: i64 = 1_796_461_200_000_000;

/// A version `n` microseconds past [`T0`].
fn at(n: i64) -> i64 {
    T0 + n
}

fn new_tenant() -> Id {
    mint(TENANT_DOMAIN)
}

/// A document of `kind` in `tenant`, of version `v`, named `name`.
fn row(kind: &str, id: Id, tenant: Id, v: i64, name: &str) -> Doc {
    Doc {
        kind: kind.into(),
        id,
        tenant,
        version: v,
        lines: vec![
            line(ID_FIELD, "", &id_text(&id)),
            line(FIELD_NAME, "", name),
        ],
    }
}

fn line(field: i32, key: &str, text: &str) -> Line {
    Line {
        field,
        key: key.into(),
        text: text.into(),
    }
}

/// What every engine put through the cases has.
const ABLE: &str = "an engine put through the search contract has every ability search asks for";

fn tenant_remover(e: &Arc<dyn Engine>) -> &dyn TenantRemover {
    e.tenant_remover().expect(ABLE)
}

fn reindexer(e: &Arc<dyn Engine>) -> &dyn Reindexer {
    e.reindexer().expect(ABLE)
}

fn counter(e: &Arc<dyn Engine>) -> &dyn Counter {
    e.counter().expect(ABLE)
}

fn index_remover(e: &Arc<dyn Engine>) -> &dyn IndexRemover {
    e.index_remover().expect(ABLE)
}

/// An engine of the deployment `name`, for a case that holds none of its calls.
async fn new(s: &mut dyn Scope, name: &str) -> Arc<dyn Engine> {
    s.engine(name).await.engine
}

/// `new(s, name)` with an index made for `shape` and nothing in it.
async fn fresh(s: &mut dyn Scope, name: &str, shape: &str) -> Arc<dyn Engine> {
    let e = new(s, name).await;
    made(&e, shape).await;
    e
}

/// Removes every index `e` has and makes one for `shape`.
async fn made(e: &Arc<dyn Engine>, shape: &str) {
    index_remover(e)
        .remove_indexes()
        .await
        .expect("remove_indexes");
    begin(e, shape).await.swap().await.expect("swap");
}

async fn begin(e: &Arc<dyn Engine>, shape: &str) -> Box<dyn Fill> {
    reindexer(e).begin(shape).await.expect("begin")
}

async fn state(e: &Arc<dyn Engine>) -> IndexState {
    reindexer(e).index_state().await.expect("index_state")
}

/// An index of `shape` answers, and another is being filled beside it or not.
fn answers(shape: &str, filling: bool) -> IndexState {
    IndexState {
        exists: true,
        shape: shape.into(),
        filling,
    }
}

/// How many documents of a type the index that answers holds, read once.
async fn count(e: &Arc<dyn Engine>) -> impl Fn(&str) -> usize + Send + Sync {
    let n = counter(e).count().await.expect("count");
    move |kind| n.get(kind).copied().unwrap_or(0)
}

/// A kind of `kind` that lets every row through, matched in the name.
fn every(kind: &str) -> Kind {
    Kind {
        kind: kind.into(),
        tenants: Set::every(),
        readable: Set::every(),
        fields: vec![FIELD_NAME],
        keys: Vec::new(),
    }
}

/// The rows of `kind` whose name is `name`, as identifiers.
async fn named(e: &Arc<dyn Engine>, name: &str, kind: Kind) -> Vec<String> {
    let found = e
        .find(&Query {
            text: name.into(),
            mode: Mode::Exact,
            kinds: vec![kind],
            limit: 1000,
        })
        .await
        .expect("find");
    assert!(!found.more);
    ids(&found.hits)
}

/// The rows a find answered, as identifiers.
fn ids(cs: &[Candidate]) -> Vec<String> {
    sorted(&cs.iter().map(|c| c.id).collect::<Vec<_>>())
}

/// Identifiers as a log writes them, in the order of their bytes.
fn sorted(vs: &[Id]) -> Vec<String> {
    let mut vs = vs.to_vec();
    vs.sort();
    vs.iter()
        .map(|v| uuid::Uuid::from_bytes(*v).to_string())
        .collect()
}

/// No identifiers at all.
const NONE: [String; 0] = [];

/// What a case writes to: an engine, or a fill.
trait Writes: Sync {
    fn ops<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()>;
}

impl Writes for Arc<dyn Engine> {
    fn ops<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        self.write(ops)
    }
}

impl Writes for Box<dyn Fill> {
    fn ops<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        self.write(ops)
    }
}

async fn write(w: &impl Writes, ops: &[Op]) {
    w.ops(ops).await.expect("write");
}

/// [`Engine::write`]: "With none at all it writes nothing, and that is not an
/// error."
async fn write_with_no_index_writes_nothing(s: &mut dyn Scope) {
    let e = new(s, "one").await;
    index_remover(&e)
        .remove_indexes()
        .await
        .expect("remove_indexes");
    let id = mint(ROBOT_DOMAIN);
    write(
        &e,
        &[Op::put(row("robot", id, new_tenant(), at(1), "nowhere"))],
    )
    .await;

    let f = begin(&e, "s").await;
    f.swap().await.expect("swap");
    assert_eq!(
        named(&e, "nowhere", every("robot")).await,
        NONE,
        "the put before any index was kept nowhere"
    );
    let n = count(&e).await;
    assert_eq!(n("robot"), 0);
}

/// [`Engine::find`]: "An engine with no index to answer from yet answers
/// [`Error::NoIndex`]", and [`Counter::count`] as well.
async fn find_with_no_index_answers_err_no_index(s: &mut dyn Scope) {
    let e = new(s, "one").await;
    index_remover(&e)
        .remove_indexes()
        .await
        .expect("remove_indexes");
    let q = Query {
        text: "a".into(),
        mode: Mode::Unspecified,
        kinds: vec![every("robot")],
        limit: 1,
    };
    assert_eq!(e.find(&q).await.err(), Some(Error::NoIndex));
    assert_eq!(counter(&e).count().await.err(), Some(Error::NoIndex));

    // And a fill begun is not an index that answers.
    let f = begin(&e, "s").await;
    assert_eq!(e.find(&q).await.err(), Some(Error::NoIndex));
    f.swap().await.expect("swap");
    e.find(&q).await.expect("find");
}

/// [`Engine::write`]: "Write applies `ops` in order."
async fn write_applies_ops_in_order(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(
        &e,
        &[
            Op::put(row("robot", id, tn, at(1), "first")),
            Op::remove("robot", id, at(2)),
            Op::put(row("robot", id, tn, at(3), "third")),
        ],
    )
    .await;
    assert_eq!(named(&e, "first", every("robot")).await, NONE);
    assert_eq!(named(&e, "third", every("robot")).await, sorted(&[id]));
}

/// [`Engine::write`]: "A put or a removal older than what the engine holds of
/// its row ... is dropped, and that is not an error."
async fn an_older_write_never_replaces_a_newer(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(&e, &[Op::put(row("robot", id, tn, at(2), "newer"))]).await;
    write(&e, &[Op::put(row("robot", id, tn, at(1), "older"))]).await;
    assert_eq!(named(&e, "older", every("robot")).await, NONE);
    assert_eq!(named(&e, "newer", every("robot")).await, sorted(&[id]));

    write(&e, &[Op::remove("robot", id, at(1))]).await;
    assert_eq!(
        named(&e, "newer", every("robot")).await,
        sorted(&[id]),
        "an older removal is dropped too"
    );
}

/// [`Op`]: "Of two writes of one version the later is kept."
async fn of_two_writes_of_one_version_the_later_is_kept(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(&e, &[Op::put(row("robot", id, tn, at(5), "earlier"))]).await;
    write(&e, &[Op::put(row("robot", id, tn, at(5), "later"))]).await;
    assert_eq!(named(&e, "earlier", every("robot")).await, NONE);
    assert_eq!(named(&e, "later", every("robot")).await, sorted(&[id]));
}

/// [`Op`]: "An engine remembers a removal's version at least as long as an
/// older put of the row can still be on its way." A put older than a removal
/// is dropped, however long after the removal it lands; a newer one puts the
/// row back.
async fn a_removal_is_remembered(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(&e, &[Op::put(row("robot", id, tn, at(1), "kept"))]).await;
    write(&e, &[Op::remove("robot", id, at(3))]).await;
    assert_eq!(named(&e, "kept", every("robot")).await, NONE);

    write(&e, &[Op::put(row("robot", id, tn, at(2), "late"))]).await;
    assert_eq!(
        named(&e, "late", every("robot")).await,
        NONE,
        "a put older than the removal does not bring the row back"
    );

    write(&e, &[Op::put(row("robot", id, tn, at(4), "back"))]).await;
    assert_eq!(named(&e, "back", every("robot")).await, sorted(&[id]));
}

/// [`Engine::write`]: "neither is removing a row it holds nothing of."
async fn removing_what_is_not_there_is_no_error(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let id = mint(ROBOT_DOMAIN);
    write(&e, &[Op::remove("robot", id, at(1))]).await;
    write(&e, &[Op::remove("never", mint(ROBOT_DOMAIN), at(1))]).await;
    let n = count(&e).await;
    assert_eq!(n("robot"), 0, "a removal is not a document");
}

/// [`Engine::write`]: "It writes to every index the engine keeps for the
/// deployment: the one that answers, and one being filled beside it."
async fn write_reaches_every_live_index(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let tn = new_tenant();
    let (before, during, filled) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(&e, &[Op::put(row("robot", before, tn, at(1), "w"))]).await;

    let f = begin(&e, "s2").await;
    write(&e, &[Op::put(row("robot", during, tn, at(1), "w"))]).await;
    write(&f, &[Op::put(row("robot", filled, tn, at(1), "w"))]).await;
    assert_eq!(
        named(&e, "w", every("robot")).await,
        sorted(&[before, during]),
        "the old answers, written to by Write"
    );

    f.swap().await.expect("swap");
    assert_eq!(
        named(&e, "w", every("robot")).await,
        sorted(&[during, filled]),
        "the new answers, written to by Write and by the fill"
    );
}

/// [`Reindexer`]: "every Engine.Write that begins after Begin answered, in any
/// process of the deployment, reaches it." Two processes write; a third began
/// the fill.
async fn write_from_every_process_reaches_a_fill_begun_in_another(s: &mut dyn Scope) {
    let one = fresh(s, "one", "s1").await;
    let (two, three) = (new(s, "one").await, new(s, "one").await);
    let tn = new_tenant();

    // Each has written before, so that whatever a process could keep of the
    // indexes it wrote to, it has.
    write(
        &one,
        &[Op::put(row("robot", mint(ROBOT_DOMAIN), tn, at(1), "warm"))],
    )
    .await;
    write(
        &two,
        &[Op::put(row("robot", mint(ROBOT_DOMAIN), tn, at(1), "warm"))],
    )
    .await;

    let f = begin(&three, "s2").await;
    let (a, b) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    let m = mint(MACHINE_DOMAIN);
    write(&one, &[Op::put(row("robot", a, tn, at(1), "p"))]).await;
    write(
        &two,
        &[
            Op::put(row("robot", b, tn, at(1), "p")),
            Op::put(row("machine", m, tn, at(1), "p")),
        ],
    )
    .await;
    f.swap().await.expect("swap");

    assert_eq!(named(&one, "p", every("robot")).await, sorted(&[a, b]));
    assert_eq!(
        named(&two, "p", every("machine")).await,
        sorted(&[m]),
        "a type the answering index had none of"
    );
    assert_eq!(
        named(&three, "warm", every("robot")).await,
        NONE,
        "what was written before Begin is the fill's to write"
    );
}

/// [`Reindexer`]: "Find answers from the index that answers, never from one
/// being filled."
async fn find_never_answers_from_an_index_being_filled(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let f = begin(&e, "s2").await;
    let id = mint(ROBOT_DOMAIN);
    write(
        &f,
        &[Op::put(row("robot", id, new_tenant(), at(1), "filled"))],
    )
    .await;
    assert_eq!(named(&e, "filled", every("robot")).await, NONE);
    let n = count(&e).await;
    assert_eq!(n("robot"), 0, "nor counts it");
    f.swap().await.expect("swap");
    assert_eq!(named(&e, "filled", every("robot")).await, sorted(&[id]));
}

/// [`Reindexer`]: "A removal written to it is remembered by it, as by the one
/// that answers." A removal written while the fill runs, and a put of the
/// fill's read before it and landing after.
async fn the_new_index_remembers_removals(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(&e, &[Op::put(row("robot", id, tn, at(1), "gone"))]).await;
    let f = begin(&e, "s2").await;
    write(&e, &[Op::remove("robot", id, at(3))]).await;
    write(&f, &[Op::put(row("robot", id, tn, at(2), "gone"))]).await;
    f.swap().await.expect("swap");
    assert_eq!(named(&e, "gone", every("robot")).await, NONE);
}

/// [`IndexState`]: `exists`, `shape` and `filling` as a reindex goes.
async fn index_state_says_what_answers_and_what_is_beside(s: &mut dyn Scope) {
    let e = new(s, "one").await;
    index_remover(&e)
        .remove_indexes()
        .await
        .expect("remove_indexes");
    assert_eq!(state(&e).await, IndexState::default());

    let f = begin(&e, "1-aaaa").await;
    assert_eq!(
        state(&e).await,
        IndexState {
            filling: true,
            ..Default::default()
        }
    );
    f.swap().await.expect("swap");
    assert_eq!(state(&e).await, answers("1-aaaa", false));

    let f = begin(&e, "1-bbbb").await;
    assert_eq!(state(&e).await, answers("1-aaaa", true));
    f.abandon().await.expect("abandon");
    assert_eq!(state(&e).await, answers("1-aaaa", false));

    let f = begin(&e, "1-cccc").await;
    f.swap().await.expect("swap");
    assert_eq!(state(&e).await, answers("1-cccc", false));
}

/// [`Reindexer`]: Begin removes "any that a fill which stopped part way left
/// beside it, in this process or another".
async fn begin_removes_what_an_earlier_fill_left(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let left = mint(ROBOT_DOMAIN);
    let other = new(s, "one").await;
    let f1 = begin(&other, "s2").await;
    write(
        &f1,
        &[Op::put(row("robot", left, new_tenant(), at(1), "left"))],
    )
    .await;

    let f2 = begin(&e, "s3").await;
    assert!(
        f1.write(&[Op::put(row(
            "robot",
            mint(ROBOT_DOMAIN),
            new_tenant(),
            at(1),
            "left"
        ))])
        .await
        .is_err(),
        "the earlier fill's index is gone"
    );
    f2.swap().await.expect("swap");
    assert_eq!(named(&e, "left", every("robot")).await, NONE);
    assert_eq!(state(&e).await, answers("s3", false));
}

/// [`Fill::swap`]: "makes the new index the one that answers ... and then
/// removes the old one."
async fn swap_puts_the_new_in_place_of_the_old(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let old = mint(ROBOT_DOMAIN);
    write(
        &e,
        &[Op::put(row("robot", old, new_tenant(), at(1), "old"))],
    )
    .await;
    let f = begin(&e, "s2").await;
    assert_eq!(named(&e, "old", every("robot")).await, sorted(&[old]));
    f.swap().await.expect("swap");
    assert_eq!(
        named(&e, "old", every("robot")).await,
        NONE,
        "the new one answers, and it was not filled with the old row"
    );
    assert!(!state(&e).await.filling, "and the old one is gone");
}

/// [`Fill::abandon`]: "removes the new index; the old one answers as before."
async fn abandon_removes_the_new_and_the_old_answers(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (old, filled) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(&e, &[Op::put(row("robot", old, new_tenant(), at(1), "a"))]).await;
    let f = begin(&e, "s2").await;
    write(
        &f,
        &[Op::put(row("robot", filled, new_tenant(), at(1), "a"))],
    )
    .await;
    f.abandon().await.expect("abandon");
    assert_eq!(named(&e, "a", every("robot")).await, sorted(&[old]));
    assert_eq!(state(&e).await, answers("s1", false));
}

/// [`Kind::tenants`]: a filter, of the default [`Set`] nothing, of
/// [`Set::every`] every tenant and rows in none, of [`Set::only`] those listed
/// -- the zero identifier among them, which is rows in none.
async fn find_holds_every_tenants_condition(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (ta, tb) = (new_tenant(), new_tenant());
    let (a, b, none) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(
        &e,
        &[
            Op::put(row("robot", a, ta, at(1), "t")),
            Op::put(row("robot", b, tb, at(1), "t")),
            Op::put(row("robot", none, [0; 16], at(1), "t")),
        ],
    )
    .await;
    let with = async |tenants: Set| {
        let mut k = every("robot");
        k.tenants = tenants;
        named(&e, "t", k).await
    };
    assert_eq!(
        with(Set::default()).await,
        NONE,
        "the zero Set lets nothing through"
    );
    assert_eq!(with(Set::only([])).await, NONE, "nor does a Set of none");
    assert_eq!(with(Set::every()).await, sorted(&[a, b, none]));
    assert_eq!(with(Set::only([ta])).await, sorted(&[a]));
    assert_eq!(with(Set::only([ta, tb])).await, sorted(&[a, b]));
    assert_eq!(with(Set::only([[0; 16]])).await, sorted(&[none]));
    assert_eq!(with(Set::only([new_tenant()])).await, NONE);
}

/// [`Kind::readable`]: a filter, and the default [`Set`] nothing.
async fn find_holds_every_readable_condition(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    let (a, b, c) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(
        &e,
        &[
            Op::put(row("robot", a, tn, at(1), "r")),
            Op::put(row("robot", b, tn, at(1), "r")),
            Op::put(row("robot", c, tn, at(1), "r")),
        ],
    )
    .await;
    let with = async |readable: Set| {
        let mut k = every("robot");
        k.readable = readable;
        named(&e, "r", k).await
    };
    assert_eq!(with(Set::default()).await, NONE);
    assert_eq!(with(Set::only([])).await, NONE);
    assert_eq!(with(Set::every()).await, sorted(&[a, b, c]));
    assert_eq!(
        with(Set::only([a, c, mint(ROBOT_DOMAIN)])).await,
        sorted(&[a, c])
    );
}

/// [`Kind::fields`]: "a line of a field not here is not [matched]. None named,
/// none is matched."
async fn find_searches_only_the_named_fields(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    let (in_name, in_desc) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    let mut d = row("robot", in_desc, tn, at(1), "other");
    d.lines.push(line(FIELD_DESC, "", "field"));
    write(
        &e,
        &[
            Op::put(row("robot", in_name, tn, at(1), "field")),
            Op::put(d),
        ],
    )
    .await;
    let with = async |fields: Vec<i32>| {
        let mut k = every("robot");
        k.fields = fields;
        named(&e, "field", k).await
    };
    assert_eq!(with(vec![]).await, NONE);
    assert_eq!(with(vec![FIELD_NAME]).await, sorted(&[in_name]));
    assert_eq!(with(vec![FIELD_DESC]).await, sorted(&[in_desc]));
    assert_eq!(
        with(vec![FIELD_NAME, FIELD_DESC]).await,
        sorted(&[in_name, in_desc])
    );
    assert_eq!(with(vec![8]).await, NONE, "a field no document has");
}

/// [`Kind::keys`]: "Keys are the keys of a map field's entries that are
/// matched ... None named is every key." Keys and values with what a query
/// language would read as syntax, matched as they are.
async fn find_searches_only_the_named_keys(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    let (a, b) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    let mut da = row("robot", a, tn, at(1), "a");
    da.lines.extend([
        line(FIELD_LABELS, "cad/file", "cover 100%_x"),
        line(FIELD_LABELS, r#"k"%_*?\-"#, "plain"),
    ]);
    let mut db = row("robot", b, tn, at(1), "b");
    db.lines.push(line(FIELD_LABELS, "owner", "cover 100%_x"));
    write(&e, &[Op::put(da), Op::put(db)]).await;
    let with = async |text: &str, keys: &[&str]| {
        let mut k = every("robot");
        k.fields = vec![FIELD_LABELS];
        k.keys = keys.iter().map(|k| k.to_string()).collect();
        named(&e, text, k).await
    };
    assert_eq!(with("cover 100%_x", &[]).await, sorted(&[a, b]));
    assert_eq!(with("cover 100%_x", &["cad/file"]).await, sorted(&[a]));
    assert_eq!(with("cover 100%_x", &["owner"]).await, sorted(&[b]));
    assert_eq!(
        with("cover 100%_x", &["cad/*"]).await,
        NONE,
        "a key is a name, not a pattern"
    );
    assert_eq!(
        with("plain", &["cad/file"]).await,
        NONE,
        "a key and the value it holds are one entry's"
    );
    assert_eq!(with("plain", &[r#"k"%_*?\-"#]).await, sorted(&[a]));
    assert_eq!(with("cover 100%_x", &["nobody"]).await, NONE);
}

/// [`Engine::find`]: "at most q.Limit of them, and whether there were more
/// past those"; a limit of zero says only whether there were any.
async fn find_holds_the_limit_across_kinds_and_says_whether_there_were_more(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    for _ in 0..3 {
        write(
            &e,
            &[Op::put(row("robot", mint(ROBOT_DOMAIN), tn, at(1), "many"))],
        )
        .await;
    }
    for _ in 0..2 {
        write(
            &e,
            &[Op::put(row(
                "machine",
                mint(MACHINE_DOMAIN),
                tn,
                at(1),
                "many",
            ))],
        )
        .await;
    }
    let kinds = vec![every("robot"), every("machine")];
    let query = |text: &str, kinds: &[Kind], limit| Query {
        text: text.into(),
        mode: Mode::Exact,
        kinds: kinds.to_vec(),
        limit,
    };
    for (limit, n, more) in [
        (0, 0, true),
        (1, 1, true),
        (3, 3, true),
        (4, 4, true),
        (5, 5, false),
        (6, 5, false),
    ] {
        let found = e.find(&query("many", &kinds, limit)).await.expect("find");
        assert_eq!(found.hits.len(), n, "limit {limit}");
        assert_eq!(found.more, more, "limit {limit}");
    }
    let found = e.find(&query("nothing", &kinds, 0)).await.expect("find");
    assert_eq!(ids(&found.hits), NONE);
    assert!(!found.more);
    let found = e.find(&query("many", &[], 10)).await.expect("find");
    assert_eq!(
        ids(&found.hits),
        NONE,
        "a query with no kinds matches nothing"
    );
    assert!(!found.more);
}

/// [`Query::kinds`]: "A row a type named twice lets through is one candidate."
async fn find_answers_a_row_once_however_many_kinds_let_it_through(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    let (a, b) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(
        &e,
        &[
            Op::put(row("robot", a, tn, at(1), "twice")),
            Op::put(row("robot", b, tn, at(1), "twice")),
        ],
    )
    .await;
    let (k1, mut k2) = (every("robot"), every("robot"));
    k2.readable = Set::only([a]);
    let query = |limit| Query {
        text: "twice".into(),
        mode: Mode::Exact,
        kinds: vec![k1.clone(), k2.clone()],
        limit,
    };
    let found = e.find(&query(10)).await.expect("find");
    assert!(!found.more);
    assert_eq!(ids(&found.hits), sorted(&[a, b]));
    let found = e.find(&query(2)).await.expect("find");
    assert!(
        !found.more,
        "the row two kinds let through is counted once against the limit"
    );
    assert_eq!(found.hits.len(), 2);
}

/// The identifier's line is matched after [`super::id_query`]: the first eight
/// digits, the last eight, with the dashes a log writes.
async fn find_matches_the_identifier_after_id_query(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let id = mint(ROBOT_DOMAIN);
    write(&e, &[Op::put(row("robot", id, new_tenant(), at(1), "id"))]).await;
    let mut k = every("robot");
    k.fields = vec![ID_FIELD];
    let full = uuid::Uuid::from_bytes(id).to_string();
    let hex = id_text(&id);
    let last = &full[full.len() - 8..];
    let query = |text: &str, mode| Query {
        text: text.into(),
        mode,
        kinds: vec![k.clone()],
        limit: 10,
    };
    for (text, mode) in [
        (&full[..8], Mode::Prefix),
        (&full[..8], Mode::Contains),
        (last, Mode::Contains),
        (&full[4..13], Mode::Contains), // across a dash
        (&full[..], Mode::Exact),
        (&hex[..], Mode::Exact),
        (last, Mode::Unspecified),
    ] {
        let found = e.find(&query(text, mode)).await.expect("find");
        assert_eq!(ids(&found.hits), sorted(&[id]), "{mode:?} {text:?}");
    }
    let found = e.find(&query(last, Mode::Prefix)).await.expect("find");
    assert_eq!(ids(&found.hits), NONE);
}

/// [`Engine::find`]: "The line at IDField it compares as Line.Match does, and
/// so not at all with a query that is fewer than MinIDQuery letters after
/// IDQuery, in every mode and whether or not the kind names only that field: a
/// kind left with nothing to match matches no row, never every row." Here
/// [`ID_FIELD`], [`Line::degree`], [`super::MIN_ID_QUERY`] and
/// [`super::id_query`].
///
/// Rows whose identifiers hold `0057` -- at their start, inside them, and
/// across a byte -- and one whose name does and whose identifier does not: a
/// person typing the digits of a number finds the named row alone. A kind that
/// names only the identifier is asked nothing an engine could answer, and
/// answers no row rather than every row.
///
/// Seven letters of an identifier are compared with no identifier; with the
/// name they are, and what the name answers is the engine's in the unspecified
/// mode, which is whatever it thinks best. OpenSearch reads `cd0057e` as the
/// words `c`, `d`, `0057` and `e` -- nori cuts where letters turn to digits --
/// and one of them is the name's first, so it answers the named row; the
/// engine in memory reads the mode as Contains and does not. Both keep the
/// contract, so what is held with the name beside the identifier is that the
/// identifier adds nothing to what the name alone answers, and no row at all
/// only in the literal modes, which [`degree`] defines. Held as "no row" in
/// every mode, this failed one OpenSearch run in seven (payday#407): the
/// letters beside `0057` were the random part of the identifier, and a run
/// failed when both were letters. They are written here, `d0057e` and `0057e`,
/// so that every run asks what that one did. `0057e` at the start was not
/// luck's but the calendar's: the fifth digit is the clock's, one value for
/// three days, a letter for eighteen days in every fifty -- from 2026-12-22
/// 23:04 UTC to 2027-01-10, the next time -- and every run in those days would
/// have failed.
async fn find_compares_no_identifier_with_a_short_query(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();

    let holding = |at: usize, digits: &str| -> Id {
        let id = mint(ROBOT_DOMAIN);
        let mut h = id_text(&id).into_bytes();
        h[at..at + digits.len()].copy_from_slice(digits.as_bytes());
        let v: Id = hex::decode(&h)
            .expect("hex digits")
            .try_into()
            .expect("sixteen bytes");
        assert!(
            has_domain(&v, ROBOT_DOMAIN),
            "the digits written are not the version, variant or domain"
        );
        v
    };
    // The rest of each is random, so the eight letters `start` is found by,
    // and the eight `inside` is, could be in another of them by chance (one
    // in 16^3 for each): minted again until each is its own.
    let (start, inside, across) = loop {
        let (start, inside, across) = (
            holding(0, "0057e"),
            holding(23, "d0057e"),
            holding(21, "0057"),
        );
        let (s, i) = (id_text(&start), id_text(&inside));
        let (s8, i8) = (&s[..8], &i[22..30]);
        if ![&inside, &across].iter().any(|v| id_text(v).contains(s8))
            && ![&start, &across].iter().any(|v| id_text(v).contains(i8))
        {
            break (start, inside, across);
        }
    };
    let mut named = mint(ROBOT_DOMAIN);
    while id_text(&named).contains("0057") {
        named = mint(ROBOT_DOMAIN);
    }
    write(
        &e,
        &[
            Op::put(row("robot", start, tn, at(1), "crane")),
            Op::put(row("robot", inside, tn, at(1), "crane")),
            Op::put(row("robot", across, tn, at(1), "crane")),
            Op::put(row("robot", named, tn, at(1), "0057-motor")),
        ],
    )
    .await;

    let (mut both, mut id_only, name_only) = (every("robot"), every("robot"), every("robot"));
    both.fields = vec![ID_FIELD, FIELD_NAME];
    id_only.fields = vec![ID_FIELD];
    let find = async |text: &str, mode: Mode, kinds: &[&Kind]| {
        let found = e
            .find(&Query {
                text: text.into(),
                mode,
                kinds: kinds.iter().map(|k| (*k).clone()).collect(),
                limit: 10,
            })
            .await
            .unwrap_or_else(|err| panic!("{mode:?} {text:?}: {err}"));
        assert!(!found.more);
        ids(&found.hits)
    };

    for mode in [Mode::Unspecified, Mode::Exact, Mode::Prefix, Mode::Contains] {
        let want = if mode == Mode::Exact {
            sorted(&[])
        } else {
            sorted(&[named])
        };
        assert_eq!(
            find("0057", mode, &[&both]).await,
            want,
            "{mode:?}: the identifiers holding it are not found, the name is"
        );
        assert_eq!(find("0057", mode, &[&name_only]).await, want, "{mode:?}");
        assert_eq!(
            find("0057", mode, &[&id_only, &name_only]).await,
            want,
            "{mode:?}: a kind with nothing to match beside one with"
        );
        assert_eq!(
            find("0057", mode, &[&id_only]).await,
            NONE,
            "{mode:?}: a kind naming only the identifier, with a short query"
        );

        // Seven letters of an identifier, and seven once a log's dashes and
        // spaces are out: no more than four.
        let h = id_text(&inside);
        for q in [
            h[22..29].to_string(),
            format!("{}-{} {}", &h[22..25], &h[25..27], &h[27..29]),
            id_text(&start)[..7].to_string(),
        ] {
            assert_eq!(find(&q, mode, &[&id_only]).await, NONE, "{mode:?} {q:?}");
            assert_eq!(
                find(&q, mode, &[&both]).await,
                find(&q, mode, &[&name_only]).await,
                "{mode:?} {q:?}: the identifier beside the name adds nothing"
            );
            if mode != Mode::Unspecified {
                assert_eq!(find(&q, mode, &[&both]).await, NONE, "{mode:?} {q:?}");
            }
        }
    }

    // Eight are compared, dashes and spaces aside, as before.
    let h = id_text(&inside);
    for mode in [Mode::Unspecified, Mode::Contains] {
        assert_eq!(
            find(&h[22..30], mode, &[&id_only]).await,
            sorted(&[inside]),
            "{mode:?}"
        );
        assert_eq!(
            find(&format!("{}-{}", &h[22..26], &h[26..30]), mode, &[&id_only]).await,
            sorted(&[inside]),
            "{mode:?}"
        );
    }
    for mode in [Mode::Prefix, Mode::Contains] {
        assert_eq!(
            find(&id_text(&start)[..8], mode, &[&id_only]).await,
            sorted(&[start]),
            "{mode:?}"
        );
    }
}

/// [`Query::mode`]: "Exact, Prefix and Contains are as Match answers them":
/// every row [`degree`] matches is a candidate, over text of every kind an
/// awkward one -- Hangul, full-width forms folded, punctuation, what a query
/// language would read as syntax, one letter and none.
async fn literal_modes_answer_a_superset_of_match(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let (texts, queries) = corpus(380, 240, 80);

    let tn = new_tenant();
    let mut lines = Vec::new();
    let mut ops = Vec::new();
    for v in &texts {
        let id = mint(ROBOT_DOMAIN);
        lines.push((id, v.as_str()));
        ops.push(Op::put(row("robot", id, tn, at(1), v)));
    }
    for part in ops.chunks(100) {
        write(&e, part).await;
    }

    for q in &queries {
        for mode in [Mode::Exact, Mode::Prefix, Mode::Contains] {
            let found = e
                .find(&Query {
                    text: q.clone(),
                    mode,
                    kinds: vec![every("robot")],
                    limit: lines.len() + 1,
                })
                .await
                .unwrap_or_else(|err| panic!("{mode:?} {q:?}: {err}"));
            assert!(!found.more);
            let got: BTreeSet<Id> = found.hits.iter().map(|c| c.id).collect();
            let missed: Vec<String> = lines
                .iter()
                .filter(|(id, text)| degree(mode, text, q) != Degree::Missed && !got.contains(id))
                .map(|(_, text)| format!("{text:?}"))
                .collect();
            assert_eq!(missed, NONE, "{mode:?} {q:?} left out lines degree matches");
        }
    }
}

/// `n` folded texts and `m` folded queries drawn from them and from nothing,
/// of the letters a literal match is most likely to get wrong. The same `seed`
/// makes the same corpus.
pub fn corpus(seed: u64, n: usize, m: usize) -> (Vec<String>, Vec<String>) {
    const ALPHABET: &[&str] = &[
        "a", "b", "c", "x", "0", "1", "9", //
        "회", "의", "실", "자", "서", "버", "김", "민", "수", //
        "ａ", "Ｂ", "１", "ｶ", "ﾒ", "ﾗ", "Ⅻ", "①", "ﬁ", "É", "Σ", "ß", "İ", //
        "%", "_", "*", "?", "\"", "'", "\\", "-", "/", ".", ",", ":", "(", ")", "[", "]", "+", "&",
        "|", "!", "^", "~", "#", "@", "=", //
        " ", "  ", "\t", "😀", "é", "한",
    ];
    fn word(r: &mut Draw, k: usize) -> String {
        let mut b = String::new();
        for _ in 0..k {
            b.push_str(ALPHABET[r.below(ALPHABET.len())]);
        }
        fold(&b)
    }
    let mut r = Draw(seed);
    let mut texts = Vec::new();
    let mut seen = BTreeSet::new();
    while texts.len() < n {
        let k = 1 + r.below(12);
        let v = word(&mut r, k);
        if v.is_empty() || !seen.insert(v.clone()) {
            continue;
        }
        texts.push(v);
    }
    let mut queries = Vec::new();
    while queries.len() < m {
        let q = if r.below(4) == 0 {
            let k = 1 + r.below(4);
            word(&mut r, k)
        } else {
            // A piece of a text, which is what finds something.
            let rs: Vec<char> = texts[r.below(texts.len())].chars().collect();
            let i = r.below(rs.len());
            let j = i + 1 + r.below(rs.len() - i);
            rs[i..j].iter().collect()
        };
        if q.is_empty() || fold(&q) != q {
            continue;
        }
        queries.push(q);
    }
    (texts, queries)
}

/// The corpus's choices: SplitMix64, so that a seed makes one corpus on every
/// machine.
struct Draw(u64);

impl Draw {
    /// A number below `n`.
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        (z % n as u64) as usize
    }
}

/// [`Counter`]: "how many documents of each type ... the index that answers
/// holds"; a removal is not one.
async fn count_counts_the_index_that_answers(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s").await;
    let tn = new_tenant();
    let (r1, r2, r3) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(
        &e,
        &[
            Op::put(row("robot", r1, tn, at(1), "c")),
            Op::put(row("robot", r2, tn, at(1), "c")),
            Op::put(row("robot", r3, tn, at(1), "c")),
            Op::put(row("machine", mint(MACHINE_DOMAIN), tn, at(1), "c")),
            Op::remove("robot", r3, at(2)),
            Op::remove("robot", mint(ROBOT_DOMAIN), at(2)),
        ],
    )
    .await;
    let n = count(&e).await;
    assert_eq!(n("robot"), 2);
    assert_eq!(n("machine"), 1);
}

/// [`IndexRemover`]: "removes every index this deployment made ... Find then
/// answers ErrNoIndex", and "never another deployment's sharing the engine" --
/// one whose name begins with this one's among them.
async fn remove_indexes_removes_this_deployments_and_no_others(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let other = fresh(s, "one-two", "s1").await;
    let (mine, theirs) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(&e, &[Op::put(row("robot", mine, new_tenant(), at(1), "x"))]).await;
    write(
        &other,
        &[Op::put(row("robot", theirs, new_tenant(), at(1), "x"))],
    )
    .await;
    let _fill = begin(&e, "s2").await;

    index_remover(&e)
        .remove_indexes()
        .await
        .expect("remove_indexes");
    let q = Query {
        text: "x".into(),
        mode: Mode::Exact,
        kinds: vec![every("robot")],
        limit: 1,
    };
    assert_eq!(e.find(&q).await.err(), Some(Error::NoIndex));
    assert_eq!(
        state(&e).await,
        IndexState::default(),
        "the fill's index is gone too"
    );
    write(&e, &[Op::put(row("robot", mine, new_tenant(), at(2), "x"))]).await;
    index_remover(&e)
        .remove_indexes()
        .await
        .expect("removing none is not an error");

    assert_eq!(
        named(&other, "x", every("robot")).await,
        sorted(&[theirs]),
        "the other deployment's index answers as it did"
    );
    assert_eq!(state(&other).await, answers("s1", false));
}

/// [`TenantRemover`]: "takes out every document whose Doc.Tenant is
/// `tenant`", in every index, and "What it takes out it forgets, the removals
/// it held of the tenant's rows included."
async fn remove_tenant_takes_out_every_document_and_removal_of_it(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (gone, kept) = (new_tenant(), new_tenant());
    let (a, b, removed) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    let m = mint(MACHINE_DOMAIN);
    write(
        &e,
        &[
            Op::put(row("robot", a, gone, at(1), "t")),
            Op::put(row("machine", m, gone, at(1), "t")),
            Op::put(row("robot", b, kept, at(1), "t")),
            Op::put(row("robot", removed, gone, at(1), "t")),
        ],
    )
    .await;
    write(&e, &[Op::remove("robot", removed, at(5))]).await;

    let f = begin(&e, "s2").await;
    let filled = mint(ROBOT_DOMAIN);
    write(
        &f,
        &[
            Op::put(row("robot", a, gone, at(1), "t")),
            Op::put(row("robot", b, kept, at(1), "t")),
            Op::put(row("robot", filled, gone, at(1), "t")),
        ],
    )
    .await;

    tenant_remover(&e)
        .remove_tenant(gone)
        .await
        .expect("remove_tenant");
    tenant_remover(&e)
        .remove_tenant(new_tenant())
        .await
        .expect("a tenant it holds nothing of");
    assert_eq!(named(&e, "t", every("robot")).await, sorted(&[b]));
    assert_eq!(named(&e, "t", every("machine")).await, NONE);

    // Put back at the versions its rows carry, older than the removal: the
    // removal was forgotten with the tenant.
    write(&e, &[Op::put(row("robot", removed, gone, at(1), "back"))]).await;
    assert_eq!(named(&e, "back", every("robot")).await, sorted(&[removed]));

    f.swap().await.expect("swap");
    assert_eq!(
        named(&e, "t", every("robot")).await,
        sorted(&[b]),
        "and from the index being filled"
    );
}

/// [`TenantRemover`]: "a tenant put back is written again at the versions its
/// rows carry" -- from the moment remove_tenant answers, with no other call
/// between. Several rows, one after another, each removed and its tenant taken
/// out and put back at once: an engine that remembers what it took out for a
/// moment after (OpenSearch's version of a delete, for as long as its clock
/// has not moved) refuses the put of some of them.
async fn a_tenant_put_back_at_once_is_found(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    for i in 0..8 {
        let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
        write(&e, &[Op::put(row("robot", id, tn, at(1), "a"))]).await;
        write(&e, &[Op::remove("robot", id, at(2))]).await;
        tenant_remover(&e)
            .remove_tenant(tn)
            .await
            .expect("remove_tenant");
        let back = format!("back{i}");
        write(&e, &[Op::put(row("robot", id, tn, at(1), &back))]).await;
        assert_eq!(
            named(&e, &back, every("robot")).await,
            sorted(&[id]),
            "row {i}"
        );
    }
}

/// [`TenantRemover`]: "the removals it held of the tenant's rows included" --
/// a removal written in the same write as a put of its row, before the engine
/// could have found the put by searching, is the tenant's as well.
async fn a_removal_of_a_row_put_in_the_same_write_goes_with_its_tenant(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(
        &e,
        &[
            Op::put(row("robot", id, tn, at(1), "a")),
            Op::remove("robot", id, at(2)),
        ],
    )
    .await;
    assert_eq!(named(&e, "a", every("robot")).await, NONE);
    tenant_remover(&e)
        .remove_tenant(tn)
        .await
        .expect("remove_tenant");
    write(&e, &[Op::put(row("robot", id, tn, at(1), "back"))]).await;
    assert_eq!(named(&e, "back", every("robot")).await, sorted(&[id]));
}

/// [`TenantRemover`], and [`Reindexer`]'s "A removal written to it is
/// remembered by it, as by the one that answers": a fill's put, which nothing
/// waits to be searchable, removed by a write right after -- the removal is
/// the tenant's in the new index as well, and goes with it once the new index
/// answers.
async fn a_removal_of_a_fills_put_goes_with_its_tenant(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    let f = begin(&e, "s2").await;
    write(&f, &[Op::put(row("robot", id, tn, at(1), "a"))]).await;
    write(&e, &[Op::remove("robot", id, at(2))]).await;
    f.swap().await.expect("swap");
    assert_eq!(named(&e, "a", every("robot")).await, NONE);
    tenant_remover(&e)
        .remove_tenant(tn)
        .await
        .expect("remove_tenant");
    write(&e, &[Op::put(row("robot", id, tn, at(1), "back"))]).await;
    assert_eq!(named(&e, "back", every("robot")).await, sorted(&[id]));
}

/// Calls `call`, which calls `p`'s engine, held where [`Proc::hold`] holds it;
/// does `meanwhile`; lets it go on, and answers what it answered.
async fn during<T: Send + 'static>(
    p: &Proc,
    call: impl Future<Output = Result<T, Error>> + Send + 'static,
    meanwhile: impl Future<Output = ()>,
) -> Result<T, Error> {
    let (held, was_held) = oneshot::channel();
    // Dropped as `meanwhile` ends or fails, which lets the call go on.
    let (release, released) = oneshot::channel::<()>();
    (p.hold)(Box::pin(async move {
        let _ = held.send(());
        let _ = released.await;
    }));
    let mut done = tokio::spawn(call);
    tokio::select! {
        biased;
        r = was_held => {
            assert!(r.is_ok(), "the call was never held: its hold was dropped unawaited");
        }
        r = &mut done => {
            let answered = match r {
                Ok(Ok(_)) => "no error".to_string(),
                Ok(Err(err)) => err.to_string(),
                Err(err) => err.to_string(),
            };
            panic!("the call was never held; it answered {answered}")
        }
        _ = sleep(Duration::from_secs(60)) => {
            panic!("the call was neither held nor answered in a minute")
        }
    }
    meanwhile.await;
    drop(release);
    done.await.expect("the held call panicked")
}

/// [`TenantRemover`]: "It reaches every index the deployment has live -- the
/// one that answers and one being filled beside it -- and chooses them as it
/// begins, as Engine.Write does." A remove_tenant from a third process, held
/// once it has chosen, across the swap of a fill begun in a second: what it
/// chose -- the old index, gone by the time it acts, and the new, which
/// answers by then -- it acts on, a type only the new one holds included, and
/// the old one gone is no error.
async fn remove_tenant_reaches_every_live_index_chosen_as_it_begins(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let two = new(s, "one").await;
    let three = s.engine("one").await;
    let (gone, kept) = (new_tenant(), new_tenant());
    let (a, b, m) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(MACHINE_DOMAIN));
    write(
        &e,
        &[
            Op::put(row("robot", a, gone, at(1), "t")),
            Op::put(row("robot", b, kept, at(1), "t")),
        ],
    )
    .await;

    let f = begin(&two, "s2").await;
    write(
        &f,
        &[
            Op::put(row("robot", a, gone, at(1), "t")),
            Op::put(row("robot", b, kept, at(1), "t")),
            Op::put(row("machine", m, gone, at(1), "t")),
        ],
    )
    .await;
    let removing = three.engine.clone();
    during(
        &three,
        async move { tenant_remover(&removing).remove_tenant(gone).await },
        async { f.swap().await.expect("swap") },
    )
    .await
    .expect("remove_tenant");
    assert_eq!(named(&e, "t", every("robot")).await, sorted(&[b]));
    assert_eq!(
        named(&e, "t", every("machine")).await,
        NONE,
        "a type only the index being filled held"
    );
}

/// [`Engine::write`]: the indexes it writes to are "read as it begins". A
/// write held once it has chosen, across the swap of the fill it chose beside
/// the index that answered, lands in the one that answers after -- whether its
/// type was one the indexes held or one new to them -- and the old one gone is
/// no error.
async fn a_write_held_across_a_swap_lands_in_the_index_that_answers_after(s: &mut dyn Scope) {
    for kind in ["robot", "machine"] {
        let e = fresh(s, "one", "s1").await;
        let two = s.engine("one").await;
        write(
            &e,
            &[Op::put(row(
                "robot",
                mint(ROBOT_DOMAIN),
                new_tenant(),
                at(1),
                "warm",
            ))],
        )
        .await;
        let f = begin(&e, "s2").await;
        let id = mint(ROBOT_DOMAIN);
        let writing = two.engine.clone();
        during(
            &two,
            async move {
                let ops = [Op::put(row(kind, id, new_tenant(), at(1), "held"))];
                writing.write(&ops).await
            },
            async { f.swap().await.expect("swap") },
        )
        .await
        .unwrap_or_else(|err| panic!("{kind}: {err}"));
        assert_eq!(
            named(&e, "held", every(kind)).await,
            sorted(&[id]),
            "{kind}"
        );
    }
}

/// [`Fill::swap`] and [`Fill::abandon`]: "Swap and Abandon act on the Fill's
/// own index and on no other. A Fill whose index another Begin removed answers
/// an error to Write and to Swap, and its Abandon removes nothing: two fills
/// at once ... are work wasted, the first failing when the second begins."
async fn two_fills_at_once_are_work_wasted_and_neither_removes_the_others(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (one, two) = (new(s, "one").await, new(s, "one").await);
    let (old, first, second) = (mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN), mint(ROBOT_DOMAIN));
    write(&e, &[Op::put(row("robot", old, new_tenant(), at(1), "f"))]).await;

    let f1 = begin(&one, "s2").await;
    write(
        &f1,
        &[Op::put(row("robot", first, new_tenant(), at(1), "f"))],
    )
    .await;
    let f2 = begin(&two, "s3").await;

    assert!(
        f1.write(&[Op::put(row(
            "robot",
            mint(ROBOT_DOMAIN),
            new_tenant(),
            at(1),
            "f"
        ))])
        .await
        .is_err()
    );
    assert!(f1.swap().await.is_err());
    let _ = f1.abandon().await;
    assert_eq!(
        state(&e).await,
        answers("s1", true),
        "the second fill's index is there still, and the old one answers"
    );
    assert_eq!(named(&e, "f", every("robot")).await, sorted(&[old]));

    write(
        &f2,
        &[Op::put(row("robot", second, new_tenant(), at(1), "f"))],
    )
    .await;
    f2.swap().await.expect("swap");
    assert_eq!(state(&e).await, answers("s3", false));
    assert_eq!(named(&e, "f", every("robot")).await, sorted(&[second]));
}

/// [`Reindexer`]: Begin removes "any other that is beside" the one that
/// answers -- and never the one that answers. A begin held once it has read
/// which indexes there are, across the swap of a fill it read as one being
/// filled: the index swapped in answers after it, with what it was filled
/// with, beside the new one.
async fn a_begin_held_across_a_swap_leaves_the_index_swapped_in_answering(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let one = new(s, "one").await;
    let two = s.engine("one").await;
    let id = mint(ROBOT_DOMAIN);
    let f1 = begin(&one, "s2").await;
    write(&f1, &[Op::put(row("robot", id, new_tenant(), at(1), "a"))]).await;

    let beginning = two.engine.clone();
    let f2 = during(
        &two,
        async move { reindexer(&beginning).begin("s3").await },
        async { f1.swap().await.expect("swap") },
    )
    .await
    .expect("begin");
    assert_eq!(
        named(&e, "a", every("robot")).await,
        sorted(&[id]),
        "the index swapped in answers"
    );
    assert_eq!(state(&e).await, answers("s2", true));

    f2.swap().await.expect("swap");
    assert_eq!(state(&e).await, answers("s3", false));
}

/// [`Fill::swap`]: "never one fill swapping in, or removing, the other's
/// index". A begin held before it makes anything, while another process
/// begins a fill of its own and fills it: whatever becomes of the first fill's
/// swap, the second fill is not removed by it, and is written to and swapped
/// in.
async fn a_swap_removes_no_fill_begun_meanwhile(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let one = new(s, "one").await;
    let two = s.engine("one").await;
    let beginning = two.engine.clone();
    let mut f1 = None;
    let f2 = during(
        &two,
        async move { reindexer(&beginning).begin("s3").await },
        async {
            let f = begin(&one, "s2").await;
            write(
                &f,
                &[Op::put(row(
                    "robot",
                    mint(ROBOT_DOMAIN),
                    new_tenant(),
                    at(1),
                    "first",
                ))],
            )
            .await;
            f1 = Some(f);
        },
    )
    .await
    .expect("begin");
    // The engine in memory's second begin replaced the first's index, and
    // this fails; an engine whose second begin read the indexes before the
    // first made its own swaps it in. Either is two fills at once.
    let _ = f1.expect("the first fill").swap().await;

    let second = mint(ROBOT_DOMAIN);
    write(
        &f2,
        &[Op::put(row("robot", second, new_tenant(), at(1), "second"))],
    )
    .await;
    f2.swap().await.expect("swap");
    assert_eq!(state(&e).await, answers("s3", false));
    assert_eq!(named(&e, "second", every("robot")).await, sorted(&[second]));
}

/// [`Reindexer`]: "A write ... lands within a minute of when it began, or not
/// at all: payday hands each a context with that deadline". A write held past
/// its deadline answers an error, and is not applied after.
async fn a_write_held_past_its_deadline_lands_not_at_all(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let two = s.engine("one").await;
    write(
        &e,
        &[Op::put(row(
            "robot",
            mint(ROBOT_DOMAIN),
            new_tenant(),
            at(1),
            "warm",
        ))],
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(1);
    let id = mint(ROBOT_DOMAIN);
    let writing = two.engine.clone();
    let (ended, cut) = oneshot::channel();
    let r = during(
        &two,
        async move {
            let ops = [Op::put(row("robot", id, new_tenant(), at(1), "late"))];
            let r = timeout_at(deadline, writing.write(&ops)).await;
            let _ = ended.send(());
            r.unwrap_or_else(|_| Err(Error::Failed("the deadline passed".into())))
        },
        // The deadline passed, and the call with it.
        async {
            let _ = cut.await;
        },
    )
    .await;
    assert!(r.is_err());
    sleep(Duration::from_secs(2)).await;
    assert_eq!(named(&e, "late", every("robot")).await, NONE);
}

/// `Indexer.Reindex`: "every removal ... is written twice", the second a grace
/// after the first, on an index that holds the first already. The second is no
/// error and changes nothing: an older put is still dropped, a removal is
/// still no document, and the removal still goes with its tenant.
async fn a_removal_written_twice_is_harmless(s: &mut dyn Scope) {
    let e = fresh(s, "one", "s1").await;
    let (id, tn) = (mint(ROBOT_DOMAIN), new_tenant());
    write(&e, &[Op::put(row("robot", id, tn, at(1), "twice"))]).await;
    write(&e, &[Op::remove("robot", id, at(3))]).await;
    write(&e, &[Op::remove("robot", id, at(3))]).await;
    write(&e, &[Op::put(row("robot", id, tn, at(2), "twice"))]).await;
    assert_eq!(named(&e, "twice", every("robot")).await, NONE);
    let n = count(&e).await;
    assert_eq!(n("robot"), 0);

    tenant_remover(&e)
        .remove_tenant(tn)
        .await
        .expect("remove_tenant");
    write(&e, &[Op::put(row("robot", id, tn, at(2), "back"))]).await;
    assert_eq!(
        named(&e, "back", every("robot")).await,
        sorted(&[id]),
        "the removal written twice was the tenant's, and went with it"
    );
}

/// [`Engine::write`]: "With none at all it writes nothing, and that is not an
/// error" -- and makes none. A write held once it has chosen, across a
/// remove_indexes from another process, of a type the index held and of one it
/// did not; then one begun with no index: none is an error, and no index is
/// there after.
async fn a_write_after_the_indexes_were_removed_makes_none(s: &mut dyn Scope) {
    for kind in ["robot", "machine"] {
        let e = fresh(s, "one", "s1").await;
        let two = s.engine("one").await;
        write(
            &e,
            &[Op::put(row(
                "robot",
                mint(ROBOT_DOMAIN),
                new_tenant(),
                at(1),
                "warm",
            ))],
        )
        .await;
        let writing = two.engine.clone();
        during(
            &two,
            async move {
                let ops = [Op::put(row(
                    kind,
                    mint(ROBOT_DOMAIN),
                    new_tenant(),
                    at(2),
                    "x",
                ))];
                writing.write(&ops).await
            },
            async {
                index_remover(&e)
                    .remove_indexes()
                    .await
                    .expect("remove_indexes")
            },
        )
        .await
        .unwrap_or_else(|err| panic!("{kind}: {err}"));
        write(
            &two.engine,
            &[Op::put(row(
                kind,
                mint(ROBOT_DOMAIN),
                new_tenant(),
                at(3),
                "x",
            ))],
        )
        .await;

        assert_eq!(
            state(&e).await,
            IndexState::default(),
            "{kind}: no index was made by a write"
        );
        let q = Query {
            text: "x".into(),
            mode: Mode::Exact,
            kinds: vec![every(kind)],
            limit: 1,
        };
        assert_eq!(e.find(&q).await.err(), Some(Error::NoIndex), "{kind}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::memory::{Before, Memory};
    use std::{collections::BTreeMap, sync::Mutex};

    /// The engines in memory of one case, one per deployment: two processes
    /// of one deployment share its index, as they would share a cluster's.
    #[derive(Default)]
    struct Memories(BTreeMap<String, Memory>);

    impl Scope for Memories {
        fn engine(&mut self, name: &str) -> BoxFuture<'_, Proc> {
            let e = self.0.entry(name.into()).or_default().clone();
            Box::pin(async move {
                let hooked = e.clone();
                Proc {
                    engine: Arc::new(e),
                    // What runs before runs in write and remove_tenant once
                    // they have chosen their indexes, and in begin and a
                    // fill's calls before they act; it waits in the first.
                    hold: Box::new(move |held| {
                        let held = Arc::new(Mutex::new(Some(held)));
                        let before: Before = Arc::new(move || {
                            let held = held.lock().unwrap().take();
                            Box::pin(async move {
                                if let Some(held) = held {
                                    held.await;
                                }
                                Ok(())
                            })
                        });
                        hooked.on_write().before(before.clone());
                        hooked.on_fill().before(before);
                    }),
                }
            })
        }

        fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
            Box::pin(async move {
                for (name, e) in self.0 {
                    assert_eq!(e.misuses(), Vec::<String>::new(), "{name}");
                }
            })
        }
    }

    /// The engine in memory through the cases an adapter is put through. It is
    /// what paydirt's own tests believe an engine does; where it and an
    /// adapter part, one of them is wrong, and this is where its half is.
    #[tokio::test]
    async fn the_fake_keeps_the_contract() {
        run(|| Box::new(Memories::default())).await;
    }

    #[test]
    fn a_seed_makes_one_corpus() {
        let (texts, queries) = corpus(380, 240, 80);
        assert_eq!((texts.len(), queries.len()), (240, 80));
        assert_eq!(corpus(380, 240, 80), (texts.clone(), queries.clone()));
        assert_ne!(corpus(381, 240, 80).0, texts);
        for v in texts.iter().chain(&queries) {
            assert!(!v.is_empty() && fold(v) == *v, "{v:?}");
        }
    }
}
