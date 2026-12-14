//! A relationship engine in memory, for tests: payday's `pdtest.Engine`.
//!
//! It allows everything until told otherwise, and refusals add up. It records
//! every question it is asked, so a test can say what a call asked and how
//! often. [Engine::checker] is the same engine with its Lister hidden.
use futures_util::future::BoxFuture;
use paydirt_store::relation::{
    Action, Checker, Failed, Id, Item, Lister, Listing, Query, Readable,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

type RefuseWith = Arc<dyn Fn(&Query, &Item) -> bool + Send + Sync>;
type Before = Arc<dyn Fn(&Query) -> BoxFuture<'static, Result<(), Failed>> + Send + Sync>;
type ListWith = Arc<dyn Fn(&Listing) -> Result<Readable, Failed> + Send + Sync>;

#[derive(Default)]
struct State {
    all: bool,
    ids: BTreeSet<Id>,
    actions: BTreeSet<String>,
    entities: BTreeSet<String>,
    action_of: BTreeSet<(String, String)>,
    with: Vec<RefuseWith>,
    before: Option<Before>,
    fail: Option<String>,
    panic: bool,
    short: bool,
    list_with: Option<ListWith>,
    exist: Vec<Id>,
    queries: Vec<Query>,
    listings: Vec<Listing>,
}

/// An engine in memory. Clones share their rules and their record.
#[derive(Clone, Default)]
pub struct Engine {
    state: Arc<Mutex<State>>,
    unlisted: bool,
}

impl Engine {
    pub fn new() -> Self {
        Self::default()
    }
    fn with(&self, f: impl FnOnce(&mut State)) -> &Self {
        f(&mut self.state.lock().unwrap());
        self
    }
    /// Refuses every action on these objects.
    pub fn refuse(&self, ids: &[Id]) -> &Self {
        self.with(|s| s.ids.extend(ids.iter().copied()))
    }
    /// Refuses this action on every object.
    pub fn refuse_action(&self, a: Action) -> &Self {
        self.with(|s| {
            s.actions.insert(a.0);
        })
    }
    /// Refuses every action on every object of this entity.
    pub fn refuse_entity(&self, entity: &str) -> &Self {
        self.with(|s| {
            s.entities.insert(entity.into());
        })
    }
    /// Refuses this action on every object of this entity.
    pub fn refuse_action_of(&self, a: Action, entity: &str) -> &Self {
        self.with(|s| {
            s.action_of.insert((a.0, entity.into()));
        })
    }
    pub fn refuse_all(&self) -> &Self {
        self.with(|s| s.all = true)
    }
    /// Refuses each item `f` says yes to.
    pub fn refuse_with(&self, f: impl Fn(&Query, &Item) -> bool + Send + Sync + 'static) -> &Self {
        self.with(|s| s.with.push(Arc::new(f)))
    }
    /// Clears every refusal.
    pub fn allow(&self) -> &Self {
        self.with(|s| {
            s.all = false;
            s.ids.clear();
            s.actions.clear();
            s.entities.clear();
            s.action_of.clear();
            s.with.clear();
        })
    }
    /// Runs `f` before each answer, with the question already recorded: an
    /// error is the engine failing, and a future that does not end is one
    /// that never answers.
    pub fn before(
        &self,
        f: impl Fn(&Query) -> BoxFuture<'static, Result<(), Failed>> + Send + Sync + 'static,
    ) -> &Self {
        self.with(|s| s.before = Some(Arc::new(f)))
    }
    pub fn fail(&self, why: &str) -> &Self {
        self.with(|s| s.fail = Some(why.into()))
    }
    pub fn panic(&self) -> &Self {
        self.with(|s| s.panic = true)
    }
    /// Answers one item too few.
    pub fn short(&self, on: bool) -> &Self {
        self.with(|s| s.short = on)
    }
    /// Undoes `before`, `fail`, `panic` and `short`.
    pub fn heal(&self) -> &Self {
        self.with(|s| {
            s.before = None;
            s.fail = None;
            s.panic = false;
            s.short = false;
        })
    }
    /// Answers a listing with `f`, whatever is refused.
    pub fn list_with(
        &self,
        f: impl Fn(&Listing) -> Result<Readable, Failed> + Send + Sync + 'static,
    ) -> &Self {
        self.with(|s| s.list_with = Some(Arc::new(f)))
    }
    /// The rows there are, which a listing of an entity some of whose objects
    /// are refused answers from: those a read of would be allowed.
    pub fn exist(&self, ids: &[Id]) -> &Self {
        self.with(|s| s.exist.extend(ids.iter().copied()))
    }

    /// Every question asked, in order.
    pub fn queries(&self) -> Vec<Query> {
        self.state.lock().unwrap().queries.clone()
    }
    /// Every listing asked, in order.
    pub fn listings(&self) -> Vec<Listing> {
        self.state.lock().unwrap().listings.clone()
    }
    /// How many questions were asked.
    pub fn checks(&self) -> usize {
        self.state.lock().unwrap().queries.len()
    }
    /// Every item asked about of `entity`.
    pub fn items(&self, entity: &str) -> Vec<Item> {
        self.queries()
            .into_iter()
            .flat_map(|q| q.items)
            .filter(|v| v.entity == entity)
            .collect()
    }
    /// The questions asked since the last take.
    pub fn take(&self) -> Vec<Query> {
        std::mem::take(&mut self.state.lock().unwrap().queries)
    }
    pub fn take_listings(&self) -> Vec<Listing> {
        std::mem::take(&mut self.state.lock().unwrap().listings)
    }
    /// Forgets what was asked.
    pub fn reset(&self) -> &Self {
        self.with(|s| {
            s.queries.clear();
            s.listings.clear();
        })
    }

    /// This engine as a Checker that also lists.
    pub fn arc(&self) -> Arc<dyn Checker> {
        Arc::new(self.clone())
    }
    /// The same engine with its Lister hidden.
    pub fn checker(&self) -> Arc<dyn Checker> {
        Arc::new(Self {
            state: self.state.clone(),
            unlisted: true,
        })
    }

    fn refuses(s: &State, q: &Query, v: &Item) -> bool {
        s.all
            || s.ids.contains(&v.object)
            || s.actions.contains(&v.action.0)
            || s.entities.contains(&v.entity)
            || s.action_of
                .contains(&(v.action.0.clone(), v.entity.clone()))
            || s.with.iter().any(|f| f(q, v))
    }
}

impl Checker for Engine {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(async move {
            let before = {
                let mut s = self.state.lock().unwrap();
                s.queries.push(q.clone());
                s.before.clone()
            };
            if let Some(f) = before {
                f(q).await?;
            }
            let s = self.state.lock().unwrap();
            if let Some(why) = &s.fail {
                return Err(Failed(why.clone()));
            }
            if s.panic {
                drop(s);
                panic!("pdtest engine panics, as it was told to");
            }
            let mut out: Vec<bool> = q.items.iter().map(|v| !Self::refuses(&s, q, v)).collect();
            if s.short {
                out.pop();
            }
            Ok(out)
        })
    }
    fn lister(&self) -> Option<&dyn Lister> {
        (!self.unlisted).then_some(self as &dyn Lister)
    }
}

impl Lister for Engine {
    fn readable<'a>(&'a self, l: &'a Listing) -> BoxFuture<'a, Result<Readable, Failed>> {
        Box::pin(async move {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.listings.push(l.clone());
            if let Some(f) = s.list_with.clone() {
                drop(s);
                return f(l);
            }
            if let Some(why) = &s.fail {
                return Err(Failed(why.clone()));
            }
            let read = Action::read();
            if s.all
                || s.actions.contains(&read.0)
                || s.entities.contains(&l.entity)
                || s.action_of.contains(&(read.0.clone(), l.entity.clone()))
            {
                return Ok(Readable::Ids(vec![]));
            }
            let q = Query {
                frame: l.frame.clone(),
                method: l.method.clone(),
                by: l.by.clone(),
                items: vec![],
            };
            // A particular object of the entity refused, or a rule that may
            // refuse any: listed by what there is.
            if !s.ids.iter().any(|id| id[9] == l.domain) && s.with.is_empty() {
                return Ok(Readable::All);
            }
            if s.exist.is_empty() {
                return Err(Failed(
                    "pdtest engine: some objects are refused and no rows were told (exist)".into(),
                ));
            }
            Ok(Readable::Ids(
                s.exist
                    .iter()
                    .copied()
                    .filter(|id| id[9] == l.domain)
                    .filter(|id| {
                        let v = Item::read(&l.entity, *id);
                        !Self::refuses(&s, &q, &v)
                    })
                    .collect(),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paydirt_store::Frame;

    fn query(items: Vec<Item>) -> Query {
        Query {
            frame: serde_json::from_value(serde_json::json!({"tenant":[1],"action":"x"})).unwrap(),
            method: "/app.RobotService/Get".into(),
            by: "/app.RobotService/Get".into(),
            items,
        }
    }
    fn listing(domain: u8) -> Listing {
        let frame: Frame =
            serde_json::from_value(serde_json::json!({"tenant":[1],"action":"x"})).unwrap();
        Listing {
            frame,
            method: "/app.RobotService/List".into(),
            by: "/app.RobotService/List".into(),
            entity: "app.Robot".into(),
            kind: "robot".into(),
            domain,
            most: 5000,
        }
    }
    fn id(domain: u8, n: u8) -> Id {
        let mut v = paydirt_store::relation::none(domain);
        v[15] = n;
        v
    }

    #[tokio::test]
    async fn refusals_add_up_and_allow_clears_them() {
        let e = Engine::new();
        let (a, b) = (id(7, 1), id(7, 2));
        let items = || {
            let mut w = Item::read("app.Robot", b);
            w.action = Action::patch();
            vec![
                Item::read("app.Robot", a),
                Item::read("app.Robot", b),
                w,
                Item::read("app.Cell", id(10, 1)),
            ]
        };
        let ask = |e: &Engine| {
            let e = e.clone();
            async move { e.check(&query(items())).await.unwrap() }
        };
        assert_eq!(ask(&e).await, [true, true, true, true]);
        e.refuse(&[a]);
        assert_eq!(ask(&e).await, [false, true, true, true]);
        e.refuse_action(Action::patch());
        assert_eq!(ask(&e).await, [false, true, false, true]);
        e.refuse_entity("app.Cell");
        assert_eq!(ask(&e).await, [false, true, false, false]);
        e.allow();
        e.refuse_action_of(Action::read(), "app.Robot");
        assert_eq!(ask(&e).await, [false, false, true, true]);
        e.allow().refuse_with(move |_, v| v.object == b);
        assert_eq!(ask(&e).await, [true, false, false, true]);
        e.allow().refuse_all();
        assert_eq!(ask(&e).await, [false, false, false, false]);
        assert_eq!(e.checks(), 7);
        assert_eq!(e.items("app.Cell").len(), 7);
        assert_eq!(e.take().len(), 7);
        assert_eq!(e.checks(), 0);
    }

    #[tokio::test]
    async fn it_fails_as_it_is_told() {
        let e = Engine::new();
        let q = query(vec![Item::read("app.Robot", id(7, 1))]);
        e.short(true);
        assert_eq!(e.check(&q).await.unwrap(), Vec::<bool>::new());
        e.heal().fail("down");
        assert!(e.check(&q).await.is_err());
        e.heal()
            .before(|_| Box::pin(async { Err(Failed("hook".into())) }));
        assert!(e.check(&q).await.is_err());
        e.heal();
        assert_eq!(e.check(&q).await.unwrap(), [true]);
        assert_eq!(
            e.checks(),
            4,
            "a question is recorded before it is answered"
        );
    }

    #[tokio::test]
    async fn it_lists_what_a_read_of_would_be_allowed() {
        let e = Engine::new();
        let (a, b, c) = (id(7, 1), id(7, 2), id(10, 3));
        assert_eq!(e.readable(&listing(7)).await.unwrap(), Readable::All);
        // An object of another entity refused leaves this one whole.
        e.refuse(&[c]);
        assert_eq!(e.readable(&listing(7)).await.unwrap(), Readable::All);
        e.refuse(&[b]);
        assert!(
            e.readable(&listing(7)).await.is_err(),
            "refused rows and no rows told"
        );
        e.exist(&[a, b, c]);
        assert_eq!(
            e.readable(&listing(7)).await.unwrap(),
            Readable::Ids(vec![a])
        );
        e.refuse_action_of(Action::read(), "app.Robot");
        assert_eq!(
            e.readable(&listing(7)).await.unwrap(),
            Readable::Ids(vec![])
        );
        e.list_with(|_| Ok(Readable::Ids(vec![id(7, 9)])));
        assert_eq!(
            e.readable(&listing(7)).await.unwrap(),
            Readable::Ids(vec![id(7, 9)])
        );
        assert_eq!(e.take_listings().len(), 6);
        assert!(e.arc().lister().is_some());
        assert!(e.checker().lister().is_none());
    }
}
