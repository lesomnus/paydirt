//! Payday's searchqueue, searchindex and searchkept cases, at the store: the
//! lines a write puts on the queue, the queue as the loop reads it, and the
//! loop keeping an engine in memory from it.
use super::walls::{call, frame, invoke};
use super::*;
use paydirt::search::{
    self, Engine as _, Indexer, Names, PutOffFor, Queue, Rows, Stale, StaleKind, memory::Memory,
};
use paydirt_store::search::Source;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const MINUTE: i64 = 60_000_000;

fn names(dir: &Path) -> Names {
    Names::parse(&std::fs::read_to_string(dir.join("search.json")).unwrap()).unwrap()
}

/// A deployment that names an engine, and the loop that keeps it.
struct Kept {
    db: Store,
    tenant: [u8; 16],
    actor: [u8; 16],
    source: Arc<Source>,
    e: Memory,
    x: Indexer,
}

fn open(f: &Fixture, url: &str, engine: bool) -> Store {
    f.open(url, &f.policies, true).with_search(engine).unwrap()
}

fn kept(f: &Fixture, url: &str) -> Kept {
    let mut db = open(f, url, true);
    let tenant = provision(&mut db);
    let dir = std::env::var_os("PAYDIRT_REFERENCE_STORAGE").unwrap();
    let names = names(Path::new(&dir));
    let source = Arc::new(Source::new(open(f, url, false), names.clone()).unwrap());
    let e = Memory::new();
    let mut x = Indexer::new(source.clone(), source.clone(), Arc::new(e.clone()));
    x.shape = search::shape_of(&names);
    x.log = Arc::new(|_, _| {});
    let k = Kept {
        db,
        tenant,
        actor: paydirt::mint(2),
        source,
        e,
        x,
    };
    run(drain(&k.x));
    k.e.reset();
    k
}

fn run<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(f)
}

impl Kept {
    fn walled(&mut self, kind: &str, method: &str, request: Value) -> paydirt_store::Result<Value> {
        let who = frame(self.tenant, self.actor, &[self.tenant], "");
        invoke(&mut self.db, &who, call(kind, method, request))
    }
    fn robot(&mut self, alias: &str) -> Value {
        let tenant = STANDARD.encode(self.tenant);
        self.walled(
            "Robot",
            "Add",
            json!({"tenant":{"id":tenant},"alias":alias}),
        )
        .unwrap()
    }
    fn ungated(&mut self, kind: &str, method: &str, request: Value) -> Value {
        let mut c = call(kind, method, request);
        if kind == "Thing" {
            c.entity = "shared.Thing".into();
        }
        self.db.call(&Scope::Internal, c).unwrap()
    }
    fn record(
        &mut self,
        kind: &str,
        ids: &[[u8; 16]],
        erased: bool,
    ) -> paydirt_store::Result<usize> {
        self.db.transaction(&Scope::Internal, |tx| {
            tx.record_objects(&format!("app.{kind}"), ids, "/test/Restore", erased)
        })
    }
    /// Every line due by tomorrow, taken out.
    fn took(&self) -> Vec<Stale> {
        let q = &self.source;
        let vs = q.due(q.now().unwrap() + 24 * 60 * MINUTE, 10_000).unwrap();
        let ids: Vec<_> = vs.iter().map(|v| v.id).collect();
        assert_eq!(q.remove(&ids).unwrap(), ids.len());
        vs
    }
    fn in_queue(&self, url: &str) -> i64 {
        count_sql(url, "SELECT COUNT(*) AS n FROM \"pd_app__SearchStale\"")
    }
}

fn rows(vs: &[Stale]) -> Vec<String> {
    vs.iter()
        .map(|v| {
            let id = paydirt::format_id(&v.object).unwrap();
            if v.kind == StaleKind::Row {
                format!("{} {id}", v.of)
            } else {
                format!("{} {id}", v.kind)
            }
        })
        .collect()
}
fn line(kind: &str, v: &Value) -> String {
    format!("{kind} {}", paydirt::format_id(&id(&v["id"])).unwrap())
}
fn texts(d: &search::Doc) -> Vec<String> {
    d.lines.iter().map(|l| l.text.clone()).collect()
}
fn micros(v: &Value) -> i64 {
    chrono::DateTime::parse_from_rfc3339(v.as_str().unwrap())
        .unwrap()
        .timestamp_micros()
}
fn stamp(us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(us)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

async fn drain(x: &Indexer) -> usize {
    let mut n = 0;
    loop {
        n += x.pass().await.unwrap();
        if x.queue.due(x.queue.now().unwrap(), 1).unwrap().is_empty() {
            return n;
        }
    }
}

/// The queue as a loop whose database clock is `by` ahead reads it.
struct Ahead(Arc<dyn Queue>, i64);
impl Queue for Ahead {
    fn now(&self) -> Result<i64, String> {
        Ok(self.0.now()? + self.1)
    }
    fn due(&self, now: i64, n: usize) -> Result<Vec<Stale>, String> {
        self.0.due(now, n)
    }
    fn of_kind(&self, k: StaleKind) -> Result<Vec<Stale>, String> {
        self.0.of_kind(k)
    }
    fn put_off(&self, ids: &[[u8; 16]], until: i64, why: PutOffFor) -> Result<(), String> {
        self.0.put_off(ids, until, why)
    }
    fn remove(&self, ids: &[[u8; 16]]) -> Result<usize, String> {
        self.0.remove(ids)
    }
    fn count(&self, now: i64) -> Result<search::QueueCount, String> {
        self.0.count(now)
    }
    fn mark(&self) -> Result<(), String> {
        self.0.mark()
    }
    fn marked(&self) -> Result<Option<i64>, String> {
        self.0.marked()
    }
    fn unmark(&self, at: i64) -> Result<bool, String> {
        self.0.unmark(at)
    }
}
fn ahead(x: &Indexer, by: i64) -> Indexer {
    let mut x = x.clone();
    x.queue = Arc::new(Ahead(x.queue.clone(), by));
    x
}
fn past_grace(x: &Indexer) -> Indexer {
    ahead(x, search::DEFAULT_INDEX_GRACE.as_micros() as i64)
}

#[test]
fn every_write_of_a_searched_row_is_a_line() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let v = k.robot("arm-01");
        let vs = k.took();
        assert_eq!(rows(&vs), [line("robot", &v)], "Add");
        assert_eq!(vs[0].kind, StaleKind::Row);
        assert_ne!(vs[0].at, 0);
        let many = k
            .walled("Robot", "AddMany", json!({"items":(2..=4).map(|i| json!({"tenant":{"id":tenant},"alias":format!("arm-0{i}")})).collect::<Vec<_>>()}))
            .unwrap();
        let want: Vec<_> = many["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| line("robot", v))
            .collect();
        assert_eq!(
            rows(&k.took()),
            want,
            "AddMany, a line a row, in the order of its rows"
        );
        k.walled(
            "Robot",
            "Patch",
            json!({"ref":{"id":v["id"]},"dateUpdatedForce":true,"keeper":"Ada"}),
        )
        .unwrap();
        assert_eq!(rows(&k.took()), [line("robot", &v)], "Patch");
        k.ungated(
            "Cell",
            "Add",
            json!({"tenant":{"id":tenant},"alias":"floor-1"}),
        );
        assert!(k.took().is_empty(), "a Cell declares no search");
        let reading = |c: f64| json!({"robot":{"id":v["id"]},"celsius":c});
        let r = k.walled("Reading", "Add", reading(21.0)).unwrap();
        assert_eq!(rows(&k.took()), [line("reading", &r)], "a Reading's Add");
        let rs = k
            .walled(
                "Reading",
                "AddMany",
                json!({"items":[reading(22.0),reading(23.0)]}),
            )
            .unwrap();
        assert_eq!(
            rows(&k.took()),
            [
                line("reading", &rs["items"][0]),
                line("reading", &rs["items"][1])
            ]
        );
        k.walled("Reading", "Erase", json!({"id":r["id"]})).unwrap();
        assert_eq!(
            rows(&k.took()),
            [line("reading", &r)],
            "an erase that takes the row is a line; what takes it finds the row gone"
        );
        k.ungated(
            "Tenant",
            "Patch",
            json!({"ref":{"id":tenant},"dateUpdatedForce":true,"name":"Acme"}),
        );
        assert_eq!(
            rows(&k.took()),
            [format!("tenant {}", paydirt::format_id(&k.tenant).unwrap())],
            "the tenant, searched by an overlay"
        );
        k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
        assert_eq!(
            rows(&k.took()),
            [line("robot", &v)],
            "an erase that stamps the row is a line"
        );
        k.ungated(
            "Holder",
            "Add",
            json!({"tenant":{"id":tenant},"alias":"ops"}),
        );
        assert!(k.took().is_empty(), "a Holder declares no search here");
        let audit = table_rows(&mut k.db, "app.Audit");
        assert!(!audit.is_empty());
        for row in audit {
            assert!(
                !paydirt::has_domain(&id(&row["objectId"]), 44),
                "a line on the trail"
            );
        }
    });
}

#[test]
fn a_write_that_is_not_committed_leaves_no_line() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        // Rolled back by its caller.
        let who = frame(k.tenant, k.actor, &[k.tenant], "/app.RobotService/Add");
        k.db.handle(Packet::Begin {
            id: "rolled".into(),
            frame: who,
        })
        .unwrap();
        k.db.handle(Packet::Call {
            id: "rolled".into(),
            call: call(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"rolled"}),
            ),
        })
        .unwrap();
        k.db.handle(Packet::Finish {
            id: "rolled".into(),
            commit: false,
        })
        .unwrap();
        assert!(k.took().is_empty(), "rolled back by its caller");
        // An AddMany that fails partway.
        k.robot("arm-500");
        k.took();
        let items: Vec<_> = (0..=500)
            .map(|i| json!({"tenant":{"id":tenant},"alias":format!("arm-{i:03}")}))
            .collect();
        let err = k
            .walled("Robot", "AddMany", json!({"items":items}))
            .unwrap_err();
        assert_eq!(err.code, "already_exists");
        assert!(
            k.took().is_empty(),
            "the lines of the rows written before it failed"
        );
        // Refused by the gate.
        assert!(
            k.walled("Tenant", "Add", json!({"alias":"inside"}))
                .is_err()
        );
        assert!(k.took().is_empty(), "refused by the gate");
        // Refused by the database.
        k.robot("taken");
        k.took();
        let err = k
            .walled(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"taken"}),
            )
            .unwrap_err();
        assert_eq!(err.code, "already_exists");
        assert!(k.took().is_empty(), "refused by the database");
        // Refused by what observes the write after it.
        let seen = Arc::new(Mutex::new(0));
        let counted = seen.clone();
        let mut refusing = open(f, url, true)
            .with_write_observer(move |w| {
                if w.entity == "app.Robot" {
                    *counted.lock().unwrap() += 1;
                    return Err(paydirt_store::Fault::denied("refused"));
                }
                Ok(())
            })
            .unwrap();
        let who = frame(k.tenant, k.actor, &[k.tenant], "");
        let err = invoke(
            &mut refusing,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"refused"}),
            ),
        )
        .unwrap_err();
        assert_eq!(err.message, "refused");
        assert_eq!(*seen.lock().unwrap(), 1);
        assert!(k.took().is_empty(), "refused by an observer after it");
    });
}

#[test]
fn record_and_record_erased_are_lines_too() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let robot = k.robot("restored");
        let cell = k.ungated(
            "Cell",
            "Add",
            json!({"tenant":{"id":tenant},"alias":"floor-1"}),
        );
        k.took();
        assert_eq!(k.record("Robot", &[id(&robot["id"])], false).unwrap(), 1);
        assert_eq!(k.record("Cell", &[id(&cell["id"])], false).unwrap(), 1);
        assert_eq!(
            rows(&k.took()),
            [line("robot", &robot)],
            "the robot alone is searched"
        );
        let rolled = k.db.transaction(&Scope::Internal, |tx| {
            tx.record_objects("app.Robot", &[id(&robot["id"])], "/test/Restore", false)?;
            Err::<(), _>(paydirt_store::Fault::aborted("rolled back"))
        });
        assert!(rolled.is_err());
        assert!(
            k.took().is_empty(),
            "rolled back with the transaction it was written in"
        );
        sql(&format!(
            "DELETE FROM \"pd_app__Robot\" WHERE \"f1\"=X'{}'",
            hex::encode(id(&robot["id"]))
        )
        .replace(
            "X'",
            if url.starts_with("postgres") {
                "'\\x"
            } else {
                "X'"
            },
        ));
        assert_eq!(k.record("Robot", &[id(&robot["id"])], true).unwrap(), 1);
        assert_eq!(
            rows(&k.took()),
            [line("robot", &robot)],
            "a row gone is a line, and what takes it finds it gone"
        );
    });
}

#[test]
fn a_whole_tenant_is_one_line() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = k.tenant;
        k.db.transaction(&Scope::Internal, |tx| {
            tx.search_tenant_erased(tenant)?;
            tx.search_tenant_restored(tenant)
        })
        .unwrap();
        let vs = k.took();
        assert_eq!(vs.len(), 2);
        for (v, kind) in vs
            .iter()
            .zip([StaleKind::TenantErased, StaleKind::TenantRestored])
        {
            assert_eq!(v.kind, kind);
            assert_eq!(v.object, tenant);
            assert!(v.of.is_empty());
        }
        let holder = paydirt::mint(26);
        let err =
            k.db.transaction(&Scope::Internal, |tx| tx.search_tenant_erased(holder))
                .unwrap_err();
        assert!(err.message.contains("is no tenant"), "{err}");
        assert!(k.took().is_empty());
    });
}

#[test]
fn no_engine_no_line() {
    backends(|f, url, _| {
        let mut db = open(f, url, false);
        let t = provision(&mut db);
        let tenant = STANDARD.encode(t);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let v = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"arm-01"}),
            ),
        )
        .unwrap();
        invoke(
            &mut db,
            &who,
            call("Robot", "AddMany", json!({"items":[{"tenant":{"id":tenant},"alias":"arm-02"},{"tenant":{"id":tenant},"alias":"arm-03"}]})),
        )
        .unwrap();
        invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Patch",
                json!({"ref":{"id":v["id"]},"dateUpdatedForce":true,"keeper":"Ada"}),
            ),
        )
        .unwrap();
        let r = invoke(
            &mut db,
            &who,
            call(
                "Reading",
                "Add",
                json!({"robot":{"id":v["id"]},"celsius":21.0}),
            ),
        )
        .unwrap();
        invoke(
            &mut db,
            &who,
            call("Reading", "Erase", json!({"id":r["id"]})),
        )
        .unwrap();
        db.transaction(&Scope::Internal, |tx| {
            tx.record_objects("app.Robot", &[id(&v["id"])], "/test/Restore", false)?;
            tx.search_tenant_erased(t)?;
            tx.search_tenant_restored(t)
        })
        .unwrap();
        invoke(&mut db, &who, call("Robot", "Erase", json!({"id":v["id"]}))).unwrap();
        assert_eq!(
            count_sql(url, "SELECT COUNT(*) AS n FROM \"pd_app__SearchStale\""),
            0
        );
    });
}

#[test]
fn the_queue_is_taken_oldest_first() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let items: Vec<_> = (0..12)
            .map(|i| json!({"tenant":{"id":tenant},"alias":format!("arm-{i:02}")}))
            .collect();
        let many = k.ungated("Robot", "AddMany", json!({"items":items}));
        k.took();
        let mut ids: Vec<_> = many["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| id(&v["id"]))
            .collect();
        ids.sort();
        k.record("Robot", &ids[..11], false).unwrap();
        k.ungated(
            "Robot",
            "Patch",
            json!({"ref":{"id":STANDARD.encode(ids[11])},"dateUpdatedForce":true,"keeper":"Ada"}),
        );
        let written: Vec<_> = ids
            .iter()
            .map(|v| format!("robot {}", paydirt::format_id(v).unwrap()))
            .collect();
        let q = k.source.clone();
        let now = q.now().unwrap();
        let all = q.due(now, 100).unwrap();
        assert_eq!(rows(&all), written);
        assert_eq!(all[0].at, all[10].at, "one record is one moment");
        assert!(all.windows(2).all(|w| w[0].id < w[1].id));
        for v in &all {
            assert_eq!(v.due, 0, "due as it is written");
            assert_eq!(v.failed, 0);
        }
        let batch = q.due(now, 5).unwrap();
        assert_eq!(batch, all[..5], "the oldest five");
        assert_eq!(
            q.due(now, 5).unwrap(),
            batch,
            "and the same five, asked again"
        );
        assert!(q.due(now, 0).unwrap().is_empty());
        let later = now + MINUTE;
        q.put_off(&[all[2].id, all[3].id], later, PutOffFor::Failed)
            .unwrap();
        q.put_off(&[all[3].id], later, PutOffFor::Failed).unwrap();
        q.put_off(&[all[4].id], later, PutOffFor::Second).unwrap();
        let due = q.due(now, 100).unwrap();
        assert_eq!(due, [&all[..2], &all[5..]].concat());
        let due = q.due(later, 3).unwrap();
        assert_eq!(
            rows(&due),
            rows(&all[..3]),
            "due again, among the rest by key"
        );
        assert_eq!(due[2].failed, 1);
        assert_eq!(due[2].due, later);
        let counts = Queue::count(&*q, now).unwrap();
        assert_eq!(counts.due, 9);
        assert_eq!(counts.oldest.unwrap().id, all[0].id);
        assert_eq!(counts.put_off, 2);
        assert_eq!(counts.put_off_oldest.unwrap().id, all[2].id);
        assert_eq!(counts.put_off_most, 2);
        assert_eq!(counts.waiting, 1, "put off with no failure: a second write");
        assert_eq!(counts.unkept, 0);
        q.put_off(&[all[3].id], later, PutOffFor::Second).unwrap();
        let counts = Queue::count(&*q, now).unwrap();
        assert_eq!(counts.put_off_most, 1, "set back to none");
        assert_eq!(counts.waiting, 2);
        q.put_off(&[all[4].id], later, PutOffFor::Fill).unwrap();
        q.put_off(&[all[4].id], later, PutOffFor::Fill).unwrap();
        let counts = Queue::count(&*q, now).unwrap();
        assert_eq!(counts.waiting, 1);
        assert_eq!(counts.waiting_on_fill, 1);
        let failed = |q: &Source| {
            q.due(later, 100)
                .unwrap()
                .into_iter()
                .find(|v| v.id == all[4].id)
                .unwrap()
                .failed
        };
        assert_eq!(failed(&q), -2);
        q.put_off(&[all[4].id], later, PutOffFor::Held).unwrap();
        assert_eq!(failed(&q), -2, "held: left as it is");
        q.put_off(&[all[4].id], later, PutOffFor::Failed).unwrap();
        let counts = Queue::count(&*q, now).unwrap();
        assert_eq!(counts.put_off, 2, "the line before it, and it");
        assert_eq!(counts.put_off_most, 1, "counted from none");
        assert_eq!(counts.waiting_on_fill, 0);
        q.put_off(&[all[4].id], later, PutOffFor::Second).unwrap();
        assert_eq!(q.remove(&[all[1].id, all[3].id, all[7].id]).unwrap(), 3);
        let left = q.due(later, 100).unwrap();
        assert_eq!(
            rows(&left),
            rows(&[&all[..1], &all[2..3], &all[4..7], &all[8..]].concat())
        );
        assert_eq!(
            q.remove(&[all[1].id, all[0].id]).unwrap(),
            1,
            "a line already taken out is not an error"
        );
    });
}

#[test]
fn the_queues_clock_is_the_databases() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let q = k.source.clone();
        let wall = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as i64
        };
        let before = wall();
        let now = q.now().unwrap();
        let after = wall();
        assert!(now >= before - 5_000_000 && now <= after + 5_000_000);
        std::thread::sleep(Duration::from_millis(20));
        let then = q.now().unwrap();
        assert!(then > now, "it moves: {now}, then {then}");
        let tenant = STANDARD.encode(k.tenant);
        k.ungated(
            "Robot",
            "AddMany",
            json!({"items":[{"tenant":{"id":tenant},"alias":"arm-01"}]}),
        );
        let lines = q.due(then + 1_000_000, 10).unwrap();
        assert_eq!(lines.len(), 1);
        let until = then + MINUTE;
        q.put_off(&[lines[0].id], until, PutOffFor::Second).unwrap();
        assert!(
            q.due(until - 1, 10).unwrap().is_empty(),
            "not a microsecond before"
        );
        let due = q.due(until, 10).unwrap();
        assert_eq!(due.len(), 1, "and at it");
        assert_eq!(due[0].due, until, "held as it was written");
        q.mark().unwrap();
        let last = q.now().unwrap();
        let at = q.marked().unwrap().unwrap();
        assert!(
            at >= then && at <= last,
            "the mark is the database's now: {at}, between {then} and {last}"
        );
    });
}

#[test]
fn the_queue_gives_half_a_batch_to_each() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let items: Vec<_> = (0..10)
            .map(|i| json!({"tenant":{"id":tenant},"alias":format!("arm-{i:02}")}))
            .collect();
        k.ungated("Robot", "AddMany", json!({"items":items}));
        let q = k.source.clone();
        let now = q.now().unwrap();
        let all = q.due(now, 100).unwrap();
        assert_eq!(all.len(), 10);
        for (i, v) in all[..6].iter().enumerate() {
            q.put_off(&[v.id], now + (6 - i as i64) * 1_000_000, PutOffFor::Second)
                .unwrap();
        }
        let later = now + MINUTE;
        let four = q.due(later, 4).unwrap();
        assert_eq!(
            rows(&four),
            rows(&[
                all[4].clone(),
                all[5].clone(),
                all[6].clone(),
                all[7].clone()
            ]),
            "two due again, earliest first, and two never looked at"
        );
        q.put_off(&[all[6].id, all[7].id, all[8].id], later, PutOffFor::Second)
            .unwrap();
        let four = q.due(later, 4).unwrap();
        assert_eq!(
            rows(&four),
            rows(&[
                all[3].clone(),
                all[4].clone(),
                all[5].clone(),
                all[9].clone()
            ]),
            "one never looked at, and three due again"
        );
    });
}

#[test]
fn index_a_write_reaches_the_engine_in_one_pass() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let v = k
            .walled(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"arm-01","keeper":"Ada"}),
            )
            .unwrap();
        let rid = id(&v["id"]);
        assert_eq!(k.in_queue(url), 1);
        assert!(k.e.doc("robot", rid).is_none(), "nothing before the pass");
        assert_eq!(run(k.x.pass()).unwrap(), 1);
        let d = k.e.doc("robot", rid).unwrap();
        assert_eq!(
            texts(&d),
            ["arm-01", "ada"],
            "the keeper, who is a person, is found by name"
        );
        assert_eq!(d.tenant, k.tenant);
        assert_eq!(
            d.version,
            micros(&v["dateUpdated"]),
            "the row's own version"
        );
        assert_eq!(k.in_queue(url), 0);
        k.e.reset();
        assert_eq!(run(k.x.pass()).unwrap(), 0);
        assert!(k.e.ops().is_empty());
        assert!(k.e.misuses().is_empty());
    });
}

#[test]
fn index_every_write_path_ends_in_the_right_document() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let has = |e: &Memory, kind: &str, id: [u8; 16]| e.doc(kind, id).map(|d| texts(&d));
        let r = k
            .walled(
                "Robot",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"arm-01","keeper":"Ada"}),
            )
            .unwrap();
        let rid = id(&r["id"]);
        let many = k
            .walled("Robot", "AddMany", json!({"items":[{"tenant":{"id":tenant},"alias":"arm-02"},{"tenant":{"id":tenant},"alias":"arm-03"}]}))
            .unwrap();
        run(drain(&k.x));
        assert_eq!(has(&k.e, "robot", rid).unwrap(), ["arm-01", "ada"], "Add");
        for v in many["items"].as_array().unwrap() {
            assert!(has(&k.e, "robot", id(&v["id"])).is_some(), "AddMany");
        }
        k.walled(
            "Robot",
            "Patch",
            json!({"ref":{"id":r["id"]},"dateUpdatedForce":true,"keeper":""}),
        )
        .unwrap();
        run(drain(&k.x));
        assert_eq!(
            has(&k.e, "robot", rid).unwrap(),
            ["arm-01"],
            "Patch: the cleared keeper has no line"
        );
        k.walled("Robot", "Apply", json!({"ref":{"id":r["id"]},"patch":{"messageType":"app.Robot","delta":{"entries":[{"targets":{"selectors":[{"key":{"field":{"number":4}}}]},"assign":{"value":{"s":"arm-11"}}}]}}}))
            .unwrap();
        run(drain(&k.x));
        assert_eq!(has(&k.e, "robot", rid).unwrap(), ["arm-11"], "Apply");
        let before = k.e.doc("robot", rid).unwrap().version;
        let at = stamp(before + 1_000_000);
        sql(&format!(
            "UPDATE \"pd_app__Robot\" SET \"f4\"='arm-21', \"f13\"='{at}' WHERE \"f4\"='arm-11'"
        ));
        k.record("Robot", &[rid], false).unwrap();
        run(drain(&k.x));
        assert_eq!(
            has(&k.e, "robot", rid).unwrap(),
            ["arm-21"],
            "a host's record"
        );
        k.walled("Robot", "Erase", json!({"id":r["id"]})).unwrap();
        run(drain(&k.x));
        assert!(has(&k.e, "robot", rid).is_none(), "a soft Erase");
        let err = k
            .walled("Robot", "Get", json!({"ref":{"id":r["id"]}}))
            .unwrap_err();
        assert_eq!(
            err.code, "not_found",
            "out of the index exactly when its Get answers nothing"
        );
        let gone = id(&many["items"][0]["id"]);
        sql("DELETE FROM \"pd_app__Robot\" WHERE \"f4\"='arm-02'");
        k.record("Robot", &[gone], true).unwrap();
        run(drain(&k.x));
        assert!(
            has(&k.e, "robot", gone).is_none(),
            "a host's record of a row gone"
        );
        let rd = k
            .walled(
                "Reading",
                "Add",
                json!({"robot":{"id":many["items"][1]["id"]},"celsius":21.0}),
            )
            .unwrap();
        run(drain(&k.x));
        assert!(has(&k.e, "reading", id(&rd["id"])).is_some());
        k.walled("Reading", "Erase", json!({"id":rd["id"]}))
            .unwrap();
        run(drain(&k.x));
        assert!(
            has(&k.e, "reading", id(&rd["id"])).is_none(),
            "a hard Erase"
        );
        let j = k.ungated(
            "Joint",
            "Add",
            json!({"robot":{"id":many["items"][1]["id"]},"alias":"elbow"}),
        );
        let th = k.ungated("Thing", "Add", json!({"alias":"bolt"}));
        let m = k
            .walled(
                "Machine",
                "Add",
                json!({"tenant":{"id":tenant},"alias":"press","model":"PX-1"}),
            )
            .unwrap();
        k.ungated(
            "Tenant",
            "Patch",
            json!({"ref":{"id":tenant},"dateUpdatedForce":true,"name":"Acme Works"}),
        );
        run(drain(&k.x));
        let jd = k.e.doc("joint", id(&j["id"])).unwrap();
        assert_eq!(jd.tenant, k.tenant, "its robot's tenant");
        assert_ne!(jd.version, 0, "versioned when it was read");
        let td = k.e.doc("thing", id(&th["id"])).unwrap();
        assert_eq!(td.tenant, [0; 16]);
        assert!(
            has(&k.e, "tenant", k.tenant)
                .unwrap()
                .contains(&"acme works".to_owned())
        );
        assert!(
            has(&k.e, "machine", id(&m["id"]))
                .unwrap()
                .contains(&"px-1".to_owned())
        );
        k.ungated("Joint", "Erase", json!({"id":j["id"]}));
        k.ungated("Thing", "Erase", json!({"id":th["id"]}));
        run(drain(&k.x));
        assert!(
            has(&k.e, "joint", id(&j["id"])).is_none(),
            "erased softly, with no version"
        );
        assert!(
            has(&k.e, "thing", id(&th["id"])).is_none(),
            "erased softly, in no tenant"
        );
        assert_ne!(
            k.in_queue(url),
            0,
            "the removals' lines, put off for their grace"
        );
        run(drain(&past_grace(&k.x)));
        assert_eq!(k.in_queue(url), 0);
        assert!(k.e.misuses().is_empty());
    });
}

/// An engine whose first write waits until it is let go.
struct Holding {
    e: Memory,
    held: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: tokio::sync::Notify,
}
impl search::Engine for Holding {
    fn write<'a>(&'a self, ops: &'a [search::Op]) -> search::Answer<'a, ()> {
        Box::pin(async move {
            let held = self.held.lock().unwrap().take();
            if let Some(held) = held {
                let _ = held.send(());
                self.release.notified().await;
            }
            self.e.write(ops).await
        })
    }
    fn find<'a>(&'a self, q: &'a search::Query) -> search::Answer<'a, search::Found> {
        self.e.find(q)
    }
}

#[test]
fn index_an_older_read_never_replaces_a_newer_one() {
    for then in ["patched", "erased"] {
        backends(|f, url, _| {
            let mut k = kept(f, url);
            let tenant = STANDARD.encode(k.tenant);
            let v = k
                .walled(
                    "Robot",
                    "Add",
                    json!({"tenant":{"id":tenant},"alias":"arm-01","keeper":"Ada"}),
                )
                .unwrap();
            let (tx, held) = tokio::sync::oneshot::channel();
            let holding = Arc::new(Holding {
                e: k.e.clone(),
                held: Mutex::new(Some(tx)),
                release: tokio::sync::Notify::new(),
            });
            let mut first = k.x.clone();
            first.engine = holding.clone();
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_time()
                .build()
                .unwrap();
            let done = rt.spawn(async move { first.pass().await });
            rt.block_on(held).unwrap();
            if then == "patched" {
                k.walled(
                    "Robot",
                    "Patch",
                    json!({"ref":{"id":v["id"]},"dateUpdatedForce":true,"keeper":"Grace"}),
                )
                .unwrap();
            } else {
                k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
            }
            let second = Indexer::new(k.source.clone(), k.source.clone(), Arc::new(k.e.clone()));
            rt.block_on(second.pass()).unwrap();
            holding.release.notify_one();
            rt.block_on(done).unwrap().unwrap();
            let d = k.e.doc("robot", id(&v["id"]));
            if then == "patched" {
                assert_eq!(texts(&d.unwrap()), ["arm-01", "grace"]);
            } else {
                assert!(
                    d.is_none(),
                    "a put read before the erase does not bring the row back"
                );
            }
        });
    }
    backends(|f, url, _| {
        // The same batch twice, and two loops at once.
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let mut ids = Vec::new();
        for i in 0..30 {
            let v = k
                .walled(
                    "Robot",
                    "Add",
                    json!({"tenant":{"id":tenant},"alias":format!("arm-{i:02}")}),
                )
                .unwrap();
            ids.push(id(&v["id"]));
            if i % 3 == 0 {
                k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
            }
        }
        let mut other = k.x.clone();
        other.batch = 7;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let loops: Vec<_> = [k.x.clone(), other]
            .into_iter()
            .map(|l| {
                rt.spawn(async move {
                    loop {
                        if l.pass().await? == 0 {
                            return Ok::<_, String>(());
                        }
                    }
                })
            })
            .collect();
        for l in loops {
            rt.block_on(l).unwrap().unwrap();
        }
        assert_eq!(
            k.in_queue(url),
            20,
            "the ten erased robots' lines, an Add and an Erase each, within their grace"
        );
        let want = k.e.docs();
        k.record("Robot", &ids, false).unwrap();
        run(drain(&k.x));
        assert_eq!(k.e.docs(), want, "the same rows again");
        assert_eq!(want.len(), 20 + 1, "twenty robots and the tenant");
    });
}

#[test]
fn index_while_the_engine_is_down() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        k.e.fail(search::Error::Failed("connection refused".into()));
        for alias in ["arm-01", "arm-02"] {
            k.robot(alias);
        }
        assert_eq!(k.in_queue(url), 2, "a write does not wait on the engine");
        let mut x = k.x.clone();
        x.every = Duration::from_millis(1);
        x.retry = Duration::from_millis(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ended = rt.spawn(async move {
            x.spin(async {
                let _ = stopped.await;
            })
            .await
        });
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(k.in_queue(url), 2, "the lines wait");
        assert!(!ended.is_finished(), "the loop goes on");
        k.e.heal();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while k.in_queue(url) != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the lines were never taken"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let q = search::Query {
            text: "arm".into(),
            mode: search::Mode::Prefix,
            kinds: vec![search::Kind {
                kind: "robot".into(),
                tenants: search::Set::every(),
                readable: search::Set::every(),
                fields: vec![4],
                keys: vec![],
            }],
            limit: 10,
        };
        let found = run(k.e.find(&q)).unwrap();
        assert_eq!(found.hits.len(), 2, "found by the index");
        stop.send(()).unwrap();
        rt.block_on(ended).unwrap().unwrap();
    });
}

#[test]
fn index_a_whole_tenant() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let theirs = paydirt::mint(1);
        k.ungated(
            "Tenant",
            "Add",
            json!({"id":STANDARD.encode(theirs),"alias":"other"}),
        );
        for (i, t) in [k.tenant, theirs, k.tenant, theirs].into_iter().enumerate() {
            k.ungated(
                "Robot",
                "Add",
                json!({"tenant":{"id":STANDARD.encode(t)},"alias":format!("arm-{i}")}),
            );
        }
        run(drain(&k.x));
        let in_ = |e: &Memory, t: [u8; 16]| e.docs().iter().filter(|d| d.tenant == t).count();
        assert_eq!(in_(&k.e, theirs), 3, "the tenant and two robots");
        let mine = in_(&k.e, k.tenant);
        /// An engine that can neither take out a tenant nor make its index again.
        struct Cannot(Memory);
        impl search::Engine for Cannot {
            fn write<'a>(&'a self, ops: &'a [search::Op]) -> search::Answer<'a, ()> {
                self.0.write(ops)
            }
            fn find<'a>(&'a self, q: &'a search::Query) -> search::Answer<'a, search::Found> {
                self.0.find(q)
            }
        }
        let mut cannot = k.x.clone();
        cannot.engine = Arc::new(Cannot(k.e.clone()));
        k.db.transaction(&Scope::Internal, |tx| tx.search_tenant_erased(theirs))
            .unwrap();
        run(drain(&cannot));
        assert_eq!(
            in_(&k.e, theirs),
            3,
            "an engine that can neither remove a tenant nor reindex: its documents stay"
        );
        assert_eq!(k.in_queue(url), 1, "and the line is put off in the queue");
        k.db.transaction(&Scope::Internal, |tx| tx.search_tenant_erased(theirs))
            .unwrap();
        run(drain(&k.x));
        assert_eq!(in_(&k.e, theirs), 0);
        assert_eq!(in_(&k.e, k.tenant), mine, "another tenant's are kept");
        k.db.transaction(&Scope::Internal, |tx| tx.search_tenant_restored(theirs))
            .unwrap();
        run(drain(&k.x));
        assert_eq!(in_(&k.e, theirs), 3, "every row of it again");
    });
}

#[test]
fn index_versions() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        let clock: i64 = 1_893_456_000_000_000;
        let mut x = k.x.clone();
        x.now = Some(Arc::new(move || clock));
        let v = k.robot("arm-01");
        let rid = id(&v["id"]);
        let j = k.ungated(
            "Joint",
            "Add",
            json!({"robot":{"id":v["id"]},"alias":"elbow"}),
        );
        run(drain(&x));
        assert_eq!(
            k.e.doc("robot", rid).unwrap().version,
            micros(&v["dateUpdated"])
        );
        assert_eq!(
            k.e.doc("joint", id(&j["id"])).unwrap().version,
            clock,
            "no version: when it was read"
        );
        k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
        let erased = k.source.read("robot", &[rid]).unwrap().remove(0);
        assert_ne!(erased.erased, 0);
        k.e.reset();
        run(drain(&x));
        let ops = k.e.ops();
        assert_eq!(ops.len(), 1);
        assert!(ops[0].remove);
        assert!(
            ops[0].doc.version > erased.doc.version,
            "past the row's last version"
        );
        assert!(ops[0].doc.version > erased.erased);
        sql(&format!(
            "UPDATE \"pd_app__Robot\" SET \"f14\"=NULL, \"f13\"='{}' WHERE \"f4\"='arm-01'",
            stamp(micros(&v["dateUpdated"]))
        ));
        k.record("Robot", &[rid], false).unwrap();
        run(drain(&x));
        assert!(
            k.e.doc("robot", rid).is_none(),
            "put back at an older version than its removal"
        );
        sql(&format!(
            "UPDATE \"pd_app__Robot\" SET \"f13\"='{}' WHERE \"f4\"='arm-01'",
            stamp(ops[0].doc.version + 1_000_000)
        ));
        k.record("Robot", &[rid], false).unwrap();
        run(drain(&x));
        assert!(
            k.e.doc("robot", rid).is_some(),
            "put back with a version past its removal"
        );
    });
}

#[test]
fn index_made_again_from_the_rows_answers_as_before() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        for alias in ["arm-01", "arm-02", "lift-01"] {
            k.robot(alias);
        }
        k.ungated("Thing", "Add", json!({"alias":"armature"}));
        run(drain(&k.x));
        let before = k.e.docs();
        assert!(!before.is_empty());
        k.e.clear();
        assert!(k.e.docs().is_empty(), "cleared");
        let mut ids: Vec<(String, [u8; 16])> = Vec::new();
        for kind in k.source.types() {
            for r in k.source.tenant(&kind, k.tenant, [0; 16], 1000).unwrap() {
                ids.push((kind.clone(), r.doc.id));
            }
        }
        for r in k.source.all("thing", [0; 16], 1000).unwrap() {
            ids.push(("thing".into(), r.doc.id));
        }
        for (kind, v) in &ids {
            let entity = if kind == "thing" {
                "shared.Thing".to_owned()
            } else {
                format!("app.{}", heck_case(kind))
            };
            k.db.transaction(&Scope::Internal, |tx| {
                tx.record_objects(&entity, &[*v], "/test/Reindex", false)
            })
            .unwrap();
        }
        run(drain(&k.x));
        let strip = |ds: Vec<search::Doc>| -> Vec<_> {
            ds.into_iter()
                .map(|d| (d.kind, d.id, d.tenant, d.lines))
                .collect()
        };
        assert_eq!(strip(k.e.docs()), strip(before));
    });
}

fn heck_case(kind: &str) -> String {
    let mut c = kind.chars();
    c.next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

#[test]
fn index_a_row_put_back_under_a_loop_whose_clock_runs_ahead_is_found() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        let v = k.robot("zz-back");
        let rid = id(&v["id"]);
        let mut x = k.x.clone();
        x.now = Some(Arc::new(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as i64
                + 50_000
        }));
        run(drain(&x));
        k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
        run(drain(&x));
        let now = chrono::Utc::now().timestamp_micros();
        sql(&format!(
            "UPDATE \"pd_app__Robot\" SET \"f14\"=NULL, \"f13\"='{}' WHERE \"f4\"='zz-back'",
            stamp(now)
        ));
        k.record("Robot", &[rid], false).unwrap();
        run(drain(&x));
        assert!(
            k.e.doc("robot", rid).is_some(),
            "restored after the removal was written, stamped anew"
        );
    });
}

#[test]
fn reindex_a_put_on_its_way_across_begin_is_removed() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        let tenant = STANDARD.encode(k.tenant);
        let v = k.ungated(
            "Robot",
            "Add",
            json!({"tenant":{"id":tenant},"alias":"zz-gone","keeper":"Ada Lovelace"}),
        );
        let rid = id(&v["id"]);
        run(drain(&k.x));
        k.record("Robot", &[rid], false).unwrap();
        let (tx, held) = tokio::sync::oneshot::channel();
        let holding = Arc::new(Holding {
            e: k.e.clone(),
            held: Mutex::new(Some(tx)),
            release: tokio::sync::Notify::new(),
        });
        let mut slow = k.x.clone();
        slow.engine = holding.clone();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let done = rt.spawn(async move { slow.pass().await });
        rt.block_on(held).unwrap();
        sql("DELETE FROM \"pd_app__Robot\" WHERE \"f4\"='zz-gone'");
        k.record("Robot", &[rid], true).unwrap();
        rt.block_on(drain(&k.x));
        // The fill waits until the slow put has gone on its way.
        let (into, filling) = tokio::sync::oneshot::channel::<()>();
        let into = Arc::new(Mutex::new(Some(into)));
        let go = Arc::new(tokio::sync::Notify::new());
        let (into2, go2) = (into.clone(), go.clone());
        let calls = Arc::new(Mutex::new(0));
        k.e.on_fill().before(Arc::new(move || {
            let mut n = calls.lock().unwrap();
            *n += 1;
            // The first is the begin.
            let into = if *n == 2 {
                into2.lock().unwrap().take()
            } else {
                None
            };
            drop(n);
            let go = go2.clone();
            Box::pin(async move {
                if let Some(into) = into {
                    let _ = into.send(());
                    go.notified().await;
                }
                Ok(())
            })
        }));
        let x = k.x.clone();
        let re = rt.spawn(async move { x.reindex().await });
        rt.block_on(filling).unwrap();
        holding.release.notify_one();
        rt.block_on(done).unwrap().unwrap();
        go.notify_one();
        rt.block_on(re).unwrap().unwrap();
        k.e.on_fill().heal();
        assert!(
            k.e.doc("robot", rid).is_some(),
            "swapped in with the late put"
        );
        run(drain(&k.x));
        assert!(
            k.e.doc("robot", rid).is_some(),
            "nothing is due within the grace"
        );
        run(drain(&past_grace(&k.x)));
        assert!(
            k.e.doc("robot", rid).is_none(),
            "a row erased hard has no document"
        );
        assert_eq!(k.in_queue(url), 0);
    });
}

/// payday's searchkept_test.go:401. However many servers with no engine
/// write it at once, the mark is one line, at the least key of the queue's
/// domain, saying everything, its time the database's when it was written;
/// its time moves forward and never back; it is due never, counted apart, and
/// put off by nothing; it is taken out only by a time no earlier than its own.
#[test]
fn index_the_mark_is_one_line_at_one_key() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        // A line of a row beside it, to put the mark's key and count against.
        k.robot("arm-01");
        let q = k.source.clone();
        let before = q.now().unwrap();
        std::thread::scope(|s| {
            for _ in 0..8 {
                let q = Source::new(open(f, url, false), k.source_names()).unwrap();
                s.spawn(move || q.mark().unwrap());
            }
        });
        let after = q.now().unwrap();
        assert_eq!(k.in_queue(url), 2, "the row's line and one mark");
        // The least key of the queue's domain: robot.proto's `search: {queue: 44}`.
        let mut mark = [0u8; 16];
        (mark[6], mark[8], mark[9]) = (0x80, 0x80, 44);
        let rows = q.of_kind(StaleKind::Row).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(
            mark < rows[0].id,
            "at the least key, which comes before every line"
        );
        assert_eq!(
            count_sql(
                url,
                &format!(
                    "SELECT COUNT(*) AS n FROM \"pd_app__SearchStale\" WHERE \"f8\"='{}'",
                    StaleKind::Everything.name()
                )
            ),
            1,
            "one line saying everything"
        );
        let at = q.marked().unwrap().unwrap();
        assert!(
            at >= before && at <= after,
            "the database's now, as the latest wrote it"
        );

        // A time ahead of the database's -- which nothing writes now -- is
        // not moved back.
        let ahead = at + 60 * MINUTE;
        sql(&format!(
            "UPDATE \"pd_app__SearchStale\" SET \"f16\"='{}' WHERE \"f8\"='{}'",
            stamp(ahead),
            StaleKind::Everything.name()
        ));
        q.mark().unwrap();
        assert_eq!(q.marked().unwrap(), Some(ahead), "never back");

        let later = after + 60 * MINUTE;
        let due = q.due(later, 10).unwrap();
        assert_eq!(rows_of(&due), rows_of(&rows), "never due");
        let c = Queue::count(&*q, later).unwrap();
        assert_eq!(
            (c.due, c.put_off, c.waiting, c.waiting_on_fill),
            (1, 0, 0, 0),
            "counted apart: the row's line alone"
        );
        assert_eq!(c.unkept, ahead);
        q.put_off(&[mark], later, PutOffFor::Failed).unwrap();
        assert_eq!(q.marked().unwrap(), Some(ahead), "put off by nothing");
        assert_eq!(Queue::count(&*q, later).unwrap().put_off, 0);

        assert!(
            !q.unmark(ahead - 1).unwrap(),
            "kept since the time read: stays"
        );
        assert!(q.unmark(ahead).unwrap());
        assert_eq!(q.marked().unwrap(), None);
        assert_eq!(k.in_queue(url), 1, "the row's line stays");
    });
}

fn rows_of(vs: &[Stale]) -> Vec<[u8; 16]> {
    vs.iter().map(|v| v.id).collect()
}

impl Kept {
    fn source_names(&self) -> Names {
        let dir = std::env::var_os("PAYDIRT_REFERENCE_STORAGE").unwrap();
        names(Path::new(&dir))
    }
}

#[test]
fn index_an_engine_named_again_makes_what_it_missed() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        run(k.x.reindex()).unwrap();
        let v = k
            .walled("Robot", "Add", json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-forgotten","keeper":"Ada Lovelace"}))
            .unwrap();
        let gone = id(&v["id"]);
        run(drain(&k.x));
        let begun = k.e.begun();
        // A server with no engine says so, and writes no line.
        let mut off = open(f, url, false);
        k.source.mark().unwrap();
        sql("DELETE FROM \"pd_app__Robot\" WHERE \"f4\"='zz-forgotten'");
        off.transaction(&Scope::Internal, |tx| {
            tx.record_objects("app.Robot", &[gone], "/test/Forget", true)
        })
        .unwrap();
        let who = frame(k.tenant, k.actor, &[k.tenant], "");
        let new = invoke(
            &mut off,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-new"}),
            ),
        )
        .unwrap();
        assert_eq!(
            k.in_queue(url),
            1,
            "the one line saying a server runs with no engine, and none for what it wrote"
        );
        // Named again, minutes after the last such server said it runs.
        let x = ahead(&k.x, 4 * MINUTE);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let spun = rt.spawn(async move {
            x.spin(async {
                let _ = stopped.await;
            })
            .await
        });
        std::thread::sleep(Duration::from_millis(300));
        stop.send(()).unwrap();
        rt.block_on(spun).unwrap().unwrap();
        assert!(k.e.begun() > begun, "made again");
        assert_eq!(k.in_queue(url), 0, "and the line taken out");
        assert!(
            k.e.doc("robot", gone).is_none(),
            "a person forgotten while no engine was named is not in the index"
        );
        assert!(
            k.e.doc("robot", id(&new["id"])).is_some(),
            "a row written while no engine was named is found"
        );
    });
}

#[test]
fn index_a_rolling_deploy_to_no_engine_keeps_the_mark() {
    backends(|f, url, sql| {
        let mut k = kept(f, url);
        run(k.x.reindex()).unwrap();
        let v = k.robot("zz-forgotten");
        let gone = id(&v["id"]);
        run(drain(&k.x));
        let begun = k.e.begun();
        // The replica with no engine, as it runs: it says so on the queue.
        let replica = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let (leave, left) = tokio::sync::oneshot::channel::<()>();
        let unkept = replica.spawn(search::unkept(
            k.source.clone(),
            Arc::new(|_, _| {}),
            async {
                let _ = left.await;
            },
        ));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while k.x.behind().unwrap().unkept == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the replica never said it runs"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        let spin = |x: Indexer| {
            let spun = Spinning::new(x);
            std::thread::sleep(Duration::from_millis(300));
            spun.stop();
        };
        spin(k.x.clone());
        assert_eq!(k.in_queue(url), 1, "the old loop leaves the line");
        assert_eq!(k.e.begun(), begun, "and makes nothing for it");
        // With no engine, a person forgotten and a row written: no line for
        // either, the mark alone.
        let mut off = open(f, url, false);
        sql("DELETE FROM \"pd_app__Robot\" WHERE \"f4\"='zz-forgotten'");
        off.transaction(&Scope::Internal, |tx| {
            tx.record_objects("app.Robot", &[gone], "/test/Forget", true)
        })
        .unwrap();
        let who = frame(k.tenant, k.actor, &[k.tenant], "");
        let new = invoke(
            &mut off,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-new"}),
            ),
        )
        .unwrap();
        assert_eq!(k.in_queue(url), 1, "the mark alone");
        // Named again while the replica still runs: nothing is made.
        spin(k.x.clone());
        assert_eq!(k.e.begun(), begun, "nothing made while it runs");
        assert_ne!(k.x.behind().unwrap().unkept, 0, "and the line says so");
        leave.send(()).unwrap();
        replica.block_on(unkept).unwrap();
        // Once it is gone a few minutes: made again, once.
        spin(ahead(&k.x, 4 * MINUTE));
        assert_eq!(k.e.begun(), begun + 1, "made again once");
        assert_eq!(k.in_queue(url), 0);
        assert!(
            k.e.doc("robot", gone).is_none(),
            "the person forgotten is not in it"
        );
        assert!(
            k.e.doc("robot", id(&new["id"])).is_some(),
            "and the row written is"
        );
    });
}

/// payday's searchreindex_test.go:474. Each type's rows against a count of
/// the database, the documents the engine holds, the shapes, the queue, and a
/// reindex running; and once the indexes are removed, no index to count. That
/// a search is then Unavailable, the engine asked once, is the served half
/// (tests/fleet/search.rs, `a_search_with_the_indexes_removed_is_unavailable`).
#[test]
fn the_status_of_an_index() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        for alias in ["arm-01", "arm-02", "lift-01"] {
            k.robot(alias);
        }
        let gone = k.robot("arm-03");
        k.ungated("Robot", "Erase", json!({"id":gone["id"]}));
        run(drain(&k.x));
        run(k.x.reindex()).unwrap();
        k.robot("arm-04");

        let s = run(k.x.status()).unwrap();
        assert!(s.known);
        assert_eq!(s.shape, k.x.shape);
        assert!(s.index.exists);
        assert_eq!(s.index.shape, k.x.shape);
        let mut types: Vec<_> = s.types.iter().map(|t| t.kind.clone()).collect();
        let mut declared = k.source.types();
        types.sort();
        declared.sort();
        assert_eq!(types, declared, "every type searched");
        let robots = s.types.iter().find(|t| t.kind == "robot").unwrap();
        assert_eq!(
            (robots.rows, robots.docs, robots.counted),
            (4, 3, true),
            "arm-04 is in the queue, and arm-03 erased"
        );
        let tenants = s.types.iter().find(|t| t.kind == "tenant").unwrap();
        assert_eq!(
            tenants.rows as i64,
            count_sql(url, "SELECT COUNT(*) AS n FROM \"pd_app__Tenant\"")
        );
        assert_eq!(tenants.rows, tenants.docs);
        assert_eq!(s.behind.due, 1);
        assert!(!s.reindexing());

        // A reindex held as it fills.
        let (into, filling) = tokio::sync::oneshot::channel::<()>();
        let into = Mutex::new(Some(into));
        let calls = Mutex::new(0);
        let go = Arc::new(tokio::sync::Notify::new());
        let released = go.clone();
        k.e.on_fill().before(Arc::new(move || {
            let mut n = calls.lock().unwrap();
            *n += 1;
            // The first is the begin; the second, a fill write.
            let into = if *n == 2 {
                into.lock().unwrap().take()
            } else {
                None
            };
            drop(n);
            let go = released.clone();
            Box::pin(async move {
                if let Some(into) = into {
                    let _ = into.send(());
                    go.notified().await;
                }
                Ok(())
            })
        }));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let x = k.x.clone();
        let re = rt.spawn(async move { x.reindex().await });
        rt.block_on(filling).unwrap();
        assert!(rt.block_on(k.x.status()).unwrap().reindexing());
        go.notify_one();
        rt.block_on(re).unwrap().unwrap();
        k.e.on_fill().heal();
        assert!(!run(k.x.status()).unwrap().reindexing());

        run(k.x.remove_indexes()).unwrap();
        let s = run(k.x.status()).unwrap();
        assert!(!s.index.exists);
        assert!(s.types.iter().all(|t| !t.counted), "no index to count");
    });
}

/// `sql` run on the database at `url`, by a value a closure can own.
fn exec_sql(url: &str, sql: &str) {
    #[cfg(feature = "postgres")]
    if url.starts_with("postgres") {
        diesel::PgConnection::establish(url)
            .unwrap()
            .batch_execute(sql)
            .unwrap();
        return;
    }
    diesel::SqliteConnection::establish(url)
        .unwrap()
        .batch_execute(sql)
        .unwrap()
}

/// An engine that can write and find, and nothing beside: no reindex, no
/// count, no tenant taken out at once.
struct Unable(Memory);
impl search::Engine for Unable {
    fn write<'a>(&'a self, ops: &'a [search::Op]) -> search::Answer<'a, ()> {
        self.0.write(ops)
    }
    fn find<'a>(&'a self, q: &'a search::Query) -> search::Answer<'a, search::Found> {
        self.0.find(q)
    }
}

/// The rows as `inner` reads them, with `then` run once after the first read
/// of `kind` -- by `read` or by `all`, as `on` says.
struct ReadThen {
    inner: Arc<Source>,
    kind: &'static str,
    on_all: bool,
    then: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl ReadThen {
    fn after(&self, kind: &str, all: bool) {
        if kind == self.kind && all == self.on_all {
            if let Some(f) = self.then.lock().unwrap().take() {
                f();
            }
        }
    }
}
impl Rows for ReadThen {
    fn types(&self) -> Vec<String> {
        self.inner.types()
    }
    fn read(&self, kind: &str, ids: &[search::Id]) -> Result<Vec<search::Row>, String> {
        let rows = self.inner.read(kind, ids);
        self.after(kind, false);
        rows
    }
    fn tenant(
        &self,
        kind: &str,
        tenant: search::Id,
        after: search::Id,
        n: usize,
    ) -> Result<Vec<search::Row>, String> {
        self.inner.tenant(kind, tenant, after, n)
    }
    fn all(&self, kind: &str, after: search::Id, n: usize) -> Result<Vec<search::Row>, String> {
        let rows = self.inner.all(kind, after, n);
        self.after(kind, true);
        rows
    }
    fn count(&self, kind: &str) -> Result<usize, String> {
        Rows::count(&*self.inner, kind)
    }
}

/// A loop of `x` spun on threads of its own until the returned sender is
/// dropped or sent to; `until` waits on what it keeps.
struct Spinning {
    rt: tokio::runtime::Runtime,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    ended: Option<tokio::task::JoinHandle<Result<(), String>>>,
}
impl Spinning {
    fn new(mut x: Indexer) -> Self {
        x.every = Duration::from_millis(1);
        x.retry = Duration::from_millis(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ended = rt.spawn(async move {
            x.spin(async {
                let _ = stopped.await;
            })
            .await
        });
        Self {
            rt,
            stop: Some(stop),
            ended: Some(ended),
        }
    }
    fn until(&self, what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "never: {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.rt
            .block_on(self.ended.take().unwrap())
            .unwrap()
            .unwrap();
    }
}

fn arm(kind: &str) -> search::Query {
    search::Query {
        text: "arm".into(),
        mode: search::Mode::Prefix,
        kinds: vec![search::Kind {
            kind: kind.into(),
            tenants: search::Set::every(),
            readable: search::Set::every(),
            fields: vec![4],
            keys: vec![],
        }],
        limit: 10,
    }
}

/// payday's searchreindex_test.go:286. A fill the engine stops partway is
/// abandoned: the old index answers as it did, nothing is left beside it, and
/// the next reindex succeeds.
#[test]
fn a_reindex_that_fails_leaves_the_old_index() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        for alias in ["arm-01", "arm-02", "lift-01"] {
            k.robot(alias);
        }
        k.ungated("Thing", "Add", json!({"alias":"armature"}));
        run(drain(&k.x));
        run(k.x.reindex()).unwrap();
        let before = k.e.docs();
        let calls = Arc::new(Mutex::new(0));
        let counted = calls.clone();
        k.e.on_fill().before(Arc::new(move || {
            let mut n = counted.lock().unwrap();
            *n += 1;
            // The begin, the first write, and then the disk is full.
            let full = *n == 3;
            Box::pin(async move {
                if full {
                    Err(search::Error::Failed("disk full".into()))
                } else {
                    Ok(())
                }
            })
        }));
        let err = run(k.x.reindex()).unwrap_err();
        assert!(
            matches!(&err, search::Error::Failed(m) if m.contains("disk full")),
            "a reindex that failed, told apart from an engine that cannot: {err}"
        );
        assert!(*calls.lock().unwrap() >= 3, "stopped partway");
        assert_eq!(k.e.docs(), before, "the old index answers as it did");
        assert!(!k.e.filling().1, "nothing is left beside it");
        k.e.on_fill().heal();
        run(k.x.reindex()).unwrap();
        assert_eq!(k.e.docs().len(), before.len(), "the next reindex succeeds");
    });
}

/// payday's searchreindex_test.go:394. An index cleared answers nothing, and
/// made again from the rows by a reindex answers as it did.
#[test]
fn a_reindex_answers_as_before() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        for alias in ["arm-01", "arm-02", "lift-01"] {
            k.robot(alias);
        }
        k.ungated("Thing", "Add", json!({"alias":"armature"}));
        run(drain(&k.x));
        let strip = |ds: Vec<search::Doc>| -> Vec<_> {
            ds.into_iter()
                .map(|d| (d.kind, d.id, d.tenant, d.lines))
                .collect()
        };
        let before = strip(k.e.docs());
        let found = run(k.e.find(&arm("robot"))).unwrap().hits.len();
        assert_eq!(found, 2);
        k.e.clear();
        assert!(
            run(k.e.find(&arm("robot"))).unwrap().hits.is_empty(),
            "cleared, it answers nothing"
        );
        run(k.x.reindex()).unwrap();
        assert_eq!(strip(k.e.docs()), before);
        assert_eq!(run(k.e.find(&arm("robot"))).unwrap().hits.len(), found);
    });
}

/// payday's searchreindex_test.go:533. An engine without the abilities the
/// loop may use: a reindex and a removal of the indexes are refused, saying
/// why; the loop runs and drains the queue, making nothing; the status says
/// the rows and the queue, and that it cannot say the rest.
#[test]
fn an_engine_without_the_abilities_in_the_app() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        k.robot("arm-01");
        let mut x = k.x.clone();
        x.engine = Arc::new(Unable(k.e.clone()));
        let begun = k.e.begun();
        // ErrUnsupported: a kind of its own, told apart from a failure.
        let err = run(x.reindex()).unwrap_err();
        assert!(matches!(err, search::Error::Unsupported(_)), "{err}");
        assert!(
            err.to_string().contains("the engine cannot do this"),
            "{err}"
        );
        let err = run(x.remove_indexes()).unwrap_err();
        assert!(matches!(err, search::Error::Unsupported(_)), "{err}");
        assert!(
            err.to_string().contains("the engine cannot do this"),
            "{err}"
        );
        let spun = Spinning::new(x.clone());
        spun.until("the queue drained", || k.in_queue(url) == 0);
        spun.stop();
        assert_eq!(k.e.begun(), begun, "nothing made");
        let s = run(x.status()).unwrap();
        assert!(!s.known, "it cannot say which index it has");
        assert!(s.types.iter().all(|t| !t.counted), "nor count");
        let robots = s.types.iter().find(|t| t.kind == "robot").unwrap();
        assert_eq!(robots.rows, 1);
        assert_eq!(s.behind.due, 0);
    });
}

/// payday's searchreindex_test.go:330. As the loop starts: an index of this
/// build's shape is left as it is; one of another shape is made again; and
/// with none, the engine answers no search until the loop has made one.
#[test]
fn the_loop_makes_the_index_as_it_starts() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        k.robot("arm-01");
        k.e.made(&k.x.shape);
        let begun = k.e.begun();
        let spun = Spinning::new(k.x.clone());
        spun.until("the queue drained", || k.in_queue(url) == 0);
        spun.stop();
        assert_eq!(k.e.begun(), begun, "of this shape: left as it is");

        k.e.made("payday.search.doc/0\nanother\n");
        let spun = Spinning::new(k.x.clone());
        spun.until("made again", || {
            k.e.begun() == begun + 1 && !k.e.filling().1
        });
        spun.stop();
        assert_eq!(
            run(k.x.status()).unwrap().index.shape,
            k.x.shape,
            "of this shape now"
        );
        assert_eq!(run(k.e.find(&arm("robot"))).unwrap().hits.len(), 1);

        run(k.x.remove_indexes()).unwrap();
        assert_eq!(
            run(k.e.find(&arm("robot"))).unwrap_err(),
            search::Error::NoIndex,
            "with none, no search is answered"
        );
        // The fill waits until it is let go: no search is answered meanwhile.
        let (into, filling) = std::sync::mpsc::channel::<()>();
        let go = Arc::new(tokio::sync::Notify::new());
        let (into, released) = (Mutex::new(Some(into)), go.clone());
        k.e.on_fill().before(Arc::new(move || {
            let into = into.lock().unwrap().take();
            let go = released.clone();
            Box::pin(async move {
                if let Some(into) = into {
                    let _ = into.send(());
                    go.notified().await;
                }
                Ok(())
            })
        }));
        let spun = Spinning::new(k.x.clone());
        filling.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            run(k.e.find(&arm("robot"))).unwrap_err(),
            search::Error::NoIndex,
            "not while it is filled"
        );
        go.notify_one();
        spun.until("made", || run(k.e.find(&arm("robot"))).is_ok());
        spun.stop();
        k.e.on_fill().heal();
        assert_eq!(
            run(k.e.find(&arm("robot"))).unwrap().hits.len(),
            1,
            "found by the index made"
        );
    });
}

/// payday's searchkept_test.go:122. A caller cannot choose a row's version:
/// a Patch naming a `dateUpdated` the row does not hold is refused, and one
/// forced is stamped past the version the row held, so the index takes it.
#[test]
fn index_a_caller_cannot_choose_a_version() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let v = k.robot("m-old");
        let rid = id(&v["id"]);
        run(drain(&k.x));
        let held = k.e.doc("robot", rid).unwrap().version;
        let err = k
            .walled(
                "Robot",
                "Patch",
                json!({"ref":{"id":v["id"]},"dateUpdated":"2001-02-03T04:05:06Z","alias":"m-new"}),
            )
            .unwrap_err();
        assert_eq!(err.code, "failed_precondition");
        let forced = k
            .walled(
                "Robot",
                "Patch",
                json!({"ref":{"id":v["id"]},"dateUpdatedForce":true,"alias":"m-new"}),
            )
            .unwrap();
        assert!(
            micros(&forced["dateUpdated"]) > held,
            "stamped past what it held"
        );
        run(drain(&k.x));
        let doc = k.e.doc("robot", rid).unwrap();
        assert!(doc.version > held);
        assert!(
            texts(&doc).contains(&"m-new".to_owned()),
            "{:?}",
            texts(&doc)
        );
    });
}

/// payday's searchkept_test.go:61. The loop reads a row erased; the row is put
/// back -- stamped before the loop's read ended -- and the loop writes its
/// removal after. The removal is versioned by the row alone, the put of the
/// row put back is past it, and the row is found.
#[test]
fn index_a_row_put_back_while_the_loop_reads_it_erased_is_found() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let v = k.robot("zz-back");
        let rid = id(&v["id"]);
        run(drain(&k.x));
        k.walled("Robot", "Erase", json!({"id":v["id"]})).unwrap();
        let (owned, mut back) = (url.to_owned(), open(f, url, true));
        let mut x = k.x.clone();
        x.rows = Arc::new(ReadThen {
            inner: k.source.clone(),
            kind: "robot",
            on_all: false,
            then: Mutex::new(Some(Box::new(move || {
                let at = chrono::Utc::now().timestamp_micros();
                exec_sql(
                    &owned,
                    &format!(
                        "UPDATE \"pd_app__Robot\" SET \"f14\"=NULL, \"f13\"='{}' WHERE \"f4\"='zz-back'",
                        stamp(at)
                    ),
                );
                back.transaction(&Scope::Internal, |tx| {
                    tx.record_objects("app.Robot", &[rid], "/test/Restore", false)
                })
                .unwrap();
            }))),
        });
        run(drain(&x));
        run(drain(&k.x));
        run(drain(&past_grace(&k.x)));
        assert_eq!(k.in_queue(url), 0);
        k.walled("Robot", "Get", json!({"ref":{"id":v["id"]}}))
            .expect("put back");
        let doc = k.e.doc("robot", rid).expect("found");
        assert!(texts(&doc).contains(&"zz-back".to_owned()));
    });
}

/// payday's searchkept_test.go:150. A fill reads a page of a tenant's rows;
/// the tenant is taken out whole and its line done while the fill runs; the
/// fill writes the page. The line's second removal, a grace later, is against
/// the index swapped in, takes the tenant's documents out, and the line with
/// it.
#[test]
fn reindex_a_fill_does_not_outlive_a_tenant_erased_whole() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let theirs = paydirt::mint(1);
        k.ungated(
            "Tenant",
            "Add",
            json!({"id":STANDARD.encode(theirs),"alias":"other"}),
        );
        for alias in ["zz-1", "zz-2"] {
            k.ungated(
                "Robot",
                "Add",
                json!({"tenant":{"id":STANDARD.encode(theirs)},"alias":alias}),
            );
        }
        k.robot("arm-01");
        run(drain(&k.x));
        let (owned, mut gone, loop_) = (url.to_owned(), open(f, url, true), k.x.clone());
        let mut x = k.x.clone();
        x.rows = Arc::new(ReadThen {
            inner: k.source.clone(),
            kind: "robot",
            on_all: true,
            then: Mutex::new(Some(Box::new(move || {
                exec_sql(
                    &owned,
                    "DELETE FROM \"pd_app__Robot\" WHERE \"f4\" IN ('zz-1','zz-2')",
                );
                gone.transaction(&Scope::Internal, |tx| tx.search_tenant_erased(theirs))
                    .unwrap();
                // The line is taken while the fill runs, on a loop of its own.
                std::thread::spawn(move || run(drain(&loop_)))
                    .join()
                    .unwrap();
            }))),
        });
        let in_ = |e: &Memory, t: [u8; 16]| {
            e.docs()
                .iter()
                .filter(|d| d.tenant == t && d.kind == "robot")
                .count()
        };
        run(x.reindex()).unwrap();
        assert_eq!(in_(&k.e, theirs), 2, "the fill wrote the page it read");
        assert_eq!(
            k.in_queue(url),
            1,
            "the line waits a grace for its second removal"
        );
        run(drain(&past_grace(&k.x)));
        assert_eq!(in_(&k.e, theirs), 0, "taken out of the index swapped in");
        assert_eq!(k.in_queue(url), 0, "and the line with it");
        assert_eq!(in_(&k.e, k.tenant), 1, "another tenant's are kept");
    });
}

/// payday's search_doc_test.go:40: the document of each row of a type that
/// declares a search, as the loop reads it: its type, its key, its tenant --
/// its own for a tenant, through two steps for a joint, through its stamp for
/// a reading, none for a joint that names no robot and for a global thing --
/// and a line for each value of a declared field, in the order declared, the
/// text folded, a map's entries in the order of their keys, an empty value
/// none. The version is the row's `date_updated` where the entity has one,
/// and none (0) where it has none: the moment a row is read is the loop's to
/// give it (`index_versions`). Payday's typed function and its refusal of no
/// message are its Go API, and not ported.
#[test]
fn the_document_of_each_searched_row() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let tenant = k.ungated(
            "Tenant",
            "Add",
            json!({"alias":"acme","name":"Ａｃｍｅ Corp","labels":{"region":"Seoul","cad/File":"Cover.STEP","empty":""}}),
        );
        let acme = id(&tenant["id"]);
        let owned = json!({"id":tenant["id"]});
        let robot = k.ungated(
            "Robot",
            "Add",
            json!({"tenant":owned,"alias":"arm-01","keeper":"Kim MINSU"}),
        );
        let joint = k.ungated(
            "Joint",
            "Add",
            json!({"robot":{"id":robot["id"]},"alias":"Elbow"}),
        );
        let orphan = k.ungated("Joint", "Add", json!({"alias":"orphan"}));
        let machine = k.ungated(
            "Machine",
            "Add",
            json!({"tenant":owned,"alias":"press-1","model":"ＨＰ-200","settings":{"speed":"Fast","mode":""}}),
        );
        let reading = k.ungated(
            "Reading",
            "Add",
            json!({"robot":{"id":robot["id"]},"celsius":21.5}),
        );
        let thing = k.ungated("Thing", "Add", json!({"alias":"Bolt"}));
        // Each as a Get answers it: a row as a reader holds it.
        let got = |k: &mut Kept, kind: &str, v: &Value| {
            k.ungated(kind, "Get", json!({"ref":{"id":v["id"]}}))
        };
        let tenant = got(&mut k, "Tenant", &tenant);
        let robot = got(&mut k, "Robot", &robot);
        let machine = got(&mut k, "Machine", &machine);

        let line = |field: i32, key: &str, text: &str| search::Line {
            field,
            key: key.into(),
            text: text.into(),
        };
        let hex = |v: &Value| search::id(&id(&v["id"]));
        for (what, kind, v, tenant_of, version, lines) in [
            (
                "the tenant",
                "tenant",
                &tenant,
                acme,
                micros(&tenant["dateUpdated"]),
                vec![
                    line(4, "", "acme"),
                    line(5, "", "acme corp"),
                    line(7, "cad/File", "cover.step"),
                    line(7, "region", "seoul"),
                ],
            ),
            (
                "a robot",
                "robot",
                &robot,
                acme,
                micros(&robot["dateUpdated"]),
                vec![line(4, "", "arm-01"), line(32, "", "kim minsu")],
            ),
            (
                "a machine",
                "machine",
                &machine,
                acme,
                micros(&machine["dateUpdated"]),
                vec![
                    line(1, "", &hex(&machine)),
                    line(4, "", "press-1"),
                    line(8, "", "hp-200"),
                    line(23, "speed", "fast"),
                ],
            ),
            (
                "a joint, two steps from its tenant",
                "joint",
                &joint,
                acme,
                0,
                vec![line(4, "", "elbow")],
            ),
            (
                "a joint that names no robot, in no tenant",
                "joint",
                &orphan,
                [0; 16],
                0,
                vec![line(4, "", "orphan")],
            ),
            (
                "a reading, in the tenant its stamp says",
                "reading",
                &reading,
                acme,
                0,
                vec![line(1, "", &hex(&reading))],
            ),
            (
                "a thing, global and so in no tenant, its description empty, its identifier declared last",
                "thing",
                &thing,
                [0; 16],
                0,
                vec![line(4, "", "bolt"), line(1, "", &hex(&thing))],
            ),
        ] {
            let read = k.source.read(kind, &[id(&v["id"])]).unwrap();
            assert_eq!(read.len(), 1, "{what}");
            assert_eq!(read[0].erased, 0, "{what}");
            assert_eq!(
                read[0].doc,
                search::Doc {
                    kind: kind.into(),
                    id: id(&v["id"]),
                    tenant: tenant_of,
                    version,
                    lines,
                },
                "{what}"
            );
            if version != 0 {
                assert_ne!(
                    read[0].doc.version, 0,
                    "{what}: a version field stamped on every write"
                );
            }
            // Every document is one an engine takes.
            let e = Memory::new();
            run(e.write(&[search::Op::put(read[0].doc.clone())])).unwrap();
            assert!(e.misuses().is_empty(), "{what}: {:?}", e.misuses());
        }
        // A row of an entity that declares no search has no document.
        assert!(k.source.read("cell", &[paydirt::mint(10)]).is_err());
    });
}

/// Two writes of a row in one microsecond of the clock are two versions to an
/// engine: a search document carries its row's version to the microsecond, as
/// payday's does, so a write steps the version to the next microsecond and not
/// the next nanosecond. The put of the earlier read, landing after the later
/// one's, does not put the row back as it was.
#[test]
fn index_two_writes_in_one_microsecond_are_two_versions() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        // A clock stopped 100ns into a microsecond.
        let at = chrono::DateTime::from_timestamp(1_893_456_000, 100).unwrap();
        k.db =
            open(f, url, true).with_inputs(paydirt_store::Inputs::new(move || at, paydirt::mint));
        let v = k.robot("arm-01");
        let rid = id(&v["id"]);
        let first = k.source.read("robot", &[rid]).unwrap().remove(0);
        let mut versions = vec![micros(&v["dateUpdated"])];
        for alias in ["arm-02", "arm-03"] {
            let w = k
                .walled(
                    "Robot",
                    "Patch",
                    json!({"ref":{"id":v["id"]},"dateUpdatedForce":true,"alias":alias}),
                )
                .unwrap();
            versions.push(micros(&w["dateUpdated"]));
        }
        assert!(
            versions.windows(2).all(|w| w[0] < w[1]),
            "each write a microsecond of its own: {versions:?}"
        );
        let last = k.source.read("robot", &[rid]).unwrap().remove(0);
        assert!(last.doc.version > first.doc.version);
        run(k.e.write(&[search::Op::put(last.doc.clone())])).unwrap();
        run(k.e.write(&[search::Op::put(first.doc.clone())])).unwrap();
        assert_eq!(
            texts(&k.e.doc("robot", rid).unwrap()),
            ["arm-03"],
            "the earlier read, landing last, is dropped"
        );
    });
}

/// A call that wrote rows of two types reads the second back once the engine
/// has the first, and another call may hold the write lock by then. The read
/// waits off the threads that answer calls, so on a runtime of one thread the
/// other call still ends, and both rows are indexed.
#[test]
fn index_what_a_call_wrote_beside_a_call_that_holds_the_store() {
    backends(|f, url, _| {
        let mut k = kept(f, url);
        let robot = id(&k.robot("arm-01")["id"]);
        let thing = id(&k.ungated("Thing", "Add", json!({"alias":"bolt"}))["id"]);
        let q = &k.source;
        let lines = q.due(q.now().unwrap() + MINUTE, 10).unwrap();
        assert_eq!(lines.len(), 2);
        k.e.on_write().delay(Duration::from_millis(100));
        let request = "request".to_owned();
        let begin = Packet::Begin {
            id: request.clone(),
            frame: frame(k.tenant, k.actor, &[k.tenant], ""),
        };
        let finish = Packet::Finish {
            id: request,
            commit: true,
        };
        let fresh = search::Fresh::new(k.x.clone());
        let db = &mut k.db;
        run(async {
            tokio::join!(fresh.after("/app.RobotService/Add", &lines), async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                db.handle(begin).unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
                db.handle(finish).unwrap();
            })
        });
        assert!(k.e.doc("robot", robot).is_some(), "the first");
        assert!(k.e.doc("thing", thing).is_some(), "the second");
    });
}
