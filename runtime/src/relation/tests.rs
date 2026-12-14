use super::*;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

const MODEL: &str = r#"{"version":1,"entities":[
 {"name":"app.Tenant","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"}]},
 {"name":"app.Holder","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"},{"name":"pin","json":"pin","number":4,"kind":"string"}]},
 {"name":"app.Robot","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"},{"name":"cell","json":"cell","number":3,"kind":"message","target":"app.Cell"}]},
 {"name":"app.Cell","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"}]},
 {"name":"app.Audit","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"}]}
]}"#;
const POLICIES: &str = r#"{
 "app.Tenant":{"entity":{"domain":1,"own":"OWN_TENANT","tenant":{}}},
 "app.Holder":{"entity":{"domain":2,"own":"OWN_HOLDER"},"fields":{"pin":{"secret":true}}},
 "app.Robot":{"entity":{"domain":7}},
 "app.Cell":{"entity":{"domain":10}},
 "app.Audit":{"entity":{"domain":3,"own":"OWN_AUDIT","tenanted":{"field":["tenant_id"]}}}
}"#;

fn names() -> Names {
    Names::from_storage(MODEL, POLICIES).unwrap()
}
fn sleep() -> Sleep {
    Arc::new(|d| Box::pin(tokio::time::sleep(d)))
}
fn id(domain: u8, n: u8) -> Id {
    let mut v = paydirt::mint(domain);
    v[15] = n;
    v
}
fn frame() -> Frame {
    serde_json::from_value(serde_json::json!({
        "tenant": [1],
        "actor": id(2, 1).to_vec(),
        "row": {"entity":"app.Holder","value":{"id":"x","pin":"1234","name":"ann"}},
        "action": "/app.RobotService/Get"
    }))
    .unwrap()
}

type Answer = Box<dyn Fn(&Query) -> std::result::Result<Vec<bool>, Failed> + Send + Sync>;
struct Fake {
    answer: Answer,
    asked: Mutex<Vec<Query>>,
    delay: Option<Duration>,
    lists: Option<Readable>,
}
impl Fake {
    fn new(
        f: impl Fn(&Query) -> std::result::Result<Vec<bool>, Failed> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            answer: Box::new(f),
            asked: Default::default(),
            delay: None,
            lists: None,
        })
    }
}
impl Checker for Fake {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, std::result::Result<Vec<bool>, Failed>> {
        Box::pin(async move {
            self.asked.lock().unwrap().push(q.clone());
            if let Some(d) = self.delay {
                tokio::time::sleep(d).await;
            }
            (self.answer)(q)
        })
    }
    fn lister(&self) -> Option<&dyn Lister> {
        self.lists.as_ref().map(|_| self as &dyn Lister)
    }
}
impl Lister for Fake {
    fn readable<'a>(
        &'a self,
        _: &'a Listing,
    ) -> BoxFuture<'a, std::result::Result<Readable, Failed>> {
        Box::pin(async move { Ok(self.lists.clone().unwrap()) })
    }
}

fn guard(c: Arc<dyn Checker>, o: Options) -> Guard {
    Guard::new(
        c,
        Options {
            entities: if o.entities.is_empty() {
                vec!["app.*".into()]
            } else {
                o.entities
            },
            sleep: Some(sleep()),
            ..o
        },
        names(),
    )
    .unwrap()
}

#[test]
fn the_table_is_read_off_the_model() {
    let n = names();
    assert_eq!(n.kind("app.Robot"), Some("robot"));
    assert_eq!(n.kind_of(&id(10, 1)), Some("cell"));
    assert_eq!(n.parents("app.Robot"), ["cell", "tenant"]);
    assert_eq!(n.parents("app.Cell"), ["tenant"]);
    assert!(n.parents("app.Tenant").is_empty());
    assert!(n.parents("app.Audit").is_empty());
    assert_eq!(n.subjects(), ["app.Holder"]);
    let e: Vec<_> = n
        .edges("app.Robot")
        .iter()
        .map(|e| e.field.as_str())
        .collect();
    assert_eq!(e, ["tenant", "cell"]);
    let all = n.select(&["*.*".into()]).unwrap();
    assert!(all.contains("app.Holder") && all.contains("app.Tenant") && !all.contains("app.Audit"));
    assert!(n.select(&["app.Audit".into()]).is_err());
    assert!(n.select(&[]).is_err());
    let p = n.principal(&frame());
    assert_eq!(
        p.row.unwrap().value,
        serde_json::json!({"id":"x","name":"ann"})
    );
}

#[tokio::test]
async fn one_question_is_asked_once_and_an_unselected_one_not_at_all() {
    let f = Fake::new(|q| Ok(q.items.iter().map(|v| v.object[15] != 2).collect()));
    let g = guard(f.clone(), Options::default());
    let (a, b) = (id(7, 1), id(7, 2));
    let items = [
        Item::read("app.Robot", a),
        Item::read("app.Robot", b),
        Item::read("app.Robot", a),
        Item::read("app.Audit", id(3, 2)),
    ];
    let got = g
        .check(Some(&frame()), "", "/app.RobotService/List", &items)
        .await
        .unwrap();
    assert_eq!(got, [true, false, true, true]);
    let asked = f.asked.lock().unwrap();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].items.len(), 2);
    assert_eq!(asked[0].items[0].kind, "robot");
    assert_eq!(asked[0].method, "/app.RobotService/List");
    // The adapter gets the caller with its secrets removed.
    assert!(
        asked[0]
            .frame
            .row
            .as_ref()
            .unwrap()
            .value
            .get("pin")
            .is_none()
    );
}

#[tokio::test]
async fn adds_under_two_parents_are_two_questions() {
    let f = Fake::new(|q| Ok(vec![true; q.items.len()]));
    let g = guard(f.clone(), Options::default());
    let add = |cell: Id| Item {
        action: Action::add(),
        entity: "app.Robot".into(),
        kind: String::new(),
        object: none(7),
        edges: vec![Link {
            field: "cell".into(),
            entity: "app.Cell".into(),
            kind: String::new(),
            object: cell,
        }],
        cleared: vec![],
    };
    let (c, d) = (id(10, 1), id(10, 2));
    g.check(
        Some(&frame()),
        "",
        "/app.RobotService/AddMany",
        &[add(c), add(d), add(c)],
    )
    .await
    .unwrap();
    let asked = f.asked.lock().unwrap();
    assert_eq!(asked[0].items.len(), 2);
    assert_eq!(asked[0].items[0].edges[0].kind, "cell");
}

#[tokio::test]
async fn a_skip_is_by_the_outer_method() {
    let f = Fake::new(|q| Ok(vec![false; q.items.len()]));
    let g = guard(
        f.clone(),
        Options {
            skip: Some(Arc::new(|m| m == "/app.RobotService/List")),
            ..Default::default()
        },
    );
    let items = [Item::read("app.Robot", id(7, 1))];
    let by = "/app.RobotService/List";
    assert_eq!(
        g.check(Some(&frame()), "", by, &items).await.unwrap(),
        [true]
    );
    assert_eq!(
        g.check(Some(&frame()), "/app.RobotService/Watch", by, &items)
            .await
            .unwrap(),
        [false]
    );
    assert_eq!(
        g.readable(Some(&frame()), "", by, "app.Robot")
            .await
            .unwrap(),
        Readable::All
    );
}

#[tokio::test]
async fn nothing_to_ask_needs_no_frame_and_something_does() {
    let f = Fake::new(|q| Ok(vec![true; q.items.len()]));
    let g = guard(f, Options::default());
    let by = "/app.AuditService/Get";
    assert!(
        g.check(None, "", by, &[Item::read("app.Audit", id(3, 1))])
            .await
            .is_ok()
    );
    let e = g
        .check(None, "", by, &[Item::read("app.Robot", id(7, 1))])
        .await
        .unwrap_err();
    assert_eq!(e.code, "unauthenticated");
}

/// Relations are of somebody: a frame of nobody's -- a caller with no
/// credential, served a public read -- is answered `Unauthenticated` by the
/// Guard itself for whatever the relations decide, as a call with no frame
/// is, and the engine and its lister are not asked. A call decided and the
/// rows it carried are asked about through these same questions. What the
/// relations do not decide is nobody's to read without asking.
#[tokio::test]
async fn the_guard_asks_nothing_for_nobody() {
    use crate::Call;
    use paydirt_model::Model;
    use serde_json::Value;
    let f = Arc::new(Fake {
        lists: Some(Readable::All),
        ..Arc::into_inner(Fake::new(|q| Ok(vec![true; q.items.len()]))).unwrap()
    });
    let listed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    struct Counted(Arc<Fake>, Arc<std::sync::atomic::AtomicUsize>);
    impl Checker for Counted {
        fn check<'a>(
            &'a self,
            q: &'a Query,
        ) -> BoxFuture<'a, std::result::Result<Vec<bool>, Failed>> {
            self.0.check(q)
        }
        fn lister(&self) -> Option<&dyn Lister> {
            Some(self)
        }
    }
    impl Lister for Counted {
        fn readable<'a>(
            &'a self,
            q: &'a Listing,
        ) -> BoxFuture<'a, std::result::Result<Readable, Failed>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Lister::readable(&*self.0, q)
        }
    }
    let g = guard(
        Arc::new(Counted(f.clone(), listed.clone())),
        Options {
            entities: vec!["app.Robot".into()],
            ..Default::default()
        },
    );
    let nobody = Frame::nobody("/app.RobotService/Get".into(), None);
    let by = "/app.RobotService/Get";
    let robot = [Item::read("app.Robot", id(7, 1))];

    let e = g.check(Some(&nobody), "", by, &robot).await.unwrap_err();
    assert_eq!(e.code, "unauthenticated", "a check: {e:?}");
    let e = g.streamed(Some(&nobody), "", by, &robot).await.unwrap_err();
    assert_eq!(e.code, "unauthenticated", "a stream's check: {e:?}");
    let e = g
        .readable(Some(&nobody), "", "/app.RobotService/List", "app.Robot")
        .await
        .unwrap_err();
    assert_eq!(e.code, "unauthenticated", "a listing: {e:?}");

    let model: Model = serde_json::from_str(MODEL).unwrap();
    let send = |_: Call| -> BoxFuture<'static, Result<Value>> {
        Box::pin(async { Ok(serde_json::json!({"names":[{}]})) })
    };
    let get = |entity: &str| Call {
        entity: entity.into(),
        method: "Get".into(),
        request: serde_json::json!({}),
    };
    assert!(f.asked.lock().unwrap().is_empty(), "the engine was asked");
    assert_eq!(listed.load(Ordering::SeqCst), 0, "the lister was asked");

    // What the relations do not decide is not refused.
    let cell = [Item::read("app.Cell", id(10, 1))];
    assert_eq!(
        g.check(Some(&nobody), "", "/app.CellService/Get", &cell)
            .await
            .unwrap(),
        [true]
    );
    g.decide(&model, Some(&nobody), get("app.Cell"), &send)
        .await
        .unwrap();
    assert_eq!(
        g.readable(Some(&nobody), "", "/app.CellService/List", "app.Cell")
            .await
            .unwrap(),
        Readable::All
    );
    assert!(f.asked.lock().unwrap().is_empty());

    // Somebody's frame is asked about as ever.
    g.check(Some(&frame()), "", by, &robot).await.unwrap();
    assert_eq!(f.asked.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_engine_that_cannot_answer_fails_the_call() {
    let items = [Item::read("app.Robot", id(7, 1))];
    let by = "/app.RobotService/Get";
    for (f, code) in [
        (
            Fake::new(|_| Err(Failed("not found".into()))),
            "unavailable",
        ),
        (Fake::new(|_| panic!("engine")), "unavailable"),
        (Fake::new(|_| Ok(vec![])), "unavailable"),
    ] {
        let g = guard(f, Options::default());
        assert_eq!(
            g.check(Some(&frame()), "", by, &items)
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let slow = Arc::new(Fake {
        delay: Some(Duration::from_secs(5)),
        ..Arc::into_inner(Fake::new(|q| Ok(vec![true; q.items.len()]))).unwrap()
    });
    let g = guard(
        slow,
        Options {
            timeout: Duration::from_millis(30),
            ..Default::default()
        },
    );
    let e = g.check(Some(&frame()), "", by, &items).await.unwrap_err();
    assert_eq!(e.code, "deadline_exceeded");
}

#[tokio::test]
async fn a_full_guard_refuses_a_check_and_a_stream_waits_for_a_slot() {
    let slow = Arc::new(Fake {
        delay: Some(Duration::from_millis(150)),
        ..Arc::into_inner(Fake::new(|q| Ok(vec![true; q.items.len()]))).unwrap()
    });
    let g = guard(
        slow,
        Options {
            limit: 1,
            timeout: Duration::from_millis(400),
            ..Default::default()
        },
    );
    let items = [Item::read("app.Robot", id(7, 1))];
    let f = frame();
    let by = "/app.RobotService/Get";
    let held = g.check(Some(&f), "", by, &items);
    let other = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        g.check(Some(&f), "", by, &items).await
    };
    let (a, b) = tokio::join!(held, other);
    assert!(a.is_ok());
    let b = b.unwrap_err();
    assert_eq!(
        (b.code.as_str(), b.message.as_str()),
        ("resource_exhausted", "relation checker is busy")
    );

    // The stream's slots are its own: two at once on one slot both answer,
    // the second once the first gave its slot back.
    let done = AtomicUsize::new(0);
    let stream = async {
        g.streamed(Some(&f), "/payday.ResourceService/Watch", by, &items)
            .await
            .unwrap();
        done.fetch_add(1, Ordering::SeqCst);
    };
    tokio::join!(stream, async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        // A check is not refused while the stream holds its slot.
        g.check(Some(&f), "", by, &items).await.unwrap();
        g.streamed(Some(&f), "/payday.ResourceService/Watch", by, &items)
            .await
            .unwrap();
        done.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(done.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_stream_that_gets_no_slot_in_time_is_busy() {
    // A check past its timeout is dropped, which frees its slot at once: a
    // slot is held past a waiter's timeout only by the checks queued ahead of
    // it. One slot, an engine that never answers, three streams: the first
    // times out, the second gets its slot and times out after it, and the
    // third, still waiting when its own timeout passes, is refused.
    let slow = Arc::new(Fake {
        delay: Some(Duration::from_secs(5)),
        ..Arc::into_inner(Fake::new(|q| Ok(vec![true; q.items.len()]))).unwrap()
    });
    let g = guard(
        slow,
        Options {
            limit: 1,
            timeout: Duration::from_millis(100),
            ..Default::default()
        },
    );
    let items = [Item::read("app.Robot", id(7, 1))];
    let f = frame();
    let m = "/payday.ResourceService/Watch";
    let by = "/app.RobotService/Get";
    let after = |ms| {
        let (g, f, items) = (&g, &f, &items);
        async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            let at = tokio::time::Instant::now();
            let e = g.streamed(Some(f), m, by, items).await.unwrap_err();
            (at.elapsed(), e)
        }
    };
    let (a, b, c) = tokio::join!(after(0), after(5), after(10));
    assert_eq!(a.1.code, "deadline_exceeded");
    assert_eq!(b.1.code, "deadline_exceeded");
    assert!(b.0 >= Duration::from_millis(150), "{:?}", b.0);
    assert!(c.0 >= Duration::from_millis(90), "{:?}", c.0);
    assert_eq!(
        (c.1.code.as_str(), c.1.message.as_str()),
        ("resource_exhausted", "relation checker is busy")
    );
}

#[tokio::test]
async fn a_list_is_narrowed_only_by_a_lister_and_only_so_far() {
    let by = "/app.RobotService/List";
    let g = guard(
        Fake::new(|q| Ok(vec![true; q.items.len()])),
        Options::default(),
    );
    let e = g
        .readable(Some(&frame()), "", by, "app.Robot")
        .await
        .unwrap_err();
    assert_eq!(e.code, "unimplemented");
    // An entity not asked about is every row, Lister or not.
    assert_eq!(
        g.readable(Some(&frame()), "", by, "app.Audit")
            .await
            .unwrap(),
        Readable::All
    );

    let (a, b) = (id(7, 1), id(7, 2));
    let lists = |r: Readable, most| {
        let f = Arc::new(Fake {
            lists: Some(r),
            ..Arc::into_inner(Fake::new(|q| Ok(vec![true; q.items.len()]))).unwrap()
        });
        guard(
            f,
            Options {
                most,
                ..Default::default()
            },
        )
    };
    // What cannot be named to the engine is left out; counted first.
    let g = lists(Readable::Ids(vec![a, id(10, 1), b]), 3);
    assert_eq!(
        g.readable(Some(&frame()), "", by, "app.Robot")
            .await
            .unwrap(),
        Readable::Ids(vec![a, b])
    );
    let g = lists(Readable::Ids(vec![a, id(10, 1), b]), 2);
    assert_eq!(
        g.readable(Some(&frame()), "", by, "app.Robot")
            .await
            .unwrap_err()
            .code,
        "resource_exhausted"
    );
    let g = lists(Readable::All, 2);
    assert_eq!(
        g.readable(Some(&frame()), "", by, "app.Robot")
            .await
            .unwrap(),
        Readable::All
    );
}

#[test]
fn an_identifier_is_of_its_entity() {
    let g = guard(
        Fake::new(|q| Ok(vec![true; q.items.len()])),
        Options::default(),
    );
    assert!(g.identifies("app.Robot", &id(7, 1)).is_some());
    assert!(g.identifies("app.Robot", &id(10, 1)).is_none());
    assert!(g.identifies("app.Robot", &[7; 16]).is_none());
    assert!(g.identifies("app.Robot", &id(7, 1)[..15]).is_none());
    assert!(Guard::is_unread(&Guard::unread()));
    let mut f = Guard::unread();
    f.message = format!("items[1]: {}", f.message);
    assert!(!Guard::is_unread(&f));
}

/// TestARefusedChildOfAListEdgeIsLeftOut: of a field that carries a list of
/// rows, a child the relations refuse is left out of the list, the rest kept
/// in order, in one Check; a child that is only its key is still a child, and
/// asked about.
#[tokio::test]
async fn a_refused_child_of_a_list_edge_is_left_out() {
    let model = r#"{"version":1,"entities":[
 {"name":"app.Robot","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"alias","json":"alias","number":2,"kind":"string"}]},
 {"name":"app.Crew","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"robots","json":"robots","number":2,"kind":"message","target":"app.Robot","repeated":true}]}
]}"#;
    let policies = r#"{"app.Robot":{"entity":{"domain":7}},"app.Crew":{"entity":{"domain":12}}}"#;
    use base64::Engine as _;
    let enc = |v: &Id| base64::engine::general_purpose::STANDARD.encode(v);
    let vs = [id(7, 1), id(7, 2), id(7, 3)];
    let refused = vs[1];
    let f = Fake::new(move |q| Ok(q.items.iter().map(|v| v.object != refused).collect()));
    let g = Guard::new(
        f.clone(),
        Options {
            entities: vec!["app.Robot".into()],
            sleep: Some(sleep()),
            ..Default::default()
        },
        Names::from_storage(model, policies).unwrap(),
    )
    .unwrap();
    let robot = |v: Id, alias: &str| serde_json::json!({"id": enc(&v), "alias": alias});
    let mut crew = serde_json::json!({"id": enc(&id(12, 1)), "robots": [robot(vs[0], "a"), robot(vs[1], "b"), robot(vs[2], "c")]});
    g.carried(
        Some(&frame()),
        "/app.CrewService/Get",
        "/app.CrewService/Get",
        vec![("app.Crew", &mut crew)],
    )
    .await
    .unwrap();
    let kept: Vec<_> = crew["robots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["alias"].clone())
        .collect();
    assert_eq!(kept, ["a", "c"]);
    assert_eq!(f.asked.lock().unwrap().len(), 1);

    let mut only = serde_json::json!({"id": enc(&id(12, 1)), "robots": [{"id": enc(&vs[1])}]});
    g.carried(
        Some(&frame()),
        "/app.CrewService/Get",
        "/app.CrewService/Get",
        vec![("app.Crew", &mut only)],
    )
    .await
    .unwrap();
    assert_eq!(only["robots"], serde_json::json!([]));
}

/// Every call the store dispatches is one a Guard decides, one it sends as
/// it is for a reason it states, or one it refuses: a call the store comes to
/// answer is not sent undecided until it is put in one of the three.
#[test]
fn every_call_of_the_store_is_one_the_relations_say_what_they_do_with() {
    let source = include_str!("../crud.rs");
    let body = source
        .split("pub(crate) fn dispatch(")
        .nth(1)
        .and_then(|v| v.split("_ => Err(Fault::unsupported(").next())
        .unwrap();
    let mut dispatched = std::collections::BTreeSet::new();
    for line in body.lines().map(str::trim) {
        // A match arm: one or more literals, then `=>` or a guard.
        let head = line.split("=>").next().unwrap().trim();
        let mut names = Vec::new();
        for part in head.split('|').map(str::trim).filter(|v| !v.is_empty()) {
            match part.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                Some(v) => names.push(v.to_owned()),
                None => {
                    names.clear();
                    break;
                }
            }
        }
        if line.contains("=>") || line == head && !names.is_empty() {
            dispatched.extend(names);
        }
    }
    assert!(
        dispatched.contains("Get") && dispatched.contains("$watch_start"),
        "{dispatched:?}"
    );
    let said: std::collections::BTreeSet<String> = DECIDED
        .iter()
        .chain(UNDECIDED.iter().map(|(m, _)| m))
        .chain(UNHELD_CALLS)
        .map(|v| v.to_string())
        .collect();
    let unsaid: Vec<_> = dispatched.difference(&said).collect();
    assert!(unsaid.is_empty(), "the relations say nothing of {unsaid:?}");
    // What is said and not dispatched is the session's own preflight of an Add.
    let gone: Vec<_> = said.difference(&dispatched).collect();
    assert_eq!(gone, ["$check_add", "$check_add_many"]);
    for (m, why) in UNDECIDED {
        assert!(!why.is_empty() && !DECIDED.contains(m) && !UNHELD_CALLS.contains(m));
    }
}

/// A call the relations hold no decision of is refused, before anything is
/// asked or sent, where the Guard decides its entity -- a tenant's past
/// expired, a method the store does not know -- and sent
/// as it is where it does not. The calls sent
/// as they are always are.
#[tokio::test]
async fn a_call_the_relations_hold_no_decision_of_is_refused() {
    use crate::Call;
    use paydirt_model::Model;
    use serde_json::Value;
    let model: Model = serde_json::from_str(MODEL).unwrap();
    let f = Fake::new(|q| Ok(vec![true; q.items.len()]));
    let g = guard(
        f.clone(),
        Options {
            entities: vec!["app.Robot".into()],
            ..Default::default()
        },
    );
    let sent = std::sync::atomic::AtomicUsize::new(0);
    let send = |_: Call| -> BoxFuture<'static, Result<Value>> {
        sent.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(serde_json::json!({"names":[{}]})) })
    };
    let call = |entity: &str, method: &str| Call {
        entity: entity.into(),
        method: method.into(),
        request: serde_json::json!({}),
    };
    let fr = frame();
    for (family, methods) in [
        ("a tenant's past expired", &["$expire_past"][..]),
        ("a method nobody knows", &["$nobody"][..]),
    ] {
        for m in methods {
            let e = g
                .decide(&model, Some(&fr), call("app.Robot", m), &send)
                .await
                .err()
                .unwrap_or_else(|| panic!("{family}: {m} was sent undecided"));
            assert_eq!(
                (e.code.as_str(), e.message.as_str()),
                ("unimplemented", UNHELD),
                "{family}: {m}"
            );
            let d = g
                .decide(&model, Some(&fr), call("app.Cell", m), &send)
                .await
                .unwrap();
            assert_eq!(d.call.method, *m);
        }
    }
    for (m, _) in UNDECIDED {
        g.decide(&model, Some(&fr), call("app.Robot", m), &send)
            .await
            .unwrap();
    }
    assert_eq!(sent.load(Ordering::SeqCst), 0);
    assert!(f.asked.lock().unwrap().is_empty());
}

/// Every kind of packet the store takes is one the Guard decides or one
/// listed with why it touches nothing the relations decide -- once, on one
/// list -- read off the enum's own declaration: a kind added to the store is
/// refused where a Guard is installed until it is put on one.
#[test]
fn every_kind_of_packet_is_one_the_relations_say_what_they_do_with() {
    let source = include_str!("../session.rs");
    let body = source
        .split("pub enum Packet {")
        .nth(1)
        .and_then(|v| v.split("\n}\n").next())
        .unwrap();
    let declared: std::collections::BTreeSet<String> = body
        .lines()
        .filter(|l| l.starts_with("    ") && !l.starts_with("     "))
        .map(str::trim)
        .filter(|l| l.starts_with(|c: char| c.is_ascii_uppercase()))
        .map(|l| {
            l.split(|c: char| !c.is_ascii_alphanumeric())
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert!(
        declared.contains("Decided") && declared.contains("Observe") && declared.len() > 15,
        "{declared:?}"
    );
    let mut said = std::collections::BTreeSet::new();
    for (kind, why) in GUARDED_PACKETS.iter().chain(UNGUARDED_PACKETS) {
        assert!(!why.is_empty(), "{kind} says nothing of why");
        assert!(said.insert(kind.to_string()), "{kind} is listed twice");
    }
    assert_eq!(declared, said, "the lists and the enum differ");
}

/// Where a Guard is installed, a packet the Guard decides is sent only as it
/// decides it: a call that is not one of its own reads, a read of a row a
/// file is claimed for with no verdict, and an Add's input checked before
/// the Add was decided are not sent. A kind listed as touching nothing the
/// relations decide is.
#[test]
fn a_packet_is_sent_only_as_the_guard_decides_it() {
    use crate::{Call, Packet};
    let call = |method: &str| Call {
        entity: "app.Robot".into(),
        method: method.into(),
        request: serde_json::json!({}),
    };
    let refused = |p: Packet| {
        let e = sendable(&p).expect_err(p.kind());
        assert_eq!(
            (e.code.as_str(), e.message.as_str()),
            ("internal", NOT_SENT)
        );
    };
    for m in [
        "Get",
        "Add",
        "$check_add",
        "$entitlement",
        "$resource_visible",
    ] {
        refused(Packet::Call {
            id: "t".into(),
            call: call(m),
        });
        refused(Packet::AccountCall {
            id: "t".into(),
            call: call(m),
            reads: Default::default(),
        });
    }
    for m in GUARDS_OWN_READS {
        sendable(&Packet::Call {
            id: "t".into(),
            call: call(m),
        })
        .unwrap();
    }
    let asset = |verdict| Packet::AssetTenant {
        frame: frame(),
        entity: "app.Robot".into(),
        add: true,
        index: None,
        request: serde_json::json!({}),
        verdict,
    };
    refused(asset(None));
    sendable(&asset(Some(Verdict::default()))).unwrap();
    let begin = |method: &str, decided| Packet::BeginOrigin {
        id: "t".into(),
        frame: frame(),
        origin: call(method),
        decided,
    };
    refused(begin("Add", false));
    refused(begin("AddMany", false));
    sendable(&begin("Add", true)).unwrap();
    sendable(&begin("Patch", false)).unwrap();
    sendable(&Packet::Decided {
        id: "t".into(),
        call: call("Get"),
        reads: None,
        verdict: Verdict::default(),
    })
    .unwrap();
    sendable(&Packet::Begin {
        id: "t".into(),
        frame: frame(),
    })
    .unwrap();
    sendable(&Packet::TenantByAlias {
        alias: "acme".into(),
    })
    .unwrap();
}
