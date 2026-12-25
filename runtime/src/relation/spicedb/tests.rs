//! payday's `relation/relationspicedb` cases against a fake client: what each
//! item becomes on the wire, and what of an answer is believed.
use super::*;
use crate::relation::{Link, none};
use proto::authzed::api::v1::{CheckBulkPermissionsPair, CheckBulkPermissionsResponseItem};
use std::sync::Mutex;

const MODEL: &str = r#"{"version":1,"entities":[
 {"name":"app.Tenant","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"}]},
 {"name":"app.Holder","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"}]},
 {"name":"app.Robot","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"},{"name":"cell","json":"cell","number":3,"kind":"message","target":"app.Cell"}]},
 {"name":"app.Cell","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"},{"name":"tenant","json":"tenant","number":2,"kind":"message","target":"app.Tenant"}]},
 {"name":"app.Ab","key":"id","indexes":[],"fields":[{"name":"id","json":"id","number":1,"kind":"bytes"}]}
]}"#;
const POLICIES: &str = r#"{
 "app.Tenant":{"entity":{"domain":1,"own":"OWN_TENANT","tenant":{}}},
 "app.Holder":{"entity":{"domain":2,"own":"OWN_HOLDER"}},
 "app.Robot":{"entity":{"domain":7}},
 "app.Cell":{"entity":{"domain":10}},
 "app.Ab":{"entity":{"domain":11}}
}"#;
const ROBOT: u8 = 7;
const CELL: u8 = 10;

fn names() -> Names {
    Names::from_storage(MODEL, POLICIES).unwrap()
}
fn id(domain: u8, n: u8) -> Id {
    let mut v = paydirt::mint(domain);
    v[15] = n;
    v
}
/// The caller, the same holder in every frame.
fn actor() -> Id {
    static ACTOR: std::sync::LazyLock<Id> = std::sync::LazyLock::new(|| id(2, 1));
    *ACTOR
}
fn frame() -> Frame {
    serde_json::from_value(serde_json::json!({
        "tenant": [1], "actor": actor().to_vec(), "action": "/app.RobotService/Get"
    }))
    .unwrap()
}
fn query(items: Vec<Item>) -> Query {
    Query {
        frame: frame(),
        method: "/app.RobotService/Get".into(),
        by: "/app.RobotService/Get".into(),
        items,
    }
}
fn item(action: Action, entity: &str, object: Id) -> Item {
    Item {
        action,
        ..Item::read(entity, object)
    }
}
fn link(field: &str, entity: &str, object: Id) -> Link {
    Link {
        field: field.into(),
        entity: entity.into(),
        kind: String::new(),
        object,
    }
}

/// What a check asked, as `type:id#perm@type:id`.
fn said(v: &CheckBulkPermissionsRequestItem) -> String {
    let r = v.resource.as_option().unwrap();
    let s = v.subject.as_option().unwrap().object.as_option().unwrap();
    format!(
        "{}:{}#{}@{}:{}",
        r.object_type, r.object_id, v.permission, s.object_type, s.object_id
    )
}

type Answers = Box<dyn Fn(&CheckBulkPermissionsRequestItem) -> Permissionship + Send + Sync>;

/// A SpiceDB that answers each check by `answer` and each lookup with `ids`,
/// and keeps what it was asked.
struct Fake {
    answer: Answers,
    ids: Vec<String>,
    checks: Mutex<Vec<CheckBulkPermissionsRequest>>,
    lookups: Mutex<Vec<LookupResourcesRequest>>,
    /// Takes the response the fake would give and says what is sent.
    lie: Option<
        Box<dyn Fn(CheckBulkPermissionsResponse) -> CheckBulkPermissionsResponse + Send + Sync>,
    >,
    fail: Option<String>,
}
impl Fake {
    fn new(
        answer: impl Fn(&CheckBulkPermissionsRequestItem) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            answer: Box::new(move |v| {
                if answer(v) {
                    Permissionship::PERMISSIONSHIP_HAS_PERMISSION
                } else {
                    Permissionship::PERMISSIONSHIP_NO_PERMISSION
                }
            }),
            ids: Vec::new(),
            checks: Mutex::default(),
            lookups: Mutex::default(),
            lie: None,
            fail: None,
        }
    }
    fn allowing() -> Self {
        Self::new(|_| true)
    }
    fn asked(&self) -> Vec<Vec<String>> {
        self.checks
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.items.iter().map(said).collect())
            .collect()
    }
}
impl Client for Fake {
    fn check_bulk_permissions(
        &self,
        request: CheckBulkPermissionsRequest,
    ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>> {
        Box::pin(async move {
            self.checks.lock().unwrap().push(request.clone());
            if let Some(why) = &self.fail {
                return Err(Failed(why.clone()));
            }
            let res = CheckBulkPermissionsResponse {
                pairs: request
                    .items
                    .iter()
                    .map(|v| CheckBulkPermissionsPair {
                        request: v.clone().into(),
                        response: Some(oneof::check_bulk_permissions_pair::Response::Item(
                            Box::new(CheckBulkPermissionsResponseItem {
                                permissionship: (self.answer)(v).into(),
                                ..Default::default()
                            }),
                        )),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            };
            Ok(match &self.lie {
                Some(f) => f(res),
                None => res,
            })
        })
    }
    fn lookup_resources(
        &self,
        request: LookupResourcesRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>>
    {
        Box::pin(async move {
            self.lookups.lock().unwrap().push(request);
            if let Some(why) = &self.fail {
                return Err(Failed(why.clone()));
            }
            let vs: Vec<_> = self
                .ids
                .iter()
                .map(|v| {
                    Ok(LookupResourcesResponse {
                        resource_object_id: v.clone(),
                        permissionship: LookupPermissionship::LOOKUP_PERMISSIONSHIP_HAS_PERMISSION
                            .into(),
                        ..Default::default()
                    })
                })
                .collect();
            Ok(futures_util::stream::iter(vs).boxed())
        })
    }
}

/// An adapter of `f` over the robot and the cell, unless `o` names others:
/// the table's `app.Ab` is a type SpiceDB does not take.
fn adapter(f: Arc<Fake>, mut o: Options) -> Adapter {
    if o.entities.is_none() {
        o.entities = Some(vec!["app.Robot".into(), "app.Cell".into()]);
    }
    Adapter::new(
        f,
        Options {
            names: names(),
            ..o
        },
    )
    .unwrap()
}

fn holder() -> String {
    format!("holder:{}", text(&actor()))
}

/// payday's TestEachItemBecomesTheCheckOfItsDefaultNamesInOneRequest and
/// TestAnswersAreTheItemsInOrderAndAMoveNeedsBoth: one request for every item,
/// each in its default names; an Add asked of the parent it sets, a move of
/// the row and of the parent it moves to, and needing both.
#[tokio::test]
async fn each_item_is_the_check_of_its_default_names_in_one_request() {
    let (r, c) = (id(ROBOT, 1), id(CELL, 2));
    let f = Arc::new(Fake::new(move |v| v.permission != "add_robot"));
    let a = adapter(f.clone(), Options::default());
    let mut add = item(Action::add(), "app.Robot", none(ROBOT));
    add.edges = vec![link("cell", "app.Cell", c)];
    let mut moved = item(Action::patch(), "app.Robot", r);
    moved.edges = vec![link("cell", "app.Cell", c)];
    let got = a
        .check(&query(vec![
            item(Action::read(), "app.Robot", r),
            item(Action::erase(), "app.Robot", r),
            add,
            moved,
        ]))
        .await
        .unwrap();
    assert_eq!(got, [true, true, false, false]);
    let (rr, cc, h) = (text(&r), text(&c), holder());
    assert_eq!(
        f.asked(),
        [vec![
            format!("robot:{rr}#read@{h}"),
            format!("robot:{rr}#erase@{h}"),
            format!("cell:{cc}#add_robot@{h}"),
            format!("robot:{rr}#patch@{h}"),
            format!("cell:{cc}#add_robot@{h}"),
        ]]
    );
}

/// payday's TestAWriteThatClearsAParentIsAskedOfTheRow: a Patch that clears
/// the cell is asked `clear_cell` of the row beside its `patch`, and needs both.
#[tokio::test]
async fn a_write_that_clears_a_parent_is_asked_of_the_row() {
    let r = id(ROBOT, 1);
    let f = Arc::new(Fake::new(|v| v.permission != "clear_cell"));
    let a = adapter(f.clone(), Options::default());
    let mut v = item(Action::patch(), "app.Robot", r);
    v.cleared = vec!["cell".into()];
    assert_eq!(a.check(&query(vec![v])).await.unwrap(), [false]);
    let rr = text(&r);
    assert_eq!(
        f.asked(),
        [vec![
            format!("robot:{rr}#patch@{}", holder()),
            format!("robot:{rr}#clear_cell@{}", holder())
        ]]
    );
}

/// payday's TestAnAddWithNoParentToAskIsRefusedWithoutAsking and
/// TestTheParentIsTheNearestTheItemSets: an Add that sets no parent, or one
/// whose parent names no row, is refused without asking -- the next parent
/// out is not asked in its place -- and one that sets two is asked of the
/// nearest.
#[tokio::test]
async fn an_add_with_no_parent_to_ask_is_refused_without_asking() {
    let (c, t) = (id(CELL, 2), id(1, 3));
    let f = Arc::new(Fake::allowing());
    let a = adapter(f.clone(), Options::default());
    let bare = item(Action::add(), "app.Robot", none(ROBOT));
    let mut nothing = bare.clone();
    nothing.edges = vec![
        link("cell", "app.Cell", [0; 16]),
        link("tenant", "app.Tenant", t),
    ];
    let mut unseen = bare.clone();
    unseen.edges = vec![
        link("cell", "app.Cell", none(CELL)),
        link("tenant", "app.Tenant", t),
    ];
    assert_eq!(
        a.check(&query(vec![bare, nothing, unseen])).await.unwrap(),
        [false, false, false]
    );
    assert!(f.asked().is_empty());

    let mut both = item(Action::add(), "app.Robot", none(ROBOT));
    both.edges = vec![link("tenant", "app.Tenant", t), link("cell", "app.Cell", c)];
    let mut tenant = item(Action::add(), "app.Robot", none(ROBOT));
    tenant.edges = vec![link("tenant", "app.Tenant", t)];
    assert_eq!(
        a.check(&query(vec![both, tenant])).await.unwrap(),
        [true, true]
    );
    assert_eq!(
        f.asked(),
        [vec![
            format!("cell:{}#add_robot@{}", text(&c), holder()),
            format!("tenant:{}#add_robot@{}", text(&t), holder()),
        ]]
    );
}

/// payday's TestAnActionItDoesNotKnowIsNo, TestNoneIsAskedAndAnsweredNo and
/// TestNobodyIsRefusedWithoutAsking: an action it was told nothing of is no
/// unasked; an entity's none is asked and answered no whatever comes; a
/// caller with no actor is refused without asking.
#[tokio::test]
async fn what_it_cannot_ask_is_no() {
    let f = Arc::new(Fake::allowing());
    let a = adapter(f.clone(), Options::default());
    let odd = item(Action("approve".into()), "app.Robot", id(ROBOT, 1));
    let missing = item(Action::read(), "app.Robot", none(ROBOT));
    assert_eq!(
        a.check(&query(vec![odd, missing])).await.unwrap(),
        [false, false]
    );
    assert_eq!(
        f.asked(),
        [vec![format!(
            "robot:{}#read@{}",
            text(&none(ROBOT)),
            holder()
        )]]
    );

    let f = Arc::new(Fake::allowing());
    let a = adapter(f.clone(), Options::default());
    let mut q = query(vec![item(Action::read(), "app.Robot", id(ROBOT, 1))]);
    q.frame.actor = None;
    assert_eq!(a.check(&q).await.unwrap(), [false]);
    assert!(f.asked().is_empty());
}

/// payday's TestARepresentedCallIsAskedForBothPartiesInOneRequest: a device
/// calling for a person is asked for both, in one request, and allowed only
/// when both are; a delegated call for the person alone.
#[tokio::test]
async fn a_represented_call_is_asked_for_both_parties_in_one_request() {
    let (r, device) = (id(ROBOT, 1), id(2, 9));
    let dd = text(&device);
    let f = Arc::new(Fake::new(move |v| {
        v.subject
            .as_option()
            .unwrap()
            .object
            .as_option()
            .unwrap()
            .object_id
            != dd
    }));
    let a = adapter(f.clone(), Options::default());
    let mut q = query(vec![item(Action::read(), "app.Robot", r)]);
    q.frame.caller = Some(device.to_vec());
    assert_eq!(a.check(&q).await.unwrap(), [false]);
    assert_eq!(
        f.asked(),
        [vec![
            format!("robot:{}#read@{}", text(&r), holder()),
            format!("robot:{}#read@holder:{}", text(&r), text(&device)),
        ]]
    );
    q.frame.delegated = true;
    assert_eq!(a.check(&q).await.unwrap(), [true]);
    assert_eq!(f.asked()[1].len(), 1);
}

/// payday's TestOverridesAndThePrefixRenameWhatIsAsked: the prefix goes
/// before every type, a type and a permission are renamed, and a parent is
/// named.
#[tokio::test]
async fn overrides_and_the_prefix_rename_what_is_asked() {
    let (r, t) = (id(ROBOT, 1), id(1, 3));
    let f = Arc::new(Fake::allowing());
    let a = adapter(
        f.clone(),
        Options {
            prefix: "fleet".into(),
            types: [("app.Robot".to_string(), "machine".to_string())].into(),
            permissions: [
                ("read".to_string(), "view".to_string()),
                ("add".to_string(), "create".to_string()),
            ]
            .into(),
            parents: [("app.Robot".to_string(), "tenant".to_string())].into(),
            ..Default::default()
        },
    );
    let mut add = item(Action::add(), "app.Robot", none(ROBOT));
    add.edges = vec![
        link("cell", "app.Cell", id(CELL, 2)),
        link("tenant", "app.Tenant", t),
    ];
    a.check(&query(vec![item(Action::read(), "app.Robot", r), add]))
        .await
        .unwrap();
    let h = format!("fleet/{}", holder());
    assert_eq!(
        f.asked(),
        [vec![
            format!("fleet/machine:{}#view@{h}", text(&r)),
            format!("fleet/tenant:{}#create_machine@{h}", text(&t)),
        ]]
    );
}

/// payday's TestReadsAreAsConsistentAsTheOptionsSayAndWritesAlwaysFully.
#[tokio::test]
async fn reads_are_as_consistent_as_the_options_say_and_writes_always_fully() {
    use oneof::consistency::Requirement;
    let r = id(ROBOT, 1);
    let read = || query(vec![item(Action::read(), "app.Robot", r)]);
    let write = || query(vec![item(Action::erase(), "app.Robot", r)]);
    let of = |f: &Fake| {
        f.checks
            .lock()
            .unwrap()
            .iter()
            .map(|v| {
                v.consistency
                    .as_option()
                    .unwrap()
                    .requirement
                    .clone()
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    let f = Arc::new(Fake::allowing());
    let a = adapter(f.clone(), Options::default());
    a.check(&read()).await.unwrap();
    assert_eq!(of(&f), [Requirement::FullyConsistent(true)]);

    let f = Arc::new(Fake::allowing());
    let a = adapter(
        f.clone(),
        Options {
            reads: Consistency::MinimizeLatency,
            ..Default::default()
        },
    );
    a.check(&read()).await.unwrap();
    a.check(&write()).await.unwrap();
    assert_eq!(
        of(&f),
        [
            Requirement::MinimizeLatency(true),
            Requirement::FullyConsistent(true)
        ]
    );

    let f = Arc::new(Fake::allowing());
    let a = adapter(
        f.clone(),
        Options {
            reads: Consistency::AtLeastAsFresh,
            token: Some(Arc::new(|f: &Frame| {
                (f.tenant == [1]).then(|| "zed".to_string())
            })),
            ..Default::default()
        },
    );
    a.check(&read()).await.unwrap();
    let mut other = read();
    other.frame.tenant = vec![2];
    a.check(&other).await.unwrap();
    let token = ZedToken {
        token: "zed".into(),
        ..Default::default()
    };
    assert_eq!(
        of(&f),
        [
            Requirement::AtLeastAsFresh(Box::new(token)),
            Requirement::FullyConsistent(true)
        ]
    );
    assert!(
        Adapter::new(
            Arc::new(Fake::allowing()),
            Options {
                names: names(),
                reads: Consistency::AtLeastAsFresh,
                ..Default::default()
            }
        )
        .is_err(),
        "at least as fresh as no token"
    );
}

/// payday's TestWhatTheEngineCouldNotSayIsAnError and
/// TestAnAnswerThatDoesNotSayWhatItAnswersFails: an error, an answer of the
/// wrong length, one out of place, one that failed, one with no answer, and
/// an unspecified permissionship are each an error, never a no.
#[tokio::test]
async fn what_the_engine_could_not_say_is_an_error() {
    type Lie =
        Box<dyn Fn(CheckBulkPermissionsResponse) -> CheckBulkPermissionsResponse + Send + Sync>;
    let lies: Vec<(&str, Lie)> = vec![
        (
            "short",
            Box::new(|mut r| {
                r.pairs.pop();
                r
            }),
        ),
        (
            "swapped",
            Box::new(|mut r| {
                r.pairs.swap(0, 1);
                r
            }),
        ),
        (
            "failed",
            Box::new(|mut r| {
                r.pairs[1].response = Some(oneof::check_bulk_permissions_pair::Response::Error(
                    Box::new(proto::google::rpc::Status {
                        code: 3,
                        message: "no such permission".into(),
                        ..Default::default()
                    }),
                ));
                r
            }),
        ),
        (
            "no answer",
            Box::new(|mut r| {
                r.pairs[0].response = None;
                r
            }),
        ),
        (
            "unspecified",
            Box::new(|mut r| {
                r.pairs[0].response = Some(oneof::check_bulk_permissions_pair::Response::Item(
                    Box::new(CheckBulkPermissionsResponseItem::default()),
                ));
                r
            }),
        ),
    ];
    let q = query(vec![
        item(Action::read(), "app.Robot", id(ROBOT, 1)),
        item(Action::read(), "app.Robot", id(ROBOT, 2)),
    ]);
    for (what, lie) in lies {
        let mut f = Fake::allowing();
        f.lie = Some(lie);
        let a = adapter(Arc::new(f), Options::default());
        assert!(a.check(&q).await.is_err(), "{what}");
    }
    let mut f = Fake::allowing();
    f.fail = Some("down".into());
    assert!(
        adapter(Arc::new(f), Options::default())
            .check(&q)
            .await
            .is_err()
    );
}

/// payday's TestAMisconfigurationIsReportedBeforeNobodyIsRefused: an item of
/// an entity the adapter was not made for fails, whoever asks.
#[tokio::test]
async fn a_misconfiguration_is_reported_before_nobody_is_refused() {
    let a = adapter(
        Arc::new(Fake::allowing()),
        Options {
            entities: Some(vec!["app.Robot".into()]),
            ..Default::default()
        },
    );
    let mut q = query(vec![item(Action::read(), "app.Cell", id(CELL, 1))]);
    q.frame.actor = None;
    assert!(a.check(&q).await.is_err());
}

/// payday's TestReadableAsksOneMoreThanItsBoundAndReturnsWhatCame,
/// TestReadableLeavesOutWhatNamesNoRow and
/// TestReadableListsOnlyTheSpellingCheckAsks: a lookup read to one more than
/// the bound and answered as read; what names no row of the entity -- not an
/// identifier, another entity's, another spelling, none, twice -- left out.
#[tokio::test]
async fn readable_lists_what_check_asks_to_one_more_than_its_bound() {
    let ids: Vec<Id> = (1..=4).map(|n| id(ROBOT, n)).collect();
    let mut f = Fake::allowing();
    f.ids = ids.iter().map(text).collect();
    let a = adapter(Arc::new(f), Options::default());
    let listing = |most| Listing {
        frame: frame(),
        method: "/app.RobotService/List".into(),
        by: "/app.RobotService/List".into(),
        entity: "app.Robot".into(),
        kind: "robot".into(),
        domain: ROBOT,
        most,
    };
    assert_eq!(
        a.readable(&listing(2)).await.unwrap(),
        Readable::Ids(ids[..3].to_vec())
    );
    assert_eq!(
        a.readable(&listing(10)).await.unwrap(),
        Readable::Ids(ids.clone())
    );

    let mut f = Fake::allowing();
    f.ids = vec![
        "not-an-id".into(),
        text(&id(CELL, 1)),
        text(&ids[0]).to_uppercase(),
        hex::encode(ids[0]),
        text(&none(ROBOT)),
        text(&ids[1]),
        text(&ids[1]),
    ];
    let f = Arc::new(f);
    let a = adapter(f.clone(), Options::default());
    assert_eq!(
        a.readable(&listing(10)).await.unwrap(),
        Readable::Ids(vec![ids[1]])
    );
    let l = &f.lookups.lock().unwrap()[0];
    assert_eq!(
        (l.resource_object_type.as_str(), l.permission.as_str()),
        ("robot", "read")
    );
}

/// payday's TestNewRefusesNamesTheEngineCannotTake and
/// TestNewRefusesTwoEntitiesOfOneType: a type, a permission, an
/// `add_<type>` SpiceDB would refuse, and two entities told as one type, are
/// refused when the adapter is made.
#[test]
fn new_refuses_names_the_engine_cannot_take() {
    let made = |o: Options| {
        Adapter::new(
            Arc::new(Fake::allowing()),
            Options {
                names: names(),
                ..o
            },
        )
    };
    // A two-letter table name is no type SpiceDB takes.
    assert!(made(Options::default()).is_err(), "app.Ab's type");
    let robots = || Some(vec!["app.Robot".to_string()]);
    assert!(
        made(Options {
            entities: robots(),
            ..Default::default()
        })
        .is_ok()
    );
    for (what, o) in [
        (
            "a type",
            Options {
                entities: robots(),
                types: [("app.Robot".to_string(), "Robot".to_string())].into(),
                ..Default::default()
            },
        ),
        (
            "a permission",
            Options {
                entities: robots(),
                permissions: [("read".to_string(), "Read".to_string())].into(),
                ..Default::default()
            },
        ),
        (
            "an add",
            Options {
                entities: robots(),
                permissions: [("add".to_string(), "a".repeat(60))].into(),
                ..Default::default()
            },
        ),
        (
            "one type for two",
            Options {
                entities: robots(),
                types: [("app.Robot".to_string(), "cell".to_string())].into(),
                ..Default::default()
            },
        ),
        (
            "a parent that is no edge",
            Options {
                entities: robots(),
                parents: [("app.Robot".to_string(), "owner".to_string())].into(),
                ..Default::default()
            },
        ),
        (
            "a pattern of nothing",
            Options {
                entities: Some(vec!["app.Nothing".into()]),
                ..Default::default()
            },
        ),
    ] {
        assert!(made(o).is_err(), "{what}");
    }
}

/// payday's TestASubjectOverrideIsHeldToTheRulesBeforeAnythingIsSent and
/// TestASubjectOverrideIsNeverTheWildcard.
#[tokio::test]
async fn a_subject_override_is_held_to_the_rules_before_anything_is_sent() {
    let q = query(vec![item(Action::read(), "app.Robot", id(ROBOT, 1))]);
    for (t, i) in [
        ("", "x"),
        ("User", "x"),
        ("user", ""),
        ("user", "a b"),
        ("user", "*"),
    ] {
        let f = Arc::new(Fake::allowing());
        let (t, i) = (t.to_string(), i.to_string());
        let a = adapter(
            f.clone(),
            Options {
                entities: Some(vec!["app.Robot".into()]),
                subject: Some(Arc::new(move |_| Some((t.clone(), i.clone())))),
                ..Default::default()
            },
        );
        assert!(a.check(&q).await.is_err());
        assert!(f.asked().is_empty());
    }
    let f = Arc::new(Fake::allowing());
    let a = adapter(
        f.clone(),
        Options {
            entities: Some(vec!["app.Robot".into()]),
            subject: Some(Arc::new(|_| Some(("user".into(), "ann".into())))),
            ..Default::default()
        },
    );
    a.check(&q).await.unwrap();
    assert!(f.asked()[0][0].ends_with("@user:ann"));
}

/// payday's TestEveryIdentifierIsAnObjectId: an identifier's text is an
/// object id SpiceDB takes.
#[test]
fn every_identifier_is_an_object_id() {
    for d in [1, 7, 255] {
        for _ in 0..64 {
            object_id(&text(&paydirt::mint(d))).unwrap();
        }
    }
}

/// payday's TestSetsAreTheEnginesLookupKeptForTheCall and
/// TestSetsAnswerAStatus: the sets of a caller are the cells the engine says
/// it may read, asked for the actor alone, by the lookup a List makes and
/// with what names no cell left out; nobody is no set, asked nothing; an
/// engine that fails is Unavailable, more than the bound FailedPrecondition,
/// and an entity the adapter was not made for refused when it is made.
#[tokio::test]
async fn sets_are_the_engines_lookup_for_the_actor() {
    let cell = id(CELL, 1);
    let f = Arc::new(Fake {
        ids: vec![text(&cell), "not-an-id".into(), text(&id(ROBOT, 2))],
        ..Fake::allowing()
    });
    let a = Arc::new(adapter(f.clone(), Options::default()));
    let of = a.sets("app.Cell", SetsOptions::default()).unwrap();
    let mut represented = frame();
    represented.caller = Some(id(2, 9).to_vec());
    assert_eq!(of(&represented).await.unwrap(), Some(vec![cell]));
    {
        let ls = f.lookups.lock().unwrap();
        assert_eq!(ls.len(), 1, "the actor alone");
        assert_eq!(ls[0].resource_object_type, "cell");
        assert_eq!(ls[0].permission, "read");
        let s = ls[0]
            .subject
            .as_option()
            .unwrap()
            .object
            .as_option()
            .unwrap();
        assert_eq!(format!("{}:{}", s.object_type, s.object_id), holder());
        assert!(matches!(
            ls[0].consistency.as_option().unwrap().requirement,
            Some(oneof::consistency::Requirement::FullyConsistent(true))
        ));
    }

    let nobody: Frame = serde_json::from_value(
        serde_json::json!({"tenant": [1], "action": "/app.RobotService/Get"}),
    )
    .unwrap();
    assert_eq!(
        of(&nobody).await.unwrap(),
        Some(Vec::new()),
        "nobody is no set"
    );
    assert_eq!(f.lookups.lock().unwrap().len(), 1, "and asked nothing");

    let down = Arc::new(Fake {
        fail: Some("down".into()),
        ..Fake::allowing()
    });
    let of = Arc::new(adapter(down, Options::default()))
        .sets("app.Cell", SetsOptions::default())
        .unwrap();
    assert_eq!(
        of(&frame()).await.unwrap_err().code,
        connectrpc::ErrorCode::Unavailable
    );

    let many = Arc::new(Fake {
        ids: (0..=crate::relation::DEFAULT_MOST)
            .map(|_| text(&paydirt::mint(CELL)))
            .collect(),
        ..Fake::allowing()
    });
    let of = Arc::new(adapter(many, Options::default()))
        .sets("app.Cell", SetsOptions::default())
        .unwrap();
    assert_eq!(
        of(&frame()).await.unwrap_err().code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    let a = Arc::new(adapter(Arc::new(Fake::allowing()), Options::default()));
    assert!(a.sets("app.Holder", SetsOptions::default()).is_err());
    assert!(
        a.sets(
            "app.Cell",
            SetsOptions {
                reads: Consistency::AtLeastAsFresh,
                token: None
            }
        )
        .is_err()
    );
}
