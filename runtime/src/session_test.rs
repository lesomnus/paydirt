use super::*;
use crate::{
    driver::{Bind, Query},
    value::encoded,
};
use serde_json::json;

fn exercise(url: &str) {
    let mut db = Store::open(
        url,
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let tenant = paydirt::mint(1);
    let actor = paydirt::mint(2);
    let t = encoded(&tenant);
    let call = |name: &str, method: &str, request| Call {
        entity: format!("app.{name}"),
        method: method.into(),
        request,
    };
    db.call(
        &Scope::Internal,
        call(
            "Tenant",
            "Add",
            json!({"id":t,"alias":format!("tenant-{}",hex::encode(tenant))}),
        ),
    )
    .unwrap();
    let frame = Frame {
        address: None,
        row: None,
        caller_row: None,
        counterpart: None,
        account: None,
        topics: Default::default(),
        tenant: tenant.to_vec(),
        actor: Some(actor.to_vec()),
        caller: None,
        sets: None,
        tenants: None,
        caller_tenant: None,
        presence: None,
        token_scope: String::new(),
        trace: vec![1; 16],
        action: "/app.RobotService/Move".into(),
        delegated: false,
        nobody: false,
        methods: None,
    };
    let begin = || Packet::Begin {
        id: "owner".into(),
        frame: frame.clone(),
    };
    let run = |call| Packet::Call {
        id: "owner".into(),
        call,
    };
    let finish = |commit| Packet::Finish {
        id: "owner".into(),
        commit,
    };
    let cell = paydirt::mint(10);
    let key = json!({"id":encoded(&cell)});
    let add = || {
        call(
            "Cell",
            "Add",
            json!({"tenant":{"id":t},"id":key["id"],"alias":"shared"}),
        )
    };
    let get = || call("Cell", "Get", json!({"ref":key}));
    fn trail(db: &mut Store, table: &str, id: &[u8]) -> Vec<String> {
        let driver = db.db.driver().unwrap();
        let mut q = Query::new("");
        let param = q.param(Bind::Bytes(id.to_vec()), driver.dialect());
        q.sql = format!("SELECT f10 AS value FROM \"pd_app__{table}\" WHERE f11={param}");
        driver.rows(q).unwrap()
    }
    let decided = |call, invalid| Packet::Decided {
        id: "owner".into(),
        call,
        reads: None,
        verdict: crate::relation::Verdict {
            invalid,
            ..Default::default()
        },
    };
    let alias = |db: &mut Store| db.call(&Scope::Internal, get()).map(|v| v["alias"].clone());

    // A call the store refuses is undone alone, and the request's
    // transaction goes on: the same Add again is AlreadyExists, a reference
    // that names nothing refused by validation is InvalidArgument, and the
    // transaction still reads, writes and commits what came before them.
    db.handle(begin()).unwrap();
    db.handle(run(add())).unwrap();
    assert_eq!(
        db.handle(Packet::Call {
            id: "other".into(),
            call: get()
        })
        .unwrap_err()
        .code,
        "permission_denied"
    );
    assert_eq!(db.handle(run(add())).unwrap_err().code, "already_exists");
    let nothing = call(
        "Cell",
        "Get",
        json!({"ref":{"slug":{"tenant":{},"alias":"shared"}}}),
    );
    assert_eq!(
        db.handle(decided(nothing, true)).unwrap_err().code,
        "invalid_argument"
    );
    assert_eq!(db.handle(run(get())).unwrap()["alias"], "shared");
    db.handle(finish(true)).unwrap();
    assert_eq!(alias(&mut db).unwrap(), "shared");
    assert_eq!(trail(&mut db, "Audit", &cell), [frame.action.clone()]);
    assert_eq!(trail(&mut db, "Outbox", &cell), ["/app.CellService/Add"]);

    // A failure ends it: a call the relations sent to be refused by
    // validation that reached a row fails, every call after it is answered
    // that failure, and nothing of the transaction is kept.
    let other = paydirt::mint(10);
    let second = json!({"id":encoded(&other)});
    let add_second = || {
        call(
            "Cell",
            "Add",
            json!({"tenant":{"id":t},"id":second["id"],"alias":"second"}),
        )
    };
    db.handle(begin()).unwrap();
    db.handle(run(add_second())).unwrap();
    let ended = db.handle(decided(get(), true)).unwrap_err();
    assert_eq!(ended.code, "internal");
    assert_eq!(db.handle(run(get())).unwrap_err().code, "internal");
    assert_eq!(db.handle(finish(true)).unwrap_err().code, "internal");
    let read_second = call("Cell", "Get", json!({"ref":second}));
    assert_eq!(
        db.call(&Scope::Internal, read_second.clone())
            .unwrap_err()
            .code,
        "not_found"
    );
    for table in ["Audit", "Outbox"] {
        assert!(trail(&mut db, table, &other).is_empty());
    }

    // Rolled back, nothing of it is kept either.
    db.handle(begin()).unwrap();
    db.handle(run(add_second())).unwrap();
    db.handle(finish(false)).unwrap();
    assert_eq!(
        db.call(&Scope::Internal, read_second).unwrap_err().code,
        "not_found"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn atomic_sqlite() {
    exercise(":memory:")
}
#[cfg(feature = "postgres")]
#[test]
fn atomic_postgres() {
    if let Ok(url) = std::env::var("DATABASE_URL") {
        exercise(&url)
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn nobody_is_said_not_read_off_the_frame() {
    let mut db = Store::open(
        ":memory:",
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let nobody = Frame::nobody("/app.CellService/Get".into(), None);
    let mut begin = |id: &str, frame: &Frame| {
        db.handle(Packet::Begin {
            id: id.into(),
            frame: frame.clone(),
        })
        .map(|_| ())
        .map_err(|e| e.code)
    };
    // In nobody's shape but not said to be nobody's: refused, not served.
    let shaped = Frame {
        nobody: false,
        methods: None,
        ..nobody.clone()
    };
    assert_eq!(begin("shaped", &shaped).unwrap_err(), "unauthenticated");
    // Said to be nobody's but naming a tenant: refused as well.
    let named = Frame {
        tenant: paydirt::mint(1).to_vec(),
        ..nobody.clone()
    };
    assert_eq!(begin("named", &named).unwrap_err(), "unauthenticated");
    begin("nobody", &nobody).unwrap();
}

fn exercise_label_filters(url: &str) {
    let mut db = Store::open(
        url,
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let mut call = |scope: &Scope, entity: &str, method: &str, request: serde_json::Value| {
        db.call(
            scope,
            Call {
                entity: format!("app.{entity}"),
                method: method.into(),
                request,
            },
        )
    };
    let tenant = paydirt::mint(1);
    let scope = Scope::Tenant(tenant.to_vec());
    let tenant_ref = json!({"id":encoded(&tenant)});
    call(
        &Scope::Internal,
        "Tenant",
        "Add",
        json!({"id":encoded(&tenant),"alias":format!("org-{}",hex::encode(tenant))}),
    )
    .unwrap();
    for (alias, labels) in [
        ("one", json!({"team":"core", "tier":"gold"})),
        ("two", json!({"team":"core"})),
        ("other", json!({"team":"edge","tier":"gold"})),
        ("blank", json!({"team":""})),
        ("bare", json!({})),
    ] {
        call(
            &scope,
            "Holder",
            "Add",
            json!({"tenant":tenant_ref,"alias":alias,"labels":labels}),
        )
        .unwrap();
    }
    let mut list = |filter, after: &str, size| {
        call(
            &scope,
            "Holder",
            "List",
            json!({"filters":[filter],"size":size,"after":after}),
        )
    };
    let one = list(json!({"labels":{"team":"core"}}), "", 1).unwrap();
    let two = list(
        json!({"labels":{"team":"core"}}),
        one["next"].as_str().filter(|s| !s.is_empty()).unwrap(),
        1,
    )
    .unwrap();
    let mut names = [
        one["items"][0]["alias"].clone(),
        two["items"][0]["alias"].clone(),
    ];
    names.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(names, [json!("one"), json!("two")]);
    for (labels, expected) in [
        (json!({"team":"core","tier":"gold"}), "one"),
        (json!({"team":""}), "blank"),
    ] {
        let rows = list(json!({"labels":labels}), "", 50).unwrap();
        assert_eq!(rows["items"].as_array().unwrap().len(), 1);
        assert_eq!(rows["items"][0]["alias"], expected);
    }
    assert_eq!(
        list(json!({"labels":{}}), "", 50).unwrap_err().code,
        "invalid_argument"
    );
    assert_eq!(
        list(json!({"tenant":tenant_ref,"labels":{}}), "", 50).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_label_filters() {
    exercise_label_filters(":memory:")
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_label_filters() {
    if let Ok(url) = std::env::var("DATABASE_URL") {
        exercise_label_filters(&url);
    }
}

/// What a panic leaves of a transaction the store opened itself is thrown
/// away, whether diesel counts it or not, and the connection takes the next.
fn exercise_discard(url: &str) {
    let mut db = Store::open(
        url,
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let id = paydirt::mint(1);
    let alias = format!("discard-{}", hex::encode(id));
    let row = json!({"id":encoded(&id),"alias":alias});
    let add = || Call {
        entity: "app.Tenant".into(),
        method: "Add".into(),
        request: row.clone(),
    };
    let panicked = std::panic::AssertUnwindSafe(|| {
        db.transaction(&Scope::Internal, |tx| -> Result<()> {
            tx.call(add()).unwrap();
            panic!("inside a transaction")
        })
    });
    assert!(std::panic::catch_unwind(panicked).is_err());
    db.discard();
    assert!(
        !db.lost,
        "the connection is kept: a store in memory is its rows"
    );
    // Not there, and not in the way of the same one again.
    db.call(&Scope::Internal, add()).unwrap();

    db.db.driver().unwrap().batch("BEGIN").unwrap();
    db.discard();
    let get = Call {
        method: "Get".into(),
        request: json!({"ref":{"id":encoded(&id)}}),
        ..add()
    };
    assert_eq!(db.call(&Scope::Internal, get).unwrap()["alias"], alias);
    assert!(!db.lost);
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_discard() {
    exercise_discard(":memory:")
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_discard() {
    if let Ok(url) = std::env::var("DATABASE_URL") {
        exercise_discard(&url);
    }
}
