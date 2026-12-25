//! What the store's refusals say for a page: the reason, where one code is
//! several causes, and the path of the field from the root of the request.
#![cfg(feature = "sqlite")]
use base64::{Engine, engine::general_purpose::STANDARD};
use paydirt::refusal::{ErrorCode, Reason, reason_of, violations};
use paydirt_store::{Call, Fault, Scope, Store};
use serde_json::{Value, json};

fn op(entity: &str, method: &str, request: Value) -> Call {
    Call {
        entity: format!("app.{entity}"),
        method: method.into(),
        request,
    }
}

/// A store with one tenant, and a robot in it.
fn store() -> (tempfile::TempDir, Store, [u8; 16], Value) {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Store::open(
        dir.path().join("app.sqlite").to_str().unwrap(),
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let tenant = paydirt::mint(1);
    let id = json!({"id":STANDARD.encode(tenant)});
    let add = json!({"id":id["id"],"alias":"acme"});
    db.call(&Scope::Internal, op("Tenant", "Add", add)).unwrap();
    let add = json!({"tenant":id,"alias":"arm-01"});
    let robot = db.call(&Scope::Internal, op("Robot", "Add", add)).unwrap();
    (dir, db, tenant, robot)
}

/// What `fault` says once it was carried between a sandbox's two workers.
fn told(fault: Fault) -> (ErrorCode, Option<Reason>, Vec<String>) {
    let carried: Fault = serde_json::from_value(serde_json::to_value(&fault).unwrap()).unwrap();
    assert_eq!(carried, fault);
    let err = carried.into_connect();
    let fields = violations(&err).into_iter().map(|(f, _)| f).collect();
    (err.code, reason_of(&err), fields)
}

// payday's stale_test.go: a version that moved, and a row another names, are
// one code and two things to do.
#[test]
fn a_moved_version_and_a_row_in_use_are_told_apart() {
    let (_dir, mut db, tenant, robot) = store();
    let this = Scope::Tenant(tenant.to_vec());
    let key = json!({"id":robot["id"]});
    let stale = json!({"ref":key,"dateUpdated":"2020-01-01T00:00:00Z","alias":"arm-02"});
    let moved = db.call(&this, op("Robot", "Patch", stale)).unwrap_err();
    let of = |r| (ErrorCode::FailedPrecondition, Some(r), Vec::new());
    assert_eq!(told(moved), of(Reason::PatchTestFailed));

    let named = json!({"id":STANDARD.encode(tenant)});
    let used = db
        .call(&Scope::Internal, op("Tenant", "Erase", named))
        .unwrap_err();
    assert_eq!(told(used), of(Reason::RowInUse));
    // Refused means refused.
    let got = db.call(&this, op("Robot", "Get", json!({"ref":key})));
    assert_eq!(got.unwrap()["alias"], "arm-01");
}

// payday's filter_refused_test.go, of what this store reads: the field a List
// or a Watch is refused at, and nothing else.
#[test]
fn a_request_is_refused_at_its_field() {
    let (_dir, mut db, tenant, robot) = store();
    let this = Scope::Tenant(tenant.to_vec());
    let short = STANDARD.encode([1, 2, 3]);
    let fine = json!({"tenant":{"id":STANDARD.encode(tenant)}});
    let slug = json!({"slug":{"tenant":{"id":short},"alias":"arm-01"}});
    let bad = json!({"tenant":{"id":short},"alias":"arm-02"});
    let cell = json!({"ref":{"id":robot["id"]},"dateUpdatedForce":true,"cell":{"id":short}});
    let many = vec![fine.clone(); paydirt_store::MOST_FILTERS + 1];
    for (method, request, at) in [
        ("List", json!({"after":"not one"}), "after"),
        ("List", json!({"order":99}), "order"),
        ("List", json!({"filters":many}), "filters"),
        ("List", json!({"filters":[fine,{}]}), "filters[1]"),
        (
            "List",
            json!({"filters":[fine,{"tenant":{"id":short}}]}),
            "filters[1].tenant.id",
        ),
        ("$watch_start", json!({"filters":[]}), "filters"),
        ("$watch_start", json!({"filters":[fine]}), "filters[0]"),
        (
            "$watch_start",
            json!({"filters":[{"ref":{"id":short}}]}),
            "filters[0].ref",
        ),
        ("Get", json!({"ref":slug}), "ref.slug.tenant.id"),
        ("Add", bad.clone(), "tenant.id"),
        ("Patch", cell, "cell.id"),
        (
            "AddMany",
            json!({"items":[{"tenant":fine["tenant"],"alias":"arm-03"},bad]}),
            "items[1].tenant.id",
        ),
    ] {
        let err = db.call(&this, op("Robot", method, request)).unwrap_err();
        assert_eq!(
            told(err.clone()),
            (ErrorCode::InvalidArgument, None, vec![at.to_owned()]),
            "{method}: {err:?}"
        );
    }
}
