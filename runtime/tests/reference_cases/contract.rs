//! The generated contract as payday's apptest holds it (`internal/apptest/cmd`):
//! what a select answers and how deep it goes, a verb that is there when it is
//! asked for, the alias a document writes, an edge to the entity's own kind,
//! an overlay's page, a label key and a secret behind an edge.
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;

/// A document of one assignment, to `field` (`within.id` for an edge's key).
fn assign(kind: &str, field: &str, value: Value) -> Value {
    let (path, target) = match field.split_once('.') {
        Some((edge, key)) => (json!([{"field":{"name":edge}}]), key),
        None => (json!([]), field),
    };
    json!({"messageType":format!("app.{kind}"),"delta":{"entries":[{
        "path":{"segments":path},
        "targets":{"selectors":[{"key":{"field":{"name":target}}}]},
        "assign":{"value":value},
    }]}})
}

/// The rows of the trail about `id` that `action` wrote.
fn trailed(db: &mut Store, id: &Value, action: &str) -> usize {
    table_rows(db, "app.Audit")
        .into_iter()
        .filter(|r| r["objectId"] == *id && r["action"] == action)
        .count()
}

/// A select of a cell and the cells it is within, `n` levels deep.
fn cells_within(n: usize) -> Value {
    let mut v = json!({"alias":true});
    for _ in 1..n {
        v = json!({"alias":true,"within":v});
    }
    v
}

// payday's list_select_test.go: a List's select means what a Get's does, for
// each row.
#[test]
fn a_list_takes_a_select() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let run = |db: &mut Store, kind: &str, method: &str, q: Value| {
            invoke(db, &who, call(kind, method, q))
        };
        run(
            &mut db,
            "Robot",
            "Add",
            json!({"tenant":owner(t),"alias":"arm-00","secret":STANDARD.encode("hunter2")}),
        )
        .unwrap();
        for i in 1..5 {
            run(
                &mut db,
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":format!("arm-{i:02}")}),
            )
            .unwrap();
        }
        db.operator(call(
            "Robot",
            "Add",
            json!({"tenant":owner(other),"alias":"theirs"}),
        ))
        .unwrap();
        let with_tenant = json!({"alias":true,"tenant":{"alias":true}});

        // Each row is what a Get of it with the select answers.
        let page = run(&mut db, "Robot", "List", json!({"select":with_tenant})).unwrap();
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), 5);
        for v in items {
            assert_eq!(v["tenant"]["alias"], "owner", "the edge is filled");
            assert!(v.get("dateUpdated").is_none() && v["tenant"].get("dateUpdated").is_none());
            let one = run(
                &mut db,
                "Robot",
                "Get",
                json!({"ref":key(v),"select":with_tenant}),
            )
            .unwrap();
            assert_eq!(&one, v);
        }

        // And no field it did not select; the cursor is made of the alias the
        // select left out, and walks every row once.
        let mut seen = std::collections::BTreeSet::new();
        let mut after = String::new();
        for _ in 0..10 {
            let page = run(
                &mut db,
                "Robot",
                "List",
                json!({"size":2,"after":after,"order":"ROBOT_LIST_ORDER_ALIAS","select":{"dateCreated":true}}),
            )
            .unwrap();
            for v in page["items"].as_array().unwrap() {
                assert!(v.get("dateCreated").is_some());
                for absent in ["dateUpdated", "dateErased", "alias"] {
                    assert!(v.get(absent).is_none(), "{absent} was not selected: {v}");
                }
                assert!(seen.insert(v["id"].to_string()));
            }
            after = page["next"].as_str().unwrap_or_default().to_owned();
            if after.is_empty() {
                break;
            }
        }
        assert_eq!(seen.len(), 5, "every row once");

        // None is today's answer.
        for v in run(&mut db, "Robot", "List", json!({})).unwrap()["items"]
            .as_array()
            .unwrap()
        {
            assert!(v["alias"].as_str().is_some_and(|a| !a.is_empty()));
            assert!(v.get("dateCreated").is_some());
        }

        // A secret is not answered with however it is asked for.
        for v in run(
            &mut db,
            "Robot",
            "List",
            json!({"select":{"all":true,"secret":true}}),
        )
        .unwrap()["items"]
            .as_array()
            .unwrap()
        {
            assert!(v.get("secret").is_none(), "{v}");
        }

        // The wall is the wall, with a select as without.
        let theirs = run(
            &mut db,
            "Robot",
            "List",
            json!({"select":with_tenant,"filters":[{"tenant":{"alias":"another"}}]}),
        )
        .unwrap();
        assert_eq!(theirs["items"], json!([]));

        // A select of a field the entity does not have is a request that does
        // not read.
        let err = run(&mut db, "Robot", "List", json!({"select":{"nope":true}})).unwrap_err();
        assert_eq!(err.code, "invalid_argument");
        assert!(err.message.contains("nope"), "{}", err.message);
    });
}

// payday's unselected_test.go: a field a select did not ask for is not in the
// answer, a stamp as much as any other.
#[test]
fn what_a_read_did_not_select_is_absent() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        db.operator(call(
            "Robot",
            "Add",
            json!({"tenant":owner(t),"alias":"arm-01"}),
        ))
        .unwrap();
        let reference = json!({"slug":{"alias":"arm-01","tenant":{"alias":"owner"}}});
        let get = |db: &mut Store, select: Value| {
            let mut q = json!({"ref":reference});
            if !select.is_null() {
                q["select"] = select;
            }
            invoke(db, &who, call("Robot", "Get", q)).unwrap()
        };

        let v = get(&mut db, json!({"alias":true}));
        assert_eq!(v["alias"], "arm-01");
        assert!(v["id"].as_str().is_some_and(|id| !id.is_empty()));
        for absent in ["dateUpdated", "dateCreated", "dateErased"] {
            assert!(v.get(absent).is_none(), "{absent}: {v}");
        }

        let v = get(&mut db, json!({"dateUpdated":true,"tenant":{"alias":true}}));
        assert!(v.get("dateUpdated").is_some(), "what was selected is there");
        assert!(v.get("alias").is_none(), "and what was not is not");
        assert_eq!(v["tenant"]["alias"], "owner");
        assert!(
            v["tenant"].get("dateUpdated").is_none() && v["tenant"].get("dateCreated").is_none()
        );

        for v in [get(&mut db, Value::Null), get(&mut db, json!({"all":true}))] {
            assert!(v.get("dateUpdated").is_some() && v.get("dateCreated").is_some());
            assert_eq!(v["alias"], "arm-01");
        }
    });
}

// payday's select_depth_test.go: a select is held to eight levels -- the
// entity's own fields and seven edges below them -- on a Get and a List, and a
// deeper one is refused before anything is read.
#[test]
fn a_select_goes_eight_levels_deep_at_most() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let hall = db
            .operator(call(
                "Cell",
                "Add",
                json!({"tenant":owner(t),"alias":"hall"}),
            ))
            .unwrap();
        let bay = db
            .operator(call(
                "Cell",
                "Add",
                json!({"tenant":owner(t),"alias":"bay","within":key(&hall)}),
            ))
            .unwrap();
        db.operator(call(
            "Robot",
            "Add",
            json!({"tenant":owner(t),"alias":"arm-01","cell":key(&bay)}),
        ))
        .unwrap();
        let refused = |r: paydirt_store::Result<Value>| {
            let err = r.unwrap_err();
            assert_eq!(err.code, "invalid_argument", "{}", err.message);
            for says in ["select", "8 at most", "9 levels deep"] {
                assert!(err.message.contains(says), "{}", err.message);
            }
        };
        let cell = |db: &mut Store, n| {
            invoke(
                db,
                &who,
                call(
                    "Cell",
                    "Get",
                    json!({"ref":key(&bay),"select":cells_within(n)}),
                ),
            )
        };
        let robot = |n: usize| json!({"alias":true,"cell":cells_within(n - 1)});
        let arm = json!({"slug":{"alias":"arm-01","tenant":{"alias":"owner"}}});

        cell(&mut db, 8).unwrap();
        refused(cell(&mut db, 9));
        let v = cell(&mut db, 2).unwrap();
        assert_eq!(v["alias"], "bay");
        assert_eq!(
            v["within"]["alias"], "hall",
            "the edge to its own kind is filled"
        );

        invoke(
            &mut db,
            &who,
            call("Robot", "Get", json!({"ref":arm,"select":robot(8)})),
        )
        .unwrap();
        refused(invoke(
            &mut db,
            &who,
            call("Robot", "Get", json!({"ref":arm,"select":robot(9)})),
        ));
        invoke(
            &mut db,
            &who,
            call("Robot", "List", json!({"select":robot(8)})),
        )
        .unwrap();
        refused(invoke(
            &mut db,
            &who,
            call("Robot", "List", json!({"select":robot(9)})),
        ));

        // One a thousand deep is counted no further than one past the bound.
        refused(cell(&mut db, 1000));
    });
}

// payday's within_test.go: `Cell.within` is many-to-one -- many cells within
// one, each within one at most -- and pointing a cell elsewhere writes nothing
// of another cell.
#[test]
fn many_cells_are_within_one_cell() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let add = |db: &mut Store, alias: &str, within: Option<&Value>| {
            let mut q = json!({"tenant":owner(t),"alias":alias});
            if let Some(w) = within {
                q["within"] = key(w);
            }
            invoke(db, &who, call("Cell", "Add", q)).unwrap()
        };
        let hall = add(&mut db, "hall", None);
        let yard = add(&mut db, "yard", None);
        let bay = add(&mut db, "bay", Some(&hall));
        let dock = add(&mut db, "dock", Some(&hall));
        let within = |db: &mut Store, v: &Value| {
            invoke(
                db,
                &who,
                call(
                    "Cell",
                    "Get",
                    json!({"ref":key(v),"select":{"alias":true,"within":{"alias":true}}}),
                ),
            )
            .unwrap()["within"]["alias"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        };
        assert_eq!(within(&mut db, &bay), "hall");
        assert_eq!(
            within(&mut db, &dock),
            "hall",
            "a second cell within the hall"
        );

        let others = [&hall, &yard, &bay];
        let lines = |db: &mut Store| {
            table_rows(db, "app.Audit")
                .into_iter()
                .filter(|r| others.iter().any(|o| r["objectId"] == o["id"]))
                .count()
        };
        let before = lines(&mut db);
        assert!(before > 0, "the trail is the wrong place to look");

        invoke(
            &mut db,
            &who,
            call(
                "Cell",
                "Apply",
                json!({"ref":key(&dock),"patch":assign("Cell","within.id",json!({"x":yard["id"]}))}),
            ),
        )
        .unwrap();
        assert_eq!(within(&mut db, &dock), "yard");
        assert_eq!(
            within(&mut db, &bay),
            "hall",
            "pointing the dock elsewhere moved the bay"
        );
        assert_eq!(within(&mut db, &hall), "");
        assert_eq!(within(&mut db, &yard), "");
        assert_eq!(lines(&mut db), before, "a row of another cell was written");
    });
}

// payday's verbs_test.go: a verb is there when it is asked for -- Cell's
// Apply with no Patch, Joint's Patch with no Apply -- and goes through the
// wall and the trail as any other; an overlay switches Tenant's Erase off and
// Holder's Apply on.
#[test]
fn a_verb_is_there_when_it_is_asked_for() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let cell = |db: &mut Store, tenant: [u8; 16], alias: &str| {
            db.operator(call(
                "Cell",
                "Add",
                json!({"tenant":owner(tenant),"alias":alias}),
            ))
            .unwrap()
        };
        let joint = |db: &mut Store, tenant: [u8; 16], alias: &str| {
            let r = db
                .operator(call(
                    "Robot",
                    "Add",
                    json!({"tenant":owner(tenant),"alias":alias}),
                ))
                .unwrap();
            db.operator(call("Joint", "Add", json!({"robot":key(&r),"alias":alias})))
                .unwrap()
        };

        let mine = cell(&mut db, t, "near");
        let v = invoke(
            &mut db,
            &who,
            call(
                "Cell",
                "Apply",
                json!({"ref":key(&mine),"patch":assign("Cell","alias",json!({"s":"nearer"}))}),
            ),
        )
        .unwrap();
        assert_eq!(v["alias"], "nearer");
        assert_eq!(trailed(&mut db, &mine["id"], "/app.CellService/Apply"), 1);
        let far = cell(&mut db, other, "far");
        let err = invoke(
            &mut db,
            &who,
            call(
                "Cell",
                "Apply",
                json!({"ref":key(&far),"patch":assign("Cell","alias",json!({"s":"mine-now"}))}),
            ),
        )
        .unwrap_err();
        assert_eq!(err.code, "not_found", "{}", err.message);

        let ours = joint(&mut db, t, "elbow");
        let w = invoke(
            &mut db,
            &who,
            call("Joint", "Patch", json!({"ref":key(&ours),"alias":"knee"})),
        )
        .unwrap();
        assert_eq!(w["alias"], "knee");
        assert_eq!(trailed(&mut db, &ours["id"], "/app.JointService/Patch"), 1);
        let wrist = joint(&mut db, other, "wrist");
        let err = invoke(
            &mut db,
            &who,
            call(
                "Joint",
                "Patch",
                json!({"ref":key(&wrist),"alias":"mine-now"}),
            ),
        )
        .unwrap_err();
        assert_eq!(err.code, "not_found", "{}", err.message);

        // What the overlay switched: no Erase of a tenant, and an Apply of a
        // holder, on the trail by its method.
        let err = invoke(&mut db, &who, call("Tenant", "Erase", owner(t))).unwrap_err();
        assert_eq!(err.code, "unimplemented", "{}", err.message);
        let holder = db
            .operator(call(
                "Holder",
                "Add",
                json!({"tenant":owner(t),"alias":"ada"}),
            ))
            .unwrap();
        let v = invoke(
            &mut db,
            &who,
            call(
                "Holder",
                "Apply",
                json!({"ref":key(&holder),"patch":assign("Holder","name",json!({"s":"Ada"}))}),
            ),
        )
        .unwrap();
        assert_eq!(v["name"], "Ada");
        assert_eq!(
            trailed(&mut db, &holder["id"], "/app.HolderService/Apply"),
            1
        );
    });
}

// payday's verbs_test.go: the alias a Patch is given is folded -- "  Floor-9 "
// is kept as "floor-9" -- and a document that writes an alias not already
// folded, or not an alias at all, is refused naming the field and the form it
// must have; one written as it is kept goes through. Of Cell, which has an
// Apply and no Patch, and of Robot, which has both.
#[test]
fn an_alias_a_document_writes_is_kept_as_a_patch_keeps_it() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        for (n, kind) in [(1, "Cell"), (2, "Robot")] {
            let row = db
                .operator(call(
                    kind,
                    "Add",
                    json!({"tenant":owner(t),"alias":format!("before-{n}")}),
                ))
                .unwrap();
            let mut send = |alias: String| {
                invoke(
                    &mut db,
                    &who,
                    call(
                        kind,
                        "Apply",
                        json!({"ref":key(&row),"patch":assign(kind,"alias",json!({"s":alias}))}),
                    ),
                )
            };
            for v in [
                format!("  Floor-{n} "),
                format!("FLOOR-{n}"),
                String::new(),
                "no spaces inside".into(),
            ] {
                let err = send(v.clone()).unwrap_err();
                assert_eq!(err.code, "invalid_argument", "{v:?} was let through");
                assert_eq!(err.field.as_deref(), Some("alias"), "{v:?}");
            }
            let err = send(format!("Floor-{n}")).unwrap_err();
            assert!(
                err.message.contains(&format!("\"floor-{n}\"")),
                "the form it must have: {}",
                err.message
            );
            assert_eq!(
                send(format!("floor-{n}")).unwrap()["alias"],
                format!("floor-{n}")
            );
        }
        let robot = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":"patched"}),
            ))
            .unwrap();
        let v = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Patch",
                json!({"ref":key(&robot),"alias":"  Floor-9 ","dateUpdatedForce":true}),
            ),
        )
        .unwrap();
        assert_eq!(v["alias"], "floor-9");
    });
}

// payday's holderpage_test.go: the app's overlay of payday's Holder says a
// page of forty and a cap of a hundred and twenty; Tenant's, which the overlay
// does not say, is payday's.
#[test]
fn a_holder_page_is_what_the_overlay_says() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let sow = |db: &mut Store, from: usize, to: usize| {
            for i in from..to {
                db.operator(call(
                    "Holder",
                    "Add",
                    json!({"tenant":owner(t),"alias":format!("op-{i:03}")}),
                ))
                .unwrap();
            }
        };
        let list = |db: &mut Store, q: Value| {
            let v = invoke(db, &who, call("Holder", "List", q)).unwrap();
            (
                v["items"].as_array().unwrap().len(),
                v["next"].as_str().unwrap_or_default().to_owned(),
            )
        };
        sow(&mut db, 0, 30);
        assert_eq!(list(&mut db, json!({})), (30, String::new()));
        sow(&mut db, 30, 130);
        let (n, next) = list(&mut db, json!({}));
        assert_eq!(n, 40, "the overlay's forty, unasked");
        assert!(!next.is_empty());
        let (n, next) = list(&mut db, json!({"size":1000}));
        assert_eq!(n, 120, "clamped to the overlay's cap, not refused");
        assert!(!next.is_empty());
        assert_eq!(list(&mut db, json!({"size":110})).0, 110);

        for i in 0..130 {
            db.operator(call("Tenant", "Add", json!({"alias":format!("t-{i:03}")})))
                .unwrap();
        }
        let tenants = db
            .operator(call("Tenant", "List", json!({"size":1000})))
            .unwrap();
        assert_eq!(
            tenants["items"].as_array().unwrap().len(),
            100,
            "payday's hundred"
        );
        let tenants = db.operator(call("Tenant", "List", json!({}))).unwrap();
        assert_eq!(
            tenants["items"].as_array().unwrap().len(),
            20,
            "payday's twenty"
        );
    });
}

// payday's labels_test.go: a label key is the caller's string, whatever it
// holds; a key read wrongly would answer with the decoy beside it.
#[test]
fn list_by_labels_key_is_the_callers_string() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let keys = [
            ("quote", "a'b"),
            ("double-quote", "a\"b"),
            ("backslash", "a\\b"),
            ("trailing-backslash", "ab\\"),
            ("korean", "a팀b"),
            ("space", "a b"),
            ("decoy", "ab"),
        ];
        for (alias, k) in keys {
            db.operator(call(
                "Holder",
                "Add",
                json!({"tenant":owner(t),"alias":alias,"labels":{k:"v"}}),
            ))
            .unwrap();
        }
        for (alias, k) in keys {
            let got = invoke(
                &mut db,
                &who,
                call(
                    "Holder",
                    "List",
                    json!({"size":50,"filters":[{"labels":{k:"v"}}]}),
                ),
            )
            .unwrap();
            let aliases: Vec<_> = got["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["alias"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(aliases, vec![alias.to_owned()], "{k:?}");
        }
    });
}

// payday's secret_test.go: an edge is a row, answered in full where it was
// selected, so a Pairing's `lead` is a Robot; its secret is not answered
// with, though nothing of the pairing's is secret.
#[test]
fn a_secret_is_not_answered_with_through_an_edge() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let mut robots = vec![];
        for alias in ["arm-01", "arm-02"] {
            robots.push(
                invoke(
                    &mut db,
                    &who,
                    call(
                        "Robot",
                        "Add",
                        json!({"tenant":owner(t),"alias":alias,"secret":STANDARD.encode("hunter2")}),
                    ),
                )
                .unwrap(),
            );
        }
        let pairing = invoke(
            &mut db,
            &who,
            call(
                "Pairing",
                "Add",
                json!({"lead":key(&robots[0]),"follow":key(&robots[1])}),
            ),
        )
        .unwrap();
        let every = json!({"all":true,"secret":true});
        let got = invoke(
            &mut db,
            &who,
            call(
                "Pairing",
                "Get",
                json!({"ref":key(&pairing),"select":{"all":true,"lead":every,"follow":every}}),
            ),
        )
        .unwrap();
        assert_eq!(got["lead"]["alias"], "arm-01", "the edge was not read");
        assert!(got["lead"].get("secret").is_none(), "{got}");
        assert!(got["follow"].get("secret").is_none(), "{got}");
    });
}
