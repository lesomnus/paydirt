//! payday's apptest cases of a name and an edge across the wall
//! (`internal/apptest/cmd`): a name through a tenant the caller cannot see is
//! a name of no row, an edge a write sets is read through the wall whatever
//! entity holds it, and a key or a name that is taken is told taken.
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;

/// The whole answer of a call: its value, or its code, field and words.
fn whole(r: paydirt_store::Result<Value>) -> Value {
    match r {
        Ok(v) => json!({"ok":v}),
        Err(e) => json!({"code":e.code,"field":e.field,"message":e.message}),
    }
}

/// Every way of naming a row named `alias` through a tenant: through the
/// other tenant, by key and by alias, whether it has the name or not, through
/// a tenant there is none of, and the name nobody has in the caller's own.
fn names_through(t: [u8; 16], other: [u8; 16], alias: &str) -> Vec<(&'static str, Value)> {
    let slug = |tenant: Value, alias: &str| json!({"slug":{"tenant":tenant,"alias":alias}});
    vec![
        ("a name another tenant has", slug(owner(other), alias)),
        (
            "a name another tenant does not have",
            slug(owner(other), "nobody"),
        ),
        (
            "a name through a tenant there is none of",
            slug(owner(paydirt::mint(1)), alias),
        ),
        (
            "a name another tenant has, by its alias",
            slug(json!({"alias":"another"}), alias),
        ),
        (
            "a name through a tenant alias nobody has",
            slug(json!({"alias":"nowhere"}), alias),
        ),
        (
            "the caller's tenant by its alias",
            slug(json!({"alias":"owner"}), "nobody"),
        ),
        (NOBODY_HERE, slug(owner(t), "nobody")),
    ]
}
const NOBODY_HERE: &str = "a name nobody has in the caller's tenant";

/// A document of one assignment to `field`.
fn assign(kind: &str, field: &str, value: Value) -> Value {
    json!({"messageType":format!("app.{kind}"),"delta":{"entries":[{
        "targets":{"selectors":[{"key":{"field":{"name":field}}}]},
        "assign":{"value":value},
    }]}})
}

/// The stores a name through another tenant is tried on, each on `url`:
/// what each does about a write -- keep the trail, record the resource
/// stream, ask an admission policy -- comes after the row is found, and every
/// one answers alike. The admission policy counts what it is asked.
fn named_through_stores(
    f: &Fixture,
    url: &str,
    asked: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
) -> Vec<(&'static str, Store)> {
    let asked = asked.clone();
    vec![
        (
            "the walled store, keeping the trail",
            f.open(url, &f.policies, false),
        ),
        (
            "and recording the resource stream",
            f.open(url, &f.policies, false)
                .with_resources(
                    paydirt_store::resource::Options {
                        entities: ["app.Robot".into(), "app.Holder".into()].into(),
                        previous: true,
                    },
                    &f.descriptors,
                    &f.schema,
                )
                .unwrap(),
        ),
        (
            "with an admission policy",
            f.open(url, &f.policies, false)
                .with_admission(
                    &f.schema,
                    paydirt_store::admission::Options {
                        entities: vec!["app.Robot".into(), "app.Holder".into()],
                        ..Default::default()
                    },
                    move |_| {
                        asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    },
                )
                .unwrap(),
        ),
    ]
}

// payday's named_test.go:104: a name whose path goes through a tenant the
// caller cannot see names no row, and every verb that takes the reference
// answers it as a name nobody has in the caller's own tenant -- the same code,
// field and words, or the same Erase -- and the row behind the wall is not
// touched. A List's filter by `ref` takes the name as a Get does. The name is
// resolved in the call's own path, every row it goes through read with the
// wall, before the row is read: so on every store, whatever it does about a
// write, which comes after -- nothing is recorded, and no admission policy is
// asked. What a name nobody has is answered is `<E> not found`.
#[test]
fn a_name_through_a_row_the_caller_cannot_see_is_a_name_of_no_row() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    backends(|f, url, _| {
        let asked = Arc::new(AtomicUsize::new(0));
        let mut setup = f.open(url, &f.policies, false);
        let (t, other) = world(&mut setup);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let robot = setup
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(other),"alias":"x"}),
            ))
            .unwrap();
        let holder = setup
            .operator(call(
                "Holder",
                "Add",
                json!({"tenant":owner(other),"alias":"x"}),
            ))
            .unwrap();
        let trail = table_rows(&mut setup, "app.Audit").len();
        type Verb = (&'static str, &'static str, fn(Value) -> Value);
        let verbs: [Verb; 12] = [
            ("Robot", "Get", |r| json!({"ref":r})),
            (
                "Robot",
                "Patch",
                |r| json!({"ref":r,"dateUpdatedForce":true,"keeper":"k"}),
            ),
            ("Robot", "Patch", |r| json!({"ref":r,"keeper":"k"})),
            (
                "Robot",
                "Apply",
                |r| json!({"ref":r,"patch":assign("Robot","keeper",json!({"s":"k"}))}),
            ),
            ("Robot", "Apply", |r| {
                json!({"ref":r,"patch":{"messageType":"app.Robot","delta":{"entries":[{
                    "targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},
                    "test":{"value":{"s":"x"}},
                }]}}})
            }),
            ("Robot", "Erase", |r| r),
            ("Robot", "List", |r| json!({"filters":[{"ref":r}]})),
            ("Holder", "Get", |r| json!({"ref":r})),
            (
                "Holder",
                "Patch",
                |r| json!({"ref":r,"dateUpdatedForce":true,"name":"n"}),
            ),
            (
                "Holder",
                "Apply",
                |r| json!({"ref":r,"patch":assign("Holder","name",json!({"s":"n"}))}),
            ),
            ("Holder", "Erase", |r| r),
            ("Holder", "List", |r| json!({"filters":[{"ref":r}]})),
        ];
        let names = names_through(t, other, "x");
        let nobody = &names.iter().find(|(n, _)| *n == NOBODY_HERE).unwrap().1;
        for (stack, mut db) in named_through_stores(f, url, &asked) {
            for (kind, method, request) in verbs {
                let want = whole(invoke(
                    &mut db,
                    &who,
                    call(kind, method, request(nobody.clone())),
                ));
                for (name, r) in &names {
                    let got = whole(invoke(
                        &mut db,
                        &who,
                        call(kind, method, request(r.clone())),
                    ));
                    assert_eq!(
                        got, want,
                        "{stack}: {kind}.{method}: {name}, answered otherwise than {NOBODY_HERE}"
                    );
                }
            }
            let want = whole(invoke(
                &mut db,
                &who,
                call(
                    "Robot",
                    "Patch",
                    json!({"ref":nobody,"dateUpdatedForce":true,"keeper":"k"}),
                ),
            ));
            assert_eq!(
                want,
                json!({"code":"not_found","field":null,"message":"Robot not found"}),
                "{stack}"
            );
            let want = whole(invoke(
                &mut db,
                &who,
                call("Holder", "Get", json!({"ref":nobody})),
            ));
            assert_eq!(want["message"], "Holder not found", "{stack}");
            // A second fault, found before the row is looked for: answered for
            // it, whatever the name.
            let want = whole(invoke(
                &mut db,
                &who,
                call("Robot", "Patch", json!({"ref":nobody,"keeper":"k"})),
            ));
            assert_eq!(want["code"], "invalid_argument", "{stack}: {want}");
            let erased = invoke(&mut db, &who, call("Robot", "Erase", nobody.clone())).unwrap();
            assert_eq!(erased["erased"], false);
            let listed = invoke(
                &mut db,
                &who,
                call("Robot", "List", json!({"filters":[{"ref":nobody}]})),
            )
            .unwrap();
            assert_eq!(listed["items"], json!([]));
        }
        assert_eq!(
            asked.load(Ordering::SeqCst),
            0,
            "an admission policy was asked about a row that was not found"
        );
        assert_eq!(
            table_rows(&mut setup, "app.Audit").len(),
            trail,
            "a write of no row was recorded"
        );

        let got = setup
            .operator(call("Robot", "Get", json!({"ref":key(&robot)})))
            .unwrap();
        assert_eq!(got["keeper"], "", "the robot behind the wall was written");
        assert!(
            got.get("dateErased").is_none(),
            "the robot behind the wall was erased"
        );
        let got = setup
            .operator(call("Holder", "Get", json!({"ref":key(&holder)})))
            .unwrap();
        assert_eq!(got["name"], "", "the holder behind the wall was written");
        assert!(
            got.get("dateErased").is_none(),
            "the holder behind the wall was erased"
        );
    });
}

// payday's named_test.go:259: a name is resolved within the scope by the
// store, every row it goes through narrowed by the wall as the row is, so the
// walled store with nothing in front answers a write by a name through a
// tenant the caller cannot see as it answers one nobody has, whether the
// tenant is named by key or by its alias; and so it answers a write of that
// tenant's robot by key, which is not resolved but narrowed with the write.
// The row behind the wall is not touched.
#[test]
fn a_walled_store_answers_a_name_through_another_tenant_as_no_row() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let theirs = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(other),"alias":"x"}),
            ))
            .unwrap();
        let slug = |tenant: Value, alias: &str| json!({"slug":{"tenant":tenant,"alias":alias}});
        let nobody = slug(owner(t), "nobody");
        let refs = [
            ("through the tenant by key", slug(owner(other), "x")),
            (
                "through the tenant by alias",
                slug(json!({"alias":"another"}), "x"),
            ),
            ("its robot by key", key(&theirs)),
        ];
        type Write = fn(Value) -> (&'static str, Value);
        let writes: [Write; 2] = [
            |r| {
                (
                    "Patch",
                    json!({"ref":r,"dateUpdatedForce":true,"keeper":"k"}),
                )
            },
            |r| {
                (
                    "Apply",
                    json!({"ref":r,"patch":assign("Robot","keeper",json!({"s":"k"}))}),
                )
            },
        ];
        for write in writes {
            let (verb, q) = write(nobody.clone());
            let want = whole(invoke(&mut db, &who, call("Robot", verb, q)));
            assert_eq!(
                want,
                json!({"code":"not_found","field":null,"message":"Robot not found"}),
                "{verb}"
            );
            for (what, r) in &refs {
                let (_, q) = write(r.clone());
                assert_eq!(
                    whole(invoke(&mut db, &who, call("Robot", verb, q))),
                    want,
                    "{verb} {what}"
                );
            }
        }
        let got = db
            .operator(call("Robot", "Get", json!({"ref":key(&theirs)})))
            .unwrap();
        assert_eq!(got["keeper"], "", "the row behind the wall was written");
    });
}

// payday's named_test.go:315: a slug whose tenant names nothing -- no key at
// all, or a key that is no key -- is no name to read a row of: refused as a
// request that does not read, InvalidArgument at the field path of the value,
// before any scope is asked -- here a scope rule, which would refuse the call
// if it were -- and not answered as a row that is not there.
#[test]
fn a_step_that_names_nothing_is_refused_as_the_server_refuses_it() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    backends(|f, url, _| {
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        let rule: paydirt_store::ScopeRule = Arc::new(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Err(paydirt_store::Fault::denied("the scope was asked"))
        });
        let mut setup = f.open(url, &f.policies, false);
        let t = provision(&mut setup);
        let who = frame(t, paydirt::mint(2), &[t], "");
        setup
            .operator(call("Robot", "Add", json!({"tenant":owner(t),"alias":"x"})))
            .unwrap();
        let mut db = f
            .open(url, &f.policies, false)
            .with_scopes(vec![rule])
            .unwrap();
        type Verb = (&'static str, &'static str, fn(Value) -> Value);
        let verbs: [Verb; 4] = [
            ("ref.", "Get", |r| json!({"ref":r})),
            (
                "ref.",
                "Patch",
                |r| json!({"ref":r,"dateUpdatedForce":true,"keeper":"k"}),
            ),
            (
                "ref.",
                "Apply",
                |r| json!({"ref":r,"patch":assign("Robot","keeper",json!({"s":"k"}))}),
            ),
            ("", "Erase", |r| r),
        ];
        for tenant in [json!({}), json!({"id":STANDARD.encode("no key")})] {
            let named = json!({"slug":{"tenant":tenant,"alias":"x"}});
            for (at, method, request) in verbs {
                let err = invoke(&mut db, &who, call("Robot", method, request(named.clone())))
                    .unwrap_err();
                assert_eq!(
                    err.code, "invalid_argument",
                    "{method} {tenant}: {}",
                    err.message
                );
                let path = format!(
                    "{at}slug.tenant{}",
                    if tenant["id"].is_null() { "" } else { ".id" }
                );
                assert_eq!(
                    err.field.as_deref(),
                    Some(path.as_str()),
                    "{method} {tenant}"
                );
            }
        }
        assert_eq!(asked.load(Ordering::SeqCst), 0, "a scope was asked first");
        // And a reference that is well formed is asked of the scope.
        let err = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Get",
                json!({"ref":{"slug":{"tenant":owner(t),"alias":"x"}}}),
            ),
        )
        .unwrap_err();
        assert_eq!(err.code, "permission_denied", "{}", err.message);
        assert!(asked.load(Ordering::SeqCst) > 0);
    });
}

// payday's pallet_test.go: a pallet is in no tenant and may be put on a
// robot, which is in one. An Add and an AddMany item that put a pallet under
// another tenant's robot are answered what an Add of a reading onto that
// robot is answered, and no pallet is written; on the caller's own, it is.
#[test]
fn an_add_of_an_entity_in_no_tenant_sets_its_edge_only_inside_the_wall() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let theirs = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(other),"alias":"x"}),
            ))
            .unwrap();
        let mine = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":"arm"}),
            ))
            .unwrap();
        let pallets = |_: &mut Store| {
            count_sql(url, r#"SELECT count(*) AS n FROM "pd_app__Pallet""#) as usize
        };
        let on = |r: &Value| json!({"robot":key(r)});

        let want = whole(invoke(&mut db, &who, call("Reading", "Add", on(&theirs))));
        assert_eq!(want["code"], "not_found");
        let got = whole(invoke(&mut db, &who, call("Pallet", "Add", on(&theirs))));
        assert_eq!(got, want, "a pallet was put under another tenant's robot");
        assert_eq!(pallets(&mut db), 0, "a pallet was written all the same");
        let v = invoke(&mut db, &who, call("Pallet", "Add", on(&mine))).unwrap();
        assert_eq!(v["robot"]["id"], mine["id"]);

        let before = pallets(&mut db);
        let many = json!({"items":[on(&mine),on(&theirs)]});
        let want = whole(invoke(
            &mut db,
            &who,
            call("Reading", "AddMany", many.clone()),
        ));
        assert_eq!(want["code"], "not_found");
        let got = whole(invoke(&mut db, &who, call("Pallet", "AddMany", many)));
        assert_eq!(
            got, want,
            "an item put a pallet under another tenant's robot"
        );
        assert_eq!(
            pallets(&mut db),
            before,
            "a pallet was written all the same"
        );
        let res = invoke(
            &mut db,
            &who,
            call("Pallet", "AddMany", json!({"items":[on(&mine),on(&mine)]})),
        )
        .unwrap();
        assert_eq!(res["items"].as_array().unwrap().len(), 2);
        assert_eq!(pallets(&mut db), before + 2);
    });
}

// payday's plate_test.go: a plate has a Patch and an Apply and no Add. A
// Patch and an Apply that move its robot onto another tenant's robot are
// NotFound and the plate keeps the robot it had; onto the caller's own, it is
// moved. And a Patch or an Apply of a plate by a name through another tenant
// answers what a name nobody has answers, and touches nothing.
#[test]
fn a_write_of_an_entity_no_request_adds_moves_its_edge_only_inside_the_wall() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let theirs = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(other),"alias":"x"}),
            ))
            .unwrap();
        let mine = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":"arm"}),
            ))
            .unwrap();
        let plate = db
            .operator(call("Plate", "Add", json!({"tenant":owner(t),"alias":"p"})))
            .unwrap();
        let held = |db: &mut Store, p: &Value| {
            db.operator(call("Plate", "Get", json!({"ref":key(p)})))
                .unwrap()["robot"]["id"]
                .clone()
        };
        type Write = fn(Value, &Value) -> (&'static str, Value);
        let writes: [Write; 2] = [
            |r, robot| ("Patch", json!({"ref":r,"robot":key(robot)})),
            |r, robot| {
                let doc = json!({"messageType":"app.Plate","delta":{"entries":[{
                    "path":{"segments":[{"field":{"name":"robot"}}]},
                    "targets":{"selectors":[{"key":{"field":{"name":"id"}}}]},
                    "assign":{"value":{"x":robot["id"]}},
                }]}});
                ("Apply", json!({"ref":r,"patch":doc}))
            },
        ];
        for write in writes {
            let (verb, q) = write(key(&plate), &theirs);
            let err = invoke(&mut db, &who, call("Plate", verb, q)).unwrap_err();
            assert_eq!(err.code, "not_found", "{verb}: {}", err.message);
            assert_eq!(
                held(&mut db, &plate),
                Value::Null,
                "{verb}: moved all the same"
            );
            let (verb, q) = write(key(&plate), &mine);
            let v = invoke(&mut db, &who, call("Plate", verb, q)).unwrap();
            assert_eq!(v["robot"]["id"], mine["id"], "{verb}");
            assert_eq!(held(&mut db, &plate), mine["id"]);
            db.operator(call(
                "Plate",
                "Patch",
                json!({"ref":key(&plate),"robotNull":true}),
            ))
            .unwrap();
        }

        let behind = db
            .operator(call(
                "Plate",
                "Add",
                json!({"tenant":owner(other),"alias":"p"}),
            ))
            .unwrap();
        let names = names_through(t, other, "p");
        let nobody = names
            .iter()
            .find(|(n, _)| *n == NOBODY_HERE)
            .unwrap()
            .1
            .clone();
        for write in writes {
            let (verb, q) = write(nobody.clone(), &mine);
            let want = whole(invoke(&mut db, &who, call("Plate", verb, q)));
            assert_eq!(want["code"], "not_found");
            for (name, r) in &names {
                let (_, q) = write(r.clone(), &mine);
                assert_eq!(
                    whole(invoke(&mut db, &who, call("Plate", verb, q))),
                    want,
                    "{verb}: {name}"
                );
            }
        }
        assert_eq!(
            held(&mut db, &behind),
            Value::Null,
            "the plate behind the wall was written"
        );
    });
}

// payday's wall_taken_test.go: an Add that brings a key a row behind the wall
// holds is AlreadyExists, where a Get of it is NotFound; a key nobody holds is
// the caller's to choose, and sent again it is AlreadyExists; a name unique
// within its tenant is not in the way of another tenant. And inside one
// tenant, a name a narrower scope hides from the caller is still told taken.
#[test]
fn a_key_or_a_name_taken_is_told_taken() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let theirs = db
            .operator(call(
                "Robot",
                "Add",
                json!({"tenant":owner(other),"alias":"arm-01"}),
            ))
            .unwrap();
        let err = invoke(
            &mut db,
            &who,
            call("Robot", "Get", json!({"ref":key(&theirs)})),
        )
        .unwrap_err();
        assert_eq!(err.code, "not_found", "a Get of a key behind the wall");
        let add = |id: Option<&Value>, alias: &str| {
            let mut q = json!({"tenant":owner(t),"alias":alias});
            if let Some(id) = id {
                q["id"] = id.clone();
            }
            call("Robot", "Add", q)
        };
        let err = invoke(&mut db, &who, add(Some(&theirs["id"]), "arm-02")).unwrap_err();
        assert_eq!(
            err.code, "already_exists",
            "an Add with a key a row behind the wall holds"
        );
        let fresh = json!(STANDARD.encode(paydirt::mint(7)));
        let v = invoke(&mut db, &who, add(Some(&fresh), "arm-03")).unwrap();
        assert_eq!(v["id"], fresh, "a key of the caller's own choosing");
        let err = invoke(&mut db, &who, add(Some(&fresh), "arm-03")).unwrap_err();
        assert_eq!(err.code, "already_exists", "the same Add, arriving twice");
        invoke(&mut db, &who, add(None, "arm-01")).expect("a name another tenant holds");
        let got = db
            .operator(call("Robot", "Get", json!({"ref":key(&theirs)})))
            .unwrap();
        assert_eq!(got["alias"], "arm-01");
        assert_eq!(got["tenant"]["id"], STANDARD.encode(other));

        // A robot in a cell the caller's sets do not hold is hidden from it,
        // and its name is taken all the same.
        let cell = db
            .operator(call(
                "Cell",
                "Add",
                json!({"tenant":owner(t),"alias":"hidden"}),
            ))
            .unwrap();
        db.operator(call(
            "Robot",
            "Add",
            json!({"tenant":owner(t),"alias":"arm-kept","cell":key(&cell)}),
        ))
        .unwrap();
        let mut narrow = who.clone();
        narrow.sets = Some(vec![paydirt::mint(10).to_vec()]);
        let slug = json!({"slug":{"tenant":owner(t),"alias":"arm-kept"}});
        let err = invoke(&mut db, &narrow, call("Robot", "Get", json!({"ref":slug}))).unwrap_err();
        assert_eq!(
            err.code, "not_found",
            "a Get by the name of a row a scope hides"
        );
        let err = invoke(&mut db, &narrow, add(None, "arm-kept")).unwrap_err();
        assert_eq!(
            err.code, "already_exists",
            "an Add with that name, in its tenant"
        );
    });
}

// payday's admission_test.go: a write admission is not asked about is
// admitted without the policy, as one it let through is, and commits; one it
// is asked about and refuses is refused; and a transaction a refusal is in
// stays refused, whatever joins it after.
#[test]
fn a_call_admission_is_not_asked_about_is_admitted_as_one_let_through() {
    use std::sync::{Arc, Mutex};
    backends(|f, url, _| {
        let called = Arc::new(Mutex::new(0));
        let count = called.clone();
        let mut db = f
            .open(url, &f.policies, false)
            .with_admission(
                &f.schema,
                paydirt_store::admission::Options {
                    entities: vec!["app.Robot".into()],
                    ..Default::default()
                },
                move |_| {
                    *count.lock().unwrap() += 1;
                    Err(paydirt_store::Fault::denied("not this one"))
                },
            )
            .unwrap();
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let cells = |url: &str| count_sql(url, r#"SELECT count(*) AS n FROM "pd_app__Cell""#);

        invoke(
            &mut db,
            &who,
            call(
                "Cell",
                "Add",
                json!({"tenant":owner(t),"alias":"not-asked"}),
            ),
        )
        .expect("a write admission is not asked about");
        assert_eq!(*called.lock().unwrap(), 0);
        assert_eq!(cells(url), 1, "the write committed");

        let err = invoke(
            &mut db,
            &who,
            call("Robot", "Add", json!({"tenant":owner(t),"alias":"asked"})),
        )
        .unwrap_err();
        assert_eq!(err.code, "permission_denied", "{}", err.message);
        assert_eq!(*called.lock().unwrap(), 1);

        // One transaction: the refused write, then one admission lets through.
        let mut f2 = who.clone();
        f2.action = "/app.JobService/Complete".into();
        db.handle(Packet::Begin {
            id: "joined".into(),
            frame: f2,
        })
        .unwrap();
        let refused = db.handle(Packet::Call {
            id: "joined".into(),
            call: call("Robot", "Add", json!({"tenant":owner(t),"alias":"refused"})),
        });
        assert_eq!(refused.unwrap_err().code, "permission_denied");
        let _ = db.handle(Packet::Call {
            id: "joined".into(),
            call: call("Cell", "Add", json!({"tenant":owner(t),"alias":"joined"})),
        });
        let _ = db.handle(Packet::Finish {
            id: "joined".into(),
            commit: true,
        });
        assert_eq!(cells(url), 1, "a transaction already refused committed");
    });
}

/// payday's TestMint (`pdid/pdid_test.go`) and the cases of the app's own
/// minter: an Add that names no identifier is given one of its entity's
/// domain, one that names its own of the right kind keeps it, and any other is
/// refused before the store is written: of another kind, saying both, a
/// version 4, the one that names nobody, and the one that names no row, of
/// this entity or of another.
#[test]
fn an_add_keeps_an_identifier_of_its_kind_and_no_other() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let t = provision(&mut db);
        let add = |db: &mut Store, id: Option<&[u8]>, alias: &str| {
            let mut q = json!({"tenant":owner(t),"alias":alias});
            if let Some(id) = id {
                q["id"] = json!(STANDARD.encode(id));
            }
            db.call(&Scope::Internal, call("Robot", "Add", q))
        };
        let minted = add(&mut db, None, "minted").unwrap();
        let robot = id(&minted["id"])[9];
        assert!(paydirt::has_domain(&id(&minted["id"]), robot));
        let own = paydirt::mint(robot);
        let kept = add(&mut db, Some(&own), "kept").unwrap();
        assert_eq!(id(&kept["id"]), own);

        let none = |domain: u8| {
            let mut v = [0u8; 16];
            (v[6], v[8], v[9]) = (0x80, 0x80, domain);
            v
        };
        // Sixteen good bytes, whose tenth says nothing.
        let mut other = paydirt::mint(robot);
        other[6] = 0x40 | (other[6] & 0x0f);
        let before = table_rows(&mut db, "app.Robot").len();
        for (what, bad) in [
            ("a tenant's", paydirt::mint(1)),
            ("a version 4", other),
            ("nobody's", [0; 16]),
            ("no robot's", none(robot)),
            ("no tenant's", none(1)),
        ] {
            let e = add(&mut db, Some(&bad), "refused").unwrap_err();
            assert_eq!(e.code, "invalid_argument", "{what}: {e:?}");
            if what == "a tenant's" {
                let said = e.message.to_lowercase();
                assert!(said.contains("tenant") && said.contains("robot"), "{said}");
            }
        }
        assert_eq!(table_rows(&mut db, "app.Robot").len(), before);
        let mut nowhere = json!({"alias":"nowhere"});
        nowhere["id"] = json!(STANDARD.encode(none(1)));
        let e = db
            .call(&Scope::Internal, call("Tenant", "Add", nowhere))
            .unwrap_err();
        assert_eq!(e.code, "invalid_argument", "{e:?}");
    });
}
