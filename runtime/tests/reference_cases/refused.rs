//! A call the store refuses inside a request's transaction is undone alone,
//! and the transaction goes on (payday's relation_read_test.go:2329,
//! `TestAReferenceThatNamesNothingLeavesATransactionUsable`): each call of a
//! request runs under a savepoint of its own.
use super::walls::{frame, owner};
use super::*;

/// A store that keeps a write in every place one is kept: the trail with its
/// access records, the outbox, the watch clock and the resource stream, and
/// the search queue.
fn kept(f: &Fixture, url: &str) -> Store {
    access_store(f, url)
        .with_outbox(true)
        .with_resources(
            paydirt_store::resource::Options {
                entities: ["app.Robot".into()].into(),
                previous: false,
            },
            &f.descriptors,
            &f.schema,
        )
        .unwrap()
        .with_search(true)
        .unwrap()
}

/// How much of each kept place there is.
#[derive(Debug, PartialEq, Clone, Copy)]
struct Held {
    audit: i64,
    outbox: i64,
    access: i64,
    search: i64,
    clock: i64,
    watched: i64,
}
impl Held {
    fn of(url: &str) -> Self {
        let n = |sql: &str| count_sql(url, sql);
        Self {
            audit: n(r#"SELECT COUNT(*) AS n FROM "pd_app__Audit""#),
            outbox: n(r#"SELECT COUNT(*) AS n FROM "pd_app__Outbox""#),
            access: n(r#"SELECT COUNT(*) AS n FROM "pd_app__Access""#),
            search: n(r#"SELECT COUNT(*) AS n FROM "pd_app__SearchStale""#),
            clock: n("SELECT revision AS n FROM paydirt_watch_clock WHERE id=1"),
            watched: n("SELECT COUNT(*) AS n FROM paydirt_watch_state"),
        }
    }
    fn since(self, before: Self) -> Self {
        Self {
            audit: self.audit - before.audit,
            outbox: self.outbox - before.outbox,
            access: self.access - before.access,
            search: self.search - before.search,
            clock: self.clock - before.clock,
            watched: self.watched - before.watched,
        }
    }
}

#[test]
fn a_call_the_store_refuses_is_undone_alone_and_the_transaction_goes_on() {
    backends(|f, url, _| {
        let mut db = kept(f, url);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "/app.RobotService/Move");
        let begin = |db: &mut Store| {
            db.handle(Packet::Begin {
                id: "tx".into(),
                frame: who.clone(),
            })
            .unwrap();
        };
        let send = |db: &mut Store, kind: &str, method: &str, request: Value| {
            db.handle(Packet::Call {
                id: "tx".into(),
                call: super::walls::call(kind, method, request),
            })
        };
        let finish = |db: &mut Store| {
            db.handle(Packet::Finish {
                id: "tx".into(),
                commit: true,
            })
            .unwrap()
        };
        let named = |alias: &str| json!({"tenant":owner(t),"alias":alias});

        // The writes alone: a Holder, a Robot, and a Holder.
        let before = Held::of(url);
        begin(&mut db);
        send(&mut db, "Holder", "Add", named("h-alone")).unwrap();
        send(&mut db, "Robot", "Add", named("r-alone")).unwrap();
        send(&mut db, "Holder", "Add", named("h-alone-after")).unwrap();
        let alone = finish(&mut db);
        let wrote = Held::of(url).since(before);
        assert!(wrote.audit > 0 && wrote.access > 0 && wrote.search > 0 && wrote.clock > 0);

        // The same writes with refused calls among them: an AddMany whose
        // second item takes a key already taken, after its first was
        // written; the same of Holders; a write by a reference that names
        // nothing.
        let before = Held::of(url);
        begin(&mut db);
        let holder = send(&mut db, "Holder", "Add", named("h-kept")).unwrap();
        let robot = send(&mut db, "Robot", "Add", named("r-kept")).unwrap();
        let taken = |row: &Value, alias: &str| json!({"items":[named(&format!("{alias}-undone")),{"tenant":owner(t),"id":row["id"],"alias":alias}]});
        for (kind, row, alias) in [("Robot", &robot, "r-taken"), ("Holder", &holder, "h-taken")] {
            let refused = send(&mut db, kind, "AddMany", taken(row, alias)).unwrap_err();
            assert_eq!(refused.code, "already_exists", "{kind}: {refused:?}");
        }
        let refused = send(
            &mut db,
            "Robot",
            "Patch",
            json!({"ref":{"slug":{"tenant":{},"alias":"r-kept"}},"dateUpdatedForce":true}),
        )
        .unwrap_err();
        assert_eq!(refused.code, "invalid_argument", "{refused:?}");
        let after = send(&mut db, "Holder", "Add", named("h-kept-after")).unwrap();
        let receipt = finish(&mut db);

        // What was refused left nothing in any of them: the transaction holds
        // what the writes alone hold.
        assert_eq!(Held::of(url).since(before), wrote);
        // The access records name the rows kept, and as many as the writes
        // alone name.
        let kept = [&holder["id"], &robot["id"], &after["id"]];
        let named = receipt["writtenSubjects"].as_array().unwrap();
        assert!(
            named.iter().all(|v| kept.contains(&v)),
            "access records name only what was kept: {named:?}"
        );
        assert_eq!(
            named.len(),
            alone["writtenSubjects"].as_array().unwrap().len()
        );
        for part in ["changes", "searched"] {
            assert_eq!(
                receipt[part].as_array().map(Vec::len),
                alone[part].as_array().map(Vec::len),
                "{part}"
            );
        }
        for kind in ["app.Robot", "app.Holder"] {
            let aliases: Vec<_> = table_rows(&mut db, kind)
                .iter()
                .filter_map(|r| r["alias"].as_str().map(str::to_owned))
                .collect();
            assert!(
                aliases
                    .iter()
                    .all(|a| !a.contains("undone") && !a.contains("taken")),
                "{kind}: {aliases:?}"
            );
            assert!(
                aliases.iter().any(|a| a.ends_with("-kept")),
                "{kind}: {aliases:?}"
            );
        }
    });
}

/// A refusal is undone alone; a failure is not. A call the relations sent
/// to be refused by validation that reached a row fails, every call after it
/// is answered that failure, and nothing of the transaction is kept -- nor
/// is anything kept in any place a write is.
#[test]
fn a_failure_ends_the_transaction_it_was_met_in() {
    backends(|f, url, _| {
        let mut db = kept(f, url);
        let t = provision(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "/app.RobotService/Move");
        let before = Held::of(url);
        db.handle(Packet::Begin {
            id: "tx".into(),
            frame: who.clone(),
        })
        .unwrap();
        let robot = db
            .handle(Packet::Call {
                id: "tx".into(),
                call: super::walls::call(
                    "Robot",
                    "Add",
                    json!({"tenant":owner(t),"alias":"r-ended"}),
                ),
            })
            .unwrap();
        let failed = db
            .handle(Packet::Decided {
                id: "tx".into(),
                call: super::walls::call("Robot", "Get", json!({"ref":{"id":robot["id"]}})),
                reads: None,
                verdict: paydirt_store::relation::Verdict {
                    invalid: true,
                    ..Default::default()
                },
            })
            .unwrap_err();
        assert_eq!(failed.code, "internal");
        let after = db
            .handle(Packet::Call {
                id: "tx".into(),
                call: super::walls::call(
                    "Holder",
                    "Add",
                    json!({"tenant":owner(t),"alias":"h-ended"}),
                ),
            })
            .unwrap_err();
        assert_eq!(after.code, "internal");
        let finished = db
            .handle(Packet::Finish {
                id: "tx".into(),
                commit: true,
            })
            .unwrap_err();
        assert_eq!(finished.code, "internal");
        assert_eq!(
            Held::of(url).since(before),
            Held {
                audit: 0,
                outbox: 0,
                access: 0,
                search: 0,
                clock: 0,
                watched: 0
            }
        );
        assert!(
            !table_rows(&mut db, "app.Robot")
                .iter()
                .any(|r| r["alias"] == "r-ended")
        );
    });
}
