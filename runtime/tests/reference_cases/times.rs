//! payday's apptest cases of the times a row holds (`internal/apptest/cmd`):
//! what a write answers is what a later read answers.
//!
//! How finely a time is kept is not a contract (payday's `written_test.go`
//! pins the microsecond; that half is not ported). What is, is that an answer
//! and the row agree, so a version taken from an Add is the one a Patch names.
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;
use paydirt_store::Inputs;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

/// A clock with nanoseconds in it, which is what a clock on Linux answers.
fn fine() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_795_771_800, 123_456_789).unwrap()
}

/// payday's written_test.go:62, its contract half: an Add answers the times
/// a Get answers -- the ones the store stamps and the one the caller handed in
/// -- and a Patch whose test is the Add's version holds.
#[test]
fn what_an_add_answers_is_what_a_get_answers() {
    backends(|f, url, _| {
        let mut db = f
            .open(url, &f.policies, false)
            .with_inputs(Inputs::new(fine, paydirt::mint));
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let added = invoke(
            &mut db,
            &who,
            call(
                "Machine",
                "Add",
                json!({"tenant":owner(t),"alias":"m-stamped","dateServiced":"2026-11-28T08:30:00.123456789Z"}),
            ),
        )
        .unwrap();
        let got = invoke(
            &mut db,
            &who,
            call("Machine", "Get", json!({"ref":key(&added)})),
        )
        .unwrap();
        for field in ["dateCreated", "dateUpdated", "dateServiced"] {
            assert!(added[field].is_string(), "{field} is not answered: {added}");
            assert_eq!(
                got[field], added[field],
                "an Add answered {field} otherwise than a Get"
            );
        }

        let patched = invoke(
            &mut db,
            &who,
            call(
                "Machine",
                "Patch",
                json!({"ref":key(&added),"dateUpdated":added["dateUpdated"],"model":"X-2"}),
            ),
        )
        .unwrap();
        assert_eq!(patched["model"], "X-2");
        let got = invoke(
            &mut db,
            &who,
            call("Machine", "Get", json!({"ref":key(&added)})),
        )
        .unwrap();
        assert_eq!(
            got["dateUpdated"], patched["dateUpdated"],
            "a Patch answered its version otherwise than a Get"
        );
    });
}

// payday's version_test.go: a row's version never goes back. A write stamps
// the later of its clock and one step past the version the row holds, decided
// under the write's lock. The step is payday's microsecond, the unit a search
// document carries a row's version in, though Paydirt keeps a time as text to
// the nanosecond on both engines: the microsecond after the one the version
// is in.

/// A clock that answers what `at` holds, in nanoseconds past `moment(0)`.
fn clocked(db: Store) -> (Store, Arc<AtomicI64>) {
    let at = Arc::new(AtomicI64::new(0));
    let read = at.clone();
    (
        db.with_inputs(Inputs::new(
            move || moment(0) + chrono::TimeDelta::nanoseconds(read.load(Ordering::SeqCst)),
            paydirt::mint,
        )),
        at,
    )
}
fn moment(seconds: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_795_771_800 + seconds, 0).unwrap()
}
fn version(v: &Value) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(v["dateUpdated"].as_str().unwrap())
        .unwrap()
        .to_utc()
}
/// A document whose first entry tests that the version is `v`, then assigns
/// `alias`, or only assigns it when `v` is null.
fn document(v: &Value, alias: &str) -> Value {
    let mut entries = vec![];
    if let Some(text) = v.as_str() {
        let t = chrono::DateTime::parse_from_rfc3339(text).unwrap();
        entries.push(json!({
            "targets":{"selectors":[{"key":{"field":{"name":"date_updated"}}}]},
            "test":{"value":{"m":{"fields":[
                {"key":{"name":"seconds"},"value":{"i64":t.timestamp().to_string()}},
                {"key":{"name":"nanos"},"value":{"i32":t.timestamp_subsec_nanos()}},
            ]}}},
        }));
    }
    entries.push(json!({
        "targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},
        "assign":{"value":{"s":alias}},
    }));
    json!({"messageType":"app.Robot","delta":{"entries":entries}})
}

/// payday's version_test.go:93 and :140, as the rule is now: a write from a
/// clock behind the row's version -- one that checks nothing of it, and one
/// that names it -- stamps one step past it, and the version the row held
/// before is refused afterwards.
#[test]
fn a_version_does_not_go_back_by_a_write_from_a_clock_behind() {
    backends(|f, url, _| {
        let (mut db, clock) = clocked(f.open(url, &f.policies, false));
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        type Write = fn(&Value, &Value) -> (&'static str, Value);
        let writes: [(&str, Write); 4] = [
            ("a Patch with dateUpdatedForce", |r, _| {
                (
                    "Patch",
                    json!({"ref":key(r),"dateUpdatedForce":true,"alias":"vb-forced"}),
                )
            }),
            ("an Apply that tests nothing", |r, _| {
                (
                    "Apply",
                    json!({"ref":key(r),"patch":document(&Value::Null, "vb-applied")}),
                )
            }),
            ("a Patch naming dateUpdated", |r, v| {
                (
                    "Patch",
                    json!({"ref":key(r),"dateUpdated":v,"alias":"vc-checked"}),
                )
            }),
            ("an Apply testing dateUpdated", |r, v| {
                (
                    "Apply",
                    json!({"ref":key(r),"patch":document(v, "vc-applied")}),
                )
            }),
        ];
        for (i, (name, write)) in writes.into_iter().enumerate() {
            clock.store(10_000_000_000, Ordering::SeqCst);
            let row = invoke(
                &mut db,
                &who,
                call(
                    "Robot",
                    "Add",
                    json!({"tenant":owner(t),"alias":format!("v-{i}")}),
                ),
            )
            .unwrap();
            let was = row["dateUpdated"].clone();
            clock.store(9_000_000_000, Ordering::SeqCst);
            let (method, request) = write(&row, &was);
            let got = invoke(&mut db, &who, call("Robot", method, request))
                .unwrap_or_else(|e| panic!("{name}: {}", e.message));
            assert_eq!(
                version(&got) - version(&row),
                chrono::TimeDelta::microseconds(1),
                "{name}: from a clock behind, the version is one step past the one it held"
            );
            let now = invoke(
                &mut db,
                &who,
                call("Robot", "Get", json!({"ref":key(&row)})),
            )
            .unwrap();
            assert_eq!(
                now["dateUpdated"], got["dateUpdated"],
                "{name}: answered as kept"
            );
            let stale = invoke(
                &mut db,
                &who,
                call(
                    "Robot",
                    "Patch",
                    json!({"ref":key(&row),"dateUpdated":was,"alias":format!("stale-{i}")}),
                ),
            )
            .unwrap_err();
            assert_eq!(
                stale.code, "failed_precondition",
                "{name}: the version before is refused"
            );
            invoke(
                &mut db,
                &who,
                call("Robot", "Patch", json!({"ref":key(&row),"dateUpdated":got["dateUpdated"],"alias":format!("fresh-{i}")})),
            )
            .unwrap_or_else(|e| panic!("{name}: the version it holds now is taken: {}", e.message));
        }
    });
}

/// payday's version_test.go:181, as the rule is now: writes in one tick of
/// the clock each stamp a later version, and a writer whose clock answers a
/// version the row held before does not stamp it again -- a reader still
/// holding it is refused.
#[test]
fn a_version_a_reader_holds_does_not_come_back() {
    backends(|f, url, _| {
        let (mut db, clock) = clocked(f.open(url, &f.policies, false));
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        clock.store(10_000_000_000, Ordering::SeqCst);
        let row = invoke(
            &mut db,
            &who,
            call("Robot", "Add", json!({"tenant":owner(t),"alias":"vd-read"})),
        )
        .unwrap();
        let read = row["dateUpdated"].clone();
        let patch = |db: &mut Store, v: &Value, alias: &str| {
            invoke(
                db,
                &who,
                call(
                    "Robot",
                    "Patch",
                    json!({"ref":key(&row),"dateUpdated":v,"alias":alias}),
                ),
            )
        };
        // Two writes in the tick the row was added in.
        let second = patch(&mut db, &read, "vd-second").unwrap();
        let third = patch(&mut db, &second["dateUpdated"], "vd-third").unwrap();
        assert!(version(&row) < version(&second) && version(&second) < version(&third));
        // A clock that answers the version a reader holds.
        clock.store(
            (version(&row) - moment(0)).num_nanoseconds().unwrap(),
            Ordering::SeqCst,
        );
        let fourth = patch(&mut db, &third["dateUpdated"], "vd-fourth").unwrap();
        assert!(version(&fourth) > version(&third));
        for held in [&read, &second["dateUpdated"], &third["dateUpdated"]] {
            let err = patch(&mut db, held, "vd-stale").unwrap_err();
            assert_eq!(
                err.code, "failed_precondition",
                "a version held before came back: {held}"
            );
        }
    });
}

/// payday's version_test.go, its race: two writers on PostgreSQL, the second
/// with its clock behind, its write waiting on the first's row lock. The
/// version it stamps is decided under that lock, after the first commits, so
/// it is past the first's.
#[test]
fn a_write_that_waits_on_another_stamps_past_it() {
    use std::{sync::mpsc, time::Duration};
    backends(|f, url, _| {
        if !url.starts_with("postgres") {
            return;
        }
        let (mut setup, clock) = clocked(f.open(url, &f.policies, false));
        let (t, _) = world(&mut setup);
        let who = frame(t, paydirt::mint(2), &[t], "");
        clock.store(10_000_000_000, Ordering::SeqCst);
        let row = invoke(
            &mut setup,
            &who,
            call("Robot", "Add", json!({"tenant":owner(t),"alias":"vr"})),
        )
        .unwrap();
        let at = |seconds: i64| {
            f.open(url, &f.policies, false)
                .with_inputs(Inputs::new(move || moment(seconds), paydirt::mint))
        };
        let (locked, acquired) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (done, finished) = mpsc::channel();
        // Both opened before the race: opening a store sets up its tables,
        // which would wait on the first writer for a reason of its own.
        let (mut a, mut b) = (at(20), at(5));
        let (who, row) = (&who, &row);
        std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                a.handle(Packet::Begin {
                    id: "first".into(),
                    frame: who.clone(),
                })
                .unwrap();
                let v = a
                    .handle(Packet::Call {
                        id: "first".into(),
                        call: call(
                            "Robot",
                            "Patch",
                            json!({"ref":key(row),"dateUpdatedForce":true,"alias":"vr-first"}),
                        ),
                    })
                    .unwrap();
                locked.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(20)).unwrap();
                a.handle(Packet::Finish {
                    id: "first".into(),
                    commit: true,
                })
                .unwrap();
                v
            });
            acquired.recv_timeout(Duration::from_secs(10)).unwrap();
            scope.spawn(move || {
                done.send(invoke(
                    &mut b,
                    who,
                    call(
                        "Robot",
                        "Patch",
                        json!({"ref":key(row),"dateUpdatedForce":true,"alias":"vr-second"}),
                    ),
                ))
                .unwrap();
            });
            std::thread::sleep(Duration::from_millis(500));
            assert!(
                finished.try_recv().is_err(),
                "the second write did not wait on the first's lock"
            );
            release.send(()).unwrap();
            let first = first.join().unwrap();
            let second = finished
                .recv_timeout(Duration::from_secs(20))
                .unwrap()
                .unwrap();
            assert_eq!(version(&first), moment(20));
            assert!(
                version(&second) > version(&first),
                "the version went back: {} after {}",
                second["dateUpdated"],
                first["dateUpdated"]
            );
            assert_eq!(second["alias"], "vr-second");
        });
    });
}

/// payday's version_test.go:93, its soft Erase, as the rule is now: an Erase
/// that keeps the row is a write of it. From a clock behind the row's version
/// it stamps one step past it, and the erased mark carries that same time.
#[test]
fn an_erase_that_keeps_the_row_stamps_a_version_past_the_one_it_held() {
    backends(|f, url, _| {
        let (mut db, clock) = clocked(f.open(url, &f.policies, false));
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        clock.store(10_000_000_000, Ordering::SeqCst);
        let row = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":"ve-erased"}),
            ),
        )
        .unwrap();
        clock.store(9_000_000_000, Ordering::SeqCst);
        let erased = invoke(&mut db, &who, call("Robot", "Erase", key(&row))).unwrap();
        assert_eq!(erased["erased"], true);
        let past = (version(&row) + chrono::TimeDelta::microseconds(1))
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let id = STANDARD.decode(row["id"].as_str().unwrap()).unwrap();
        let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
        let key = if url.starts_with("postgres") {
            format!("decode('{hex}','hex')")
        } else {
            format!("x'{hex}'")
        };
        assert_eq!(
            count_sql(
                url,
                &format!(
                    "SELECT COUNT(*) AS n FROM \"pd_app__Robot\" WHERE \"f1\"={key} AND \"f13\"='{past}' AND \"f14\"='{past}'"
                ),
            ),
            1,
            "the erased row holds one step past its version, as its version and as its erased mark"
        );
    });
}

/// payday's version_test.go:252: two transactions that each add a row of a
/// tenant and then write the tenant both commit. Each holds `FOR KEY SHARE` on
/// the tenant for its row's foreign key, which a write's `FOR NO KEY UPDATE`
/// does not wait for; read `FOR UPDATE`, each waited for the other. `name` is
/// written, since no foreign key can name it. PostgreSQL's: SQLite writes one
/// transaction at a time.
#[test]
fn two_transactions_adding_to_a_tenant_both_write_it() {
    use std::{sync::mpsc, time::Duration};
    backends(|f, url, _| {
        if !url.starts_with("postgres") {
            return;
        }
        // An entity that is watched ticks the one watch clock as it is written,
        // so the second Add would wait for the first transaction, and the two
        // would never hold the tenant at once.
        let mut unwatched = f.policies.clone();
        for p in unwatched.as_object_mut().unwrap().values_mut() {
            if let Some(entity) = p["entity"].as_object_mut() {
                entity.remove("watch");
            }
        }
        let mut setup = f.open(url, &unwatched, false);
        let (t, _) = world(&mut setup);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let (done, finished) = mpsc::channel();
        // Each is told by the other that its row was added. A side that fails
        // hangs up, and the other then fails too rather than wait.
        let (to_second, from_first) = mpsc::channel();
        let (to_first, from_second) = mpsc::channel();
        let sides = [
            ("first", to_second, from_second),
            ("second", to_first, from_first),
        ];
        for (alias, added, other) in sides {
            let mut db = f.open(url, &unwatched, false);
            let (who, done) = (who.clone(), done.clone());
            std::thread::spawn(move || {
                let mut run = || -> paydirt_store::Result<Value> {
                    let id = || alias.to_owned();
                    db.handle(Packet::Begin {
                        id: id(),
                        frame: who.clone(),
                    })?;
                    let add = json!({"tenant":owner(t),"alias":alias});
                    db.handle(Packet::Call {
                        id: id(),
                        call: call("Robot", "Add", add),
                    })?;
                    added.send(()).unwrap();
                    other.recv_timeout(Duration::from_secs(20)).unwrap();
                    let name = json!({"ref":owner(t),"dateUpdatedForce":true,"name":format!("named by {alias}")});
                    db.handle(Packet::Call {
                        id: id(),
                        call: call("Tenant", "Patch", name),
                    })?;
                    db.handle(Packet::Finish {
                        id: id(),
                        commit: true,
                    })
                };
                done.send(run()).unwrap();
            });
        }
        drop(done);
        for _ in 0..2 {
            finished
                .recv_timeout(Duration::from_secs(30))
                .expect("a transaction never ended")
                .unwrap();
        }
        let robots = invoke(&mut setup, &who, call("Robot", "List", json!({}))).unwrap();
        assert_eq!(robots["items"].as_array().unwrap().len(), 2);
    });
}
