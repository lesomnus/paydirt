//! What a sweep, a recorder and a pass leave on the trail, and the list of
//! tables a purge goes by (payday's digest_test.go:640, layers_test.go:877,
//! tables_test.go and trail/owed_test.go).
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;
use paydirt_store::paydirt_model::{Model, Of};

fn lines(db: &mut Store, object: [u8; 16]) -> Vec<Value> {
    table_rows(db, "app.Audit")
        .into_iter()
        .filter(|r| r["objectId"] == STANDARD.encode(object))
        .collect()
}

/// TestARowASweepRemovedIsFiledUnderItsOwnTenant: a sweep has no frame and hands
/// over the rows of two tenants at once, and each line is where its row was. A
/// row of a global kind is no tenant's, whoever wrote it last, and one the trail
/// has nothing of is filed under none.
#[test]
fn a_row_a_sweep_removed_is_filed_under_its_own_tenant() {
    backends(|fixture, url, raw| {
        let mut db = fixture.open(url, &fixture.policies, true);
        let (mine, other) = world(&mut db);
        // By somebody of the first tenant, so that who wrote the last line and
        // whose the row was are not one answer.
        let actor = paydirt::mint(2);
        let by = frame(mine, actor, &[mine, other], "");
        let mut add = |kind: &str, request: Value| {
            id(&invoke(&mut db, &by, call(kind, "Add", request)).unwrap()["id"])
        };
        let here = add("Robot", json!({"tenant":owner(mine),"alias":"arm-09"}));
        let there = add("Robot", json!({"tenant":owner(other),"alias":"arm-09"}));
        let fleet = add("Fleet", json!({"alias":"east"}));
        let unsaid = paydirt::mint(7);
        // A line of a global row filed under whoever wrote it, as payday files one.
        let writer = if url.starts_with("postgres") {
            format!("decode('{}','hex')", hex::encode(mine))
        } else {
            format!("X'{}'", hex::encode(mine))
        };
        let model = Model::parse(fixture.model.as_bytes()).unwrap();
        let audit = model.entity("app.Audit").unwrap();
        let column = |name: &str| audit.field(name).unwrap().column();
        raw(&format!(
            r#"UPDATE "pd_app__Audit" SET {}={writer} WHERE {}='/app.FleetService/Add'"#,
            column("tenant_id"),
            column("action")
        ));
        assert_eq!(lines(&mut db, fleet)[0]["tenantId"], STANDARD.encode(mine));

        raw(r#"DELETE FROM "pd_app__Robot"; DELETE FROM "pd_app__Fleet""#);
        let n = db
            .transaction(&Scope::Internal, |tx| {
                Ok(
                    tx.record_objects("app.Robot", &[here, there, unsaid], "/test/Sweep", true)?
                        + tx.record_objects("app.Fleet", &[fleet], "/test/Sweep", true)?,
                )
            })
            .unwrap();
        assert_eq!(n, 4);
        for (object, tenant) in [
            (here, mine),
            (there, other),
            (fleet, [0; 16]),
            (unsaid, [0; 16]),
        ] {
            let swept: Vec<_> = lines(&mut db, object)
                .into_iter()
                .filter(|l| l["action"] == "/test/Sweep")
                .collect();
            assert_eq!(swept.len(), 1);
            assert_eq!(swept[0]["tenantId"], STANDARD.encode(tenant));
            // Nobody did it.
            assert_eq!(swept[0]["actorTenantId"], STANDARD.encode([0; 16]));
            assert_eq!(swept[0]["actorId"], STANDARD.encode([0; 16]));
        }
        for kind in ["app.Robot", "app.Fleet"] {
            let found = db.check_kind(kind, None).unwrap().findings;
            assert!(found.is_empty(), "{kind}: {found:?}");
        }
    })
}

/// TestACheckFindsWhatARecorderDropped: the write is made and not recorded, and a
/// check of the rows finds it as it finds one made past the servers. A row whose
/// Add was dropped is on no trail, and one whose Patch was is not what the trail
/// says.
#[test]
fn a_check_finds_what_a_recorder_dropped() {
    backends(|fixture, url, _| {
        let keyed = || fixture.open(url, &fixture.policies, true);
        let without = |method: &'static str| {
            keyed()
                .with_audit_filter(move |kind, m| !(kind == "app.Robot" && m == method))
                .unwrap()
        };
        let t = provision(&mut keyed());
        let who = frame(t, paydirt::mint(2), &[t], "");
        let add = |db: &mut Store, alias: &str| {
            invoke(
                db,
                &who,
                call("Robot", "Add", json!({"tenant":owner(t),"alias":alias})),
            )
            .unwrap()
        };
        add(&mut keyed(), "arm-said");
        let findings = || keyed().check_kind("app.Robot", None).unwrap().findings;
        assert!(findings().is_empty());

        let quiet = add(&mut without("Add"), "arm-quiet");
        assert!(lines(&mut keyed(), id(&quiet["id"])).is_empty());
        let mut db = without("Patch");
        let loud = add(&mut db, "arm-loud");
        invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Patch",
                json!({"ref":key(&loud),"alias":"arm-louder","dateUpdated":loud["dateUpdated"]}),
            ),
        )
        .unwrap();
        assert_eq!(lines(&mut db, id(&loud["id"])).len(), 1);

        let found: Vec<_> = findings().into_iter().map(|(k, f)| (k, f.digest)).collect();
        let name = |row: &Value| paydirt::format_id(&id(&row["id"])).unwrap();
        let mut want = vec![
            (name(&quiet), Verdict::NotOnTrail),
            (name(&loud), Verdict::Differs),
        ];
        want.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(found, want);
    })
}

/// TestEveryTableIsListedOnce: the list is the tables a migration makes, each
/// once, payday's among them, and in an order their rows can be deleted in, asked
/// of the keys the database has.
#[test]
fn every_table_is_listed_once() {
    backends(|fixture, url, _| {
        drop(fixture.open(url, &fixture.policies, false));
        let model = Model::parse(fixture.model.as_bytes()).unwrap();
        let tables = model
            .tables(|name| Some(&fixture.policies[name]["entity"]))
            .unwrap();
        let listed: Vec<_> = tables
            .iter()
            .enumerate()
            .map(|(i, t)| format!("('{}',{i})", t.name))
            .collect();
        let with = format!("WITH t(name,i) AS (VALUES {})", listed.join(","));
        let (made, keys) = if url.starts_with("postgres") {
            (
                "(SELECT tablename AS name FROM pg_tables WHERE schemaname=current_schema())",
                "(SELECT a.relname AS child, b.relname AS parent FROM pg_constraint k
                  JOIN pg_class a ON a.oid=k.conrelid JOIN pg_class b ON b.oid=k.confrelid
                  WHERE k.contype='f' AND a.relnamespace=current_schema()::regnamespace)",
            )
        } else {
            (
                "(SELECT name FROM sqlite_master WHERE type='table')",
                r#"(SELECT m.name AS child, k."table" AS parent FROM sqlite_master m, pragma_foreign_key_list(m.name) k WHERE m.type='table')"#,
            )
        };
        let count =
            |rest: String| count_sql(url, &format!("{with} SELECT COUNT(*) AS n FROM {rest}"));
        assert_eq!(
            count(format!("{made} m WHERE substr(m.name,1,3)='pd_'")),
            tables.len() as i64
        );
        assert_eq!(
            count(format!("{made} m JOIN t ON t.name=m.name")),
            tables.len() as i64
        );
        let between = format!("{keys} k JOIN t c ON c.name=k.child JOIN t p ON p.name=k.parent");
        assert!(count(between.clone()) > 0);
        assert_eq!(count(format!("{between} WHERE c.i>p.i")), 0);

        // A domain is one entity's.
        let kinds: std::collections::BTreeSet<_> =
            tables.iter().map(|t| (t.domain, &t.entity)).collect();
        let domains: std::collections::BTreeSet<_> = tables.iter().map(|t| t.domain).collect();
        assert_eq!(domains.len(), kinds.len());

        // Written out, so that a table that changes hands is somebody's decision.
        let whose = |of: Of| {
            let mut names: Vec<_> = tables
                .iter()
                .filter(|t| t.of == of)
                .map(|t| t.entity.as_str())
                .collect();
            names.sort();
            names
        };
        assert_eq!(
            whose(Of::Payday),
            [
                "app.Access",
                "app.Archived",
                "app.Audit",
                "app.Outbox",
                "app.Owed",
                "app.RowSeal",
                "app.SearchStale",
                "app.StoreMark"
            ]
        );
        for name in [
            "Tenant",
            "Holder",
            "Event",
            "Fact",
            "NotificationRecord",
            "NotificationReceiptRecord",
            "Entitlement",
            "Robot",
            "Reading",
        ] {
            assert!(
                whose(Of::Tenant).contains(&format!("app.{name}").as_str()),
                "{name}"
            );
        }
        assert!(whose(Of::Global).contains(&"app.Fleet"));
    })
}

/// TestAnErasureOwedIsPaidWithNoWindow: an archive or a digest key is enough for
/// a pass to run, and with no window it pays what is owed and moves nothing.
#[test]
fn an_erasure_owed_is_paid_with_no_window() {
    use paydirt_store::archive_files::Archive;
    backends(|fixture, url, _| {
        let mut db = fixture.open(url, &fixture.policies, true);
        let t = provision(&mut db);
        let tenant = paydirt::format_id(&t).unwrap();
        let add = |db: &mut Store, alias: &str| {
            id(&write(
                db,
                &t,
                "app.Robot",
                "Add",
                json!({"tenant":owner(t),"alias":alias,"keeper":"somebody@example.com"}),
            )["id"])
        };
        let forget = |db: &mut Store, robot: [u8; 16]| {
            db.transaction(&Scope::Internal, |tx| tx.forget_trail_in(t, &[robot]))
                .unwrap();
            assert_eq!(
                db.verify_object("app.Robot", robot).unwrap().seal,
                Some(Verdict::Matches),
                "the seal is owed, and was blanked in the transaction"
            );
        };
        let online = r#"SELECT COUNT(*) AS n FROM "pd_app__Audit""#;
        let owed = r#"SELECT COUNT(*) AS n FROM "pd_app__Owed""#;

        // A digest key alone.
        let (gone, kept) = (add(&mut db, "arm-01"), add(&mut db, "arm-02"));
        let rows = count_sql(url, online);
        forget(&mut db, gone);
        assert_eq!(count_sql(url, owed), 1);
        db.sweep_trail_without_archive(true).unwrap();
        assert_eq!(count_sql(url, owed), 1, "a preview paid it");
        db.sweep_trail_without_archive(false).unwrap();
        assert_eq!(count_sql(url, owed), 0, "no pass paid what was owed");
        assert_eq!(
            db.verify_object("app.Robot", gone).unwrap().seal,
            Some(Verdict::Forgotten)
        );
        assert_eq!(
            db.verify_object("app.Robot", kept).unwrap().seal,
            Some(Verdict::Matches)
        );
        assert_eq!(count_sql(url, online), rows);

        // A window that keeps an archive's half has nowhere to keep it, and
        // says so before a row goes; a held row on one that discards stays.
        let policy = |db: &mut Store, vault: &Archive, policy: Value| {
            let request = json!({"tenant":tenant,"action":"policy","policy":policy});
            db.manage_trail(vault, None, serde_json::from_value(request).unwrap())
                .unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let vault = Archive::open(dir.path().join("archive"), &[29; 32]).unwrap();
        for keep in [
            json!({"retain_ms":0}),
            json!({"retain_ms":0,"destroy_ms":0}),
        ] {
            policy(&mut db, &vault, json!({"default":keep}));
            for dry in [true, false] {
                let refused = db.sweep_trail_without_archive(dry).err().unwrap();
                assert_eq!(refused.code, "failed_precondition");
            }
        }
        policy(
            &mut db,
            &vault,
            json!({"default":{"retain_ms":0,"discard":true},"held":["*"]}),
        );
        assert_eq!(
            db.sweep_trail_without_archive(false).unwrap()[&tenant]
                .held
                .len() as i64,
            rows
        );
        assert_eq!(count_sql(url, online), rows);

        // An archive alone: what a window kept there before it was taken out.
        let mut db = fixture.open(url, &fixture.policies, false);
        policy(&mut db, &vault, json!({"default":{"retain_ms":0}}));
        db.sweep_trail(&vault, false).unwrap();
        policy(&mut db, &vault, json!({}));
        let archived = db.read_tenant_trail(&vault, t).unwrap();
        assert!(!archived.is_empty());
        let rows = count_sql(url, online);
        let mut db = fixture.open(url, &fixture.policies, true);
        db.transaction(&Scope::Internal, |tx| tx.forget_trail_in(t, &[kept]))
            .unwrap();
        // Without it the debt is not half paid.
        assert!(db.sweep_trail_without_archive(false).is_err());
        assert_eq!(count_sql(url, owed), 1);
        let paid = db.sweep_trail(&vault, false).unwrap();
        assert!(paid[&tenant].archived.is_empty() && paid[&tenant].removed.is_empty());
        assert_eq!(count_sql(url, owed), 0);
        assert_eq!(count_sql(url, online), rows);
        let after = db.read_tenant_trail(&vault, t).unwrap();
        assert_eq!(after.len(), archived.len());
        for (was, now) in archived.iter().zip(&after) {
            if now["objectId"] == STANDARD.encode(kept) {
                assert!(
                    ["patch", "value"]
                        .iter()
                        .all(|k| now[k] == "" || now[k].is_null())
                );
            } else {
                assert_eq!(was, now, "a row about somebody else changed");
            }
        }
    })
}
