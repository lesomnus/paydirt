//! payday#429: a write that says why keeps it on every line of the trail it
//! writes (`reason_test.go`), where the store is told it: the call's
//! transaction (`Packet::Because`, which the gate sends with what the caller
//! said and a layer sends over it) and a host's own (`Transaction::because`).
use super::*;
use paydirt_store::archive_files::Archive;

/// One request's transaction, as the generated audit layer opens it, with what
/// `said` tells it in between, as a layer does before it writes.
fn request(
    db: &mut Store,
    tenant: &[u8; 16],
    action: &str,
    said: &[Option<&str>],
    calls: &[(&str, &str, Value)],
) -> paydirt_store::Result<Vec<Value>> {
    let frame: Frame =
        serde_json::from_value(json!({"actor":paydirt::mint(2),"tenant":tenant,"action":action}))
            .unwrap();
    db.handle(Packet::Begin {
        id: "reason".into(),
        frame,
    })?;
    let result: paydirt_store::Result<Vec<Value>> = (|| {
        for v in said {
            db.handle(Packet::Because {
                id: "reason".into(),
                reason: v.map(Into::into),
            })?;
        }
        calls
            .iter()
            .map(|(kind, method, request)| {
                db.handle(Packet::Call {
                    id: "reason".into(),
                    call: Call {
                        entity: (*kind).into(),
                        method: (*method).into(),
                        request: request.clone(),
                    },
                })
            })
            .collect()
    })();
    db.handle(Packet::Finish {
        id: "reason".into(),
        commit: result.is_ok(),
    })?;
    result
}
/// The reasons of the lines about `object`, as the database holds them: `None`
/// for a line whose column is NULL, told from one that says an empty string.
fn reasons(url: &str, object: &[u8; 16], action: &str) -> Vec<Option<String>> {
    use diesel::{Connection, QueryableByName, RunQueryDsl};
    #[derive(QueryableByName)]
    struct Line {
        #[diesel(sql_type=diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        reason: Option<String>,
    }
    let object = hex::encode(object);
    #[cfg(feature = "postgres")]
    if url.starts_with("postgres") {
        let sql = format!(
            r#"SELECT f26 AS reason FROM "pd_app__Audit" WHERE f11=decode('{object}','hex') AND f10='{action}' ORDER BY f15"#
        );
        return diesel::sql_query(sql)
            .load::<Line>(&mut diesel::PgConnection::establish(url).unwrap())
            .unwrap()
            .into_iter()
            .map(|l| l.reason)
            .collect();
    }
    let sql = format!(
        r#"SELECT f26 AS reason FROM "pd_app__Audit" WHERE f11=X'{object}' AND f10='{action}' ORDER BY f15"#
    );
    diesel::sql_query(sql)
        .load::<Line>(&mut diesel::SqliteConnection::establish(url).unwrap())
        .unwrap()
        .into_iter()
        .map(|l| l.reason)
        .collect()
}
fn said(v: &str) -> Vec<Option<String>> {
    vec![Some(v.into())]
}

/// TestAWriteThatSaysWhyKeepsItOnTheTrail and TestBothOfTheRecordersPathsSayWhy,
/// as the store is told it: every line a request's transaction writes says
/// what it was told, an Erase's included, several writes of one transaction
/// alike; a request told nothing leaves the column NULL; what cannot be kept
/// is refused before a line is written; one at the limit is kept whole.
#[test]
fn every_line_a_request_writes_says_why() {
    backends(|fixture, url, _| {
        let mut db = fixture.open(url, &fixture.policies, false);
        let tenant = provision(&mut db);
        let tref = json!({"id":STANDARD.encode(tenant)});
        let add = |db: &mut Store, said: &[Option<&str>], alias: &str| {
            request(
                db,
                &tenant,
                "/app.RobotService/Add",
                said,
                &[("app.Robot", "Add", json!({"tenant":tref,"alias":alias}))],
            )
            .map(|mut v| id(&v.remove(0)["id"]))
        };
        let robot = add(&mut db, &[], "arm-01").unwrap();
        assert_eq!(reasons(url, &robot, "/app.RobotService/Add"), [None]);

        let patch = "/app.RobotService/Patch";
        request(
            &mut db,
            &tenant,
            patch,
            &[Some("10월 정기 점검에서 바뀐 이름")],
            &[(
                "app.Robot",
                "Patch",
                json!({"ref":{"id":STANDARD.encode(robot)},"alias":"arm-02","dateUpdatedForce":true}),
            )],
        )
        .unwrap();
        assert_eq!(
            reasons(url, &robot, patch),
            said("10월 정기 점검에서 바뀐 이름")
        );

        let other = add(&mut db, &[], "arm-03").unwrap();
        request(
            &mut db,
            &tenant,
            "/app.RobotService/Erase",
            &[Some("decommissioned after the flood")],
            &[("app.Robot", "Erase", json!({"id":STANDARD.encode(other)}))],
        )
        .unwrap();
        assert_eq!(
            reasons(url, &other, "/app.RobotService/Erase"),
            said("decommissioned after the flood")
        );

        // Several writes of one request: an AddMany, and three writes a layer
        // makes in the one transaction, each line saying it.
        let items = ["arm-11", "arm-12", "arm-13"].map(|a| json!({"tenant":tref,"alias":a}));
        let many = request(
            &mut db,
            &tenant,
            "/app.RobotService/AddMany",
            &[Some("the second line's arms")],
            &[("app.Robot", "AddMany", json!({ "items": items }))],
        )
        .unwrap();
        let items = many[0]["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        for item in items {
            assert_eq!(
                reasons(url, &id(&item["id"]), "/app.RobotService/AddMany"),
                said("the second line's arms")
            );
        }
        let rows = request(
            &mut db,
            &tenant,
            "/app.RobotService/Journal",
            &[Some("the sensor was recalibrated")],
            &["arm-21", "arm-22", "arm-23"]
                .map(|a| ("app.Robot", "Add", json!({"tenant":tref,"alias":a}))),
        )
        .unwrap();
        for row in &rows {
            assert_eq!(
                reasons(url, &id(&row["id"]), "/app.RobotService/Journal"),
                said("the sensor was recalibrated")
            );
        }

        // Refused whole when it cannot be kept: no row and no line.
        let lines = || count_sql(url, r#"SELECT count(*) AS n FROM "pd_app__Audit""#);
        let before = lines();
        let long = "가".repeat(paydirt_store::audit_content::MAX_REASON / 3 + 1);
        let refused = add(&mut db, &[Some(&long)], "arm-too-long").unwrap_err();
        assert_eq!(refused.code, "invalid_argument");
        assert_eq!(lines(), before, "a line was written");
        assert!(
            !table_rows(&mut db, "app.Robot")
                .iter()
                .any(|r| r["alias"] == "arm-too-long")
        );
        // One at the limit is kept whole, and the space around one is not kept.
        let at = "a".repeat(paydirt_store::audit_content::MAX_REASON);
        let kept = add(&mut db, &[Some(&format!("  {at}\n"))], "arm-at-the-limit").unwrap();
        assert_eq!(reasons(url, &kept, "/app.RobotService/Add"), [Some(at)]);
    });
}

/// TestALayerSaysWhyOverTheCaller: what a layer says after the caller is what
/// the line says, and a layer that says nothing takes out what the caller said.
#[test]
fn a_layer_says_why_over_the_caller() {
    backends(|fixture, url, _| {
        let mut db = fixture.open(url, &fixture.policies, false);
        let tenant = provision(&mut db);
        let tref = json!({"id":STANDARD.encode(tenant)});
        for (layer, expected) in [
            (
                Some("a correction the tenant's operator asked for"),
                said("a correction the tenant's operator asked for"),
            ),
            (Some("   "), vec![None]),
            (None, vec![None]),
        ] {
            let robot = request(
                &mut db,
                &tenant,
                "/app.RobotService/Add",
                &[],
                &[("app.Robot", "Add", json!({"tenant":tref,"alias":"arm"}))],
            )
            .unwrap();
            let robot = id(&robot[0]["id"]);
            request(
                &mut db,
                &tenant,
                "/app.RobotService/Patch",
                &[Some("what the caller said"), layer],
                &[(
                    "app.Robot",
                    "Patch",
                    json!({"ref":{"id":STANDARD.encode(robot)},"alias":"arm-02","dateUpdatedForce":true}),
                )],
            )
            .unwrap();
            assert_eq!(reasons(url, &robot, "/app.RobotService/Patch"), expected);
            request(
                &mut db,
                &tenant,
                "/app.RobotService/Erase",
                &[],
                &[("app.Robot", "Erase", json!({"id":STANDARD.encode(robot)}))],
            )
            .unwrap();
        }
    });
}

/// TestWhatIsRecordedBeneathTheServersSaysWhy, in Rust terms: the lines a host
/// records of what it did past the servers (`Transaction::record_objects`, the
/// `trail-record` command's) say why the host's transaction says, a present
/// row's and an erased one's alike; and what cannot be kept is refused.
#[test]
fn what_a_host_records_says_why() {
    backends(|fixture, url, raw| {
        let mut db = fixture.open(url, &fixture.policies, true);
        let tenant = provision(&mut db);
        let tref = json!({"id":STANDARD.encode(tenant)});
        let robot = request(
            &mut db,
            &tenant,
            "/app.RobotService/Add",
            &[],
            &[(
                "app.Robot",
                "Add",
                json!({"tenant":tref,"alias":"restored"}),
            )],
        )
        .unwrap();
        let robot = id(&robot[0]["id"]);
        let why = "restored from the export of 1 December";
        db.transaction(&Scope::Internal, |tx| {
            tx.because(why)?;
            tx.record_objects("app.Robot", &[robot], "/test/Restore", false)
        })
        .unwrap();
        assert_eq!(reasons(url, &robot, "/test/Restore"), said(why));

        raw(&format!(
            r#"DELETE FROM "pd_app__Robot" WHERE f1={}"#,
            if url.starts_with("postgres") {
                format!("decode('{}','hex')", hex::encode(robot))
            } else {
                format!("X'{}'", hex::encode(robot))
            }
        ));
        db.transaction(&Scope::Internal, |tx| {
            tx.because(why)?;
            tx.record_objects("app.Robot", &[robot], "/test/Purge", true)
        })
        .unwrap();
        assert_eq!(reasons(url, &robot, "/test/Purge"), said(why));

        // Without one, the line says none.
        db.transaction(&Scope::Internal, |tx| {
            tx.record_objects("app.Robot", &[robot], "/test/Again", true)
        })
        .unwrap();
        assert_eq!(reasons(url, &robot, "/test/Again"), [None]);

        let long = "a".repeat(paydirt_store::audit_content::MAX_REASON + 1);
        let refused = db
            .transaction(&Scope::Internal, |tx| tx.because(&long))
            .unwrap_err();
        assert_eq!(refused.code, "invalid_argument");
    });
}

/// TestForgettingTakesWhatALineSaidWhy: forgetting a subject takes what its
/// lines said why with the rest of what they said -- NULL again in the
/// database, gone from the archive -- and the record that something happened
/// stays; somebody else's line keeps its reason.
#[test]
fn forgetting_takes_what_a_line_said_why() {
    backends(|fixture, url, _| {
        let mut db = fixture.open(url, &fixture.policies, false);
        let dir = tempfile::tempdir().unwrap();
        let vault = Archive::open(dir.path(), &[57; 32]).unwrap();
        let tenant = provision(&mut db);
        let tref = json!({"id":STANDARD.encode(tenant)});
        let why = "Kim Minji asked for her arm back";
        let add = |db: &mut Store, alias: &str| {
            let v = request(
                db,
                &tenant,
                "/app.RobotService/Add",
                &[Some(why)],
                &[("app.Robot", "Add", json!({"tenant":tref,"alias":alias}))],
            )
            .unwrap();
            id(&v[0]["id"])
        };
        let (who, other) = (add(&mut db, "hers"), add(&mut db, "theirs"));
        let manage = |db: &mut Store, mut r: Value| {
            r["tenant"] = json!(paydirt::format_id(&tenant).unwrap());
            db.manage_trail(&vault, None, serde_json::from_value(r).unwrap())
                .unwrap()
        };
        manage(
            &mut db,
            json!({"action":"policy","policy":{"default":{"retain_ms":0}}}),
        );
        assert!(
            !manage(&mut db, json!({"action":"collect"}))
                .archived
                .is_empty()
        );
        manage(&mut db, json!({"action":"policy","policy":{}}));
        // And a line the database still holds.
        request(
            &mut db,
            &tenant,
            "/app.RobotService/Patch",
            &[Some(why)],
            &[(
                "app.Robot",
                "Patch",
                json!({"ref":{"id":STANDARD.encode(who)},"alias":"hers-2","dateUpdatedForce":true}),
            )],
        )
        .unwrap();
        let lines = |db: &mut Store, object: &[u8; 16]| -> Vec<Value> {
            db.read_tenant_trail(&vault, tenant)
                .unwrap()
                .into_iter()
                .filter(|r| r["objectId"] == STANDARD.encode(object))
                .collect()
        };
        let before = lines(&mut db, &who);
        assert_eq!(before.len(), 2, "{before:?}");
        assert!(before.iter().all(|l| l["reason"] == why), "{before:?}");
        assert_eq!(reasons(url, &who, "/app.RobotService/Patch"), said(why));

        db.transaction(&Scope::Internal, |tx| tx.forget_trail_in(tenant, &[who]))
            .unwrap();
        manage(&mut db, json!({"action":"retry"}));

        assert_eq!(reasons(url, &who, "/app.RobotService/Patch"), [None]);
        let after = lines(&mut db, &who);
        assert_eq!(after.len(), 2, "the record that something happened went");
        for line in &after {
            assert!(line.get("reason").is_none_or(Value::is_null), "{line}");
            assert!(!line["action"].as_str().unwrap().is_empty());
        }
        let theirs = lines(&mut db, &other);
        assert_eq!(theirs.len(), 1);
        assert_eq!(theirs[0]["reason"], why, "somebody else's line was blanked");
    });
}
