//! payday's apptest cases of a List bounded by a range, of the trail's
//! filters, and of a Watch that takes a `ref` alone (`internal/apptest/cmd`
//! range_test.go, audit_range_test.go, audit_filter_test.go, watch_ref_test.go).
//! What they ask of a request on the wire and of the relations is
//! `tests/fleet/range.rs`'s.
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;
use paydirt::refusal::violations;

const WATCH: &str = "$watch_start";

/// 2026-01-01 and `i` hours.
fn hour(i: i64) -> Value {
    let at = chrono::DateTime::from_timestamp(1_767_225_600 + 3600 * i, 0).unwrap();
    json!(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// Six robots of `tenant`, `prefix` and a..f: the i-th made at `hour(i)`, with
/// `runs` i-1, attested at `hour(i)` when i is even and never when it is odd.
fn ranged(db: &mut Store, tenant: [u8; 16], prefix: &str) -> Vec<Value> {
    (0..6)
        .map(|i| {
            let alias = format!("{prefix}{}", (b'a' + i as u8) as char);
            let mut row = json!({"tenant":owner(tenant),"alias":alias,"runs":(i - 1).to_string(),"dateCreated":hour(i)});
            if i % 2 == 0 {
                row["dateAttested"] = hour(i);
            }
            db.call(&Scope::Internal, call("Robot", "Add", row)).unwrap()
        })
        .collect()
}

/// `field` of every row a List of `filters` answers, walked to its end `size`
/// rows a page.
fn listed(
    db: &mut Store,
    who: &Frame,
    kind: &str,
    field: &str,
    (size, reverse): (u32, bool),
    filters: Value,
) -> Vec<Value> {
    let (mut got, mut after) = (Vec::new(), json!(""));
    for _ in 0..20 {
        let ask = json!({"size":size,"reverse":reverse,"after":after,"filters":filters});
        let page = invoke(db, who, call(kind, "List", ask)).unwrap();
        got.extend(
            page["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v[field].clone()),
        );
        after = page["next"].clone();
        if after == "" {
            return got;
        }
    }
    panic!("the cursor never ended")
}
/// The aliases of the robots a List of `filters` answers.
fn robots(db: &mut Store, who: &Frame, filters: Value) -> Vec<Value> {
    listed(db, who, "Robot", "alias", (50, false), filters)
}

/// The words `method` of `request` is refused in, at `at` and nowhere else.
fn refused(db: &mut Store, who: &Frame, operation: Call, at: &str) -> String {
    let asked = format!("{} {}", operation.method, operation.request);
    let err = invoke(db, who, operation).expect_err(&asked).into_connect();
    assert_eq!(
        err.code,
        paydirt::refusal::ErrorCode::InvalidArgument,
        "{asked}"
    );
    let said = violations(&err);
    assert_eq!(said.len(), 1, "{asked}: {said:?}");
    assert_eq!(said[0].0, at, "{asked}");
    let message = err.message.unwrap();
    assert_eq!(message, format!("{at}: {}", said[0].1));
    message
}

/// TestARangeHoldsItsFromAndNotItsUntil, TestARangeOfNothingIsRefused,
/// TestARangeIsAndedWithinAFilterAndOredBetween, TestARowWithNoValueIsInNoRange,
/// TestAPageOfARangeStaysInIt, TestARangeIsBehindTheWall.
#[test]
fn a_list_is_bounded_by_a_half_open_range() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        ranged(&mut db, other, "theirs-");
        let vs = ranged(&mut db, t, "");
        let c = key(&vs[2]);
        for (filters, want) in [
            // `[from, until)`, either side alone, and zero a bound as any other.
            (
                json!([{"dateCreatedFrom":hour(2),"dateCreatedUntil":hour(5)}]),
                "cde",
            ),
            (json!([{"dateCreatedFrom":hour(4)}]), "ef"),
            (json!([{"dateCreatedUntil":hour(2)}]), "ab"),
            (
                json!([{"dateCreatedFrom":"2026-01-01T01:59:59Z","dateCreatedUntil":"2026-01-01T02:00:01Z"}]),
                "c",
            ),
            (json!([{"runsFrom":"1","runsUntil":"3"}]), "cd"),
            (json!([{"runsFrom":"0"}]), "bcdef"),
            (json!([{"runsUntil":"0"}]), "a"),
            (json!([{"runsFrom":"-1","runsUntil":"0"}]), "a"),
            // Behind the wall: theirs are in this interval too.
            (
                json!([{"dateCreatedFrom":hour(0),"dateCreatedUntil":hour(6)}]),
                "abcdef",
            ),
            // Every condition of a filter, and any of the filters.
            (
                json!([{"ref":c,"dateCreatedFrom":hour(2),"dateCreatedUntil":hour(3)}]),
                "c",
            ),
            (json!([{"ref":c,"dateCreatedUntil":hour(2)}]), ""),
            (json!([{"dateCreatedFrom":hour(1),"runsUntil":"2"}]), "bc"),
            (
                json!([{"dateCreatedUntil":hour(1)},{"dateCreatedFrom":hour(5)}]),
                "af",
            ),
            (json!([{"tenant":owner(t)}]), "abcdef"),
            // A NULL is in no interval, however wide: b, d and f have none.
            (json!([{"dateAttestedFrom":"1970-01-01T00:00:00Z"}]), "ace"),
            (json!([{"dateAttestedUntil":hour(10000)}]), "ace"),
            (
                json!([{"dateAttestedFrom":"1970-01-01T00:00:00Z","dateAttestedUntil":hour(10000)}]),
                "ace",
            ),
        ] {
            let want: Vec<_> = want.chars().map(|c| json!(c.to_string())).collect();
            assert_eq!(robots(&mut db, &who, filters.clone()), want, "{filters}");
        }

        // By the cursor of each page, forwards and backwards.
        let made = json!([{"dateCreatedFrom":hour(1),"dateCreatedUntil":hour(5)}]);
        let runs = json!([{"runsFrom":"0","runsUntil":"3"}]);
        for (filters, page, want) in [
            (&made, (1, false), json!(["b", "c", "d", "e"])),
            (&made, (1, true), json!(["e", "d", "c", "b"])),
            (&runs, (2, true), json!(["d", "c", "b"])),
        ] {
            let got = listed(&mut db, &who, "Robot", "alias", page, filters.clone());
            assert_eq!(json!(got), want, "{filters} {page:?}");
        }

        for (filter, at, says) in [
            (
                json!({"dateCreatedFrom":hour(2),"dateCreatedUntil":hour(2)}),
                "filters[0].date_created_until",
                "the interval is [date_created_from, date_created_until)",
            ),
            (
                json!({"dateCreatedFrom":hour(3),"dateCreatedUntil":hour(2)}),
                "filters[0].date_created_until",
                "date_created_from is not before date_created_until",
            ),
            (
                json!({"runsFrom":"0","runsUntil":"0"}),
                "filters[0].runs_until",
                "the interval is [runs_from, runs_until)",
            ),
            (
                json!({"runsFrom":"2","runsUntil":"1"}),
                "filters[0].runs_until",
                "runs_from is not before runs_until",
            ),
            (
                json!({"dateAttestedFrom":"never"}),
                "filters[0].date_attested_from",
                "",
            ),
            (json!({}), "filters[0]", "a filter that names nothing"),
        ] {
            let ask = call("Robot", "List", json!({"filters":[filter]}));
            let message = refused(&mut db, &who, ask, at);
            assert!(message.contains(says), "{message}");
        }
    });
}

/// TestAWatchTakesARefAndNothingBeside, TestAWatchRefusesARange,
/// TestAWatchOfARefAloneWatches, TestAListTakesWhatAWatchRefuses,
/// TestAHolderWatchTakesARefAndNothingBeside.
#[test]
fn a_watch_takes_a_ref_and_nothing_beside_it() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let vs = ranged(&mut db, t, "");
        let thing = owner(paydirt::mint(8));
        let beside = |r: &Value, more: Value| {
            let mut f = json!({"ref":r});
            f.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            f
        };
        let (a, b) = (key(&vs[0]), key(&vs[1]));
        for (more, name) in [
            (json!({"tenant":owner(t)}), "tenant"),
            (json!({"thing":thing}), "thing"),
            (json!({"dateCreatedFrom":hour(0)}), "date_created_from"),
            (json!({"dateCreatedUntil":hour(6)}), "date_created_until"),
            (json!({"dateAttestedFrom":hour(0)}), "date_attested_from"),
            (json!({"dateAttestedUntil":hour(6)}), "date_attested_until"),
            (json!({"runsFrom":"0"}), "runs_from"),
            (json!({"runsUntil":"0"}), "runs_until"),
            // The lowest numbered of several.
            (
                json!({"runsUntil":"0","thing":thing,"dateCreatedFrom":hour(0)}),
                "thing",
            ),
        ] {
            let ask = json!({"filters":[{"ref":b},beside(&a, more)]});
            assert_eq!(
                refused(&mut db, &who, call("Robot", WATCH, ask), "filters[1]"),
                format!(
                    "filters[1]: a watch takes a ref and nothing beside it, and this filter also sets {name}, which only a List applies"
                )
            );
        }
        for filter in [
            json!({"tenant":owner(t)}),
            json!({"dateCreatedFrom":hour(0)}),
            json!({}),
        ] {
            let ask = call("Robot", WATCH, json!({"filters":[filter]}));
            assert_eq!(
                refused(&mut db, &who, ask, "filters[0]"),
                "filters[0]: a watch says which rows it is about by naming them"
            );
        }

        // Filter by filter, each for what it says and then for its row.
        let (gone, short) = (owner(paydirt::mint(7)), json!({"id":"AQID"}));
        let bad = [
            beside(&a, json!({"runsFrom":"0"})),
            json!({}),
            json!({"ref":short}),
        ];
        for (bad, at) in bad.iter().zip(["", "", ".ref"]) {
            let ask = call("Robot", WATCH, json!({"filters":[{"ref":gone},bad]}));
            let err = invoke(&mut db, &who, ask).unwrap_err();
            assert_eq!(err.code, "not_found", "{bad}: {err:?}");
            let ask = call("Robot", WATCH, json!({"filters":[bad,{"ref":gone}]}));
            refused(&mut db, &who, ask, &format!("filters[0]{at}"));
        }

        let ask = json!({"filters":[{"ref":a},{"ref":key(&vs[2])}]});
        let opened = invoke(&mut db, &who, call("Robot", WATCH, ask)).unwrap();
        let mut got: Vec<_> = opened["pages"][0]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["value"]["alias"].as_str().unwrap())
            .collect();
        got.sort();
        assert_eq!(got, ["a", "c"]);

        // The same filters, to the List, are both conditions. b has runs 0 and
        // was made at hour(1).
        for (more, met) in [
            (json!({"runsFrom":"0"}), true),
            (json!({"runsFrom":"1"}), false),
            (json!({"dateCreatedUntil":hour(2)}), true),
            (json!({"dateCreatedUntil":hour(1)}), false),
            (json!({"tenant":owner(t)}), true),
            (json!({"thing":thing}), false),
        ] {
            let got = robots(&mut db, &who, json!([beside(&b, more.clone())]));
            assert_eq!(got.len(), usize::from(met), "{more}");
        }

        // A map is set when it holds something.
        let add = json!({"tenant":owner(t),"alias":"bob"});
        let bob = key(&invoke(&mut db, &who, call("Holder", "Add", add)).unwrap());
        for (more, name) in [
            (json!({"labels":{"team":""}}), "labels"),
            (json!({"tenant":owner(t)}), "tenant"),
        ] {
            let ask = call("Holder", WATCH, json!({"filters":[beside(&bob, more)]}));
            let message = refused(&mut db, &who, ask, "filters[0]");
            assert!(message.contains(&format!("also sets {name},")), "{message}");
        }
        let ask = json!({"filters":[beside(&bob, json!({"labels":{}}))]});
        let opened = invoke(&mut db, &who, call("Holder", WATCH, ask)).unwrap();
        assert_eq!(opened["pages"][0]["items"][0]["value"]["alias"], "bob");
    });
}

/// TestTheTrailIsListedByWhatALineSays, TestTheTrailIsListedByAZeroItWasAskedFor,
/// TestTheTrailIsListedByWhatALineSaysAndWhoseItIs,
/// TestTheTrailListedByACallerHasNoDirectCall,
/// TestTheTrailListedByWhatALineSaysIsStillWalled, TestTheTrailIsListedByPeriod.
#[test]
fn the_trail_is_listed_by_what_a_line_says_and_when() {
    backends(|f, url, _| {
        let mut db = f.open(url, &f.policies, false);
        let (t, other) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        let id = |domain: u8| json!(STANDARD.encode(paydirt::mint(domain)));
        let (patch, erase) = ("/app.RobotService/Patch", "/app.RobotService/Erase");
        let (actor, caller, traced, object) = (id(2), id(2), id(9), id(7));
        // An hour apart: a patch traced and on behalf of a caller; a direct
        // one; an erase of no object that nobody traced; and the first again,
        // in a tenant the caller cannot see.
        let line = |tenant: [u8; 16], i: i64, more: Value| {
            let mut row = json!({"id":id(3),"tenantId":STANDARD.encode(tenant),"actorTenantId":STANDARD.encode(tenant),
                "actorId":actor,"action":patch,"domain":7,"traceId":traced,"objectId":object,"dateCreated":hour(i)});
            row.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            row
        };
        let first = line(t, 0, json!({"callerId":caller}));
        let direct = line(t, 1, json!({"actorId":id(2),"traceId":id(9)}));
        let none = STANDARD.encode([0; 16]);
        let untraced = line(
            t,
            2,
            json!({"callerId":caller,"action":erase,"domain":0,"traceId":"","objectId":none}),
        );
        let theirs = line(other, 3, json!({"callerId":caller}));
        let rows = [&first, &direct, &untraced, &theirs];
        db.seed(rows.map(|v| ("app.Audit".into(), v.clone())).to_vec())
            .unwrap();
        let ids = |vs: &[&Value]| vs.iter().map(|v| v["id"].clone()).collect::<Vec<_>>();
        // Of the lines above: what making the tenants wrote is on the trail too.
        let mine = ids(&rows);
        let trail = |db: &mut Store, page: (u32, bool), filters: Value| {
            let mut got = listed(db, &who, "Audit", "id", page, filters);
            got.retain(|v| mine.contains(v));
            got
        };
        for (filters, want) in [
            (json!([{"action":patch}]), vec![&direct, &first]),
            (json!([{"domain":7}]), vec![&direct, &first]),
            (json!([{"traceId":traced}]), vec![&first]),
            (json!([{"callerId":caller}]), vec![&untraced, &first]),
            // A zero that was asked for is a condition.
            (json!([{"domain":0}]), vec![&untraced]),
            (json!([{"traceId":""}]), vec![&untraced]),
            // Both of one filter, and either of two.
            (json!([{"actorId":actor,"action":patch}]), vec![&first]),
            (
                json!([{"traceId":traced},{"action":erase}]),
                vec![&untraced, &first],
            ),
            // A direct call's line has no caller, and a NULL is equal to nothing.
            (
                json!([{"objectId":object,"actorId":direct["actorId"]}]),
                vec![&direct],
            ),
            (
                json!([{"objectId":object,"actorId":direct["actorId"],"callerId":caller}]),
                vec![],
            ),
            // By period, the newest first, and with who did it.
            (
                json!([{"dateCreatedFrom":hour(0),"dateCreatedUntil":hour(2)}]),
                vec![&direct, &first],
            ),
            (json!([{"dateCreatedUntil":hour(1)}]), vec![&first]),
            (
                json!([{"actorId":actor,"dateCreatedFrom":hour(0),"dateCreatedUntil":hour(4)}]),
                vec![&untraced, &first],
            ),
        ] {
            let got = trail(&mut db, (100, false), filters.clone());
            assert_eq!(got, ids(&want), "{filters}");
        }
        let period = json!([{"dateCreatedFrom":hour(0),"dateCreatedUntil":hour(4)}]);
        let newest = [&untraced, &direct, &first];
        assert_eq!(trail(&mut db, (1, false), period.clone()), ids(&newest));
        let oldest = [&first, &direct, &untraced];
        assert_eq!(trail(&mut db, (1, true), period), ids(&oldest));

        // Theirs matches every one of these: beneath the wall it is listed.
        let all = json!([{"action":patch,"domain":7,"traceId":traced,"callerId":caller}]);
        assert_eq!(trail(&mut db, (100, false), all.clone()), ids(&[&first]));
        let beneath = db
            .call(
                &Scope::Internal,
                call("Audit", "List", json!({"filters":all})),
            )
            .unwrap();
        let beneath = beneath["items"].as_array().unwrap().iter();
        assert_eq!(
            beneath.map(|v| v["id"].clone()).collect::<Vec<_>>(),
            ids(&[&theirs, &first])
        );

        // An identifier has no zero.
        let ask = call("Audit", "List", json!({"filters":[{"callerId":""}]}));
        refused(&mut db, &who, ask, "filters[0].caller_id");
        let nothing = json!({"filters":[{"dateCreatedFrom":hour(2),"dateCreatedUntil":hour(2)}]});
        let ask = call("Audit", "List", nothing);
        let message = refused(&mut db, &who, ask, "filters[0].date_created_until");
        assert!(message.contains("the interval is [date_created_from, date_created_until)"));
    });
}
