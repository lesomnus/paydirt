//! payday's apptest cases of a failure that is the server's and not the
//! caller's (`internal/apptest/cmd`): what a caller is told is in words of the
//! server's own, and the cause is on the log, one line with the method.
use super::walls::{call, frame, invoke, owner, world};
use super::*;
use std::sync::Mutex;

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn listen() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned())));
}
/// The lines said that hold `mark`, which no other case says.
fn heard(mark: &str) -> Vec<String> {
    HEARD
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains(mark))
        .cloned()
        .collect()
}

fn cascade(url: &str) -> &'static str {
    if url.starts_with("postgres") {
        " CASCADE"
    } else {
        ""
    }
}

/// payday's statusless_test.go:125 and :145. A failure that is the server's
/// -- here a table the store reads that is not there -- is told `internal`
/// in fixed words, and said once on the log at ERROR with the method and the
/// cause. A fault in a code a caller acts on is told as it is, and not logged.
#[test]
fn a_failure_of_the_servers_is_told_in_its_own_words_and_logged_once() {
    listen();
    backends(|f, url, exec| {
        let mut db = f.open(url, &f.policies, false);
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");

        let missing = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Get",
                json!({"ref":{"slug":{"tenant":owner(t),"alias":"nobody"}}}),
            ),
        )
        .unwrap_err();
        let told = missing.clone().told();
        assert_eq!(told, missing, "a status a caller acts on is told as it is");

        exec(&format!("DROP TABLE \"pd_app__Machine\"{}", cascade(url)));
        let failed = invoke(
            &mut db,
            &who,
            call(
                "Machine",
                "Get",
                json!({"ref":{"id":STANDARD.encode(paydirt::mint(9))}}),
            ),
        )
        .unwrap_err();
        assert_eq!(failed.code, "internal");
        assert!(
            failed.message.contains("pd_app__Machine"),
            "the cause is kept: {}",
            failed.message
        );
        assert_eq!(failed.method.as_deref(), Some("/app.MachineService/Get"));
        let told = failed.told();
        assert_eq!(told.code, "internal");
        assert_eq!(told.message, paydirt_store::FAILED);
        let lines = heard("pd_app__Machine");
        assert_eq!(lines.len(), 1, "said once: {lines:?}");
        assert!(lines[0].contains("level=ERROR"));
        assert!(lines[0].contains("method=/app.MachineService/Get"));
        HEARD
            .lock()
            .unwrap()
            .retain(|l| !l.contains("pd_app__Machine"));
    });
}

/// payday's recordcause_test.go:129, as the rule is now: a recorder that
/// fails for a reason of its own is told in fixed words, `record the write by
/// <method>`, and its cause is on the log. The write it recorded did not land.
#[test]
fn a_recorders_failure_is_told_as_the_write_it_recorded() {
    listen();
    backends(|f, url, exec| {
        let mut db = f.open(url, &f.policies, false);
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        exec(&format!("DROP TABLE \"pd_app__Audit\"{}", cascade(url)));
        let failed = invoke(
            &mut db,
            &who,
            call(
                "Robot",
                "Add",
                json!({"tenant":owner(t),"alias":"arm-cause"}),
            ),
        )
        .unwrap_err();
        assert_eq!(failed.code, "internal");
        assert!(
            failed.message.contains("pd_app__Audit"),
            "the cause is kept: {}",
            failed.message
        );
        let told = failed.told();
        assert_eq!(told.code, "internal");
        assert_eq!(told.message, "record the write by /app.RobotService/Add");
        let lines = heard("pd_app__Audit");
        assert_eq!(lines.len(), 1, "said once: {lines:?}");
        assert!(lines[0].contains("method=/app.RobotService/Add"));
        HEARD
            .lock()
            .unwrap()
            .retain(|l| !l.contains("pd_app__Audit"));
        assert_eq!(
            count_sql(
                url,
                "SELECT COUNT(*) AS n FROM \"pd_app__Robot\" WHERE \"f4\"='arm-cause'"
            ),
            0,
            "the write it recorded did not land"
        );
    });
}

/// payday's statusless_test.go:280. A store the server lost is told
/// `unavailable` in fixed words that name nothing of it -- not its address,
/// its user or its database -- and the driver's words are on the log. The
/// next call opens the store again.
#[test]
fn a_store_that_cannot_be_reached_is_unavailable_and_tried_again() {
    listen();
    backends(|f, url, exec| {
        if !url.starts_with("postgres") {
            return;
        }
        let name = format!("lost_{}", hex::encode(&paydirt::mint(0)[10..]));
        let mut db = f.open(
            &format!("{url}&application_name={name}"),
            &f.policies,
            false,
        );
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "");
        exec(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='{name}'"
        ));
        let get = || {
            call(
                "Robot",
                "Get",
                json!({"ref":{"slug":{"tenant":owner(t),"alias":"nobody"}}}),
            )
        };
        let failed = invoke(&mut db, &who, get()).unwrap_err();
        assert_eq!(failed.code, "unavailable", "{failed:?}");
        let told = failed.clone().told();
        assert_eq!(told.message, paydirt_store::UNREACHABLE);
        for secret in ["postgres", "127.0.0.1", "5432", &name] {
            assert!(!told.message.contains(secret));
        }
        let lines = heard("code=unavailable");
        assert_eq!(
            lines.len(),
            1,
            "the driver's words are on the log: {lines:?}"
        );
        assert!(lines[0].contains("code=unavailable"));
        let again = invoke(&mut db, &who, get()).unwrap_err();
        assert_eq!(
            again.code, "not_found",
            "the next call opens the store again: {again:?}"
        );
    });
}
