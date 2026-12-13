//! payday's apptest cases of the times a row holds (`internal/apptest/cmd`):
//! what a write answers is what a later read answers.
//!
//! How finely a time is kept is not a contract (payday's `written_test.go`
//! pins the microsecond; that half is not ported). What is, is that an answer
//! and the row agree, so a version taken from an Add is the one a Patch names.
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;
use paydirt_store::Inputs;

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
