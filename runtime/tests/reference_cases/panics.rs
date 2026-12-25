//! What a panic in the store's own thread leaves: the call it was met in
//! fails, and the next one is served (payday's `grpcx/recover_test.go`, for
//! which a transaction is ended by the `defer` a panic runs).
use super::walls::{call, frame, invoke, key, owner, world};
use super::*;
use std::sync::Arc;

/// A store whose next name, and whose next packet of the kind `at` names, is a
/// panic.
fn trap(db: Store, at: Arc<std::sync::Mutex<Option<&'static str>>>) -> Store {
    let naming = at.clone();
    db.with_namer(move |r: paydirt_store::naming::NameRequest<'_>| {
        if naming.lock().unwrap().take_if(|k| *k == "name").is_some() {
            panic!("a name that panics")
        }
        paydirt_store::naming::names(r)
    })
    .with_tap(Arc::new(move |p| {
        if at.lock().unwrap().take_if(|k| *k == p.kind()).is_some() {
            panic!("a packet that panics")
        }
    }))
}

#[test]
fn a_panic_in_the_store_fails_its_call_and_leaves_the_next() {
    backends(|f, url, _| {
        let at = Arc::new(std::sync::Mutex::new(None));
        let mut db = trap(f.open(url, &f.policies, false), at.clone());
        let (t, _) = world(&mut db);
        let who = frame(t, paydirt::mint(2), &[t], "/app.RobotService/Add");
        let id = || "panics".to_owned();
        let begin = || Packet::Begin {
            id: id(),
            frame: who.clone(),
        };
        let add = |alias: &str| Packet::Call {
            id: id(),
            call: call("Robot", "Add", json!({"tenant":owner(t),"alias":alias})),
        };
        let finish = |commit| Packet::Finish { id: id(), commit };
        let count = |db: &mut Store, alias: &str| {
            let named = json!({"slug":{"tenant":owner(t),"alias":alias}});
            let got = invoke(db, &who, call("Robot", "Get", json!({"ref":named})));
            usize::from(got.is_ok())
        };

        // Met inside a write: what the transaction wrote before it goes with
        // it, whatever its caller asks for next.
        db.serve(begin()).unwrap();
        db.serve(add("before")).unwrap();
        *at.lock().unwrap() = Some("name");
        let err = db.serve(add("")).unwrap_err();
        assert_eq!(err.code, "internal");
        assert_eq!(err.method.as_deref(), Some("/app.RobotService/Add"));
        assert!(err.message.contains("a name that panics"), "{err:?}");
        let told = err.told();
        assert_eq!(told.message, paydirt_store::FAILED);
        assert_eq!(db.serve(add("after")).unwrap_err().code, "internal");
        assert_eq!(db.serve(finish(true)).unwrap_err().code, "internal");
        assert_eq!((count(&mut db, "before"), count(&mut db, "after")), (0, 0));

        // Met as a transaction is opened, or as it is ended, which leaves
        // nobody to end it.
        for (kind, alias) in [
            ("Begin", "begin"),
            ("Finish", "finish"),
            ("Settle", "settle"),
        ] {
            *at.lock().unwrap() = Some(kind);
            let end = || match kind {
                "Settle" => Packet::Settle {
                    id: id(),
                    commit: true,
                },
                _ => finish(true),
            };
            let all = [begin(), add(alias), end()].map(|p| db.serve(p));
            assert!(
                all.iter()
                    .any(|r| r.as_ref().is_err_and(|e| e.code == "internal"))
            );
            assert_eq!(count(&mut db, alias), 0, "{kind}");
        }

        // And the store is as it was.
        let kept = invoke(
            &mut db,
            &who,
            call("Robot", "Add", json!({"tenant":owner(t),"alias":"kept"})),
        )
        .unwrap();
        let got = invoke(
            &mut db,
            &who,
            call("Robot", "Get", json!({"ref":key(&kept)})),
        );
        assert_eq!(got.unwrap()["alias"], "kept");
    });
}
