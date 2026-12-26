#![cfg(feature = "sqlite")]
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::BoxFuture;
use paydirt::watch::{Broker, Event, Interest, Subscription};
use paydirt_store::{
    Call, Frame, Packet, Scope, Store,
    outbox::{DRAIN_RATE, DRAIN_SIZE, Pace, spin, warn_late},
};
use serde_json::json;
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Publisher {
    fail: bool,
    events: Mutex<Vec<Event>>,
}
impl Broker for Publisher {
    fn publish(&self, event: Event) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if self.fail {
                return Err("broker temporarily offline".into());
            }
            self.events.lock().unwrap().push(event);
            Ok(())
        })
    }
    fn subscribe(&self, _: Interest) -> BoxFuture<'_, Result<Subscription, String>> {
        Box::pin(async { Err("publisher only".into()) })
    }
}
#[tokio::test]
async fn publication_is_confirmed_before_deletion() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let open = || {
        Store::open(
            path.to_str().unwrap(),
            include_str!("../../generated/storage/model.json"),
            include_str!("../../generated/storage/policies.json"),
        )
        .unwrap()
    };
    let mut store = open();
    let tenant = paydirt::mint(1);
    let id = STANDARD.encode(tenant);
    store
        .call(
            &Scope::Internal,
            Call {
                entity: "app.Tenant".into(),
                method: "Add".into(),
                request: json!({"id":id,"alias":"example"}),
            },
        )
        .unwrap();
    let idtx = "request";
    let add = |store: &mut Store, commit: bool, alias: &str| {
        let frame = Frame {
            address: None,
            row: None,
            caller_row: None,
            counterpart: None,
            tenant: tenant.to_vec(),
            actor: Some(paydirt::mint(2).to_vec()),
            account: None,
            topics: Default::default(),
            tenants: None,
            sets: None,
            caller: None,
            caller_tenant: None,
            presence: None,
            token_scope: String::new(),
            trace: vec![0; 16],
            action: "/app.CellService/Add".into(),
            delegated: false,
            nobody: false,
            methods: None,
        };
        store
            .handle(Packet::Begin {
                id: idtx.into(),
                frame,
            })
            .unwrap();
        store
            .handle(Packet::Call {
                id: idtx.into(),
                call: Call {
                    entity: "app.Cell".into(),
                    method: "Add".into(),
                    request: json!({"tenant":{"id":id},"alias":alias}),
                },
            })
            .unwrap();
        store
            .handle(Packet::Finish {
                id: idtx.into(),
                commit,
            })
            .unwrap()
    };
    assert!(add(&mut store, false, "nothing").is_null());
    assert!(store.queued_events(10).unwrap().is_empty());
    let committed: Event = serde_json::from_value(add(&mut store, true, "one")).unwrap();
    assert_eq!(committed.changes.len(), 1);
    let mut pace = Pace::default();
    assert!(
        store
            .drain_once(
                &Publisher {
                    fail: true,
                    ..Default::default()
                },
                10,
                &mut pace,
            )
            .await
            .is_err()
    );
    let broker = Publisher::default();
    let pending = store.queued_events(10).unwrap();
    assert_eq!(pending.len(), 1);
    broker.publish(pending[0].event.clone()).await.unwrap();
    // Simulate the process stopping after the broker acknowledged the event.
    drop(store);
    let mut store = open();
    assert_eq!(store.drain_once(&broker, 10, &mut pace).await.unwrap(), 1);
    assert_eq!(store.drain_once(&broker, 10, &mut pace).await.unwrap(), 0);
    let events = broker.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], events[1]);
    assert_eq!(events[0].changes[0].key, committed.changes[0].key);
    assert_eq!(events[0].method, committed.method);
}

/// A store whose queue holds what adding `n` robots wrote.
fn queued(path: &std::path::Path, n: usize) -> Store {
    let mut store = Store::open(
        path.to_str().unwrap(),
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap();
    let tenant = paydirt::mint(1);
    let id = STANDARD.encode(tenant);
    store
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":id,"alias":"example"}),
        )])
        .unwrap();
    let items: Vec<_> = (0..n)
        .map(|i| json!({"tenant":{"id":id},"alias":format!("queued-{i:04}")}))
        .collect();
    let call = Call {
        entity: "app.Robot".into(),
        method: "AddMany".into(),
        request: json!({ "items": items }),
    };
    store
        .operator_as(call, paydirt::mint(2), tenant, "console".into())
        .unwrap();
    assert_eq!(store.queued_events(DRAIN_SIZE).unwrap().len(), n.min(256));
    store
}
/// payday's `TestTheDrainPublishesAtARate`: a queue of any length is one the
/// subscribers can take. Only the least time is asked: a slow machine takes
/// more.
#[tokio::test]
async fn the_drain_publishes_at_a_rate() {
    const N: usize = 1000;
    let dir = tempfile::tempdir().unwrap();
    let mut store = queued(&dir.path().join("db"), N);
    let broker = Publisher::default();
    let began = Instant::now();
    let n = store
        .drain(&broker, DRAIN_SIZE, &mut Pace::default())
        .await
        .unwrap();
    assert_eq!(n, N);
    assert_eq!(broker.events.lock().unwrap().len(), N);
    let least = Duration::from_secs(N as u64 - 100) / DRAIN_RATE;
    assert!(began.elapsed() >= least, "{:?}", began.elapsed());
}
/// The worker drains the whole queue in a pass, says a broker that is away and
/// goes on, and answers its stop.
#[tokio::test]
async fn the_drain_worker_empties_the_queue_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = queued(&dir.path().join("db"), 300);
    let away = Publisher {
        fail: true,
        ..Default::default()
    };
    let every = Duration::from_millis(10);
    let soon = || tokio::time::sleep(Duration::from_millis(50));
    spin(&mut store, &away, every, soon()).await;
    let broker = Publisher::default();
    let stop = async {
        while broker.events.lock().unwrap().len() < 300 {
            soon().await;
        }
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        spin(&mut store, &broker, every, stop),
    )
    .await
    .expect("the worker stops");
    assert!(store.queued_events(1).unwrap().is_empty());
}
static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// payday's `TestAQueueNoProcessDrainsIsSaidInTheLog`: nothing here drains, and
/// what watches the queue says so once the oldest change is late, and nothing
/// before that or of an empty queue.
#[tokio::test]
async fn a_queue_no_process_drains_is_said_in_the_log() {
    paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned()));
    let said = || {
        let lines = HEARD.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.contains("queued changes are not being published"))
            .count()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store = queued(&dir.path().join("db"), 1);
    let late = Duration::from_millis(400);
    // Long enough to look at the queue once. A change may wait `every` beside
    // `late`.
    let stop = || tokio::time::sleep(late * 3 / 2);
    warn_late(&mut store, Duration::from_secs(3600), late, stop()).await;
    assert_eq!(said(), 0);
    warn_late(&mut store, Duration::ZERO, late, stop()).await;
    assert_eq!(said(), 1);
    assert_eq!(store.queued_events(10).unwrap().len(), 1, "it only looks");
    store
        .drain_once(&Publisher::default(), 10, &mut Pace::default())
        .await
        .unwrap();
    warn_late(&mut store, Duration::ZERO, late, stop()).await;
    assert_eq!(said(), 1);
}
/// A server's workers open its database as it takes its first calls, and
/// SQLite has them wait on their threads for the write lock a call holds. The
/// call is finished all the same, on a runtime of one thread, and none of them
/// ends the server with `database is locked`.
#[cfg(feature = "workers")]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn workers_wait_for_a_call_that_holds_the_write_lock() {
    use paydirt::spin::{Lease, Placement, Workers};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db").to_str().unwrap().to_owned();
    let open = |path: &str| {
        Store::open(
            path,
            include_str!("../../generated/storage/model.json"),
            include_str!("../../generated/storage/policies.json"),
        )
    };
    let mut calls = open(&path).unwrap();
    let id = "request".to_owned();
    let frame = Frame::nobody("/app.CellService/List".into(), None);
    let begin = Packet::Begin {
        id: id.clone(),
        frame,
    };
    calls.handle(begin).unwrap();
    let mut workers = Workers::default();
    for name in ["drain", "late"] {
        let path = path.clone();
        workers
            .add(name, Placement::Everywhere, move |_| {
                let path = path.clone();
                async move { open(&path).map(|_| ()).map_err(|e| e.to_string()) }
            })
            .unwrap();
    }
    workers
        .run(Lease::Local, std::future::pending(), |_| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let finish = Packet::Finish { id, commit: true };
            calls.handle(finish).map_err(|e| e.to_string())?;
            Ok(())
        })
        .await
        .unwrap();
}
