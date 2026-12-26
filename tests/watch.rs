use futures_util::StreamExt;
use paydirt::watch::{BACKLOG, BACKLOG_BYTES, BEHIND, Broker, Change, Event, Interest, Memory};
use std::time::Duration;
fn event(service: &str, key: &str) -> Event {
    let m = format!("/{service}/Patch");
    Event {
        method: m.clone(),
        changes: vec![Change {
            by: m,
            key: key.into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}
async fn replicas(reader: &dyn Broker, writer: &dyn Broker) {
    let id = uuid::Uuid::now_v7().to_string();
    let watch = Interest {
        service: "/app.RobotService/".into(),
        keys: vec![id.clone()],
        ..Default::default()
    };
    let mut sub = reader.subscribe(watch).await.unwrap();
    writer
        .publish(event("app.OtherService", &id))
        .await
        .unwrap();
    writer
        .publish(event("app.RobotService", &uuid::Uuid::now_v7().to_string()))
        .await
        .unwrap();
    let wanted = event("app.RobotService", &id);
    writer.publish(wanted.clone()).await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(*received, wanted);
}
/// One call that wrote `rows` rows, whose `method` tells it from another.
fn call(method: &str, rows: usize) -> Event {
    Event {
        method: method.into(),
        changes: vec![event("app.RobotService", "").changes.remove(0); rows],
        ..Default::default()
    }
}
/// The changes of the next event, which is due.
async fn take(sub: &mut paydirt::watch::Subscription) -> Result<usize, String> {
    tokio::time::timeout(Duration::from_secs(10), sub.next())
        .await
        .expect("the next event")
        .expect("the subscription goes on")
        .map(|e| e.changes.len())
}
/// payday's `watch.Backlog`: a subscriber that has read nothing keeps BACKLOG
/// changes and its stream, however many events the broker makes of them; at
/// one more it is cut off, told in payday's words (`watch.ErrBehind`) to ask
/// again; and the others go on.
async fn only_the_slow_are_cut(reader: &dyn Broker, writer: &dyn Broker) {
    let mut fast = reader.subscribe(Interest::default()).await.unwrap();
    let mut slow = reader.subscribe(Interest::default()).await.unwrap();
    writer.publish(call("whole", BACKLOG)).await.unwrap();
    let mut taken = 0;
    while taken < BACKLOG {
        taken += take(&mut fast).await.unwrap();
    }
    assert_eq!(taken, BACKLOG);
    writer.publish(call("more", 1)).await.unwrap();
    assert_eq!(take(&mut fast).await, Ok(1));
    // The other end of a network hears it when it does.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(take(&mut slow).await, Err(BEHIND.into()));
    assert!(slow.next().await.is_none());
    writer.publish(call("after", 1)).await.unwrap();
    assert_eq!(take(&mut fast).await, Ok(1));
}
#[tokio::test]
async fn memory_drops_slow_subscribers_only() {
    let b = Memory::default();
    replicas(&b, &b).await;
    only_the_slow_are_cut(&b, &b).await;
}
#[tokio::test]
async fn a_backlog_is_counted_in_changes_and_bounded_in_bytes() {
    // The events a call is published as are the broker's to decide.
    for rows in [1, 64, 1024] {
        let b = Memory::default();
        let mut kept = b.subscribe(Interest::default()).await.unwrap();
        let mut cut = b.subscribe(Interest::default()).await.unwrap();
        for _ in 0..BACKLOG / rows {
            b.publish(call("full", rows)).await.unwrap();
        }
        // What was taken makes room at once.
        assert_eq!(take(&mut kept).await, Ok(rows));
        b.publish(call("more", 1)).await.unwrap();
        assert_eq!(take(&mut cut).await, Err(BEHIND.into()));
        assert_eq!(take(&mut kept).await, Ok(rows));
    }
    // A few changes can hold as much as many. An envelope is base64.
    let b = Memory::default();
    let mut large = call("large", 1);
    large.changes[0].resource = "A".repeat(BACKLOG_BYTES / 8 / 3 * 4);
    let mut kept = b.subscribe(Interest::default()).await.unwrap();
    for _ in 0..8 {
        b.publish(large.clone()).await.unwrap();
    }
    assert_eq!(take(&mut kept).await, Ok(1));
    let mut cut = b.subscribe(Interest::default()).await.unwrap();
    for _ in 0..9 {
        b.publish(large.clone()).await.unwrap();
    }
    assert_eq!(take(&mut cut).await, Err(BEHIND.into()));
}
#[tokio::test]
async fn what_waits_is_taken_in_order_and_one_who_kept_up_takes_a_call_of_any_size() {
    let b = Memory::default();
    let mut sub = b.subscribe(Interest::default()).await.unwrap();
    for i in 0..BACKLOG {
        b.publish(call(&i.to_string(), 1)).await.unwrap();
    }
    for i in 0..2 * BACKLOG {
        let e = sub.next().await.unwrap().unwrap();
        assert_eq!(e.method, i.to_string());
        // One in, for one out: nobody is cut for an event it just took.
        if i < BACKLOG {
            b.publish(call(&(BACKLOG + i).to_string(), 1))
                .await
                .unwrap();
        }
    }
    for _ in 0..3 {
        b.publish(call("huge", 3 * BACKLOG)).await.unwrap();
        assert_eq!(take(&mut sub).await, Ok(3 * BACKLOG));
    }
    // One that waits is woken, by an event and by the end of its broker.
    let waiting = tokio::spawn(async move { (take(&mut sub).await, take(&mut sub).await) });
    tokio::task::yield_now().await;
    b.publish(call("woken", 1)).await.unwrap();
    tokio::task::yield_now().await;
    drop(b);
    assert_eq!(waiting.await.unwrap(), (Ok(1), Err(BEHIND.into())));
}
#[cfg(feature = "watch-postgres")]
#[tokio::test]
async fn pg_uses_independent_connections() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    let reader = paydirt::watch::postgres::Postgres::new(&url);
    let writer = paydirt::watch::postgres::Postgres::new(&url);
    replicas(&reader, &writer).await;
    let mut sub = reader.subscribe(Interest::default()).await.unwrap();
    let mut big = event("app.Big", &uuid::Uuid::now_v7().to_string());
    big.changes[0].resource = "A".repeat(32_000);
    writer.publish(big.clone()).await.unwrap();
    assert_eq!(
        *tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        big
    );
    drop(sub);
    only_the_slow_are_cut(&reader, &writer).await;
    publishes_on_a_kept_connection(&url).await;
}
#[cfg(feature = "watch-nats")]
#[tokio::test]
async fn nats_filters_at_the_server_and_isolates_namespaces() {
    use paydirt::watch::nats::Nats;
    let Ok(url) = std::env::var("NATS_URL") else {
        return;
    };
    let ns = uuid::Uuid::now_v7().to_string();
    let reader = Nats::connect(&url, &ns).await.unwrap();
    let writer = Nats::connect(&url, &ns).await.unwrap();
    let other = Nats::connect(&url, &format!("{ns}-other")).await.unwrap();
    let mut isolated = other.subscribe(Interest::default()).await.unwrap();
    replicas(&reader, &writer).await;
    only_the_slow_are_cut(&reader, &writer).await;
    let mut sub = reader
        .subscribe(Interest {
            routes: vec!["public".into(), "shared".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut e = event("app.Big", &uuid::Uuid::now_v7().to_string());
    e.changes[0].routes = Some(vec!["private".into()]);
    writer.publish(e.clone()).await.unwrap();
    e.changes[0].routes = Some(vec!["public".into(), "shared".into()]);
    e.changes[0].resource = "A".repeat(140_000);
    writer.publish(e.clone()).await.unwrap();
    assert_eq!(
        *tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        e
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), sub.next())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), isolated.next())
            .await
            .is_err()
    );
}

#[cfg(feature = "watch-nats")]
#[tokio::test]
async fn nats_disconnect_ends_existing_stream_and_reconnects() {
    use paydirt::watch::nats::Nats;
    use tokio::{
        io::copy_bidirectional,
        net::{TcpListener, TcpStream},
    };
    let Ok(url) = std::env::var("NATS_URL") else {
        return;
    };
    let origin = url.trim_start_matches("nats://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxied = format!("nats://{}", listener.local_addr().unwrap());
    let (drop_clients, rx) = tokio::sync::watch::channel(0u8);
    let proxy = tokio::spawn(async move {
        while let Ok((mut downstream, _)) = listener.accept().await {
            let mut signal = rx.clone();
            signal.borrow_and_update();
            let mut upstream = TcpStream::connect(&origin).await.unwrap();
            tokio::spawn(async move {
                tokio::select! {_=signal.changed()=>{},_=copy_bidirectional(&mut downstream,&mut upstream)=>{}}
            });
        }
    });
    let ns = uuid::Uuid::now_v7().to_string();
    let reader = Nats::connect(&proxied, &ns).await.unwrap();
    let writer = Nats::connect(&url, &ns).await.unwrap();
    let mut old = reader.subscribe(Interest::default()).await.unwrap();
    drop_clients.send(1).unwrap();
    let last = tokio::time::timeout(Duration::from_secs(5), old.next())
        .await
        .unwrap()
        .unwrap();
    // The broker lost its place, which a subscriber is told as falling behind.
    assert_eq!(last.unwrap_err(), BEHIND);
    tokio::time::timeout(Duration::from_secs(8), replicas(&reader, &writer))
        .await
        .unwrap();
    proxy.abort();
}

#[tokio::test]
async fn registered_brokers_report_supported_names_and_refuse_an_empty_factory() {
    use paydirt::watch::{BrokerSettings, broker_names, register_broker, registered_broker};
    use std::sync::Arc;
    let settings = BrokerSettings {
        database: "tenant".into(),
        dsn: String::new(),
        namespace: "application".into(),
    };
    let err = registered_broker("missing-fixture", settings.clone())
        .await
        .err()
        .unwrap();
    for word in ["missing-fixture", "memory", "register_broker"] {
        assert!(err.contains(word));
    }
    register_broker("fixture-echo", |s| {
        Box::pin(async move {
            assert_eq!(s.namespace, "application");
            Ok(Some(Arc::new(Memory::default()) as Arc<dyn Broker>))
        })
    })
    .unwrap();
    let broker = registered_broker("fixture-echo", settings.clone())
        .await
        .unwrap();
    let mut sub = broker.subscribe(Interest::default()).await.unwrap();
    let e = event("test", &uuid::Uuid::now_v7().to_string());
    broker.publish(e.clone()).await.unwrap();
    assert_eq!(*sub.next().await.unwrap().unwrap(), e);
    assert!(
        ["memory", "none", "fixture-echo"]
            .iter()
            .all(|s| broker_names().contains(&s.to_string()))
    );
    register_broker("fixture-empty", |_| Box::pin(async { Ok(None) })).unwrap();
    let err = registered_broker("fixture-empty", settings)
        .await
        .err()
        .unwrap();
    assert!(err.contains("built no broker") && err.contains("none"));
}
/// The broker publishes on one connection, and on another once the server has
/// ended it. Not a test of its own: the one that calls it hears every event of
/// the database.
#[cfg(feature = "watch-postgres")]
async fn publishes_on_a_kept_connection(url: &str) {
    use paydirt::watch::postgres::Postgres;
    let name = format!("publish-{}", uuid::Uuid::now_v7());
    let sep = if url.contains('?') { '&' } else { '?' };
    let writer = Postgres::open(&format!("{url}{sep}application_name={name}"))
        .await
        .unwrap();
    let (admin, driver) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(driver);
    let sessions = async |end: bool| -> Vec<i32> {
        let sql = "SELECT pid, CASE WHEN $2 THEN pg_terminate_backend(pid) END \
                   FROM pg_stat_activity WHERE application_name=$1";
        let rows = admin.query(sql, &[&name, &end]).await.unwrap();
        rows.iter().map(|r| r.get(0)).collect()
    };
    let mut sub = Postgres::new(url)
        .subscribe(Interest {
            service: format!("/{name}/"),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut publish = async |key: &str| {
        let sent = event(&name, key);
        writer.publish(sent.clone()).await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), sub.next());
        assert_eq!(*next.await.unwrap().unwrap().unwrap(), sent);
    };
    let first = sessions(false).await;
    assert_eq!(first.len(), 1);
    publish("a").await;
    assert_eq!(sessions(false).await, first);
    publish("b").await;
    assert_eq!(sessions(false).await, first);
    // Ended and published on at once, and once the broker may have heard.
    sessions(true).await;
    publish("c").await;
    sessions(true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    publish("d").await;
    let last = sessions(false).await;
    assert!(last.len() == 1 && last != first, "{last:?}");
}
#[cfg(any(feature = "watch-postgres", feature = "watch-nats"))]
#[path = "refusing/mod.rs"]
mod refusing;
/// A server whose broker is not reached at first waits for it, and one whose
/// broker refuses it does not. The address refuses until the first refusal is
/// said, as a network policy that is not in place yet does.
#[cfg(any(feature = "watch-postgres", feature = "watch-nats"))]
mod late {
    use super::*;
    use crate::refusing::{self, Address, Does, at, logged, when};
    use std::sync::Arc;

    fn address(what: &str, url: &str) -> (Arc<Address>, String) {
        let late = Arc::new(Address::refusing());
        let (url, upstream) = at(url, late.port);
        let up = late.clone();
        when(&format!("{what}: cannot be reached"), move || {
            up.open(Does::Forward(upstream))
        });
        (late, url)
    }
    fn waited(what: &str) {
        let said = logged(what);
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said[0].starts_with(&format!(
            "level=WARN msg=\"{what}: cannot be reached; trying again\" attempt=1 wait=200ms err="
        )));
        assert!(said[0].contains("onnection refused"), "{said:?}");
        assert!(said[1].starts_with(&format!(
            "level=INFO msg=\"{what}: reached\" attempts=2 after="
        )));
    }

    #[cfg(feature = "watch-postgres")]
    #[tokio::test]
    async fn postgres() {
        use paydirt::watch::postgres::Postgres;
        let Ok(url) = std::env::var("DATABASE_URL") else {
            return;
        };
        const WHAT: &str = "watch.broker: postgres";
        let (_late, through) = address(WHAT, &url);
        let broker = Postgres::open(&through).await.unwrap();
        waited(WHAT);
        // Nothing is published: the tests beside this one hear the same channel.
        assert!(broker.subscribe(Interest::default()).await.is_ok());

        let base = url.split('?').next().unwrap().rsplit_once('/').unwrap().0;
        let began = std::time::Instant::now();
        let nowhere = Postgres::open(&format!("{base}/paydirt_nonesuch")).await;
        let err = nowhere.err().unwrap();
        assert!(err.contains("does not exist"), "{err}");
        assert!(began.elapsed() < refusing::AT_ONCE);
        assert_eq!(logged(WHAT).len(), 2);
    }

    #[cfg(feature = "watch-nats")]
    #[tokio::test]
    async fn nats() {
        use paydirt::watch::nats::Nats;
        let Ok(url) = std::env::var("NATS_URL") else {
            return;
        };
        const WHAT: &str = "watch.broker: nats";
        let (_late, through) = address(WHAT, &url);
        let broker = Nats::connect(&through, "late").await.unwrap();
        waited(WHAT);
        replicas(&broker, &broker).await;
    }
}
