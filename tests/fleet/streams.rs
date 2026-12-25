#![cfg(all(feature = "client", feature = "resource-cel"))]
//! payday's backlog cases (`internal/apptest/cmd/watch_backlog_test.go`), over
//! a connection to the served stack: the outbox catching up, and one call as
//! large as a call may be, end no stream whose client reads. On every broker
//! this process can have: `memory`, NATS where `NATS_URL` names a server, and
//! PostgreSQL where `DATABASE_URL` does. The rows are in SQLite in each.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{
    ConnectError, ErrorCode,
    client::{ClientConfig, HttpClient},
};
use fleet::{
    proto::{
        app::{RobotAddManyRequest, RobotListRequest, RobotWatchRequest, RobotWatchResponse},
        payday::{WatchEvent, WatchRequest},
    },
    router,
    services::{app::RobotServiceClient, payday::ResourceServiceClient},
    transport::{Database, MODEL, POLICIES},
};
use paydirt::watch::{BEHIND, Broker, Event, Memory, nats::Nats, postgres::Postgres};
use paydirt_store::{Call, Frame, MOST_ITEMS, Packet, Store, outbox};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc, time::Duration};

const EVERY: Duration = Duration::from_millis(10);

/// The brokers of this process. Two cases never share one at once: the
/// PostgreSQL one has a single channel in a database.
static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
async fn brokers() -> Vec<(&'static str, Arc<dyn Broker>)> {
    let mut all: Vec<(&'static str, Arc<dyn Broker>)> =
        vec![("memory", Arc::new(Memory::default()))];
    if let Ok(url) = std::env::var("NATS_URL") {
        let namespace = uuid::Uuid::now_v7().to_string();
        all.push(("nats", Arc::new(Nats::connect(&url, &namespace).await.unwrap())));
    }
    if let Ok(url) = std::env::var("DATABASE_URL")
        && url.starts_with("postgres")
    {
        all.push(("postgres", Arc::new(Postgres::new(url))));
    }
    all
}

struct Case {
    endpoint: String,
    server: tokio::task::JoinHandle<()>,
    drain: Option<tokio::task::JoinHandle<()>>,
    broker: Arc<dyn Broker>,
    fixture: paydirt_test::Fixture,
    /// Writes past the server, so nothing is announced as it is made: what it
    /// writes is on the queue alone.
    behind: Store,
    tenant: [u8; 16],
}
impl Case {
    async fn new(broker: Arc<dyn Broker>) -> Self {
        Self::limited(broker, None).await
    }
    async fn limited(broker: Arc<dyn Broker>, rate: Option<paydirt_server::Rate>) -> Self {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let tenant = paydirt_test::id(1, 700);
        let hex: String = tenant.iter().map(|b| format!("{b:02x}")).collect();
        let mut behind = Self::store(&fixture);
        behind
            .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
            .unwrap();
        let mut db = Database::from_store(Self::store(&fixture), &json!({"member": hex}).to_string())
            .unwrap()
            .allow_general_writes(true)
            .with_broker(Some(broker.clone()));
        if let Some(rate) = rate {
            db = db.with_rate(paydirt_server::Limiter::new(rate).unwrap());
        }
        let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = server.serve(router(db, "streams".into())).await;
        });
        Self { endpoint, server, drain: None, broker, fixture, behind, tenant }
    }
    fn store(fixture: &paydirt_test::Fixture) -> Store {
        fleet::resource::record(fixture.store(MODEL, POLICIES).unwrap()).unwrap().with_outbox(true)
    }
    fn config(&self) -> ClientConfig {
        ClientConfig::new(self.endpoint.parse().unwrap())
            .with_default_header("authorization", http::HeaderValue::from_static("Bearer member"))
    }
    fn robots(&self) -> RobotServiceClient<HttpClient> {
        RobotServiceClient::new(HttpClient::plaintext_http2_only(), self.config())
    }
    fn many(&self, alias: &str, n: usize) -> Value {
        let tenant = json!({"id":STANDARD.encode(self.tenant)});
        let items: Vec<_> = (0..n).map(|i| json!({"tenant":tenant,"alias":format!("{alias}-{i:04}")})).collect();
        json!({ "items": items })
    }
    fn write(&mut self, method: &str, request: Value) -> Value {
        let call = Call { entity: "app.Robot".into(), method: method.into(), request };
        self.behind.operator_as(call, paydirt_test::id(2, 700), self.tenant, "console".into()).unwrap()
    }
    /// Publishes what the queue holds, from now on, as a server's worker does.
    fn drains(&mut self) {
        let mut store = Self::store(&self.fixture);
        let broker = self.broker.clone();
        self.drain = Some(tokio::spawn(async move {
            outbox::spin(&mut store, &*broker, EVERY, std::future::pending()).await;
        }));
    }
    async fn emptied(&mut self) {
        while !self.behind.queued_events(1).unwrap().is_empty() {
            tokio::time::sleep(EVERY).await;
        }
    }
    async fn close(self) {
        for task in self.drain.into_iter().chain([self.server]) {
            task.abort();
            let _ = task.await;
        }
    }
}
async fn due<T>(what: &str, f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(120), f)
        .await
        .unwrap_or_else(|_| panic!("{what}: not heard in time"))
}

/// Opens the resource stream over the robots, does `then`, and reads until it
/// has carried `n` different events; and then one more, written once those were
/// heard, since a stream that was cut may have carried them all before it ended.
macro_rules! hears {
    ($what:expr, $case:ident, $n:expr, $then:expr) => {{
        let what = $what;
        let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), $case.config());
        let mut stream = resources
            .watch(WatchRequest {
                filter: "has(event.value) && type(event.value) == app.Robot".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        $then;
        let mut ids = HashSet::new();
        for n in [$n, $n + 1] {
            due(&what, async {
                while ids.len() < n {
                    let message = match stream.message().await {
                        Ok(m) => m.expect("the stream goes on"),
                        Err(e) => panic!("{what}: after {} of the {n} changes: {e:?}", ids.len()),
                    };
                    let event: WatchEvent = message.to_owned_message();
                    ids.insert(event.id.to_vec());
                }
            })
            .await;
            if n == $n {
                let after = $case.many("after", 1);
                $case.write("AddMany", after);
            }
        }
    }};
}

/// payday's `TestAResourceStreamHearsWholeCatchUp`: the drain publishes
/// everything that was queued, and a subscriber that only reads is sent all of
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_resource_stream_hears_a_whole_catch_up() {
    let _one = ONE.lock().await;
    for (name, broker) in brokers().await {
        let n = MOST_ITEMS;
        let mut case = Case::new(broker.clone()).await;
        let queued = case.many("queued", n);
        case.write("AddMany", queued);
        hears!(format!("{name}: {n} queued"), case, n, case.drains());
        case.close().await;
    }
}

/// payday's `TestAResourceStreamHearsAWholeCall`: one call that writes as many
/// rows as a call may is not more than a subscriber may have waiting. The drain
/// runs beside it, as it does in a server, so each change is published twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_resource_stream_hears_a_whole_call() {
    let _one = ONE.lock().await;
    for (name, broker) in brokers().await {
        let n = MOST_ITEMS;
        let mut case = Case::new(broker.clone()).await;
        let request: RobotAddManyRequest = serde_json::from_value(case.many("one-call", n)).unwrap();
        hears!(format!("{name}: a call of {n}"), case, n, {
            case.drains();
            case.robots().add_many(request).await.unwrap();
        });
        case.close().await;
    }
}

/// payday's `TestAnEntityWatchSurvivesCatchUpAndAWholeCall`: the same of an
/// entity's own Watch, whose subscription is the rows it names. It sends the
/// row and not each change, so what is asked is that it ends on the last one,
/// open, and is there for what comes after. Of payday's sizes this is the
/// middle one: each change is a transaction of its own to write.
#[tokio::test(flavor = "multi_thread")]
async fn an_entity_watch_survives_a_catch_up_and_a_whole_call() {
    let _one = ONE.lock().await;
    for (name, broker) in brokers().await {
        let n = 250;
        let mut case = Case::new(broker.clone()).await;
        let tenant = json!({"id":STANDARD.encode(case.tenant)});
        let robot = case.write("Add", json!({"tenant":tenant,"alias":"watched"}));
        let rename = |alias: String| json!({"ref":{"id":robot["id"]},"alias":alias,"dateUpdatedForce":true});
        for i in 0..n {
            case.write("Patch", rename(format!("queued-{i:04}")));
        }

        let request: RobotWatchRequest =
            serde_json::from_value(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap();
        let mut stream = case.robots().watch(request).await.unwrap();
        macro_rules! ends {
            ($alias:expr) => {{
                let alias: String = $alias;
                let what = format!("{name}: {alias}");
                due(&what, async {
                    loop {
                        let message = match stream.message().await {
                            Ok(m) => m.expect("the stream goes on"),
                            Err(e) => panic!("{what}: {e:?}"),
                        };
                        let message: RobotWatchResponse = message.to_owned_message();
                        let last = message.items.last().and_then(|v| v.value.as_option());
                        if last.is_some_and(|v| v.alias == alias) {
                            break;
                        }
                    }
                })
                .await;
            }};
        }
        ends!(format!("queued-{:04}", n - 1));
        case.drains();
        due(name, case.emptied()).await;

        for (prefix, n) in [("one-call", n), ("after", 1)] {
            let frame: Frame = serde_json::from_value(json!({
                "tenant":case.tenant,"actor":paydirt_test::id(2, 700),"action":"/jobs/rename",
            }))
            .unwrap();
            let id = String::from("rename");
            case.behind.handle(Packet::Begin { id: id.clone(), frame }).unwrap();
            for i in 0..n {
                let call = Call {
                    entity: "app.Robot".into(),
                    method: "Patch".into(),
                    request: rename(format!("{prefix}-{i:04}")),
                };
                case.behind.handle(Packet::Call { id: id.clone(), call }).unwrap();
            }
            let wrote = case.behind.handle(Packet::Finish { id, commit: true }).unwrap();
            let event: Event = serde_json::from_value(wrote).unwrap();
            assert_eq!(event.changes.len(), n);
            case.broker.publish(event).await.unwrap();
            ends!(format!("{prefix}-{:04}", n - 1));
        }
        case.close().await;
    }
}

/// payday's `TestAStreamIsCountedWithTheCalls` (`cost_test.go`): the limit is
/// one budget for what a caller calls and the streams it opens. A stream is one
/// of it as it opens, whatever it then carries, and past the limit it is refused
/// as a call is.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_is_counted_with_the_calls() {
    // Four at once, and no more for as long as this runs.
    let rate = paydirt_server::Rate { per_second: 0.0001, burst: 4 };
    let broker: Arc<dyn Broker> = Arc::new(Memory::default());
    let mut case = Case::limited(broker, Some(rate)).await;
    let robots = case.robots();
    let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), case.config());

    // One, and what it is sent costs nothing: three rows, written past the
    // server, are three messages on it.
    let mut stream = resources.watch(WatchRequest::default()).await.unwrap();
    case.drains();
    for i in 0..3 {
        let one = case.many(&format!("sent-{i}"), 1);
        case.write("AddMany", one);
        let sent = due("a row", stream.message()).await;
        assert!(sent.expect("the stream goes on").is_some());
    }

    // Two and three, an entity's own Watch being one as well, and a call is the
    // fourth.
    let mut second = resources.watch(WatchRequest::default()).await.unwrap();
    let watched = case.write("Add", json!({"tenant":{"id":STANDARD.encode(case.tenant)},"alias":"watched"}));
    let watch: RobotWatchRequest =
        serde_json::from_value(json!({"filters":[{"ref":{"id":watched["id"]}}]})).unwrap();
    let mut third = robots.watch(watch.clone()).await.unwrap();
    assert!(due("the snapshot", third.message()).await.unwrap().is_some());
    robots.list(RobotListRequest::default()).await.unwrap();

    let refused = |e: ConnectError| {
        assert_eq!(e.code, ErrorCode::ResourceExhausted, "{e:?}");
        assert_ne!(e.message.as_deref(), Some(BEHIND));
    };
    macro_rules! at_open {
        ($opened:expr) => {
            match $opened {
                Err(e) => refused(e),
                Ok(mut s) => refused(due("a refusal", s.message()).await.err().expect("refused as it opens")),
            }
        };
    }
    at_open!(resources.watch(WatchRequest::default()).await);
    at_open!(robots.watch(watch).await);
    refused(robots.list(RobotListRequest::default()).await.err().expect("no call is left"));
    // What was open is.
    assert!(due("the second's row", second.message()).await.unwrap().is_some());
    case.close().await;
}
