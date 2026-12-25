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
        app::{RobotAddManyRequest, StreamNumber, RobotListRequest, RobotWatchRequest, RobotWatchResponse},
        payday::{SearchRequest, WatchEvent, WatchRequest},
    },
    services::{app::RobotServiceClient, payday::ResourceServiceClient},
    transport::{Database, MODEL, POLICIES},
};
use paydirt::refusal::{Reason, reason_of, retry_after};
use paydirt::watch::{Broker, Event, Memory, nats::Nats, postgres::Postgres};
use paydirt_store::{Call, Frame, MOST_ITEMS, Packet, Store, outbox};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};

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
        Self::serving(broker, fleet::PUBLIC, |db| db).await
    }
    /// One whose server is `serves` of it, and serves `public` to nobody.
    async fn serving(
        broker: Arc<dyn Broker>,
        public: &'static [&'static str],
        serves: impl FnOnce(Database) -> Database,
    ) -> Self {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let tenant = paydirt_test::id(1, 700);
        let hex: String = tenant.iter().map(|b| format!("{b:02x}")).collect();
        let mut behind = Self::store(&fixture);
        behind
            .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))])
            .unwrap();
        let db = Database::from_store(Self::store(&fixture), &json!({"member": hex}).to_string())
            .unwrap()
            .allow_general_writes(true)
            .with_broker(Some(broker.clone()));
        let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let app = fleet::serve_public(serves(db), "streams".into(), public).0;
        let server = tokio::spawn(async move {
            let _ = server.serve(app).await;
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
        self.write_of("app.Robot", method, request)
    }
    fn write_of(&mut self, entity: &str, method: &str, request: Value) -> Value {
        let call = Call { entity: entity.into(), method: method.into(), request };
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
    let mut case = Case::serving(broker, fleet::PUBLIC, |db| db.with_rate(paydirt_server::Limiter::new(rate).unwrap())).await;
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
        assert_eq!(reason_of(&e), Some(Reason::RateLimited), "{e:?}");
        assert!(retry_after(&e).is_some_and(|d| !d.is_zero()), "with how long to wait: {e:?}");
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

/// payday's `TestATypeRefusedIsLeftOutAndNotTheEndOfTheStream`
/// (`resource_callers_test.go`): a type whose reads the policy refuses, in any
/// code that means it, is not sent and does not end the stream, and a search of
/// every type answers without it. A policy that could not answer ends the one
/// and fails the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_type_refused_is_left_out_and_not_the_end_of_the_stream() {
    for (code, refusal) in [
        (ErrorCode::PermissionDenied, true),
        (ErrorCode::NotFound, true),
        (ErrorCode::FailedPrecondition, true),
        (ErrorCode::InvalidArgument, true),
        (ErrorCode::Unimplemented, true),
        (ErrorCode::Unavailable, false),
    ] {
        let mut case = Case::serving(Arc::new(Memory::default()), fleet::PUBLIC, |db| {
            db.with_tenant_policy(move |_, action| match action {
                "/shared.ThingService/Get" | "/shared.ThingService/List" => Err(ConnectError::new(code, "no")),
                _ => Ok(None),
            })
        })
        .await;
        let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), case.config());
        let mut stream = resources.watch(WatchRequest::default()).await.unwrap();
        case.write_of("shared.Thing", "Add", json!({"alias":"left-out"}));
        let robot = case.many("left-in", 1);
        case.write("AddMany", robot);
        case.drains();

        let sent = due("the robot", stream.message()).await.map(|m| m.expect("the stream goes on").to_owned_message());
        let search: SearchRequest = serde_json::from_value(json!({"query":"left"})).unwrap();
        let found = resources.search(search).await.map(|r| r.into_owned());
        if !refusal {
            assert_eq!(sent.expect_err("nobody could say").code, code);
            found.expect_err("nobody could say");
        } else {
            let event: WatchEvent = sent.unwrap_or_else(|e| panic!("{code:?}: the stream ended: {e:?}"));
            let value = event.value.as_option().expect("a row");
            assert!(value.type_url.ends_with("/app.Robot"), "{code:?}: sent what was refused: {}", value.type_url);
            let found = found.unwrap_or_else(|e| panic!("{code:?}: the search failed: {e:?}"));
            assert_eq!(found.hits.len(), 1, "{code:?}: {found:?}");
        }
        case.close().await;
    }
}

/// An identity store that answers for any token, is away, or knows none.
#[derive(Clone, Copy, PartialEq)]
enum Says {
    Knows,
    Away,
    Forgot,
}
struct Identities {
    url: String,
    now: Arc<std::sync::Mutex<Says>>,
    /// How many times it was asked.
    asked: Arc<AtomicUsize>,
}
impl Identities {
    async fn new() -> Self {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let now = Arc::new(std::sync::Mutex::new(Says::Knows));
        let store = now.clone();
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = listener.accept().await {
                let (store, count) = (store.clone(), count.clone());
                tokio::spawn(async move {
                    // One request, whose body is a JSON object of one line.
                    let mut asked = Vec::new();
                    while !asked.ends_with(b"}") {
                        if c.read_buf(&mut asked).await.unwrap_or(0) == 0 {
                            return;
                        }
                    }
                    count.fetch_add(1, Ordering::SeqCst);
                    let (status, body) = match *store.lock().unwrap() {
                        Says::Knows => (
                            "200 OK",
                            json!({"tenant":"fleet","alias":"badge","grant":{"anyTenant":true,"anySet":true,"anyAction":true}}),
                        ),
                        Says::Away => ("503 Service Unavailable", json!({"code":"unavailable"})),
                        Says::Forgot => ("404 Not Found", json!({"code":"not_found"})),
                    };
                    let body = body.to_string();
                    let head = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    let _ = c.write_all((head + &body).as_bytes()).await;
                });
            }
        });
        Self { url, now, asked }
    }
    fn are(&self, v: Says) {
        *self.now.lock().unwrap() = v;
    }
    /// A server whose callers this store knows, and that signs them in, asking
    /// about an open stream's `recheck` often where it is said.
    async fn serving(&self, public: &'static [&'static str], recheck: Option<Duration>) -> Case {
        let device = paydirt_test::id(2, 701);
        let config: paydirt_server::authentication::Config = serde_json::from_value(json!({
            // Any variable that is set: the store here asks for none.
            "introspection":{"url":self.url,"bearer_env":"CARGO_MANIFEST_DIR"},
            "bindings":{"remote:fleet/badge":{"tenant":hex(&paydirt_test::id(1, 700)),"actor":hex(&device)}},
            "sessions":true,
        }))
        .unwrap();
        let mut case = Case::serving(Arc::new(Memory::default()), public, |db| {
            let db = db.with_authentication(config).unwrap();
            match recheck {
                Some(every) => db.with_recheck(every).unwrap(),
                None => db,
            }
        }).await;
        let tenant = json!({"id":STANDARD.encode(case.tenant)});
        case.write_of("app.Holder", "Add", json!({"id":STANDARD.encode(device),"tenant":tenant,"alias":"device"}));
        // What is on the queue from here on is what a case writes.
        let queued: Vec<_> = case.behind.queued_events(10).unwrap().into_iter().map(|v| v.id).collect();
        case.behind.acknowledge_events(&queued).unwrap();
        case
    }
}
fn hex(id: &[u8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

/// Longer than a few of the times an open stream's caller is asked about.
const A_WHILE: Duration = Duration::from_millis(600);

fn badge(case: &Case) -> ClientConfig {
    ClientConfig::new(case.endpoint.parse().unwrap())
        .with_default_header("authorization", http::HeaderValue::from_static("Bearer badge"))
}
/// The badge's holder, by the cookie of a session of its own.
async fn signed_in(case: &Case) -> ClientConfig {
    let robots = RobotServiceClient::new(HttpClient::plaintext_http2_only(), badge(case));
    let login = robots.login(StreamNumber { value: 60, ..Default::default() }).await.unwrap();
    let cookie = login.headers().get("set-cookie").unwrap().to_str().unwrap().split(';').next().unwrap().to_owned();
    ClientConfig::new(case.endpoint.parse().unwrap())
        .with_default_header("cookie", http::HeaderValue::from_str(&cookie).unwrap())
}
macro_rules! goes_on {
    ($stream:expr) => {
        if let Ok(v) = tokio::time::timeout(A_WHILE, $stream.message()).await {
            panic!("a stream whose caller may have it said something: {:?}", v.map(|_| ()));
        }
    };
}
macro_rules! ends {
    ($stream:expr) => {
        let e = due("the end", $stream.message()).await.err().expect("the stream outlived its session");
        assert_eq!(e.code, ErrorCode::Unauthenticated, "{e:?}");
    };
}

/// payday's `TestAWatchEndsWithTheSessionItWasOpenedWith` (`recheck_test.go`),
/// on an entity's own Watch and on the resource stream, on each of which nothing
/// is said meanwhile: one that is open goes on being served, and ends once its
/// session is revoked, however long the interval is: the sessions are this
/// server's own. One of a method anybody may call goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_ends_with_the_session_it_was_opened_with() {
    const PUBLIC: &[&str] = &["/payday.ResourceService/Watch", "/shared.ThingService/Get"];
    let store = Identities::new().await;
    for public in [fleet::PUBLIC, PUBLIC] {
        let mut case = store.serving(public, None).await;
        let session = signed_in(&case).await;
        let robots = RobotServiceClient::new(HttpClient::plaintext_http2_only(), session.clone());
        let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), session);

        let robot = case.write("Add", json!({"tenant":{"id":STANDARD.encode(case.tenant)},"alias":"arm-01"}));
        let watch: RobotWatchRequest =
            serde_json::from_value(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap();
        let mut rows = robots.watch(watch).await.unwrap();
        assert!(due("the snapshot", rows.message()).await.unwrap().is_some());
        let mut events = resources.watch(WatchRequest::default()).await.unwrap();

        goes_on!(rows);
        goes_on!(events);
        robots.logout(StreamNumber::default()).await.unwrap();
        ends!(rows);
        if public == PUBLIC {
            goes_on!(events);
        } else {
            ends!(events);
        }
        case.close().await;
    }
}

/// The same of whoever the session is of: a new call would be refused once its
/// holder is erased, and a stream with nothing to say ends the next time it is
/// asked about.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_ends_with_the_holder_it_was_opened_by() {
    let store = Identities::new().await;
    let mut case = store.serving(fleet::PUBLIC, Some(EVERY)).await;
    let session = signed_in(&case).await;
    let robots = RobotServiceClient::new(HttpClient::plaintext_http2_only(), session.clone());
    let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), session);
    let robot = case.write("Add", json!({"tenant":{"id":STANDARD.encode(case.tenant)},"alias":"arm-01"}));
    let watch: RobotWatchRequest = serde_json::from_value(json!({"filters":[{"ref":{"id":robot["id"]}}]})).unwrap();
    let mut rows = robots.watch(watch).await.unwrap();
    assert!(due("the snapshot", rows.message()).await.unwrap().is_some());
    let mut events = resources.watch(WatchRequest::default()).await.unwrap();
    goes_on!(rows);
    goes_on!(events);
    // Past the server, whose broker hears nothing of it.
    case.write_of("app.Holder", "Erase", json!({"id":STANDARD.encode(paydirt_test::id(2, 701))}));
    ends!(rows);
    ends!(events);
    case.close().await;
}

/// The same of a credential another server knows (payday's `gate.Recheck`):
/// that server being away ends no stream, and what happens meanwhile is still
/// sent; its saying that there is no such token does. It is asked at the
/// interval and no oftener.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_could_not_be_asked_ends_no_stream() {
    let store = Identities::new().await;
    let case = store.serving(fleet::PUBLIC, None).await;
    let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), badge(&case));
    let mut stream = resources.watch(WatchRequest::default()).await.unwrap();
    goes_on!(stream);
    assert_eq!(store.asked.load(Ordering::SeqCst), 1, "asked as the stream opened, and not within the minute");
    case.close().await;

    let mut case = store.serving(fleet::PUBLIC, Some(EVERY)).await;
    let resources = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), badge(&case));
    let mut stream = resources.watch(WatchRequest::default()).await.unwrap();
    store.are(Says::Away);
    let asked = store.asked.load(Ordering::SeqCst);
    tokio::time::sleep(A_WHILE).await;
    assert!(store.asked.load(Ordering::SeqCst) > asked, "nobody was asked");
    let robot = case.many("meanwhile", 1);
    case.write("AddMany", robot);
    case.drains();
    let sent = due("a row", stream.message()).await.unwrap_or_else(|e| panic!("an outage ended the stream: {e:?}"));
    assert!(sent.is_some());

    store.are(Says::Forgot);
    let e = due("the end", stream.message()).await.err().expect("the stream outlived its token");
    assert_eq!(e.code, ErrorCode::Unauthenticated, "{e:?}");
    assert_eq!(reason_of(&e), Some(Reason::UnknownToken), "{e:?}");
    case.close().await;
}

/// Reads as whoever `reader` holds, as a delegation does that is taken away.
struct Delegated(Arc<std::sync::Mutex<Option<[u8; 16]>>>);
impl paydirt_store::notify::Policy for Delegated {
    fn resolve(
        &self,
        _: &mut paydirt_store::notify::Rows<'_, '_>,
        frame: &Frame,
        _: &[u8],
        _: &str,
        _: &Value,
    ) -> paydirt_store::Result<(Vec<u8>, paydirt_store::TopicGrants)> {
        let reader = *self.0.lock().unwrap();
        Ok((reader.map(Vec::from).unwrap_or_default(), frame.topics.clone()))
    }
}
/// A broker that ends what it was asked for, saying nothing, when told to.
#[derive(Default)]
struct Ends(Memory, Arc<tokio::sync::Notify>);
impl Broker for Ends {
    fn subscribe(
        &self,
        interest: paydirt::watch::Interest,
    ) -> futures_util::future::BoxFuture<'_, paydirt::watch::Result<paydirt::watch::Subscription>> {
        use futures_util::StreamExt as _;
        Box::pin(async move {
            let told = self.1.clone();
            Ok(self.0.subscribe(interest).await?.take_until(async move { told.notified().await }).boxed())
        })
    }
    fn publish(&self, event: Event) -> futures_util::future::BoxFuture<'_, paydirt::watch::Result<()>> {
        self.0.publish(event)
    }
}

/// payday's `reauthorize` and the end of `Listen` (`notify/listen.go`): the
/// reader a stream began with is its reader, and one resolved to another, or
/// to none, ends it PermissionDenied with nothing of the other's told; a
/// broker that ends the subscription ends it as one that fell behind, whether
/// or not it says why.
#[tokio::test(flavor = "multi_thread")]
async fn a_listen_ends_with_its_reader_and_with_its_broker() {
    use fleet::{proto::app::{NotificationListenRequest, NotificationListenResponse}, services::app::NotificationServiceClient};
    let readers = [paydirt_test::id(2, 801), paydirt_test::id(2, 802)];
    let tenant = paydirt_test::id(1, 800);
    let request = || -> NotificationListenRequest {
        serde_json::from_value(json!({"tenantId":STANDARD.encode(tenant),"topics":[{"name":"jobs"}]})).unwrap()
    };
    let mut wrong = Vec::new();
    for case in ["another reader", "no reader", "lost", "ended"] {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let reader = Arc::new(std::sync::Mutex::new(Some(readers[0])));
        let mut store = Case::store(&fixture).with_notification_policy(Delegated(reader.clone()));
        store.seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))]).unwrap();
        let hex = |id: [u8; 16]| id.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let member = json!({"member":{"tenant":hex(tenant),"actor":hex(readers[0]),"topics":{"read":["n:jobs"]}}});
        let ends = Arc::new(Ends::default());
        let db = Database::from_store(store, &member.to_string()).unwrap().with_broker(Some(ends.clone()));
        let (transport, config) = paydirt_test::client(fleet::router(db, "listen".into()));
        let config: ClientConfig = config.with_default_header("authorization", http::HeaderValue::from_static("Bearer member"));
        let inbox = NotificationServiceClient::new(transport, config);
        let mut stream = inbox.listen(request()).await.unwrap();
        let first: NotificationListenResponse = due("ready", stream.message()).await.unwrap().unwrap().to_owned_message();
        assert_eq!(serde_json::to_value(first).unwrap()["ready"]["readerId"], STANDARD.encode(readers[0]), "{case}");
        let (code, reason) = match case {
            "another reader" => {
                *reader.lock().unwrap() = Some(readers[1]);
                (ErrorCode::PermissionDenied, None)
            }
            "no reader" => {
                *reader.lock().unwrap() = None;
                (ErrorCode::PermissionDenied, None)
            }
            "lost" => {
                // More than waits for one, at once, as a broker cuts it off.
                let change = paydirt::watch::Change { by: "/x/y".into(), ..Default::default() };
                let event = Event { changes: vec![change; paydirt::watch::BACKLOG], ..Default::default() };
                for _ in 0..100 {
                    ends.0.publish(event.clone()).await.unwrap();
                }
                (ErrorCode::ResourceExhausted, Some(Reason::FellBehind))
            }
            _ => {
                ends.1.notify_one();
                (ErrorCode::ResourceExhausted, Some(Reason::FellBehind))
            }
        };
        match tokio::time::timeout(Duration::from_secs(10), stream.message()).await {
            Err(_) => wrong.push(format!("{case}: the stream went on")),
            Ok(Ok(v)) => wrong.push(format!("{case}: was sent {:?}", v.map(|v| v.to_owned_message()))),
            Ok(Err(e)) if (e.code, reason_of(&e)) != (code, reason) => wrong.push(format!("{case}: {e:?}")),
            Ok(Err(_)) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Reads as the caller until it is told what to fail with.
struct Fails(Arc<std::sync::Mutex<Option<paydirt_store::Fault>>>);
impl paydirt_store::notify::Policy for Fails {
    fn resolve(
        &self,
        _: &mut paydirt_store::notify::Rows<'_, '_>,
        frame: &Frame,
        _: &[u8],
        _: &str,
        _: &Value,
    ) -> paydirt_store::Result<(Vec<u8>, paydirt_store::TopicGrants)> {
        match self.0.lock().unwrap().clone() {
            Some(e) => Err(e),
            None => Ok((frame.actor.clone().unwrap_or_default(), frame.topics.clone())),
        }
    }
}

/// payday's TestListenPreservesOperationalPolicyErrors
/// (`notify/binder_test.go`): a policy that could not answer ends the `Listen`
/// with what it failed with, and not as a refusal, and nothing is told first.
/// payday asks for the reader and the topics apart; here one answer is both.
/// And its TestListenReportsBacklogAndDisabledBroker: a `Listen` of a
/// deployment with no broker is told so as it opens.
#[tokio::test(flavor = "multi_thread")]
async fn a_listen_ends_with_what_its_policy_failed_with() {
    use fleet::{proto::app::NotificationListenRequest, services::app::NotificationServiceClient};
    use paydirt_store::Fault;
    let tenant = paydirt_test::id(1, 800);
    let reader = paydirt_test::id(2, 801);
    let hex = |id: [u8; 16]| id.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let member = json!({"member":{"tenant":hex(tenant),"actor":hex(reader),"topics":{"read":["n:jobs"]}}}).to_string();
    let request = || -> NotificationListenRequest {
        serde_json::from_value(json!({"tenantId":STANDARD.encode(tenant),"topics":[{"name":"jobs"}]})).unwrap()
    };
    let inbox = |fault: Arc<std::sync::Mutex<Option<Fault>>>, broker: Option<Arc<dyn Broker>>| {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let mut store = Case::store(&fixture).with_notification_policy(Fails(fault));
        store.seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"}))]).unwrap();
        let db = Database::from_store(store, &member).unwrap().with_broker(broker);
        let (transport, config) = paydirt_test::client(fleet::router(db, "listen".into()));
        let config: ClientConfig = config.with_default_header("authorization", http::HeaderValue::from_static("Bearer member"));
        (NotificationServiceClient::new(transport, config), fixture)
    };
    let mut wrong = Vec::new();
    for (fault, code) in [
        (Fault::unavailable("policy dependency failed"), ErrorCode::Unavailable),
        (Fault::internal("policy dependency failed"), ErrorCode::Internal),
        (Fault::deadline("policy dependency failed"), ErrorCode::DeadlineExceeded),
    ] {
        let fails = Arc::new(std::sync::Mutex::new(None));
        let (inbox, _fixture) = inbox(fails.clone(), Some(Arc::new(Memory::default())));
        let mut stream = inbox.listen(request()).await.unwrap();
        assert!(due("ready", stream.message()).await.unwrap().is_some());
        *fails.lock().unwrap() = Some(fault);
        match due("the end", stream.message()).await {
            Ok(v) => wrong.push(format!("{code:?}: was sent {:?}", v.map(|v| v.to_owned_message()))),
            Err(e) if e.code != code => wrong.push(format!("{code:?}: {e:?}")),
            Err(_) => {}
        }
    }
    let (inbox, _fixture) = inbox(Default::default(), None);
    let e = match inbox.listen(request()).await {
        Ok(mut s) => due("the refusal", s.message()).await.err().expect("a stream of nothing opened"),
        Err(e) => e,
    };
    if (e.code, reason_of(&e)) != (ErrorCode::Unimplemented, Some(Reason::NoBroker)) {
        wrong.push(format!("no broker: {e:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// payday's TestBacklogIsAnError, TestDisabledBroker and
/// TestATooLargeFilterIsRefusedWhateverItIsWrittenIn of `ResourceService.Watch`
/// (`resource/resource_test.go`): one that fell behind is told so, with no time
/// to wait since a fresh one may be opened at once; a deployment with no broker
/// says that there is nothing to watch; and a filter over 16 KiB is refused
/// before it is read, a blank one too.
#[tokio::test(flavor = "multi_thread")]
async fn a_resource_stream_says_why_it_ends_or_never_opened() {
    let watch = |case: &Case, request: WatchRequest| {
        let client = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), case.config());
        async move {
            match client.watch(request).await {
                Ok(mut s) => match due("the first answer", s.message()).await {
                    Ok(v) => panic!("sent {:?}", v.map(|v| v.to_owned_message())),
                    Err(e) => e,
                },
                Err(e) => e,
            }
        }
    };

    let ends = Arc::new(Ends::default());
    let case = Case::new(ends.clone()).await;
    let client = ResourceServiceClient::new(HttpClient::plaintext_http2_only(), case.config());
    let mut stream = client.watch(WatchRequest::default()).await.unwrap();
    // As many as may wait for one, and then more before it has taken them. The
    // stream may be quick enough to take them between, so again until it is not.
    let change = paydirt::watch::Change { by: "/x/y".into(), ..Default::default() };
    let whole = Event { changes: vec![change.clone(); paydirt::watch::BACKLOG], ..Default::default() };
    let more = Event { changes: vec![change], ..Default::default() };
    let floods = async {
        loop {
            for event in [&whole, &more, &more] {
                ends.0.publish(event.clone()).await.unwrap();
            }
            tokio::task::yield_now().await;
        }
    };
    let ended = due("the end", async {
        tokio::select! { e = stream.message() => e.map(|v| v.map(|v| v.to_owned_message())), () = floods => unreachable!() }
    });
    let e = ended.await.err().expect("a stream that fell behind went on");
    assert_eq!((e.code, reason_of(&e)), (ErrorCode::ResourceExhausted, Some(Reason::FellBehind)), "{e:?}");
    assert_eq!(retry_after(&e), None, "a fresh stream may be opened at once");

    let blank = WatchRequest { filter: " ".repeat((16 << 10) + 1), ..Default::default() };
    let e = watch(&case, blank).await;
    assert_eq!(e.code, ErrorCode::InvalidArgument, "{e:?}");
    assert!(e.message.as_deref().unwrap_or_default().contains("16 KiB"), "{e:?}");
    case.close().await;

    let case = Case::serving(Arc::new(Memory::default()), fleet::PUBLIC, |db| db.with_broker(None)).await;
    let e = watch(&case, WatchRequest::default()).await;
    assert_eq!((e.code, reason_of(&e)), (ErrorCode::Unimplemented, Some(Reason::NoBroker)), "{e:?}");
    case.close().await;
}
