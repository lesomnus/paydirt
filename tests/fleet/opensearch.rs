#![cfg(feature = "client")]
//! payday's OpenSearch cases (internal/apptest/cmd/opensearch_test.go): the
//! adapter under this app's whole served stack, against a running OpenSearch
//! -- a request through the router, the store and its queue, the loop that
//! keeps the index, `Fresh`, the adapter, and the cluster. The adapter's own
//! tests hold it to the contract with documents made by hand; what only these
//! say is that what this app generates -- its documents, its queries, its
//! shape -- and what the adapter does meet in an engine.
//!
//! The cluster is the one `PDTEST_OPENSEARCH` names -- payday's
//! `scripts/with-opensearch.sh` starts one, with nori and the security plugin,
//! and signs the tests in as an account narrowed to its own prefix -- and
//! every test passes, said, without it.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ErrorCode, client::ClientConfig};
use fleet::{
    proto::{
        app::{Robot, Tenant},
        payday::{SearchRequest, SearchResponse},
    },
    router,
    services::{app::RobotServiceClient, payday::ResourceServiceClient},
    storage::SEARCH_TABLE,
    transport::{Database, MODEL, POLICIES, SearchLimits},
};
use paydirt::search::{
    Engine, Fresh, IndexState, Indexer, Names, PutOffFor, Queue, QueueCount, Stale, StaleKind,
    contract::corpus,
    named_engine,
    opensearch::{self, Config, OpenSearch},
    shape_of,
};
use paydirt_store::{Call, Scope, Store, search::Source};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// The cluster `PDTEST_OPENSEARCH` names, for one test: its configuration
/// under a prefix of the test's own, every index of which is removed when the
/// test ends.
struct Cluster(Config);

impl Cluster {
    fn new() -> Option<Self> {
        let Some(v) = std::env::var("PDTEST_OPENSEARCH")
            .ok()
            .filter(|v| !v.is_empty())
        else {
            eprintln!(
                "PDTEST_OPENSEARCH names no cluster to search on; payday's scripts/with-opensearch.sh starts one"
            );
            return None;
        };
        let mut u = parse_addr(&v);
        let prefix = std::env::var("PDTEST_OPENSEARCH_PREFIX")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "pdtest".into());
        let mut c = Config {
            index: format!("{prefix}-{:08x}", random()),
            ..Config::default()
        };
        if let Some(p) = std::env::var("PDTEST_OPENSEARCH_CA")
            .ok()
            .filter(|v| !v.is_empty())
        {
            c.ca = std::fs::read_to_string(p).expect("PDTEST_OPENSEARCH_CA names a file");
        }
        if let Some((user, pass)) = u.userinfo.take() {
            c.username = user;
            c.password = pass;
        }
        c.addrs = vec![u.rest];
        Some(Self(c))
    }

    /// The options a deployment writes in `app.json` for this cluster.
    fn options(&self) -> paydirt::search::Options {
        let c = &self.0;
        let Value::Object(o) = json!({
            "addrs": c.addrs, "username": c.username, "password": c.password, "ca": c.ca, "index": c.index,
        }) else {
            unreachable!()
        };
        o
    }

    fn engine(&self, f: impl FnOnce(&mut Config)) -> Arc<dyn Engine> {
        let mut c = self.0.clone();
        f(&mut c);
        Arc::new(OpenSearch::new(c).expect("an engine of the test's cluster"))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let c = self.0.clone();
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let e = OpenSearch::new(c).unwrap();
                if let Err(err) = e.index_remover().unwrap().remove_indexes().await {
                    eprintln!("opensearch: remove the test's indexes: {err}");
                }
            });
        })
        .join();
    }
}

/// An address with an account in it, as `user`, `password` and the rest.
struct Addr {
    userinfo: Option<(String, String)>,
    rest: String,
}

fn parse_addr(v: &str) -> Addr {
    let (scheme, after) = v
        .split_once("://")
        .expect("PDTEST_OPENSEARCH is an address");
    let (userinfo, host) = match after.rsplit_once('@') {
        Some((u, h)) => {
            let (user, pass) = u.split_once(':').unwrap_or((u, ""));
            (Some((user.to_owned(), pass.to_owned())), h)
        }
        None => (None, after),
    };
    Addr {
        userinfo,
        rest: format!("{scheme}://{}", host.trim_end_matches('/')),
    }
}

/// A number no other test of this run is likely to draw.
fn random() -> u32 {
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    n ^ std::process::id().rotate_left(16)
}

fn registered() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| opensearch::register().expect("registered once"));
}

/// A deployment of this app with an engine named, and the index kept for
/// it: search.rs's, with the engine on the cluster.
struct Kept {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    engine: Arc<dyn Engine>,
    index: Indexer,
}

fn kept(engine: Arc<dyn Engine>) -> Kept {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let tenant = paydirt_test::id(1, 300);
    let names = Names::parse(SEARCH_TABLE.expect("the fleet declares a search")).unwrap();
    let source =
        Arc::new(Source::new(fixture.store(MODEL, POLICIES).unwrap(), names.clone()).unwrap());
    let mut index = Indexer::new(source.clone(), source, engine.clone());
    index.shape = shape_of(&names);
    let k = Kept {
        fixture,
        tenant,
        engine,
        index,
    };
    k.store()
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    k
}

/// This app as a deployment that names `engine`, its index made from the
/// rows and the queue drained.
async fn os_app(engine: Arc<dyn Engine>) -> Kept {
    let k = kept(engine);
    k.reindex().await;
    k
}

/// Clients of a server of the app.
struct Served {
    resources:
        ResourceServiceClient<connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>>,
    robots: RobotServiceClient<connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>>,
}

impl Kept {
    fn store(&self) -> Store {
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .with_search(true)
            .unwrap()
    }

    /// A server that asks the engine and indexes what a call wrote with
    /// `fresh` -- or, with none, one that has no engine -- to the caller
    /// `token` of `principals`.
    fn serve_as(&self, fresh: Option<Fresh>, principals: Value, token: &'static str) -> Served {
        self.serve_guarded(fresh, principals, token, None)
    }

    /// [`Kept::serve_as`] with `guard` installed, when there is one.
    fn serve_guarded(
        &self,
        fresh: Option<Fresh>,
        principals: Value,
        token: &'static str,
        guard: Option<paydirt_store::relation::Guard>,
    ) -> Served {
        let mut db = Database::from_store(self.store(), &principals.to_string())
            .unwrap()
            .allow_general_writes(true);
        if let Some(fresh) = fresh {
            db = db.with_search(fresh, SearchLimits::default());
        }
        if let Some(guard) = guard {
            db = db.with_relations(guard);
        }
        let (transport, config) = paydirt_test::client(router(db, "search".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        Served {
            resources: ResourceServiceClient::new(transport.clone(), config.clone()),
            robots: RobotServiceClient::new(transport, config),
        }
    }

    /// A server with the engine, as the tenant's member.
    fn serve(&self, fresh: Option<Fresh>) -> Served {
        self.serve_as(fresh, json!({"member": hex::encode(self.tenant)}), "member")
    }

    fn fresh(&self, wait: Duration) -> Fresh {
        let mut f = Fresh::new(self.index.clone());
        f.wait = wait;
        f
    }

    fn call(&self, scope: &Scope, entity: &str, method: &str, request: Value) -> Value {
        self.store()
            .call(
                scope,
                Call {
                    entity: entity.into(),
                    method: method.into(),
                    request,
                },
            )
            .unwrap()
    }

    /// A robot written as the tenant, beneath the servers.
    fn robot(&self, alias: &str, keeper: &str) -> [u8; 16] {
        let row = self.call(
            &Scope::Tenant(self.tenant.to_vec()),
            "app.Robot",
            "Add",
            json!({"tenant":{"id":STANDARD.encode(self.tenant)},"alias":alias,"keeper":keeper}),
        );
        id_of(&row["id"])
    }

    async fn reindex(&self) {
        self.index.reindex().await.unwrap();
        drain(&self.index).await;
    }

    async fn drain(&self) {
        drain(&self.index).await;
    }

    /// Every line on the queue, due or put off, as payday counts its table.
    fn in_queue(&self) -> usize {
        let q = &self.index.queue;
        let c = q.count(q.now().unwrap()).unwrap();
        c.due + c.put_off + c.waiting + c.waiting_on_fill
    }
}

/// Every line `x` takes, until none is due.
async fn drain(x: &Indexer) {
    let q = &x.queue;
    loop {
        x.pass().await.unwrap();
        if q.due(q.now().unwrap(), 1).unwrap().is_empty() {
            return;
        }
    }
}

/// The queue as a loop whose database clock is `by` ahead reads it.
struct Ahead(Arc<dyn Queue>, i64);
impl Queue for Ahead {
    fn now(&self) -> Result<i64, String> {
        Ok(self.0.now()? + self.1)
    }
    fn due(&self, now: i64, n: usize) -> Result<Vec<Stale>, String> {
        self.0.due(now, n)
    }
    fn of_kind(&self, k: StaleKind) -> Result<Vec<Stale>, String> {
        self.0.of_kind(k)
    }
    fn put_off(&self, ids: &[[u8; 16]], until: i64, why: PutOffFor) -> Result<(), String> {
        self.0.put_off(ids, until, why)
    }
    fn remove(&self, ids: &[[u8; 16]]) -> Result<usize, String> {
        self.0.remove(ids)
    }
    fn count(&self, now: i64) -> Result<QueueCount, String> {
        self.0.count(now)
    }
    fn mark(&self) -> Result<(), String> {
        self.0.mark()
    }
    fn marked(&self) -> Result<Option<i64>, String> {
        self.0.marked()
    }
    fn unmark(&self, at: i64) -> Result<bool, String> {
        self.0.unmark(at)
    }
}

fn id_of(v: &Value) -> [u8; 16] {
    STANDARD
        .decode(v.as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap()
}

async fn search(s: &Served, query: Value) -> Result<SearchResponse, connectrpc::ConnectError> {
    let req: SearchRequest = serde_json::from_value(query).unwrap();
    Ok(s.resources.search(req).await?.into_owned())
}

/// The name of each row a search answered, in its order.
fn names(res: &SearchResponse) -> Vec<String> {
    res.hits
        .iter()
        .map(|h| {
            let any = h.value.as_option().unwrap();
            let bytes = &any.value[..];
            match any.type_url.rsplit('/').next().unwrap() {
                "app.Robot" => Robot::decode_from_slice(bytes).unwrap().alias,
                "app.Tenant" => Tenant::decode_from_slice(bytes).unwrap().alias,
                other => panic!("a hit of {other}"),
            }
        })
        .collect()
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

/// payday's TestOpenSearchFindsWhatACallSavedAtOnce: a deployment names the
/// engine in its configuration, as an operator writes it; its index is made
/// from the rows; a row saved over the wire is found by the search that
/// follows, by its alias and, through nori, by part of its keeper's name --
/// with its line still the loop's to take.
#[tokio::test]
async fn opensearch_finds_what_a_call_saved_at_once() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    registered();
    let engine = named_engine(opensearch::NAME, cluster.options())
        .await
        .unwrap()
        .expect("the engine the configuration names");
    let k = kept(engine);
    let r = k
        .engine
        .reindexer()
        .expect("OpenSearch makes its index again");
    assert!(
        k.engine.tenant_remover().is_some()
            && k.engine.counter().is_some()
            && k.engine.index_remover().is_some(),
        "and has every other ability"
    );
    let st = r.index_state().await.unwrap();
    assert!(
        !st.exists,
        "a deployment that has just named it has no index"
    );
    k.reindex().await;
    let st = r.index_state().await.unwrap();
    assert_eq!(
        st,
        IndexState {
            exists: true,
            shape: k.index.shape.clone(),
            filling: false
        }
    );

    // What is tried is that the call's own write is in the index before the
    // call answers, not how long a deployment is willing to wait for that.
    let s = k.serve(Some(k.fresh(Duration::from_secs(30))));
    s.robots
        .add(
            serde_json::from_value(json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-saved","keeper":"김민수"}))
                .unwrap(),
        )
        .await
        .unwrap();
    let res = search(&s, json!({"query":"zz-saved"})).await.unwrap();
    assert_eq!(names(&res), ["zz-saved"]);
    let res = search(&s, json!({"query":"민수"})).await.unwrap();
    assert_eq!(names(&res), ["zz-saved"], "part of a given name");
    assert_eq!(k.in_queue(), 1, "and its line is the loop's still");
}

/// A way to the cluster that a test can take away and give back, as a
/// cluster that goes down and comes up again is to a process.
struct Proxy {
    target: String,
    port: u16,
    up: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    fn new(target: &str) -> Self {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let p = Self {
            target: target.into(),
            port: l.local_addr().unwrap().port(),
            up: Arc::new(AtomicBool::new(true)),
            conns: Arc::default(),
        };
        p.serve(l);
        p
    }

    fn serve(&self, l: TcpListener) {
        l.set_nonblocking(true).unwrap();
        let (target, up, conns) = (self.target.clone(), self.up.clone(), self.conns.clone());
        std::thread::spawn(move || {
            while up.load(Ordering::SeqCst) {
                let c = match l.accept() {
                    Ok((c, _)) => c,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => return,
                };
                c.set_nonblocking(false).unwrap();
                let Ok(u) = TcpStream::connect(&target) else {
                    continue;
                };
                conns
                    .lock()
                    .unwrap()
                    .extend([c.try_clone().unwrap(), u.try_clone().unwrap()]);
                for (mut from, mut to) in [(c.try_clone().unwrap(), u.try_clone().unwrap()), (u, c)]
                {
                    std::thread::spawn(move || {
                        let mut b = [0; 16 * 1024];
                        while let Ok(n) = from.read(&mut b) {
                            if n == 0 || to.write_all(&b[..n]).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(Shutdown::Both);
                        let _ = from.shutdown(Shutdown::Both);
                    });
                }
            }
        });
    }

    /// Closes the way and every connection on it.
    fn down(&self) {
        self.up.store(false, Ordering::SeqCst);
        for c in self.conns.lock().unwrap().drain(..) {
            let _ = c.shutdown(Shutdown::Both);
        }
        // The listener's thread sees it within its next look.
        std::thread::sleep(Duration::from_millis(50));
    }

    /// Opens it again, on the port it had.
    fn up(&self) {
        self.up.store(true, Ordering::SeqCst);
        self.serve(TcpListener::bind(("127.0.0.1", self.port)).unwrap());
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.down();
    }
}

/// payday's TestOpenSearchDownIsUnavailableAndWritesGoOn: with the cluster
/// gone, a save succeeds and on time, a search is Unavailable, and the loop's
/// pass fails and keeps the line; with it back, the loop takes the line and
/// the row is found. The cluster is taken away by a proxy in front of it
/// rather than stopped: what the process sees is the same, connections that
/// are refused and dropped.
#[tokio::test]
async fn opensearch_down_is_unavailable_and_writes_go_on() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let addr = cluster.0.addrs[0].clone();
    let (scheme, host) = addr.split_once("://").unwrap();
    let p = Proxy::new(host);
    // The cluster's certificate names `localhost`.
    let k = os_app(cluster.engine(|c| c.addrs = vec![format!("{scheme}://localhost:{}", p.port)]))
        .await;
    let s = k.serve(Some(k.fresh(Duration::from_millis(500))));
    p.down();

    let began = Instant::now();
    s.robots
        .add(
            serde_json::from_value(
                json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-down"}),
            )
            .unwrap(),
        )
        .await
        .expect("a save does not wait on the engine");
    assert!(began.elapsed() < Duration::from_secs(5));

    let err = search(&s, json!({"query":"zz-down"})).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{err}");
    assert!(k.index.pass().await.is_err());
    assert_eq!(k.in_queue(), 1, "the line waits");

    p.up();
    // The pass that failed put the line off: drained as the loop is a minute
    // later, not waited for.
    let mut later = k.index.clone();
    later.queue = Arc::new(Ahead(later.queue.clone(), 60_000_000));
    drain(&later).await;
    let res = search(&s, json!({"query":"zz-down"})).await.unwrap();
    assert_eq!(names(&res), ["zz-down"]);
}

/// payday's TestOpenSearchReindexesWithoutInterruption: while the index is
/// made again, every search answers, and answers every row; rows saved
/// meanwhile are in the index that is swapped in. The reindex is a task of its
/// own on a runtime of threads, as a server's loop is: a request holds its
/// SQLite transaction while it asks the cluster, and the reindex's read, which
/// blocks its thread, waits for that request rather than stopping it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opensearch_reindexes_without_interruption() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let k = os_app(cluster.engine(|_| {})).await;
    for i in 0..30 {
        k.robot(&format!("zz-r-{i:02}"), "");
    }
    k.drain().await;
    let r = k.engine.reindexer().unwrap();
    let before = r.index_state().await.unwrap();

    let s = k.serve(Some(k.fresh(Duration::from_secs(2))));
    let prefixed = json!({"query":"zz-r-","limit":100,"match":"SEARCH_MATCH_PREFIX"});
    let stop = AtomicBool::new(false);
    let failures = Mutex::new(Vec::<String>::new());
    let mut searches = 0;
    let searching = async {
        while !stop.load(Ordering::SeqCst) {
            match search(&s, prefixed.clone()).await {
                Err(e) => failures.lock().unwrap().push(e.to_string()),
                Ok(res) if names(&res).len() < 30 => failures
                    .lock()
                    .unwrap()
                    .push(format!("{} rows", names(&res).len())),
                Ok(_) => {}
            }
            searches += 1;
            tokio::task::yield_now().await;
        }
    };
    let writing = async {
        for i in 0..5 {
            let req = serde_json::from_value(
                json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":format!("zz-r-new-{i}")}),
            )
            .unwrap();
            if let Err(e) = s.robots.add(req).await {
                failures.lock().unwrap().push(e.to_string());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let index = k.index.clone();
    let reindexing = async {
        tokio::spawn(async move { index.reindex().await })
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        stop.store(true, Ordering::SeqCst);
    };
    tokio::join!(searching, writing, reindexing);
    assert!(
        failures.lock().unwrap().is_empty(),
        "{:?}",
        failures.lock().unwrap()
    );
    assert!(searches > 0);

    let after = r.index_state().await.unwrap();
    assert_eq!(before, after, "made for the same shape");
    k.drain().await;
    let res = search(&s, prefixed).await.unwrap();
    assert_eq!(names(&res).len(), 35);
}

/// payday's TestOpenSearchForgetsAValueCleared: a keeper's name cleared from a
/// row is not found any more -- the row's document is made again from the
/// row as it is, and its old name is not in it.
#[tokio::test]
async fn opensearch_forgets_a_value_cleared() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let k = os_app(cluster.engine(|_| {})).await;
    let s = k.serve(Some(k.fresh(Duration::from_secs(2))));
    let v = s
        .robots
        .add(
            serde_json::from_value(
                json!({"tenant":{"id":STANDARD.encode(k.tenant)},"alias":"zz-kept","keeper":"Zelda Fitzgerald"}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .into_owned();
    let res = search(&s, json!({"query":"fitzgerald"})).await.unwrap();
    assert_eq!(names(&res), ["zz-kept"]);

    s.robots
        .patch(
            serde_json::from_value(
                json!({"ref":{"id":STANDARD.encode(&v.id)},"keeper":"","dateUpdatedForce":true}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let res = search(&s, json!({"query":"fitzgerald"})).await.unwrap();
    assert!(
        names(&res).is_empty(),
        "the name cleared is not found, at once"
    );
    k.drain().await;
    let res = search(&s, json!({"query":"fitzgerald"})).await.unwrap();
    assert!(names(&res).is_empty(), "nor after the loop");
}

/// payday's TestOpenSearchLiteralModesAreTheSearchWithNoEngine: Exact, Prefix
/// and Contains through the whole stack answer the same rows with the engine
/// as with none, over keepers' names of awkward letters -- Hangul, full-width
/// forms, punctuation, what a query language would read as syntax.
#[tokio::test]
async fn opensearch_literal_modes_are_the_search_with_no_engine() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let k = os_app(cluster.engine(|_| {})).await;
    let (texts, queries) = corpus(3806, 60, 40);
    for (i, v) in texts.iter().enumerate() {
        k.robot(&format!("lit-{i:02}"), v);
    }
    k.drain().await;

    let with = k.serve(Some(k.fresh(Duration::from_secs(2))));
    let without = k.serve(None);
    let mut compared = 0;
    for q in &queries {
        for m in [
            "SEARCH_MATCH_EXACT",
            "SEARCH_MATCH_PREFIX",
            "SEARCH_MATCH_CONTAINS",
        ] {
            let req =
                json!({"query":q,"types":["app.Robot"],"fields":["keeper"],"limit":100,"match":m});
            let a = match search(&with, req.clone()).await {
                Err(e) if e.code == ErrorCode::InvalidArgument => {
                    // A query the server refuses -- white space alone -- is
                    // refused alike either way.
                    let e2 = search(&without, req).await.unwrap_err();
                    assert_eq!(e2.code, ErrorCode::InvalidArgument);
                    continue;
                }
                r => r.unwrap_or_else(|e| panic!("{m} {q:?}: {e}")),
            };
            let n = search(&without, req).await.unwrap();
            assert_eq!(sorted(names(&a)), sorted(names(&n)), "{m} {q:?}");
            compared += 1;
        }
    }
    assert!(compared > 100, "{compared}");
}

/// payday's TestOpenSearchPutsOffARowItCannotHold: a row of more map entries
/// than one OpenSearch document holds (ten thousand), saved between two
/// others. The loop writes the three in one batch, which the adapter refuses
/// whole; tried again a row at a time, the two are indexed and found, the one
/// is put off and counted, and the loop goes on. payday's row is a machine
/// of 10,001 settings; this app has no machine, and its searched map is a
/// tenant's labels, so the three are tenants, searched by a caller of all
/// three.
#[tokio::test]
async fn opensearch_puts_off_a_row_it_cannot_hold() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let k = os_app(cluster.engine(|_| {})).await;
    let many: serde_json::Map<String, Value> = (0..10_001)
        .map(|i| (format!("k{i:05}"), json!("v")))
        .collect();
    let mut tenants = Vec::new();
    for (n, alias, labels) in [
        (301, "zz-held-1", json!({"speed": "fast"})),
        (302, "zz-too-many", Value::Object(many)),
        (303, "zz-held-2", json!({})),
    ] {
        let id = paydirt_test::id(1, n);
        tenants.push(id);
        k.call(
            &Scope::Internal,
            "app.Tenant",
            "Add",
            json!({"id":STANDARD.encode(id),"alias":alias,"labels":labels}),
        );
    }
    assert_eq!(k.index.pass().await.unwrap(), 2, "the two it can hold");
    if let Err(e) = k.index.pass().await {
        assert!(e.contains("has 10001 map entries to search"), "{e}");
    }

    let st = k.index.status().await.unwrap();
    assert_eq!(
        st.behind.put_off, 1,
        "the row the engine cannot hold, put off and counted"
    );
    assert_eq!(st.behind.due, 0);
    assert_eq!(k.in_queue(), 1);

    let every: Vec<String> = std::iter::once(k.tenant)
        .chain(tenants)
        .map(hex::encode)
        .collect();
    let s = k.serve_as(
        Some(k.fresh(Duration::from_secs(2))),
        json!({"traveler": {"tenant": hex::encode(k.tenant), "tenants": every}}),
        "traveler",
    );
    let res = search(
        &s,
        json!({"query":"zz-","types":["app.Tenant"],"limit":10,"match":"SEARCH_MATCH_PREFIX"}),
    )
    .await
    .unwrap();
    assert_eq!(sorted(names(&res)), ["zz-held-1", "zz-held-2"]);
}

/// The engine `0`, and every query it is asked, as it is asked.
struct Recorded(Arc<dyn Engine>, Arc<Mutex<Vec<paydirt::search::Query>>>);

impl Engine for Recorded {
    fn write<'a>(&'a self, ops: &'a [paydirt::search::Op]) -> paydirt::search::Answer<'a, ()> {
        self.0.write(ops)
    }
    fn find<'a>(&'a self, query: &'a paydirt::search::Query) -> paydirt::search::Answer<'a, paydirt::search::Found> {
        self.1.lock().unwrap().push(query.clone());
        self.0.find(query)
    }
    fn tenant_remover(&self) -> Option<&dyn paydirt::search::TenantRemover> {
        self.0.tenant_remover()
    }
    fn reindexer(&self) -> Option<&dyn paydirt::search::Reindexer> {
        self.0.reindexer()
    }
    fn counter(&self) -> Option<&dyn paydirt::search::Counter> {
        self.0.counter()
    }
    fn index_remover(&self) -> Option<&dyn paydirt::search::IndexRemover> {
        self.0.index_remover()
    }
}

/// payday's TestOpenSearchAnswersNoRowItsReadWouldNot: the cluster holds a
/// row of another tenant and a row the relationship engine refuses the
/// caller, both matching; neither is answered, and the engine was asked with
/// the wall and the relations as conditions -- the tenant, and the
/// identifiers the caller may read -- which the adapter's own tests hold to
/// the filters it sends.
#[tokio::test]
async fn opensearch_answers_no_row_its_read_would_not() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let asked = Arc::new(Mutex::new(Vec::new()));
    let k = os_app(Arc::new(Recorded(cluster.engine(|_| {}), asked.clone()))).await;
    let other = paydirt_test::id(1, 301);
    k.store()
        .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(other),"alias":"other"}))])
        .unwrap();
    let mine = k.robot("zk-mine", "");
    let theirs = id_of(&k.call(
        &Scope::Tenant(other.to_vec()),
        "app.Robot",
        "Add",
        json!({"tenant":{"id":STANDARD.encode(other)},"alias":"zk-theirs"}),
    )["id"]);
    let refused = k.robot("zk-refused", "");
    let rels = paydirt_test::relation::Engine::new();
    rels.exist(&[k.tenant, other, mine, theirs, refused]).refuse(&[refused]);
    let o = paydirt_store::relation::Options {
        entities: vec!["*.*".into()],
        ..Default::default()
    };
    let guard = fleet::transport::relations(rels.arc(), o).unwrap();
    k.drain().await;
    let s = k.serve_guarded(
        Some(k.fresh(Duration::from_secs(2))),
        json!({"member": hex::encode(k.tenant)}),
        "member",
        Some(guard),
    );
    asked.lock().unwrap().clear();
    let res = search(&s, json!({"query":"zk","types":["app.Robot"]})).await.unwrap();
    assert_eq!(names(&res), ["zk-mine"]);
    assert!(!res.more);
    let asked = asked.lock().unwrap().clone();
    assert!(!asked.is_empty());
    for q in asked {
        assert_eq!(q.kinds.len(), 1);
        assert_eq!(q.kinds[0].tenants, paydirt::search::Set::only([k.tenant]), "the wall, as a condition");
        let readable = &q.kinds[0].readable;
        assert!(!readable.all && readable.has(&mine), "the relations, as a condition");
        assert!(!readable.has(&refused));
    }
}
