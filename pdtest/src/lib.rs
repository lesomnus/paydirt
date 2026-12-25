//! Reusable fixtures for testing an application's normal RPC router in-process.
pub mod covered;
pub mod oidc;
pub mod relation;
use connectrpc::{
    ConnectError, ConnectRpcService, ErrorCode, Router,
    client::{ClientConfig, ServiceTransport},
};
use paydirt_store::{Inputs, Store};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

pub fn clock() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(981173106, 0).unwrap()
}
/// Stable UUIDv8 test identifier. The counter is local to the fixture.
pub fn id(domain: u8, counter: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..6].copy_from_slice(&clock().timestamp_millis().to_be_bytes()[2..]);
    let n = counter.to_be_bytes();
    bytes[6] = 0x80 | (n[0] & 15);
    bytes[7] = n[1];
    bytes[8] = 0x80 | (n[0] >> 4);
    bytes[9] = domain;
    bytes[10..].copy_from_slice(&n[2..]);
    bytes
}
/// Each fixture owns a temporary SQLite database and an independent ID sequence.
/// Reopening its store preserves both rows and the next identifier.
pub struct Fixture {
    dir: tempfile::TempDir,
    sequence: Arc<AtomicU64>,
    /// The table of the app's access record, once a store was opened.
    accesses: std::sync::OnceLock<String>,
}
impl Fixture {
    pub fn new() -> std::io::Result<Self> {
        Ok(Self {
            dir: tempfile::tempdir()?,
            sequence: Default::default(),
            accesses: Default::default(),
        })
    }
    pub fn store(&self, model: &str, policies: &str) -> paydirt_store::Result<Store> {
        let path = self.dir.path().join("app.sqlite3");
        let sequence = self.sequence.clone();
        if let Some(table) = accesses(model, policies) {
            let _ = self.accesses.set(table);
        }
        Ok(Store::open(
            path.to_str()
                .ok_or_else(|| paydirt_store::Fault::invalid("database path is not UTF-8"))?,
            model,
            policies,
        )?
        .with_inputs(Inputs::new(clock, move |domain| {
            id(domain, sequence.fetch_add(1, Ordering::Relaxed) + 1)
        })))
    }
}
/// The table `model` keeps the access record in, which `policies` says is one.
fn accesses(model: &str, policies: &str) -> Option<String> {
    let model = paydirt_store::paydirt_model::Model::parse(model.as_bytes()).ok()?;
    let policies: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(policies).ok()?;
    let (name, _) = policies
        .iter()
        .find(|(_, p)| p["entity"]["own"] == "OWN_ACCESS")?;
    Some(model.entity(name).ok()?.table())
}
impl Fixture {
    /// How many rows the fixture's database holds, of every table but the
    /// access record's: what a call that wrote nothing leaves as it was. A
    /// server writes who read what on a timer of its own, so those rows are of
    /// the calls before this one, and come whenever it is due.
    pub fn rows(&self) -> usize {
        use diesel::{Connection, RunQueryDsl, sql_types::BigInt, sql_types::Text};
        #[derive(diesel::QueryableByName)]
        struct Name {
            #[diesel(sql_type = Text)]
            name: String,
        }
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = BigInt)]
            n: i64,
        }
        let path = self.dir.path().join("app.sqlite3");
        let mut c = diesel::SqliteConnection::establish(path.to_str().expect("UTF-8 path"))
            .expect("the fixture's database");
        let tables: Vec<Name> = diesel::sql_query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
        .load(&mut c)
        .expect("the fixture's tables");
        let left_out = self.accesses.get();
        tables
            .iter()
            .filter(|t| Some(&t.name) != left_out)
            .map(|t| {
                let q = format!(
                    "SELECT COUNT(*) AS n FROM \"{}\"",
                    t.name.replace('"', "\"\"")
                );
                diesel::sql_query(q)
                    .get_result::<Count>(&mut c)
                    .expect("a count")
                    .n as usize
            })
            .sum()
    }
    /// Runs `sql` on the fixture's database behind the store's back: what a
    /// test breaks to see the server answer a failure of its own.
    pub fn execute(&self, sql: &str) {
        use diesel::{Connection, connection::SimpleConnection};
        let path = self.dir.path().join("app.sqlite3");
        diesel::SqliteConnection::establish(path.to_str().expect("UTF-8 path"))
            .expect("the fixture's database")
            .batch_execute(sql)
            .expect("the fixture's statement");
    }

    /// Where the fixture's database is: what the store opens, and what an
    /// app that connects to the same database is given.
    pub fn url(&self) -> String {
        let path = self.dir.path().join("app.sqlite3");
        path.to_str().expect("UTF-8 path").to_owned()
    }

    /// How many rows `table` of the fixture's database holds, read behind
    /// the store's back, and `None` when there is no such table.
    pub fn count(&self, table: &str) -> Option<i64> {
        use diesel::{Connection, QueryableByName, RunQueryDsl, sql_types::BigInt};
        #[derive(QueryableByName)]
        struct Count {
            #[diesel(sql_type = BigInt)]
            n: i64,
        }
        let mut db =
            diesel::SqliteConnection::establish(&self.url()).expect("the fixture's database");
        diesel::sql_query(format!("SELECT count(*) AS n FROM {table}"))
            .get_result::<Count>(&mut db)
            .ok()
            .map(|c| c.n)
    }
}
pub fn client(router: Router) -> (ServiceTransport<ConnectRpcService>, ClientConfig) {
    (
        ServiceTransport::new(ConnectRpcService::new(router)),
        ClientConfig::new("http://app.test".parse().unwrap()),
    )
}
/// What `router` answers a POST to `path` of `body` as it is, with
/// `headers`: a request no generated client makes, such as one carrying a
/// field its message does not have. The status, and the body's first frame
/// -- all of it for a unary call; for a stream, its first message or the end
/// it ended with.
pub async fn raw(
    router: Router,
    path: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (http::StatusCode, Vec<u8>) {
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let mut r = http::Request::builder()
        .method("POST")
        .uri(format!("http://app.test{path}"));
    for (k, v) in headers {
        r = r.header(*k, *v);
    }
    let r = r
        .body(http_body_util::Full::new(bytes::Bytes::from(body)))
        .expect("a request");
    let res = ConnectRpcService::new(router)
        .oneshot(r)
        .await
        .unwrap_or_else(|e| panic!("the router: {e:?}"));
    let (parts, mut body) = res.into_parts();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.expect("a frame of the body").into_data() {
            return (parts.status, data.to_vec());
        }
    }
    (parts.status, Vec::new())
}
#[track_caller]
pub fn assert_code<T>(result: Result<T, ConnectError>, expected: ErrorCode) {
    match result {
        Err(error) => assert_eq!(error.code, expected, "{error}"),
        Ok(_) => panic!("expected {expected:?}, call succeeded"),
    }
}
