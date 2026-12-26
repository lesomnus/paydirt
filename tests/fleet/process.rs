#![cfg(all(feature = "client", unix))]
//! The app as a process: what `migrate` needs, what it does not start without,
//! what answers a prober and a tool that asks what is served, and what a stop
//! does to a call and to a Watch. payday's `internal/apptest/cmd/migrate_test.go`,
//! `serve_test.go`, `reflection_test.go` and `stop_test.go`.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use fleet::transport::{MODEL, POLICIES};
use paydirt_store::{Call, Packet, Scope, Store};
use paydirt_test::oidc::{Browser, Client, Issuer};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

/// The tenant whose token is `mine`, and the same as its rows hold it.
const TENANT: &str = "a1000000000080008001000000000001";
/// How long the server says it takes over what is open: its grace, and the
/// access record's last write. The rest is what a busy machine is given.
const LIMIT: Duration = Duration::from_secs(5 + 2 + 3);

fn port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}
fn app(dir: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
    c.current_dir(dir)
        .env("DATABASE_URL", dir.join("app.sqlite3"))
        .env_remove("PAYDIRT_LISTEN")
        .env_remove("PAYDIRT_PRINCIPALS")
        .stdin(Stdio::null());
    c
}
fn done(out: Output) -> String {
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{}: {said}", out.status);
    said
}

/// A directory of its own, gone with it.
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let at = std::env::temp_dir().join(format!("fleet-process-{}-{n}", std::process::id()));
        std::fs::create_dir(&at).unwrap();
        Self(at)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Served {
    dir: Dir,
    child: Child,
    main: String,
    web: String,
}
impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
/// The app, serving on both of its listeners, with a tenant in it.
fn served(serving: Value) -> Served {
    served_as(serving, |_| json!({}), |c| {
        c.env("PAYDIRT_PRINCIPALS", json!({"mine": TENANT}).to_string());
    })
}
/// [served], with what `more` adds to `app.json`, told where it listens, and the
/// environment `callers` gives it.
fn served_as(serving: Value, more: impl FnOnce(&str) -> Value, callers: impl FnOnce(&mut Command)) -> Served {
    let dir = Dir::new();
    let (main, web) = (format!("127.0.0.1:{}", port()), format!("127.0.0.1:{}", port()));
    let mut serving = serving;
    serving["web"] = json!({"listen": web, "origins": ["https://portal.test"]});
    let mut config = json!({
        "listen": main, "service_name": "process", "watch": {"broker": "memory"},
        "allow_general_writes": true, "assets": {"database": true}, "serving": serving,
    });
    config.as_object_mut().unwrap().extend(more(&main).as_object().unwrap().clone());
    std::fs::write(dir.path().join("app.json"), config.to_string()).unwrap();
    let id = STANDARD.encode(paydirt::parse_id(TENANT).unwrap());
    done(
        app(dir.path())
            .args(["app.Tenant", "Add", &json!({"id": id, "alias": "acme"}).to_string()])
            .output()
            .unwrap(),
    );
    let mut child = app(dir.path());
    callers(&mut child);
    let child = child.spawn().unwrap();
    let mut v = Served { dir, child, main, web };
    let began = Instant::now();
    while TcpStream::connect(&v.main).is_err() {
        assert!(v.child.try_wait().unwrap().is_none(), "the server did not come up");
        assert!(began.elapsed() < Duration::from_secs(20), "the server did not come up");
        std::thread::sleep(Duration::from_millis(20));
    }
    v
}
impl Served {
    fn stop(&self) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").args(["-TERM", &pid]).status().unwrap().success());
    }
    /// How it ended, which is well and in the time it says.
    fn ended(&mut self) {
        let began = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "a stop that was asked for is not a failure: {status}");
                return;
            }
            assert!(began.elapsed() < LIMIT, "it was told to stop, and takes longer than it says");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn open(at: &str) -> TcpStream {
    let c = TcpStream::connect(at).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    c
}
/// The head of a request with `length` bytes to come.
fn head(method: &str, path: &str, token: Option<&str>, kind: &str, length: usize) -> String {
    let who = token.map(|t| format!("authorization: Bearer {t}\r\n")).unwrap_or_default();
    format!(
        "{method} {path} HTTP/1.1\r\nhost: app\r\nconnection: close\r\n{who}content-type: {kind}\r\nconnect-protocol-version: 1\r\ncontent-length: {length}\r\n\r\n"
    )
}
/// The status and everything after the head.
fn answer(mut c: TcpStream) -> (u16, Vec<u8>) {
    let mut all = Vec::new();
    c.read_to_end(&mut all).unwrap();
    let at = all.windows(4).position(|w| w == b"\r\n\r\n").expect("no answer");
    let status = std::str::from_utf8(&all[9..12]).unwrap().parse().unwrap();
    let head = String::from_utf8_lossy(&all[..at]).to_lowercase();
    let mut rest = &all[at + 4..];
    if !head.contains("transfer-encoding: chunked") {
        return (status, rest.to_vec());
    }
    let mut body = Vec::new();
    while let Some(end) = rest.windows(2).position(|w| w == b"\r\n") {
        let n = usize::from_str_radix(std::str::from_utf8(&rest[..end]).unwrap(), 16).unwrap();
        if n == 0 {
            break;
        }
        body.extend(&rest[end + 2..end + 2 + n]);
        rest = &rest[end + 2 + n + 2..];
    }
    (status, body)
}
fn ask(at: &str, method: &str, path: &str, token: Option<&str>, kind: &str, body: &[u8]) -> (u16, String) {
    let mut c = open(at);
    c.write_all(head(method, path, token, kind, body.len()).as_bytes()).unwrap();
    c.write_all(body).unwrap();
    let (status, body) = answer(c);
    (status, String::from_utf8_lossy(&body).into_owned())
}
fn call(at: &str, token: Option<&str>, method: &str, request: Value) -> (u16, Value) {
    let (status, body) = ask(at, "POST", method, token, "application/json", request.to_string().as_bytes());
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}
fn robot(v: &Served) -> Value {
    let id = STANDARD.encode(paydirt::parse_id(TENANT).unwrap());
    let row = json!({"tenant": {"id": id}, "alias": "scout", "keeper": "Kim"});
    let (status, row) = call(&v.main, Some("mine"), "/app.RobotService/Add", row);
    assert_eq!(status, 200, "{row}");
    row["id"].clone()
}

/// The schema is migrated with a configuration no server would start with, and
/// the files' tables with the app's; again, it changes nothing; and a server
/// starts on it. A server migrates as it opens its store, too, so there is no
/// store that is not migrated for one to refuse.
#[test]
fn migrate_needs_the_database_and_nothing_else() {
    let dir = Dir::new();
    let url = dir.path().join("app.sqlite3");
    let config = json!({"watch": {"broker": "nobody-wrote-this"}, "assets": {"database": true}, "rate": 7});
    std::fs::write(dir.path().join("app.json"), config.to_string()).unwrap();
    let migrate = || done(app(dir.path()).arg("migrate").output().unwrap());
    migrate();
    let holds = |what: &str| {
        let wal = url.with_extension("sqlite3-wal");
        [&url, &wal]
            .into_iter()
            .filter_map(|p| std::fs::read(p).ok())
            .any(|b| b.windows(what.len()).any(|w| w == what.as_bytes()))
    };
    for table in ["CREATE TABLE \"pd_app__Robot\"", "CREATE TABLE flob"] {
        assert!(holds(table), "{table} was not made");
    }
    migrate();
    let extra = app(dir.path()).args(["migrate", "now"]).output().unwrap();
    assert!(!extra.status.success(), "it took a word it does not know");

    // With no app.json there is nothing said of files, and the schema is.
    let bare = Dir::new();
    done(app(bare.path()).arg("migrate").output().unwrap());
    assert!(bare.path().join("app.sqlite3").exists());

    // No server starts with that configuration.
    let out = app(dir.path()).env("PAYDIRT_PRINCIPALS", "{}").output().unwrap();
    assert!(!out.status.success());
}

/// payday's `TestAnAppThatNamesNoAuthenticatorIsNotServed`.
#[test]
fn an_app_that_names_no_authenticator_is_not_served() {
    let dir = Dir::new();
    let config = |extra: Value| {
        let mut config = json!({
            "listen": "127.0.0.1:0", "service_name": "process",
            "watch": {"broker": "memory"}, "assets": {"dir": "assets"},
        });
        for (k, v) in extra.as_object().unwrap() {
            config[k] = v.clone();
        }
        std::fs::write(dir.path().join("app.json"), config.to_string()).unwrap();
    };
    for extra in [json!({}), json!({"authentication": {}})] {
        config(extra);
        let out = app(dir.path()).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(!out.status.success(), "it was served");
        for word in ["nothing says how a credential is read", "PAYDIRT_PRINCIPALS", "authentication"] {
            assert!(said.contains(word), "{said}");
        }
    }
    assert!(!dir.path().join("app.sqlite3").exists(), "it was refused after it opened the database");
}

#[test]
fn a_prober_a_tool_and_a_page_are_answered_beside_the_calls() {
    let page = Dir::new();
    std::fs::write(page.path().join("index.html"), "<title>the page</title>").unwrap();
    let v = served(json!({"allow_reflection": true, "page": {"dir": page.path()}}));
    // What asks which services there are, in Connect's framing: `list_services: ""`.
    let listed = |at: &str| {
        ask(
            at,
            "POST",
            "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
            None,
            "application/connect+proto",
            &[0, 0, 0, 0, 2, 0x3a, 0],
        )
    };
    for at in [&v.main, &v.web] {
        let get = |path: &str| ask(at, "GET", path, None, "text/plain", b"");
        assert_eq!(get("/healthz"), (200, "ok\n".into()));
        assert_eq!(get("/readyz"), (200, "ok\n".into()));
        assert_eq!(get("/robots/42"), (200, "<title>the page</title>".into()));
        assert_eq!(get("/assets/gone.js").0, 404);
        assert_eq!(get("/teapot").0, 418, "the page stood before the app's own route");
        let (status, said) = listed(at);
        assert_eq!(status, 200, "{said}");
        for service in ["app.RobotService", "payday.ResourceService"] {
            assert!(said.contains(service), "{service} is not said to be served: {said}");
        }
        // What is served is asked by anybody, and nothing else is.
        let (status, refused) = call(at, None, "/app.RobotService/List", json!({}));
        assert_eq!((status, &refused["code"]), (401, &json!("unauthenticated")));
    }
    drop(v);
    let v = served(json!({}));
    let (status, said) = listed(&v.main);
    assert!(!said.contains("app.RobotService"), "{status}: {said}");
    assert_eq!(ask(&v.main, "GET", "/robots/42", None, "text/plain", b"").0, 404);
}

/// payday's `TestACallBeingAnsweredWhenTheServerStopsIsAnsweredAndRecorded`.
/// The call is held by its own body, whose end is sent once the stop has begun.
#[test]
fn a_call_being_answered_at_the_stop_is_answered_and_recorded() {
    const GET: &str = "/app.RobotService/Get";
    for web in [false, true] {
        let mut v = served(json!({}));
        let id = robot(&v);
        let at = if web { v.web.clone() } else { v.main.clone() };
        let body = json!({"ref": {"id": id}}).to_string();
        let (first, rest) = body.split_at(5);
        let mut held = open(&at);
        held.write_all((head("POST", GET, Some("mine"), "application/json", body.len()) + first).as_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        v.stop();
        while TcpStream::connect(&at).is_ok() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(v.child.try_wait().unwrap().is_none(), "it left with a call unanswered");
        held.write_all(rest.as_bytes()).unwrap();
        let (status, row) = answer(held);
        assert_eq!(status, 200, "the call was cut");
        assert!(String::from_utf8_lossy(&row).contains("Kim"));
        v.ended();
        let url = v.dir.path().join("app.sqlite3");
        let mut store = Store::open(url.to_str().unwrap(), MODEL, POLICIES).unwrap();
        let rows = store
            .call(
                &Scope::Internal,
                Call { entity: "app.Access".into(), method: "List".into(), request: json!({"size": 100}) },
            )
            .unwrap();
        let read: Vec<_> = rows["items"].as_array().unwrap().iter().filter(|r| r["action"] == GET).collect();
        assert_eq!(read.len(), 1, "it was answered and is not on the record: {rows}");
        assert_eq!(read[0]["result"], "ok");
        assert_eq!(read[0]["subjects"], json!([id]));
    }
}

/// payday's `Stop.record`: the reads that wait to be put on the record as the
/// server stops are lost where the database does not take them in time. The log
/// says so, and the stop is no failure.
#[test]
fn a_record_that_cannot_be_written_is_said_and_does_not_fail_the_stop() {
    let mut v = served_as(json!({}), |_| json!({}), |c| {
        c.env("PAYDIRT_PRINCIPALS", json!({"mine": TENANT}).to_string()).stderr(Stdio::piped());
    });
    let id = robot(&v);
    let url = v.dir.path().join("app.sqlite3");
    let mut other = Store::open(url.to_str().unwrap(), MODEL, POLICIES).unwrap();
    // The workers open the database once the server answers, and one that finds
    // it locked for as long as it waits does fail it.
    std::thread::sleep(Duration::from_secs(1));
    let (status, row) = call(&v.main, Some("mine"), "/app.RobotService/Get", json!({"ref": {"id": id}}));
    assert_eq!(status, 200, "{row}");
    // The write lock, taken before the second a read waits to be written for is
    // over, and held for longer than the server waits.
    let frame = serde_json::from_value(json!({
        "tenant": paydirt::parse_id(TENANT).unwrap(), "actor": paydirt_test::id(2, 1), "action": "/jobs/hold",
    }))
    .unwrap();
    other.handle(Packet::Begin { id: "hold".into(), frame }).unwrap();
    v.stop();
    v.ended();
    let mut said = String::new();
    v.child.stderr.take().unwrap().read_to_string(&mut said).unwrap();
    assert!(said.contains("access: the record waiting to be written was lost as the server stopped"), "{said}");
}

/// Opens a Watch of the robot `id` at `at`, stops the server once the row it
/// begins with has come, and sees both end in the time the server says.
/// `token` or `more`, headers of their own lines, say whose it is.
fn stopped_while_watched(v: &mut Served, at: &str, token: Option<&str>, more: &str, id: &Value) {
    let request = json!({"filters": [{"ref": {"id": id}}]}).to_string();
    let mut body = vec![0];
    body.extend((request.len() as u32).to_be_bytes());
    body.extend(request.as_bytes());
    let mut c = open(at);
    let head = head("POST", "/app.RobotService/Watch", token, "application/connect+json", body.len());
    let head = head.strip_suffix("\r\n").expect("a head and its empty line");
    c.write_all(format!("{head}{more}\r\n").as_bytes()).unwrap();
    c.write_all(&body).unwrap();
    // Until the row it began with has come.
    let (mut seen, mut some) = (Vec::new(), [0; 1024]);
    while !String::from_utf8_lossy(&seen).contains("scout") {
        let n = c.read(&mut some).unwrap();
        assert!(n > 0, "the watch never started: {}", String::from_utf8_lossy(&seen));
        seen.extend(&some[..n]);
    }
    v.stop();
    v.ended();
    // The end of it, or the connection's.
    while let Ok(n) = c.read(&mut some) {
        if n == 0 {
            break;
        }
    }
}

/// payday's `TestAStopEndsAWatch`.
#[test]
fn a_stop_ends_a_watch() {
    for web in [false, true] {
        let mut v = served(json!({}));
        let id = robot(&v);
        let at = if web { v.web.clone() } else { v.main.clone() };
        stopped_while_watched(&mut v, &at, Some("mine"), "", &id);
    }
}

/// An app told of its callers by a page's sign-in and nothing else is served,
/// and a Watch a session's cookie opened ends with the stop as any does.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_a_watch_of_a_session() {
    const SECRET: &str = "FLEET_PROCESS_SECRET";
    let issuer = Issuer::start().await;
    let holder = paydirt_test::id(2, 351);
    let ann = json!({"tenant": TENANT, "actor": hex::encode(holder)});
    let mut v = served_as(
        json!({}),
        |main| {
            json!({
                "authentication": {"sessions": true, "bindings": {"oidc:ann@sso": ann}},
                "sign_in": {
                    "issuer": issuer.url, "client_id": "fleet",
                    "client_secret_env": SECRET, "origin": format!("http://{main}"),
                },
            })
        },
        |c| {
            c.env(SECRET, "the app's secret");
        },
    );
    // A session stands while its holder does.
    let tenant = json!({"id": STANDARD.encode(paydirt::parse_id(TENANT).unwrap())});
    let row = json!({"id": STANDARD.encode(holder), "alias": "ann", "tenant": tenant});
    done(app(v.dir.path()).args(["app.Holder", "Add", &row.to_string()]).output().unwrap());
    let url = format!("http://{}", v.main);
    issuer.register(Client {
        id: "fleet".into(),
        secret: "the app's secret".into(),
        redirect: format!("{url}/oidc/callback"),
        post_logout: format!("{url}/"),
    });
    issuer.sign_in_as("ann@sso");
    let mut b = Browser::default();
    b.visit(&format!("{url}/oidc/login")).await;
    assert!(!b.cookies.is_empty(), "nobody was signed in");
    let json = [("content-type", "application/json")];
    let add = json!({"tenant": tenant, "alias": "scout"});
    let r = b.send("POST", &format!("{url}/app.RobotService/Add"), &json, &add.to_string()).await;
    assert_eq!(r.status, 200, "{}", r.body);
    let row: Value = serde_json::from_str(&r.body).unwrap();

    let cookies: Vec<_> = b.cookies.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let cookies = format!("cookie: {}\r\n", cookies.join("; "));
    let at = v.main.clone();
    tokio::task::block_in_place(|| stopped_while_watched(&mut v, &at, None, &cookies, &row["id"]));
}
