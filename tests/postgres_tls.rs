//! The TLS of the watch broker and the leases, against the servers
//! `scripts/postgres-tls.sh start DIR` makes. `PAYDIRT_TEST_POSTGRES_TLS`
//! names that directory, its certificates and its port in it; without it
//! nothing here runs. The check workflow sets it.
#![cfg(feature = "watch-postgres")]
use futures_util::StreamExt;
use paydirt::{
    spin::{Lease, Placement, Stop, Workers},
    watch::{Broker, Change, Event, Interest, postgres::Postgres},
};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

struct Servers {
    dir: String,
    tls: u16,
}
impl Servers {
    fn started() -> Option<Self> {
        let dir = std::env::var("PAYDIRT_TEST_POSTGRES_TLS").ok()?;
        let port = std::fs::read_to_string(format!("{dir}/port")).expect("the servers' port");
        Some(Self {
            dir,
            tls: port.trim().parse().unwrap(),
        })
    }
    /// `at` is `user@host`; `{}` in `params` is the directory.
    fn tls(&self, at: &str, params: &str) -> String {
        let params = params.replace("{}", &self.dir);
        format!("postgres://{at}:{}/postgres?{params}", self.tls)
    }
    fn plain(&self, params: &str) -> String {
        let params = params.replace("{}", &self.dir);
        let port = self.tls + 1;
        format!("postgres://postgres@127.0.0.1:{port}/postgres?{params}")
    }
}

/// Hands an event from one broker on `url` to another, and answers whether
/// both of their sessions are encrypted, as the server says.
async fn delivered(url: &str) -> Result<bool, String> {
    let name = format!("tls-{}", uuid::Uuid::now_v7());
    let url = format!("{url}&application_name={name}");
    let (reader, writer) = (Postgres::new(&url), Postgres::new(&url));
    let mut sub = reader.subscribe(Interest::default()).await?;
    let event = Event {
        method: name.clone(),
        changes: vec![Change::default()],
        ..Default::default()
    };
    writer.publish(event.clone()).await?;
    // Another test's event may be heard first.
    tokio::time::timeout(Duration::from_secs(5), async {
        while *sub.next().await.unwrap().unwrap() != event {}
    })
    .await
    .expect("the event");
    let server = url.split('?').next().unwrap();
    let port = server.rsplit(['@', '/']).nth(1).unwrap();
    let port = port.split(':').nth(1).unwrap();
    let (client, driver) = tokio_postgres::connect(
        &format!("postgres://by_plaintext@127.0.0.1:{port}/postgres"),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(driver);
    let sessions = client
        .query(
            "SELECT s.ssl FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.application_name=$1",
            &[&name],
        )
        .await
        .unwrap();
    let ssl: Vec<bool> = sessions.iter().map(|r| r.get(0)).collect();
    assert_eq!(ssl.len(), 2, "{url}");
    assert_eq!(ssl[0], ssl[1], "{url}");
    Ok(ssl[0])
}

#[tokio::test]
async fn a_url_means_to_the_broker_what_it_means_to_libpq() {
    let Some(on) = Servers::started() else {
        return;
    };
    const HOST: &str = "postgres@localhost";
    const ADDR: &str = "postgres@127.0.0.1";
    let ca = "sslrootcert={}/ca.crt";
    let other = "sslrootcert={}/other-ca.crt";
    let (encrypted, plaintext) = (Ok(true), Ok(false));
    let (issuer, name) = (Err("UnknownIssuer"), Err("not valid for name"));
    let (hba, none) = (Err("pg_hba.conf"), Err("does not support TLS"));
    let cert = "sslmode=require&sslcert={}/client.crt&sslkey={}/client.key";
    let bound = "sslmode=require&channel_binding=require";
    let mut wrong = Vec::new();
    for (url, want) in [
        (
            on.tls(HOST, &format!("sslmode=verify-full&{ca}")),
            encrypted,
        ),
        (
            on.tls(HOST, &format!("sslmode=verify-full&{other}")),
            issuer,
        ),
        (on.tls(ADDR, &format!("sslmode=verify-full&{ca}")), name),
        (on.tls(ADDR, &format!("sslmode=verify-ca&{ca}")), encrypted),
        (on.tls(ADDR, &format!("sslmode=verify-ca&{other}")), issuer),
        (
            on.tls(HOST, "sslmode=verify-full&sslrootcert=system"),
            issuer,
        ),
        (on.tls(HOST, "sslmode=verify-full"), Err("sslrootcert")),
        (on.tls(ADDR, "sslmode=require"), encrypted),
        // Roots are used whenever there are some.
        (on.tls(ADDR, &format!("sslmode=require&{ca}")), encrypted),
        (on.tls(ADDR, &format!("sslmode=require&{other}")), issuer),
        (on.tls(ADDR, &format!("sslmode=prefer&{other}")), issuer),
        (on.tls(ADDR, "sslmode=disable"), hba),
        (on.tls(ADDR, ""), encrypted),
        (on.tls(ADDR, "sslmode=allow"), encrypted),
        // A server that has TLS and lets this one in without it alone.
        (on.tls("by_plaintext@127.0.0.1", ""), plaintext),
        (on.tls("by_plaintext@127.0.0.1", "sslmode=allow"), plaintext),
        (on.tls("by_plaintext@127.0.0.1", "sslmode=require"), hba),
        (on.tls("by_cert@localhost", cert), encrypted),
        (
            on.tls("by_cert@localhost", "sslmode=require"),
            Err("certificate"),
        ),
        (on.tls("by_password:paydirt@localhost", bound), encrypted),
        (on.tls("by_password:no@localhost", bound), Err("password")),
        (on.plain("sslmode=require"), none),
        (on.plain(&format!("sslmode=verify-full&{ca}")), none),
        (on.plain(""), plaintext),
        (on.plain("sslmode=disable"), plaintext),
    ] {
        let got = delivered(&url).await;
        let holds = match (&got, want) {
            (Ok(got), Ok(want)) => *got == want,
            (Err(got), Err(want)) => got.contains(want),
            _ => false,
        };
        if !holds {
            wrong.push(format!("{url}: {got:?}, not {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Certificates libpq verifies and this does not are refused with the reason
/// beside rustls's own words: the operator's store connects.
#[tokio::test]
async fn a_certificate_only_libpq_takes_is_refused_with_what_is_needed() {
    let Some(on) = Servers::started() else {
        return;
    };
    let at = |port: u16, params: &str| {
        let params = params.replace("{}", &on.dir);
        format!("postgres://postgres@localhost:{port}/postgres?{params}")
    };
    let (manuals, common_name) = (on.tls + 2, on.tls + 3);
    let own = "sslrootcert={}/self-signed.crt";
    let ca = "sslrootcert={}/ca.crt";
    for (url, cause) in [
        (
            at(manuals, &format!("sslmode=verify-full&{own}")),
            "CaUsedAsEndEntity",
        ),
        (
            at(manuals, &format!("sslmode=verify-ca&{own}")),
            "CaUsedAsEndEntity",
        ),
        (
            at(common_name, &format!("sslmode=verify-full&{ca}")),
            "not valid for name",
        ),
    ] {
        let err = delivered(&url).await.unwrap_err();
        println!("{err}");
        for said in [cause, "libpq", "not itself a CA's", "subjectAltName"] {
            assert!(err.contains(said), "{url}: {said:?} is not in {err}");
        }
    }
    // Which a server whose broker it is says as it starts.
    listen();
    let url = at(manuals, &format!("sslmode=verify-full&{own}"));
    let err = Postgres::open(&url).await.err().unwrap();
    println!("{err}");
    for said in ["CaUsedAsEndEntity", "libpq", "not itself a CA's"] {
        assert!(err.contains(said), "{err}");
    }
    // At once: a certificate is no better in a moment.
    assert!(!err.contains("not reached in"), "{err}");
    assert_eq!(heard("cannot be reached"), Vec::<String>::new());
    let url = at(on.tls, &format!("sslmode=verify-full&{ca}"));
    assert!(Postgres::open(&url).await.is_ok());
    // Neither rule is `require`'s, and the name is not `verify-ca`'s.
    assert_eq!(delivered(&at(manuals, "sslmode=require")).await, Ok(true));
    let url = at(common_name, &format!("sslmode=verify-ca&{ca}"));
    assert_eq!(delivered(&url).await, Ok(true));
    // Another refusal has nothing to do with it.
    let url = at(on.tls, "sslmode=verify-full&sslrootcert={}/other-ca.crt");
    assert!(!delivered(&url).await.unwrap_err().contains("libpq"));
}

/// `system` is the system's roots, which `SSL_CERT_FILE` names as it does to
/// OpenSSL; it is set in a process of its own.
#[tokio::test]
async fn the_systems_roots_are_used_by_name() {
    let Some(on) = Servers::started() else {
        return;
    };
    let url = on.tls("postgres@localhost", "sslrootcert=system");
    if std::env::var_os("PAYDIRT_TEST_POSTGRES_TLS_SYSTEM").is_some() {
        assert_eq!(delivered(&url).await, Ok(true));
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_systems_roots_are_used_by_name"])
        .env("PAYDIRT_TEST_POSTGRES_TLS_SYSTEM", "1")
        .env("SSL_CERT_FILE", format!("{}/ca.crt", on.dir))
        .status()
        .unwrap();
    assert!(status.success());
}

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn listen() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.into())));
}
fn heard(name: &str) -> Vec<String> {
    let lines = HEARD.lock().unwrap();
    lines.iter().filter(|l| l.contains(name)).cloned().collect()
}

/// Runs a singleton on a lease from `url` until it has run, or for `most`.
async fn ran(url: String, name: &str, most: Duration) -> bool {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let mut group = Workers::default();
    group
        .add(name, Placement::Singleton, move |stop: Stop| {
            let tx = tx.clone();
            async move {
                tx.send(()).await.unwrap();
                stop.cancelled().await;
                Ok(())
            }
        })
        .unwrap();
    let lease = Lease::Postgres {
        dsn: url,
        retry: Duration::from_millis(50),
    };
    let (told, seen) = tokio::sync::oneshot::channel();
    let until = async move {
        let ran = tokio::time::timeout(most, rx.recv()).await.is_ok();
        told.send(ran).unwrap();
    };
    let serve = |stop: Stop| async move {
        stop.cancelled().await;
        Ok(())
    };
    group.run(lease, until, serve).await.unwrap();
    seen.await.unwrap()
}

#[tokio::test]
async fn a_worker_lease_is_held_over_tls_or_says_why_not() {
    let Some(on) = Servers::started() else {
        return;
    };
    listen();
    let url = |ca| {
        let params = format!("sslmode=verify-full&sslrootcert={{}}/{ca}.crt");
        on.tls("postgres@localhost", &params)
    };
    let begun = Instant::now();
    assert!(ran(url("ca"), "tls.held", Duration::from_secs(5)).await);
    assert!(begun.elapsed() < Duration::from_secs(5));
    assert_eq!(heard("tls.held"), Vec::<String>::new());
    assert!(!ran(url("other-ca"), "tls.refused", Duration::from_secs(1)).await);
    // Once, of some twenty attempts.
    let said = heard("tls.refused");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("UnknownIssuer"), "{said:?}");
    // The certificate PostgreSQL's manual makes first, with what is wrong with it.
    let manuals = format!(
        "postgres://postgres@localhost:{}/postgres?sslmode=verify-full&sslrootcert={}/self-signed.crt",
        on.tls + 2,
        on.dir
    );
    assert!(!ran(manuals, "tls.manuals", Duration::from_secs(1)).await);
    let said = heard("tls.manuals");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("not itself a CA's"), "{said:?}");
}

#[cfg(feature = "search-index")]
#[tokio::test]
async fn a_reindex_lease_is_held_over_tls_or_says_why_not() {
    use paydirt::search::Lease as _;
    let Some(on) = Servers::started() else {
        return;
    };
    listen();
    let lease = |ca| Lease::Postgres {
        dsn: on.tls(
            "postgres@localhost",
            &format!("sslmode=verify-full&sslrootcert={{}}/{ca}.crt"),
        ),
        retry: Duration::from_millis(100),
    };
    let wait = Duration::from_secs(1);
    let held = tokio::time::timeout(5 * wait, lease("ca").hold("tls.reindex")).await;
    assert!(held.unwrap().is_ok());
    let refused = lease("other-ca");
    let held = tokio::time::timeout(wait, refused.hold("tls.unheld")).await;
    assert!(held.is_err());
    let said = heard("tls.unheld");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("UnknownIssuer"), "{said:?}");
}
