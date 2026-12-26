//! rustls on two providers in one process: the server's TLS, which names
//! aws-lc-rs, and flob's S3 store, which names ring (`assets-s3`, as every
//! generated app links it). With both compiled in, rustls has no default to
//! fall back on, and whatever asked it for one would panic; each names its
//! own, so a server with TLS, an HTTPS client of the server's (reqwest, as
//! OIDC and OpenSearch use) and an HTTPS S3 store all work at once.
use paydirt::asset::{
    Options, Store, flob,
    handler::{Handler, Open},
};
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving, Tls};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

/// A CA, and a certificate it issued for 127.0.0.1, in `dir`.
fn certificates(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let openssl = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=test-CA",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
        "-days",
        "1",
    ]);
    openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    ]);
    std::fs::write(dir.join("ext"), "subjectAltName=IP:127.0.0.1\n").unwrap();
    openssl(&[
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-out",
        "server.pem",
        "-days",
        "1",
        "-extfile",
        "ext",
    ]);
    (
        dir.join("ca.pem"),
        dir.join("server.pem"),
        dir.join("server.key"),
    )
}

#[tokio::test]
async fn the_servers_tls_and_an_s3_stores_are_one_process() {
    let dir = std::env::temp_dir().join(format!("paydirt-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (ca, cert, key) = certificates(&dir);

    let stores: Arc<dyn flob::Stores> = Arc::new(flob::MemStores::new());
    let files = Arc::new(Store::new(stores, Options::default()).unwrap());
    let host = Host::bind_with_routes(
        "127.0.0.1:0".parse().unwrap(),
        Serving {
            tls: Some(Tls {
                cert,
                key,
                client_ca: None,
            }),
            ..Default::default()
        },
        "tls-test",
        connectrpc::Router::new(),
        paydirt_server::assets::router(
            Handler::new(files, Arc::new(Open)).with_tenant_rule(paydirt::asset::any_tenant()),
        ),
    )
    .await
    .unwrap();
    let addr = host.local_addr().unwrap();
    tokio::spawn(Workers::default().run(
        Lease::Local,
        std::future::pending(),
        move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));

    // The server's own HTTPS client, trusting the CA: the handshake is had,
    // and the file handler answers.
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(&ca).unwrap()).unwrap())
        .build()
        .unwrap();
    let res = client
        .get(format!(
            "https://{addr}/files/{}/sha256:{}",
            paydirt::format_id(&[7; 16]).unwrap(),
            "0".repeat(64)
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), reqwest::StatusCode::NOT_FOUND);

    // flob's S3 client over HTTPS to the same listener: the platform does not
    // trust the CA, so the handshake is refused -- by rustls on ring, with an
    // error and not a panic.
    let s3 = flob::S3Stores::new(flob::S3Config {
        endpoint: format!("https://{addr}"),
        bucket: "files".into(),
        path_style: true,
        ..Default::default()
    })
    .unwrap();
    let s3 = Store::new(Arc::new(s3), Options::default()).unwrap();
    let err = s3
        .open(&[7; 16], &flob::Digest::from_bytes(b"x").into_string())
        .await
        .err()
        .expect("an untrusted certificate");
    let said = format!("{err:?} {:?}", err.cause());
    assert!(
        said.to_lowercase().contains("certificate") || said.to_lowercase().contains("issuer"),
        "{said}"
    );

    // And the server still answers.
    let res = client
        .get(format!("https://{addr}/files/"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
    std::fs::remove_dir_all(&dir).ok();
}

/// The NATS broker is a third client, which left alone asks rustls for the
/// process's provider. It does once the server's INFO is read, whether the URL
/// or the server asks for TLS: these say it and then speak none, which is a
/// refusal.
#[tokio::test]
async fn a_nats_broker_over_tls_names_its_provider() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (scheme, required) in [("tls", false), ("nats", true)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut c, _) = listener.accept().await.unwrap();
            let info = format!(
                "INFO {{\"server_id\":\"test\",\"max_payload\":1048576,\"tls_required\":{required}}}\r\n"
            );
            c.write_all(info.as_bytes()).await.unwrap();
            c.read(&mut [0; 4096]).await.unwrap();
            c.write_all(b"this is not TLS").await.unwrap();
        });
        let said = paydirt::watch::nats::Nats::connect(&format!("{scheme}://{addr}"), "test")
            .await
            .err()
            .expect("no TLS was spoken");
        assert!(said.contains("corrupt message"), "{scheme}: {said}");
    }
}
