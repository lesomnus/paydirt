//! The server payday's page-side suites start by `PDTEST_TESTSRV`: what payday's
//! `internal/apptest/ts/CONFORMANCE.md` asks of one, over the fleet app. Which of
//! it holds is `docs/page-suites.md`.
//!
//! It takes no arguments and prints its gRPC address and then its HTTP address,
//! where a page signs in (`/session`) and uploads and downloads files (`/files/`),
//! as payday's `internal/apptest/testsrv` does: files in memory, a megabyte at most. On
//! SIGTERM it stops and takes its database away. That is SQLite in a directory of
//! its own unless `PAYDIRT_SDK_DSN` names a PostgreSQL one.
//!
//! `PAYDIRT_SDK_S3` (`http://<key>:<secret>@<host:port>/<bucket>`, as
//! `scripts/versitygw.sh start` prints it) keeps the files in that bucket
//! instead, under a prefix of this process's own, and a page then sends and
//! reads them straight from the bucket. `PAYDIRT_SDK_WEB` names a page origin:
//! the server is then one listener for Connect and HTTP, printed twice, and a
//! web listener for that origin, printed third.
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
};
use fleet::{
    serve,
    storage::asset_routes,
    transport::{Database, MODEL, POLICIES, error},
};
use paydirt::asset::{Options, flob};
use paydirt_store::{Store, auth::Sessions};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Duration};

#[derive(Clone)]
struct Issuer {
    sessions: Sessions,
    holders: Arc<HashMap<String, String>>,
}

/// The holders of `acme` this server knows a caller by. payday's believes any
/// row of a holder; here the callers are fixed when the server starts, so `bob`,
/// whom `writes.test.ts` adds and signs in as, is a row of the first ones.
const HOLDERS: [&str; 2] = ["admin", "bob"];

/// The principal `authorization: Plain @acme/<holder>` names, believed.
fn believed(h: &HeaderMap) -> Option<String> {
    let who = h.get("authorization")?.to_str().ok()?;
    let who = who.strip_prefix("Plain @acme/")?;
    HOLDERS.contains(&who).then(|| who.to_owned())
}
fn cookie(h: &HeaderMap) -> Option<&str> {
    h.get("cookie")?
        .to_str()
        .ok()?
        .split(';')
        .map(str::trim)
        .find_map(|s| s.strip_prefix("paydirt-session="))
}
async fn signin(State(s): State<Issuer>, Json(body): Json<Value>) -> impl IntoResponse {
    let Some(id) = body["Id"]
        .as_str()
        .and_then(|id| s.holders.get_key_value(id))
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let key = s
        .sessions
        .issue(id.1.clone(), id.0.clone(), Duration::from_secs(3600))
        .unwrap();
    (
        StatusCode::NO_CONTENT,
        [(
            "set-cookie",
            format!("paydirt-session={key}; HttpOnly; Path=/; SameSite=Lax"),
        )],
    )
        .into_response()
}
async fn which(State(s): State<Issuer>, h: HeaderMap) -> impl IntoResponse {
    let session = cookie(&h).and_then(|k| s.sessions.read(k, []).ok());
    match session {
        Some(v) => Json(json!({"identity":v.identity})).into_response(),
        None => StatusCode::UNAUTHORIZED.into_response(),
    }
}
async fn end(State(s): State<Issuer>, h: HeaderMap) -> impl IntoResponse {
    if let Some(k) = cookie(&h) {
        s.sessions.revoke(k);
    }
    (
        StatusCode::NO_CONTENT,
        [("set-cookie", "paydirt-session=; Max-Age=0; Path=/")],
    )
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("sdk.db");
    let dsn = std::env::var("PAYDIRT_SDK_DSN").ok();
    let url = dsn.as_deref().unwrap_or(path.to_str().unwrap());
    let t = paydirt::mint(1);
    let tenant = STANDARD.encode(t);
    let mut rows = vec![("app.Tenant".into(), json!({"id":tenant,"alias":"acme"}))];
    let mut holders = HashMap::new();
    let mut principals = json!({});
    for who in HOLDERS {
        let id = paydirt::mint(2);
        holders.insert(paydirt::format_id(&id).unwrap(), who.to_string());
        // Every method, said: the trail is read by a caller granted it and by no other.
        principals[who] =
            json!({"tenant":hex::encode(t),"actor":hex::encode(id),"methods":["/*.*/*"]});
        rows.push((
            "app.Holder".into(),
            json!({"id":STANDARD.encode(id),"alias":who,"tenant":{"id":tenant}}),
        ));
    }
    Store::open(url, MODEL, POLICIES)?.seed(rows)?;
    let issuer = Issuer {
        sessions: Default::default(),
        holders: Arc::new(holders),
    };
    let sessions = issuer.sessions.clone();
    let stores: Arc<dyn flob::Stores> = match std::env::var("PAYDIRT_SDK_S3") {
        Ok(raw) if !raw.is_empty() => Arc::new(flob::S3Stores::new(s3(&raw)?)?),
        _ => Arc::new(flob::MemStores::new()),
    };
    let files = paydirt::asset::Store::new(
        stores,
        Options {
            upload_limit: 1 << 20,
            ..Default::default()
        },
    )?;
    let db = Database::open(url, &principals.to_string())?
        .allow_general_writes(true)
        .with_assets(Some(Arc::new(files)))
        .with_resolver(move |ctx| {
            let h = ctx.headers();
            if let Some(key) = cookie(h) {
                let expected = h
                    .get_all("payday-identity")
                    .iter()
                    .map(|v| v.to_str().unwrap_or(""));
                return sessions
                    .read(key, expected)
                    .map(|s| Some(s.principal))
                    .map_err(error);
            }
            Ok(believed(h))
        });
    let (routes, files) = serve(db, "sdk".into());
    let mut app = Router::new()
        .route("/session", get(which).post(signin).delete(end))
        .with_state(issuer);
    if let Some(files) = files {
        app = app.merge(asset_routes(files));
    }
    if let Ok(origin) = std::env::var("PAYDIRT_SDK_WEB") {
        let host = paydirt_server::Host::bind_with_routes(
            "127.0.0.1:0".parse()?,
            paydirt_server::Serving {
                web: Some(paydirt_server::Web {
                    listen: "127.0.0.1:0".parse()?,
                    origins: vec![origin],
                    tls: None,
                    account_header: None,
                }),
                ..Default::default()
            },
            "sdk",
            routes,
            app,
        )
        .await?;
        let primary = host.local_addr()?;
        let web = host.web_addr().ok_or("no web listener")??;
        println!("{primary}\n{primary}\n{web}");
        return paydirt::spin::Workers::default()
            .run(
                paydirt::spin::Lease::Local,
                std::future::pending(),
                move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
            )
            .await
            .map_err(Into::into);
    }
    let http = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let rpc = connectrpc::Server::bind("127.0.0.1:0").await?;
    println!("{}\n{}", rpc.local_addr()?, http.local_addr()?);
    let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    // Returning, rather than dying of the signal, is what removes `temp`.
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {v=rpc.serve(routes)=>v?,v=axum::serve(http,app)=>v?,_=term.recv()=>{}};
    Ok(())
}

/// The bucket `raw` names, under a prefix of this process's own: path-style,
/// in us-east-1, which is what `scripts/versitygw.sh` serves.
fn s3(raw: &str) -> Result<flob::S3Config, Box<dyn std::error::Error + Send + Sync>> {
    let (scheme, rest) = raw.split_once("://").ok_or("PAYDIRT_SDK_S3: scheme://")?;
    let (auth, rest) = rest.split_once('@').ok_or("PAYDIRT_SDK_S3: key:secret@")?;
    let (key, secret) = auth.split_once(':').ok_or("PAYDIRT_SDK_S3: key:secret")?;
    let (host, bucket) = rest.split_once('/').ok_or("PAYDIRT_SDK_S3: host/bucket")?;
    Ok(flob::S3Config {
        endpoint: format!("{scheme}://{host}"),
        bucket: bucket.trim_end_matches('/').to_owned(),
        prefix: format!("sdk-{}", paydirt::format_id(&paydirt::mint(1)).unwrap()),
        path_style: true,
        credentials: Some(Arc::new(flob::Credentials {
            access_key_id: key.to_owned(),
            secret_access_key: secret.to_owned(),
            ..Default::default()
        })),
        direct_add: flob::S3DirectAdd::Probe,
        ..Default::default()
    })
}
