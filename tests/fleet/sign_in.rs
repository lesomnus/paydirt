#![cfg(feature = "client")]
//! payday's case of a page that signs in through an issuer
//! (`internal/apptest/cmd/oidc_test.go`): somebody the issuer vouches for
//! comes back from it and the next call is served as them, behind the wall --
//! and once they signed out, is not. And `/session`, on the same app.
//!
//! What the callback refuses is `server/tests/sign_in.rs`, with no app.
use base64::{Engine, engine::general_purpose::STANDARD};
use fleet::{
    router,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_server::{
    PeerCertificate, Serving,
    axum::{self, extract::State, routing::post},
    connect_service,
    sign_in::session::Cookies,
    webcall::Door,
};
use paydirt_store::{Call, Scope};
use paydirt_test::oidc::{Browser, Client, Issuer};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const SECRET: &str = "FLEET_SIGN_IN_SECRET";
const JSON: (&str, &str) = ("content-type", "application/json");
const SESSION: &str = "__Host-pd_session";

fn tenant() -> [u8; 16] {
    paydirt_test::id(1, 350)
}
fn holder() -> [u8; 16] {
    paydirt_test::id(2, 351)
}
fn name(id: [u8; 16]) -> String {
    paydirt::format_id(&id).unwrap()
}
/// A binding to the holder, with everything they may do.
fn ann() -> Value {
    json!({"tenant": hex::encode(tenant()), "actor": hex::encode(holder())})
}
/// And one that reads robots, and nothing else.
fn reader() -> Value {
    let mut v = ann();
    v["methods"] = json!(["/app.RobotService/List"]);
    v
}

struct App {
    url: String,
    issuer: Issuer,
    holder: String,
    tenant: String,
    _fixture: paydirt_test::Fixture,
}
/// The fleet app with a robot in it and a page's sign-in on it, and the issuer,
/// whose subjects are this app's holders.
async fn app() -> App {
    // Subjects that are no identifier of this app's, bound to one that is and to
    // a device's narrowed credential.
    let bindings = json!({"oidc:ann@sso": ann(), "oidc:reader@sso": reader()});
    app_with(json!({"bindings": bindings}), json!({"subject_is_holder": true}), |c| c, None).await
}
/// [app] as `authentication` and `sign_in` have it, with its session cookie as
/// `cookies` leaves it, behind a listener that verified `peer`.
async fn app_with(
    authentication: Value,
    sign_in: Value,
    cookies: fn(Cookies) -> Cookies,
    peer: Option<&str>,
) -> App {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, holder) = (tenant(), holder());
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let within = json!({"id": STANDARD.encode(tenant)});
    store
        .seed(vec![
            ("app.Tenant".into(), json!({"id": within["id"], "alias": "acme"})),
            ("app.Holder".into(), json!({"id": STANDARD.encode(holder), "alias": "ann", "tenant": within})),
        ])
        .unwrap();
    let call = Call {
        entity: "app.Robot".into(),
        method: "Add".into(),
        request: json!({"tenant": within, "alias": "arm-01"}),
    };
    store.call(&Scope::Tenant(tenant.to_vec()), call).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let issuer = Issuer::start().await;
    issuer.register(Client {
        id: "fleet".into(),
        secret: "the app's secret".into(),
        redirect: format!("{url}/oidc/callback"),
        post_logout: format!("{url}/"),
    });
    // SAFETY: the one value every test of this file gives them.
    unsafe {
        std::env::set_var(SECRET, "the app's secret");
        std::env::set_var("FLEET_SIGN_IN_BEARER", "the app's own");
    }
    let and = |mut all: Value, more: Value| {
        all.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        all
    };
    let authentication = serde_json::from_value(and(json!({"sessions": true}), authentication));
    let sign_in = serde_json::from_value(and(
        json!({
            "issuer": issuer.url, "client_id": "fleet", "client_secret_env": SECRET, "origin": url,
        }),
        sign_in,
    ));
    let db = Database::from_store(store, "{}")
        .unwrap()
        .with_authentication(authentication.unwrap())
        .unwrap()
        .with_session_cookies(cookies)
        .unwrap()
        .with_sign_in(sign_in.unwrap())
        .unwrap()
        .with_broker(Some(Arc::new(paydirt::watch::Memory::default())));
    let serving = Serving::default();
    let calls = Arc::new(router(db.clone(), "sign-in".into()));
    let door = Door::new(calls.clone(), &serving).unwrap();
    let mut served = db
        .sign_in_routes(&door)
        .fallback_service(connect_service(calls, &serving).unwrap());
    if let Some(peer) = peer {
        served = served.layer(axum::Extension(PeerCertificate(peer.into())));
    }
    tokio::spawn(async move { axum::serve(listener, served).await });
    App { url, issuer, holder: name(holder), tenant: name(tenant), _fixture: fixture }
}
impl App {
    fn at(&self, path: &str) -> String {
        format!("{}{path}", self.url)
    }
    async fn robots(&self, b: &mut Browser, identity: &str) -> (u16, String) {
        let mut headers = vec![JSON];
        if !identity.is_empty() {
            headers.push(("payday-identity", identity));
        }
        let r = b.send("POST", &self.at("/app.RobotService/List"), &headers, "{}").await;
        (r.status, r.body)
    }
    /// Signs `subject` in through the issuer: who they are here, the store they
    /// are given, and what a call `reader` may not make answers them. `None`
    /// where they are nobody.
    async fn sees(&self, subject: &str) -> Option<(String, Value, u16)> {
        let mut b = Browser::default();
        self.issuer.sign_in_as(subject);
        let r = b.visit(&self.at("/oidc/login")).await;
        if r.status == 403 {
            assert!(!b.cookies.contains_key(SESSION));
            return None;
        }
        assert_eq!(self.robots(&mut b, "").await.0, 200);
        let which = self.which(&mut b).await;
        let r = b.send("POST", &self.at("/app.RobotService/Get"), &[JSON], "{}").await;
        Some((which["id"].as_str().unwrap().to_owned(), which["identity"].clone(), r.status))
    }
    async fn which(&self, b: &mut Browser) -> Value {
        let r = b.send("GET", &self.at("/session"), &[], "").await;
        assert_eq!(r.status, 200, "{}", r.body);
        serde_json::from_str(&r.body).unwrap()
    }
}

#[tokio::test]
async fn a_page_signs_in_through_an_issuer_and_is_served_as_somebody() {
    let app = app().await;
    let mut b = Browser::default();
    app.issuer.sign_in_as(&app.holder);
    assert_eq!(app.robots(&mut b, "").await.0, 401, "the wall was open before anybody signed in");

    // The browser goes to the issuer and comes back; the app's own page is
    // where it lands, which this app does not have.
    let r = b.visit(&app.at("/oidc/login?next=/landed")).await;
    assert_eq!(r.url.path(), "/landed");
    let which = app.which(&mut b).await;
    assert_eq!((&which["id"], &which["tenantId"]), (&json!(app.holder), &json!(app.tenant)));
    let identity = which["identity"].as_str().unwrap().to_owned();
    let (status, out) = app.robots(&mut b, &identity).await;
    assert_eq!(status, 200, "{out}");
    assert!(out.contains("arm-01"), "{out}");
    assert_eq!(app.robots(&mut b, "another").await.0, 401, "served for a store of somebody else's");

    // Signed out from the app's own page, and back from the issuer.
    let left = b.cookies.clone();
    let r = b.send("POST", &app.at("/oidc/logout"), &[("origin", &app.url)], "").await;
    b.follow(r).await;
    assert_eq!(app.issuer.logouts().len(), 1);
    b.cookies = left;
    assert_eq!(app.robots(&mut b, "").await.0, 401, "a signed-out browser was still served");

    // The next sign-in opens the same store.
    app.issuer.sign_in_as(&app.holder);
    b.visit(&app.at("/oidc/login")).await;
    assert_eq!(app.which(&mut b).await["identity"], json!(identity));
}

#[tokio::test]
async fn whom_the_issuer_names_is_whom_the_app_knows() {
    let app = app().await;
    // A bound subject is whom it is bound to, narrowed as the binding is,
    // and one that sees less keeps another store.
    let whole = app.sees(&app.holder.clone()).await.unwrap();
    assert_eq!(app.sees("ann@sso").await.unwrap(), whole);
    assert_ne!(whole.2, 403);
    let narrow = app.sees("reader@sso").await.unwrap();
    assert_ne!(narrow.1, whole.1);
    assert_eq!(narrow.2, 403);
    // And nobody else is served: a holder who is not there, a tenant's
    // identifier, a name.
    let stranger = paydirt::format_id(&paydirt_test::id(2, 999)).unwrap();
    for subject in [&stranger, &app.tenant.clone(), "stranger@sso"] {
        assert_eq!(app.sees(subject).await, None, "{subject}");
    }
}

/// A `sub` is a string somebody at the issuer may have chosen. Where the app does
/// not say its holders are the issuer's subjects, one that spells a holder's
/// identifier is nobody, and where it does, it is spelled one way: another
/// spelling would pass by the binding that narrows this one.
#[tokio::test]
async fn a_subject_that_spells_a_holder_is_one_only_where_the_app_says_so() {
    let id = name(holder());
    let bare = app_with(json!({}), json!({}), |c| c, None).await;
    assert_eq!(bare.sees(&id).await, None);

    let mut bindings = json!({});
    bindings[format!("oidc:{id}")] = reader();
    let app = app_with(json!({"bindings": bindings}), json!({"subject_is_holder": true}), |c| c, None).await;
    assert_eq!(app.sees(&id).await.unwrap().2, 403);
    let spelled = [id.to_uppercase(), id.replace('-', ""), format!("urn:uuid:{id}"), format!("{{{id}}}")];
    for other in spelled {
        assert_ne!(other, id);
        assert_eq!(app.sees(&other).await, None, "{other}");
    }
}

/// payday's identity store, as an app asks it: one token, until it is revoked.
async fn tokens() -> (String, Arc<AtomicBool>) {
    let revoked = Arc::new(AtomicBool::new(false));
    let introspect = async |State(revoked): State<Arc<AtomicBool>>| {
        let (status, said) = match revoked.load(Ordering::SeqCst) {
            true => (404, json!({"code": "not_found"})),
            false => (200, json!({
                "tenant": "fleet", "alias": "ann",
                "grant": {"anyTenant": true, "anySet": true, "anyAction": true},
            })),
        };
        (axum::http::StatusCode::from_u16(status).unwrap(), said.to_string())
    };
    let store = axum::Router::new()
        .route("/payday.TokenService/Introspect", post(introspect))
        .with_state(revoked.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, store).await });
    (url, revoked)
}

/// A session is not asked about again. A revoked token, or a certificate whose key
/// is gone, that was exchanged for one goes on as the session.
#[tokio::test]
async fn a_credential_a_session_would_outlive_begins_none_unless_the_app_says_so() {
    let (url, revoked) = tokens().await;
    let bearer = ("authorization", "Bearer opaque");
    let config = |outlive: Option<bool>| {
        let mut v = json!({
            "introspection": {"url": url, "bearer_env": "FLEET_SIGN_IN_BEARER"},
            "bindings": {"remote:fleet/ann": ann(), "mtls:the-peer": ann()},
        });
        if let Some(outlive) = outlive {
            v["sessions_outlive_credentials"] = json!(outlive);
        }
        v
    };
    let app = app_with(config(None), json!({}), |c| c, Some("the-peer")).await;
    let list = app.at("/app.RobotService/List");
    for headers in [&[JSON, bearer][..], &[JSON]] {
        // It is good for a call, and not for a session.
        let mut b = Browser::default();
        assert_eq!(b.send("POST", &list, headers, "{}").await.status, 200);
        let r = b.send("POST", &app.at("/session"), headers, "").await;
        assert_eq!(r.status, 401, "{headers:?}");
        assert!(!r.headers.contains_key("set-cookie"));
    }

    // What the key costs, as the README says it.
    let app = app_with(config(Some(true)), json!({}), |c| c, None).await;
    let list = app.at("/app.RobotService/List");
    let mut b = Browser::default();
    let r = b.send("POST", &app.at("/session"), &[bearer], "").await;
    assert_eq!(r.status, 204, "{}", r.body);
    revoked.store(true, Ordering::SeqCst);
    let r = Browser::default().send("POST", &list, &[JSON, bearer], "{}").await;
    assert_eq!(r.status, 401);
    assert_eq!(app.robots(&mut b, "").await.0, 200);
}

/// A session of nobody is refused as it begins: every call of it would be.
#[tokio::test]
async fn a_binding_of_a_tenant_and_nobody_in_it_signs_nobody_in() {
    let bindings = json!({"oidc:tenant@sso": {"tenant": hex::encode(tenant())}});
    let app = app_with(json!({"bindings": bindings}), json!({}), |c| c, None).await;
    app.issuer.sign_in_as("tenant@sso");
    let mut b = Browser::default();
    let r = b.visit(&app.at("/oidc/login")).await;
    assert_eq!(r.status, 400, "{}", r.body);
    assert!(b.cookies.is_empty());
}

#[tokio::test]
async fn a_call_is_served_beside_a_cookie_that_does_not_read() {
    let app = app().await;
    let mut b = Browser::default();
    app.issuer.sign_in_as("ann@sso");
    b.visit(&app.at("/oidc/login")).await;
    b.cookies.insert("A".into(), "\u{e9}".into());
    let (status, out) = app.robots(&mut b, "").await;
    assert_eq!(status, 200, "{out}");
}

#[tokio::test]
async fn a_cookie_for_plain_http_is_the_one_a_call_is_read_by() {
    let bindings = json!({"oidc:ann@sso": ann()});
    let app = app_with(json!({"bindings": bindings}), json!({}), Cookies::insecure, None).await;
    let mut b = Browser::default();
    app.issuer.sign_in_as("ann@sso");
    b.visit(&app.at("/oidc/login")).await;
    assert_eq!(b.cookies.keys().collect::<Vec<_>>(), ["pd_session"]);
    let left = b.cookies.clone();
    assert_eq!(app.robots(&mut b, "").await.0, 200);
    b.send("DELETE", &app.at("/session"), &[], "").await;
    b.cookies = left;
    let r = b.send("POST", &app.at("/app.RobotService/List"), &[JSON], "{}").await;
    assert_eq!(r.status, 401);
    // Not `Secure`, or a browser on plain HTTP would keep the dead one.
    let cleared = "pd_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0";
    assert_eq!(r.headers["set-cookie"], cleared);
}

/// A page left open is not somebody there: its stream asks whether the session
/// stands, and does not keep it.
#[tokio::test]
async fn a_stream_ends_with_a_session_nobody_uses() {
    let bindings = json!({"oidc:ann@sso": ann()});
    let app = app_with(json!({"bindings": bindings, "session_idle_ms": 1500}), json!({}), |c| c, None).await;
    let mut b = Browser::default();
    app.issuer.sign_in_as("ann@sso");
    b.visit(&app.at("/oidc/login")).await;
    let at = app.at("/app.RobotService/Watch");
    let headers = [("content-type", "application/connect+json"), ("connect-protocol-version", "1")];
    let robots: Value = serde_json::from_str(&app.robots(&mut b, "").await.1).unwrap();
    let watched = json!({"filters": [{"ref": {"id": robots["items"][0]["id"]}}]}).to_string();
    let watched = format!("\0\0\0\0{}{watched}", char::from(watched.len() as u8));
    let watch = b.send("POST", &at, &headers, &watched);
    let r = tokio::time::timeout(Duration::from_secs(20), watch).await.expect("it never ended");
    assert!(r.body.contains("unauthenticated"), "{}", r.body);
    assert_eq!(app.robots(&mut b, "").await.0, 401);
}

#[tokio::test]
async fn a_sign_in_without_sessions_or_at_two_issuers_is_refused_as_it_starts() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let start = |authentication: Value| {
        // SAFETY: as in `app`.
        unsafe { std::env::set_var(SECRET, "the app's secret") };
        let sign_in = json!({
            "issuer": "https://sso.example", "client_id": "fleet",
            "client_secret_env": SECRET, "origin": "https://fleet.example",
        });
        Database::from_store(fixture.store(MODEL, POLICIES).unwrap(), "{}")
            .unwrap()
            .with_authentication(serde_json::from_value(authentication).unwrap())
            .unwrap()
            .with_sign_in(serde_json::from_value(sign_in).unwrap())
            .map(|_| ())
    };
    let oidc = |issuer: &str| json!({"sessions": true, "oidc": {"issuer": issuer, "audience": "fleet"}});
    start(json!({"sessions": true})).unwrap();
    start(oidc("https://sso.example")).unwrap();
    assert!(start(json!({})).unwrap_err().contains("authentication.sessions"));
    assert!(start(oidc("https://other.example")).unwrap_err().contains("one issuer"));
}

/// A session this server no longer has is nobody's: on a method the deployment
/// made public the call is served as one with no cookie is, and the cookie is
/// cleared; on another it is refused, and cleared too.
#[tokio::test]
async fn a_session_that_is_gone_is_nobody_on_a_public_method() {
    let app = app().await;
    let mut b = Browser::default();
    app.issuer.sign_in_as("ann@sso");
    b.visit(&app.at("/oidc/login")).await;
    let left = b.cookies.clone();
    b.send("DELETE", &app.at("/session"), &[], "").await;

    let ask = json!({"ref": {"tenant": {"id": STANDARD.encode(tenant())}}}).to_string();
    let public = app.at("/app.SettingService/Get");
    let nobody = Browser::default().send("POST", &public, &[JSON], &ask).await;
    assert_ne!(nobody.status, 401, "{}", nobody.body);
    assert!(!nobody.headers.contains_key("set-cookie"));

    b.cookies = left.clone();
    let r = b.send("POST", &public, &[JSON], &ask).await;
    assert_eq!((r.status, r.body), (nobody.status, nobody.body.clone()));
    let cleared = format!("{SESSION}=; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=0");
    assert_eq!(r.headers["set-cookie"], cleared);
    assert!(b.cookies.is_empty(), "the page does not send it again");
    let r = b.send("POST", &public, &[JSON], &ask).await;
    assert_eq!((r.status, r.body), (nobody.status, nobody.body));

    b.cookies = left;
    let r = b.send("POST", &app.at("/app.RobotService/List"), &[JSON], "{}").await;
    assert_eq!(r.status, 401, "{}", r.body);
    assert_eq!(r.headers["set-cookie"], cleared);
}

/// payday's "a credential that is no good is nobody on a public method"
/// (`auth/grpc_test.go`): a token nothing holds, a scheme nothing reads and a
/// certificate of nobody here are served as a call with none is, and refused
/// where the method asks who is calling. A token that could not be asked about
/// is neither.
#[tokio::test]
async fn a_credential_that_is_no_good_is_nobody_on_a_public_method() {
    let ask = json!({"ref": {"tenant": {"id": STANDARD.encode(tenant())}}}).to_string();
    let post = async |app: &App, path: &str, authorization: Option<&str>| {
        let mut headers = vec![JSON];
        headers.extend(authorization.map(|v| ("authorization", v)));
        let r = Browser::default().send("POST", &app.at(path), &headers, &ask).await;
        (r.status, r.body)
    };
    const PUBLIC: &str = "/app.SettingService/Get";
    const CLOSED: &str = "/app.RobotService/Get";
    let app = app().await;
    let nobody = post(&app, PUBLIC, None).await;
    assert_ne!(nobody.0, 401, "{}", nobody.1);
    for bad in ["Bearer nope", "Bearer ", "Basic bm9wZTpub3Bl"] {
        assert_eq!(post(&app, PUBLIC, Some(bad)).await, nobody, "{bad}");
        let refused = post(&app, CLOSED, Some(bad)).await;
        assert_eq!(refused.0, 401, "{bad}: {}", refused.1);
    }

    let app = app_with(json!({}), json!({}), |c| c, Some("a-stranger")).await;
    assert_eq!(post(&app, PUBLIC, None).await, nobody);
    assert_eq!(post(&app, CLOSED, None).await.0, 401);

    // Nothing listens there.
    let away = json!({"introspection": {
        "url": "http://127.0.0.1:9/", "bearer_env": "CARGO_MANIFEST_DIR",
    }});
    let app = app_with(away, json!({}), |c| c, None).await;
    for path in [PUBLIC, CLOSED] {
        let r = post(&app, path, Some("Bearer nope")).await;
        assert_eq!(r.0, 503, "{path}: {}", r.1);
    }
}
