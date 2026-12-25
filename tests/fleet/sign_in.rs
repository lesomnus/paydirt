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
use paydirt_server::{Serving, axum, connect_service, webcall::Door};
use paydirt_store::{Call, Scope};
use paydirt_test::oidc::{Browser, Client, Issuer};
use serde_json::{Value, json};
use std::sync::Arc;

const SECRET: &str = "FLEET_SIGN_IN_SECRET";

struct App {
    url: String,
    issuer: Issuer,
    holder: String,
    tenant: String,
    _fixture: paydirt_test::Fixture,
}
/// The fleet app with a robot in it and a page's sign-in on it, and the issuer.
async fn app() -> App {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, holder) = (paydirt_test::id(1, 350), paydirt_test::id(2, 351));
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
    }
    // Subjects that are no identifier of this app's, bound to one that is and to
    // a device's narrowed credential.
    let ann = json!({"tenant": hex::encode(tenant), "actor": hex::encode(holder)});
    let read = json!({"tenant": hex::encode(tenant), "methods": ["/app.RobotService/List"]});
    let authentication = serde_json::from_value(json!({
        "bindings": {"oidc:ann@sso": ann, "oidc:reader@sso": read}, "sessions": true,
    }));
    let sign_in = serde_json::from_value(json!({
        "issuer": issuer.url, "client_id": "fleet", "client_secret_env": SECRET, "origin": url,
    }));
    let db = Database::from_store(store, "{}")
        .unwrap()
        .with_authentication(authentication.unwrap())
        .unwrap()
        .with_sign_in(sign_in.unwrap())
        .unwrap();
    let serving = Serving::default();
    let calls = Arc::new(router(db.clone(), "sign-in".into()));
    let door = Door::new(calls.clone(), &serving).unwrap();
    let served = db
        .sign_in_routes(&door)
        .fallback_service(connect_service(calls, &serving).unwrap());
    tokio::spawn(async move { axum::serve(listener, served).await });
    let name = |id: [u8; 16]| paydirt::format_id(&id).unwrap();
    App { url, issuer, holder: name(holder), tenant: name(tenant), _fixture: fixture }
}
impl App {
    fn at(&self, path: &str) -> String {
        format!("{}{path}", self.url)
    }
    async fn robots(&self, b: &mut Browser, identity: &str) -> (u16, String) {
        let mut headers = vec![("content-type", "application/json")];
        if !identity.is_empty() {
            headers.push(("payday-identity", identity));
        }
        let r = b.send("POST", &self.at("/app.RobotService/List"), &headers, "{}").await;
        (r.status, r.body)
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
    let sees = async |subject: &str| {
        let mut b = Browser::default();
        app.issuer.sign_in_as(subject);
        let r = b.visit(&app.at("/oidc/login")).await;
        if r.status == 403 {
            assert!(!b.cookies.contains_key("__Host-pd_session"));
            return None;
        }
        assert_eq!(app.robots(&mut b, "").await.0, 200);
        let which = app.which(&mut b).await;
        let r = b
            .send("POST", &app.at("/app.RobotService/Get"), &[("content-type", "application/json")], "{}")
            .await;
        Some((which["id"].as_str().unwrap().to_owned(), which["identity"].clone(), r.status))
    };
    // A bound subject is whom it is bound to, narrowed as the binding is,
    // and one that sees less keeps another store.
    let whole = sees(&app.holder.clone()).await.unwrap();
    assert_eq!(sees("ann@sso").await.unwrap(), whole);
    assert_ne!(whole.2, 403);
    let narrow = sees("reader@sso").await.unwrap();
    assert_ne!(narrow.1, whole.1);
    assert_eq!(narrow.2, 403);
    // And nobody else is served: a holder who is not there, a tenant's
    // identifier, a name.
    let stranger = paydirt::format_id(&paydirt_test::id(2, 999)).unwrap();
    for subject in [&stranger, &app.tenant.clone(), "stranger@sso"] {
        assert_eq!(sees(subject).await, None, "{subject}");
    }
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
