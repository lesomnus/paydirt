//! A page's sign-in, end to end over HTTP: `/session` as payday's
//! `authsession` answers it (`authsession_test.go`), and the way through an
//! issuer as its `authoidc.Page` holds it (`page_test.go`), at the issuer of
//! `paydirt_test::oidc`.
use axum::http::StatusCode;
use connectrpc::ConnectError;
use paydirt_server::sign_in::{
    Config, Page,
    session::{Cookies, Who, identity, routes},
};
use paydirt_store::auth::Sessions;
use paydirt_test::oidc::{Answer, Browser, Client, Issuer};
use serde_json::{Value, json};
use std::time::Duration;

const SESSION: &str = "__Host-pd_session";
const FLOW: &str = "__Host-pd_oidc";
const ELSEWHERE: &str = "http://elsewhere.example";

fn who(id: &str) -> Who {
    Who {
        principal: format!("the principal of {id}"),
        identity: identity(id, "", None, None, None),
        id: id.into(),
        ..Default::default()
    }
}

/// A principal of a tenant and of nobody in it.
fn nobody() -> Who {
    Who {
        id: String::new(),
        tenant: "acme".into(),
        ..who("nobody")
    }
}

struct App {
    url: String,
    issuer: Issuer,
    cookies: Cookies,
}
/// An app with both sign-ins on it: a form that believes its body, and an
/// issuer that knows everybody, of whom the app does not serve `stranger`.
async fn app() -> App {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let issuer = Issuer::start().await;
    // SAFETY: the one value every test of this file gives it.
    unsafe { std::env::set_var("SIGN_IN_TEST_SECRET", "a secret: +/%") };
    let page = Page::new(Config {
        issuer: issuer.url.clone(),
        client_id: "the app".into(),
        client_secret_env: "SIGN_IN_TEST_SECRET".into(),
        origin: url.clone(),
        subject_is_holder: false,
    })
    .unwrap();
    issuer.register(Client {
        id: "the app".into(),
        secret: "a secret: +/%".into(),
        redirect: page.redirect().into(),
        post_logout: format!("{url}/"),
    });
    issuer.sign_in_as("alice");
    let cookies = Cookies::new(Sessions::default()).origins(&[
        "http://named.example".into(),
        "http://slashed.example/".into(),
    ]);
    let form = routes(cookies.clone(), |_, body| async move {
        match std::str::from_utf8(&body).unwrap() {
            "" => Err(ConnectError::unauthenticated("the reason")),
            "down" => Err(ConnectError::unavailable("the reason")),
            "nobody" => Ok(nobody()),
            id => Ok(who(id)),
        }
    });
    let oidc = page.routes(cookies.clone(), |c| async move {
        match c.subject.as_str() {
            "stranger" => Err(ConnectError::permission_denied("the reason")),
            "nobody" => Ok(nobody()),
            id => {
                assert!(c.authenticated_at.is_some());
                Ok(who(id))
            }
        }
    });
    tokio::spawn(async move { axum::serve(listener, form.merge(oidc)).await });
    App {
        url,
        issuer,
        cookies,
    }
}
impl App {
    fn at(&self, path: &str) -> String {
        format!("{}{path}", self.url)
    }
    /// Who the browser is signed in as, as a page asks.
    async fn holds(&self, b: &mut Browser) -> Option<String> {
        let r = b.send("GET", &self.at("/session"), &[], "").await;
        if r.status == 401 {
            return None;
        }
        assert_eq!(r.status, 200);
        let v: Value = serde_json::from_str(&r.body).unwrap();
        Some(v["id"].as_str().unwrap().into())
    }
    async fn refused(&self, b: &mut Browser, r: &Answer, status: u16) {
        assert_eq!(r.status, status, "{}", r.body);
        assert!(!r.body.contains("reason"), "{}", r.body);
        assert_eq!(self.holds(b).await, None);
        assert!(!b.cookies.contains_key(FLOW), "the flow was left");
    }
}
fn set_cookie(r: &Answer) -> &str {
    r.headers["set-cookie"].to_str().unwrap()
}

#[tokio::test]
async fn a_session_is_begun_asked_and_ended_at_one_endpoint() {
    let app = app().await;
    let mut b = Browser::default();
    let at = app.at("/session");
    let r = b.send("POST", &at, &[], "bob").await;
    assert_eq!((r.status, r.body.as_str()), (204, ""));
    let set = set_cookie(&r);
    assert!(set.starts_with(&format!("{SESSION}=")), "{set}");
    assert!(
        set.ends_with("; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=43199")
            || set.ends_with("; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=43200"),
        "{set}"
    );

    let r = b.send("GET", &at, &[], "").await;
    assert_eq!(r.headers["cache-control"], "no-store");
    let v: Value = serde_json::from_str(&r.body).unwrap();
    let name = identity("bob", "", None, None, None);
    assert_eq!(v, json!({"identity": name, "id": "bob", "tenantId": ""}));

    let key = b.cookies[SESSION].clone();
    let r = b.send("DELETE", &at, &[], "").await;
    assert_eq!(r.status, 204);
    assert!(b.cookies.is_empty());
    assert!(app.cookies.sessions().open(&key, []).is_err());

    // A key nothing holds is cleared; no key, and two of them, are nobody's.
    b.cookies.insert(SESSION.into(), key.clone());
    let r = b.send("GET", &at, &[], "").await;
    assert_eq!(r.status, 401);
    assert!(b.cookies.is_empty(), "the dead key was left in the browser");
    let twice = format!("{SESSION}={key}; {SESSION}={key}");
    let r = b.send("GET", &at, &[("cookie", &twice)], "").await;
    assert_eq!(r.status, 401);
    assert!(!r.headers.contains_key("set-cookie"));
}

/// payday's `KeyOf`: `net/http` reads a `Cookie` pair by pair.
#[tokio::test]
async fn a_cookie_that_does_not_read_hides_itself_and_no_other() {
    let app = app().await;
    let mut b = Browser::default();
    b.send("POST", &app.at("/session"), &[], "bob").await;
    let key = b.cookies[SESSION].clone();
    // Another page of this host set it.
    b.cookies.insert("A".into(), "\u{e9}".into());
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("bob"));
    // Two of the name are none, though one of them does not read.
    let twice = format!("\u{e9}; {SESSION}={key}");
    b.cookies.insert(SESSION.into(), twice);
    assert_eq!(app.holds(&mut b).await, None);
    // And a sign-out beside it is one.
    b.cookies.insert(SESSION.into(), key.clone());
    let r = b.send("DELETE", &app.at("/session"), &[], "").await;
    assert_eq!(r.status, 204);
    assert!(app.cookies.sessions().open(&key, []).is_err());
}

#[tokio::test]
async fn a_session_nobody_uses_ends_and_a_stream_is_no_use_of_it() {
    let sessions = Sessions::default();
    let cookies = Cookies::new(sessions.clone()).idle(Some(Duration::from_secs(1)));
    let set = cookies.mint(who("bob")).unwrap();
    let set = set.to_str().unwrap();
    let key = set.split_once('=').unwrap().1.split_once(';').unwrap().0;
    let nap = || tokio::time::sleep(Duration::from_millis(600));
    nap().await;
    assert!(sessions.open(key, []).is_ok());
    nap().await;
    assert!(sessions.peek(key, []).is_ok(), "a use did not renew it");
    nap().await;
    assert!(sessions.open(key, []).is_err(), "a look renewed it");
}

#[tokio::test]
async fn a_sign_in_that_is_refused_says_nothing_of_why() {
    let app = app().await;
    let mut b = Browser::default();
    let at = app.at("/session");
    let long = "x".repeat(65 << 10);
    for (body, status) in [
        ("", 401),
        ("nobody", 401),
        ("down", 503),
        (long.as_str(), 413),
    ] {
        let r = b.send("POST", &at, &[], body).await;
        app.refused(&mut b, &r, status).await;
        assert!(!r.headers.contains_key("set-cookie"));
    }
}

#[tokio::test]
async fn a_page_of_another_site_signs_nobody_in() {
    let app = app().await;
    let host = app.url.clone();
    let cases: &[(&[(&str, &str)], u16)] = &[
        (&[("origin", ELSEWHERE)], 403),
        (&[("origin", "null")], 403),
        (&[("sec-fetch-site", "cross-site")], 403),
        (&[("sec-fetch-site", "same-site"), ("origin", &host)], 403),
        (&[("origin", &host)], 204),
        (
            &[("sec-fetch-site", "same-origin"), ("origin", "null")],
            204,
        ),
        (
            &[
                ("sec-fetch-site", "cross-site"),
                ("origin", "http://named.example"),
            ],
            204,
        ),
    ];
    for (headers, status) in cases {
        let r = Browser::default()
            .send("POST", &app.at("/session"), headers, "bob")
            .await;
        assert_eq!(r.status, *status, "{headers:?}");
    }
}

#[test]
fn a_session_ends_with_what_it_was_signed_in_with() {
    let cookies = Cookies::new(Sessions::default()).insecure();
    let until = chrono::Utc::now() + chrono::TimeDelta::seconds(90);
    let set = cookies
        .mint(Who {
            until: Some(until),
            ..who("bob")
        })
        .unwrap();
    let set = set.to_str().unwrap();
    assert!(set.starts_with("pd_session="), "{set}");
    assert!(!set.contains("Secure"), "{set}");
    let age: i64 = set.rsplit_once('=').unwrap().1.parse().unwrap();
    assert!((85..=90).contains(&age), "{set}");
    // And one that names nobody is none.
    assert!(cookies.mint(Who::default()).is_err());
    let nothing = cookies.lifetime(Duration::ZERO);
    assert!(nothing.mint(who("bob")).is_err());
}

#[test]
fn an_identity_is_the_name_payday_gives_the_same_session() {
    // SHA-256 of what Go's `encoding/json` writes of `authsession.seen`.
    let actions = Some(vec!["/y".into(), "/x".into(), "/y".into()]);
    assert_eq!(
        identity("a", "t", None, Some(vec![]), actions),
        "f8a366f8a54609d9"
    );
}

#[tokio::test]
async fn a_browser_comes_back_from_the_issuer_signed_in_and_signs_out_of_both() {
    let app = app().await;
    let mut b = Browser::default();
    // Somebody else's session in this browser, which the sign-in ends.
    b.send("POST", &app.at("/session"), &[], "bob").await;
    let before = b.cookies[SESSION].clone();

    let r = b
        .send("GET", &app.at("/oidc/login?next=/landed?a=b%20c"), &[], "")
        .await;
    assert_eq!(r.status, 302);
    let flow = b.cookies[FLOW].clone();
    let to = r.location().unwrap();
    let state = to.query_pairs().find(|(k, _)| k == "state").unwrap().1;
    assert!(!flow.contains(&*state));
    let r = b.follow(r).await;
    assert_eq!(r.url.as_str(), app.at("/landed?a=b%20c"));
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));
    assert!(!b.cookies.contains_key(FLOW));
    assert!(app.cookies.sessions().open(&before, []).is_err());

    // Another site's page signs nobody out.
    let at = app.at("/oidc/logout");
    for headers in [
        &[("origin", ELSEWHERE)][..],
        &[("origin", "null"), ("sec-fetch-site", "cross-site")],
        &[],
    ] {
        let r = b.send("POST", &at, headers, "").await;
        assert_eq!(r.status, 403, "{headers:?}");
        assert!(!r.headers.contains_key("set-cookie"));
    }
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));

    let r = b.send("POST", &at, &[("origin", &app.url)], "").await;
    assert_eq!(r.status, 303);
    let r = b.follow(r).await;
    assert_eq!(r.url.as_str(), app.at("/"));
    assert_eq!(app.holds(&mut b).await, None);
    let out = app.issuer.logouts();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["id_token_hint"].matches('.').count(), 2);

    // Signed out twice is signed out, and the issuer is not asked again.
    let own = [("origin", "null"), ("sec-fetch-site", "same-origin")];
    let r = b.send("POST", &at, &own, "").await;
    assert_eq!(r.location().unwrap().as_str(), app.at("/"));
}

#[tokio::test]
async fn a_browser_lands_on_this_origin_and_nowhere_else() {
    let app = app().await;
    for next in [
        "https://elsewhere.example/",
        "//elsewhere.example/",
        "/%5Celsewhere.example/",
        "/.//elsewhere.example/",
        "/%09/elsewhere.example/",
        "elsewhere",
        "",
    ] {
        let at = app.at(&format!("/oidc/login?next={next}"));
        let r = Browser::default().visit(&at).await;
        assert_eq!(r.url.as_str(), app.at("/"), "{next}");
    }
}

#[tokio::test]
async fn a_callback_that_is_not_this_browsers_is_refused() {
    let app = app().await;
    let login = app.at("/oidc/login");
    // The victim is sent the attacker's callback, whole.
    let mut attacker = Browser::default();
    let r = attacker.send("GET", &login, &[], "").await;
    let r = attacker
        .send("GET", r.location().unwrap().as_str(), &[], "")
        .await;
    let theirs = r.location().unwrap();
    let mut b = Browser::default();
    let r = b.visit(theirs.as_str()).await;
    app.refused(&mut b, &r, 400).await;
    // Nor with a flow of their own under way.
    b.send("GET", &login, &[], "").await;
    let r = b.visit(theirs.as_str()).await;
    app.refused(&mut b, &r, 400).await;
    // Nor with a flow's cookie that was touched.
    let flow = attacker.cookies[FLOW].clone();
    let last = if flow.ends_with('A') { "B" } else { "A" };
    b.cookies
        .insert(FLOW.into(), format!("{last}{}", &flow[1..]) + last);
    let r = b.visit(theirs.as_str()).await;
    app.refused(&mut b, &r, 400).await;
    // It is the attacker's own, once: the code is spent.
    let flow = attacker.cookies.clone();
    let r = attacker.visit(theirs.as_str()).await;
    assert_eq!(r.url.as_str(), app.at("/"));
    let mut again = Browser::default();
    again.cookies = flow;
    let r = again.visit(theirs.as_str()).await;
    app.refused(&mut again, &r, 400).await;
}

#[tokio::test]
async fn an_answer_that_is_not_the_issuers_is_refused() {
    let app = app().await;
    let mut b = Browser::default();
    type Edit = fn(&mut std::collections::BTreeMap<String, String>);
    let edits: [Edit; 4] = [
        |a| drop(a.insert("iss".into(), ELSEWHERE.into())),
        |a| drop(a.remove("iss")),
        |a| drop(a.remove("code")),
        |a| drop(a.insert("code".into(), "another".into())),
    ];
    for edit in edits {
        app.issuer.answer(edit);
        let r = b.visit(&app.at("/oidc/login")).await;
        app.refused(&mut b, &r, 400).await;
    }
    app.issuer.answer(|_| {});
    // Nobody is signed in at the issuer.
    app.issuer.sign_in_as("");
    let r = b.visit(&app.at("/oidc/login")).await;
    app.refused(&mut b, &r, 400).await;
}

#[tokio::test]
async fn an_id_token_is_held_to_what_a_relying_party_owes() {
    let app = app().await;
    let mut b = Browser::default();
    let long_ago = 1_000_000_000_i64;
    for (claim, value) in [
        ("iss", json!(ELSEWHERE)),
        ("aud", json!("another app")),
        ("aud", json!(["the app", "another app"])),
        ("azp", json!("another app")),
        ("exp", json!(long_ago)),
        ("exp", Value::Null),
        ("nbf", json!(long_ago * 4)),
        ("nonce", json!("another")),
        ("nonce", Value::Null),
        ("at_hash", json!("another")),
        ("sub", json!("")),
        ("auth_time", json!(long_ago * 4)),
    ] {
        let edit = value.clone();
        app.issuer.claims(move |c| {
            if edit.is_null() {
                c.as_object_mut().unwrap().remove(claim);
            } else {
                c[claim] = edit.clone();
            }
        });
        let r = b.visit(&app.at("/oidc/login")).await;
        assert_eq!(r.status, 400, "{claim} {value}");
        app.refused(&mut b, &r, 400).await;
    }
    // Several audiences, and this party named: served.
    app.issuer.claims(|c| {
        c["aud"] = json!(["the app", "another app"]);
        c["azp"] = json!("the app");
    });
    b.visit(&app.at("/oidc/login")).await;
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));
}

#[tokio::test]
async fn keys_rotate_and_a_stranger_is_told_so() {
    let app = app().await;
    let mut b = Browser::default();
    app.issuer.sign_in_as("stranger");
    let r = b.visit(&app.at("/oidc/login")).await;
    app.refused(&mut b, &r, 403).await;
    app.issuer.sign_in_as("nobody");
    let r = b.visit(&app.at("/oidc/login")).await;
    app.refused(&mut b, &r, 400).await;
    // A key not among those kept is asked for, at most once a second.
    app.issuer.rotate();
    app.issuer.sign_in_as("alice");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    b.visit(&app.at("/oidc/login")).await;
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));
}

#[tokio::test]
async fn an_issuer_that_does_not_answer_is_not_the_browsers_fault() {
    let app = app().await;
    let mut b = Browser::default();
    app.issuer.down(true);
    let r = b.visit(&app.at("/oidc/login")).await;
    app.refused(&mut b, &r, 502).await;
    // Down for five seconds more, whatever it says meanwhile.
    app.issuer.down(false);
    let r = b.visit(&app.at("/oidc/login")).await;
    assert_eq!(r.status, StatusCode::BAD_GATEWAY);
    tokio::time::sleep(Duration::from_millis(5100)).await;
    // And while it exchanges the code, once discovery is known.
    let r = b.send("GET", &app.at("/oidc/login"), &[], "").await;
    let r = b.send("GET", r.location().unwrap().as_str(), &[], "").await;
    app.issuer.down(true);
    let r = b.follow(r).await;
    app.refused(&mut b, &r, 502).await;
}

#[test]
fn a_configuration_that_cannot_hold_is_refused_as_it_is_read() {
    // SAFETY: as in `app`.
    unsafe { std::env::set_var("SIGN_IN_TEST_SECRET", "a secret: +/%") };
    let good = json!({
        "issuer": "https://sso.example", "client_id": "app",
        "client_secret_env": "SIGN_IN_TEST_SECRET", "origin": "https://app.example",
    });
    let page =
        |v: Value| Page::new(serde_json::from_value(v).unwrap()).map(|p| p.redirect().to_owned());
    assert_eq!(
        page(good.clone()).unwrap(),
        "https://app.example/oidc/callback"
    );
    for (key, value) in [
        ("issuer", "http://sso.example"),
        ("client_id", ""),
        ("client_secret_env", "SIGN_IN_TEST_NOT_SET"),
        ("origin", "http://app.example"),
        ("origin", "https://app.example/path"),
    ] {
        let mut bad = good.clone();
        bad[key] = json!(value);
        assert!(page(bad).unwrap_err().contains(key));
    }
}

/// payday's TestOnlyGetPostAndDelete.
#[tokio::test]
async fn a_session_is_got_posted_and_deleted_and_nothing_else() {
    let app = app().await;
    let mut b = Browser::default();
    b.send("POST", &app.at("/session"), &[], "alice").await;
    for method in ["PUT", "PATCH", "HEAD"] {
        let r = b.send(method, &app.at("/session"), &[], "").await;
        assert_eq!(r.status, 405, "{method}");
        assert_eq!(r.headers["allow"], "GET, POST, DELETE", "{method}");
    }
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));
}

/// payday's TestASignInEndsTheSessionTheBrowserHeldBefore, of two sign-ins
/// through the issuer.
#[tokio::test]
async fn a_sign_in_ends_the_session_the_browser_held_before() {
    let app = app().await;
    let mut b = Browser::default();
    let login = app.at("/oidc/login");
    b.visit(&login).await;
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("alice"));
    let before = b.cookies[SESSION].clone();
    assert!(app.cookies.sessions().open(&before, []).is_ok());

    app.issuer.sign_in_as("bob");
    b.visit(&login).await;
    assert_eq!(app.holds(&mut b).await.as_deref(), Some("bob"));
    assert_ne!(b.cookies[SESSION], before);
    assert!(app.cookies.sessions().open(&before, []).is_err());
}

/// payday's TestWhereASignOutIsPostedFrom: this app's own page, one of an
/// origin the app named, and `null` where the browser says it is this origin.
#[tokio::test]
async fn a_sign_out_is_posted_from_an_origin_of_the_apps() {
    let app = app().await;
    let mut wrong = Vec::new();
    for (what, origin, site, ok) in [
        (
            "one the app named",
            "http://named.example",
            "same-site",
            true,
        ),
        (
            "another, named with a slash",
            "http://slashed.example",
            "",
            true,
        ),
        (
            "one it did not name",
            "http://other.example",
            "same-site",
            false,
        ),
        (
            "a named host under another scheme",
            "https://named.example",
            "",
            false,
        ),
        ("null of this origin", "null", "same-origin", true),
        ("null, and nothing said", "null", "", false),
        (
            "null of another host of the site",
            "null",
            "same-site",
            false,
        ),
        ("null of another site", "null", "cross-site", false),
        ("another, whatever it says", ELSEWHERE, "same-origin", false),
    ] {
        let mut b = Browser::default();
        b.send("POST", &app.at("/session"), &[], "alice").await;
        let key = b.cookies[SESSION].clone();
        let mut headers = vec![("origin", origin)];
        if !site.is_empty() {
            headers.push(("sec-fetch-site", site));
        }
        let r = b.send("POST", &app.at("/oidc/logout"), &headers, "").await;
        let held = app.cookies.sessions().open(&key, []).is_ok();
        if (r.status, held) != if ok { (303, false) } else { (403, true) } {
            wrong.push(format!("{what}: {}, and held: {held}", r.status));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
