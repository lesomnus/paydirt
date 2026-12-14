//! A session cookie read back into evidence, held to payday's
//! `auth/authsession` (`TestACookieTheServerHasForgottenIsCleared`,
//! `TestACallForAnotherStoreIsRefused`, `TestTwoCookiesOfTheNameAreNone`): a
//! key the server no longer holds is refused with the cookie cleared, and a
//! live session is never cleared for being refused otherwise.
use axum::http::{HeaderMap, HeaderValue, header::SET_COOKIE};
use chrono::{Duration as Delta, Utc};
use connectrpc::{ConnectError, ErrorCode, RequestContext};
use paydirt_server::authentication::{Evidence, SESSION_COOKIE, cleared, session};
use paydirt_store::auth::Sessions;
use std::time::Duration;

fn evidence(expires: Option<chrono::DateTime<Utc>>) -> String {
    serde_json::to_string(&Evidence {
        binding: "oidc:user".into(),
        method: "oidc".into(),
        authenticated_at: None,
        expires,
        actions: None,
        tenants: None,
        sets: None,
        scope: String::new(),
    })
    .unwrap()
}

fn ctx(identity: Option<&str>) -> RequestContext {
    let mut h = HeaderMap::new();
    if let Some(v) = identity {
        h.insert("payday-identity", HeaderValue::from_str(v).unwrap());
    }
    RequestContext::new(h)
}

/// The `Set-Cookie` values a refusal carries.
fn said(err: &ConnectError) -> Vec<String> {
    err.response_headers()
        .get_all(SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_owned())
        .collect()
}

fn refused(r: Result<Evidence, ConnectError>) -> ConnectError {
    let err = r.expect_err("served");
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err:?}");
    err
}

#[test]
fn the_clearing_cookie_is_the_one_a_sign_in_sets_gone() {
    assert_eq!(
        cleared(SESSION_COOKIE),
        "__Host-pd_session=; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=0"
    );
}

#[test]
fn a_key_the_server_has_forgotten_is_refused_and_cleared() {
    let sessions = Sessions::default();
    let want = vec![cleared(SESSION_COOKIE)];

    // Never issued.
    let err = refused(session(&sessions, SESSION_COOKIE, &ctx(None), "0123abcd"));
    assert_eq!(said(&err), want);

    // Signed out, whatever page it was asked for.
    let key = sessions
        .issue(evidence(None), "oidc:user".into(), Duration::from_secs(60))
        .unwrap();
    assert!(session(&sessions, SESSION_COOKIE, &ctx(Some("oidc:user")), &key).is_ok());
    sessions.revoke(&key);
    let err = refused(session(
        &sessions,
        SESSION_COOKIE,
        &ctx(Some("other")),
        &key,
    ));
    assert_eq!(said(&err), want);

    // Signed in with a credential that has run out since.
    let key = sessions
        .issue(
            evidence(Some(Utc::now() - Delta::seconds(1))),
            "oidc:user".into(),
            Duration::from_secs(60),
        )
        .unwrap();
    let err = refused(session(&sessions, SESSION_COOKIE, &ctx(None), &key));
    assert_eq!(said(&err), want);

    // Cleared under the name it was read from.
    let err = refused(session(&sessions, "sid", &ctx(None), "0123abcd"));
    assert_eq!(said(&err), vec![cleared("sid")]);
}

#[test]
fn an_expired_session_is_refused_and_cleared() {
    let sessions = Sessions::default();
    let key = sessions
        .issue(evidence(None), "oidc:user".into(), Duration::from_secs(1))
        .unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    let err = refused(session(&sessions, SESSION_COOKIE, &ctx(None), &key));
    assert_eq!(said(&err), vec![cleared(SESSION_COOKIE)]);
}

#[test]
fn a_live_session_refused_for_another_page_keeps_its_cookie() {
    let sessions = Sessions::default();
    let key = sessions
        .issue(evidence(None), "oidc:user".into(), Duration::from_secs(60))
        .unwrap();
    let err = refused(session(
        &sessions,
        SESSION_COOKIE,
        &ctx(Some("other")),
        &key,
    ));
    assert!(said(&err).is_empty(), "a live session was cleared");
    // And it is still served.
    assert!(session(&sessions, SESSION_COOKIE, &ctx(None), &key).is_ok());
}

#[test]
fn a_session_that_cannot_be_read_back_is_not_the_browsers_fault() {
    let sessions = Sessions::default();
    let key = sessions
        .issue(
            "not evidence".into(),
            "oidc:user".into(),
            Duration::from_secs(60),
        )
        .unwrap();
    let err = session(&sessions, SESSION_COOKIE, &ctx(None), &key).expect_err("served");
    assert_eq!(err.code, ErrorCode::Internal);
    assert!(said(&err).is_empty());
}

#[test]
fn a_value_that_is_not_a_cookies_is_not_cleared() {
    let sessions = Sessions::default();
    for key in ["", "a\"b", "a\\b"] {
        let err = refused(session(&sessions, SESSION_COOKIE, &ctx(None), key));
        assert!(said(&err).is_empty(), "{key:?} was cleared");
    }
}
