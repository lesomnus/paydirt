//! payday's `asset/tenants_test.go`, a test for a test, each named after the
//! one it ports: the handler given a rule of which tenants a caller may name.
//! A tenant it refuses is answered as one that is not there, and the store is
//! asked nothing. The bridge's is in `bridge_tests.rs`, the app's in
//! `tests/fleet/assets.rs`.
use super::handler::*;
use super::handler_tests::{
    Chain, Shared, aliases, ask_of, do_, id, refusal, request, seeing, send,
};
use super::tests::{digest_of, new_store, new_tenant, read, upload};
use super::*;
use connectrpc::ConnectError;
use http::{Method, StatusCode};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Stores that count each time a namespace is taken, which every request to a
/// store begins with.
pub(super) struct Using<S>(S, Arc<AtomicUsize>);
impl<S: Stores> Stores for Using<S> {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.store(id)
    }
}

/// `stores`, and how many namespaces were taken since it was last asked.
pub(super) fn using<S: Stores + 'static>(stores: S) -> (Store, impl Fn() -> usize) {
    let n = Arc::new(AtomicUsize::new(0));
    let s = new_store(Arc::new(Using(stores, n.clone())), Options::default());
    (s, move || n.swap(0, Ordering::SeqCst))
}

/// `s`'s handler through `door`, with the aliases `a` and `b`, and `rule` or
/// what a handler told nothing asks.
fn ruled(
    s: &Arc<Store>,
    door: impl Door + 'static,
    rule: Option<TenantRule>,
    a: Tenant,
    b: Tenant,
) -> Handler {
    let h = Handler::new(s.clone(), Arc::new(door))
        .with_aliases(aliases(vec![("a", a), ("b", b)], Default::default()));
    match rule {
        Some(rule) => h.with_tenant_rule(rule),
        None => h,
    }
}

async fn get(h: &Handler, path: &str) -> (StatusCode, Vec<u8>) {
    let (st, _, b) = do_(h, Method::GET, path, b"", &[]).await;
    (st, b)
}
async fn put(h: &Handler, path: &str, content: &[u8]) -> (StatusCode, Vec<u8>) {
    let (st, _, b) = do_(h, Method::POST, path, content, &[]).await;
    (st, b)
}
async fn asks(h: &Handler, path: &str, digest: &str, size: i64) -> (StatusCode, Vec<u8>) {
    let body = ask_of(digest, size);
    let mut r = request(Method::POST, path, body.as_bytes(), &[]);
    let json = http::HeaderValue::from_static("application/json");
    r.headers.insert("content-type", json);
    let (st, _, b, _) = send(h, r).await;
    (st, b)
}

/// A caller of `a` who may see `b` too, on a handler that asks
/// [own_tenant]: `rule`, or nothing said.
async fn holds_the_own_tenant<S: Stores + 'static>(stores: S, rule: Option<TenantRule>) {
    let (s, take) = using(stores);
    let s = Arc::new(s);
    let (a, b) = (new_tenant(), new_tenant());
    let theirs = b"B's own file";
    let d = upload(&s, &b, theirs).await;
    let nobody = digest_of(b"nobody's own");
    let h = ruled(&s, seeing(a, &[b]), rule, a, b);

    // What a digest A does not hold is answered, and an alias of nobody: what
    // every refusal below is to be word for word.
    let not_held = get(&h, &format!("/files/{}/{nobody}", id(&a))).await;
    assert_eq!(not_held.0, StatusCode::NOT_FOUND);
    let no_tenant = put(&h, "/files/@nobody", b"x").await;
    assert_eq!(no_tenant.0, StatusCode::NOT_FOUND);
    take();

    for p in [format!("/files/{}", id(&b)), "/files/@b".into()] {
        for digest in [&d, &nobody] {
            let at = format!("{p}/{digest}");
            for accept in [&[][..], &[("accept", "application/json")]] {
                let (st, hs, body) = do_(&h, Method::GET, &at, b"", accept).await;
                assert_eq!((st, body), not_held, "{at}");
                assert!(!hs.contains_key("location"), "nothing signed");
            }
            let (st, _, _) = do_(&h, Method::HEAD, &at, b"", &[]).await;
            assert_eq!(st, StatusCode::NOT_FOUND);
            let asked = asks(&h, &p, digest, theirs.len() as i64).await;
            assert_eq!(asked, no_tenant, "an ask of {p}");
        }
        for content in [&theirs[..], b"A's, for B"] {
            assert_eq!(put(&h, &p, content).await, no_tenant, "an upload to {p}");
        }
    }
    assert_eq!(take(), 0, "no store was asked anything for a refused call");
    assert!(read(&s, &b, &digest_of(b"A's, for B")).await.is_err());

    // A's own, every way it is named.
    let mine = b"A's own file";
    let named = [
        "/files/_".to_owned(),
        format!("/files/{}", id(&a)),
        "/files/@a".into(),
    ];
    for p in ["/files/".to_owned(), "/files".into()].iter().chain(&named) {
        let (st, body) = put(&h, p, mine).await;
        assert!(st.is_success(), "{p}: {}", String::from_utf8_lossy(&body));
    }
    for p in &named {
        let (st, _) = get(&h, &format!("{p}/{}", digest_of(mine))).await;
        assert!(
            [StatusCode::OK, StatusCode::TEMPORARY_REDIRECT].contains(&st),
            "{p}: {st}"
        );
        let (st, _) = asks(&h, p, &digest_of(b"to come"), 7).await;
        assert_eq!(st, StatusCode::OK, "an ask of {p}");
    }
    assert_ne!(take(), 0);
    assert_eq!(
        read(&s, &b, &d).await.unwrap(),
        theirs,
        "B's file is as it was"
    );
}

/// TestTheOwnTenantRule: on a store that is served from, and on one that signs
/// downloads and uploads.
#[tokio::test]
async fn test_the_own_tenant_rule() {
    holds_the_own_tenant(flob::MemStores::new(), Some(own_tenant())).await;
    holds_the_own_tenant(Shared(Default::default()), Some(own_tenant())).await;
}

/// TestAHandlerToldNothingHoldsTheOwnTenant, whose call with nobody on it is
/// the next test's.
#[tokio::test]
async fn test_a_handler_told_nothing_holds_the_own_tenant() {
    holds_the_own_tenant(flob::MemStores::new(), None).await;
}

/// TestTheOwnTenantRuleAndACallerOfNoTenant: a caller of no tenant is refused
/// every tenant it names, and `_` as without a rule; a call nobody vouched for
/// is asked who it is.
#[tokio::test]
async fn test_the_own_tenant_rule_and_a_caller_of_no_tenant() {
    let (s, take) = using(flob::MemStores::new());
    let s = Arc::new(s);
    let (a, b) = (new_tenant(), new_tenant());
    let d = upload(&s, &a, b"A's").await;
    let at = format!("/files/{}", id(&a));
    take();

    for rule in [own_tenant(), in_scope()] {
        let h = ruled(&s, Chain::default(), Some(rule.clone()), a, b);
        assert_eq!(get(&h, &format!("{at}/{d}")).await.0, StatusCode::NOT_FOUND);
        assert_eq!(put(&h, &at, b"x").await.0, StatusCode::NOT_FOUND);
        let (st, body) = put(&h, "/files/_", b"x").await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(refusal(&body).0, "failed_precondition");

        let h = ruled(&s, Open, Some(rule), a, b);
        assert_eq!(
            get(&h, &format!("{at}/{d}")).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(put(&h, &at, b"x").await.0, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(take(), 0);

    let h = ruled(&s, Open, None, a, b);
    assert_eq!(
        get(&h, &format!("{at}/{d}")).await.0,
        StatusCode::UNAUTHORIZED
    );
    let h = ruled(&s, Open, Some(any_tenant()), a, b);
    assert_eq!(
        get(&h, &format!("{at}/{d}")).await,
        (StatusCode::OK, b"A's".to_vec())
    );
}

/// TestTheRuleOfWhatTheWallLetsACallerSee: a tenant in the scope is admitted
/// and another is not there. The scope of every tenant is Go's alone: here a
/// tenant policy names the tenants it answers.
#[tokio::test]
async fn test_the_rule_of_what_the_wall_lets_a_caller_see() {
    let (s, take) = using(flob::MemStores::new());
    let s = Arc::new(s);
    let (a, b, c) = (new_tenant(), new_tenant(), new_tenant());
    let content = b"everybody's own";
    for t in [&a, &b, &c] {
        upload(&s, t, content).await;
    }
    let (d, nobody) = (digest_of(content), digest_of(b"nobody's"));
    let h = ruled(&s, seeing(a, &[b]), Some(in_scope()), a, b);
    let (ia, ib, ic) = (id(&a), id(&b), id(&c));
    for p in [
        format!("/files/{ia}"),
        format!("/files/{ib}"),
        "/files/@b".into(),
        "/files/_".into(),
    ] {
        assert_eq!(get(&h, &format!("{p}/{d}")).await.0, StatusCode::OK, "{p}");
        assert!(put(&h, &p, b"more").await.0.is_success(), "{p}");
    }
    let not_held = get(&h, &format!("/files/{ia}/{nobody}")).await;
    take();
    for digest in [&d, &nobody] {
        assert_eq!(get(&h, &format!("/files/{ic}/{digest}")).await, not_held);
        let (st, _) = asks(&h, &format!("/files/{ic}"), digest, content.len() as i64).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
    }
    assert_eq!(
        put(&h, &format!("/files/{ic}"), b"into C").await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(take(), 0, "nothing asked of C's namespace");
}

/// TestARuleByMethod: whoever may see B downloads its files, and only its own
/// uploads or asks; and an app's own question is asked, its error answered as
/// it is.
#[tokio::test]
async fn test_a_rule_by_method() {
    let (s, take) = using(flob::MemStores::new());
    let s = Arc::new(s);
    let (a, b) = (new_tenant(), new_tenant());
    let d = upload(&s, &b, b"B's").await;
    let at = format!("/files/{}", id(&b));

    let h = ruled(
        &s,
        seeing(a, &[b]),
        Some(by_method(own_tenant(), in_scope())),
        a,
        b,
    );
    assert_eq!(
        get(&h, &format!("{at}/{d}")).await,
        (StatusCode::OK, b"B's".to_vec())
    );
    take();
    assert_eq!(put(&h, &at, b"into B").await.0, StatusCode::NOT_FOUND);
    assert_eq!(asks(&h, &at, &d, 3).await.0, StatusCode::NOT_FOUND);
    assert_eq!(take(), 0);
    assert_eq!(put(&h, "/files/_", b"into A").await.0, StatusCode::CREATED);

    // Downloads open to whoever the door admits, uploads not.
    let h = ruled(
        &s,
        seeing(a, &[]),
        Some(by_method(own_tenant(), any_tenant())),
        a,
        b,
    );
    assert_eq!(get(&h, &format!("{at}/{d}")).await.0, StatusCode::OK);
    assert_eq!(put(&h, &at, b"into B").await.0, StatusCode::NOT_FOUND);

    let asked = Arc::new(AtomicUsize::new(0));
    let n = asked.clone();
    let shares = tenants_by(move |caller, t| {
        n.fetch_add(1, Ordering::SeqCst);
        assert_eq!(caller.tenant, Some(a));
        async move {
            match t {
                t if t == b => Ok(true),
                t if t == a => Ok(false),
                _ => Err(ConnectError::unavailable("the sharing table is away")),
            }
        }
    });
    let h = ruled(&s, seeing(a, &[]), Some(shares), a, b);
    assert_eq!(get(&h, &format!("{at}/{d}")).await.0, StatusCode::OK);
    assert_eq!(put(&h, "/files/_", b"x").await.0, StatusCode::NOT_FOUND);
    let (st, body) = get(&h, &format!("/files/{}/{d}", id(&new_tenant()))).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refusal(&body).1, "the sharing table is away");
    assert_eq!(asked.load(Ordering::SeqCst), 3);
}
