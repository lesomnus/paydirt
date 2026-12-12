//! The web listener's answer to a page on another origin, held to payday's
//! `web.Cors` and to its tests (`web/cors_test.go`, and the cross-origin cases
//! of `web/web_test.go`): a named origin may send every method payday's HTTP
//! handlers take and every request header payday's page package sends, and
//! read what they answer with; an origin nobody named gets nothing.
use axum::{Router, http::HeaderMap, routing::any};
use paydirt::asset::{
    Asset, Options, Store, flob,
    handler::{Admitted, Call, Door, Handler, Next, Said},
};
use paydirt::spin::{Lease, Workers};
use paydirt_server::{Host, Serving, Web};
use reqwest::{Method, StatusCode, header};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

const NAMED: &str = "http://localhost:5173";
const TENANT: [u8; 16] = [7; 16];

/// A door that admits every call as of [TENANT].
struct Admits;

impl Door for Admits {
    fn call<'a>(
        &'a self,
        call: Call<'a>,
        next: Next<'a>,
    ) -> flob::BoxFuture<'a, (Result<Asset, connectrpc::ConnectError>, Said)> {
        Box::pin(async move {
            let admitted = Admitted {
                tenant: Some(TENANT),
            };
            (next(admitted, call.request).await, Said::default())
        })
    }
}

/// A server with a web listener that names [NAMED], serving the file handler
/// and an app route, `/seen`, that keeps the headers of what reached it.
struct Served {
    primary: String,
    web: String,
    seen: Arc<Mutex<Vec<HeaderMap>>>,
}

fn free_port() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn served() -> Served {
    served_reading(None).await.unwrap()
}

/// [served], with the app reading its account from `account` when it names one.
async fn served_reading(account: Option<&str>) -> Result<Served, String> {
    let stores: Arc<dyn flob::Stores> = Arc::new(flob::MemStores::new());
    let store = Arc::new(Store::new(stores, Options::default()).unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();
    let app = Router::new()
        .route(
            "/seen",
            any(move |h: HeaderMap| {
                let kept = kept.clone();
                async move {
                    kept.lock().unwrap().push(h);
                    "seen"
                }
            }),
        )
        .merge(paydirt_server::assets::router(Handler::new(
            store,
            Arc::new(Admits),
        )));
    let web = free_port();
    let host = Host::bind_with_routes(
        "127.0.0.1:0".parse().unwrap(),
        Serving {
            web: Some(Web {
                listen: web,
                origins: vec![NAMED.into()],
                tls: None,
                account_header: account.map(str::to_owned),
            }),
            ..Default::default()
        },
        "cors-test",
        connectrpc::Router::new(),
        app,
    )
    .await
    .map_err(|e| e.to_string())?;
    let primary = host.local_addr().unwrap();
    tokio::spawn(Workers::default().run(
        Lease::Local,
        std::future::pending(),
        move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));
    Ok(Served {
        primary: format!("http://{primary}"),
        web: format!("http://{web}"),
        seen,
    })
}

/// What a browser asks before a request from `origin` that is not a simple
/// one, at `path` of the web listener.
async fn ask(
    s: &Served,
    origin: &str,
    path: &str,
    method: &str,
    headers: &[&str],
) -> reqwest::Response {
    let mut r = reqwest::Client::new()
        .request(Method::OPTIONS, format!("{}{path}", s.web))
        .header(header::ORIGIN, origin)
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, method);
    if !headers.is_empty() {
        r = r.header(header::ACCESS_CONTROL_REQUEST_HEADERS, headers.join(","));
    }
    r.send().await.unwrap()
}

/// A preflight from [NAMED], and the methods and request headers it is
/// answered with, in lower case.
async fn preflight(s: &Served, method: &str, headers: &[&str]) -> (Vec<String>, Vec<String>) {
    let res = ask(s, NAMED, "/anywhere", method, headers).await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let list = |h| {
        res.headers()
            .get(h)
            .map(|v| v.to_str().unwrap().to_lowercase())
            .unwrap_or_default()
            .split(", ")
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    (
        list(header::ACCESS_CONTROL_ALLOW_METHODS),
        list(header::ACCESS_CONTROL_ALLOW_HEADERS),
    )
}

fn value<'a>(res: &'a reqwest::Response, h: header::HeaderName) -> Option<&'a str> {
    res.headers().get(h).map(|v| v.to_str().unwrap())
}

/// The lists themselves, which are payday's `web.Cors`'s: a preflight is
/// answered with them whatever it asks, for two hours, with credentials.
#[tokio::test]
async fn a_named_origin_is_answered_with_paydays_lists() {
    let s = served().await;
    for asked in [&["authorization"][..], &["x-not-payday"], &[]] {
        let res = ask(&s, NAMED, "/anywhere", "PUT", asked).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT, "{asked:?}");
        assert_eq!(
            value(&res, header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(NAMED)
        );
        assert_eq!(
            value(&res, header::ACCESS_CONTROL_ALLOW_METHODS),
            Some("GET, POST, PUT, PATCH, DELETE")
        );
        assert_eq!(
            value(&res, header::ACCESS_CONTROL_ALLOW_HEADERS),
            Some(
                "Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, Grpc-Timeout, \
                 X-Grpc-Web, X-User-Agent, authorization, payday-identity, payday-presence, \
                 payday-subject, payday-recorded, payday-reason-bin, Range, If-None-Match, \
                 paydirt-tenant"
            ),
            "{asked:?}"
        );
        assert_eq!(
            value(&res, header::ACCESS_CONTROL_EXPOSE_HEADERS),
            Some(
                "Grpc-Status, Grpc-Message, Grpc-Status-Details-Bin, ETag, Content-Range, Accept-Ranges"
            )
        );
        assert_eq!(value(&res, header::ACCESS_CONTROL_MAX_AGE), Some("7200"));
        assert_eq!(
            value(&res, header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
            Some("true")
        );
        assert!(
            res.headers()
                .get_all(header::VARY)
                .iter()
                .any(|v| v.to_str().unwrap().eq_ignore_ascii_case("origin"))
        );
    }
}

/// TestANamedOriginMayUseCookies: a request from a named origin is answered
/// with that origin, never `*`, and with credentials -- which is what a
/// session's cookie is carried in.
#[tokio::test]
async fn a_named_origin_may_use_cookies() {
    let s = served().await;
    let res = reqwest::Client::new()
        .post(format!("{}/seen", s.web))
        .header(header::ORIGIN, NAMED)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        value(&res, header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(NAMED)
    );
    assert_eq!(
        value(&res, header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
        Some("true")
    );
    assert_ne!(value(&res, header::ACCESS_CONTROL_ALLOW_ORIGIN), Some("*"));
}

/// TestThePreflightSaysItTooBecauseThatIsWhatTheBrowserAsks: a credentialed
/// request is refused at the preflight, before it is made, so the preflight
/// says it too.
#[tokio::test]
async fn the_preflight_says_it_too_because_that_is_what_the_browser_asks() {
    let s = served().await;
    let res = ask(&s, NAMED, "/grpc.health.v1.Health/Check", "POST", &[]).await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        value(&res, header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
        Some("true")
    );
}

/// TestAPageMaySayWhichStoreACallIsFor: every call a page's store makes says
/// which store it is for, and it reaches the route that reads it.
#[tokio::test]
async fn a_page_may_say_which_store_a_call_is_for() {
    let s = served().await;
    let (_, allowed) = preflight(&s, "POST", &["payday-identity"]).await;
    assert!(allowed.contains(&"payday-identity".into()), "{allowed:?}");
    reqwest::Client::new()
        .post(format!("{}/seen", s.web))
        .header(header::ORIGIN, NAMED)
        .header("payday-identity", "0123456789abcdef")
        .send()
        .await
        .unwrap();
    assert_eq!(
        s.seen.lock().unwrap().last().unwrap()["payday-identity"],
        "0123456789abcdef"
    );
}

/// TestAPageMaySayWhyACallIsMade: a page says what a download is for, and why
/// a write is made, in `payday-reason-bin`.
#[tokio::test]
async fn a_page_may_say_why_a_call_is_made() {
    let s = served().await;
    let (_, allowed) = preflight(&s, "POST", &["payday-reason-bin"]).await;
    assert!(allowed.contains(&"payday-reason-bin".into()), "{allowed:?}");
}

/// TestAnOriginNobodyNamedGetsNothing: credentials are allowed for origins
/// somebody wrote down, and there is no other kind. A preflight from one
/// nobody named is answered with nothing allowed, which a browser reads as
/// the origin refused.
#[tokio::test]
async fn an_origin_nobody_named_gets_nothing() {
    let s = served().await;
    let res = reqwest::Client::new()
        .post(format!("{}/seen", s.web))
        .header(header::ORIGIN, "https://elsewhere.example")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "the request itself is served");
    assert_eq!(value(&res, header::ACCESS_CONTROL_ALLOW_ORIGIN), None);
    assert_eq!(value(&res, header::ACCESS_CONTROL_ALLOW_CREDENTIALS), None);

    let res = ask(
        &s,
        "https://elsewhere.example",
        "/seen",
        "POST",
        &["authorization"],
    )
    .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    for h in [
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
        header::ACCESS_CONTROL_ALLOW_METHODS,
        header::ACCESS_CONTROL_ALLOW_HEADERS,
    ] {
        assert_eq!(value(&res, h.clone()), None, "{h}");
    }
}

/// TestAPageMaySendEveryMethodPaydaysHandlersTake: a named origin may send
/// whatever the HTTP handlers payday has and this server serves take -- the
/// file handler's upload and download. What each takes is asked of it, on the
/// primary listener: every method a page can send, and what it does not
/// answer 405 it takes.
#[tokio::test]
async fn a_page_may_send_every_method_paydays_handlers_take() {
    let s = served().await;
    let tenant = paydirt::format_id(&TENANT).unwrap();
    let handlers = [
        ("the file handler's upload", format!("/assets/{tenant}")),
        (
            "the file handler's download",
            format!("/assets/{tenant}/sha256:{}", "0".repeat(64)),
        ),
    ];
    // Every method a page's `fetch` can send but `OPTIONS`, which the listener
    // answers itself; and those a browser sends from another origin without
    // finding them in the preflight's answer.
    let sendable = [
        Method::GET,
        Method::HEAD,
        Method::POST,
        Method::PUT,
        Method::PATCH,
        Method::DELETE,
    ];
    let safelisted = [Method::GET, Method::HEAD, Method::POST];
    let c = reqwest::Client::new();
    for (name, path) in handlers {
        let mut refused = 0;
        for m in &sendable {
            let res = c
                .request(m.clone(), format!("{}{path}", s.primary))
                .send()
                .await
                .unwrap();
            if res.status() == StatusCode::METHOD_NOT_ALLOWED {
                refused += 1;
                continue;
            }
            if safelisted.contains(m) {
                continue;
            }
            let (methods, _) = preflight(&s, m.as_str(), &[]).await;
            assert!(
                methods.contains(&m.as_str().to_lowercase()),
                "{name} takes {m}, and a page on a named origin is refused it at the preflight"
            );
        }
        // A handler that refused nothing was asked nothing: every answer was
        // a 404 of a path it does not route.
        assert_ne!(refused, 0, "{name} refused no method at {path}");
    }
}

/// Every `payday-` name the page package's sources (`ts/src`, not its tests)
/// hold as a whole string literal, in any of TypeScript's three quotes, and
/// the file it was found in.
fn page_package_names(dir: &std::path::Path, out: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_dir() {
            page_package_names(&path, out);
            continue;
        }
        if !(name.ends_with(".ts") || name.ends_with(".tsx"))
            || name.ends_with(".test.ts")
            || name.ends_with(".test.tsx")
        {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        for quote in ['\'', '"', '`'] {
            let open = format!("{quote}payday-");
            let mut rest = text.as_str();
            while let Some(at) = rest.find(&open) {
                let tail = &rest[at + 1..];
                let end = tail
                    .find(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'))
                    .unwrap_or(tail.len());
                if tail[end..].starts_with(quote) {
                    out.push((tail[..end].to_owned(), path.display().to_string()));
                }
                rest = &tail[end..];
            }
        }
    }
}

/// Every `payday-` name the page package's sources hold that is not a request
/// header, and what it is instead: a new name that is not a header fails until
/// it is entered here, and a new header that is not allowed cannot pass.
const NOT_HEADERS: &[(&str, &str)] = &[(
    "payday-sandbox",
    "the Cache Storage the sandbox keeps the app's module in (sandbox/index.ts)",
)];

/// TestAPageMaySendEveryHeaderThePagePackageSends: a named origin may send
/// every request header `@lesomnus/payday` sends. The names are read from the
/// pinned payday checkout's page package, PAYDAY_CHECKOUT/ts/src; a
/// directory that is not there is a failure.
#[tokio::test]
#[ignore = "reads the pinned page package's sources: PAYDAY_CHECKOUT"]
async fn a_page_may_send_every_header_the_page_package_sends() {
    let checkout = std::env::var_os("PAYDAY_CHECKOUT")
        .expect("PAYDAY_CHECKOUT names the pinned payday checkout");
    let mut names = Vec::new();
    page_package_names(&std::path::Path::new(&checkout).join("ts/src"), &mut names);
    names.retain(|(n, _)| !NOT_HEADERS.iter().any(|(h, _)| h == n));
    // The query layer names its store on every call; a walk that found not
    // even that found nothing.
    assert!(
        names.iter().any(|(n, _)| n == "payday-identity"),
        "the page package's sources say no header this test knows to be there"
    );
    let s = served().await;
    for (name, at) in names {
        let (_, allowed) = preflight(&s, "POST", &[&name]).await;
        assert!(
            allowed.contains(&name),
            "{at} sends {name}, and a page on a named origin is refused it at the preflight; if it is no header, it goes in NOT_HEADERS"
        );
    }
}

/// A page on a named origin may send the headers this server reads: the
/// account header, `paydirt-tenant` unless the app names another, and then
/// that one as well. Nothing it did not name is allowed.
#[tokio::test]
async fn a_page_may_send_the_account_header_this_server_reads() {
    let s = served().await;
    let (_, headers) = preflight(&s, "POST", &["paydirt-tenant"]).await;
    assert!(
        headers.contains(&"paydirt-tenant".to_owned()),
        "{headers:?}"
    );
    assert!(
        !headers.contains(&"x-acme-account".to_owned()),
        "{headers:?}"
    );
    assert!(!headers.contains(&"x-not-payday".to_owned()), "{headers:?}");

    let s = served_reading(Some("x-acme-account")).await.unwrap();
    let (_, headers) = preflight(&s, "POST", &["x-acme-account"]).await;
    assert!(
        headers.contains(&"x-acme-account".to_owned()),
        "{headers:?}"
    );
    assert!(
        headers.contains(&"paydirt-tenant".to_owned()),
        "{headers:?}"
    );
    assert!(!headers.contains(&"x-not-payday".to_owned()), "{headers:?}");

    // Named twice is listed once.
    let s = served_reading(Some("paydirt-tenant")).await.unwrap();
    let (_, headers) = preflight(&s, "POST", &[]).await;
    assert_eq!(headers.iter().filter(|h| *h == "paydirt-tenant").count(), 1);
}

/// An account header that is not a lowercase header name is refused when the
/// listener is configured, rather than sent to a browser.
#[tokio::test]
async fn an_account_header_that_is_no_header_name_is_refused() {
    for bad in ["", "X-Acme", "x acme", "x-acme\r\nset-cookie: a=b"] {
        assert!(served_reading(Some(bad)).await.is_err(), "{bad:?}");
    }
}
