//! An OpenID Connect issuer in this process, and a browser to send to it: what
//! a test of a page's sign-in goes through (payday's `oidctest`).
//!
//! The issuer signs in whoever [Issuer::sign_in_as] said, without a question,
//! and holds a client to what a real one does: its redirect to the letter, its
//! secret in the header, S256, and a code that is good once. It is plain HTTP
//! on a loopback address, and nothing but a test's.
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};
use axum::{
    Router,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as B64},
};
use reqwest::Url;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

/// An app as the issuer knows it.
#[derive(Clone)]
pub struct Client {
    pub id: String,
    pub secret: String,
    pub redirect: String,
    pub post_logout: String,
}

type Params = BTreeMap<String, String>;
type Edit<T> = Box<dyn FnMut(&mut T) + Send>;
struct Keys {
    pair: EcdsaKeyPair,
    kid: String,
}
impl Keys {
    fn new(n: usize) -> Self {
        let alg = &ECDSA_P256_SHA256_FIXED_SIGNING;
        let der = EcdsaKeyPair::generate_pkcs8(alg, &SystemRandom::new()).expect("a key");
        Self {
            pair: EcdsaKeyPair::from_pkcs8(alg, der.as_ref()).expect("a key"),
            kid: format!("key-{n}"),
        }
    }
}
struct Inner {
    url: String,
    keys: Keys,
    rotated: usize,
    down: bool,
    subject: String,
    clients: HashMap<String, Client>,
    codes: HashMap<String, Params>,
    logouts: Vec<Params>,
    claims: Option<Edit<Value>>,
    answer: Option<Edit<Params>>,
}
type Shared = Arc<Mutex<Inner>>;

/// The issuer, served until it is dropped.
pub struct Issuer {
    /// Its `iss`.
    pub url: String,
    inner: Shared,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Issuer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Issuer {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("a port");
        let url = format!("http://{}", listener.local_addr().expect("an address"));
        let inner = Arc::new(Mutex::new(Inner {
            url: url.clone(),
            keys: Keys::new(0),
            rotated: 0,
            down: false,
            subject: String::new(),
            clients: HashMap::new(),
            codes: HashMap::new(),
            logouts: Vec::new(),
            claims: None,
            answer: None,
        }));
        let app = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/keys", get(keys))
            .route("/authorize", get(authorize))
            .route("/token", post(token))
            .route("/logout", get(logout))
            .with_state(inner.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self { url, inner, task }
    }
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap()
    }
    pub fn register(&self, client: Client) {
        self.inner().clients.insert(client.id.clone(), client);
    }
    /// Who a browser is signed in as from here on: nobody for "", who is
    /// answered `login_required`.
    pub fn sign_in_as(&self, subject: &str) {
        self.inner().subject = subject.into();
    }
    /// Changes the claims of every ID token before it is signed.
    pub fn claims(&self, edit: impl FnMut(&mut Value) + Send + 'static) {
        self.inner().claims = Some(Box::new(edit));
    }
    /// Changes what every sign-in is sent back to the app with.
    pub fn answer(&self, edit: impl FnMut(&mut Params) + Send + 'static) {
        self.inner().answer = Some(Box::new(edit));
    }
    /// Signs with another key from here on, and publishes no other.
    pub fn rotate(&self) {
        let mut s = self.inner();
        s.rotated += 1;
        s.keys = Keys::new(s.rotated);
    }
    /// Answers 503 to everything, or no longer.
    pub fn down(&self, down: bool) {
        self.inner().down = down;
    }
    /// What each sign-out came with.
    pub fn logouts(&self) -> Vec<Params> {
        self.inner().logouts.clone()
    }
}

fn answered(v: Value) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], v.to_string()).into_response()
}
const DOWN: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
fn refused(code: &str) -> Response {
    (StatusCode::BAD_REQUEST, answered(json!({"error": code}))).into_response()
}
fn params(query: &str) -> Params {
    let mut u = Url::parse("http://q").expect("a URL");
    u.set_query(Some(query));
    u.query_pairs().into_owned().collect()
}
fn random() -> String {
    let mut b = [0; 16];
    aws_lc_rs::rand::fill(&mut b).expect("randomness");
    B64.encode(b)
}
fn sha256(v: &str) -> Vec<u8> {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, v.as_bytes());
    digest.as_ref().to_vec()
}
fn redirect(to: &str, params: &Params) -> Response {
    let mut u = Url::parse(to).expect("a registered URL");
    if !params.is_empty() {
        u.query_pairs_mut().extend_pairs(params);
    }
    (StatusCode::FOUND, [(header::LOCATION, String::from(u))]).into_response()
}

async fn discovery(State(s): State<Shared>) -> Response {
    let s = s.lock().unwrap();
    if s.down {
        return DOWN.into_response();
    }
    let at = |path: &str| format!("{}{path}", s.url);
    answered(json!({
        "issuer": s.url,
        "authorization_endpoint": at("/authorize"),
        "token_endpoint": at("/token"),
        "jwks_uri": at("/keys"),
        "end_session_endpoint": at("/logout"),
        "authorization_response_iss_parameter_supported": true,
    }))
}
async fn keys(State(s): State<Shared>) -> Response {
    let s = s.lock().unwrap();
    if s.down {
        return DOWN.into_response();
    }
    let point = s.keys.pair.public_key().as_ref();
    let key = json!({
        "kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": s.keys.kid,
        "x": B64.encode(&point[1..33]), "y": B64.encode(&point[33..65]),
    });
    answered(json!({"keys": [key]}))
}
async fn authorize(State(s): State<Shared>, req: Request) -> Response {
    let mut s = s.lock().unwrap();
    let q = params(req.uri().query().unwrap_or_default());
    let get = |k: &str| q.get(k).map(String::as_str).unwrap_or_default();
    // A client or a redirect it does not know is told here, and nobody is
    // sent anywhere.
    let known = s.clients.get(get("client_id"));
    let Some(client) = known.filter(|c| c.redirect == get("redirect_uri")) else {
        return refused("invalid_client");
    };
    let to = client.redirect.clone();
    let sound = get("response_type") == "code"
        && get("scope").split(' ').any(|v| v == "openid")
        && get("code_challenge_method") == "S256"
        && !get("code_challenge").is_empty();
    let mut back = Params::from([
        ("state".into(), get("state").into()),
        ("iss".into(), s.url.clone()),
    ]);
    if !sound {
        back.insert("error".into(), "invalid_request".into());
    } else if s.subject.is_empty() {
        back.insert("error".into(), "login_required".into());
    } else {
        let code = random();
        let mut held = q.clone();
        held.insert("sub".into(), s.subject.clone());
        s.codes.insert(code.clone(), held);
        back.insert("code".into(), code);
    }
    if let Some(edit) = &mut s.answer {
        edit(&mut back);
    }
    redirect(&to, &back)
}
async fn token(State(s): State<Shared>, headers: HeaderMap, body: String) -> Response {
    let mut s = s.lock().unwrap();
    if s.down {
        return DOWN.into_response();
    }
    let form = params(&body);
    let get = |k: &str| form.get(k).map(String::as_str).unwrap_or_default();
    let basic = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok()?.strip_prefix("Basic "))
        .and_then(|v| String::from_utf8(STANDARD.decode(v).ok()?).ok())
        .unwrap_or_default();
    // The two halves are form-encoded (RFC 6749 §2.3.1).
    let halves = basic.split_once(':').unwrap_or_default();
    let halves = params(&format!("id={}&secret={}", halves.0, halves.1));
    let client = s.clients.get(&halves["id"]);
    if client.is_none_or(|c| c.secret != halves["secret"]) {
        return refused("invalid_client");
    }
    let Some(held) = s.codes.remove(get("code")) else {
        return refused("invalid_grant");
    };
    if get("grant_type") != "authorization_code"
        || held["client_id"] != halves["id"]
        || held["redirect_uri"] != get("redirect_uri")
        || held["code_challenge"] != B64.encode(sha256(get("code_verifier")))
    {
        return refused("invalid_grant");
    }
    let access = random();
    let now = chrono::Utc::now().timestamp();
    let mut claims = json!({
        "iss": s.url, "sub": held["sub"], "aud": halves["id"],
        "iat": now, "exp": now + 300, "auth_time": now,
        "nonce": held.get("nonce"), "at_hash": B64.encode(&sha256(&access)[..16]),
    });
    if let Some(edit) = &mut s.claims {
        edit(&mut claims);
    }
    let head = json!({"alg": "ES256", "typ": "JWT", "kid": s.keys.kid});
    let part = |v: &Value| B64.encode(v.to_string());
    let input = format!("{}.{}", part(&head), part(&claims));
    let signed = s.keys.pair.sign(&SystemRandom::new(), input.as_bytes());
    let id_token = format!("{input}.{}", B64.encode(signed.expect("a signature")));
    answered(json!({
        "access_token": access, "token_type": "Bearer", "expires_in": 300, "id_token": id_token,
    }))
}
async fn logout(State(s): State<Shared>, req: Request) -> Response {
    let mut s = s.lock().unwrap();
    let q = params(req.uri().query().unwrap_or_default());
    let get = |k: &str| q.get(k).map(String::as_str).unwrap_or_default();
    let known = s.clients.get(get("client_id"));
    let Some(client) = known.filter(|c| c.post_logout == get("post_logout_redirect_uri")) else {
        return refused("invalid_request");
    };
    let to = client.post_logout.clone();
    s.subject = String::new();
    s.logouts.push(q);
    redirect(&to, &Params::new())
}

/// A browser: a jar of cookies, and a way to follow where it is sent. One jar
/// for every address it visits, as a browser has for every port of a host, and
/// `Secure` cookies are kept over HTTP, as most browsers do on loopback.
#[derive(Default)]
pub struct Browser {
    pub cookies: BTreeMap<String, String>,
    client: Option<reqwest::Client>,
}
/// What a browser was answered.
#[derive(Debug)]
pub struct Answer {
    pub url: Url,
    pub status: u16,
    pub headers: HeaderMap,
    pub body: String,
}
impl Answer {
    /// Where it sends the browser, if anywhere.
    pub fn location(&self) -> Option<Url> {
        self.url
            .join(self.headers.get(header::LOCATION)?.to_str().ok()?)
            .ok()
    }
}
impl Browser {
    /// One request, and where it answers a redirect, that.
    pub async fn send(
        &mut self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let client = self.client.get_or_insert_with(|| {
            let b = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
            b.build().expect("a client")
        });
        let mut req = client
            .request(method.parse().expect("a method"), url)
            .body(body.to_owned());
        if !self.cookies.is_empty() {
            let all: Vec<_> = self
                .cookies
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            let all = HeaderValue::from_bytes(all.join("; ").as_bytes());
            req = req.header(header::COOKIE, all.expect("cookies"));
        }
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let r = req.send().await.expect("an answer");
        for c in r.headers().get_all(header::SET_COOKIE) {
            let c = c.to_str().expect("a cookie");
            let (pair, attributes) = c.split_once(';').unwrap_or((c, ""));
            let (k, v) = pair.split_once('=').expect("a cookie");
            if attributes.contains("Max-Age=0") {
                self.cookies.remove(k);
            } else {
                self.cookies.insert(k.into(), v.into());
            }
        }
        Answer {
            url: r.url().clone(),
            status: r.status().as_u16(),
            headers: r.headers().clone(),
            body: r.text().await.expect("a body"),
        }
    }
    /// Goes to `url`, and wherever it is sent from there.
    pub async fn visit(&mut self, url: &str) -> Answer {
        let at = self.send("GET", url, &[], "").await;
        self.follow(at).await
    }
    /// Goes on from `at`, wherever it is sent.
    pub async fn follow(&mut self, mut at: Answer) -> Answer {
        for _ in 0..10 {
            let Some(to) = at.location() else { return at };
            at = self.send("GET", to.as_str(), &[], "").await;
        }
        panic!("sent round for ever: {}", at.url)
    }
}
