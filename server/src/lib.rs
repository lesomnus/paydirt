//! Native deployment listeners for generated applications.
pub mod call;
mod edge;
use axum::{
    Router,
    body::Body,
    http::{HeaderMap, HeaderValue, Method, Request},
    middleware::{self, Next},
    response::Response,
};
use connectrpc::{ConnectRpcService, DeadlinePolicy, Limits};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use opentelemetry::{
    KeyValue,
    propagation::{Extractor, TextMapPropagator},
    trace::{Span, SpanKind, Tracer, TracerProvider},
};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{Resource, propagation::TraceContextPropagator, trace::SdkTracerProvider};
use paydirt::{
    refusal::{Reason, after, refuse},
    spin::Stop,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    error::Error, fs::File, io::BufReader, net::SocketAddr, path::PathBuf, sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    task::JoinSet,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{self, server::WebPkiClientVerifier},
};
use tower::ServiceExt;
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

// What a page on a named origin may send and read: payday's `web.Cors`, whose
// lists are `connectrpc.com/cors`'s with payday's own added. The methods are
// every one payday's HTTP handlers take and the ones an app's own route is
// written with (`PUT`, `PATCH`, `DELETE`); `HEAD`, which the file handler
// takes, a browser sends without asking. The request headers are connect's,
// `authorization`, the page package's `payday-` headers (the store a call is
// for, whom a page at a shared device represents and when a queued write was
// made, why a call is made) and what a page asks a file with. A page reads
// the gRPC-Web status, and the `ETag`, `Content-Range` and `Accept-Ranges` of
// a file.
//
// After payday's, the header this server reads the caller's account from
// (`paydirt-tenant` unless the app names another, which the web config's
// `account_header` adds): a page on a named origin may send the headers this
// server reads.
const ALLOW_METHODS: &str = "GET, POST, PUT, PATCH, DELETE";
const ALLOW_HEADERS: &str = "Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, Grpc-Timeout, X-Grpc-Web, X-User-Agent, authorization, payday-identity, payday-presence, payday-subject, payday-recorded, payday-reason-bin, Range, If-None-Match, paydirt-tenant";
/// The account header this server reads unless the app names another.
pub const ACCOUNT_HEADER: &str = "paydirt-tenant";
const EXPOSE_HEADERS: &str =
    "Grpc-Status, Grpc-Message, Grpc-Status-Details-Bin, ETag, Content-Range, Accept-Ranges";
const MAX_AGE: &str = "7200";

/// The web listener's answer to a page on another origin, as payday's
/// `web.Cors` gives it. A request from an origin the configuration names is
/// answered with that origin, the exposed headers and credentials (a session
/// is a cookie), and varies by origin; `OPTIONS` from one is the preflight,
/// answered here with the lists above. `OPTIONS` from any other origin, or
/// none, is answered `204` with nothing allowed, which a browser reads as the
/// origin refused; anything else from it goes on with no cross-origin header.
#[derive(Clone)]
struct Cors {
    origins: Arc<[HeaderValue]>,
    allow_headers: HeaderValue,
}
async fn cors(
    axum::extract::State(Cors {
        origins,
        allow_headers,
    }): axum::extract::State<Cors>,
    req: Request<Body>,
    next: Next,
) -> Response {
    use axum::http::{StatusCode, header};
    let named = req
        .headers()
        .get(header::ORIGIN)
        .filter(|o| origins.contains(o))
        .cloned();
    let preflight = req.method() == Method::OPTIONS;
    let mut res = if preflight {
        let mut res = Response::new(Body::empty());
        *res.status_mut() = StatusCode::NO_CONTENT;
        res
    } else {
        next.run(req).await
    };
    if let Some(origin) = named {
        let h = res.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(EXPOSE_HEADERS),
        );
        h.insert(
            header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
            HeaderValue::from_static("true"),
        );
        h.append(header::VARY, HeaderValue::from_static("Origin"));
        if preflight {
            h.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static(ALLOW_METHODS),
            );
            h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, allow_headers);
            h.insert(
                header::ACCESS_CONTROL_MAX_AGE,
                HeaderValue::from_static(MAX_AGE),
            );
        }
    }
    res
}

#[derive(Clone, Debug)]
pub struct PeerCertificate(pub String);
#[derive(Deserialize)]
pub struct Tls {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub client_ca: Option<PathBuf>,
}
#[derive(Deserialize)]
pub struct Web {
    pub listen: SocketAddr,
    pub origins: Vec<String>,
    pub tls: Option<Tls>,
    /// The account header the app reads when it is not `paydirt-tenant`
    /// (`PAYDIRT_ACCOUNT_HEADER`): a page on a named origin may send it too.
    #[serde(skip)]
    pub account_header: Option<String>,
}
#[derive(Deserialize, Default)]
pub struct Serving {
    pub tls: Option<Tls>,
    pub web: Option<Web>,
    pub deadline_ms: Option<u64>,
    pub max_message_bytes: Option<usize>,
    pub otlp_traces_endpoint: Option<String>,
    /// How long the server goes on as it was once it is told to stop, while
    /// `/readyz` answers 503 ([ready::Ready::stop]): payday's `serve.Stop.Drain`.
    /// None where nothing is said. Whatever sends the signal has to wait that
    /// much longer before it kills.
    #[serde(default)]
    pub drain_ms: u64,
    /// Serves gRPC's reflection, which tells the whole schema to anybody
    /// ([reflection]). Off unless it is said.
    #[serde(default)]
    pub allow_reflection: bool,
    /// A built single-page app, served at every path nothing else takes ([page]).
    pub page: Option<page::Config>,
    /// What `/readyz` asks. The app hands it in, and with none neither probe
    /// is served.
    #[serde(skip)]
    pub ready: Option<Arc<ready::Ready>>,
    /// The app's schema as a `google.protobuf.FileDescriptorSet`, for
    /// `allow_reflection`. The app hands it in.
    #[serde(skip)]
    pub descriptors: Option<&'static [u8]>,
    /// The full name of the message each RPC path (`app.RobotService/List`)
    /// takes, which a body that is not one is told it is not. The app hands
    /// it in from its descriptors.
    #[serde(skip)]
    pub inputs: std::collections::HashMap<String, String>,
}
fn tls(spec: Tls) -> Result<TlsAcceptor> {
    let cert = rustls_pemfile::certs(&mut BufReader::new(File::open(spec.cert)?))
        .collect::<std::io::Result<Vec<_>>>()?;
    let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(spec.key)?))?
        .ok_or("missing TLS private key")?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let builder = if let Some(path) = spec.client_ca {
        let mut roots = rustls::RootCertStore::empty();
        for der in rustls_pemfile::certs(&mut BufReader::new(File::open(path)?)) {
            roots.add(der?)?;
        }
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build()?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let mut config = builder.with_single_cert(cert, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

struct Headers<'a>(&'a HeaderMap);
impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}
async fn traced(provider: SdkTracerProvider, request: Request<Body>, next: Next) -> Response {
    let parent = TraceContextPropagator::new().extract(&Headers(request.headers()));
    let tracer = provider.tracer("paydirt.rpc");
    let mut span = tracer
        .span_builder(request.uri().path().to_owned())
        .with_kind(SpanKind::Server)
        .start_with_context(&tracer, &parent);
    let response = next.run(request).await;
    span.set_attribute(KeyValue::new(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    ));
    span.end();
    response
}

struct Listener {
    socket: TcpListener,
    tls: Option<TlsAcceptor>,
    routes: Router,
}
pub struct Host {
    listeners: Vec<Listener>,
    telemetry: Option<SdkTracerProvider>,
}
pub use axum;
/// The most a message may be when the deployment names no bound: connectrpc's
/// own.
const MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// The Connect service the server answers the calls of `router` with, under
/// `spec`: its deadline (`deadline_ms`), its bound of a message
/// (`max_message_bytes`) and the edge in front of it, which answers a request
/// it cannot read in the JSON every other failure is. A route served as an
/// RPC sends its call through the same ([webcall::Door]).
pub fn connect_service(router: Arc<connectrpc::Router>, spec: &Serving) -> Result<Router> {
    let methods = router
        .methods()
        .map(|m| m.trim_start_matches('/').to_owned())
        .collect();
    let limit = message_bytes(spec);
    if limit == 0 {
        return Err("max_message_bytes must be positive".into());
    }
    // The limit is the message's: a body holds the five bytes of the envelope
    // some protocols put it in, and one more where another follows it.
    let mut service = ConnectRpcService::from_arc(router.clone())
        .with_limits(
            Limits::default()
                .max_request_body_size(limit.saturating_add(edge::ENVELOPE + 1))
                .max_message_size(limit),
        )
        .with_interceptor(call::Around { limit });
    if let Some(ms) = spec.deadline_ms {
        if ms == 0 {
            return Err("deadline_ms must be positive".into());
        }
        let duration = Duration::from_millis(ms);
        service = service.with_deadline_policy(
            DeadlinePolicy::new()
                .with_max(duration)
                .with_default_timeout(duration),
        );
    }
    let edge = edge::Edge {
        methods: Arc::new(methods),
        inputs: Arc::new(spec.inputs.clone()),
        router,
        limit,
    };
    let service = tower::ServiceBuilder::new()
        .layer(middleware::from_fn_with_state(edge, edge::edge))
        .service(service);
    Ok(Router::new().fallback_service(service))
}

/// What a listener answers where the app has no route of its own: the calls of
/// `router`, and beside them what `spec` asks for of the process -- the probes,
/// reflection, and the page at every path that is nobody else's. An app's route
/// at one of these paths is the app's.
fn beside_calls(router: Arc<connectrpc::Router>, spec: &mut Serving) -> Result<Router> {
    let calls = connect_service(router.clone(), spec)?;
    let mut routes = ready::mount(Router::new(), spec);
    if spec.allow_reflection {
        let schema = spec
            .descriptors
            .ok_or("serving.allow_reflection: this app hands the server no schema to tell")?;
        let service =
            ConnectRpcService::from_arc(Arc::new(reflection::router(schema, router.methods())?));
        for path in reflection::paths() {
            routes = routes.route_service(&path, service.clone());
        }
    }
    let Some(page) = spec.page.take() else {
        return Ok(routes.fallback_service(calls));
    };
    let services = router
        .methods()
        .filter_map(|m| m.trim_start_matches('/').split_once('/'))
        .map(|(service, _)| service.to_owned())
        .collect();
    Ok(routes.fallback_service(page::beside(calls, services, page::Page::new(page)?)))
}

/// The most a message may be under `spec`.
pub(crate) fn message_bytes(spec: &Serving) -> usize {
    spec.max_message_bytes.unwrap_or(MESSAGE_BYTES)
}

impl Host {
    pub async fn bind(
        addr: SocketAddr,
        spec: Serving,
        service_name: &str,
        router: connectrpc::Router,
    ) -> Result<Self> {
        Self::bind_with_routes(addr, spec, service_name, router, Router::new()).await
    }
    /// Mount application HTTP handlers on the same listener and CORS stack as Connect and gRPC.
    pub async fn bind_with_routes(
        addr: SocketAddr,
        mut spec: Serving,
        service_name: &str,
        router: impl Into<Arc<connectrpc::Router>>,
        app: Router,
    ) -> Result<Self> {
        let service = beside_calls(router.into(), &mut spec)?;
        let primary = spec.tls.map(tls).transpose()?;
        let web = spec
            .web
            .map(|web| -> Result<_> {
                let mut origins = Vec::new();
                for origin in web.origins {
                    let uri: axum::http::Uri = origin.parse()?;
                    if !matches!(uri.scheme_str(), Some("http" | "https"))
                        || uri.authority().is_none()
                        || uri.path_and_query().is_some_and(|p| p.as_str() != "/")
                    {
                        return Err("web origin must be an HTTP(S) origin".into());
                    }
                    origins.push(HeaderValue::from_str(&origin)?);
                }
                let mut allow_headers = ALLOW_HEADERS.to_owned();
                if let Some(name) = web.account_header.filter(|h| h != ACCOUNT_HEADER) {
                    if name.is_empty()
                        || !name
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || axum::http::HeaderName::from_bytes(name.as_bytes()).is_err()
                    {
                        return Err("web account header must be a lowercase header name".into());
                    }
                    allow_headers = format!("{allow_headers}, {name}");
                }
                let state = Cors {
                    origins: origins.into(),
                    allow_headers: HeaderValue::from_str(&allow_headers)?,
                };
                let cors = middleware::from_fn_with_state(state, cors);
                Ok((web.listen, web.tls.map(tls).transpose()?, cors))
            })
            .transpose()?;
        let mut routes = app.fallback_service(service);
        let telemetry = if let Some(endpoint) = spec.otlp_traces_endpoint {
            if service_name.is_empty() {
                return Err("telemetry requires a service name".into());
            }
            let uri: axum::http::Uri = endpoint.parse()?;
            if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
                return Err("invalid OTLP traces endpoint".into());
            }
            let resource = Resource::builder()
                .with_service_name(service_name.to_owned())
                .build();
            let provider = tokio::task::spawn_blocking(move || -> Result<_> {
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_http()
                    .with_endpoint(endpoint)
                    .build()?;
                Ok(SdkTracerProvider::builder()
                    .with_resource(resource)
                    .with_batch_exporter(exporter)
                    .build())
            })
            .await??;
            let p = provider.clone();
            routes = routes.layer(middleware::from_fn(move |req, next| {
                traced(p.clone(), req, next)
            }));
            Some(provider)
        } else {
            None
        };
        let mut listeners = vec![Listener {
            socket: TcpListener::bind(addr).await?,
            tls: primary,
            routes: routes.clone(),
        }];
        if let Some((addr, tls, cors)) = web {
            listeners.push(Listener {
                socket: TcpListener::bind(addr).await?,
                tls,
                routes: routes.layer(cors),
            });
        }
        Ok(Self {
            listeners,
            telemetry,
        })
    }
    /// Actual address of the primary listener, including the assigned port
    /// when `bind` was called with port zero. Additional web listeners are
    /// independent of this address.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listeners[0].socket.local_addr()
    }

    /// Actual address of the web listener, when there is one, including the
    /// port assigned when its `listen` has port zero.
    pub fn web_addr(&self) -> Option<std::io::Result<SocketAddr>> {
        self.listeners.get(1).map(|l| l.socket.local_addr())
    }

    pub async fn serve(self, stop: Stop) -> Result<()> {
        let mut tasks = JoinSet::new();
        for l in self.listeners {
            tasks.spawn(l.serve(stop.clone()));
        }
        let mut err = None;
        while let Some(res) = tasks.join_next().await {
            if let Err(e) = res
                .map_err(|e| -> Box<dyn Error + Send + Sync> { Box::new(e) })
                .and_then(|r| r)
            {
                err = Some(e);
                break;
            }
        }
        tasks.shutdown().await;
        if let Some(provider) = self.telemetry {
            tokio::task::spawn_blocking(move || provider.shutdown()).await??;
        }
        err.map_or(Ok(()), Err)
    }
}
impl Listener {
    async fn serve(self, stop: Stop) -> Result<()> {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _=stop.cancelled()=>break,
                Some(_)=connections.join_next()=>{},
                accepted=self.socket.accept()=>{
                    let (socket,remote)=accepted?;let tls=self.tls.clone();let routes=self.routes.clone();let stop=stop.clone();
                    connections.spawn(async move{
                        if let Some(tls)=tls{
                            let stream=tokio::select!{_=stop.cancelled()=>return,v=tokio::time::timeout(Duration::from_secs(10),tls.accept(socket))=>match v{Ok(Ok(s))=>s,_=>return}};
                            let peer=stream.get_ref().1.peer_certificates().and_then(|c|c.first()).map(|c|PeerCertificate(hex::encode(Sha256::digest(c.as_ref()))));
                            serve_connection(stream,routes,stop,peer,remote).await;
                        }else{serve_connection(socket,routes,stop,None,remote).await;}
                    });
                }
            }
        }
        // Closed first: a caller that comes now is refused and goes to another
        // process, rather than waiting on one that answers nobody new.
        drop(self.socket);
        while connections.join_next().await.is_some() {}
        Ok(())
    }
}
async fn serve_connection(
    io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    routes: Router,
    stop: Stop,
    peer: Option<PeerCertificate>,
    remote: SocketAddr,
) {
    let http = hyper::service::service_fn(move |mut request: Request<hyper::body::Incoming>| {
        request.extensions_mut().insert(remote);
        if let Some(peer) = &peer {
            request.extensions_mut().insert(peer.clone());
        }
        routes.clone().oneshot(request.map(Body::new))
    });
    let builder = Builder::new(TokioExecutor::new());
    let connection = builder.serve_connection(TokioIo::new(io), http);
    tokio::pin!(connection);
    tokio::select! {
        _=&mut connection=>{},
        _=stop.cancelled()=>{connection.as_mut().graceful_shutdown();let _=tokio::time::timeout(Duration::from_secs(5),connection).await;}
    }
}

#[derive(Clone, Copy, Deserialize)]
pub struct Rate {
    pub per_second: f64,
    pub burst: u32,
}
struct Bucket {
    tokens: f64,
    updated: std::time::Instant,
}
struct Buckets {
    last_sweep: std::time::Instant,
    tenants: std::collections::HashMap<Vec<u8>, Bucket>,
}
/// How many calls a tenant, or an account calling as itself, may make: a
/// bucket of tokens each.
pub struct Limiter {
    rate: Rate,
    state: std::sync::Mutex<Buckets>,
}
impl Limiter {
    pub fn new(rate: Rate) -> Result<Self> {
        if !rate.per_second.is_finite() || rate.per_second <= 0. || rate.burst == 0 {
            return Err("rate requires positive per_second and burst".into());
        }
        Ok(Self {
            rate,
            state: std::sync::Mutex::new(Buckets {
                last_sweep: std::time::Instant::now(),
                tenants: Default::default(),
            }),
        })
    }
    pub fn charge(
        &self,
        key: &[u8],
        items: usize,
    ) -> std::result::Result<(), connectrpc::ConnectError> {
        let cost = items.max(1) as f64;
        let cap = self.rate.burst as f64;
        let rate = self.rate.per_second;
        if cost > cap {
            // However long the caller waits: what has to change is the request.
            return Err(refuse(
                Reason::CallTooCostly,
                "this call asks for more than one caller may at once; ask for less in each call",
            ));
        }
        let now = std::time::Instant::now();
        let mut state = self.state.lock().unwrap();
        if now.duration_since(state.last_sweep) >= Duration::from_secs(60) {
            state
                .tenants
                .retain(|_, v| v.tokens + now.duration_since(v.updated).as_secs_f64() * rate < cap);
            state.last_sweep = now;
        }
        let bucket = state.tenants.entry(key.to_owned()).or_insert(Bucket {
            tokens: cap,
            updated: now,
        });
        bucket.tokens =
            (bucket.tokens + now.duration_since(bucket.updated).as_secs_f64() * rate).min(cap);
        bucket.updated = now;
        if bucket.tokens < cost {
            // In whole milliseconds, up: a page waits in them. No longer than a
            // protobuf Duration holds.
            let wait = ((cost - bucket.tokens) / rate * 1e3).ceil().min(3.15e14);
            return Err(after(
                Duration::from_millis(wait as u64),
                refuse(Reason::RateLimited, "too many calls; wait and ask again"),
            ));
        }
        bucket.tokens -= cost;
        Ok(())
    }
}

pub mod assets;
pub mod authentication;
pub mod page;
pub mod ready;
mod reflection;
pub mod sign_in;
pub mod webcall;
