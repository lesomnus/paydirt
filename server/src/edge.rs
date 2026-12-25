//! What the RPC listener answers of a request it cannot read, after payday's
//! `web.answered`: a route that is none is 404, a method a route does not take
//! 405, a content type it does not take 415, a body too long 413 (429 is the
//! rate limit's), and a body that is not the request 400 -- each in the JSON
//! every other failure is, `{"code","message"}`, in words that name the route
//! and the message it takes.
//!
//! It stands in front of the Connect service alone: a route of the app's own
//! answers what it answers. A gRPC call is answered by gRPC's own rules.
use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderValue, Method, Request, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use connectrpc::{Dispatcher, MethodKind};
use futures_util::{StreamExt, stream};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone)]
pub(crate) struct Edge {
    /// Every RPC path the service routes, without its leading `/`.
    pub(crate) methods: Arc<HashSet<String>>,
    /// The full name of the message each RPC path takes.
    pub(crate) inputs: Arc<HashMap<String, String>>,
    /// What answers the calls, asked how many messages one takes.
    pub(crate) router: Arc<connectrpc::Router>,
    /// The most a message may be, in bytes.
    pub(crate) limit: usize,
}

/// The bytes before a message in a stream, and in every gRPC call: a flag and
/// the message's length.
pub(crate) const ENVELOPE: usize = 5;

fn fail(status: StatusCode, code: &str, message: String) -> Response {
    said(
        status,
        serde_json::json!({"code":code,"message":message}).to_string(),
    )
}

/// A path that is read and never written to, asked by another method.
pub(crate) fn refused_method(path: &str, method: &Method) -> Response {
    let mut res = fail(
        StatusCode::METHOD_NOT_ALLOWED,
        "unimplemented",
        format!("{path} does not take {method}; it takes GET, HEAD"),
    );
    res.headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
    res
}
pub(crate) async fn only_read(req: Request<Body>) -> Response {
    refused_method(req.uri().path(), req.method())
}

fn said(status: StatusCode, body: String) -> Response {
    let mut res = Response::new(Body::from(body));
    *res.status_mut() = status;
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    res
}

fn larger(limit: usize) -> Response {
    let err = crate::call::larger(limit);
    said(
        StatusCode::PAYLOAD_TOO_LARGE,
        serde_json::to_string(&err).expect("a refusal is JSON"),
    )
}

/// `req`, a call whose messages come in envelopes, with the one message it
/// sends held to the limit by what its envelope says, before it is read: a
/// larger one is marked ([crate::call::Over]) and an empty one read for it. A
/// stream of a caller's is read by the service as it comes.
fn measured(edge: &Edge, route: &str, mut req: Request<Body>) -> Request<Body> {
    let one = edge
        .router
        .lookup(route)
        .is_some_and(|m| matches!(m.kind, MethodKind::Unary | MethodKind::ServerStreaming));
    if !one {
        return req;
    }
    let over = crate::call::Over::default();
    req.extensions_mut().insert(over.clone());
    let limit = edge.limit;
    req.map(|body| {
        let mut body = body.into_data_stream();
        let whole = async move {
            // The envelope, whatever pieces it comes in.
            let mut head = Vec::new();
            let mut rest = Bytes::new();
            while head.len() < ENVELOPE {
                match body.next().await {
                    Some(Ok(mut piece)) => {
                        let n = piece.len().min(ENVELOPE - head.len());
                        head.extend_from_slice(&piece.split_to(n));
                        rest = piece;
                    }
                    Some(Err(e)) => return stream::iter([Err(e)]).boxed(),
                    None => return stream::iter([Ok(head.into())]).boxed(),
                }
            }
            let said = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if said > limit {
                over.set();
                return stream::iter([Ok(Bytes::from_static(&[0; ENVELOPE]))]).boxed();
            }
            // One byte past the message says that something follows it, which
            // the service refuses as it does; how much is not read.
            let taken = stream::iter([Ok(head.into()), Ok(rest)]).chain(body);
            taken
                .scan(ENVELOPE + said + 1, |left, piece| {
                    let piece = match piece {
                        _ if *left == 0 => return std::future::ready(None),
                        Ok(mut piece) => {
                            piece.truncate(*left);
                            *left -= piece.len();
                            Ok(piece)
                        }
                        Err(e) => Err(e),
                    };
                    std::future::ready(Some(piece))
                })
                .boxed()
        };
        Body::from_stream(stream::once(whole).flatten())
    })
}

/// A 405 the router made, and not a handler of the app's.
#[derive(Clone)]
struct Untaken(String);

/// `app`, and `calls` where it has no route, with a method one of its routes
/// does not take said in the JSON every other failure is. What the route
/// answers itself, a 405 among it, is its own.
pub(crate) fn told(app: Router, calls: Router) -> Router {
    let app = app.method_not_allowed_fallback(|req: Request<Body>| async move {
        let mut res = StatusCode::METHOD_NOT_ALLOWED.into_response();
        let what = format!("{} does not take {}", req.uri().path(), req.method());
        res.extensions_mut().insert(Untaken(what));
        res
    });
    // Around the whole of it: the router says what a route takes only once
    // everything within the route has answered.
    let all = Router::new().fallback_service(app.fallback_service(calls));
    all.layer(middleware::map_response(|mut res: Response| async move {
        let Some(Untaken(mut message)) = res.extensions_mut().remove() else {
            return res;
        };
        let allow = res.headers().get(header::ALLOW).cloned();
        if let Some(allow) = allow.as_ref().and_then(|v| v.to_str().ok()) {
            let takes: Vec<_> = allow.split(',').map(str::trim).collect();
            message.push_str("; it takes ");
            message.push_str(&takes.join(", "));
        }
        let mut res = fail(res.status(), "unimplemented", message);
        if let Some(allow) = allow {
            res.headers_mut().insert(header::ALLOW, allow);
        }
        res
    }))
}

pub(crate) async fn edge(State(edge): State<Edge>, req: Request<Body>, next: Next) -> Response {
    let path = req.uri().path().to_owned();
    let route = path.trim_start_matches('/').to_owned();
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let req = if content_type.starts_with("application/grpc")
        || content_type.starts_with("application/connect+")
    {
        measured(&edge, &route, req)
    } else {
        req
    };
    if content_type.starts_with("application/grpc") {
        return next.run(req).await;
    }
    // Whatever it was sent as: a route that is none is told so first.
    if !edge.methods.contains(&route) {
        return fail(
            StatusCode::NOT_FOUND,
            "unimplemented",
            format!("{path} is not a route of this server"),
        );
    }
    let input = edge
        .inputs
        .get(&route)
        .cloned()
        .unwrap_or_else(|| route.clone());
    let method = req.method().clone();
    let json = content_type == "application/json" || content_type.starts_with("application/json;");
    let req = if method == Method::POST && json {
        // A unary call's body is read whole by the service in any case; read
        // here, it is held to being one message: a JSON object.
        let (parts, body) = req.into_parts();
        let bytes = match axum::body::to_bytes(body, edge.limit).await {
            Ok(bytes) => bytes,
            Err(e) if e.to_string().contains("length limit") => return larger(edge.limit),
            Err(e) => {
                return fail(
                    StatusCode::BAD_REQUEST,
                    "invalid_argument",
                    format!("the body could not be read: {e}"),
                );
            }
        };
        if !bytes.is_empty() {
            match serde_json::from_slice::<serde_json::Value>(&bytes) {
                Err(e) => {
                    return fail(
                        StatusCode::BAD_REQUEST,
                        "invalid_argument",
                        format!("the body is not JSON of {input}: {e}"),
                    );
                }
                Ok(v) if !v.is_object() => {
                    return fail(
                        StatusCode::BAD_REQUEST,
                        "invalid_argument",
                        format!("the body is not JSON of {input}: a message is a JSON object"),
                    );
                }
                Ok(_) => {}
            }
        }
        Request::from_parts(parts, Body::from(bytes))
    } else {
        req
    };
    let res = next.run(req).await;
    let status = res.status();
    if status.is_success() || status.is_informational() || status.is_redirection() {
        return res;
    }
    let told = res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    if told.is_empty() || told.starts_with("text/plain") {
        return match status {
            StatusCode::NOT_FOUND => fail(
                status,
                "unimplemented",
                format!("{path} is not a route of this server"),
            ),
            StatusCode::UNSUPPORTED_MEDIA_TYPE => fail(
                status,
                "invalid_argument",
                format!("{path} does not take a body of {content_type:?}"),
            ),
            StatusCode::METHOD_NOT_ALLOWED => {
                let mut message = format!("{path} does not take {method}");
                if let Some(allow) = res
                    .headers()
                    .get(header::ALLOW)
                    .and_then(|v| v.to_str().ok())
                {
                    message.push_str("; it takes ");
                    message.push_str(allow);
                }
                fail(status, "unimplemented", message)
            }
            _ => {
                let body = axum::body::to_bytes(res.into_body(), 64 * 1024)
                    .await
                    .unwrap_or_default();
                let text = String::from_utf8_lossy(&body).trim().to_owned();
                let message = if text.is_empty() {
                    status.canonical_reason().unwrap_or("").to_owned()
                } else {
                    text
                };
                fail(status, "unknown", message)
            }
        };
    }
    if !told.starts_with("application/json")
        || !matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::TOO_MANY_REQUESTS
        )
    {
        return res;
    }
    // The service's own words for a body it could not read, or one too long,
    // which it answers as the rate limit is answered.
    let (parts, body) = res.into_parts();
    let body = axum::body::to_bytes(body, 64 * 1024)
        .await
        .unwrap_or_default();
    let said: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let message = said["message"].as_str().unwrap_or("");
    let code = said["code"].as_str().unwrap_or("");
    if code == "resource_exhausted" && crate::call::over(message) {
        return larger(edge.limit);
    }
    if code == "invalid_argument" {
        for (said, what) in [
            ("failed to decode proto request: ", "a protobuf"),
            ("failed to decode proto: ", "a protobuf"),
            ("failed to decode JSON: ", "JSON"),
        ] {
            if let Some(rest) = message.strip_prefix(said) {
                return fail(
                    StatusCode::BAD_REQUEST,
                    "invalid_argument",
                    format!("the body is not {what} of {input}: {rest}"),
                );
            }
        }
    }
    Response::from_parts(parts, Body::from(body))
}
