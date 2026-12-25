//! An HTTP route of an app's own served as a call of a declared RPC, through
//! the app's chain (payday's `webcall`): the credential, the grants, the rate
//! limit, the roles, the tenant policy, the access record and the app's
//! interceptors -- the same instances the calls are served through, and not
//! a second set wired beside the route.
//!
//! A route of the app's own is otherwise a second door, which none of those
//! are on unless somebody puts each there by hand. What it is for is a route
//! that cannot be a transcoded call: the answer is not a message -- a row's
//! file, as an image a page puts in `<img src>` -- or the request is not one.
//!
//! # A request as a call
//!
//! [Door::call] sends the request message to the app's own Connect router,
//! in process, as the RPC `method`: the route's headers are the call's (its
//! credential, its cookie, the headers the page package sends), and who sent
//! the request is who sent the call. So the RPC's own handler answers it,
//! behind everything the router mounts in front of it: every policy, role and
//! scope that names the RPC holds for the route, the wall narrows what the
//! handler reads as it narrows the RPC, the limiter counts it from the
//! caller's bucket, and the access record files it under the RPC.
//!
//! The method is a declared RPC's, with the route doing what the RPC does --
//! a picture of a person is a `HolderService/Get` that asked for the picture.
//! A route that named an RPC and did something else would make every rule
//! about the RPC a rule about something it does not do. A route that has no
//! RPC to name is not sent through a door, which serves only the RPCs the
//! router mounts: it is a method of no declared service, which only a gate
//! of its own asks about, as the file route's `Upload` and `Download` are.
//!
//! # What the server holds a call to
//!
//! A door is made from the router and the serving configuration the server
//! is ([Door::new]), and sends its calls through the service the server
//! answers the calls with ([crate::connect_service]): what stands in front of
//! the router there stands in front of it here.
//!
//! - The deadline (`deadline_ms`) holds the call as it holds every call. A
//!   route's request carries no `connect-timeout-ms` of its own, so the call
//!   runs under the server's.
//! - The bound of a message (`max_message_bytes`) holds the request the route
//!   sends, and the answer is read up to the same bound.
//! - The edge answers a method the router does not mount `unimplemented`, as
//!   it answers a call to one; a route cannot reach past the RPCs served.
//!   What it reads of a JSON body is not reached, since the door sends
//!   protobuf; its words for a body too long or one that is not the request
//!   are the call's words here too. A gRPC call it lets through is not one a
//!   door sends.
//!
//! What the listener does is done to the route's own request, before the
//! route has it, and the call is that request's:
//!
//! - TLS, and a client certificate's verification, are the connection's.
//! - The address of whoever sent it and a client certificate's digest are
//!   the request's extensions, which the call is given.
//! - The trace is of the route's request, with the call inside it.
//! - On the web listener, the browser's cross-origin rules are answered on
//!   the route's response as on a call's, and a preflight before the route
//!   is reached.
//! - Both listeners serve the same router and the same routes, so neither
//!   serves an RPC the other does not, and a route on one reaches what a
//!   call on it would.
//!
//! The headers a call is framed by are the door's and not the route's: the
//! route's content type, encodings, protocol version and timeout are left
//! behind, and the call is sent as Connect's protobuf.
//!
//! # Across sites
//!
//! The door writes a call's content type and protocol header itself. So what
//! a browser will not send to another site on a Connect call -- a body of
//! `application/proto`, a header of Connect's -- protects nothing on a route:
//! a page of any site may make a browser send a `GET`, a form's `POST` or an
//! `<img>` to it, with the browser's cookie. A route served as an RPC that
//! changes something asks for what a page of another site cannot send: it is
//! not a `GET`, and it takes nothing a form can post (a content type of its
//! own, a header), or it makes a check of its own.
//!
//! What the chain answered besides the message -- a session cookie it clears,
//! say -- is on [Called::said] and on a [Refused], for the route to write on
//! its response whether the call was admitted or refused. A refusal is the
//! call's own answer, to the byte: its status, its headers and Connect's JSON
//! of it, so a page reads both alike.
//!
//! # After the chain
//!
//! What the route does once the chain has answered -- opening a file, moving
//! its bytes -- is outside the call, and so outside its deadline, which is a
//! call's and not a file's. A panic there is answered as a call's is by
//! [recover]: said on the log under the method, and answered Internal.
use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, Request, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use connectrpc::{ConnectError, Router};
use futures_util::FutureExt;
use std::{future::Future, net::SocketAddr, sync::Arc};
use tower::ServiceExt;

use crate::Serving;

/// An app's chain, for its routes to be served through: its own Connect
/// router, which the server serves the calls with, behind what the server
/// puts in front of it. Made once, where the router is known; the routes
/// share it.
#[derive(Clone)]
pub struct Door {
    service: axum::Router,
    limit: usize,
    origins: Arc<[String]>,
}

/// A call the chain admitted and the RPC answered.
#[derive(Debug)]
pub struct Called {
    /// The RPC's answer, in protobuf's binary encoding.
    pub message: Bytes,
    /// What the chain said besides the message, for the route's response.
    pub said: HeaderMap,
}

/// A call the chain or the RPC refused: the call's own answer, to be answered
/// as it is.
#[derive(Debug)]
pub struct Refused {
    /// The refusal, as Connect's JSON said it.
    pub error: ConnectError,
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Door {
    /// A door through `router` under `spec`: the router and the serving
    /// configuration the server serves the calls with (`Host::bind_with_routes`
    /// takes the same `Arc`), so that one limiter, one access record and one
    /// set of interceptors are what both are served through, and a call a
    /// route sends is held to the deadline and the bound of a message a call
    /// is ([crate::connect_service]).
    pub fn new(router: Arc<Router>, spec: &Serving) -> crate::Result<Self> {
        Ok(Self {
            service: crate::connect_service(router, spec)?,
            limit: crate::message_bytes(spec),
            origins: spec.web.iter().flat_map(|w| w.origins.clone()).collect(),
        })
    }

    /// The origins whose pages the deployment lets call this server with
    /// credentials (`serving.web.origins`): the one list, for a route that
    /// asks where a request came from.
    pub fn origins(&self) -> &[String] {
        &self.origins
    }

    /// Runs `message`, a request of the RPC `method` (`/app.HolderService/Get`)
    /// in protobuf's binary encoding, through the chain as the call the route's
    /// request `r` is, and answers what the RPC answered.
    pub async fn call(&self, r: &Parts, method: &str, message: Bytes) -> Result<Called, Refused> {
        let mut req = Request::post(method)
            .body(Body::from(message))
            .map_err(|e| Refused::internal(&format!("{method}: {e}")))?;
        let headers = req.headers_mut();
        for (k, v) in r.headers.iter() {
            if !carried(k.as_str()) {
                continue;
            }
            headers.append(k.clone(), v.clone());
        }
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/proto"),
        );
        headers.insert("connect-protocol-version", HeaderValue::from_static("1"));
        // Who sent the request is who sent the call: the listener's own
        // extensions, the address and a client certificate's digest.
        *req.extensions_mut() = r.extensions.clone();
        if let Some(c) = r.extensions.get::<axum::extract::ConnectInfo<SocketAddr>>() {
            req.extensions_mut().insert(c.0);
        }
        let res = match self.service.clone().oneshot(req).await {
            Ok(res) => res,
            Err(e) => return Err(Refused::internal(&format!("{method}: {e}"))),
        };
        let (parts, body) = res.into_parts();
        let body = match axum::body::to_bytes(body, self.limit).await {
            Ok(b) => b,
            Err(e) => return Err(Refused::internal(&format!("{method}: {e}"))),
        };
        if parts.status != StatusCode::OK {
            let error = serde_json::from_slice::<ConnectError>(&body)
                .unwrap_or_else(|_| ConnectError::internal("internal error"));
            return Err(Refused {
                error,
                status: parts.status,
                headers: parts.headers,
                body,
            });
        }
        let mut said = parts.headers;
        for k in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_ENCODING,
        ] {
            said.remove(k);
        }
        Ok(Called {
            message: body,
            said,
        })
    }
}

/// Whether a header of the route's request is one of the call's: everything
/// but what says how the request itself is framed, which is the route's and
/// not the call's -- payday's reading, grpc-go's `ServeHTTP` rules.
fn carried(name: &str) -> bool {
    !matches!(
        name,
        "content-type"
            | "content-length"
            | "content-encoding"
            | "accept-encoding"
            | "transfer-encoding"
            | "connection"
            | "te"
            | "host"
            | "connect-protocol-version"
            | "connect-timeout-ms"
            | "connect-content-encoding"
            | "connect-accept-encoding"
    ) && !name.starts_with("grpc-")
}

impl Refused {
    fn internal(cause: &str) -> Self {
        paydirt::log::say(&format!("webcall: {cause}"));
        let error = ConnectError::internal("internal error");
        let body = Bytes::from(error.to_json().to_vec());
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        Self {
            status: error.code.http_status(),
            error,
            headers,
            body,
        }
    }
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        let mut res = Response::new(Body::from(self.body));
        *res.status_mut() = self.status;
        *res.headers_mut() = self.headers;
        res
    }
}

/// `err`, a refusal of the route's own once the chain has admitted the call,
/// as a call's refusal is answered over HTTP -- the status its code is given
/// and Connect's JSON of it -- with what the chain said (`said`) on it too.
pub fn refuse(err: ConnectError, said: &HeaderMap) -> Response {
    let mut res = Response::new(Body::from(err.to_json().to_vec()));
    *res.status_mut() = err.code.http_status();
    let h = res.headers_mut();
    for (k, v) in said.iter() {
        h.append(k.clone(), v.clone());
    }
    for (k, v) in err.response_headers().iter() {
        h.append(k.clone(), v.clone());
    }
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    res
}

/// Answers with `route`, a route served as `method`; what panics in it is
/// said on the log under the method and answered Internal, as a call's panic
/// is, rather than a connection dropped with nothing said. A panic once the
/// body is being written cuts the response, which a client does not keep as
/// whole.
pub async fn recover(method: &str, route: impl Future<Output = Response>) -> Response {
    match std::panic::AssertUnwindSafe(route).catch_unwind().await {
        Ok(res) => res,
        Err(p) => {
            let what = p
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| p.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            paydirt::log::say(&format!("panic ({method}): {what}"));
            refuse(ConnectError::internal("internal error"), &HeaderMap::new())
        }
    }
}
