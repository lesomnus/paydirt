//! What stands around every call's handler, whatever protocol brought it:
//! what panics in one is the call's failure and nobody else's (payday's
//! `grpcx.Recover`), a message larger than this server takes is refused with
//! the reason a caller reads, and what is said to a caller who is served all
//! the same ([say]) goes with the answer.
use axum::http::HeaderMap;
use connectrpc::{
    ConnectError, ErrorCode, Interceptor, Next, NextStream, PayloadStream, RequestContext,
    interceptor::{StreamRequest, StreamResponse, UnaryRequest, UnaryResponse},
};
use futures_util::{FutureExt, StreamExt};
use paydirt::refusal::{Reason, refuse};
use std::{
    any::Any,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

/// Says a panic in `method` on the log, and what its caller is told: that the
/// call failed, and nothing of the panic.
pub(crate) fn panicked(method: &str, panic: Box<dyn Any + Send>) -> ConnectError {
    let what = panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    paydirt::log::say(&format!("panic ({method}): {what}"));
    ConnectError::internal("internal error")
}

/// A message larger than the `limit` bytes this server takes.
pub(crate) fn larger(limit: usize) -> ConnectError {
    refuse(
        Reason::TooLarge,
        format!("the request is larger than this server takes, {limit} bytes"),
    )
}

/// Set by the edge on a call whose one message says it is larger than this
/// server takes: the message was not read, and the call is refused here, where
/// the refusal is written as the call's protocol writes one.
#[derive(Clone, Default)]
pub(crate) struct Over(Arc<AtomicBool>);
impl Over {
    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::Release);
    }
}

/// What was said ([say]) to the caller of a call, for its answer.
#[derive(Clone, Default)]
pub struct Told(Arc<Mutex<HeaderMap>>);
impl Told {
    /// Of the call of `ctx`, which what serves it answers with
    /// [before](Told::before).
    pub fn of(ctx: &mut RequestContext) -> Self {
        let told = Self::default();
        ctx.extensions_mut().insert(told.clone());
        told
    }
    /// `headers` after what was said: a cookie the handler sets is set after
    /// the same one is cleared.
    pub fn before(&self, headers: &mut HeaderMap) {
        let mut all = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        if all.is_empty() {
            return;
        }
        for (k, v) in headers.iter() {
            if !all.get_all(k).iter().any(|told| told == v) {
                all.append(k.clone(), v.clone());
            }
        }
        *headers = all;
    }
    fn answer<T>(
        &self,
        res: Result<connectrpc::Response<T>, ConnectError>,
    ) -> Result<connectrpc::Response<T>, ConnectError> {
        match res {
            Ok(mut res) => {
                self.before(&mut res.headers);
                Ok(res)
            }
            Err(mut e) => {
                let mut headers = e.response_headers().clone();
                self.before(&mut headers);
                e.set_response_headers(headers);
                Err(e)
            }
        }
    }
}

/// Sends `headers` with the answer of the call of `ctx`, whatever it is, and
/// before the handler's own. Nothing where what serves the call has no [Told] of
/// it, as [crate::connect_service] and the file route have.
pub fn say(ctx: &RequestContext, headers: &HeaderMap) {
    if let Some(told) = ctx.extensions().get::<Told>() {
        let mut all = told.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (k, v) in headers {
            all.append(k.clone(), v.clone());
        }
    }
}

pub(crate) struct Around {
    pub(crate) limit: usize,
}
impl Around {
    /// The method a call names, as the log says it.
    fn method(ctx: &RequestContext) -> String {
        ctx.path().unwrap_or("-").to_owned()
    }
    fn begin(&self, ctx: &mut RequestContext) -> Result<Told, ConnectError> {
        if ctx
            .extensions()
            .get::<Over>()
            .is_some_and(|over| over.0.load(Ordering::Acquire))
        {
            return Err(larger(self.limit));
        }
        Ok(Told::of(ctx))
    }
}

#[connectrpc::async_trait]
impl Interceptor for Around {
    async fn intercept_unary(
        &self,
        mut req: UnaryRequest,
        next: Next<'_>,
    ) -> Result<UnaryResponse, ConnectError> {
        let told = self.begin(&mut req.ctx)?;
        let method = Self::method(&req.ctx);
        let res = AssertUnwindSafe(next.run(req)).catch_unwind().await;
        told.answer(res.unwrap_or_else(|p| Err(panicked(&method, p))))
    }

    async fn intercept_streaming(
        &self,
        mut req: StreamRequest,
        inbound: PayloadStream,
        next: NextStream<'_>,
    ) -> Result<StreamResponse, ConnectError> {
        let told = self.begin(&mut req.ctx)?;
        let method = Self::method(&req.ctx);
        let limit = self.limit;
        let inbound = inbound.map(move |message| {
            message.map_err(|e| match unread(&e) {
                true => larger(limit),
                false => e,
            })
        });
        let res = AssertUnwindSafe(next.run(req, Box::pin(inbound)))
            .catch_unwind()
            .await;
        let res = told.answer(res.unwrap_or_else(|p| Err(panicked(&method, p))))?;
        Ok(res.map_body(|body| -> PayloadStream {
            Box::pin(
                AssertUnwindSafe(body)
                    .catch_unwind()
                    .map(move |message| message.unwrap_or_else(|p| Err(panicked(&method, p)))),
            )
        }))
    }
}

/// Whether `e` is connectrpc's word for a message over the limit.
fn unread(e: &ConnectError) -> bool {
    e.code == ErrorCode::ResourceExhausted && over(e.message.as_deref().unwrap_or_default())
}
/// Whether `message` is how connectrpc says that a message is over the limit.
pub(crate) fn over(message: &str) -> bool {
    message.contains("size") && message.contains("exceeds limit")
}
