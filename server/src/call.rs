//! What stands around every call's handler, whatever protocol brought it:
//! what panics in one is the call's failure and nobody else's (payday's
//! `grpcx.Recover`).
use connectrpc::{
    ConnectError, Interceptor, Next, NextStream, PayloadStream, RequestContext,
    interceptor::{StreamRequest, StreamResponse, UnaryRequest, UnaryResponse},
};
use futures_util::{FutureExt, StreamExt};
use std::{any::Any, panic::AssertUnwindSafe};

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

pub(crate) struct Around;
impl Around {
    /// The method a call names, as the log says it.
    fn method(ctx: &RequestContext) -> String {
        ctx.path().unwrap_or("-").to_owned()
    }
}

#[connectrpc::async_trait]
impl Interceptor for Around {
    async fn intercept_unary(
        &self,
        req: UnaryRequest,
        next: Next<'_>,
    ) -> Result<UnaryResponse, ConnectError> {
        let method = Self::method(&req.ctx);
        let res = AssertUnwindSafe(next.run(req)).catch_unwind().await;
        res.unwrap_or_else(|p| Err(panicked(&method, p)))
    }

    async fn intercept_streaming(
        &self,
        req: StreamRequest,
        inbound: PayloadStream,
        next: NextStream<'_>,
    ) -> Result<StreamResponse, ConnectError> {
        let method = Self::method(&req.ctx);
        let res = AssertUnwindSafe(next.run(req, inbound))
            .catch_unwind()
            .await;
        let res = res.unwrap_or_else(|p| Err(panicked(&method, p)))?;
        Ok(res.map_body(|body| -> PayloadStream {
            Box::pin(
                AssertUnwindSafe(body)
                    .catch_unwind()
                    .map(move |message| message.unwrap_or_else(|p| Err(panicked(&method, p)))),
            )
        }))
    }
}
