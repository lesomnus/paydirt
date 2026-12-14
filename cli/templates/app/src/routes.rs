//! Application-owned HTTP routes on the primary and optional browser listeners.
//!
//! A route that answers what an RPC answers in another shape -- a row's file
//! as an image -- is served as that RPC through `door`
//! (`paydirt_server::webcall`): the same credential, policy, rate limit and
//! access record as the call.
pub fn http(
    _db: &__APP_CRATE__::transport::Database,
    _door: &paydirt_server::webcall::Door,
) -> paydirt_server::axum::Router {
    paydirt_server::axum::Router::new()
}
