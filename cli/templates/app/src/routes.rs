//! Application-owned HTTP routes on the primary and optional browser listeners.
//!
//! A route that answers what an RPC answers in another shape -- a row's file
//! as an image -- is served as that RPC through `door`
//! (`paydirt_server::webcall`): the same credential, policy, rate limit and
//! access record as the call, under the same deadline.
//!
//! The door writes the call's content type and Connect's header itself, so
//! nothing a browser will not send to another site on a Connect call guards
//! a route: a page of any site can make a browser send a `GET` or a form's
//! `POST` here with its cookie. A route that changes something is not a
//! `GET` and asks for what a form cannot send (a content type or a header of
//! its own), or makes a check of its own.
pub fn http(
    db: &__APP_CRATE__::transport::Database,
    door: &paydirt_server::webcall::Door,
) -> paydirt_server::axum::Router {
    // Where a page signs in: `/session`, and `/oidc/` with an issuer.
    db.sign_in_routes(door)
}
