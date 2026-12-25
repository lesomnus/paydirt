//! Which tenants' files a call may reach (payday's `asset/tenants.go`): what a
//! [Handler](super::handler::Handler) asks of every request, once the name in
//! the path is resolved to a tenant and before the store is asked anything.
use super::Tenant;
use super::handler::{Admitted, METHOD_UPLOAD};
use connectrpc::ConnectError;
use flob::BoxFuture;
use std::future::Future;
use std::sync::Arc;

/// Why a [TenantRule] does not admit a call.
#[derive(Debug)]
pub enum Refused {
    /// The call may not name this tenant, and is answered as if there were
    /// none: a download `NotFound` in the words of a digest the tenant does
    /// not hold, an upload or an ask `NotFound` in the words of an alias that
    /// names no tenant. So nothing is told of the tenant, as the wall tells
    /// nothing of a row the caller may not see.
    Tenant,
    /// Any other error, answered as it is.
    Error(ConnectError),
}

impl From<ConnectError> for Refused {
    fn from(e: ConnectError) -> Self {
        Self::Error(e)
    }
}

/// Whether a call the door admitted may reach the files of a tenant: asked of
/// an upload or an ask, as [METHOD_UPLOAD], and of a download, as
/// [METHOD_DOWNLOAD](super::handler::METHOD_DOWNLOAD). What it knows of the
/// caller is what the door said, [Admitted].
///
/// Ready-made: [own_tenant], which a handler asks when it is told nothing
/// else, [in_scope], [any_tenant] and [tenants_by], and [by_method] to ask an
/// upload one and a download another.
#[cfg(not(target_arch = "wasm32"))]
pub type TenantRule = Arc<
    dyn Fn(&Admitted, &Tenant, &'static str) -> BoxFuture<'static, Result<(), Refused>>
        + Send
        + Sync,
>;
#[cfg(target_arch = "wasm32")]
pub type TenantRule =
    Arc<dyn Fn(&Admitted, &Tenant, &'static str) -> BoxFuture<'static, Result<(), Refused>>>;

fn decided(r: Result<(), Refused>) -> BoxFuture<'static, Result<(), Refused>> {
    Box::pin(std::future::ready(r))
}

/// `yes`, for a call there is somebody on: with nobody there is no tenant to
/// compare with, and the answer is to say who is asking.
fn somebodys(a: &Admitted, yes: bool) -> Result<(), Refused> {
    if a.nobody {
        return Err(ConnectError::unauthenticated("who is asking?").into());
    }
    if yes { Ok(()) } else { Err(Refused::Tenant) }
}

/// The caller's own tenant and no other, whatever else the caller may see.
/// A caller of no tenant is refused each one it names.
pub fn own_tenant() -> TenantRule {
    Arc::new(|a, t, _| decided(somebodys(a, a.tenant.as_ref() == Some(t))))
}

/// The tenants the wall lets the call see: what a read of the call would be
/// narrowed to, so files follow rows. That is the tenant policy's answer for
/// this method, met with a represented call's other party and the credential's
/// grant; with none of them, the caller's own tenant.
pub fn in_scope() -> TenantRule {
    Arc::new(|a, t, _| decided(somebodys(a, a.scope.contains(t))))
}

/// Any tenant: the door alone admits. Whoever it admits downloads a file of
/// any tenant whose identifier and digest it knows, and puts bytes in any
/// tenant's namespace; and a public method is served to nobody. For files that
/// are nobody's secret, and for an app whose own interceptor decides.
pub fn any_tenant() -> TenantRule {
    Arc::new(|_, _, _| decided(Ok(())))
}

/// The app's own question, whether the call may reach the tenant's files:
/// `false` is refused as every rule here refuses, and an error is answered as
/// it is. It is asked of an upload and a download alike.
#[cfg(not(target_arch = "wasm32"))]
pub fn tenants_by<F, R>(may: F) -> TenantRule
where
    F: Fn(Admitted, Tenant) -> R + Send + Sync + 'static,
    R: Future<Output = Result<bool, ConnectError>> + Send + 'static,
{
    Arc::new(move |a, t, _| asked(may(a.clone(), *t)))
}
/// The app's own question, whether the call may reach the tenant's files:
/// `false` is refused as every rule here refuses, and an error is answered as
/// it is. It is asked of an upload and a download alike.
#[cfg(target_arch = "wasm32")]
pub fn tenants_by<F, R>(may: F) -> TenantRule
where
    F: Fn(Admitted, Tenant) -> R + 'static,
    R: Future<Output = Result<bool, ConnectError>> + 'static,
{
    Arc::new(move |a, t, _| asked(may(a.clone(), *t)))
}

fn asked<R>(answer: R) -> BoxFuture<'static, Result<(), Refused>>
where
    R: Future<Output = Result<bool, ConnectError>> + flob::MaybeSend + 'static,
{
    Box::pin(async move {
        if answer.await? {
            Ok(())
        } else {
            Err(Refused::Tenant)
        }
    })
}

/// `upload` for an upload and an ask, and `download` for a download: an app
/// whose readers of a tenant's rows download its files, and only its members
/// put files there, says `by_method(own_tenant(), in_scope())`.
pub fn by_method(upload: TenantRule, download: TenantRule) -> TenantRule {
    Arc::new(move |a, t, method| {
        if method == METHOD_UPLOAD {
            upload(a, t, method)
        } else {
            download(a, t, method)
        }
    })
}
