//! The files rows refer to (payday's `asset` package, `docs/guide/files.md`):
//! the bytes in a flob store, and on the row a `payday.Asset` naming them by
//! digest.
//!
//! A client uploads a file and has its digest; a write whose request carries
//! that digest is claimed by the gate ([gate]) for the tenant of the row, and
//! what [Store::claim] answers is what the row keeps. The digest is the access
//! right within a tenant: whoever knows it, and may call the upload and the
//! download methods, may write it on a row and download it; which tenants' files
//! a call may name at all is the handler's to ask ([TenantRule]). Files are kept in a
//! flob namespace a tenant ([namespace_of]), and a file comes to be in one
//! because its bytes were sent for that tenant -- an upload, here or straight to
//! a bucket, or `embedded` in a write -- or because the app copied it there ([Store::copy]). The digest of
//! a file of another tenant's alone puts nothing there and tells nothing: a
//! claim and an ask answer it as one nobody holds. A file nothing refers to
//! is kept: nothing here removes one, but [Store::erase],
//! [Store::erase_unheld] and [Store::empty], which an app calls.
mod ask;
pub mod bridge;
#[cfg(test)]
mod bridge_tests;
mod claim;
/// The files of a server from Rust: payday's `assetclient`.
#[cfg(all(feature = "asset-client", not(target_arch = "wasm32")))]
pub mod client;
mod config;
mod copy;
mod direct;
mod error;
pub mod gate;
pub mod handler;
#[cfg(test)]
mod handler_tests;
mod json;
mod nested;
mod patch;
mod refs;
pub mod sandbox;
mod tenants;
#[cfg(test)]
mod tenants_tests;
#[cfg(test)]
mod tests;

pub use ask::Ticket;
pub use claim::{check_digest, check_media_type, check_name};
pub use config::Config;
pub use error::{Error, Violation, at};
/// The flob a store is made on, for an app that hands one in.
pub use flob;
pub use json::{Asset, Body, Ref};
pub use nested::{Member, Message, Place, Shape};
pub use patch::{Column, claim_patch, claim_patch_in};
pub use refs::{Held, held_by, ref_of};
pub use tenants::{Refused, TenantRule, any_tenant, by_method, in_scope, own_tenant, tenants_by};

use error::{failed, no_tenant, not_found};
use flob::{AddMeta, BlobReader, Digest, Source, Stores};
use futures_util::io::AsyncRead;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

/// Where the files are served, and so the start of every `ref.url`.
pub const DEFAULT_PATH: &str = "/files/";
/// The most one upload may be, in bytes: 64 MiB.
pub const DEFAULT_UPLOAD_LIMIT: u64 = 64 << 20;
/// The most `embedded` may be, in bytes: 64 KiB.
pub const DEFAULT_EMBEDDED_LIMIT: u64 = 64 << 10;
/// How long a URL a store signed for a download is good for.
pub const DEFAULT_REDIRECT_TTL: Duration = Duration::from_secs(5 * 60);
/// How long a URL a store signed for an upload is good for.
pub const DEFAULT_UPLOAD_TTL: Duration = Duration::from_secs(5 * 60);

/// A tenant's identifier, which every file is kept under.
pub type Tenant = [u8; 16];

/// How a [Store] is set up. A field left `None` or zero is its default.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// The URL path the files are served under: it begins and ends with `/`.
    pub path: Option<String>,
    pub upload_limit: u64,
    pub embedded_limit: u64,
    pub redirect_ttl: Option<Duration>,
    pub upload_ttl: Option<Duration>,
    /// An upload goes through this server where the store can sign one and does
    /// not. False refuses it, and [Store::check] refuses the store: what a
    /// bucket is for is that the bytes do not pass through here. It says
    /// nothing to a store that cannot sign, whose uploads are the server's.
    pub upload_through_server: bool,
}

/// The flob stores a [Store] holds. flob drops `Send` and `Sync` on wasm32,
/// where there is one thread, and the generated gate a store is handed to is
/// held to them on every target; there they are wrapped to say so, as the
/// sandbox's own futures are.
#[cfg(not(target_arch = "wasm32"))]
type Shared = Arc<dyn Stores>;
#[cfg(target_arch = "wasm32")]
type Shared = send_wrapper::SendWrapper<Arc<dyn Stores>>;

/// Where the files of every tenant are kept, on flob stores.
pub struct Store {
    stores: Shared,
    path: String,
    upload: u64,
    embedded: u64,
    redirect: Duration,
    sign_up: Duration,
    through: bool,
    unsigned: direct::Unsigned,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("path", &self.path)
            .field("upload", &self.upload)
            .field("embedded", &self.embedded)
            .finish_non_exhaustive()
    }
}

/// What a namespace a tenant is named with: a prefix and the identifier, so
/// that on a flob store that is also the trail's archive a tenant's audit
/// chunks are not files to download by digest.
const NAMESPACE_PREFIX: &str = "asset-";

/// The flob namespace the files of `tenant`'s rows are kept in: `asset-` and
/// the identifier as payday writes one.
pub fn namespace_of(tenant: &Tenant) -> String {
    NAMESPACE_PREFIX.to_owned() + &crate::format_id(tenant).unwrap_or_default()
}

fn is_zero(tenant: &Tenant) -> bool {
    tenant.iter().all(|&b| b == 0)
}

impl Store {
    pub fn new(stores: Arc<dyn Stores>, o: Options) -> Result<Self, String> {
        let path = o
            .path
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| DEFAULT_PATH.into());
        if !path.starts_with('/') || !path.ends_with('/') {
            return Err(format!(
                "asset: path {path:?}: it begins and ends with a `/`, so that a URL is the path, the namespace and the digest"
            ));
        }
        let or = |v: u64, d: u64| if v == 0 { d } else { v };
        let ttl = |v: Option<Duration>, d: Duration| v.filter(|v| !v.is_zero()).unwrap_or(d);
        #[cfg(target_arch = "wasm32")]
        let stores = send_wrapper::SendWrapper::new(stores);
        Ok(Self {
            stores,
            path,
            upload: or(o.upload_limit, DEFAULT_UPLOAD_LIMIT),
            embedded: or(o.embedded_limit, DEFAULT_EMBEDDED_LIMIT),
            redirect: ttl(o.redirect_ttl, DEFAULT_REDIRECT_TTL),
            sign_up: ttl(o.upload_ttl, DEFAULT_UPLOAD_TTL),
            through: o.upload_through_server,
            unsigned: Default::default(),
        })
    }

    /// A store in memory, with every default: what a page under the sandbox
    /// claims its files in, as payday's sandbox does. They go with the page.
    pub fn in_memory() -> Arc<Self> {
        let stores: Arc<dyn Stores> = Arc::new(flob::MemStores::new());
        Arc::new(Self::new(stores, Options::default()).expect("the default options are good"))
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn upload_limit(&self) -> u64 {
        self.upload
    }
    pub fn embedded_limit(&self) -> u64 {
        self.embedded
    }
    pub fn redirect_ttl(&self) -> Duration {
        self.redirect
    }
    pub fn upload_ttl(&self) -> Duration {
        self.sign_up
    }
    pub fn stores(&self) -> &Arc<dyn Stores> {
        &self.stores
    }

    /// Where the file `digest` of `tenant` is downloaded from, relative to the
    /// server's HTTP address: the path, the tenant and the digest.
    pub fn url(&self, tenant: &Tenant, digest: &str) -> String {
        format!(
            "{}{}/{digest}",
            self.path,
            crate::format_id(tenant).unwrap_or_default()
        )
    }

    fn held_in(&self, tenant: &Tenant) -> Arc<dyn flob::Store> {
        self.stores.store(&namespace_of(tenant))
    }

    /// Stores what `r` reads in the namespace of `tenant`, and answers with
    /// its digest and size, and whether it is new. More than the upload limit
    /// is refused, and nothing of it is kept.
    pub async fn upload(
        &self,
        tenant: &Tenant,
        r: &mut (dyn Source + '_),
    ) -> Result<(Asset, bool), Error> {
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        let held = self.held_in(tenant);
        let mut limited = Limited {
            r,
            left: self.upload as i64,
        };
        let (digest, created) = match held.add(AddMeta::default(), &mut limited).await {
            Ok(m) => (m.digest, true),
            Err(flob::Error::AlreadyExists(d)) => (d, false),
            Err(_) if limited.left < 0 => return Err(Error::too_large(self.upload)),
            Err(flob::Error::Io(e)) if e.get_ref().is_some_and(|e| e.is::<TooLarge>()) => {
                return Err(Error::too_large(self.upload));
            }
            Err(e) => return Err(failed(e)),
        };
        let size = size_in(&*held, &digest).await.map_err(failed)?;
        Ok((
            Asset {
                body: Some(Body::Ref(Ref {
                    digest: digest.into_string(),
                    size: size as i64,
                    url: String::new(),
                })),
                ..Default::default()
            },
            created,
        ))
    }

    /// The file `digest` of `tenant`, as a handler serves it: its bytes, how
    /// many there are, and when the namespace took it, where the store says.
    /// What the namespace does not hold is NotFound, as is a digest that is
    /// not one.
    pub async fn open(
        &self,
        tenant: &Tenant,
        digest: &str,
    ) -> Result<(Box<dyn BlobReader>, u64, Option<flob::SystemTime>), Error> {
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        let d = parse_digest(digest).ok_or_else(not_found)?;
        let (r, mut info) = match self.held_in(tenant).open(&d).await {
            Ok(v) => v,
            Err(flob::Error::NotExist) => return Err(not_found()),
            Err(e) => return Err(failed(e)),
        };
        let size = info.size().await.map_err(failed)?;
        let added = info.added().await.ok();
        Ok((r, size, added))
    }

    /// The size of the file `digest` of `tenant`, refused in the words
    /// [Store::open] refuses in, opening nothing.
    pub async fn held(&self, tenant: &Tenant, digest: &str) -> Result<u64, Error> {
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        let d = parse_digest(digest).ok_or_else(not_found)?;
        match size_in(&*self.held_in(tenant), &d).await {
            Ok(size) => Ok(size),
            Err(flob::Error::NotExist) => Err(not_found()),
            Err(e) => Err(failed(e)),
        }
    }

    /// Takes the files `digests` out of the namespace of `tenant` now. It does
    /// not ask whether a row still refers to one. A digest the namespace does
    /// not hold is no error; one that is not a digest is, and nothing is erased.
    pub async fn erase(&self, tenant: &Tenant, digests: &[&str]) -> Result<(), String> {
        if is_zero(tenant) {
            return Err(no_tenant().message);
        }
        let mut ds = Vec::with_capacity(digests.len());
        for d in digests {
            if let Some(why) = check_digest(d) {
                return Err(format!("asset: erase: {d:?} {why}"));
            }
            ds.push(Digest::parse(d).map_err(|e| e.to_string())?);
        }
        let held = self.held_in(tenant);
        for d in ds {
            match held.erase(&d).await {
                Ok(()) | Err(flob::Error::NotExist) => {}
                Err(e) => return Err(format!("asset: erase {d}: {e}")),
            }
        }
        Ok(())
    }

    /// Erases every file in the namespace of `tenant`, and answers how many it
    /// erased: what an app calls as a tenant leaves. What was uploaded straight
    /// to a bucket and claimed by no row goes too, and is not in the count.
    pub async fn empty(&self, tenant: &Tenant) -> Result<usize, String> {
        use futures_util::StreamExt;
        if is_zero(tenant) {
            return Err(no_tenant().message);
        }
        let ns = namespace_of(tenant);
        let held = self.stores.store(&ns);
        let Some(w) = flob::as_walker(&*held) else {
            return Err(format!(
                "asset: empty {ns}: the flob store cannot walk a namespace, so what it holds cannot be found to erase"
            ));
        };
        // First what no walk lists, the uploads straight to a bucket that no
        // row claimed: before the walk, so that it finds what a claim took in
        // until now.
        if let Some(u) = flob::as_namespace_uploader(&*held) {
            u.drop_uploads()
                .await
                .map_err(|e| format!("asset: empty {ns}: {e}"))?;
        }
        // Walked whole before anything is erased.
        let mut ds = Vec::new();
        let mut walk = w.walk();
        while let Some(info) = walk.next().await {
            ds.push(
                info.map_err(|e| format!("asset: empty {ns}: {e}"))?
                    .digest()
                    .clone(),
            );
        }
        drop(walk);
        let mut n = 0;
        for d in ds {
            held.erase(&d)
                .await
                .map_err(|e| format!("asset: empty {ns}: {e}"))?;
            n += 1;
        }
        Ok(n)
    }
}

/// `d` as flob's digest, when it is one the store answers with.
fn parse_digest(d: &str) -> Option<Digest> {
    check_digest(d)
        .is_none()
        .then(|| Digest::parse(d).ok())
        .flatten()
}

async fn size_in(st: &dyn flob::Store, d: &Digest) -> flob::Result<u64> {
    st.stat(d).await?.size().await
}

#[derive(Debug)]
struct TooLarge;
impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("asset: larger than the server takes in one upload")
    }
}
impl std::error::Error for TooLarge {}

/// Reads at most `left` bytes, and fails past them, rather than ending a
/// body that is too long as if it were the whole of it: the store would keep
/// the first bytes of something larger as though they were the file. One
/// byte more than is left is read, so that a body of exactly the limit ends
/// with the reader's end and one byte longer is told apart.
struct Limited<'a> {
    r: &'a mut (dyn Source + 'a),
    left: i64,
}

impl AsyncRead for Limited<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.left < 0 {
            return Poll::Ready(Err(std::io::Error::other(TooLarge)));
        }
        let max = (self.left as u64 + 1).min(buf.len() as u64) as usize;
        let this = &mut *self;
        match Pin::new(&mut *this.r).poll_read(cx, &mut buf[..max]) {
            Poll::Ready(Ok(n)) => {
                this.left -= n as i64;
                if this.left < 0 {
                    return Poll::Ready(Err(std::io::Error::other(TooLarge)));
                }
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }
}
