//! payday's `Store.ask` (`asset/ask.go`): where the bytes of a file a client
//! holds go, or that they need not go anywhere.
use super::error::{failed, no_tenant};
use super::{Asset, Body, Error, Ref, Store, Tenant, is_zero};
use flob::Digest;
use flob::SystemTime;

/// What an ask is answered with: the file, where the store holds it already
/// and there is nothing to send; or else the request to send its bytes with.
#[derive(Clone, Debug, PartialEq)]
pub enum Ticket {
    /// The file the namespace holds, its digest and size, with no URL.
    Held(Asset),
    /// The request the bytes are its whole body of.
    Upload {
        method: String,
        url: String,
        /// What the request carries, each with exactly this value, the name
        /// in lower case; none for this server's own upload path.
        headers: Vec<(String, String)>,
        /// When a URL the store signed stops being good; none for this
        /// server's own path.
        expires: Option<SystemTime>,
    },
}

impl Store {
    /// Where the bytes of `d`, `size` of them, go for the namespace of
    /// `tenant`, in this order:
    ///
    ///   - nowhere, when the namespace holds them. A size said that is not the
    ///     file's is refused as a claim refuses it.
    ///   - to this server's own upload path, [Store::upload]'s.
    ///
    /// Only the namespace is asked, and nothing is taken into it. Bytes
    /// another tenant holds are an upload like any other: an answer that
    /// differed would tell a caller whether anybody holds a digest, and
    /// confirm a size guessed for it.
    ///
    /// A store that can sign an upload ([flob::UploadPresigner]: a bucket) is
    /// not asked to. What it signs puts the bytes in the store's pool and in
    /// no namespace, and only their digest would say whose they are, which a
    /// claim does not go by ([Store::find]): a client sent there would upload
    /// a file no row takes. payday signs for a place of the tenant's own,
    /// with flob's `NamespaceUploader`, which flob.rs has not (paydirt#204).
    ///
    /// More than [Store::upload_limit] is too large whichever way it would
    /// go: the limit is the server's, and a bucket is not a way round it.
    pub async fn ask(&self, tenant: &Tenant, d: &Digest, size: i64) -> Result<Ticket, Error> {
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        if size > self.upload as i64 {
            return Err(Error::too_large(self.upload));
        }
        match self.stored(tenant, d, size).await {
            Err(e) if e.is_unclaimable() => {}
            other => return other,
        }

        Ok(Ticket::Upload {
            method: "POST".into(),
            url: format!(
                "{}{}",
                self.path,
                crate::format_id(tenant).unwrap_or_default()
            ),
            headers: Vec::new(),
            expires: None,
        })
    }

    /// The ticket of a file the namespace holds, and unclaimable where it
    /// holds none.
    async fn stored(&self, tenant: &Tenant, d: &Digest, size: i64) -> Result<Ticket, Error> {
        let n = self.find(tenant, d, size).await?;
        Ok(Ticket::Held(Asset {
            body: Some(Body::Ref(Ref {
                digest: d.as_str().to_owned(),
                size: n as i64,
                url: String::new(),
            })),
            ..Default::default()
        }))
    }

    /// A URL the store signed for downloading `digest` of `tenant`, good for
    /// [Store::redirect_ttl], and when it stops being good: `Ok(None)` for a
    /// store that signs none.
    pub async fn presign(
        &self,
        tenant: &Tenant,
        digest: &str,
    ) -> Result<Option<(String, SystemTime)>, Error> {
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        let held = self.held_in(tenant);
        let Some(p) = flob::as_presigner(&*held) else {
            return Ok(None);
        };
        let d = Digest::parse(digest).map_err(|_| super::error::not_found())?;
        let expires = SystemTime::now() + self.redirect;
        match p.presign_open(&d, self.redirect).await {
            Ok((url, _)) => Ok(Some((url, expires))),
            Err(e) => Err(failed(e)),
        }
    }
}
