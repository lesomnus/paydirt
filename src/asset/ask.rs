//! payday's `Store.ask` (`asset/ask.go`): where the bytes of a file a client
//! holds go, or that they need not go anywhere.
use super::error::{failed, log, no_tenant};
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
    ///   - nowhere, when the store holds them: in the namespace, or in the
    ///     pool, from which they are taken into the namespace now, as a claim
    ///     takes them. A size said that is not the file's is refused as a
    ///     claim refuses it.
    ///   - straight to the store, by a request it signed
    ///     ([flob::UploadPresigner]), good for [Store::upload_ttl]: a bucket,
    ///     which holds the bytes to the digest and the size the signature
    ///     covers. Nothing is in the namespace after it; a claim takes it in.
    ///   - to this server's own upload path, [Store::upload]'s, for every
    ///     store that signs no upload -- one that cannot, one that will not
    ///     for this file ([flob::Error::PresignUnavailable]), and one that
    ///     failed to sign, which is logged: a client sent here uploads late,
    ///     and one refused does not upload at all.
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

        let here = Ticket::Upload {
            method: "POST".into(),
            url: format!(
                "{}{}",
                self.path,
                crate::format_id(tenant).unwrap_or_default()
            ),
            headers: Vec::new(),
            expires: None,
        };
        let held = self.held_in(tenant);
        let Some(p) = flob::as_upload_presigner(&*held) else {
            return Ok(here);
        };
        // Read before signing, so that the time said is never later than the
        // signature's own.
        let expires = SystemTime::now() + self.sign_up;
        match p.presign_add(d, size.max(0) as u64, self.sign_up).await {
            Ok(up) if up.pooled => self.stored_or(tenant, d, size, here).await,
            Err(flob::Error::AlreadyExists(_)) => self.stored_or(tenant, d, size, here).await,
            Ok(up) if up.url.is_empty() || up.method.is_empty() => {
                log(
                    "asset: the file store signed an upload with no URL; the upload is sent here (/payday.AssetService/Upload)",
                );
                Ok(here)
            }
            Ok(up) => Ok(Ticket::Upload {
                method: up.method,
                url: up.url,
                headers: up
                    .headers
                    .into_iter()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v))
                    .collect(),
                expires: Some(expires),
            }),
            Err(flob::Error::PresignUnavailable) => Ok(here),
            Err(e) => {
                log(&format!(
                    "asset: the file store did not sign an upload; the upload is sent here (/payday.AssetService/Upload): {e}"
                ));
                Ok(here)
            }
        }
    }

    /// The ticket of a file the store holds -- in the namespace, or in its
    /// pool, then taken into the namespace -- and unclaimable where it holds
    /// none.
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

    /// [Store::stored], or `here` where nothing is held after all: put in the
    /// pool, or in the namespace, by another client's upload of the same
    /// bytes, which the store said and a second look did not find.
    async fn stored_or(
        &self,
        tenant: &Tenant,
        d: &Digest,
        size: i64,
        here: Ticket,
    ) -> Result<Ticket, Error> {
        match self.stored(tenant, d, size).await {
            Err(e) if e.is_unclaimable() => Ok(here),
            other => other,
        }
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
