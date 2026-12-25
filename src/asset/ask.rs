//! payday's `Store.ask` (`asset/ask.go`): where the bytes of a file a client
//! holds go, or that they need not go anywhere.
use super::claim::in_namespace;
use super::direct::{no_direct_upload, upload_unanswered};
use super::error::{failed, no_tenant, too_large_for_the_store};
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
    ///   - straight to the store, by a request it signed for this namespace
    ///     ([flob::NamespaceUploader]), good for [Store::upload_ttl]: a
    ///     bucket, which holds the bytes to the digest and the size the
    ///     signature covers, under a key of this namespace's own. Nothing is
    ///     in the namespace after it; a claim takes it in ([Store::find]).
    ///   - to this server's own upload path, [Store::upload]'s, for a store
    ///     that cannot sign: a directory, a database, memory.
    ///
    /// A store that can sign and does not is not the last of those. It is
    /// refused, with the cause logged: one that will not
    /// ([flob::Error::PresignUnavailable]) as `NO_DIRECT_UPLOAD`, which an
    /// operator has to answer, and one that gave no answer as Unavailable,
    /// which waiting may. Sent here instead, every client's files would go
    /// through a server whose deployment was made so that they do not. One
    /// that would rather have that says so
    /// ([super::Options::upload_through_server]).
    ///
    /// Only the namespace is asked, and nothing is taken into it. Bytes
    /// another tenant holds are an upload like any other: an answer that
    /// differed would tell a caller whether anybody holds a digest, and
    /// confirm a size guessed for it. [flob::UploadPresigner], which signs a
    /// PUT of the pool's own key, is not asked for the same reason. An ask for
    /// bytes this tenant sent straight to the bucket and has not written on a
    /// row is signed again, and sending them again is harmless.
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
        let held = self.held_in(tenant);
        match held_ticket(&*held, d, size).await {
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
        let Some(u) = flob::as_namespace_uploader(&*held) else {
            return Ok(here);
        };
        // Read before signing, so that the time said is never later than the
        // signature's own.
        let expires = SystemTime::now() + self.sign_up;
        let err = match u.presign_upload(d, size.max(0) as u64, self.sign_up).await {
            Ok(up) if !up.url.is_empty() && !up.method.is_empty() => {
                return Ok(Ticket::Upload {
                    method: up.method,
                    url: up.url,
                    headers: up
                        .headers
                        .into_iter()
                        .map(|(k, v)| (k.to_ascii_lowercase(), v))
                        .collect(),
                    expires: Some(expires),
                });
            }
            Ok(_) => flob::Error::other("the store signed an upload with no URL"),
            // Whatever a deployment chose: the server's own path is one
            // request to the store too, and is refused what this was.
            Err(flob::Error::BlobTooLarge(_)) => return Err(too_large_for_the_store()),
            // In the namespace since the look above: another client's upload
            // of the same bytes for this tenant, taken in by its claim. And
            // gone again, if it is not found now, which is a store to ask again.
            Err(e @ flob::Error::AlreadyExists(_)) => match held_ticket(&*held, d, size).await {
                Err(gone) if gone.is_unclaimable() => e,
                other => return other,
            },
            Err(e) => e,
        };
        self.say_unsigned(&err);
        match err {
            _ if self.through => Ok(here),
            flob::Error::PresignUnavailable(_) => Err(no_direct_upload()),
            _ => Err(upload_unanswered()),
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

/// The ticket of a file the namespace `held` holds, and unclaimable where it
/// holds none.
async fn held_ticket(held: &dyn flob::Store, d: &Digest, size: i64) -> Result<Ticket, Error> {
    let n = in_namespace(held, d, size).await?;
    Ok(Ticket::Held(Asset {
        body: Some(Body::Ref(Ref {
            digest: d.as_str().to_owned(),
            size: n as i64,
            url: String::new(),
        })),
        ..Default::default()
    }))
}
