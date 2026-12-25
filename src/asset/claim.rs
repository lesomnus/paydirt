//! payday's `Store.Claim` (`asset/claim.go`): what a row keeps of the asset a
//! request wrote.
use super::error::{failed, no_tenant, unclaimable};
use super::{Asset, Body, Error, Ref, Store, Tenant, is_zero, size_in};
use flob::{AddMeta, Digest};

impl Store {
    /// What a row keeps of the asset `a` a request wrote: its file found
    /// among what `tenant`'s namespace holds, or in the tenant's own upload
    /// straight to a bucket, and nowhere else, or `embedded` stored there, with a `ref` of the store's own writing: the size the
    /// store says and the URL [Store::url] writes. A request's `url` is not
    /// read, and its `size`, said, is held to the store's. `None` is `None`.
    /// `tenant` is the row's, which is not always the caller's.
    ///
    /// A refusal names its field relative to the asset, and a caller puts it
    /// under its own with [super::at].
    pub async fn claim(&self, tenant: &Tenant, a: Option<&Asset>) -> Result<Option<Asset>, Error> {
        let Some(a) = a else { return Ok(None) };
        if is_zero(tenant) {
            return Err(no_tenant());
        }
        // Everything the request can be told is wrong with it, before the
        // store is asked anything.
        let mut vs = Vec::new();
        if let Some(why) = check_name(&a.name) {
            vs.push(super::Violation::new("name", why));
        }
        if let Some(why) = check_media_type(&a.media_type) {
            vs.push(super::Violation::new("media_type", why));
        }
        match &a.body {
            Some(Body::Ref(r)) => {
                if let Some(why) = check_digest(&r.digest) {
                    vs.push(super::Violation::new("ref.digest", why));
                }
            }
            Some(Body::Embedded(b)) => {
                if b.len() as u64 > self.embedded {
                    vs.push(super::Violation::new(
                        "embedded",
                        "larger than the server takes in a call; upload it, and send its digest",
                    ));
                }
            }
            None => vs.push(super::Violation::new(
                "",
                "names no file: it says neither `ref` nor `embedded`",
            )),
        }
        if !vs.is_empty() {
            return Err(Error::invalid(vs));
        }
        let (digest, size) = match &a.body {
            Some(Body::Ref(r)) => {
                let d = Digest::parse(&r.digest).map_err(|_| unclaimable())?;
                let size = self.find(tenant, &d, r.size).await?;
                (d, size)
            }
            Some(Body::Embedded(b)) => self.embed(tenant, b).await?,
            None => unreachable!("refused above"),
        };
        let url = self.url(tenant, digest.as_str());
        Ok(Some(Asset {
            body: Some(Body::Ref(Ref {
                digest: digest.into_string(),
                size: size as i64,
                url,
            })),
            name: a.name.clone(),
            media_type: a.media_type.clone(),
        }))
    }

    /// The size of `d` in the tenant's namespace, held to what the request
    /// said, and unclaimable where the namespace does not hold it. Where it
    /// does not and the store takes uploads made straight to it for one
    /// namespace ([flob::NamespaceUploader]: a bucket), the tenant's own
    /// upload of `d` is taken in now, and found.
    ///
    /// The namespace and its own upload, and nothing else. What another
    /// tenant's namespace holds, or the store's pool, is not looked for:
    /// [flob::PoolLinker] would put a file in this namespace on the strength
    /// of its digest alone, and a caller who knew a digest of another
    /// tenant's would have the file. The refusal is that of a digest nobody
    /// holds, by the same requests to the store. A copy between two tenants
    /// is [Store::copy], the app's to call.
    async fn find(&self, tenant: &Tenant, d: &Digest, said: i64) -> Result<u64, Error> {
        let held = self.held_in(tenant);
        match in_namespace(&*held, d, said).await {
            Err(e) if e.is_unclaimable() => {}
            other => return other,
        }
        let Some(u) = flob::as_namespace_uploader(&*held) else {
            return Err(unclaimable());
        };
        // Zero is a size not said, and one less than nothing is no upload's.
        let size = (said != 0).then(|| u64::try_from(said).unwrap_or(u64::MAX));
        match u.take_upload(d, size, Default::default()).await {
            Ok(m) => Ok(m.size),
            // Taken in by another claim of it since the look above.
            Err(flob::Error::AlreadyExists(_)) => in_namespace(&*held, d, said).await,
            Err(flob::Error::NotExist) => Err(unclaimable()),
            // With no size said it is the store's failure: an upload whose
            // checksum is not the digest's.
            Err(flob::Error::DigestMismatch) if said != 0 => Err(wrong_size()),
            Err(e) => Err(failed(e)),
        }
    }

    /// Stores `b` in the tenant's namespace and answers with its digest and
    /// size. The same bytes held already are the same answer.
    async fn embed(&self, tenant: &Tenant, b: &[u8]) -> Result<(Digest, u64), Error> {
        let mut r = futures_util::io::Cursor::new(b);
        match self.held_in(tenant).add(AddMeta::default(), &mut r).await {
            Ok(m) => Ok((m.digest, b.len() as u64)),
            Err(flob::Error::AlreadyExists(d)) => Ok((d, b.len() as u64)),
            Err(e) => Err(failed(e)),
        }
    }
}

/// The size of `d` in `held`, a tenant's namespace, held to the size said;
/// unclaimable where the namespace does not hold it.
pub(super) async fn in_namespace(
    held: &dyn flob::Store,
    d: &Digest,
    said: i64,
) -> Result<u64, Error> {
    let size = match size_in(held, d).await {
        Ok(size) => size,
        Err(flob::Error::NotExist) => return Err(unclaimable()),
        Err(e) => return Err(failed(e)),
    };
    check_size(said, size)?;
    Ok(size)
}

fn check_size(said: i64, size: u64) -> Result<(), Error> {
    if said == 0 || said == size as i64 {
        Ok(())
    } else {
        Err(wrong_size())
    }
}

fn wrong_size() -> Error {
    Error::invalid_field("ref.size", "is not the size of the file this digest names")
}

const NOT_A_DIGEST: &str = r#"is not a digest: "sha256:" and 64 lower-case hex digits"#;

/// What is wrong with `d` as a digest: SHA-256 alone, in the one spelling
/// the store answers with.
pub fn check_digest(d: &str) -> Option<&'static str> {
    let Some(hex) = d.strip_prefix("sha256:") else {
        return Some(NOT_A_DIGEST);
    };
    (hex.len() != 64
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(NOT_A_DIGEST)
}

/// What is wrong with `v` as a file name: one name, no path, no control
/// character.
pub fn check_name(v: &str) -> Option<&'static str> {
    if v.len() > 255 {
        Some("longer than 255 bytes")
    } else if v == "." || v == ".." {
        Some("is a path, and a name is one file's")
    } else if v.contains(['/', '\\']) {
        Some("holds a path separator, and a name is one file's")
    } else if v.chars().any(char::is_control) {
        Some("holds a control character")
    } else {
        None
    }
}

/// What is wrong with `v` as a media type: "type/subtype", with parameters
/// if any, as RFC 2045 writes it and Go's `mime.ParseMediaType` reads it.
/// Empty is saying none.
pub fn check_media_type(v: &str) -> Option<&'static str> {
    if v.is_empty() {
        return None;
    }
    if v.chars().any(char::is_control) {
        return Some("holds a control character");
    }
    let Some(t) = parse_media_type(v) else {
        return Some("is not a media type");
    };
    match t.split_once('/') {
        Some((main, sub)) if !main.is_empty() && !sub.is_empty() => None,
        _ => Some(r#"is not a media type: "type/subtype""#),
    }
}

fn is_tspecial(c: char) -> bool {
    "()<>@,;:\\\"/[]?=".contains(c)
}

fn is_token_char(c: char) -> bool {
    c > ' ' && c < '\x7f' && !is_tspecial(c)
}

fn consume_token(v: &str) -> (&str, &str) {
    let end = v.find(|c| !is_token_char(c)).unwrap_or(v.len());
    v.split_at(end)
}

/// A value: a token, or a quoted string.
fn consume_value(v: &str) -> Option<&str> {
    let Some(rest) = v.strip_prefix('"') else {
        let (token, rest) = consume_token(v);
        return (!token.is_empty()).then_some(rest);
    };
    let mut chars = rest.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some(&rest[i + 1..]),
            '\\' => {
                chars.next()?;
            }
            '\r' | '\n' => return None,
            _ => {}
        }
    }
    None
}

/// The media type `v` is, lower-cased, where Go's `mime.ParseMediaType`
/// reads one, parameters checked and dropped.
pub(crate) fn parse_media_type(v: &str) -> Option<String> {
    let (base, mut params) = v.find(';').map_or((v, ""), |i| v.split_at(i));
    let base = base.trim().to_lowercase();
    let (main, rest) = consume_token(&base);
    if main.is_empty() {
        return None;
    }
    if !rest.is_empty() {
        let sub = rest.strip_prefix('/')?;
        let (sub, rest) = consume_token(sub);
        if sub.is_empty() || !rest.is_empty() {
            return None;
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    loop {
        params = params.trim_start();
        if params.is_empty() {
            break;
        }
        let rest = params.strip_prefix(';')?;
        let p = rest.trim_start();
        let (key, after) = consume_token(p);
        if key.is_empty() {
            if rest.trim() == "" {
                // Trailing semicolons are ignored.
                break;
            }
            return None;
        }
        let after = after.trim_start().strip_prefix('=')?;
        params = consume_value(after.trim_start())?;
        if !seen.insert(key.to_lowercase()) {
            return None;
        }
    }
    Some(base)
}
