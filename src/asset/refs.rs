//! What the rows refer to (payday's `asset/ref.go` and the generated
//! `pd.AssetRefs` / `pd.AssetErase`): a digest in a tenant's namespace for
//! each row that holds a file, and the erasure now of a tenant's files that
//! passes over those a row still refers to.
use super::{Asset, Store, Tenant, check_digest};
use std::collections::HashSet;

/// A file a row refers to: a digest, in the namespace of a tenant.
///
/// One of no tenant is a digest some row holds whose tenant could not be read
/// -- a `ref` this server did not write ([ref_of]) -- and a reader that has to
/// know which files a tenant's rows refer to counts that digest as every
/// tenant's rather than guess which one it is.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Held {
    pub tenant: Option<Tenant>,
    pub digest: String,
}

/// The file the stored asset `a` refers to, if it refers to one this server
/// keeps.
///
/// The tenant is read off `ref.url`, the two segments a claim wrote last --
/// `<tenant>/<digest>` -- and not off the path the store serves under now: a
/// row written before the path changed holds its file all the same.
///
/// `embedded`, and an asset that is neither, refer to nothing: `Ok(None)`. A
/// `ref` this server did not write -- a digest that is not one, a URL whose
/// last two segments are not a tenant and that digest -- is an error that says
/// why, for a caller to count and log, carrying the digest and no tenant. It
/// is never a reason to stop: one row an app wrote by hand is not every row.
pub fn ref_of(a: &Asset) -> Result<Option<Held>, (Held, String)> {
    let Some(r) = a.reference() else {
        return Ok(None);
    };
    let held = Held {
        tenant: None,
        digest: r.digest.clone(),
    };
    if let Some(why) = check_digest(&r.digest) {
        return Err((held, format!("ref.digest {why}")));
    }
    let not_ours = |held: Held| {
        Err((
            held,
            format!(
                "ref.url {:?} does not end in the digest the row holds, so this server did not write it",
                r.url
            ),
        ))
    };
    let Some((rest, last)) = r.url.rsplit_once('/') else {
        return not_ours(held);
    };
    if last != r.digest {
        return not_ours(held);
    }
    let tenant = rest
        .rsplit_once('/')
        .map(|(_, seg)| seg)
        .and_then(|seg| {
            crate::parse_id(seg).filter(|t| crate::format_id(t).as_deref() == Some(seg))
        })
        .filter(|t| !super::is_zero(t));
    match tenant {
        Some(t) => Ok(Some(Held {
            tenant: Some(t),
            digest: r.digest.clone(),
        })),
        None => Err((
            held,
            format!("ref.url {:?} names no tenant before the digest", r.url),
        )),
    }
}

/// What a stored column value refers to, as the read of every row counts it
/// (payday's `assetRefOf`): nothing for no file or an embedded one, and a
/// `ref` this server did not write as a digest of no tenant. A value that is
/// not a `payday.Asset` at all refers to nothing. A column that holds files
/// rather than being one is read by [Shape::held](super::Shape::held).
pub fn held_by(stored: &serde_json::Value) -> Option<Held> {
    let a = Asset::from_json(stored).ok()?;
    match ref_of(&a) {
        Ok(v) => v,
        Err((held, _)) => Some(held),
    }
}

impl Store {
    /// Erases the files `digests` of `tenant` now, from its namespace
    /// ([Store::erase]), except those `held` says a row still refers to -- a
    /// row of `tenant`'s, or a `ref` whose tenant cannot be read -- which it
    /// passes over. It answers which it erased and which it kept, each in the
    /// order `digests` names them. What an app that forgets a person calls
    /// (through its database's `asset_erase`), with every file the rows refer
    /// to, after erasing or emptying the rows that held the person's files.
    pub async fn erase_unheld(
        &self,
        tenant: &Tenant,
        digests: &[&str],
        held: impl IntoIterator<Item = Held>,
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let held: HashSet<String> = held
            .into_iter()
            .filter(|h| h.tenant.is_none_or(|t| t == *tenant))
            .map(|h| h.digest)
            .collect();
        let (kept, erased): (Vec<&str>, Vec<&str>) =
            digests.iter().copied().partition(|d| held.contains(*d));
        self.erase(tenant, &erased).await?;
        Ok((
            erased.into_iter().map(str::to_owned).collect(),
            kept.into_iter().map(str::to_owned).collect(),
        ))
    }
}
