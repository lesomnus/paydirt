//! payday's `Store.Copy` (`asset/copy.go`): a file of one tenant put in
//! another's namespace by the app's own decision.
use super::error::{failed, no_tenant, not_found};
use super::{Asset, Body, Error, Ref, Store, Tenant, is_zero, parse_digest, size_in};
use flob::AddMeta;

impl Store {
    /// Puts the file `digest` the namespace of `from` holds into the
    /// namespace of `to` as well, and answers with its digest and size: what
    /// an upload of the same bytes for `to` would have answered, and what a
    /// row of `to` is then written with. It is the one way a namespace takes
    /// a file nobody sent for it, and so a decision the app makes, in its own
    /// code, about a caller it has decided may. Nothing here calls it: not
    /// the handler, and not a claim.
    ///
    /// The file is linked where the store can link it, which reads no bytes,
    /// and otherwise -- two tenants kept in two pools, a store with no link --
    /// read from `from` and added to `to`. Either way `from` keeps its file.
    ///
    /// A file `to` holds already is no error and changes nothing. One `from`
    /// does not hold is NotFound, and so is a digest that is not one.
    pub async fn copy(&self, from: &Tenant, to: &Tenant, digest: &str) -> Result<Asset, Error> {
        if is_zero(from) || is_zero(to) {
            return Err(no_tenant());
        }
        let d = parse_digest(digest).ok_or_else(not_found)?;
        let missing = |e| match e {
            flob::Error::NotExist => not_found(),
            e => failed(e),
        };
        let src = self.held_in(from);
        let size = size_in(&*src, &d).await.map_err(missing)?;
        let answer = Asset {
            body: Some(Body::Ref(Ref {
                digest: digest.to_owned(),
                size: size as i64,
                url: String::new(),
            })),
            ..Default::default()
        };
        let dst = self.held_in(to);
        match size_in(&*dst, &d).await {
            Ok(_) => return Ok(answer),
            Err(flob::Error::NotExist) => {}
            Err(e) => return Err(failed(e)),
        }

        if let Some(l) = flob::as_linker(&*dst) {
            match l.link(&d, &*src).await {
                // Held already: put there since the look above.
                Ok(_) | Err(flob::Error::AlreadyExists(_)) => return Ok(answer),
                Err(flob::Error::IncompatibleStore) => {}
                Err(e) => return Err(missing(e)),
            }
        }

        let (mut r, _) = src.open(&d).await.map_err(missing)?;
        // The digest said, so that bytes that are not the file's are refused
        // rather than kept under another name.
        let meta = AddMeta {
            digest: Some(d),
            ..Default::default()
        };
        match dst.add(meta, &mut r).await {
            Ok(_) | Err(flob::Error::AlreadyExists(_)) => Ok(answer),
            Err(e) => Err(failed(e)),
        }
    }
}
