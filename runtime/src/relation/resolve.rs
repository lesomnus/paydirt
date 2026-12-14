//! The store's part of a relation decision: names resolved under the caller's
//! scope alone, the wall. The engine is never asked from here.
use crate::{Fault, Result, Transaction};
use serde_json::{Value, json};

impl Transaction<'_> {
    /// `$relation_names`: each reference of `req.refs` -- `{entity, ref, at}`
    /// -- as the wall lets this caller read it: `{key}` for the row it names,
    /// and `{}` for none the caller can see. A reference not found does not
    /// fail the request's transaction: what it is answered is the decision's.
    /// One that could name no row whatever the database holds is refused, as
    /// a read of it is, before any row is read; a Guard sends none here, but
    /// the call naming it on to be refused as with no Guard.
    pub(crate) fn relation_names(&mut self, req: &Value) -> Result<Value> {
        let refs = req["refs"]
            .as_array()
            .ok_or_else(|| Fault::invalid("expected refs"))?;
        let mut names = Vec::with_capacity(refs.len());
        for r in refs {
            let e = self
                .model
                .entity(r["entity"].as_str().unwrap_or_default())
                .map_err(Fault::invalid)?;
            let at = r["at"].as_str().unwrap_or_default();
            match self.lookup_at(e, &r["ref"], false, at) {
                Ok(row) => {
                    let key = e.key().map_err(Fault::invalid)?;
                    names.push(json!({ "key": row[&key.json] }));
                }
                Err(f) if f.code == "not_found" => names.push(json!({})),
                Err(f) => return Err(f),
            }
        }
        Ok(json!({ "names": names }))
    }
}
