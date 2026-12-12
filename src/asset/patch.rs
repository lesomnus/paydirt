//! payday's `Store.ClaimPatch` (`asset/patch.go`): the claim of the file a
//! patch document writes to a column, over the document as protobuf JSON.
use super::{Asset, Error, Store, Tenant, at};
use connectrpc::ErrorCode;
use serde_json::Value;
use std::future::Future;

/// A column that holds a file, as a patch document may name it.
#[derive(Clone, Copy, Debug)]
pub struct Column {
    pub name: &'static str,
    pub json: &'static str,
    pub number: u32,
}

impl Column {
    fn named(&self, key: &Value) -> bool {
        let Some(o) = key.as_object().filter(|o| !o.is_empty()) else {
            return false;
        };
        o.iter().all(|(kind, v)| match kind.as_str() {
            "name" => v == self.name,
            "jsonName" => v == self.json,
            "number" => v.as_u64() == Some(u64::from(self.number)),
            _ => false,
        })
    }
}

fn entries(doc: &Value) -> &[Value] {
    doc["delta"]["entries"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
}

/// The operations of `doc` that write `column`: an entry whose target is the
/// column, or whose path goes into it.
fn written(doc: &Value, column: Column) -> Vec<&'static str> {
    let ops = ["assign", "remove", "insert", "nest", "move", "copy"];
    let mut writes = Vec::new();
    for e in entries(doc) {
        let path = e["path"]["segments"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let into = path.first().is_some_and(|s| column.named(&s["field"]));
        let targets = path.is_empty()
            && e.get("container").is_none()
            && e["targets"]["selectors"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|s| column.named(&s["key"]["field"]));
        if (into || targets)
            && let Some(op) = ops.iter().copied().find(|k| e.get(*k).is_some())
        {
            writes.push(op);
        }
    }
    writes
}

/// Whether `doc` writes `column` at all.
pub(crate) fn writes(doc: &Value, column: Column) -> bool {
    !written(doc, column).is_empty()
}

/// [Store::claim] of the file the patch document `doc` writes to `column`:
/// `None` when it writes the column no file -- it does not mention it, or
/// clears it -- and otherwise a copy of it that writes what the claim
/// answered where it wrote what the request said. `tenant` is the tenant of
/// the row, asked only when there is a file to claim. A refusal of the claim
/// is put under the column's name.
///
/// The document is rewritten only where one entry writes the column, and
/// writes it alone: one that writes it more than once, or in one entry with
/// other columns, is refused Unimplemented, as is a write of it that is
/// neither an assignment nor a removal.
pub async fn claim_patch<F, Fut>(
    store: &Store,
    doc: &Value,
    column: Column,
    tenant: F,
) -> Result<Option<Value>, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Tenant, Error>>,
{
    let entries = entries(doc);
    let writes = written(doc, column);
    if writes.is_empty() {
        return Ok(None);
    }
    let mut found = None;
    for (i, e) in entries.iter().enumerate() {
        if !e["path"]["segments"].as_array().is_none_or(Vec::is_empty)
            || e.get("container").is_some()
        {
            continue;
        }
        let selectors = e["targets"]["selectors"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        for s in selectors {
            if !column.named(&s["key"]["field"]) {
                continue;
            }
            if found.is_some() || selectors.len() > 1 {
                return Err(Error::new(
                    ErrorCode::Unimplemented,
                    format!(
                        "{}: a file is written once in a document, in an entry of its own, so that the server can put the file it claimed in its place",
                        column.name
                    ),
                ));
            }
            found = Some(i);
        }
    }
    match writes.last().copied() {
        // Cleared: there is no file to claim.
        Some("remove") if writes.len() == 1 => return Ok(None),
        Some("assign") if writes.len() == 1 => {}
        _ => {
            return Err(Error::new(
                ErrorCode::Unimplemented,
                format!(
                    "{}: the document writes a file in a way this server cannot claim",
                    column.name
                ),
            ));
        }
    }
    let Some(i) = found.filter(|i| entries[*i].get("assign").is_some()) else {
        return Err(Error::new(
            ErrorCode::Unimplemented,
            format!(
                "{}: the document writes a file this server cannot find in it to claim",
                column.name
            ),
        ));
    };
    let value = &entries[i]["assign"]["value"];
    let a = Asset::from_literal(value).map_err(|e| at(column.name, e))?;
    let t = tenant().await?;
    let claimed = store
        .claim(&t, Some(&a))
        .await
        .map_err(|e| at(column.name, e))?
        .expect("a claim of a file is a file");
    let mut out = doc.clone();
    out["delta"]["entries"][i]["assign"]["value"] = claimed.to_literal();
    Ok(Some(out))
}
