//! What the generated gate claims of the files a write sets (payday's
//! `internal/pdgen/claim.go`): outermost, after the call is admitted and
//! before anything stores or records the row, the request's assets are handed
//! to [Store::claim] with the tenant **of the row**, and the write is sent on
//! as a copy with what the claims answered in their place. What is behind the
//! gate never sees a file it did not claim; a write an app makes behind it,
//! with no request, is not claimed.
use super::patch::Column;
use super::{Asset, Error, Place, Shape, Store, Tenant, at, claim_patch, claim_patch_in};
use connectrpc::ConnectError;
use serde_json::Value;
use std::future::Future;

/// A field of an entity that is a file or holds them, as the generator found
/// it.
#[derive(Clone, Copy, Debug)]
pub struct Field {
    pub name: &'static str,
    pub json: &'static str,
    pub number: u32,
    /// Written once, by the Add, and claimed there.
    pub immutable: bool,
    /// What it holds, where it holds files rather than being one.
    pub holds: Option<fn() -> &'static Shape>,
}

impl Field {
    /// The files a request that sets the field to `v` sets.
    fn places(&self, v: &Value) -> Vec<Place> {
        match self.holds {
            Some(shape) => shape().places(v),
            None => vec![Place {
                at: self.name.into(),
                pointer: String::new(),
            }],
        }
    }
}

/// `v`, which sets a field, with the files at `places` of it claimed.
async fn claimed(
    store: &Store,
    tenant: &Tenant,
    v: &Value,
    places: &[Place],
) -> Result<Value, Error> {
    let mut out = v.clone();
    store
        .claim_at(tenant, &mut out, places, Asset::from_json, Asset::to_json)
        .await?;
    Ok(out)
}

/// What the tenant of a row is read from.
#[derive(Clone, Debug)]
pub enum Row {
    /// An item an Add puts up, `index` its place in an AddMany.
    Item { index: Option<usize>, item: Value },
    /// The row a Patch or an Apply writes, by the `ref` it names.
    Ref(Value),
}

fn no_store() -> ConnectError {
    ConnectError::internal(
        "this server keeps no files: its gate was given no store to claim them in",
    )
}

/// The request `method` of an entity whose files are `fields` sends on, with
/// every file it sets claimed: `None` when it sets none, which is sent on as
/// it came. `tenant` reads the tenant of a row, once a row, and only for a
/// row that sets a file.
#[cfg(not(target_arch = "wasm32"))]
pub async fn claim<F, Fut>(
    store: Option<&Store>,
    method: &str,
    fields: &[Field],
    request: &Value,
    tenant: F,
) -> Result<Option<Value>, ConnectError>
where
    F: FnMut(Row) -> Fut,
    Fut: Future<Output = Result<Tenant, ConnectError>>,
{
    claim_in(store, method, fields, request, tenant).await
}

/// [claim] on wasm32, where flob's futures are not `Send` and the generated
/// gate's are: there is one thread, and the claim is wrapped to say so.
#[cfg(target_arch = "wasm32")]
pub fn claim<F, Fut>(
    store: Option<&Store>,
    method: &str,
    fields: &[Field],
    request: &Value,
    tenant: F,
) -> send_wrapper::SendWrapper<impl Future<Output = Result<Option<Value>, ConnectError>>>
where
    F: FnMut(Row) -> Fut,
    Fut: Future<Output = Result<Tenant, ConnectError>>,
{
    send_wrapper::SendWrapper::new(claim_in(store, method, fields, request, tenant))
}

async fn claim_in<F, Fut>(
    store: Option<&Store>,
    method: &str,
    fields: &[Field],
    request: &Value,
    mut tenant: F,
) -> Result<Option<Value>, ConnectError>
where
    F: FnMut(Row) -> Fut,
    Fut: Future<Output = Result<Tenant, ConnectError>>,
{
    match method {
        "Add" => item(store, fields, None, request, &mut tenant).await,
        "AddMany" => {
            let Some(items) = request["items"].as_array() else {
                return Ok(None);
            };
            let mut out: Option<Value> = None;
            for (i, v) in items.iter().enumerate() {
                if let Some(claimed) = item(store, fields, Some(i), v, &mut tenant).await? {
                    out.get_or_insert_with(|| request.clone())["items"][i] = claimed;
                }
            }
            Ok(out)
        }
        "Patch" => {
            let mut t = None;
            let mut out: Option<Value> = None;
            for f in fields.iter().filter(|f| !f.immutable) {
                let Some(v) = request.get(f.json).filter(|v| !v.is_null()) else {
                    continue;
                };
                // Cleared, which wins over a value sent beside it.
                if request[format!("{}Null", f.json)] == true {
                    continue;
                }
                let places = f.places(v);
                if places.is_empty() {
                    continue;
                }
                let store = store.ok_or_else(no_store)?;
                if t.is_none() {
                    t = Some(tenant(Row::Ref(request["ref"].clone())).await?);
                }
                let c = claimed(store, t.as_ref().unwrap(), v, &places)
                    .await
                    .map_err(Error::into_connect)?;
                out.get_or_insert_with(|| request.clone())[f.json] = c;
            }
            Ok(out)
        }
        "Apply" => {
            let mut doc: Option<Value> = None;
            let mut t: Option<Tenant> = None;
            for f in fields.iter().filter(|f| !f.immutable) {
                let current = doc.as_ref().unwrap_or(&request["patch"]);
                let column = Column {
                    name: f.name,
                    json: f.json,
                    number: f.number,
                };
                let Some(store) = store else {
                    if super::patch::writes(current, column) {
                        return Err(no_store());
                    }
                    continue;
                };
                let (slot, lookup) = (&mut t, &mut tenant);
                let reference = &request["ref"];
                let tenant_of = || async move {
                    if let Some(t) = *slot {
                        return Ok(t);
                    }
                    let found = lookup(Row::Ref(reference.clone()))
                        .await
                        .map_err(Error::connect)?;
                    *slot = Some(found);
                    Ok(found)
                };
                let claimed = match f.holds {
                    Some(shape) => claim_patch_in(store, current, column, shape(), tenant_of).await,
                    None => claim_patch(store, current, column, tenant_of).await,
                };
                if let Some(next) = claimed.map_err(Error::into_connect)? {
                    doc = Some(next);
                }
            }
            Ok(doc.map(|doc| {
                let mut out = request.clone();
                out["patch"] = doc;
                out
            }))
        }
        _ => Ok(None),
    }
}

/// The item of an Add, with its files claimed for the tenant of the row it
/// puts up: `None` when it sets none.
async fn item<F, Fut>(
    store: Option<&Store>,
    fields: &[Field],
    index: Option<usize>,
    item: &Value,
    tenant: &mut F,
) -> Result<Option<Value>, ConnectError>
where
    F: FnMut(Row) -> Fut,
    Fut: Future<Output = Result<Tenant, ConnectError>>,
{
    let mut t = None;
    let mut out: Option<Value> = None;
    for f in fields {
        let Some(v) = item.get(f.json).filter(|v| !v.is_null()) else {
            continue;
        };
        let place = |e: Error| match index {
            Some(i) => at("items", at(&format!("[{i}]"), e)),
            None => e,
        };
        let places = f.places(v);
        if places.is_empty() {
            continue;
        }
        let store = store.ok_or_else(no_store)?;
        if t.is_none() {
            t = Some(
                tenant(Row::Item {
                    index,
                    item: item.clone(),
                })
                .await?,
            );
        }
        let c = claimed(store, t.as_ref().unwrap(), v, &places)
            .await
            .map_err(|e| place(e).into_connect())?;
        out.get_or_insert_with(|| item.clone())[f.json] = c;
    }
    Ok(out)
}

/// The refusal of a tenant's Add that sets a file (payday's
/// `emitTenantRefusal`): there is no tenant yet for it to have been uploaded
/// to, and its identifier is the server's to give. It is attached by a Patch
/// once the tenant is there. Said of the request, whoever sends it.
pub fn refuse_tenant_files(
    method: &str,
    fields: &[Field],
    request: &Value,
) -> Option<ConnectError> {
    let set = |item: &Value| {
        fields.iter().find(|f| {
            item.get(f.json).is_some_and(|v| match f.holds {
                Some(shape) => shape().is_set(v),
                None => !v.is_null(),
            })
        })
    };
    let why = "a tenant is put up with no file: there is no tenant yet for it to have been uploaded to. Attach it with a Patch once the tenant is there";
    if method == "AddMany" {
        let items = request["items"].as_array()?;
        return items.iter().enumerate().find_map(|(i, item)| {
            set(item).map(|f| {
                at(
                    "items",
                    at(&format!("[{i}]"), Error::invalid_field(f.name, why)),
                )
                .into_connect()
            })
        });
    }
    set(request).map(|f| Error::invalid_field(f.name, why).into_connect())
}
