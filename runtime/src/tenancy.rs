use crate::{Fault, Result, Scope, Transaction, value};
use paydirt_model::Entity;
use serde_json::Value;

impl Transaction<'_> {
    fn at(&mut self, e: &Entity, row: &Value, path: &str) -> Result<Value> {
        let (name, rest) = path.split_once('.').unwrap_or((path, ""));
        let field = e.field(name).map_err(Fault::invalid)?;
        let Some(v) = row.get(&field.json).filter(|v| !v.is_null()) else {
            if field.nullable {
                return Ok(value::encoded(&[0; 16]));
            }
            return Err(Fault::field(
                name,
                &format!("{name} required for tenant path"),
            ));
        };
        if field.target.is_empty() {
            return Ok(v.clone());
        }
        let target = self.model.entity(&field.target).map_err(Fault::invalid)?;
        let next = self.reference_row(target, v)?;
        if rest.is_empty() {
            return Ok(next[&target.key().map_err(Fault::internal)?.json].clone());
        }
        self.at(target, &next, rest)
    }

    /// The stamp and agreement checks run on the internal stack as well as the public stack.
    pub(crate) fn admit(&mut self, e: &Entity, req: &Value) -> Result<Value> {
        self.check_membership_input(e, req)?;
        let Some(policy) = self.policies.get(&e.name) else {
            return Ok(req.clone());
        };
        let p = &policy.entity;
        let t = &p["tenanted"];
        let mut row = req.clone();
        if let Some(fields) = t["field"].as_array() {
            if let Some(ids) = self.scope.tenants() {
                let visible = fields
                    .iter()
                    .filter_map(Value::as_str)
                    .filter_map(|n| e.field(n).ok())
                    .filter_map(|f| row.get(&f.json))
                    .filter_map(|v| value::bytes(v).ok())
                    .any(|v| ids.contains(&v));
                if !visible {
                    return Err(Fault::missing());
                }
            }
        } else if let Some(path) = t["via"].as_str() {
            let owner = self.at(e, &row, path)?;
            if let Some(stamp) = t["stamp"].as_str() {
                let field = e.field(stamp).map_err(Fault::invalid)?;
                row[&field.json] = owner.clone();
            }
            for path in t["agrees"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let first = path.split('.').next().unwrap();
                if row
                    .get(&e.field(first).map_err(Fault::invalid)?.json)
                    .is_some_and(|v| !v.is_null())
                    && self.at(e, &row, path)? != owner
                {
                    return Err(Fault::field(
                        first,
                        &format!("{first} belongs to another tenant"),
                    ));
                }
            }
        }
        if !matches!(self.scope, Scope::Internal)
            && self.frame.is_some()
            && !self.origin.as_ref().is_some_and(|c| {
                c.entity == e.name && matches!(c.method.as_str(), "Add" | "AddMany")
            })
        {
            self.check_stamps(e, req)?;
        }
        Ok(row)
    }
    pub(crate) fn check_stamps(&self, e: &Entity, item: &Value) -> Result<()> {
        for (name, options) in &self.policies[&e.name].fields {
            let field = e.field(name).map_err(Fault::internal)?;
            if options["stamped"] == true && item.get(&field.json).is_some_and(|v| !v.is_null()) {
                return Err(Fault::field(name, "established by this deployment"));
            }
        }
        Ok(())
    }
    pub(crate) fn check_add_input(
        &mut self,
        e: &Entity,
        request: &Value,
        many: bool,
    ) -> Result<Value> {
        if self.policies[&e.name].past_write("Add") {
            return Err(Fault::denied("a past is written by the past package"));
        }
        if !matches!(self.scope, Scope::Internal) && self.policies[&e.name].deployment_method("Add")
        {
            return Err(Fault::unsupported("the deployment owns this operation"));
        }
        let single = std::slice::from_ref(request);
        let items = if many {
            request["items"]
                .as_array()
                .ok_or_else(|| Fault::invalid("expected items"))?
                .as_slice()
        } else {
            single
        };
        if items.len() > crate::MOST_ITEMS {
            return Err(Fault::invalid(format!(
                "batch size exceeds {}",
                crate::MOST_ITEMS
            )));
        }
        for (index, item) in items.iter().enumerate() {
            let result = (|| {
                self.admit(e, item)?;
                for f in &e.fields {
                    if f.is_column()
                        && !f.target.is_empty()
                        && let Some(key) = item.get(&f.json).filter(|v| !v.is_null())
                    {
                        let target = self.model.entity(&f.target).map_err(Fault::internal)?;
                        self.reference_row(target, key)?;
                    }
                }
                Ok(())
            })();
            result.map_err(|err| Self::item_error(err, index, many))?;
        }
        Ok(Value::Null)
    }
    /// The tenant a file a write sets is claimed for (payday's
    /// `internal/pdgen/claim.go`): of the row an Add puts up, from the row its
    /// first hop names and along the rest of the path, and of the row a Patch
    /// or an Apply writes, from the row itself. Every row is read through the
    /// wall, so a row the caller cannot see is NotFound, as the write's own
    /// read of it answers.
    pub(crate) fn asset_tenant(
        &mut self,
        entity: &str,
        add: bool,
        index: Option<usize>,
        request: &Value,
    ) -> Result<Value> {
        let e = self.model.entity(entity).map_err(Fault::invalid)?;
        let result = (|| {
            if !add {
                let row = self.lookup(e, request, false)?;
                return self.object_tenant(e, &row);
            }
            let path = asset_path(self.model, self.policies, &e.name)?;
            let (hop, rest) = path.split_once('.').unwrap_or((&path, ""));
            let field = e.field(hop).map_err(Fault::internal)?;
            let target = self.model.entity(&field.target).map_err(Fault::internal)?;
            let Some(key) = request.get(&field.json).filter(|v| !v.is_null()) else {
                let short = target.name.rsplit('.').next().unwrap_or(&target.name);
                return Err(Fault::field(
                    hop,
                    &format!(
                        "names no {short}, which the tenant a file is kept in is found through"
                    ),
                ));
            };
            let row = self.reference_row(target, key)?;
            if rest.is_empty() {
                return Ok(row[&target.key().map_err(Fault::internal)?.json].clone());
            }
            self.at(target, &row, rest)
        })();
        result.map_err(|err| match index {
            Some(i) => Self::item_error(err, i, true),
            None => err,
        })
    }
    /// The key of the tenant whose alias is `alias`, read outside any wall:
    /// `null` for an alias of no tenant, an erased one among them.
    pub(crate) fn tenant_by_alias(&mut self, alias: &str) -> Result<Value> {
        let name = self
            .policies
            .iter()
            .find(|(_, p)| p.entity.get("tenant").is_some())
            .map(|(n, _)| n.clone())
            .ok_or_else(|| Fault::internal("the schema has no tenant entity"))?;
        let e = self.model.entity(&name).map_err(Fault::internal)?;
        let key = e.key().map_err(Fault::internal)?.json.clone();
        match self.lookup(e, &serde_json::json!({ "alias": alias }), false) {
            Ok(row) => Ok(row[&key].clone()),
            Err(f) if f.code == "not_found" => Ok(Value::Null),
            Err(f) => Err(f),
        }
    }
    /// The key of the tenant the holder `id` is in, read outside any wall:
    /// `null` for a holder who is not there, an erased one among them.
    pub(crate) fn tenant_of_holder(&mut self, id: &[u8]) -> Result<Value> {
        let name = self
            .policies
            .iter()
            .find(|(_, p)| p.entity["own"] == "OWN_HOLDER")
            .map(|(n, _)| n.clone())
            .ok_or_else(|| Fault::unsupported("application has no OWN_HOLDER schema"))?;
        let e = self.model.entity(&name).map_err(Fault::internal)?;
        let key = serde_json::json!({ "id": crate::value::encoded(id) });
        match self.lookup(e, &key, false) {
            Ok(row) => self.object_tenant(e, &row),
            Err(f) if f.code == "not_found" => Ok(Value::Null),
            Err(f) => Err(f),
        }
    }
    pub(crate) fn object_tenant(&mut self, e: &Entity, row: &Value) -> Result<Value> {
        let p = &self.policies[&e.name].entity;
        if p.get("tenant").is_some() {
            return Ok(row[&e.key().map_err(Fault::internal)?.json].clone());
        }
        let t = &p["tenanted"];
        if let Some(name) = t["stamp"].as_str().or_else(|| t["field"].get(0)?.as_str()) {
            return Ok(row[&e.field(name).map_err(Fault::internal)?.json].clone());
        }
        if let Some(path) = t["via"].as_str() {
            let mut entity = e;
            let mut image = row.clone();
            let mut steps = path.split('.').peekable();
            while let Some(step) = steps.next() {
                let field = entity.field(step).map_err(Fault::internal)?;
                let v = &image[&field.json];
                if v.is_null() {
                    return Ok(value::encoded(&[0; 16]));
                }
                if field.target.is_empty() {
                    return Ok(v.clone());
                }
                entity = self.model.entity(&field.target).map_err(Fault::internal)?;
                let id = &v[&entity.key().map_err(Fault::internal)?.json];
                if steps.peek().is_none() {
                    return Ok(id.clone());
                }
                image = self
                    .stored_row(entity, id, false)?
                    .ok_or_else(Fault::missing)?;
            }
            return Err(Fault::invalid("empty tenant path"));
        }
        if p.get("global").is_some() {
            return Ok(value::encoded(&[0; 16]));
        }
        let f = e
            .fields
            .iter()
            .find(|f| f.number == 2)
            .ok_or_else(|| Fault::internal("entity has no tenant field"))?;
        Ok(row[&f.json].get("id").unwrap_or(&row[&f.json]).clone())
    }
}
impl Scope {
    pub(crate) fn tenants(&self) -> Option<&[Vec<u8>]> {
        match self {
            Self::Internal => None,
            Self::Account { .. } | Self::Nobody => Some(&[]),
            Self::Tenant(id) => Some(std::slice::from_ref(id)),
            Self::Granted { tenants, .. } => Some(tenants),
        }
    }
}

/// How many rows a read of a column of files takes at a time.
pub(crate) const ASSET_PAGE: usize = 1000;

impl Transaction<'_> {
    /// Every column of the schema that holds a file, as `(entity, field)`:
    /// the ones the gate claims and the ones an app's own layer stamps, in
    /// the order of the entities' names.
    fn asset_columns(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (entity, p) in self.policies {
            for a in &p.assets {
                if let Some(name) = a["name"].as_str() {
                    out.push((entity.clone(), name.to_owned()));
                }
            }
            for name in &p.stamped_assets {
                out.push((entity.clone(), name.clone()));
            }
        }
        out
    }
    /// A page of the files the rows refer to (payday's generated
    /// `AssetRefs`): from the column and after the key `after` names, at most
    /// [ASSET_PAGE] rows of one column, read below the wall -- every tenant's
    /// rows, and a row erased by a stamp with them -- by keyset pages on the
    /// row's key, a column of each row and not the row. It answers
    /// `{"refs": [{"tenant", "digest"}], "next"}`, with `next` null once every
    /// column was read to its end; a `ref` this server did not write is a
    /// digest of no tenant (`tenant` null). A column that holds files rather
    /// than being one is a ref for every place in it that holds one.
    pub(crate) fn asset_refs(&mut self, after: Option<&Value>) -> Result<Value> {
        use crate::driver::Query;
        use paydirt_model::{Dialect, Scalar, quote};
        let columns = self.asset_columns();
        let (mut at, mut key) = match after {
            Some(c) => (
                c["column"].as_u64().unwrap_or(0) as usize,
                Some(c["after"].clone()).filter(|v| !v.is_null()),
            ),
            None => (0, None),
        };
        let mut refs = Vec::new();
        while let Some((entity, name)) = columns.get(at) {
            let e = self.model.entity(entity).map_err(Fault::internal)?;
            let k = e.key().map_err(Fault::internal)?;
            let f = e.field(name).map_err(Fault::internal)?;
            let shape = self.policies.get(entity).and_then(|p| p.holds.get(name));
            let d = self.db.dialect();
            let kc = format!("r.{}", quote(&k.column()));
            let projected = if k.scalar().map_err(Fault::internal)? == Scalar::Binary {
                if d == Dialect::Postgres {
                    format!("encode({kc},'hex')")
                } else {
                    format!("hex({kc})")
                }
            } else {
                format!("CAST({kc} AS TEXT)")
            };
            let fc = format!("CAST(r.{} AS TEXT)", quote(&f.column()));
            let row = if d == Dialect::Postgres {
                format!("CAST(json_build_array({projected},{fc}) AS TEXT)")
            } else {
                format!("json_array({projected},{fc})")
            };
            let mut q = Query::new("");
            let from = match &key {
                Some(v) => {
                    let p = q.param(value::bind(k, v)?, d);
                    format!(" WHERE {kc}>{p}")
                }
                None => String::new(),
            };
            q.sql = format!(
                "SELECT {row} AS value FROM {} AS r{from} ORDER BY {kc} LIMIT {ASSET_PAGE}",
                quote(&e.table())
            );
            let rows = self.db.rows(q)?;
            let full = rows.len() == ASSET_PAGE;
            let mut last = None;
            for row in &rows {
                let (id, stored): (String, Option<String>) =
                    serde_json::from_str(row).map_err(|e| Fault::internal(e.to_string()))?;
                last = Some(value::decode(k, &id)?);
                let Some(stored) = stored else { continue };
                let Ok(stored) = serde_json::from_str::<Value>(&stored) else {
                    continue;
                };
                let held = match shape {
                    Some(shape) => shape.held(&stored),
                    None => paydirt::asset::held_by(&stored).into_iter().collect(),
                };
                for h in held {
                    refs.push(serde_json::json!({
                        "tenant": h.tenant.and_then(|t| paydirt::format_id(&t)),
                        "digest": h.digest,
                    }));
                }
            }
            if full {
                return Ok(serde_json::json!({
                    "refs": refs,
                    "next": {"column": at, "after": last},
                }));
            }
            at += 1;
            key = None;
            if !refs.is_empty() {
                // A page answers what it read; the next column is the next
                // page's.
                return Ok(serde_json::json!({
                    "refs": refs,
                    "next": columns.get(at).map(|_| serde_json::json!({"column": at})),
                }));
            }
        }
        Ok(serde_json::json!({"refs": refs, "next": null}))
    }
}

/// The path from a row of `entity` an Add puts up to its tenant, along which
/// [Packet::AssetTenant](crate::Packet::AssetTenant) reads the tenant a file it
/// sets is claimed for: its first hop is the row it reads first.
fn asset_path(
    model: &paydirt_model::Model,
    policies: &crate::Policies,
    entity: &str,
) -> Result<String> {
    let e = model.entity(entity).map_err(Fault::invalid)?;
    let p = &policies
        .get(entity)
        .ok_or_else(|| Fault::internal("entity has no scope declaration"))?
        .entity;
    Ok(match p["tenanted"]["via"].as_str() {
        Some(path) if p.get("tenant").is_none() => path.to_owned(),
        _ if p.get("tenant").is_some() || p.get("global").is_some() => {
            return Err(Fault::internal("this row is put up in no tenant's files"));
        }
        _ => e
            .fields
            .iter()
            .find(|f| f.number == 2 && !f.target.is_empty())
            .ok_or_else(|| Fault::internal("entity has no tenant path"))?
            .name
            .clone(),
    })
}

/// The row an Add of `entity` reads first to find the tenant a file it sets
/// is claimed for: the field of the item that names it, in JSON, and its
/// entity. The relations decide that read as the row's Get before it is
/// made.
pub fn asset_first_hop(
    model: &paydirt_model::Model,
    policies: &crate::Policies,
    entity: &str,
) -> Result<(String, String)> {
    let path = asset_path(model, policies, entity)?;
    let hop = path.split('.').next().unwrap_or_default();
    let field = model
        .entity(entity)
        .map_err(Fault::invalid)?
        .field(hop)
        .map_err(Fault::internal)?;
    Ok((field.json.clone(), field.target.clone()))
}
