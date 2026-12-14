//! What each entity is called to an engine: payday's `relation.Names`, read
//! from the app's model and policies rather than generated, so that the code
//! that asks and the code that one day writes tuples use one source.
use crate::{Fault, Frame, Policies, Result};
use paydirt_model::Model;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// One entity's names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Name {
    /// The full name of its message (`app.Robot`).
    pub entity: String,
    /// Its type to the engine: its message's name in lower case, without the
    /// package (`robot`, `rowseal`) -- payday's table name, so that tuples an
    /// engine holds for a payday app hold for the same app served by Paydirt.
    pub kind: String,
    /// What its identifiers carry, which a subject or an edge's target is read
    /// back into a type by.
    pub domain: u8,
    /// The types it had under the names the schema says it had
    /// (`(payday.entity).formerly`), whose tuples an engine may still hold.
    pub formerly: Vec<String>,
    /// Its edges that its own row holds: the relation each is to the engine.
    pub edges: Vec<Edge>,
    /// The fields of the edges a row of it can hang from, nearest first: its
    /// set at field 3, then the first edge on its way to its tenant. What an
    /// adapter asks an Add of, and a move. Empty for an entity with none: a
    /// global one, the tenant itself, one that names its tenant by a column.
    pub parents: Vec<String>,
    /// A caller can be a row of it: the holder.
    pub subject: bool,
    /// A pattern may select it: an app's entity, the tenant or the holder.
    /// payday's recording entities are in the table, to read an identifier of
    /// one back into a type, and no pattern selects them, `*.*` included.
    pub eligible: bool,
    /// Its secret fields, by proto and JSON name: removed from a caller's row
    /// before an adapter is handed the frame.
    secrets: BTreeSet<String>,
    /// Every field of its answer that carries a row of another entity, by JSON
    /// name, to that entity: what a select may carry, walked after a read.
    carries: std::collections::BTreeMap<String, String>,
}

/// One edge of an entity: the relation it is to the engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    /// The edge's proto field name: `cell`, not a column.
    pub field: String,
    /// The full name of the message it points at.
    pub entity: String,
}

/// One app's name table.
#[derive(Clone, Debug, Default)]
pub struct Names {
    by: BTreeMap<String, Name>,
    domains: BTreeMap<u8, String>,
}

impl Names {
    /// The table of the app whose storage is `model` and `policies` (the
    /// generated `model.json` and `policies.json`).
    pub fn from_storage(model: &str, policies: &str) -> Result<Self> {
        let model: Model =
            serde_json::from_str(model).map_err(|e| Fault::invalid(e.to_string()))?;
        let policies: Policies =
            serde_json::from_str(policies).map_err(|e| Fault::invalid(e.to_string()))?;
        Self::new(&model, &policies)
    }

    pub fn new(model: &Model, policies: &Policies) -> Result<Self> {
        let mut out = Self::default();
        for e in &model.entities {
            let Some(p) = policies.get(&e.name) else {
                continue;
            };
            let Some(domain) = p.entity["domain"].as_u64() else {
                // A key that is no payday identifier has nothing to put in an
                // item; such an entity is not in the table.
                continue;
            };
            let domain =
                u8::try_from(domain).map_err(|_| Fault::invalid("domain exceeds one byte"))?;
            let edges: Vec<Edge> = e
                .fields
                .iter()
                .filter(|f| !f.target.is_empty() && f.is_column())
                .map(|f| Edge {
                    field: f.name.clone(),
                    entity: f.target.clone(),
                })
                .collect();
            let mut parents = Vec::new();
            let mut hold = |v: &str| {
                if !v.is_empty()
                    && !parents.iter().any(|p| p == v)
                    && edges.iter().any(|e| e.field == v)
                {
                    parents.push(v.to_owned());
                }
            };
            if let Some(set) = e
                .fields
                .iter()
                .find(|f| f.number == 3 && !f.target.is_empty() && f.is_column())
            {
                hold(&set.name);
            }
            let t = &p.entity;
            if t.get("tenant").is_none() && t.get("global").is_none() {
                match t["tenanted"]["via"].as_str() {
                    Some(via) => hold(via.split('.').next().unwrap_or_default()),
                    None if t["tenanted"]["field"].is_array() => {}
                    // Nothing said is behind the wall by the edge `tenant`.
                    None => hold("tenant"),
                }
            }
            let own = t["own"].as_str();
            let short = e.name.rsplit('.').next().unwrap_or(&e.name);
            let mut secrets = BTreeSet::new();
            for (name, v) in &p.fields {
                if v.get("secret")
                    .is_some_and(|s| s != &Value::Bool(false) && !s.is_null())
                {
                    secrets.insert(name.clone());
                    if let Ok(f) = e.field(name) {
                        secrets.insert(f.json.clone());
                    }
                }
            }
            let carries = e
                .fields
                .iter()
                .filter(|f| !f.target.is_empty())
                .map(|f| (f.json.clone(), f.target.clone()))
                .collect();
            let name = Name {
                carries,
                entity: e.name.clone(),
                kind: short.to_ascii_lowercase(),
                domain,
                formerly: t["formerly"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v["message"].as_str())
                    .map(str::to_ascii_lowercase)
                    .collect(),
                edges,
                parents,
                subject: own == Some("OWN_HOLDER"),
                eligible: matches!(
                    own,
                    None | Some("OWN_UNSPECIFIED" | "OWN_TENANT" | "OWN_HOLDER")
                ),
                secrets,
            };
            out.domains.insert(domain, e.name.clone());
            out.by.insert(e.name.clone(), name);
        }
        Ok(out)
    }

    /// Every entity in the table, by full name, in order.
    pub fn entities(&self) -> Vec<String> {
        self.by.keys().cloned().collect()
    }

    pub fn get(&self, entity: &str) -> Option<&Name> {
        self.by.get(entity)
    }

    /// The type of the entity of that full name.
    pub fn kind(&self, entity: &str) -> Option<&str> {
        self.by.get(entity).map(|v| v.kind.as_str())
    }

    /// The entity an identifier is of, read off its domain.
    pub fn entity_of(&self, id: &[u8]) -> Option<&str> {
        if id.len() != 16 {
            return None;
        }
        self.domains.get(&id[9]).map(String::as_str)
    }

    /// The type of the entity an identifier is of: what a subject or an
    /// edge's target is, given only the identifier.
    pub fn kind_of(&self, id: &[u8]) -> Option<&str> {
        self.kind(self.entity_of(id)?)
    }

    /// The entity's edges its row holds.
    pub fn edges(&self, entity: &str) -> &[Edge] {
        self.by
            .get(entity)
            .map(|v| v.edges.as_slice())
            .unwrap_or_default()
    }

    /// The entity the field `json` of an answer of `entity` carries a row
    /// of, if it carries one.
    pub fn carried(&self, entity: &str, json: &str) -> Option<&str> {
        self.by.get(entity)?.carries.get(json).map(String::as_str)
    }

    /// The entity's earlier types.
    pub fn formerly(&self, entity: &str) -> &[String] {
        self.by
            .get(entity)
            .map(|v| v.formerly.as_slice())
            .unwrap_or_default()
    }

    /// The fields of the edges a row of the entity can hang from, nearest first.
    pub fn parents(&self, entity: &str) -> &[String] {
        self.by
            .get(entity)
            .map(|v| v.parents.as_slice())
            .unwrap_or_default()
    }

    /// Every entity a caller can be a row of.
    pub fn subjects(&self) -> Vec<String> {
        self.by
            .values()
            .filter(|v| v.subject)
            .map(|v| v.entity.clone())
            .collect()
    }

    /// The entities `patterns` select among the eligible: admission's grammar,
    /// a package and a message, either of which may be `*`. An empty list, and
    /// a pattern that selects nothing, are refused.
    pub fn select(&self, patterns: &[String]) -> Result<BTreeSet<String>> {
        if patterns.is_empty() {
            return Err(Fault::invalid("relation: entities are required"));
        }
        let mut out = BTreeSet::new();
        for p in patterns {
            let (pkg, short) = p.rsplit_once('.').ok_or_else(|| {
                Fault::invalid(format!("relation: {p} is no pattern of package.Message"))
            })?;
            let mut matched = false;
            for v in self.by.values().filter(|v| v.eligible) {
                let Some((a, b)) = v.entity.rsplit_once('.') else {
                    continue;
                };
                if (pkg == "*" || pkg == a) && (short == "*" || short == b) {
                    matched = true;
                    out.insert(v.entity.clone());
                }
            }
            if !matched {
                return Err(Fault::invalid(format!(
                    "relation: no entity that may be selected matches {p}"
                )));
            }
        }
        Ok(out)
    }

    /// `f` as an adapter is handed it: a copy, with the secret fields of the
    /// caller's rows removed.
    pub fn principal(&self, f: &Frame) -> Frame {
        let mut f = f.clone();
        for row in [f.row.as_mut(), f.caller_row.as_mut()]
            .into_iter()
            .flatten()
        {
            let Some(n) = self.by.get(&row.entity) else {
                continue;
            };
            if let Some(m) = row.value.as_object_mut() {
                m.retain(|k, _| !n.secrets.contains(k));
            }
        }
        f
    }
}
