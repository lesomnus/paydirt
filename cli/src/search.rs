//! The table of what a search finds, `generated/storage/search.json`: each
//! entity that declares `(payday.entity).search`, as payday's `SearchNames`
//! lists it (docs/guide/search.md §1–§3).
//!
//! By the time this reads a declaration, protoc-gen-pd has refused every one
//! a search cannot match, in payday's words; what is left to do here is to say
//! what each field is, and the one thing protoc-gen-pd says only to the Go
//! half: that a field a search matches is personal.
use crate::Result;
use heck::ToSnakeCase;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

pub const FILE: &str = "search.json";

pub(crate) fn generate(work: &Path) -> Result<()> {
    let storage = work.join("generated/storage");
    let policies: BTreeMap<String, Value> =
        serde_json::from_slice(&fs::read(storage.join("policies.json"))?)?;
    let model: Value = serde_json::from_slice(&fs::read(storage.join("model.json"))?)?;
    let model: BTreeMap<&str, &Value> = model["entities"]
        .as_array()
        .ok_or("model.json lists no entities")?
        .iter()
        .filter_map(|e| Some((e["name"].as_str()?, e)))
        .collect();
    let descriptor: Value = serde_json::from_slice(&fs::read(work.join("resolved.json"))?)?;
    let mut messages = BTreeMap::new();
    for file in descriptor["file"].as_array().ok_or("missing files")? {
        let package = file["package"].as_str().unwrap_or_default();
        for message in file["messageType"].as_array().into_iter().flatten() {
            if let Some(name) = message["name"].as_str() {
                messages.insert(format!("{package}.{name}"), message);
            }
        }
    }

    let mut names = BTreeMap::new();
    for (entity, policy) in &policies {
        let Some(search) = policy["entity"].get("search") else {
            continue;
        };
        let message = messages
            .get(entity)
            .ok_or_else(|| format!("search: {entity} has no message"))?;
        let stored = model
            .get(entity.as_str())
            .ok_or_else(|| format!("search: {entity} is not stored"))?;
        let key = stored["key"].as_str().unwrap_or("id");
        let mut fields = Vec::new();
        let mut personal = Vec::new();
        for name in search["fields"].as_array().into_iter().flatten() {
            let name = name
                .as_str()
                .ok_or("search: a field is named by a string")?;
            let field = message["field"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|f| f["name"] == name)
                .ok_or_else(|| format!("search: {entity} has no field {name:?}"))?;
            let mut out =
                json!({"number": field["number"], "name": name, "json": field["jsonName"]});
            if name == key {
                out["id"] = json!(true);
            } else if field["label"] == "LABEL_REPEATED" && field["type"] == "TYPE_MESSAGE" {
                // protoc-gen-pd let a repeated field through only as a
                // map<string, string>.
                out["map"] = json!(true);
            }
            if policy["fields"][name]["personal"] == true {
                personal.push(name);
            }
            fields.push(out);
        }
        if !personal.is_empty() {
            let verb = if personal.len() > 1 { "are" } else { "is" };
            eprintln!(
                "paydirt: {entity}: search: {} {verb} personal, and a search engine's index holds what a search matches: with an engine, that index is a store of personal data, erased from as the row is",
                personal.join(", ")
            );
        }
        let short = entity.rsplit('.').next().unwrap_or(entity);
        let kind = short.to_snake_case();
        let mut name = json!({
            "type": kind,
            "entity": entity,
            "domain": policy["entity"]["domain"],
            "tenant": tenant(entity, &policies, &model),
            "fields": fields,
        });
        let methods = &policy["methods"];
        if methods.get("List").is_some() {
            let list = &policy["entity"]["list"];
            name["list"] = json!(format!("/{entity}Service/List"));
            name["listByRef"] = json!(
                list["by"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|b| b["name"] == "ref")
            );
            name["listFilters"] = json!(list["filters"].as_u64().unwrap_or(32));
            name["listPage"] = list["max"].clone();
        }
        if methods.get("Get").is_some() {
            name["get"] = json!(format!("/{entity}Service/Get"));
        }
        if let Some(other) = names.insert(kind.clone(), name) {
            return Err(format!(
                "search: {} and {entity} are both of type {kind:?}, which a search tells types apart by",
                other["entity"].as_str().unwrap_or_default()
            )
            .into());
        }
    }
    if names.is_empty() {
        // Nothing at all: an app that declares no search generates what it
        // generated before there was one.
        return Ok(());
    }
    let names: Vec<_> = names.into_values().collect();
    fs::write(
        storage.join(FILE),
        serde_json::to_string_pretty(&names)? + "\n",
    )?;
    Ok(())
}

/// How the tenant of a document of `entity` is found, as payday's
/// `search.Name.Tenant` says it, by numbers and domains: `self`, `none`,
/// `stamp N via P`, `column N`, or `via P`, each step of P `number>domain`.
fn tenant(
    entity: &str,
    policies: &BTreeMap<String, Value>,
    model: &BTreeMap<&str, &Value>,
) -> String {
    let options = &policies[entity]["entity"];
    let number = |entity: &str, name: &str| {
        model
            .get(entity)
            .and_then(|e| e["fields"].as_array())
            .into_iter()
            .flatten()
            .find(|f| f["name"] == name)
            .and_then(|f| f["number"].as_u64())
            .unwrap_or(0)
    };
    let path = |via: &str| {
        let mut steps = Vec::new();
        let mut at = entity.to_owned();
        for name in via.split('.') {
            let Some(edge) = model
                .get(at.as_str())
                .and_then(|e| e["fields"].as_array())
                .into_iter()
                .flatten()
                .find(|f| f["name"] == name && f["target"].is_string())
            else {
                return "?".to_owned();
            };
            let target = edge["target"].as_str().unwrap_or_default().to_owned();
            let domain = policies
                .get(&target)
                .and_then(|p| p["entity"]["domain"].as_u64())
                .unwrap_or(0);
            steps.push(format!("{}>{domain}", edge["number"]));
            at = target;
        }
        steps.join(".")
    };
    let tenanted = &options["tenanted"];
    let via = tenanted["via"].as_str().unwrap_or("tenant");
    let columns = tenanted["field"].as_array().map(Vec::len).unwrap_or(0);
    if options["own"] == "OWN_TENANT" {
        "self".into()
    } else if options.get("global").is_some() {
        "none".into()
    } else if let Some(stamp) = tenanted["stamp"].as_str() {
        format!("stamp {} via {}", number(entity, stamp), path(via))
    } else if columns == 1 {
        format!(
            "column {}",
            number(entity, tenanted["field"][0].as_str().unwrap_or_default())
        )
    } else {
        format!("via {}", path(via))
    }
}
