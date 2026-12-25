use crate::Result;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

/// Why the generated write `rpc` of the entity `name` is refused to every
/// caller, as the schema has it: `closed`, with its `why`, or `global`, a write
/// of a row in no tenant that `global: {writes: {}}` does not open. A method an
/// overlay declares under a write's name takes another request, and is none.
fn refused(name: &str, entity: &Value, rpc: &str, input: &Value) -> Option<(&'static str, Value)> {
    let (verb, request) = match rpc {
        "Add" => ("add", "AddRequest"),
        // `add` closes both, as it is both in the entity's `rpc`.
        "AddMany" => ("add", "AddManyRequest"),
        "Patch" => ("patch", "PatchRequest"),
        "Apply" => ("apply", "ApplyRequest"),
        "Erase" => ("erase", "Ref"),
        _ => return None,
    };
    if input.as_str() != Some(&format!(".{name}{request}")) {
        return None;
    }
    if let Some(closed) = entity["closed"].get(verb) {
        return Some(("closed", json!(closed["why"].as_str().unwrap_or_default())));
    }
    // The notification service adds its own record through the gate.
    let global = entity.get("global")?;
    (global.get("writes").is_none() && entity["own"] != "OWN_NOTIFICATION")
        .then_some(("global", json!(true)))
}

/// The message a file a row refers to is written as.
const ASSET: &str = "payday.Asset";

/// Every message `msg` declares, itself and the ones inside it, by full name.
fn declared<'a>(prefix: &str, msg: &'a Value, out: &mut BTreeMap<String, &'a Value>) {
    let name = format!("{prefix}.{}", msg["name"].as_str().unwrap_or_default());
    let name = name.trim_start_matches('.').to_owned();
    for nested in msg["nestedType"].as_array().into_iter().flatten() {
        declared(&name, nested, out);
    }
    out.insert(name, msg);
}

/// A field as `paydirt::asset::Member` reads it.
fn member(f: &Value) -> Value {
    let kind = f["type"].as_str().unwrap_or_default();
    let mut out = json!({"name":f["name"],"json":f["jsonName"],"number":f["number"],
        "kind":kind.trim_start_matches("TYPE_")});
    if matches!(kind, "TYPE_MESSAGE" | "TYPE_GROUP") {
        out["target"] = json!(target(f));
    }
    if f["label"] == "LABEL_REPEATED" {
        out["repeated"] = json!(true);
    }
    if f["proto3Optional"] != true && !f["oneofIndex"].is_null() {
        out["oneof"] = f["oneofIndex"].clone();
    }
    out
}

fn target(f: &Value) -> &str {
    let name = f["typeName"].as_str().unwrap_or_default();
    name.trim_start_matches('.')
}

/// What a value of the column `f` can hold (`paydirt::asset::Shape`), where one
/// of the messages it can hold is a file and the column is not itself one: a
/// message, a list or a map, at any depth (payday's `assetIn`). None of an
/// edge, which holds the key of a row of its own.
fn holding(f: &Value, messages: &BTreeMap<String, &Value>) -> Option<Value> {
    let entity = |m: &&Value| {
        let options = &m["options"];
        options
            .get("[payday.entity]")
            .or(options.get("[orm.message]"))
            .is_some()
    };
    if !matches!(f["type"].as_str(), Some("TYPE_MESSAGE" | "TYPE_GROUP"))
        || (target(f) == ASSET && f["label"] != "LABEL_REPEATED")
        || f["options"].get("[orm.edge]").is_some()
        || messages.get(target(f)).is_some_and(entity)
    {
        return None;
    }
    let (mut table, mut files) = (BTreeMap::new(), false);
    let mut next = vec![target(f)];
    while let Some(name) = next.pop() {
        files |= name == ASSET;
        // A file is claimed as one, and the messages of protobuf's own are
        // written in JSON in a way of their own.
        if name == ASSET || name.starts_with("google.protobuf.") || table.contains_key(name) {
            continue;
        }
        let Some(m) = messages.get(name) else {
            continue;
        };
        let mut fields: Vec<Value> = m["field"]
            .as_array()
            .into_iter()
            .flatten()
            .map(member)
            .collect();
        fields.sort_by_key(|f| f["number"].as_u64());
        let inner = m["field"].as_array().into_iter().flatten();
        next.extend(
            inner
                .filter(|f| member(f).get("target").is_some())
                .map(target),
        );
        table.insert(
            name,
            json!({"map":m["options"]["mapEntry"]==true,"fields":fields}),
        );
    }
    files.then(|| json!({"column":member(f),"messages":table}))
}

pub fn generate(work: &Path) -> Result<()> {
    let dest = work.join("resolved.json");
    let status = crate::project::buf()
        .current_dir(work)
        .args([
            "build",
            "--as-file-descriptor-set",
            "--exclude-source-info",
            "-o",
        ])
        .arg(&dest)
        .status()?;
    if !status.success() {
        return Err("could not resolve application policies".into());
    }
    let binary = work.join("generated/storage/descriptors.binpb");
    let status = crate::project::buf()
        .current_dir(work)
        .args([
            "build",
            "--as-file-descriptor-set",
            "--exclude-source-info",
            "-o",
        ])
        .arg(binary)
        .status()?;
    if !status.success() {
        return Err("failed to export RPC descriptors".into());
    }
    let image: Value = serde_json::from_slice(&fs::read(dest)?)?;
    let mut messages = BTreeMap::new();
    for file in image["file"].as_array().into_iter().flatten() {
        for message in file["messageType"].as_array().into_iter().flatten() {
            let package = file["package"].as_str().unwrap_or_default();
            declared(package, message, &mut messages);
        }
    }
    let mut policies = BTreeMap::new();
    let mut apps = BTreeMap::new();
    let mut event_types = BTreeMap::new();
    let mut payloads = Vec::new();
    for file in image["file"].as_array().ok_or("expected files")? {
        let package = file["package"].as_str().unwrap_or_default();
        if let Some(app) = file["options"].get("[payday.app]") {
            let mut config = app.clone();
            config["goPackage"] = file["options"]["goPackage"].clone();
            apps.insert(package, config);
        }
        for message in file["messageType"].as_array().into_iter().flatten() {
            let own = &message["options"]["[payday.entity]"]["own"];
            if matches!(own.as_str(), Some("OWN_AUDIT" | "OWN_ACCESS"))
                && message["field"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|f| f["name"] == "sealed" || f["jsonName"] == "sealed")
            {
                return Err(format!(
                    "{}.{} reserves the field and JSON name sealed for archive contents",
                    package, message["name"]
                )
                .into());
            }
            if message["options"].get("[payday.notification]").is_some() {
                payloads.push(format!(
                    "{package}.{}",
                    message["name"].as_str().ok_or("missing payload name")?
                ));
            }
            if let Some(event) = message["options"].get("[payday.event]") {
                let full = format!(
                    "{package}.{}",
                    message["name"].as_str().ok_or("missing event type")?
                );
                let mut kinds = event["kinds"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|k| k.as_str().ok_or("invalid event kind"))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                if kinds.is_empty() {
                    kinds.push(&full);
                }
                for kind in kinds {
                    if event_types.insert(kind.to_owned(), full.clone()).is_some() {
                        return Err(format!("duplicate event kind {kind}").into());
                    }
                }
            }
            let Some(entity) = message["options"].get("[payday.entity]") else {
                continue;
            };
            let name = message["name"].as_str().ok_or("entity name")?;
            let mut fields = BTreeMap::new();
            for field in message["field"].as_array().into_iter().flatten() {
                if let Some(value) = field["options"].get("[payday.field]") {
                    fields.insert(field["name"].as_str().ok_or("field name")?, value);
                }
            }
            // The fields that hold files rather than being one.
            let mut holds = BTreeMap::new();
            for f in message["field"].as_array().into_iter().flatten() {
                if let Some(shape) = holding(f, &messages) {
                    holds.insert(f["name"].as_str().ok_or("field name")?, shape);
                }
            }
            let file = |f: &&Value| {
                (target(f) == ASSET && f["label"] != "LABEL_REPEATED")
                    || f["name"].as_str().is_some_and(|n| holds.contains_key(n))
            };
            // The fields that hold a file, which the gate claims as a write
            // sets them (payday's `readAssets`): a stamped one is the app's
            // layer's to claim, and the schemas a file is refused in were
            // refused by protoc-gen-pd already.
            let assets: Vec<Value> = message["field"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|f| file(f) && f["options"]["[payday.field]"]["stamped"] != true)
                .map(|f| {
                    json!({"name":f["name"],"json":f["jsonName"],"number":f["number"],
                        "immutable":f["options"]["[orm.field]"]["immutable"]==true})
                })
                .collect();
            // The fields an app's own layer claims and stamps (payday's
            // `assetColumns`, stamped ones among them): files a row refers to
            // all the same, which the read of every row's files reads.
            let stamped: Vec<&Value> = message["field"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|f| file(f) && f["options"]["[payday.field]"]["stamped"] == true)
                .map(|f| &f["name"])
                .collect();
            let mut policy = json!({"entity":entity,"fields":fields,"methods":{}});
            if !assets.is_empty() {
                policy["assets"] = json!(assets);
            }
            if !stamped.is_empty() {
                policy["stamped_assets"] = json!(stamped);
            }
            if !holds.is_empty() {
                policy["holds"] = json!(holds);
            }
            policies.insert(format!("{package}.{name}"), policy);
        }
    }
    for file in image["file"].as_array().unwrap() {
        let package = file["package"].as_str().unwrap_or_default();
        for service in file["service"].as_array().into_iter().flatten() {
            if let Some(short) = service["name"]
                .as_str()
                .and_then(|s| s.strip_suffix("Service"))
                && matches!(short, "Notification" | "NotificationAccount")
                && apps.get(package).is_some_and(|a| a.get("notify").is_some())
                && file["name"].as_str().is_some_and(|p| {
                    p.ends_with("/payday/notification.proto")
                        || p.ends_with("/payday/notification_account.proto")
                })
            {
                policies.insert(
                    format!("{package}.{short}"),
                    json!({"notification":true,"methods":{}}),
                );
            }
            let Some(short) = service["name"]
                .as_str()
                .and_then(|s| s.strip_suffix("Service"))
            else {
                continue;
            };
            let full = format!("{package}.{short}");
            let Some(entity) = policies.get_mut(&full) else {
                continue;
            };
            for method in service["method"].as_array().into_iter().flatten() {
                let name = method["name"].as_str().ok_or("missing method name")?;
                entity["methods"][name] = json!({"input":method["inputType"],"output":method["outputType"],"policy":method["options"]["[payday.method]"],"client_stream":method["clientStreaming"]==true,"server_stream":method["serverStreaming"]==true});
                if let Some((how, said)) =
                    refused(&full, &entity["entity"], name, &method["inputType"])
                {
                    entity["methods"][name][how] = said;
                }
            }
        }
    }
    for (name, policy) in &mut policies {
        if policy["entity"]["own"] == "OWN_HOLDER"
            && let Some(app) = name.rsplit_once('.').and_then(|(p, _)| apps.get(p))
        {
            policy["application"] = (*app).clone();
            if !payloads.is_empty() {
                policy["application"]["notificationPayloads"] = json!(payloads);
            }
            if !event_types.is_empty() {
                policy["application"]["eventTypes"] = json!(event_types);
            }
        }
    }
    let mut described = BTreeMap::new();
    fn describe(
        prefix: &str,
        msg: &Value,
        out: &mut BTreeMap<String, Value>,
        policies: &BTreeMap<String, Value>,
    ) {
        let Some(short) = msg["name"].as_str() else {
            return;
        };
        let name = if prefix.is_empty() {
            short.into()
        } else {
            format!("{prefix}.{short}")
        };
        let mut fields = Vec::new();
        // Generated CRUD request fields inherit the entity's secret declarations.
        let entity = policies
            .keys()
            .filter(|e| {
                name == **e
                    || name
                        .strip_prefix(e.as_str())
                        .is_some_and(|s| matches!(s, "AddRequest" | "PatchRequest" | "Ref"))
            })
            .max_by_key(|e| e.len());
        for f in msg["field"].as_array().into_iter().flatten() {
            let secret = f["options"]["[payday.field]"]["secret"] == true
                || entity.and_then(|e| policies.get(e)).is_some_and(|p| {
                    p["fields"][f["name"].as_str().unwrap_or_default()]["secret"] == true
                });
            let target = if f["type"] == "TYPE_MESSAGE" {
                f["typeName"]
                    .as_str()
                    .unwrap_or_default()
                    .trim_start_matches('.')
            } else {
                ""
            };
            let mut field =
                json!({"name":f["jsonName"],"number":f["number"],"target":target,"secret":secret});
            if f["options"]["[payday.field]"]["personal"] == true
                || entity.and_then(|n| policies.get(n)).is_some_and(|p| {
                    p["fields"][f["name"].as_str().unwrap_or_default()]["personal"] == true
                })
            {
                field["personal"] = json!(true);
            }
            if f["type"] == "TYPE_BYTES" {
                field["bytes"] = json!(true);
            }
            if f["options"]["[orm.field]"]["type"] == "TYPE_UUID" {
                field["uuid"] = json!(true);
            }
            if f["jsonName"] != f["name"] {
                field["proto"] = f["name"].clone();
            }
            fields.push(field);
        }
        out.insert(
            name.clone(),
            json!({"fields":fields,"map":msg["options"]["mapEntry"]==true}),
        );
        for nested in msg["nestedType"].as_array().into_iter().flatten() {
            describe(&name, nested, out, policies);
        }
    }
    for file in image["file"].as_array().unwrap() {
        for msg in file["messageType"].as_array().into_iter().flatten() {
            describe(
                file["package"].as_str().unwrap_or_default(),
                msg,
                &mut described,
                &policies,
            );
        }
    }
    fs::write(
        work.join("generated/storage/admission.json"),
        serde_json::to_vec(&described)?,
    )?;
    fs::write(
        work.join("generated/storage/policies.json"),
        serde_json::to_string_pretty(&policies)? + "\n",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_holds_files_wherever_in_it_one_is() {
        let of = |name: &str, number: u32, ty: &str| json!({"name":name,"jsonName":name,"number":number,"type":"TYPE_MESSAGE","typeName":format!(".{ty}")});
        let list = |mut f: Value| {
            f["label"] = json!("LABEL_REPEATED");
            f
        };
        let caption =
            json!({"name":"caption","jsonName":"caption","number":1,"type":"TYPE_STRING"});
        let image = json!([
            // A node holds itself, and a file by a map of its own.
            {"name":"Node","field":[of("next", 3, "app.Node"), list(of("files", 2, "app.Node.FilesEntry")), caption],
                "nestedType":[{"name":"FilesEntry","options":{"mapEntry":true},"field":[
                    {"name":"key","jsonName":"key","number":1,"type":"TYPE_STRING"}, of("value", 2, "payday.Asset")]}]},
            {"name":"Note","field":[caption, of("at", 2, "google.protobuf.Timestamp")]},
            {"name":"Robot","field":[of("manual", 1, "payday.Asset")],"options":{"[payday.entity]":{}}},
        ]);
        let mut messages = BTreeMap::new();
        for m in image.as_array().unwrap() {
            declared("app", m, &mut messages);
        }
        let holds = |f: Value| holding(&f, &messages);

        let shape = holds(of("node", 9, "app.Node")).unwrap();
        assert_eq!(shape["column"]["target"], "app.Node");
        let table = shape["messages"].as_object().unwrap();
        assert_eq!(
            table.keys().collect::<Vec<_>>(),
            ["app.Node", "app.Node.FilesEntry"]
        );
        assert_eq!(table["app.Node.FilesEntry"]["map"], true);
        let names: Vec<_> = table["app.Node"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| &f["name"])
            .collect();
        assert_eq!(names, ["caption", "files", "next"]);
        assert!(holds(list(of("photos", 9, "payday.Asset"))).is_some());

        // A file is not a column that holds one, nor is an edge to a row with one.
        assert_eq!(holds(of("manual", 9, "payday.Asset")), None);
        assert_eq!(holds(of("note", 9, "app.Note")), None);
        assert_eq!(holds(of("robot", 9, "app.Robot")), None);
        assert_eq!(holds(list(of("robots", 9, "app.Robot"))), None);
    }

    #[test]
    fn a_generated_write_is_refused_as_the_schema_says() {
        let of = |entity: Value, rpc: &str, request: &str| {
            refused("app.Bolt", &entity, rpc, &json!(format!(".app.{request}")))
        };
        let closed = json!({"closed":{"add":{"why":"a release makes one"},"erase":{}}});
        for (rpc, request) in [("Add", "BoltAddRequest"), ("AddMany", "BoltAddManyRequest")] {
            let want = Some(("closed", json!("a release makes one")));
            assert_eq!(of(closed.clone(), rpc, request), want);
        }
        let erase = of(closed.clone(), "Erase", "BoltRef");
        assert_eq!(erase, Some(("closed", json!(""))));
        assert_eq!(of(closed.clone(), "Patch", "BoltPatchRequest"), None);
        assert_eq!(of(closed, "Get", "BoltGetRequest"), None);

        let shut = Some(("global", json!(true)));
        let global = |v: Value| json!({"global":v});
        for (rpc, request) in [
            ("Add", "BoltAddRequest"),
            ("AddMany", "BoltAddManyRequest"),
            ("Patch", "BoltPatchRequest"),
            ("Apply", "BoltApplyRequest"),
            ("Erase", "BoltRef"),
        ] {
            assert_eq!(of(global(json!({})), rpc, request), shut, "{rpc}");
            assert_eq!(of(global(json!({"writes":{}})), rpc, request), None);
            assert_eq!(of(json!({}), rpc, request), None, "{rpc}");
        }
        // An RPC of the app's own is no generated write.
        assert_eq!(of(global(json!({})), "Patch", "BoltFixRequest"), None);
        // `writes` opens them all, and `closed` closes one of them.
        let one = json!({"global":{"writes":{}},"closed":{"erase":{}}});
        assert_eq!(of(one, "Erase", "BoltRef"), Some(("closed", json!(""))));
        let record = json!({"global":{},"own":"OWN_NOTIFICATION"});
        assert_eq!(of(record, "Add", "BoltAddRequest"), None);
    }
}
