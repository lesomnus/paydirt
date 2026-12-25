#[path="display.rs"]
mod display;
#[path = "operator_search.rs"]
mod search;
#[path = "operator_files.rs"]
mod attach;
use __APP_CRATE__::{proto, transport::POLICIES};
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa_reflect::{DescriptorPool, DynamicMessage, FormatOptions, Kind, MessageDescriptor};
use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::{Value, json};
use std::{
    env,
    error::Error,
    io::{self, Read, Write},
    sync::Arc,
};
pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The variable the display zone is read from when no `--tz` is given:
/// `<APP>_TZ`, `<APP>` the root command's name in uppercase with what is not a
/// letter or a digit made an underscore, so `my-app` reads `MY_APP_TZ`. Then
/// UTC; the process's `TZ` is not read.
pub(crate) fn zone_variable() -> String {
    let app: String = env!("CARGO_PKG_NAME")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' })
        .collect();
    format!("{app}_TZ")
}
/// The display zone: the one `--tz` names, else the one [`zone_variable`]
/// names, else UTC. A name that is no zone is the command line's mistake,
/// refused before anything is connected.
pub(crate) fn display_zone(flag: Option<&str>) -> Result<chrono_tz::Tz> {
    if let Some(v) = flag {
        return v
            .parse()
            .map_err(|_| format!("--tz {v}: not a time zone").into());
    }
    let name = zone_variable();
    match env::var(&name) {
        Ok(v) if !v.is_empty() => v
            .parse()
            .map_err(|_| format!("{name}={v}: not a time zone").into()),
        _ => Ok(chrono_tz::UTC),
    }
}
/// Refuses, before anything is connected, an `-o` that names no format and a
/// template that does not parse, naming the flag and what it said.
pub(crate) fn check_output(tree: &crate::tree::Tree, output: &str) -> Result<()> {
    if let Some(text) = output.strip_prefix("template=") {
        let mut t = gtmpl::Template::default();
        return t.parse(text).map_err(|e| {
            let e = e.to_string();
            let e = e.strip_prefix("template: ").unwrap_or(&e).trim_start_matches(':');
            format!("-o {output}: {e}").into()
        });
    }
    if tree.formats.contains_key(output) || crate::tree::BUILTIN_FORMATS.contains(&output) {
        return Ok(());
    }
    Err(format!("-o {output}: not a format; one of {}", tree.format_names()).into())
}
/// Refuses, before anything is connected, an `--in` that names no input format.
pub(crate) fn check_input(input: &str) -> Result<()> {
    if matches!(input, "json" | "protojson" | "prototext") {
        return Ok(());
    }
    Err(format!("--in {input}: not an input format; one of json, protojson, prototext").into())
}

include!("../generated/storage/commands.rs");

fn reference(v: &str, entity: &str) -> Result<Value> {
    let domains = __APP_CRATE__::transport::domains();
    let short = entity.rsplit('.').next().unwrap_or(entity).to_ascii_lowercase();
    let expected = domains.lookup(entity);
    if let Ok(id) = uuid::Uuid::parse_str(v) {
        if let Some(domain) = expected {
            domains.check_id(id.as_bytes(), domain)?;
        }
        return Ok(json!({"id":STANDARD.encode(id.as_bytes())}));
    }
    let (name, suffix) = v.rsplit_once('#').unwrap_or((v, ""));
    if !suffix.is_empty() {
        let kind = suffix.to_ascii_lowercase();
        let actual = domains.domain_of(&kind);
        if expected.is_some() && actual.is_none() {
            let names = domains.entries().map(|(_, n)| n).collect::<Vec<_>>().join(", ");
            return Err(format!("unknown kind {kind}. Expected one of {names}").into());
        }
        if actual != expected || (actual.is_none() && kind != short) {
            return Err(format!("expected {short}, got {kind}").into());
        }
    }
    let name = name.strip_prefix('@').ok_or("expected UUID or @name")?;
    if name.is_empty() {
        return Err("empty row name".into());
    }
    if let Some((tenant, alias)) = name.split_once('/') {
        if tenant.is_empty() || alias.is_empty() {
            return Err("expected @tenant/alias".into());
        }
        Ok(json!({"slug":{"tenant":{"alias":tenant.trim().to_ascii_lowercase()},"alias":alias.trim().to_ascii_lowercase()}}))
    } else {
        Ok(json!({"alias":name.trim().to_ascii_lowercase()}))
    }
}
// Interpret only descriptor-declared types, including map values and repeated refs.
fn translate(
    value: &mut Value,
    ty: &str,
    schema: &Value,
    input: bool,
    zone: Option<chrono_tz::Tz>,
) -> Result<()> {
    if let Value::Array(values) = value {
        for v in values {
            translate(v, ty, schema, input, zone)?;
        }
        return Ok(());
    }
    if ty == "google.protobuf.Timestamp" {
        if let (Some(zone), Some(stamp)) = (zone, value.as_str()) {
            let date = chrono::DateTime::parse_from_rfc3339(stamp)?;
            *value = json!(
                date.with_timezone(&zone)
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
            );
        }
        return Ok(());
    }
    if let Some(text) = value.as_str() {
        if input
            && let Some(entity) = ty.strip_suffix("Ref")
            && !schema[ty].is_null()
            && !schema[entity].is_null()
        {
            *value = reference(text, entity)?;
        }
        return Ok(());
    }
    // An Any is the fields of the message it names, beside its name.
    let held = value["@type"].as_str().filter(|_| ty == "google.protobuf.Any");
    let held = held.map(|t| t.rsplit('/').next().unwrap_or(t).to_owned());
    let ty = held.as_deref().unwrap_or(ty);
    if held.is_some() && ty.starts_with("google.protobuf.") {
        return Ok(());
    }
    let Some(fields) = schema[ty]["fields"].as_array() else {
        return Ok(());
    };
    let Some(obj) = value.as_object_mut() else {
        return Ok(());
    };
    for (k, v) in obj {
        if held.is_some() && k == "@type" {
            continue;
        }
        let field = if schema[ty]["map"] == true {
            fields.iter().find(|f| f["number"] == 2)
        } else {
            fields
                .iter()
                .find(|f| f["name"] == k.as_str() || f["proto"] == k.as_str())
        };
        let Some(f) = field else {
            // A request names only what its message has: a key it does not
            // have is the command line's mistake, not a field to drop.
            if input {
                return Err(format!("{ty} has no field {k}").into());
            }
            continue;
        };
        if f["uuid"] == true {
            let convert = |v: &mut Value| {
                if let Some(text) = v.as_str() {
                    if input {
                        if let Ok(id) = uuid::Uuid::parse_str(text) {
                            *v = json!(STANDARD.encode(id.as_bytes()));
                        }
                    } else if let Ok(bytes) = STANDARD.decode(text)
                        && let Ok(id) = uuid::Uuid::from_slice(&bytes)
                    {
                        *v = json!(id.to_string());
                    }
                }
            };
            if let Some(list) = v.as_array_mut() {
                list.iter_mut().for_each(convert)
            } else {
                convert(v)
            }
        } else if let Some(target) = f["target"].as_str().filter(|s| !s.is_empty()) {
            translate(v, target, schema, input, zone)?;
        }
    }
    Ok(())
}
pub async fn invoke(
    client: &HttpClient,
    config: &ClientConfig,
    entity: &str,
    rpc: &str,
    req: Value,
) -> Result<Vec<Value>> {
    let mut rows = Vec::new();
    dispatch(client, config, entity, rpc, req, |v| {
        rows.push(v);
        Ok(())
    })
    .await?;
    Ok(rows)
}
fn template_value(value: Value) -> gtmpl::Value {
    match value {
        Value::Null => gtmpl::Value::Nil,
        Value::Bool(v) => v.into(),
        Value::Number(v) => {
            if let Some(n) = v.as_i64() {
                n.into()
            } else if let Some(n) = v.as_u64() {
                n.into()
            } else {
                v.as_f64().unwrap().into()
            }
        }
        Value::String(v) => v.into(),
        Value::Array(v) => gtmpl::Value::Array(v.into_iter().map(template_value).collect()),
        Value::Object(v) => {
            gtmpl::Value::Map(v.into_iter().map(|(k, v)| (k, template_value(v))).collect())
        }
    }
}
fn print(
    mut v: Value,
    format: &str,
    render: Option<&fn(&Value) -> Result<String>>,
    list: bool,
    message: Option<&MessageDescriptor>,
    entity: &str,
    output_ty: &str,
    schema: &Value,
    zone: chrono_tz::Tz,
    tree: &crate::tree::Tree,
    columns:&Value,
    watch:bool,
    header:&mut bool,
) -> Result<()> {
    let none = !watch && list && display::rows(&v, list).is_empty();
    if let Some(desc) = message {
        let msg = DynamicMessage::deserialize(desc.clone(), v)?;
        let text = msg
            .to_text_format_with_options(&FormatOptions::new().pretty(true))
            .trim_end()
            .to_owned();
        // Text format writes nothing of an empty list; this one says it.
        if none {
            println!("items: []");
            if !text.is_empty() {
                println!("{text}");
            }
        } else {
            println!("{text}");
        }
        return Ok(());
    }
    // A list with no rows says the key they are under, as one with rows does
    // (`{"items": []}`, not `{}`).
    if none && let Some(obj) = v.as_object_mut() {
        obj.entry("items").or_insert_with(|| json!([]));
    }
    if format != "protojson" || render.is_some() {
        // payday's PrintOptions: a display zone is for the human formats; a
        // serialization -- json, name, a template, which payday executes over
        // the message's JSON -- keeps a Timestamp as its wire says it.
        let serialized =
            render.is_none() && (matches!(format, "json" | "name") || format.starts_with("template="));
        translate(
            &mut v,
            output_ty,
            schema,
            false,
            (!serialized).then_some(zone),
        )?;
    }
    if let Some(render) = render {
        println!("{}", render(&v)?);
        return Ok(());
    }
    if matches!(format,"table"|"wide"){
        if none {
            println!("(none)");
            return Ok(());
        }
        return display::table(&v,list,entity,schema,columns,tree,format=="wide",watch,header);
    }
    if let Some(template) = format.strip_prefix("template=") {
        println!(
            "{}",
            gtmpl::template(template, template_value(v)).map_err(|e| format!("-o {format}: {e}"))?
        );
        return Ok(());
    }
    let mut out = io::stdout().lock();
    match format {
        "name" => {
            for r in display::rows(&v, list) {
                if let Some(id) = r["id"].as_str() {
                    writeln!(out, "{id}")?;
                }
            }
        }
        "json" => writeln!(out,"{}",serde_json::to_string(&display::Ordered{value:&v,ty:output_ty,schema})?)?,
        "protojson" => writeln!(out,"{}",serde_json::to_string(&v)?)?,
        "pretty" => {display::pretty(&mut v,output_ty,schema);writeln!(out,"{}",serde_json::to_string_pretty(&display::Ordered{value:&v,ty:output_ty,schema})?)?;}
        _ => return Err(format!("unknown output format {format}").into()),
    }
    out.flush()?;
    Ok(())
}
pub async fn run(args: &[String]) -> Result<()> {
    let policies: paydirt_store::Policies = serde_json::from_str(POLICIES)?;
    let mut tree = crate::tree::Tree::new(&policies)?;
    crate::commands::configure(&mut tree)?;
    run_tree(args,&policies,&tree,||connection().map(|(client,config)|(client,config,())),files).await
}
/// The value the request's order enum declares for `name`. It is sent by its name: its
/// number is made of that name, and is not the order's place in the schema.
fn order(input: &str, name: &str) -> Result<String> {
    let pool = DescriptorPool::decode(include_bytes!("../generated/storage/descriptors.binpb"))?;
    let field = pool
        .get_message_by_name(input.trim_start_matches('.'))
        .and_then(|m| m.get_field_by_name("order"))
        .ok_or("no named orders")?;
    let Kind::Enum(orders) = field.kind() else {
        return Err("no named orders".into());
    };
    let end = format!("_LIST_ORDER_{}", name.to_ascii_uppercase());
    orders
        .values()
        .map(|v| v.name().to_owned())
        .find(|v| v.ends_with(&end))
        .ok_or_else(|| "unknown order".into())
}
/// The connector is opened only after command selection. Its guard lives until the command finishes.
/// `files` is the client a file a request names is uploaded by
/// (payday's `pdcmd.Options.Files`): where a `payday.Asset` is expected,
/// `"@path"` is that file, uploaded before the call and written as the `ref`
/// the upload answered, with the file's base name and the type its extension
/// says. `files` is asked only when a command names a file; with no client
/// the file's bytes are written inside the call, `embedded`, which a server
/// takes only of a small file. A file that cannot be read is refused before
/// anything is uploaded or called, and `--in protojson` reads no `"@path"`.
pub async fn run_tree<G>(args:&[String],policies:&paydirt_store::Policies,tree:&crate::tree::Tree,connect:impl FnOnce()->Result<(HttpClient,ClientConfig,G)>,files:impl FnOnce()->Result<Option<paydirt::asset::client::Client>>)->Result<()>{
    tree.check()?;
    if args.first().is_some_and(|v|v=="completion"){
        for word in tree.complete_words(&args[1..]){println!("{word}");}
        return Ok(());
    }
    let Some((target, tail)) = tree.select(args)? else {
        return Ok(());
    };
    let (entity, rpc) = match target {
        crate::tree::Command::Rpc { entity, rpc } => (entity.as_str(), rpc.as_str()),
        crate::tree::Command::Custom(handler) => {
            let (client, config, _guard) = connect()?;
            return handler(&client, &config, tail).await;
        }
        crate::tree::Command::Search => return search::run(tree, tail, connect).await,
    };
    let policy = &policies[entity];
    let meta = &policy.methods[rpc];
    let schema: Value = serde_json::from_str(__APP_CRATE__::transport::ADMISSION_SCHEMA)?;
    let mut body = json!({});
    let mut name = None;
    let mut document = None;
    let mut output = None;
    let mut input = "json";
    let mut retry = false;
    let mut zone = None;
    let mut files_for = None;
    let mut args = tail.iter();
    while let Some(a) = args.next() {
        match a.as_str() {
            "-o" | "--out" => output = Some(args.next().ok_or("missing output format")?.as_str()),
            "--tz" => zone = Some(args.next().ok_or("missing --tz display zone")?.as_str()),
            "--in" => input = args.next().ok_or("missing input format")?,
            "--files-for" => files_for = Some(args.next().ok_or("missing --files-for tenant")?.as_str()),
            "--retry" if rpc == "Watch" => retry = true,
            "--size" if rpc == "List" => {
                body["size"] = json!(args.next().ok_or("missing size")?.parse::<i32>()?)
            }
            "--next" if rpc == "List" => {
                body["after"] = json!(args.next().ok_or("missing cursor")?)
            }
            "--reverse" if rpc == "List" => body["reverse"] = json!(true),
            "--order" if rpc == "List" => {
                let name = args.next().ok_or("missing order")?;
                body["order"] = json!(order(meta["input"].as_str().unwrap_or_default(), name)?);
            }
            v if name.is_none() && (v.starts_with('@') || uuid::Uuid::parse_str(v).is_ok()) => {
                name = Some(reference(v, entity)?)
            }
            v if name.is_none() && !v.starts_with(['{', '-']) && v.contains('=') => {
                let (field, raw) = v.split_once('=').unwrap();
                if rpc == "Add" {
                    return Err("a unique key names an existing row".into());
                }
                let reference_type = format!("{entity}Ref");
                if !schema[&reference_type]["fields"].as_array().is_some_and(|fs|
                    fs.iter().any(|f| f["name"] == field || f["proto"] == field)) {
                    return Err(format!("unknown reference key {field}").into());
                }
                let val = serde_json::from_str(raw).unwrap_or_else(|_| json!(raw));
                name = Some(json!({field:val}));
            }
            v if document.is_none() && (v == "-" || !v.starts_with('-')) => document = Some(v),
            _ => return Err(format!("unexpected argument {a}").into()),
        }
    }
    // The command line's own mistakes, refused before anything is connected or written.
    let zone = display_zone(zone)?;
    check_input(input)?;
    let output_ty = meta["output"].as_str().unwrap().trim_start_matches('.');
    // With no `-o`, a renderer of the answer's type stands before the default.
    let render = output.is_none().then(|| tree.renderers.get(output_ty)).flatten();
    let output = output.unwrap_or(&tree.default);
    check_output(tree, output)?;
    let render = render.or_else(|| tree.formats.get(output));
    let list = display::is_list(output_ty, &schema, policies);
    let files_for = files_for.map(|v| attach::files_for(v, policies)).transpose()?;
    if let Some(ref key) = name {
        match rpc {
            "Get" | "Patch" | "Apply" => body["ref"] = key.clone(),
            "Erase" => body = key.clone(),
            "List" | "Watch" => body["filters"] = json!([{"ref":key}]),
            "Add" => body = key.get("slug").unwrap_or(key).clone(),
            _ if meta["input"].as_str().is_some_and(|ty| {
                schema[ty.trim_start_matches('.')]["fields"].as_array().is_some_and(|fs|
                    fs.iter().any(|f| f["name"] == "ref" && f["target"] == format!("{entity}Ref")))
            }) => body["ref"] = key.clone(),
            _ => return Err("pass a request body for this verb".into()),
        }
    }
    let pool = if input == "prototext" || output == "prototext" {
        Some(DescriptorPool::decode(include_bytes!(
            "../generated/storage/descriptors.binpb"
        ))?)
    } else {
        None
    };
    let descriptor = |key: &str| -> Result<MessageDescriptor> {
        let name = meta[key]
            .as_str()
            .ok_or("missing method type")?
            .trim_start_matches('.');
        pool.as_ref()
            .and_then(|p| p.get_message_by_name(name))
            .ok_or_else(|| format!("missing descriptor for {name}").into())
    };
    let response = (output == "prototext" && render.is_none())
        .then(|| descriptor("output"))
        .transpose()?;
    if let Some(text) = document {
        let mut data = String::new();
        let text = if text == "-" {
            io::stdin().read_to_string(&mut data)?;
            &data
        } else {
            text
        };
        let obj: Value = if input == "prototext" {
            serde_json::to_value(DynamicMessage::parse_text_format(
                descriptor("input")?,
                text,
            )?)?
        } else {
            serde_json::from_str(text)?
        };
        for (k, v) in obj.as_object().ok_or("expected a request object")? {
            body[k] = v.clone();
        }
    }
    let input_ty = meta["input"].as_str().unwrap().trim_start_matches('.');
    let mut named = attach::Named::new(files_for);
    if input == "json" {
        named.find(&mut body, input_ty, &schema)?;
    } else {
        attach::no_paths(&body, input_ty, &schema)?;
    }
    if input == "json" {
        translate(
            &mut body,
            meta["input"].as_str().unwrap().trim_start_matches('.'),
            &schema,
            true,
            None,
        )?;
    }
    let (client, config, _guard) = connect()?;
    named.send(&mut body, files).await?;
    let mut header=false;
    loop {
        match dispatch(&client, &config, entity, rpc, body.clone(), |v| {
            // A table and `name` are rows and nothing else, so that there is
            // another page is said beside them, on stderr; the other formats
            // have the cursor in them. Only of a List, which has the `--next`
            // to hand it to.
            let next = (rpc == "List" && matches!(output, "table" | "wide" | "name"))
                .then(|| v["next"].as_str().unwrap_or_default().to_owned())
                .filter(|next| !next.is_empty());
            print(
                v,
                output,
                render,
                list,
                response.as_ref(),
                entity,
                output_ty,
                &schema,
                zone,
                tree, &policy.entity["columns"], rpc=="Watch", &mut header,
            )?;
            if let Some(next) = next {
                eprintln!("list: there are more rows than are shown; carry on with --next {next}");
            }
            Ok(())
        })
        .await
        {
            Ok(()) if rpc == "Watch" && !retry => return Err("watch stream ended".into()),
            Ok(()) if !retry => return Ok(()),
            Err(e)
                if !retry
                    || !e
                        .downcast_ref::<connectrpc::ConnectError>()
                        .is_some_and(|e| {
                            matches!(
                                e.code,
                                connectrpc::ErrorCode::Unavailable
                                    | connectrpc::ErrorCode::DeadlineExceeded
                            )
                        }) =>
            {
                return Err(named.explain(e));
            }
            _ => {
                body.as_object_mut().unwrap().remove("skipSnapshot");
                body.as_object_mut().unwrap().remove("skip_snapshot");
                eprintln!("Watch disconnected. Reconnecting with a fresh snapshot.");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

pub(crate) fn rpc_client(
    endpoint: &str,
    token: Option<&str>,
) -> Result<(HttpClient, ClientConfig)> {
    let uri: http::Uri = endpoint.parse()?;
    let client = match uri.scheme_str() {
        Some("http") => HttpClient::plaintext(),
        Some("https") => {
            let roots =
                rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
            HttpClient::with_tls(Arc::new(tls))
        }
        _ => return Err("endpoint must be an HTTP or HTTPS URL".into()),
    };
    let mut config = ClientConfig::new(uri);
    if let Some(token) = token {
        let value = http::HeaderValue::from_str(&format!("Bearer {token}"))?;
        config = config.with_default_header("authorization", value);
    }
    Ok((client, config))
}

/// The client of the files of the server `PAYDIRT_URL` names, with the
/// credential its calls carry: the files are served on the same address.
fn files() -> Result<Option<paydirt::asset::client::Client>> {
    let endpoint = env::var(paydirt::environment::PAYDIRT_URL).unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    let mut c = paydirt::asset::client::Client::new(&endpoint)?;
    if let Ok(token) = env::var(paydirt::environment::PAYDIRT_TOKEN) {
        c = c.with_header("authorization", &format!("Bearer {token}"))?;
    }
    Ok(Some(c))
}

fn connection() -> Result<(HttpClient, ClientConfig)> {
    let endpoint = env::var(paydirt::environment::PAYDIRT_URL).unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    let (client, config) = rpc_client(&endpoint, env::var(paydirt::environment::PAYDIRT_TOKEN).ok().as_deref())?;
    Ok((client, config))
}
