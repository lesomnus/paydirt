//! `search QUERY`: `payday.ResourceService/Search`, which finds rows of every
//! type that declares a search (`(payday.entity).search`) by a fragment of what
//! they are found by. payday's service and not an entity's, so it is one
//! command at the top of the tree rather than a verb of each group, built when
//! an entity of the tree declares a search.
//!
//! A hit is an `Any` holding a row of whichever type it is, so the table is
//! what every row has: its type, what a person knows it by (its alias, or its
//! name), and its identifier -- a column of its own and not behind `wide`,
//! since two types may have rows of one alias. `pretty`, the default, is that
//! table; `name` is the identifiers; `json`, `protojson`, `prototext` and a
//! template write the answer whole, each hit's row as the `Any` it is.
//!
//! What the answer did not hold -- a row that may have matched past the limit,
//! a type the search did not read to the end -- is said on stderr whatever the
//! format, so that what is on stdout is the answer and nothing else.
use super::{Result, template_value, translate};
use crate::tree::Tree;
use __APP_CRATE__::{proto::payday::{SearchRequest, SearchResponse}, transport::ADMISSION_SCHEMA};
use buffa_reflect::{DescriptorPool, DynamicMessage, FormatOptions, Kind, MessageDescriptor};
use connectrpc::{
    ErrorCode,
    client::{ClientConfig, HttpClient, call_unary},
};
use serde_json::{Map, Value, json};
use std::{
    env,
    io::{self, Read, Write},
};

/// Runs `search` with what follows the word: the flags, `QUERY`, and a
/// trailing request merged over what the flags say, as on every command.
pub(super) async fn run<G>(
    tree: &Tree,
    args: &[String],
    connect: impl FnOnce() -> Result<(HttpClient, ClientConfig, G)>,
) -> Result<()> {
    let mut body = Map::new();
    let (mut query, mut raw) = (None, None);
    let (mut output, mut input) = (None, "json");
    let default_zone = env::var(paydirt::environment::APP_TZ).unwrap_or_else(|_| "UTC".into());
    let mut zone = default_zone.as_str();
    let (mut types, mut fields, mut keys) = (Vec::new(), Vec::new(), Vec::new());
    let mut args = args.iter();
    let mut flags = true;
    while let Some(a) = args.next() {
        let mut value = |flag: &str| {
            args.next()
                .map(String::as_str)
                .ok_or_else(|| format!("{flag}: missing its value"))
        };
        match a.as_str() {
            "--" if flags => flags = false,
            "-o" | "--out" if flags => output = Some(value(a)?),
            "--tz" if flags => zone = value(a)?,
            "--in" if flags => input = value(a)?,
            "-t" | "--type" if flags => types.push(value(a)?),
            "-f" | "--field" if flags => fields.push(value(a)?),
            "--label-key" if flags => keys.push(value(a)?),
            "--match" if flags => {
                let v = value(a)?;
                let m = match v.to_ascii_lowercase().as_str() {
                    "exact" => "SEARCH_MATCH_EXACT",
                    "prefix" => "SEARCH_MATCH_PREFIX",
                    "contains" => "SEARCH_MATCH_CONTAINS",
                    _ => return Err(format!("--match {v}: one of exact, prefix or contains").into()),
                };
                body.insert("match".into(), json!(m));
            }
            "-n" | "--limit" if flags => {
                let v = value(a)?;
                let n: i64 = v
                    .parse()
                    .map_err(|_| format!("--limit {v}: not a number of rows"))?;
                if n < 0 {
                    return Err(format!("--limit {n}: a count of rows is not negative").into());
                }
                let n = u32::try_from(n).map_err(|_| format!("--limit {n}: more rows than a request holds"))?;
                body.insert("limit".into(), json!(n));
            }
            v if query.is_none() && (!flags || !v.starts_with('-')) => query = Some(v),
            v if raw.is_none() && (v == "-" || !flags || !v.starts_with('-')) => raw = Some(v),
            _ => return Err(format!("unexpected argument {a}").into()),
        }
    }
    let query = query.ok_or("search QUERY: say what to find")?;
    body.insert("query".into(), json!(query));
    if !types.is_empty() {
        body.insert("types".into(), json!(search_types(tree, &types)?));
    }
    if !fields.is_empty() {
        body.insert("fields".into(), json!(fields));
    }
    if !keys.is_empty() {
        body.insert("labelKeys".into(), json!(keys));
    }

    let zone = zone
        .parse::<chrono_tz::Tz>()
        .map_err(|_| format!("unknown --tz display zone: {zone}"))?;
    if !matches!(input, "json" | "protojson" | "prototext") {
        return Err(format!("unknown input format {input}").into());
    }
    if let Some(o) = output
        && !o.starts_with("template=")
        && !tree.formats.contains_key(o)
        && !matches!(o, "pretty" | "json" | "protojson" | "name" | "table" | "wide" | "prototext")
    {
        return Err(format!("unknown output format {o}").into());
    }
    let pool = DescriptorPool::decode(include_bytes!("../generated/storage/descriptors.binpb"))?;
    let message = |name: &str| -> Result<MessageDescriptor> {
        pool.get_message_by_name(name)
            .ok_or_else(|| format!("missing descriptor for {name}").into())
    };
    if let Some(text) = raw {
        let mut data = String::new();
        let text = if text == "-" {
            io::stdin().read_to_string(&mut data)?;
            &data
        } else {
            text
        };
        let v: Value = if input == "prototext" {
            serde_json::to_value(DynamicMessage::parse_text_format(
                message("payday.SearchRequest")?,
                text,
            )?)?
        } else {
            serde_json::from_str(text)?
        };
        // A field written either way -- `label_keys`, `labelKeys` -- is one field.
        let camel = |k: &str| {
            let mut parts = k.split('_');
            let head = parts.next().unwrap_or_default().to_owned();
            parts.fold(head, |out, p| {
                let mut c = p.chars();
                out + &c.next().map(|f| f.to_ascii_uppercase().to_string() + c.as_str()).unwrap_or_default()
            })
        };
        for (k, v) in v.as_object().ok_or("expected a request object")? {
            body.retain(|have, _| camel(have) != camel(k));
            body.insert(k.clone(), v.clone());
        }
    }
    let req: SearchRequest = serde_json::from_value(Value::Object(body))?;

    let (client, config, _guard) = connect()?;
    let res = match call_unary::<_, SearchRequest, <SearchResponse as buffa::HasMessageView>::View<'static>>(
        &client,
        &config,
        "payday.ResourceService",
        "Search",
        req,
        Default::default(),
    )
    .await
    {
        Ok(res) => res.into_owned(),
        Err(e) => return Err(unsearched(e)),
    };
    let answer = DynamicMessage::decode(
        message("payday.SearchResponse")?,
        buffa::Message::encode_to_vec(&res).as_slice(),
    )?;
    print(tree, &pool, &answer, output, zone)?;
    partial(&answer)
}

/// What `--type` names, as the request names it: a word an entity of this
/// tree answers to is its message's full name, and anything with a dot in it
/// is a full name already -- a type of another package, which is no group of
/// this tree. A word that is neither is refused here, naming what there is,
/// rather than sent and refused as a type no entity declares.
fn search_types(tree: &Tree, words: &[&str]) -> Result<Vec<String>> {
    words
        .iter()
        .map(|v| {
            if v.contains('.') {
                return Ok((*v).to_owned());
            }
            tree.entity(v).map(str::to_owned).ok_or_else(|| {
                format!(
                    "--type {v}: no entity is called that here; one of {}, or a message's full name",
                    tree.searched_words().join(", ")
                )
                .into()
            })
        })
        .collect()
}

/// A search's error as the command says it: a server that serves no search
/// answers Unimplemented, which is said in words rather than passed on as a
/// status a person has to look up.
fn unsearched(e: connectrpc::ConnectError) -> Box<dyn std::error::Error> {
    if e.code == ErrorCode::Unimplemented {
        return format!(
            "search: this deployment serves no search -- its app declares no `search` on an entity, \
             or its server mounts ResourceService with no search (resource::mount's `search`; \
             docs/guide/search.md); the server said: {e}"
        )
        .into();
    }
    e.into()
}

/// Writes the answer as `output` asks: an app's format of that name, or, with
/// none asked for, the app's renderer of the answer; otherwise the table of
/// hits for `pretty`, `table` and `wide`, the identifiers for `name`, and the
/// answer whole for the rest.
fn print(
    tree: &Tree,
    pool: &DescriptorPool,
    answer: &DynamicMessage,
    output: Option<&str>,
    zone: chrono_tz::Tz,
) -> Result<()> {
    let format = output.unwrap_or("pretty");
    let custom = match output {
        None => tree.renderers.get("payday.SearchResponse").or_else(|| tree.formats.get(format)),
        Some(o) => tree.formats.get(o),
    };
    if let Some(render) = custom {
        println!("{}", render(&shown(answer, Some(zone))?)?);
        return Ok(());
    }
    let mut out = io::stdout().lock();
    match format {
        "pretty" | "table" | "wide" => {
            let hits = hits(pool, answer);
            if hits.is_empty() {
                writeln!(out, "(none)")?;
            } else {
                writeln!(out, "TYPE\tNAME\tID")?;
                for [ty, name, id] in hits {
                    writeln!(out, "{ty}\t{name}\t{id}")?;
                }
            }
        }
        "name" => {
            for [_, _, id] in hits(pool, answer) {
                writeln!(out, "{id}")?;
            }
        }
        "prototext" => writeln!(out, "{}", prototext(pool, answer).trim_end())?,
        "protojson" => writeln!(out, "{}", serde_json::to_string(answer)?)?,
        "json" => writeln!(out, "{}", serde_json::to_string(&shown(answer, None)?)?)?,
        t => {
            let template = t.strip_prefix("template=").ok_or_else(|| format!("unknown output format {t}"))?;
            writeln!(out, "{}", gtmpl::template(template, template_value(shown(answer, Some(zone))?))?)?;
        }
    }
    out.flush()?;
    Ok(())
}

/// The answer as JSON a person reads: each hit's row as the row's own
/// commands show it -- identifiers as UUIDs, and times in `zone` when given.
fn shown(answer: &DynamicMessage, zone: Option<chrono_tz::Tz>) -> Result<Value> {
    let schema: Value = serde_json::from_str(ADMISSION_SCHEMA)?;
    let mut v = serde_json::to_value(answer)?;
    for hit in v["hits"].as_array_mut().into_iter().flatten() {
        let row = &mut hit["value"];
        let ty = row["@type"].as_str().and_then(|t| t.rsplit('/').next()).unwrap_or_default().to_owned();
        translate(row, &ty, &schema, false, zone)?;
    }
    Ok(v)
}

/// Each hit's `Any`: the hit, the name of its row's type, and the row, when
/// it is of a type this binary knows -- a server of another build can answer
/// one it does not.
fn rows(pool: &DescriptorPool, answer: &DynamicMessage) -> Vec<(DynamicMessage, String, Option<DynamicMessage>)> {
    let hits = answer.get_field_by_name("hits");
    let hits = hits.as_deref().and_then(|v| v.as_list()).unwrap_or_default();
    hits.iter()
        .filter_map(|h| {
            let hit = h.as_message()?;
            let any = hit.get_field_by_name("value")?;
            let any = any.as_message()?;
            let url = any.get_field_by_name("type_url")?.as_str()?.to_owned();
            let ty = url.rsplit('/').next().unwrap_or(&url).to_owned();
            let value = any.get_field_by_name("value").and_then(|v| v.as_bytes().cloned()).unwrap_or_default();
            let row = pool
                .get_message_by_name(&ty)
                .and_then(|d| DynamicMessage::decode(d, value.as_ref()).ok());
            Some((hit.clone(), url, row))
        })
        .collect()
}

/// Each hit as a row of the table: its type, its alias or its name, and its
/// identifier, `-` for what it has not. A row of a type this binary does not
/// know is its type alone.
fn hits(pool: &DescriptorPool, answer: &DynamicMessage) -> Vec<[String; 3]> {
    rows(pool, answer)
        .into_iter()
        .map(|(_, url, row)| {
            let Some(row) = row else {
                let ty = url.rsplit('/').next().unwrap_or(&url).to_owned();
                return [ty, "-".into(), "-".into()];
            };
            let desc = row.descriptor();
            let field = |name: &str, kind: fn(&Kind) -> bool| {
                desc.get_field_by_name(name).filter(|f| kind(&f.kind()) && !f.is_list() && !f.is_map())
            };
            let name = ["alias", "name"]
                .into_iter()
                .filter_map(|n| field(n, |k| matches!(k, Kind::String)))
                .find_map(|f| row.get_field(&f).as_str().filter(|s| !s.is_empty()).map(cell))
                .unwrap_or_else(|| "-".into());
            let id = field("id", |k| matches!(k, Kind::Bytes))
                .and_then(|f| row.get_field(&f).as_bytes().and_then(|b| paydirt::format_id(b)))
                .unwrap_or_else(|| "-".into());
            [desc.full_name().to_owned(), name, id]
        })
        .collect()
}

/// The answer as protobuf text, each hit's row written out as the message it
/// is -- `[type.googleapis.com/app.Robot] { ... }` -- where its type is known.
fn prototext(pool: &DescriptorPool, answer: &DynamicMessage) -> String {
    let pretty = FormatOptions::new().pretty(true);
    let indented = |m: &DynamicMessage, by: &str| {
        m.to_text_format_with_options(&pretty)
            .lines()
            .map(|l| format!("{by}{l}\n"))
            .collect::<String>()
    };
    let mut out = String::new();
    for (hit, url, row) in rows(pool, answer) {
        out += "hits {\n";
        match row {
            Some(row) => {
                out += &format!("  value {{\n    [{url}] {{\n");
                out += &indented(&row, "      ");
                out += "    }\n  }\n";
            }
            None => out += &indented(&hit, "  "),
        }
        out += "}\n";
    }
    let mut rest = answer.clone();
    rest.clear_field_by_name("hits");
    out + &rest.to_text_format_with_options(&pretty)
}

/// A field's text as one cell, though it holds a tab or a line break.
fn cell(s: &str) -> String {
    s.replace('\t', "\\t").replace('\n', "\\n").replace('\r', "\\r")
}

/// Says on stderr what the answer did not hold: that a row may have matched
/// past the last one, and each type the search did not read to the end, and
/// why. "May", because the command cannot tell whether the deployment has an
/// engine, and with one `more` is also said when the search stopped reading
/// candidates short of the limit. Nothing for an answer that is the whole of
/// what was asked.
fn partial(answer: &DynamicMessage) -> Result<()> {
    let v = serde_json::to_value(answer)?;
    let mut err = io::stderr().lock();
    if v["more"] == true {
        writeln!(err, "search: more rows may match than are shown; narrow the query or raise --limit")?;
    }
    for i in v["incomplete"].as_array().into_iter().flatten() {
        let ty = i["type"].as_str().unwrap_or("-");
        let why = match &i["reason"] {
            Value::String(r) => why(r).map_or_else(|| r.clone(), str::to_owned),
            r => r.to_string(),
        };
        writeln!(err, "search: {ty} was not searched to the end: {why}")?;
    }
    Ok(())
}

/// A reason a type was not searched to the end, in words.
fn why(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "REASON_UNFINISHED" => {
            "it has more rows than a search reads of a type by its List, and only those read were matched"
        }
        "REASON_NO_LIST" => "it has no List, and this search could read it only by its List",
        "REASON_UNLISTABLE" => "the relationship engine cannot list which of its rows you may read",
        "REASON_TOO_MANY" => "you may read more of its rows than the relations narrow a read by",
        _ => return None,
    })
}
