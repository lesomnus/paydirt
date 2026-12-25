//! payday's shared vectors (`internal/vectors/vectors.json`): what an identifier,
//! an alias and a slug may be written as, and what each comes to. The contract
//! has them for every implementation (payday's docs/conformance.md, section 5).
//! `scripts/upstream.sh` fetches the file at the pinned commit.
use paydirt_store::{
    domain::Domains,
    naming,
    slug::{self, Slug},
};
use serde_json::Value;
use std::collections::BTreeMap;

/// A side that cannot be given a vector says why; this one is Go's reason too.
const NO_SUCH_NUMBER: &str = "a number no byte holds is refused";

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default()
}
fn domain(v: &Value) -> u8 {
    v["domain"].as_u64().unwrap_or_default().try_into().unwrap()
}

/// What an identifier comes to, or the kind of refusal.
fn identifier(id: Option<Vec<u8>>) -> Result<(u8, String), String> {
    let id = id.ok_or("not-a-uuid")?;
    let domain = paydirt::domain_of(&id).ok_or("not-ours")?;
    Ok((domain, paydirt::format_id(&id).unwrap()))
}
fn identified(v: &Value, got: Result<(u8, String), String>) -> Result<(), String> {
    let want = match v["refused"].as_str() {
        Some(kind) => Err(kind.to_owned()),
        None => Ok((domain(v), text(v, "out").to_owned())),
    };
    same(got, want)
}
fn same<T: PartialEq + std::fmt::Debug>(got: T, want: T) -> Result<(), String> {
    if got == want {
        return Ok(());
    }
    Err(format!("{got:?}, and not {want:?}"))
}

fn declare(d: &mut Domains, v: &Value) -> Result<(), String> {
    let (entity, name) = (text(v, "entity"), text(v, "name"));
    let made = match text(v, "call") {
        "register" => d.register(entity, domain(v), name),
        "formerly" => d.formerly(entity, domain(v), name),
        call => panic!("no call {call}"),
    };
    same(made.is_err(), v["refused"] == "schema")
        .map_err(|e| format!("{entity} as {name:?} refused: {e}"))
}
fn registry(v: &Value) -> Result<(), String> {
    let mut d = Domains::default();
    for step in v["steps"].as_array().unwrap() {
        declare(&mut d, step)?;
    }
    for (key, answer) in [
        (
            "lookup",
            Domains::lookup as fn(&Domains, &str) -> Option<u8>,
        ),
        ("domainOf", Domains::domain_of),
    ] {
        for (name, want) in v[key].as_object().unwrap() {
            let want = want.as_u64().map(|v| v as u8);
            same(answer(&d, name), want).map_err(|e| format!("{key} {name:?}: {e}"))?;
        }
    }
    for (number, want) in v["name"].as_object().unwrap() {
        same(
            d.name(number.parse().unwrap()).as_str(),
            want.as_str().unwrap(),
        )?;
    }
    let listed: BTreeMap<String, Value> = d
        .entries()
        .map(|(number, name)| (number.to_string(), name.into()))
        .collect();
    let want = v["domains"].as_object().unwrap().clone();
    same(listed, want.into_iter().collect())
}

fn alias(v: &Value) -> Result<(), String> {
    let given = text(v, "in");
    same(paydirt::rbac::alias(given), v["valid"] == true)?;
    let read = naming::parse(given).map_err(|e| e.field.unwrap_or_default());
    same(read, wanted(v))
}
/// The text a vector comes to, or the kind of refusal.
fn wanted(v: &Value) -> Result<String, String> {
    match v["refused"].as_str() {
        Some(kind) => Err(kind.to_owned()),
        None => Ok(text(v, "out").to_owned()),
    }
}
fn kind(e: slug::Error) -> String {
    match e {
        slug::Error::Alias(_) => "alias",
        slug::Error::Tenant(_) => "tenant",
        slug::Error::NoSuchDomain(_) => "no-such-domain",
        slug::Error::Domain(_) => "domain",
    }
    .to_owned()
}

#[test]
#[ignore = "reads payday's vectors, which scripts/upstream.sh fetches"]
fn what_is_written_reads_as_payday_reads_it() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../web/upstream/internal/vectors/vectors.json"
    );
    let file = std::fs::read(path).expect("run scripts/upstream.sh first");
    let vectors: Value = serde_json::from_slice(&file).unwrap();
    let vectors = vectors.as_object().unwrap();
    assert_eq!(vectors["aliasMaxLen"], paydirt::rbac::ALIAS_MAX);
    assert_eq!(vectors["alphabet"], naming::ALPHABET);

    let mut domains = Domains::default();
    for v in vectors["slugDomains"].as_array().unwrap() {
        declare(&mut domains, v).unwrap();
    }
    let written = |read: Result<Slug, slug::Error>| read.map(|s| s.written(&domains)).map_err(kind);
    let parse = |v: &Value| Slug::parse(text(v, "in"), &domains);

    let (mut tried, mut failed) = (0, Vec::new());
    for (group, cases) in vectors {
        let hold: &dyn Fn(&Value) -> Result<(), String> = match group.as_str() {
            "aliasMaxLen" | "alphabet" | "slugDomains" => continue,
            "idBytes" => &|v| {
                let id = hex::decode(text(v, "in")).unwrap();
                identified(v, identifier(Some(id)))
            },
            "idText" => &|v| {
                let id = paydirt::parse_id(text(v, "in")).map(|id| id.to_vec());
                identified(v, identifier(id))
            },
            "registry" => &registry,
            "aliasGrammar" | "aliasTrim" | "aliasFold" => &alias,
            "slugParse" => &|v| {
                let read = parse(v);
                if let Ok(s) = &read {
                    let parts = (s.tenant().unwrap_or_default(), s.alias(), s.domain());
                    same(parts, (text(v, "tenant"), text(v, "alias"), domain(v)))?;
                    // What is written reads back, unless its kind has no word.
                    if s.domain() == 0 || domains.domain_of(&domains.name(s.domain())).is_some() {
                        let again = Slug::parse(&s.written(&domains), &domains);
                        same(again.as_ref().ok(), Some(s))?;
                    }
                }
                same(written(read), wanted(v))
            },
            "slugNew" => &|v| {
                let made = Slug::new(text(v, "tenant"), text(v, "alias"), domain(v));
                same(written(made), wanted(v))
            },
            "slugExpect" => &|v| {
                let held = parse(v).unwrap().expect(domain(v), &domains);
                same(written(held), wanted(v))
            },
            "slugIs" => &|v| same(slug::is(text(v, "in")), v["out"] == true),
            _ => panic!("payday has vectors of {group}, which nothing here tries"),
        };
        let cases = cases.as_array().unwrap();
        assert!(!cases.is_empty(), "{group} holds nothing");
        for v in cases {
            let why = text(v, "why");
            if why == NO_SUCH_NUMBER {
                println!("skipped: {why}: a domain is a u8");
                continue;
            }
            tried += 1;
            if let Err(e) = hold(v) {
                failed.push(format!("{group}: {why}: {} is {e}", v["in"]));
            }
        }
    }
    println!("{} of {tried} vectors hold", tried - failed.len());
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}
