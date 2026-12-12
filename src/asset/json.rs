//! `payday.Asset` as a row and a request carry it: protobuf JSON, and the
//! typed literal of a patch document (`patch.Value`'s `m`).
use super::Error;
use base64::Engine;
use serde_json::{Map, Value, json};

/// A file a row refers to, or a request sets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Asset {
    pub body: Option<Body>,
    pub name: String,
    pub media_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    Ref(Ref),
    Embedded(Vec<u8>),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ref {
    pub digest: String,
    pub size: i64,
    pub url: String,
}

impl Asset {
    pub fn reference(&self) -> Option<&Ref> {
        match &self.body {
            Some(Body::Ref(r)) => Some(r),
            _ => None,
        }
    }

    /// The asset protobuf JSON writes: what a request carries. A value that
    /// is not one is InvalidArgument at the field it names.
    pub fn from_json(v: &Value) -> Result<Self, Error> {
        let o = v
            .as_object()
            .ok_or_else(|| Error::invalid_field("", "is not a payday.Asset"))?;
        let mut a = Asset::default();
        for (k, v) in o {
            match k.as_str() {
                "ref" if !v.is_null() => {
                    let r = v
                        .as_object()
                        .ok_or_else(|| Error::invalid_field("ref", "is not a payday.Asset.Ref"))?;
                    let mut out = Ref::default();
                    for (k, v) in r {
                        match k.as_str() {
                            "digest" => out.digest = string(v, "ref.digest")?,
                            "size" => out.size = int64(v, "ref.size")?,
                            "url" => out.url = string(v, "ref.url")?,
                            _ => {}
                        }
                    }
                    a.body = Some(Body::Ref(out));
                }
                "embedded" if !v.is_null() => {
                    a.body = Some(Body::Embedded(bytes(v, "embedded")?));
                }
                "name" => a.name = string(v, "name")?,
                "mediaType" | "media_type" => a.media_type = string(v, "media_type")?,
                _ => {}
            }
        }
        Ok(a)
    }

    pub fn to_json(&self) -> Value {
        let mut o = Map::new();
        match &self.body {
            Some(Body::Ref(r)) => {
                let mut v = Map::new();
                if !r.digest.is_empty() {
                    v.insert("digest".into(), json!(r.digest));
                }
                if r.size != 0 {
                    v.insert("size".into(), json!(r.size.to_string()));
                }
                if !r.url.is_empty() {
                    v.insert("url".into(), json!(r.url));
                }
                o.insert("ref".into(), Value::Object(v));
            }
            Some(Body::Embedded(b)) => {
                o.insert(
                    "embedded".into(),
                    json!(base64::engine::general_purpose::STANDARD.encode(b)),
                );
            }
            None => {}
        }
        if !self.name.is_empty() {
            o.insert("name".into(), json!(self.name));
        }
        if !self.media_type.is_empty() {
            o.insert("mediaType".into(), json!(self.media_type));
        }
        Value::Object(o)
    }

    /// The asset a patch document's message literal writes (`patch.Value`'s
    /// `m`, protobuf JSON), its fields named by name, JSON name or number.
    pub fn from_literal(v: &Value) -> Result<Self, Error> {
        let fields = message(v, "")?;
        let mut a = Asset::default();
        for (number, value) in fields {
            match number {
                1 => {
                    let mut r = Ref::default();
                    for (number, value) in message(value, "ref")? {
                        match number {
                            1 => r.digest = scalar(value, "s", "ref.digest", string)?,
                            2 => r.size = scalar(value, "i64", "ref.size", int64)?,
                            3 => r.url = scalar(value, "s", "ref.url", string)?,
                            _ => {}
                        }
                    }
                    a.body = Some(Body::Ref(r));
                }
                2 => a.body = Some(Body::Embedded(scalar(value, "x", "embedded", bytes)?)),
                3 => a.name = scalar(value, "s", "name", string)?,
                4 => a.media_type = scalar(value, "s", "media_type", string)?,
                _ => {}
            }
        }
        Ok(a)
    }

    /// The literal of this asset: what a patch document assigns.
    pub fn to_literal(&self) -> Value {
        let field = |name: &str, number: u32, value: Value| json!({"key":{"name":name,"number":number},"value":value});
        let mut fields = Vec::new();
        match &self.body {
            Some(Body::Ref(r)) => {
                let mut rf = vec![field("digest", 1, json!({"s":r.digest}))];
                if r.size != 0 {
                    rf.push(field("size", 2, json!({"i64":r.size.to_string()})));
                }
                if !r.url.is_empty() {
                    rf.push(field("url", 3, json!({"s":r.url})));
                }
                fields.push(field("ref", 1, json!({"m":{"fields":rf}})));
            }
            Some(Body::Embedded(b)) => fields.push(field(
                "embedded",
                2,
                json!({"x":base64::engine::general_purpose::STANDARD.encode(b)}),
            )),
            None => {}
        }
        if !self.name.is_empty() {
            fields.push(field("name", 3, json!({"s":self.name})));
        }
        if !self.media_type.is_empty() {
            fields.push(field("media_type", 4, json!({"s":self.media_type})));
        }
        json!({"m":{"fields":fields}})
    }
}

/// The fields of a message literal, by number.
fn message<'a>(v: &'a Value, at: &str) -> Result<Vec<(u32, &'a Value)>, Error> {
    let content = v
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("m"))
        .ok_or_else(|| Error::invalid_field(at, "is not a message literal"))?;
    let names: &[(&str, &str, u32)] = if at.is_empty() {
        &[
            ("ref", "ref", 1),
            ("embedded", "embedded", 2),
            ("name", "name", 3),
            ("media_type", "mediaType", 4),
        ]
    } else {
        &[
            ("digest", "digest", 1),
            ("size", "size", 2),
            ("url", "url", 3),
        ]
    };
    let mut out = Vec::new();
    for item in content["fields"].as_array().into_iter().flatten() {
        let k = &item["key"];
        let number = if let Some(n) = k.get("number").and_then(Value::as_u64) {
            n as u32
        } else if let Some(n) = k.get("name").and_then(Value::as_str) {
            names.iter().find(|f| f.0 == n).map_or(0, |f| f.2)
        } else if let Some(n) = k.get("jsonName").and_then(Value::as_str) {
            names.iter().find(|f| f.1 == n).map_or(0, |f| f.2)
        } else {
            0
        };
        out.push((number, &item["value"]));
    }
    Ok(out)
}

fn scalar<T>(
    v: &Value,
    tag: &str,
    at: &str,
    read: impl FnOnce(&Value, &str) -> Result<T, Error>,
) -> Result<T, Error> {
    let inner = v
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get(tag))
        .ok_or_else(|| Error::invalid_field(at, &format!("expects a {tag} literal")))?;
    read(inner, at)
}

fn string(v: &Value, at: &str) -> Result<String, Error> {
    match v {
        Value::Null => Ok(String::new()),
        Value::String(s) => Ok(s.clone()),
        _ => Err(Error::invalid_field(at, "is not a string")),
    }
}

fn int64(v: &Value, at: &str) -> Result<i64, Error> {
    match v {
        Value::Null => Some(0),
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    }
    .ok_or_else(|| Error::invalid_field(at, "is not an int64"))
}

fn bytes(v: &Value, at: &str) -> Result<Vec<u8>, Error> {
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
    match v {
        Value::Null => Ok(Vec::new()),
        Value::String(s) => [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD]
            .iter()
            .find_map(|e| e.decode(s).ok())
            .ok_or_else(|| Error::invalid_field(at, "is not base64")),
        _ => Err(Error::invalid_field(at, "is not base64")),
    }
}
