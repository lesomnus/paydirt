//! Audited protobuf documents use the same patch wire format as Apply.
use crate::{Fault, Result, Store, value};
use buffa_reflect::{
    DescriptorPool, DynamicMessage, Kind, MapKey, MessageDescriptor, Value as Proto,
};
use paydirt_model::Entity;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::LazyLock,
};

/// The schema of the recorded patch. An app's own descriptors hold it only when one of its entities has an
/// Apply, so the recorder brings it (`buf build buf.build/patch/patch --as-file-descriptor-set
/// --exclude-source-info`, at the commit `buf.lock` names).
static PATCH: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(include_bytes!("descriptors/patch.binpb")).expect("the patch schema")
});

#[derive(Clone, Copy, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Content {
    Fields,
    #[default]
    Patch,
    Value,
}
impl<'de> Deserialize<'de> for Content {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        match text.trim().to_ascii_lowercase().as_str() {
            "fields" => Ok(Self::Fields),
            "patch" => Ok(Self::Patch),
            "value" => Ok(Self::Value),
            _ => Err(serde::de::Error::custom(format!(
                "unknown trail content {text}"
            ))),
        }
    }
}
#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub default: Content,
    #[serde(deserialize_with = "content_by")]
    pub by: BTreeMap<String, Content>,
    pub access: bool,
    pub access_flush_ms: Option<u64>,
    pub downloads: BTreeSet<String>,
    pub reads: bool,
    /// Whether any holder reads the trail and the access record of its own
    /// tenant. Without it a caller needs a role policy or a method grant.
    pub holders: bool,
}
fn content_by<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, Content>, D::Error> {
    let raw = BTreeMap::<String, Value>::deserialize(d)?;
    raw.into_iter()
        .map(|(kind, v)| {
            let level = serde_json::from_value(v)
                .map_err(|e| serde::de::Error::custom(format!("by.{kind}: {e}")))?;
            Ok((kind, level))
        })
        .collect()
}
/// How long, in bytes, a reason may be (payday's `audit.MaxReason`): a
/// sentence, in any language, and not a document.
pub const MAX_REASON: usize = 1 << 10;
/// What a line of the trail says about what it happened to, as protojson names
/// its columns: what a tenant's key seals and what forgetting a subject blanks.
/// The rest of a line is the record that something happened. `reason` is one
/// of them because it is somebody's words and may name anybody.
pub(crate) const CONTENTS: [&str; 3] = ["value", "patch", "reason"];
/// Why the writes about to happen are made, for every line of the trail they
/// write (payday's `audit.Because`): trimmed, and none when nothing is left. A
/// reason longer than [`MAX_REASON`] is refused where it enters, never cut.
pub fn because(reason: &str) -> Result<Option<String>> {
    let v = reason.trim();
    if v.len() > MAX_REASON {
        return Err(Fault::invalid(format!(
            "a reason is {} bytes, and a line of the trail keeps {MAX_REASON} at most",
            v.len()
        )));
    }
    Ok((!v.is_empty()).then(|| v.to_owned()))
}
pub struct Write<'a> {
    pub entity: &'a str,
    pub method: &'a str,
    pub previous: Option<&'a Value>,
    pub value: Option<&'a Value>,
}
type WriteObserver = dyn Fn(&Write<'_>) -> Result<()> + Send + Sync;
type Filter = dyn Fn(&str, &str) -> bool + Send + Sync;
pub struct Recorder {
    pub(crate) filter: Option<Box<Filter>>,
    pub(crate) observers: Vec<std::sync::Arc<WriteObserver>>,
    pub(crate) keys: Option<crate::integrity::Keys>,
    pub(crate) options: Options,
    pub(crate) pool: DescriptorPool,
    pub(crate) sensitive: BTreeMap<String, BTreeSet<u32>>,
}

impl Store {
    /// Selects the writes that the audit recorder handles. Other recorders
    /// receive the original change independently.
    pub fn with_audit_filter(
        mut self,
        filter: impl Fn(&str, &str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        let rec = self
            .trail
            .as_mut()
            .ok_or_else(|| Fault::precondition("configure the trail before filtering writes"))?;
        if rec.filter.is_some() {
            return Err(Fault::invalid("an audit filter is already configured"));
        }
        rec.filter = Some(Box::new(filter));
        Ok(self)
    }
    /// Installs a host-side observer. It sees immutable database postimages and
    /// preimages inside the writing transaction. Returning an error aborts the write.
    pub fn with_write_observer(
        mut self,
        observer: impl Fn(&Write<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.trail
            .as_mut()
            .ok_or_else(|| Fault::precondition("configure the trail before adding an observer"))?
            .observers
            .push(std::sync::Arc::new(observer));
        Ok(self)
    }
    pub fn with_trail(
        mut self,
        mut options: Options,
        descriptors: &[u8],
        schema: &str,
    ) -> Result<Self> {
        let domains = crate::domain::Domains::from_policies(&self.policies)?;
        for (name, level) in std::mem::take(&mut options.by) {
            let kind = if self.model.entity(&name).is_ok() {
                name.clone()
            } else {
                let n = domains
                    .lookup(&name)
                    .or_else(|| domains.domain_of(&name))
                    .ok_or_else(|| Fault::invalid(format!("unknown trail content kind {name}")))?;
                self.policies
                    .iter()
                    .find(|(_, p)| p.entity["domain"].as_u64() == Some(n as u64))
                    .map(|(k, _)| k.clone())
                    .ok_or_else(|| Fault::invalid(format!("unknown trail content kind {name}")))?
            };
            if options.by.insert(kind, level).is_some() {
                return Err(Fault::invalid(format!(
                    "duplicate trail content kind {name}"
                )));
            }
        }
        let pool =
            DescriptorPool::decode(descriptors).map_err(|e| Fault::invalid(e.to_string()))?;
        let fields: BTreeMap<String, Value> =
            serde_json::from_str(schema).map_err(|e| Fault::invalid(e.to_string()))?;
        let sensitive = fields
            .into_iter()
            .map(|(k, v)| {
                let numbers = v["fields"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|f| f["personal"] == true || f["secret"] == true)
                    .filter_map(|f| f["number"].as_u64().map(|n| n as u32))
                    .collect();
                (k, numbers)
            })
            .collect();
        self.trail = Some(Recorder {
            observers: vec![],
            filter: None,
            keys: None,
            options,
            pool,
            sensitive,
        });
        Ok(self)
    }
}
fn key(k: &MapKey) -> Value {
    match k {
        MapKey::String(v) => json!({"s":v}),
        MapKey::Bool(v) => json!({"b":v}),
        MapKey::I32(v) => json!({"i":v.to_string()}),
        MapKey::U32(v) => json!({"u":v.to_string()}),
        MapKey::I64(v) => json!({"i":v.to_string()}),
        MapKey::U64(v) => json!({"u":v.to_string()}),
    }
}
fn literal(v: &Proto) -> Value {
    match v {
        Proto::Bool(v) => json!({"b":v}),
        Proto::I32(v) => json!({"i32":v}),
        Proto::U32(v) => json!({"u32":v}),
        Proto::I64(v) => json!({"i64":v.to_string()}),
        Proto::U64(v) => json!({"u64":v.to_string()}),
        Proto::F32(v) => json!({"f32":v}),
        Proto::F64(v) => json!({"f64":v}),
        Proto::String(v) => json!({"s":v}),
        Proto::Bytes(v) => json!({"x":value::encoded(v)}),
        Proto::EnumNumber(v) => json!({"e":v}),
        Proto::List(v) => json!({"l":{"values":v.iter().map(literal).collect::<Vec<_>>()}}),
        Proto::Message(v) => {
            json!({"m":{"fields":v.fields().map(|(f,v)|json!({"key":{"name":f.name(),"number":f.number()},"value":literal(v)})).collect::<Vec<_>>()}})
        }
        Proto::Map(map) => {
            let ordered: BTreeMap<_, _> = map.iter().collect();
            json!({"map":{"entries":ordered.into_iter().map(|(k,v)|json!({"key":key(k),"value":literal(v)})).collect::<Vec<_>>()}})
        }
    }
}
/// `doc`, a message of `desc` as the store holds one, with each `Any` in it as
/// a message is read of JSON: the store keeps the bytes of what one holds
/// ([`paydirt::any`]), which as JSON would be a message with none of its fields.
pub(crate) fn unpack(desc: &MessageDescriptor, doc: &mut Value) {
    const ANY: &str = "google.protobuf.Any";
    if desc.full_name() == ANY {
        let Some(url) = doc["@type"].as_str().map(str::to_owned) else {
            return;
        };
        let name = url.rsplit('/').next().unwrap_or(&url);
        let Some(held) = desc.parent_file().parent_pool().get_message_by_name(name) else {
            return;
        };
        let bytes = match doc.as_object() {
            Some(o) if o.len() == 2 => o.get("value").and_then(|v| value::bytes(v).ok()),
            _ => None,
        };
        let read = bytes
            .and_then(|b| DynamicMessage::decode(held.clone(), b.as_slice()).ok())
            .and_then(|m| serde_json::to_value(m).ok());
        match read {
            Some(Value::Object(mut fields)) if !name.starts_with("google.protobuf.") => {
                fields.insert("@type".into(), url.into());
                *doc = fields.into();
            }
            Some(v) => doc["value"] = v,
            None => unpack(&held, doc),
        }
        return;
    }
    let Some(doc) = doc.as_object_mut() else {
        return;
    };
    for f in desc.fields() {
        let Kind::Message(of) = f.kind() else {
            continue;
        };
        let Some(v) = doc.get_mut(f.json_name()) else {
            continue;
        };
        if f.is_map() {
            if let Some(Kind::Message(of)) = of.get_field_by_number(2).map(|f| f.kind()) {
                let values = v.as_object_mut().into_iter().flat_map(|m| m.values_mut());
                values.for_each(|v| unpack(&of, v));
            }
        } else if f.is_list() {
            let values = v.as_array_mut().into_iter().flatten();
            values.for_each(|v| unpack(&of, v));
        } else {
            unpack(&of, v);
        }
    }
}
fn message(pool: &DescriptorPool, name: &str, doc: Value) -> Result<DynamicMessage> {
    let desc = pool
        .get_message_by_name(name)
        .ok_or_else(|| Fault::internal(format!("missing {name}")))?;
    DynamicMessage::deserialize(desc, doc).map_err(|e| Fault::internal(e.to_string()))
}
impl Recorder {
    pub(crate) fn message(&self, name: &str, mut doc: Value) -> Result<DynamicMessage> {
        if let Some(desc) = self.pool.get_message_by_name(name) {
            unpack(&desc, &mut doc);
        }
        message(&self.pool, name, doc)
    }
    /// [`Self::message`] as a line of the trail is sealed over it: what an
    /// `Any` holds is not read, as it was not when the lines there are were
    /// sealed, and a line is checked by the bytes it was sealed by.
    pub(crate) fn sealed(&self, name: &str, doc: Value) -> Result<DynamicMessage> {
        message(&self.pool, name, doc)
    }
    /// Clear annotations before snapshot or nested patch literals are encoded.
    fn redact(&self, msg: &mut DynamicMessage) {
        let desc = msg.descriptor().clone();
        for f in desc.fields() {
            if !msg.has_field(&f) {
                continue;
            }
            if self
                .sensitive
                .get(desc.full_name())
                .is_some_and(|s| s.contains(&f.number()))
            {
                msg.clear_field(&f);
                continue;
            }
            self.redact_value(msg.get_field_mut(&f));
        }
    }
    fn redact_value(&self, v: &mut Proto) {
        match v {
            Proto::Message(m) => self.redact(m),
            Proto::List(l) => l.iter_mut().for_each(|v| self.redact_value(v)),
            Proto::Map(m) => m.values_mut().for_each(|v| self.redact_value(v)),
            _ => {}
        }
    }
    pub(crate) fn content(
        &self,
        e: &Entity,
        request: &Value,
        before: Option<&Value>,
        after: Option<&Value>,
        audit: &mut Value,
    ) -> Result<()> {
        let level = self
            .options
            .by
            .get(&e.name)
            .copied()
            .unwrap_or(self.options.default);
        let fields: Vec<_> = e
            .fields
            .iter()
            .filter(|f| {
                if after.is_none() {
                    return false;
                }
                if before.is_none() {
                    return after
                        .and_then(|r| r.get(&f.json))
                        .is_some_and(|v| !v.is_null());
                }
                !f.version
                    && (request.get(&f.json).is_some()
                        || request.get(format!("{}Null", f.json)).is_some()
                        || before.and_then(|v| v.get(&f.json))
                            != after.and_then(|v| v.get(&f.json)))
            })
            .collect();
        audit["fields"] = json!(fields.iter().map(|f| f.number).collect::<BTreeSet<_>>());
        if level == Content::Fields || after.is_none() {
            return Ok(());
        }
        let mut msg = self.message(&e.name, after.unwrap().clone())?;
        self.redact(&mut msg);
        if level == Content::Value {
            audit["value"] = value::encoded(&msg.encode_to_vec());
        }
        let mut entries = Vec::new();
        for f in fields {
            if self
                .sensitive
                .get(&e.name)
                .is_some_and(|set| set.contains(&f.number))
            {
                continue;
            }
            if f.name == e.key {
                continue;
            }
            let fd = msg
                .descriptor()
                .get_field_by_number(f.number)
                .ok_or_else(|| Fault::internal("missing field descriptor"))?;
            let mut entry = json!({"targets":{"selectors":[{"key":{"field":{"name":f.name,"number":f.number}}}]}});
            if after.unwrap()[&f.json].is_null() {
                entry["remove"] = json!({})
            } else {
                entry["assign"] = json!({"value":literal(&msg.get_field(&fd))})
            }
            entries.push(entry);
        }
        if !entries.is_empty() {
            let doc = json!({"messageType":e.name,"delta":{"entries":entries}});
            audit["patch"] = value::encoded(&message(&PATCH, "patch.Patch", doc)?.encode_to_vec());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_an_any_holds_in_the_store_is_read_whole() {
        let pool = DescriptorPool::decode(
            include_bytes!("../../generated/storage/descriptors.binpb").as_slice(),
        )
        .unwrap();
        let schema =
            crate::secrets::Schema::new(include_str!("../../generated/storage/admission.json"))
                .unwrap();
        let of = |name: &str| pool.get_message_by_name(name).unwrap();
        let url = |name: &str| format!("type.googleapis.com/{name}");
        let read = |name: &str, mut doc: Value| {
            unpack(&of(name), &mut doc);
            message(&pool, name, doc).unwrap()
        };
        let robot = message(&pool, "app.Robot", json!({"alias":"arm"}))
            .unwrap()
            .encode_to_vec();
        // As its bytes, as its fields, and one held by one held.
        let bytes = json!({"@type":url("app.Robot"),"value":value::encoded(&robot)});
        let fields = json!({"@type":url("app.Robot"),"alias":"arm"});
        for held in [&bytes, &fields] {
            let event = read("payday.WatchEvent", json!({"method":"m","value":held}));
            let outer = json!({"@type":url("payday.WatchEvent"),"method":"m","value":held});
            let nested = read("payday.WatchEvent", json!({"previous":outer}));
            for (msg, at) in [(&event, "/value"), (&nested, "/previous/value")] {
                let v = serde_json::to_value(msg).unwrap();
                assert_eq!(v.pointer(at), Some(&fields), "{v}");
                let wire = msg.encode_to_vec();
                let none = |ty: &str| ty != url("app.Robot") && ty != url("payday.WatchEvent");
                let found = |f: &dyn Fn(&str) -> bool| {
                    schema.unknown("payday.WatchEvent", &wire, f).unwrap()
                };
                assert_eq!(found(&none), None);
                assert_eq!(found(&|ty| ty.contains("Robot")), Some(url("app.Robot")));
            }
        }
        // A well-known type has a JSON of its own, and an unknown one none.
        let mut at = json!({"value":{"@type":url("google.protobuf.Timestamp"),"value":"CAc="}});
        unpack(&of("payday.WatchEvent"), &mut at);
        assert_eq!(at["value"]["value"], "1970-01-01T00:00:07Z");
        let mut nothing = json!({"value":{"@type":url("app.Nothing"),"value":"CAc="}});
        let as_was = nothing.clone();
        unpack(&of("payday.WatchEvent"), &mut nothing);
        assert_eq!(nothing, as_was);
    }
}
