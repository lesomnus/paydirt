//! What a `google.protobuf.Any` holds, in JSON. It has two forms here:
//!
//! - **On the wire** it is protojson's: the message's own fields beside
//!   `@type`, or its JSON under `value` where it is a well-known type. A page
//!   on Connect's JSON reads and sends this one, and it needs the message's
//!   type: [`Types`] is what an app registers once, `storage::register_types`.
//! - **In the store** it is `{"@type", "value"}`, the message's bytes in
//!   base64. The store knows no message, and keeps what it is handed: rows
//!   were written so before there was a registry, and are read so still.
//!
//! What a message is on its way to the store or from it is said by the
//! caller: [`to_value`] and [`from_value`] here in place of `serde_json`'s.
//! Everything else is the wire's.
use buffa::type_registry::{
    JsonAnyEntry, TypeRegistry, any_from_json, any_to_json, set_type_registry,
};
use buffa::{Message, MessageName};
use buffa_types::google::protobuf as wkt;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::cell::Cell;

thread_local! {
    static STORED: Cell<bool> = const { Cell::new(false) };
}

/// `f`, in which every `Any` is written and read in the store's form.
pub fn stored<T>(f: impl FnOnce() -> T) -> T {
    struct Back(bool);
    impl Drop for Back {
        fn drop(&mut self) {
            STORED.set(self.0);
        }
    }
    let _back = Back(STORED.replace(true));
    f()
}

/// `v` as the JSON the store is handed.
pub fn to_value(v: &impl Serialize) -> serde_json::Result<Value> {
    stored(|| serde_json::to_value(v))
}

/// A message of the JSON the store answered.
pub fn from_value<T: DeserializeOwned>(v: Value) -> serde_json::Result<T> {
    stored(|| serde_json::from_value(v))
}

/// The message `held` is, which is an `Any` in either form less its `@type`.
/// A `value` that is no field of the message is its bytes.
pub fn payload<M: Message + Serialize + DeserializeOwned>(held: Value) -> Result<M, String> {
    let bytes = held
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("value"))
        .filter(|v| v.is_string())
        .cloned();
    let read: M = serde_json::from_value(held).map_err(|e| e.to_string())?;
    let Some(bytes) = bytes else { return Ok(read) };
    if serde_json::to_value(&read).is_ok_and(|v| v.get("value").is_some()) {
        return Ok(read);
    }
    M::decode_from_slice(&unbase64(bytes)?).map_err(|e| e.to_string())
}

/// Whether `url` names no message this process was told of. None is said to be
/// unknown before any was told.
pub fn unknown(url: &str) -> bool {
    buffa::any_registry::with_any_registry(|r| r.is_some_and(|r| r.lookup(url).is_none()))
}

/// The messages an `Any` may hold, the well-known ones among them.
pub struct Types(TypeRegistry);

impl Default for Types {
    fn default() -> Self {
        let mut types = Self(TypeRegistry::new());
        types.known::<wkt::Duration>();
        types.known::<wkt::Timestamp>();
        types.known::<wkt::FieldMask>();
        types.known::<wkt::Value>();
        types.known::<wkt::Struct>();
        types.known::<wkt::ListValue>();
        types.known::<wkt::BoolValue>();
        types.known::<wkt::Int32Value>();
        types.known::<wkt::UInt32Value>();
        types.known::<wkt::Int64Value>();
        types.known::<wkt::UInt64Value>();
        types.known::<wkt::FloatValue>();
        types.known::<wkt::DoubleValue>();
        types.known::<wkt::StringValue>();
        types.known::<wkt::BytesValue>();
        types.known::<wkt::Any>();
        types.message::<wkt::Empty>()
    }
}

impl Types {
    /// A message of the app's schema, or of payday's.
    pub fn message<M: Message + MessageName + Serialize + DeserializeOwned>(mut self) -> Self {
        // A type said bare, with no host before it, is a type all the same.
        for type_url in [M::TYPE_URL, M::FULL_NAME] {
            self.0.register_json_any(JsonAnyEntry {
                type_url,
                to_json: |bytes| {
                    if STORED.get() {
                        return Ok(Value::Object(Map::from_iter([(
                            "value".to_owned(),
                            base64(bytes)?,
                        )])));
                    }
                    any_to_json::<M>(bytes)
                },
                from_json: |v| {
                    if !STORED.get() {
                        return any_from_json::<M>(v);
                    }
                    match v.get("value").filter(|b| b.is_string()) {
                        Some(b) if v.as_object().is_some_and(|o| o.len() == 1) => {
                            unbase64(b.clone())
                        }
                        // Its fields, as an operator hands a row to the store.
                        _ => any_from_json::<M>(v),
                    }
                },
                is_wkt: false,
            });
        }
        self
    }

    /// A message with a JSON of its own, which is under `value` in both forms.
    fn known<M: Message + MessageName + Serialize + DeserializeOwned>(&mut self) {
        self.0.register_json_any(JsonAnyEntry {
            type_url: M::TYPE_URL,
            to_json: |bytes| {
                if STORED.get() {
                    base64(bytes)
                } else {
                    any_to_json::<M>(bytes)
                }
            },
            from_json: |v| {
                if STORED.get() {
                    unbase64(v)
                } else {
                    any_from_json::<M>(v)
                }
            },
            is_wkt: true,
        });
    }

    /// Makes these the types every `Any` of this process is written and read
    /// by. The one before is kept for whoever reads it, so once is enough.
    pub fn register(self) {
        set_type_registry(self.0);
    }
}

fn base64(bytes: &[u8]) -> Result<Value, String> {
    buffa::json_helpers::bytes::serialize(bytes, serde_json::value::Serializer)
        .map_err(|e| e.to_string())
}

fn unbase64(v: Value) -> Result<Vec<u8>, String> {
    if v.is_null() {
        return Ok(Vec::new());
    }
    buffa::json_helpers::bytes::deserialize(v).map_err(|e: serde_json::Error| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // `Empty` has no field; the rest of what a message of an app's is held to
    // is asked of a generated app (web/generated-json.mjs).
    #[test]
    fn an_any_has_a_form_on_the_wire_and_one_in_the_store() {
        let at = wkt::Timestamp {
            seconds: 7,
            ..Default::default()
        };
        let url = <wkt::Timestamp as MessageName>::TYPE_URL;
        let any = wkt::Any::pack(&at, url);
        let bytes = json!({"@type":url,"value":"CAc="});
        // As it was written before anything was registered.
        assert_eq!(serde_json::to_value(&any).unwrap(), bytes);
        assert!(!unknown("type.googleapis.com/app.Nothing"));

        Types::default().register();
        assert!(!unknown(url));
        assert!(unknown("type.googleapis.com/app.Nothing"));
        let wire = json!({"@type":url,"value":"1970-01-01T00:00:07Z"});
        assert_eq!(serde_json::to_value(&any).unwrap(), wire);
        assert_eq!(to_value(&any).unwrap(), bytes);
        assert_eq!(serde_json::from_value::<wkt::Any>(wire).unwrap(), any);
        assert_eq!(from_value::<wkt::Any>(bytes).unwrap(), any);

        // One in one: in the store its bytes are the whole of it.
        let nested = wkt::Any::pack(&any, <wkt::Any as MessageName>::TYPE_URL);
        for v in [
            from_value::<wkt::Any>(to_value(&nested).unwrap()).unwrap(),
            serde_json::from_value(serde_json::to_value(&nested).unwrap()).unwrap(),
        ] {
            assert_eq!(v, nested);
        }

        let empty = <wkt::Empty as MessageName>::TYPE_URL;
        let any = wkt::Any::pack(&wkt::Empty::default(), empty);
        assert_eq!(serde_json::to_value(&any).unwrap(), json!({"@type":empty}));
        assert_eq!(to_value(&any).unwrap(), json!({"@type":empty,"value":""}));
        // A failure leaves the thread as it was.
        assert!(from_value::<wkt::Any>(json!({"@type":url,"value":"~"})).is_err());
        assert!(!STORED.get());
    }
}
