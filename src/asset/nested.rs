//! A file inside a column (payday's `asset/nested.go`): a `payday.Asset` held
//! by a message the column is, by a list of them or by a map, at any depth,
//! rather than being the column. The column is one document, written whole,
//! and every file in it is claimed as a file that is the column is, in place.
//!
//! What a column can hold is the schema's to say ([Shape]), and where in a
//! value the files are is the value's: a walk of it finds every one, a message
//! that holds itself among them, since a value ends where its type need not.
use super::refs::held_by;
use super::{Asset, Error, Held, Store, Tenant, at};
use connectrpc::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const ASSET: &str = "payday.Asset";
const TIMESTAMP: &str = "google.protobuf.Timestamp";

/// A column that holds files, and every message a value of it can hold, as
/// the generator read them off the descriptors.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Shape {
    pub column: Member,
    pub messages: BTreeMap<String, Message>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Message {
    /// The entry of a map: its key, and its value.
    #[serde(default)]
    pub map: bool,
    /// By number.
    pub fields: Vec<Member>,
}

/// A field, by what a document and protobuf JSON call it.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Member {
    pub name: String,
    pub json: String,
    pub number: u32,
    /// The descriptor's type, `STRING` for `TYPE_STRING`.
    pub kind: String,
    /// The message it is of, if it is one.
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub repeated: bool,
    #[serde(default)]
    pub oneof: Option<u32>,
}

/// Where a file is in the value of a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    /// As a refusal names it: `picture.variants[1].file`.
    pub at: String,
    /// In the value that was read, as an RFC 6901 pointer.
    pub(super) pointer: String,
}

/// The one of `v` that `tag` names: a literal of a document has one kind, and
/// a field takes one.
fn arm<'a>(v: &'a Value, tag: &str, place: &str) -> Result<&'a Value, Error> {
    v.as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get(tag))
        .ok_or_else(|| Error::invalid_field(place, &format!("expects a {tag} literal")))
}

fn items<'a>(v: &'a Value, name: &str) -> impl Iterator<Item = (usize, &'a Value)> {
    v[name].as_array().into_iter().flatten().enumerate()
}

impl Member {
    /// The literal a document writes one value of the field as.
    fn tag(&self) -> &'static str {
        match self.kind.as_str() {
            "BOOL" => "b",
            "INT32" | "SINT32" | "SFIXED32" => "i32",
            "INT64" | "SINT64" | "SFIXED64" => "i64",
            "UINT32" | "FIXED32" => "u32",
            "UINT64" | "FIXED64" => "u64",
            "FLOAT" => "f32",
            "DOUBLE" => "f64",
            "BYTES" => "x",
            "ENUM" => "e",
            _ => "s",
        }
    }
    /// The literal a document writes a map's key of this field as.
    fn key_tag(&self) -> &'static str {
        match self.kind.as_str() {
            "STRING" => "s",
            "BOOL" => "b",
            "UINT32" | "FIXED32" | "UINT64" | "FIXED64" => "u",
            _ => "i",
        }
    }
    /// Puts the keys of a map in the order files are claimed in.
    fn order(&self, a: &str, b: &str) -> std::cmp::Ordering {
        match self.key_tag() {
            "i" | "u" => a.parse::<i128>().ok().cmp(&b.parse().ok()),
            _ => a.cmp(b),
        }
    }
    /// The place of the key `k` in `place`: a string quoted, so that one with
    /// a `.` or a `]` in it is one key.
    fn keyed(&self, place: &str, k: &str) -> String {
        match self.key_tag() {
            "s" => format!("{place}[{k:?}]"),
            _ => format!("{place}[{k}]"),
        }
    }
    /// Whether `key` names this field, by everything it says of it.
    fn named(&self, key: &Value) -> bool {
        key.as_object().is_some_and(|o| {
            !o.is_empty()
                && o.iter().all(|(kind, v)| match kind.as_str() {
                    "name" => v == &self.name,
                    "jsonName" => v == &self.json,
                    "number" => v.as_u64() == Some(u64::from(self.number)),
                    _ => false,
                })
        })
    }
}

impl Shape {
    /// The shape the generator wrote.
    pub fn parse(s: &str) -> Self {
        serde_json::from_str(s).expect("the generated shape of a column")
    }

    /// Whether `v` sets the column at all: a list and a map with nothing in
    /// them are ones that were not sent.
    pub fn is_set(&self, v: &Value) -> bool {
        match v {
            Value::Null => false,
            Value::Array(a) => !a.is_empty(),
            Value::Object(o) => !(self.column.repeated && o.is_empty()),
            _ => true,
        }
    }

    /// The entry of the map `f` is, if it is one: its key and its value.
    fn entry(&self, f: &Member) -> Option<(&Member, &Member)> {
        let m = self.messages.get(&f.target).filter(|m| m.map)?;
        Some((m.fields.first()?, m.fields.get(1)?))
    }

    /// Every file `v` holds, a value of the column as protobuf JSON, in the
    /// order they are claimed: fields by number, a list by index, a map by
    /// key.
    pub fn places(&self, v: &Value) -> Vec<Place> {
        let mut out = Vec::new();
        self.walk(&self.column, v, &self.column.name, "", &mut out);
        out
    }

    fn walk(&self, f: &Member, v: &Value, place: &str, pointer: &str, out: &mut Vec<Place>) {
        if let Some((key, value)) = self.entry(f) {
            let Some(o) = v.as_object() else { return };
            let mut keys: Vec<&String> = o.keys().collect();
            keys.sort_by(|a, b| key.order(a, b));
            for k in keys {
                let step = k.replace('~', "~0").replace('/', "~1");
                let pointer = format!("{pointer}/{step}");
                self.element(value, &o[k], &key.keyed(place, k), &pointer, out);
            }
        } else if f.repeated {
            for (i, v) in v.as_array().into_iter().flatten().enumerate() {
                let (place, pointer) = (format!("{place}[{i}]"), format!("{pointer}/{i}"));
                self.element(f, v, &place, &pointer, out);
            }
        } else {
            self.element(f, v, place, pointer, out);
        }
    }

    fn element(&self, f: &Member, v: &Value, place: &str, pointer: &str, out: &mut Vec<Place>) {
        if v.is_null() {
            return;
        }
        if f.target == ASSET {
            out.push(Place {
                at: place.into(),
                pointer: pointer.into(),
            });
            return;
        }
        let Some(m) = self.messages.get(&f.target) else {
            return;
        };
        for f in &m.fields {
            if let Some(v) = v.get(&f.json) {
                let (place, pointer) = (
                    format!("{place}.{}", f.name),
                    format!("{pointer}/{}", f.json),
                );
                self.walk(f, v, &place, &pointer, out);
            }
        }
    }

    /// The value the literal `v` of a patch document writes to the column, as
    /// protobuf JSON, and the place in `v` of every file in it, in the order
    /// of [Shape::places]. A literal that is no value of the column is
    /// InvalidArgument where it is not, as the patch protocol has it: a field
    /// the message has not, one written twice, two of one `oneof`.
    pub fn read(&self, v: &Value) -> Result<(Value, Vec<Place>), Error> {
        let mut out = Vec::new();
        let value = self.literal(&self.column, v, &self.column.name, "", &mut out)?;
        Ok((value, out))
    }

    fn literal(
        &self,
        f: &Member,
        v: &Value,
        place: &str,
        pointer: &str,
        out: &mut Vec<Place>,
    ) -> Result<Value, Error> {
        if let Some((key, value)) = self.entry(f) {
            let mut entries = Vec::new();
            for (i, e) in items(arm(v, "map", place)?, "entries") {
                let k = arm(&e["key"], key.key_tag(), place)?;
                let k = k.as_str().map_or_else(|| k.to_string(), str::to_owned);
                entries.push((k, i, &e["value"]));
            }
            entries.sort_by(|a, b| key.order(&a.0, &b.0));
            let mut o = Map::new();
            for (k, i, v) in entries {
                let place = key.keyed(place, &k);
                let pointer = format!("{pointer}/map/entries/{i}/value");
                let v = self.literal_element(value, v, &place, &pointer, out)?;
                if o.insert(k, v).is_some() {
                    return Err(Error::invalid_field(&place, "is written twice"));
                }
            }
            return Ok(Value::Object(o));
        }
        if !f.repeated {
            return self.literal_element(f, v, place, pointer, out);
        }
        items(arm(v, "l", place)?, "values")
            .map(|(i, v)| {
                let pointer = format!("{pointer}/l/values/{i}");
                self.literal_element(f, v, &format!("{place}[{i}]"), &pointer, out)
            })
            .collect()
    }

    fn literal_element(
        &self,
        f: &Member,
        v: &Value,
        place: &str,
        pointer: &str,
        out: &mut Vec<Place>,
    ) -> Result<Value, Error> {
        if f.target.is_empty() {
            return arm(v, f.tag(), place).cloned();
        }
        if f.target == ASSET {
            let a = Asset::from_literal(v).map_err(|e| at(place, e))?;
            out.push(Place {
                at: place.into(),
                pointer: pointer.into(),
            });
            return Ok(a.to_json());
        }
        let content = arm(v, "m", place)?;
        if f.target == TIMESTAMP {
            return timestamp(content)
                .ok_or_else(|| Error::invalid_field(place, "is not a timestamp"));
        }
        let Some(m) = self.messages.get(&f.target) else {
            return Err(Error::new(
                ErrorCode::Unimplemented,
                format!(
                    "{place}: a document writes no {} inside a column here; set the column with a Patch",
                    f.target
                ),
            ));
        };
        let mut set = Vec::new();
        for (i, item) in items(content, "fields") {
            let n = m.fields.iter().position(|f| f.named(&item["key"]));
            let n = n.ok_or_else(|| {
                Error::invalid_field(place, &format!("has no field {}", item["key"]))
            })?;
            set.push((n, i, &item["value"]));
        }
        set.sort_by_key(|(n, i, _)| (*n, *i));
        let (mut o, mut oneofs) = (Map::new(), Vec::new());
        for (n, i, v) in set {
            let f = &m.fields[n];
            let place = format!("{place}.{}", f.name);
            if o.contains_key(&f.json) {
                return Err(Error::invalid_field(&place, "is written twice"));
            }
            if let Some(n) = f.oneof {
                if oneofs.contains(&n) {
                    let why = "is written beside another member of its oneof";
                    return Err(Error::invalid_field(&place, why));
                }
                oneofs.push(n);
            }
            let pointer = format!("{pointer}/m/fields/{i}/value");
            o.insert(f.json.clone(), self.literal(f, v, &place, &pointer, out)?);
        }
        Ok(Value::Object(o))
    }

    /// What the rows refer to in `stored`, a value of the column: a [Held] for
    /// every place in it that holds a file, two places of one file being two.
    pub fn held(&self, stored: &Value) -> Vec<Held> {
        self.places(stored)
            .iter()
            .filter_map(|p| held_by(stored.pointer(&p.pointer)?))
            .collect()
    }
}

/// A `google.protobuf.Timestamp` a document writes, as protobuf JSON.
fn timestamp(content: &Value) -> Option<Value> {
    let (mut seconds, mut nanos) = (0i64, 0i64);
    for (_, f) in items(content, "fields") {
        let (k, v) = (&f["key"], &f["value"]);
        if k["number"] == 1 || k["name"] == "seconds" {
            let v = v.get("i64")?;
            seconds = v.as_i64().or_else(|| v.as_str()?.parse().ok())?;
        } else if k["number"] == 2 || k["name"] == "nanos" {
            nanos = v.get("i32")?.as_i64()?;
        } else {
            return None;
        }
    }
    // Year 1 to year 9999, all a timestamp may say.
    if !(-62_135_596_800..=253_402_300_799).contains(&seconds)
        || !(0..1_000_000_000).contains(&nanos)
    {
        return None;
    }
    // Howard Hinnant's civil_from_days.
    let (days, s) = (
        seconds.div_euclid(86400) + 719_468,
        seconds.rem_euclid(86400),
    );
    let (era, doe) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    Some(json!(format!(
        "{year:04}-{month:02}-{:02}T{:02}:{:02}:{:02}.{nanos:09}Z",
        doy - (153 * mp + 2) / 5 + 1,
        s / 3600,
        s / 60 % 60,
        s % 60
    )))
}

impl Store {
    /// Puts what [Store::claim] answers of each file at `places` of `v` in its
    /// place, `read` and `write` being how `v` holds one. A refusal is at the
    /// file's place, and is of the first: nothing after it is claimed.
    pub(super) async fn claim_at(
        &self,
        tenant: &Tenant,
        v: &mut Value,
        places: &[Place],
        read: fn(&Value) -> Result<Asset, Error>,
        write: fn(&Asset) -> Value,
    ) -> Result<(), Error> {
        for p in places {
            let file = v
                .pointer_mut(&p.pointer)
                .expect("a place is of the value it was read from");
            let claimed = async {
                let a = read(file)?;
                self.claim(tenant, Some(&a)).await
            };
            let claimed = claimed.await.map_err(|e| at(&p.at, e))?;
            *file = write(&claimed.expect("a claim of a file is a file"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::gate::{Field, claim, refuse_tenant_files};
    use super::super::tests::{digest_of, new_store, new_tenant, reference, upload};
    use super::super::{Column, Options, claim_patch_in};
    use super::*;
    use connectrpc::ConnectError;
    use flob::MemStores;
    use std::sync::{Arc, LazyLock};

    /// payday's `shelfEntity`: a doc with a file and pages with one each, which
    /// here holds itself, two members of a oneof and a time as well.
    fn shape(column: Value) -> Shape {
        serde_json::from_value(json!({"column":column,"messages":{
            "x.Doc":{"fields":[
                {"name":"title","json":"title","number":1,"kind":"STRING"},
                {"name":"cover_file","json":"coverFile","number":2,"kind":"MESSAGE","target":ASSET},
                {"name":"pages","json":"pages","number":3,"kind":"MESSAGE","target":"x.Page","repeated":true},
                {"name":"inner","json":"inner","number":4,"kind":"MESSAGE","target":"x.Doc"},
                {"name":"made","json":"made","number":5,"kind":"MESSAGE","target":TIMESTAMP},
                {"name":"a","json":"a","number":6,"kind":"INT64","oneof":0},
                {"name":"b","json":"b","number":7,"kind":"BOOL","oneof":0},
                {"name":"any","json":"any","number":8,"kind":"MESSAGE","target":"google.protobuf.Any"},
            ]},
            "x.Page":{"fields":[{"name":"file","json":"file","number":1,"kind":"MESSAGE","target":ASSET}]},
            "x.NamedEntry":{"map":true,"fields":[
                {"name":"key","json":"key","number":1,"kind":"INT32"},
                {"name":"value","json":"value","number":2,"kind":"MESSAGE","target":"x.Doc"}]},
            "x.SheetsEntry":{"map":true,"fields":[
                {"name":"key","json":"key","number":1,"kind":"STRING"},
                {"name":"value","json":"value","number":2,"kind":"MESSAGE","target":ASSET}]},
        }}))
        .unwrap()
    }
    static DOC: LazyLock<Shape> = LazyLock::new(|| {
        shape(json!({"name":"doc","json":"doc","number":3,"kind":"MESSAGE","target":"x.Doc"}))
    });
    static FILES: LazyLock<Shape> = LazyLock::new(|| {
        shape(
            json!({"name":"files","json":"files","number":4,"kind":"MESSAGE","target":ASSET,"repeated":true}),
        )
    });
    static NAMED: LazyLock<Shape> = LazyLock::new(|| {
        shape(
            json!({"name":"named","json":"named","number":5,"kind":"MESSAGE","target":"x.NamedEntry","repeated":true}),
        )
    });
    static SHEETS: LazyLock<Shape> = LazyLock::new(|| {
        shape(
            json!({"name":"sheets","json":"sheets","number":6,"kind":"MESSAGE","target":"x.SheetsEntry","repeated":true}),
        )
    });
    const FIELDS: &[Field] = &[
        Field {
            name: "doc",
            json: "doc",
            number: 3,
            immutable: false,
            holds: Some(|| &DOC),
        },
        Field {
            name: "files",
            json: "files",
            number: 4,
            immutable: false,
            holds: Some(|| &FILES),
        },
    ];

    fn column(shape: &Shape) -> Column {
        let of = |s: &str| -> &'static str { s.to_owned().leak() };
        Column {
            name: of(&shape.column.name),
            json: of(&shape.column.json),
            number: shape.column.number,
        }
    }
    fn msg(fields: Vec<(&str, Value)>) -> Value {
        let fields: Vec<_> = fields
            .into_iter()
            .map(|(k, v)| json!({"key":{"name":k},"value":v}))
            .collect();
        json!({"m":{"fields":fields}})
    }
    fn file(digest: &str) -> Value {
        let url = json!({"s":"https://elsewhere.example/x"});
        msg(vec![(
            "ref",
            msg(vec![("digest", json!({"s":digest})), ("url", url)]),
        )])
    }
    fn on(name: &str, op: &str, v: Value) -> Value {
        json!({"targets":{"selectors":[{"key":{"field":{"name":name}}}]},op:v})
    }
    fn set(name: &str, v: Value) -> Value {
        on(name, "assign", json!({"value":v}))
    }
    fn at_of(places: &[Place]) -> Vec<&str> {
        places.iter().map(|p| p.at.as_str()).collect()
    }

    #[test]
    fn a_walk_finds_every_file_in_order() {
        let f = |d: &str| json!({"ref":{"digest":d}});
        let doc = json!({"title":"x","pages":[{"file":f("2")},{},{"file":f("3")}],
            "coverFile":f("1"),"inner":{"inner":{"coverFile":f("4")}},"any":{"@type":"x","coverFile":f("no")}});
        let places = DOC.places(&doc);
        assert_eq!(
            at_of(&places),
            [
                "doc.cover_file",
                "doc.pages[0].file",
                "doc.pages[2].file",
                "doc.inner.inner.cover_file"
            ]
        );
        for (i, p) in places.iter().enumerate() {
            assert_eq!(doc.pointer(&p.pointer).unwrap(), &f(&(i + 1).to_string()));
        }
        // A key by its number, and one with what a path or a pointer means by itself.
        let named =
            json!({"10":{"coverFile":f("1")},"9":{"coverFile":f("1")},"-1":{"coverFile":f("1")}});
        assert_eq!(
            at_of(&NAMED.places(&named)),
            [
                "named[-1].cover_file",
                "named[9].cover_file",
                "named[10].cover_file"
            ]
        );
        let sheets = json!({"a/b~c\"]":f("1")});
        let places = SHEETS.places(&sheets);
        assert_eq!(at_of(&places), [r#"sheets["a/b~c\"]"]"#]);
        assert_eq!(sheets.pointer(&places[0].pointer), Some(&f("1")));
    }

    #[test]
    fn a_literal_is_read_as_the_json_of_the_column() {
        let time = msg(vec![
            ("seconds", json!({"i64":"-1"})),
            ("nanos", json!({"i32":5})),
        ]);
        let literal = msg(vec![
            (
                "pages",
                json!({"l":{"values":[msg(vec![("file", file("2"))])]}}),
            ),
            ("made", time),
            ("cover_file", file("1")),
            ("a", json!({"i64":"7"})),
        ]);
        let (v, places) = DOC.read(&literal).unwrap();
        assert_eq!(at_of(&places), ["doc.cover_file", "doc.pages[0].file"]);
        assert_eq!(at_of(&DOC.places(&v)), at_of(&places));
        assert_eq!(v["made"], "1969-12-31T23:59:59.000000005Z");
        assert_eq!(v["a"], "7");
        for (i, p) in places.iter().enumerate() {
            let a = Asset::from_literal(literal.pointer(&p.pointer).unwrap()).unwrap();
            assert_eq!(a.reference().unwrap().digest, (i + 1).to_string());
        }

        let title = |v| ("title", v);
        for (why, v, want) in [
            ("not a message", json!({"s":"x"}), "doc"),
            (
                "another kind",
                msg(vec![title(json!({"u32":1}))]),
                "doc.title",
            ),
            (
                "no such field",
                msg(vec![("nope", json!({"s":"x"}))]),
                "doc",
            ),
            (
                "twice",
                msg(vec![("cover_file", file("1")), ("cover_file", file("2"))]),
                "doc.cover_file",
            ),
            (
                "two of a oneof",
                msg(vec![("a", json!({"i64":1})), ("b", json!({"b":true}))]),
                "doc.b",
            ),
        ] {
            let err = DOC.read(&v).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidArgument, "{why}");
            assert_eq!(err.violations[0].field, want, "{why}");
        }
        let err = DOC.read(&msg(vec![("any", msg(vec![]))])).unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
    }

    /// payday's `TestClaimPatch` of a column that holds files
    /// (`asset/nested_test.go`).
    #[tokio::test]
    async fn a_document_writes_the_column_whole() {
        let s = new_store(Arc::new(MemStores::new()), Options::default());
        let t = new_tenant();
        let (one, two) = (upload(&s, &t, b"one").await, upload(&s, &t, b"two").await);
        let claim = async |shape: &Shape, entries: Vec<Value>| {
            let doc = json!({"delta":{"entries":entries}});
            claim_patch_in(&s, &doc, column(shape), shape, || async { Ok(t) }).await
        };
        let list = |v: Vec<Value>| json!({"l":{"values":v}});

        let name = set("name", json!({"s":"x"}));
        let doc = msg(vec![
            ("pages", list(vec![msg(vec![("file", file(&two))])])),
            ("cover_file", file(&one)),
        ]);
        let out = claim(&DOC, vec![name.clone(), set("doc", doc)])
            .await
            .unwrap()
            .unwrap();
        assert!(!out.to_string().contains("elsewhere"));
        assert_eq!(out["delta"]["entries"][0], name);
        let (v, _) = DOC
            .read(&out["delta"]["entries"][1]["assign"]["value"])
            .unwrap();
        assert_eq!(v["coverFile"]["ref"]["url"], s.url(&t, &one));
        assert_eq!(v["pages"][0]["file"]["ref"]["url"], s.url(&t, &two));
        assert_eq!(v["pages"][0]["file"]["ref"]["size"], "3");

        let never = digest_of(b"never");
        let err = claim(
            &FILES,
            vec![set("files", list(vec![file(&one), file(&never)]))],
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
        assert_eq!(err.violations[0].field, "files[1].ref.digest");

        // Nothing to claim, and nothing written.
        for entries in [
            vec![name.clone()],
            vec![on("doc", "remove", json!({}))],
            vec![set("doc", msg(vec![("title", json!({"s":"x"}))]))],
            vec![on("doc", "test", json!({"exists":true}))],
        ] {
            assert!(
                claim(&DOC, entries.clone()).await.unwrap().is_none(),
                "{entries:?}"
            );
        }

        let inside = |target: Value, op: &str, v: Value| json!({"path":{"segments":[{"field":{"number":4}}]},"targets":{"selectors":[target]},op:v});
        let whole = set("files", list(vec![file(&one)]));
        let mut beside = whole.clone();
        let key = json!({"key":{"field":{"name":"name"}}});
        beside["targets"]["selectors"]
            .as_array_mut()
            .unwrap()
            .push(key);
        for entries in [
            vec![inside(
                json!({"key":{"index":0}}),
                "assign",
                json!({"value":file(&one)}),
            )],
            vec![inside(json!({"key":{"index":0}}), "remove", json!({}))],
            vec![inside(
                json!({"append":{}}),
                "insert",
                json!({"value":msg(vec![])}),
            )],
            vec![
                json!({"path":{"segments":[{"field":{"jsonName":"files"}}]},"container":{},"remove":{}}),
            ],
            vec![on("files", "nest", json!({"delta":{"entries":[]}}))],
            vec![on("files", "insert", json!({"value":list(vec![])}))],
            vec![whole.clone(), whole.clone()],
            vec![whole, on("files", "remove", json!({}))],
            vec![beside],
        ] {
            let err = claim(&FILES, entries.clone()).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::Unimplemented, "{entries:?}");
            assert!(err.message.contains("set the whole field"), "{err}");
        }
    }

    #[tokio::test]
    async fn the_gate_claims_what_a_request_holds_and_asks_nothing_otherwise() {
        let s = new_store(Arc::new(MemStores::new()), Options::default());
        let t = new_tenant();
        let d = upload(&s, &t, b"one").await;
        let forged = json!({"ref":{"digest":d,"url":"https://elsewhere.example/x"},"name":"n"});
        let request =
            json!({"items":[{},{"doc":{"title":"kept","coverFile":forged},"files":[forged]}]});
        let out = claim(Some(&s), "AddMany", FIELDS, &request, |_| async { Ok(t) })
            .await
            .unwrap()
            .unwrap();
        let item = &out["items"][1];
        assert_eq!(item["doc"]["title"], "kept");
        for a in [&item["doc"]["coverFile"], &item["files"][0]] {
            assert_eq!(a["ref"]["url"], s.url(&t, &d));
            assert_eq!(a["name"], "n");
        }

        // No file, no store and no tenant are asked; cleared is not claimed.
        let nobody = |_| async { Err(ConnectError::internal("asked")) };
        for (method, request) in [
            ("Add", json!({"doc":{"title":"x"},"files":[]})),
            ("Patch", json!({"doc":{"coverFile":forged},"docNull":true})),
        ] {
            let out = claim(None, method, FIELDS, &request, nobody).await.unwrap();
            assert!(out.is_none(), "{method}");
        }

        assert!(refuse_tenant_files("Add", FIELDS, &json!({"files":[]})).is_none());
        assert!(refuse_tenant_files("Add", FIELDS, &json!({"doc":{}})).is_some());
    }

    #[test]
    fn a_row_refers_to_a_file_for_each_place_it_is_in() {
        let (t, d) = (new_tenant(), digest_of(b"one"));
        let id = crate::format_id(&t).unwrap();
        let mut a = reference(&d, 0).to_json();
        let unread = json!({"coverFile":a});
        a["ref"]["url"] = json!(format!("/files/{id}/{d}"));
        let doc =
            json!({"coverFile":a,"pages":[{"file":a},{"file":{"embedded":"eA=="}}],"inner":unread});
        let tenants: Vec<_> = DOC.held(&doc).into_iter().map(|h| h.tenant).collect();
        assert_eq!(tenants, [Some(t), Some(t), None]);
    }
}
