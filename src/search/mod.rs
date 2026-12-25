//! What a search matches, as payday's `search` package says it
//! (docs/guide/search.md §1–§4): text folded the same way on both sides, a
//! query matched by its mode to a degree, and the lines a row is found by,
//! read off it by the table `paydirt gen` writes for the entities that declare
//! `(payday.entity).search`; what an engine is handed and answers (§5), the
//! queue its index is kept from (§12), and, with the `search-index` feature,
//! the loop that keeps it (§13–§14), an engine in memory for tests, and the
//! cases any engine is put through; with `search-opensearch`, the engine on an
//! OpenSearch cluster (§15).
use base64::Engine as _;
#[cfg(all(feature = "search-index", not(target_arch = "wasm32")))]
pub mod contract;
mod engine;
pub use engine::*;
#[cfg(all(feature = "search-index", not(target_arch = "wasm32")))]
mod index;
#[cfg(all(feature = "search-index", not(target_arch = "wasm32")))]
pub use index::*;
#[cfg(all(feature = "search-index", not(target_arch = "wasm32")))]
pub mod memory;
#[cfg(all(feature = "search-opensearch", not(target_arch = "wasm32")))]
pub mod opensearch;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use unicode_normalization::UnicodeNormalization;

/// What a row's text and a query are both made into before they are
/// compared: NFKC, then lower case a letter at a time.
///
/// A letter at a time is payday's simple mapping: `char::to_lowercase` is the
/// full one, which differs from it only for U+0130, whose full mapping is two
/// letters and whose simple one is the first of them.
pub fn fold(s: &str) -> String {
    s.nfkc()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect()
}

/// How a query is matched against a line's text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// What an engine does best; with no engine, as `Contains`.
    Unspecified,
    Exact,
    Prefix,
    Contains,
}

/// How well a line matched: a better degree ranks a row above a worse one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Degree {
    Missed,
    Contained,
    Prefixed,
    Equal,
}

/// How `query`, folded, matches `text`, folded, in `mode`.
///
/// An empty query matches nothing. A query of one letter matches only at the
/// start of a text: inside one, it is in nearly every row.
pub fn degree(mode: Mode, text: &str, query: &str) -> Degree {
    if query.is_empty() {
        Degree::Missed
    } else if text == query {
        Degree::Equal
    } else if mode == Mode::Exact {
        Degree::Missed
    } else if text.starts_with(query) {
        Degree::Prefixed
    } else if mode == Mode::Prefix || query.chars().count() < 2 {
        Degree::Missed
    } else if text.contains(query) {
        Degree::Contained
    } else {
        Degree::Missed
    }
}

/// The field number of a row's key, whose line holds its identifier.
pub const ID_FIELD: i32 = 1;

/// How many letters of an identifier a query must have before it is compared
/// with one: fewer are digits a person typed for something else.
pub const MIN_ID_QUERY: usize = 8;

/// An identifier as its line holds it: 32 hex digits and no dashes.
pub fn id(id: &[u8; 16]) -> String {
    hex::encode(id)
}

/// A folded query as it is compared with an identifier: dashes and
/// whitespace taken out, so the way a person writes one finds it.
pub fn id_query(folded: &str) -> String {
    folded
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .collect()
}

/// One value a row is found by: a field's, folded, and for a map the value
/// under `key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Line {
    pub field: i32,
    pub key: String,
    pub text: String,
}

impl Line {
    /// How `query`, folded, matches this line in `mode`. The key's line is
    /// compared with the query's identifier letters, and with none shorter
    /// than [`MIN_ID_QUERY`].
    pub fn degree(&self, mode: Mode, query: &str) -> Degree {
        if self.field != ID_FIELD {
            return degree(mode, &self.text, query);
        }
        let query = id_query(query);
        if query.chars().count() < MIN_ID_QUERY {
            return Degree::Missed;
        }
        degree(mode, &self.text, &query)
    }
}

/// An entity a search finds: one entry of the table `paydirt gen` writes.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Name {
    /// The type an engine knows it as: its message's name in snake case.
    #[serde(rename = "type")]
    pub kind: String,
    /// The full name of its message.
    pub entity: String,
    pub domain: u8,
    /// How a document's tenant is found: `self`, `none`, `column N`,
    /// `stamp N via P` or `via P`, each step of P `number>domain`.
    pub tenant: String,
    /// The fields it declared, in the order declared.
    pub fields: Vec<Field>,
    /// Its List, as the full method; empty where it has none.
    #[serde(default)]
    pub list: String,
    /// Whether its List takes a filter by `ref`.
    #[serde(default)]
    pub list_by_ref: bool,
    /// How many filters one List request may carry.
    #[serde(default)]
    pub list_filters: u32,
    /// The most rows one page of its List answers.
    #[serde(default)]
    pub list_page: u32,
    /// Its Get, as the full method; empty where it has none.
    #[serde(default)]
    pub get: String,
}

/// A field a search matches.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Field {
    pub number: i32,
    /// Its name, as the declaration and a request say it.
    pub name: String,
    /// Its name in a message's JSON, which a row is read by.
    pub json: String,
    /// A `map<string, string>`, matched entry by entry under each key.
    #[serde(default)]
    pub map: bool,
    /// The row's key, matched as its hex digits.
    #[serde(default)]
    pub id: bool,
}

impl Name {
    /// The lines of `row`, a message of this entity in its JSON form: a line
    /// for each value of a declared field, in the order declared, a map's
    /// entries in the order of their keys, and none for an empty value.
    pub fn lines(&self, row: &Value) -> Result<Vec<Line>, String> {
        let mut out = Vec::new();
        for f in &self.fields {
            let value = &row[f.json.as_str()];
            if value.is_null() {
                continue;
            }
            let wrong = || {
                format!(
                    "search: {}: {} is not the shape the table says",
                    self.entity, f.name
                )
            };
            if f.id {
                let text = value.as_str().ok_or_else(wrong)?;
                if text.is_empty() {
                    continue;
                }
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .ok()
                    .and_then(|b| <[u8; 16]>::try_from(b).ok())
                    .ok_or_else(wrong)?;
                out.push(Line {
                    field: f.number,
                    key: String::new(),
                    text: id(&bytes),
                });
            } else if f.map {
                let entries = value.as_object().ok_or_else(wrong)?;
                let mut keys: Vec<_> = entries.keys().collect();
                keys.sort();
                for k in keys {
                    let text = fold(entries[k].as_str().ok_or_else(wrong)?);
                    if !text.is_empty() {
                        out.push(Line {
                            field: f.number,
                            key: k.clone(),
                            text,
                        });
                    }
                }
            } else {
                let text = fold(value.as_str().ok_or_else(wrong)?);
                if !text.is_empty() {
                    out.push(Line {
                        field: f.number,
                        key: String::new(),
                        text,
                    });
                }
            }
        }
        Ok(out)
    }
}

/// The table of what a search finds, by type and by entity.
#[derive(Clone, Debug, Default)]
pub struct Names {
    by: BTreeMap<String, Name>,
    entities: BTreeMap<String, String>,
}

impl Names {
    pub fn new(names: impl IntoIterator<Item = Name>) -> Self {
        let mut out = Self::default();
        for n in names {
            out.entities.insert(n.entity.clone(), n.kind.clone());
            out.by.insert(n.kind.clone(), n);
        }
        out
    }

    /// Reads the table `paydirt gen` writes, `generated/storage/search.json`.
    pub fn parse(json: &str) -> Result<Self, String> {
        let names: Vec<Name> = serde_json::from_str(json).map_err(|e| e.to_string())?;
        Ok(Self::new(names))
    }

    /// The types, in order.
    pub fn types(&self) -> impl Iterator<Item = &Name> {
        self.by.values()
    }

    pub fn is_empty(&self) -> bool {
        self.by.is_empty()
    }

    pub fn len(&self) -> usize {
        self.by.len()
    }

    pub fn of(&self, kind: &str) -> Option<&Name> {
        self.by.get(kind)
    }

    /// The entry of the entity whose message is named `full`.
    pub fn entity(&self, full: &str) -> Option<&Name> {
        self.by.get(self.entities.get(full)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn folds_as_a_person_types() {
        // Full-width letters are the half-width ones.
        assert_eq!(fold("ＡＲＭ－０１"), "arm-01");
        // Hangul a Mac stored decomposed is the composed one.
        assert_eq!(fold("\u{1112}\u{1161}\u{11ab}"), "한");
        // One letter for one letter: U+0130 is `i`, and a final sigma is a sigma.
        assert_eq!(fold("\u{130}"), "i");
        assert_eq!(fold("ΟΔΟΣ"), "οδοσ");
    }

    #[test]
    fn matches_by_mode() {
        use Degree::*;
        use Mode::*;
        assert_eq!(degree(Unspecified, "arm-01", "arm-01"), Equal);
        assert_eq!(degree(Exact, "arm-01", "arm"), Missed);
        assert_eq!(degree(Prefix, "arm-01", "arm"), Prefixed);
        assert_eq!(degree(Prefix, "arm-01", "m-0"), Missed);
        assert_eq!(degree(Contains, "arm-01", "m-0"), Contained);
        assert_eq!(degree(Unspecified, "arm-01", "m-0"), Contained);
        // One letter only at the start, and nothing for nothing.
        assert_eq!(degree(Contains, "arm-01", "a"), Prefixed);
        assert_eq!(degree(Contains, "arm-01", "r"), Missed);
        assert_eq!(degree(Contains, "arm-01", ""), Missed);
        assert_eq!(degree(Exact, "", ""), Missed);
    }

    /// payday's TestFoldJoinsWhatTheNormalFormDoes, pair by pair.
    #[test]
    fn fold_joins_what_the_normal_form_does() {
        let decomposed = "\u{1112}\u{116c}\u{110b}\u{1174}\u{1109}\u{1175}\u{11af}";
        for (name, a, b, same) in [
            ("full-width", "ＡＢＣ", "abc", true),
            ("half-width katakana", "ｶﾒﾗ", "カメラ", true),
            ("half-width voiced katakana", "ｶﾞﾗｽ", "ガラス", true),
            ("Hangul in NFD and NFC", decomposed, "회의실", true),
            ("upper case beyond ASCII", "ÉCOLE", "école", true),
            ("a circled digit", "①", "1", true),
            ("a ligature", "\u{fb01}le", "file", true),
            ("a capital sharp s", "ẞ", "ß", true),
            (
                "a capital sigma is the medial one",
                "ΣΟΦΙΑΣ",
                "σοφιασ",
                true,
            ),
            ("ASCII I", "I", "i", true),
            ("hiragana and katakana", "ひらがな", "ヒラガナ", false),
            ("simplified and traditional Chinese", "说话", "說話", false),
            ("sharp s and ss", "ß", "ss", false),
            ("the final sigma", "ΣΟΦΙΑΣ", "σοφιας", false),
            ("the dotless i", "ı", "i", false),
            ("Turkish upper case", "ILIK", "ılık", false),
            ("the dotted capital I", "\u{130}", "i", true),
        ] {
            assert_ne!(a, b, "{name}: they are two to begin with");
            let (a, b) = (fold(a), fold(b));
            assert_eq!(a == b, same, "{name}: {a:?} and {b:?}");
            // Folded once is folded.
            assert_eq!((fold(&a), fold(&b)), (a, b), "{name}");
        }
        for (s, want) in [("\u{130}", "i"), ("ILIK", "ilik"), ("ı", "ı"), ("ß", "ß")] {
            assert_eq!(fold(s), want);
        }
    }

    /// payday's TestMatchCountsLetters: a Hangul syllable, of three bytes, is
    /// one letter, matched at the start alone, and two are found anywhere.
    #[test]
    fn a_letter_is_a_character_and_not_a_byte() {
        use Degree::*;
        for (query, want) in [
            ("회", Prefixed),
            ("의", Missed),
            ("자", Missed),
            ("의자", Contained),
            ("회의", Prefixed),
            ("회의실의자", Equal),
        ] {
            for mode in [Mode::Contains, Mode::Unspecified] {
                assert_eq!(degree(mode, "회의실의자", query), want, "{query} {mode:?}");
            }
        }
    }

    /// payday's TestMatchNeverMatchesAnEmptyQuery.
    #[test]
    fn an_empty_query_matches_nothing() {
        for mode in [Mode::Unspecified, Mode::Exact, Mode::Prefix, Mode::Contains] {
            for text in ["", "abc"] {
                assert_eq!(degree(mode, text, ""), Degree::Missed, "{mode:?} {text:?}");
            }
        }
    }

    #[test]
    fn an_identifier_is_compared_with_eight_letters_or_more() {
        let line = Line {
            field: ID_FIELD,
            key: String::new(),
            text: "0193a4c1d2e37f00a1b2c3d4e5f60718".into(),
        };
        assert_eq!(line.degree(Mode::Unspecified, "0193a4c1"), Degree::Prefixed);
        assert_eq!(
            line.degree(Mode::Unspecified, "0193-a4c1"),
            Degree::Prefixed
        );
        assert_eq!(
            line.degree(Mode::Unspecified, "e5f60718"),
            Degree::Contained
        );
        assert_eq!(line.degree(Mode::Unspecified, "0193a4c"), Degree::Missed);
        let other = Line {
            field: 4,
            ..line.clone()
        };
        assert_eq!(other.degree(Mode::Unspecified, "0193"), Degree::Prefixed);
    }

    #[test]
    fn lines_of_a_row() {
        let names = Names::parse(
            r#"[{"type":"robot","entity":"app.Robot","domain":7,"tenant":"via 2>1",
                "fields":[{"number":1,"name":"id","json":"id","id":true},
                          {"number":4,"name":"alias","json":"alias"},
                          {"number":9,"name":"labels","json":"labels","map":true}],
                "list":"/app.RobotService/List","listByRef":true,"listFilters":32,"listPage":100,
                "get":"/app.RobotService/Get"}]"#,
        )
        .unwrap();
        let robot = names.entity("app.Robot").unwrap();
        assert_eq!(names.of("robot"), Some(robot));
        let id = [1u8; 16];
        let row = json!({
            "id": base64::engine::general_purpose::STANDARD.encode(id),
            "alias": "ＡＲＭ",
            "labels": {"z": "Last", "a": "First", "e": ""},
        });
        let lines = robot.lines(&row).unwrap();
        let text: Vec<_> = lines
            .iter()
            .map(|l| (l.field, l.key.as_str(), l.text.as_str()))
            .collect();
        assert_eq!(
            text,
            [
                (1, "", "01010101010101010101010101010101"),
                (4, "", "arm"),
                (9, "a", "first"),
                (9, "z", "last"),
            ]
        );
        // An unset value is no line, and a value of another shape is an error.
        assert_eq!(robot.lines(&json!({})).unwrap(), []);
        assert!(robot.lines(&json!({"alias": 4})).is_err());
    }
}
