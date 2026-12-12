//! What a search asks the cluster.
//!
//! # Every condition is a filter
//!
//! Each kind is a clause of its own -- its type, its tenants (`terms`), its
//! readable rows (`ids`), and a text query over the fields it names alone --
//! and a document is answered when one clause holds it. The tenants and the
//! rows are filters and are never scored; a set that lets every identifier
//! through is no filter, and one that lets none through leaves its kind out,
//! as do no fields named. Keys narrow a map's entries inside a nested query,
//! so a key and the value it holds are one entry's. Tombstones are filtered
//! out. What is answered is identifiers alone (`_source: false`), the limit
//! and one more to say whether there were more, nothing counted, and one hit
//! of a row however many kinds hold it (`collapse`).
//!
//! # The order
//!
//! Every way a text can match is a constant score -- a tier, and within it
//! the field's weight -- and a document scores its best; within one score,
//! the order of identifiers. Nothing in the score is a term's statistics,
//! which are counted across the whole index, every tenant's documents in it:
//! the order of a caller's own results says nothing of documents it cannot
//! read. The tiers, best first: the whole value equal; every word; the value
//! begun with what was typed; a word begun with it; some of the words, unless
//! `every_word` leaves them out; every word with a letter wrong; a fragment.
//! `alias` and `name` (fields 4 and 5) weigh most, a field of the app's own
//! next, and `desc` and `labels` (6 and 7) least -- and `desc`, long text, is
//! matched by its words alone. The identifier is matched as a line's match
//! matches it, after [`id_query`], and not at all by a query of fewer than
//! [`MIN_ID_QUERY`] letters.
//!
//! # Exact, Prefix and Contains
//!
//! A literal mode answers every row whose line a match matches, and may
//! answer more, which payday reads back and drops. A line is indexed whole
//! (its first 1024 UTF-16 units: `head`) for Exact and Prefix, and as every
//! pair of adjacent letters (`gram`) for Contains, which a phrase of the
//! query's pairs finds wherever the query is in the line. A query of one
//! letter is matched by prefix only. Nothing in a query is syntax.
//!
//! # What documents a query excludes can change
//!
//! Nothing of what is answered, clause by clause: exact terms and filters,
//! `match` with a term per word and nothing expanded, `prefix` as one
//! constant-score filter, a letter wrong with `fuzzy_rewrite: constant_score`
//! -- every term near the word, and not the fifty of the whole index's
//! OpenSearch keeps by default -- and phrases of pairs. What the whole index
//! still changes is how long a search takes.
use super::{
    OpenSearch,
    client::Fail,
    names::type_name,
    write::{map_field, string_field},
};
use crate::search::{
    Candidate, Found, ID_FIELD, MIN_ID_QUERY, Mode, Query,
    engine::{Error, Kind},
    id, id_query,
};
use reqwest::Method;
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// The most hits one search of this adapter's indexes may reach: `from +
/// size` may be no more than the index's `index.max_result_window`, which
/// `index.json` leaves at OpenSearch's default. A limit of it or more is
/// asked for this many, counted to one past it, and answered with what came,
/// and `more` when more than this many matched. An index whose window an
/// operator lowered refuses a search past it, which is the cluster's error,
/// answered as it is.
pub(super) const RESULT_WINDOW: usize = 10_000;

/// The tiers of a match, better being greater. A literal mode uses three:
/// Equal, Begun and Fragment.
const TIER_FRAGMENT: i64 = 1;
const TIER_TYPO: i64 = 2;
/// A value holding some of the words of what was typed, any one of them.
/// nori makes pieces of one typed word -- `개발팀` is `개발` and `팀`,
/// `kb-1` is `kb` and `1` -- so this finds a row by one piece, which a
/// ranked handful can afford, last, and a list cannot; `every_word` leaves it
/// out.
const TIER_SOME_WORDS: i64 = 3;
const TIER_WORD_BEGUN: i64 = 4;
const TIER_BEGUN: i64 = 5;
const TIER_EVERY_WORD: i64 = 6;
const TIER_EQUAL: i64 = 7;

/// A field's weight, by its place in the header.
fn weight(f: i32) -> i64 {
    match f {
        4 | 5 => 3,
        6 | 7 => 1,
        _ => 2,
    }
}

/// The field the header keeps long text at, `desc`, which the unspecified
/// mode matches by its words alone.
const LONG_TEXT: i32 = 6;

/// How many UTF-16 units of a line `head` keeps; see `index.json`.
const HEAD_UNITS: usize = 1024;

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn scored(tier: i64, w: i64, q: Value) -> Value {
    json!({"constant_score": {"filter": q, "boost": tier * 10 + w}})
}
fn term(field: &str, v: &str) -> Value {
    json!({"term": {field: {"value": v}}})
}
fn prefix(field: &str, v: &str) -> Value {
    json!({"prefix": {field: {"value": v}}})
}
fn phrase(field: &str, v: &str) -> Value {
    json!({"match_phrase": {field: {"query": v}}})
}
fn matching(field: &str, v: &str, opts: Value) -> Value {
    let mut m = json!({"query": v});
    if let Value::Object(o) = opts {
        m.as_object_mut().unwrap().extend(o);
    }
    json!({"match": {field: m}})
}
/// What a tombstone is.
pub(super) fn removed() -> Value {
    term("removed", "true")
}

/// The tiers of `mode` -- or of Contains, which a match reads Unspecified as
/// -- of a field whose whole value is at `whole` and whose pairs of letters
/// are at `gram`.
///
/// The whole value is the first [`HEAD_UNITS`] of it: a line that starts with
/// a query that long has it there, and one equal to it is no longer. A longer
/// query than that cannot be matched so, and is refused rather than answered
/// with what may leave a match out. payday never sends one: it refuses a
/// query that folds to more than 1024 bytes before an engine is asked.
fn literal(
    field: &str,
    whole: &str,
    gram: &str,
    text: &str,
    mode: Mode,
    w: i64,
) -> Result<Vec<Value>, Fail> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    if field != "id" && utf16_len(text) > HEAD_UNITS {
        return Err(Fail::Other(format!(
            "searchopensearch: a query of {} UTF-16 units, longer than the {HEAD_UNITS} a line is matched literally by",
            utf16_len(text)
        )));
    }
    let mut out = vec![scored(TIER_EQUAL, w, term(whole, text))];
    match mode {
        Mode::Exact => {}
        Mode::Prefix => out.push(scored(TIER_BEGUN, w, prefix(whole, text))),
        Mode::Contains | Mode::Unspecified => {
            out.push(scored(TIER_BEGUN, w, prefix(whole, text)));
            if text.chars().count() >= 2 {
                out.push(scored(TIER_FRAGMENT, w, phrase(gram, text)));
            }
        }
    }
    Ok(out)
}

impl OpenSearch {
    pub(super) async fn find_in(&self, q: &Query) -> Result<Found, Error> {
        let body = self.query(q)?;
        let v = match self
            .c
            .call(
                Method::POST,
                &format!("/{}/_search", self.answering()),
                Some(&body),
            )
            .await
        {
            Err(e) if e.is_status(404) && e.is_type("index_not_found_exception") => {
                return Err(Error::NoIndex);
            }
            v => v?,
        };
        let head = format!("{}-", self.prefix);
        let mut hits = Vec::new();
        for h in v["hits"]["hits"].as_array().into_iter().flatten() {
            let (index, row) = (
                h["_index"].as_str().unwrap_or_default(),
                h["_id"].as_str().unwrap_or_default(),
            );
            let kind = index
                .strip_prefix(&head)
                .and_then(|rest| rest.rsplit_once('-'))
                .map(|(kind, _)| kind);
            let id = hex::decode(row)
                .ok()
                .and_then(|b| <[u8; 16]>::try_from(b).ok());
            let (Some(kind), Some(id)) = (kind, id) else {
                return Err(Error::Failed(format!(
                    "searchopensearch: answered {row} of {index}, which this adapter does not write"
                )));
            };
            hits.push(Candidate {
                kind: kind.into(),
                id,
            });
        }
        if q.limit >= self.window {
            // Asked for the window and counted to one past it: what came is
            // every candidate the cluster answers, and there were more when
            // more than the window matched.
            let Some(total) = v["hits"]["total"]["value"].as_u64() else {
                return Err(Error::Failed(
                    "searchopensearch: a search past the result window was answered with no count"
                        .into(),
                ));
            };
            return Ok(Found {
                hits,
                more: total as usize > self.window,
            });
        }
        let more = hits.len() > q.limit;
        hits.truncate(q.limit);
        Ok(Found { hits, more })
    }

    /// The body of the search a find sends.
    fn query(&self, q: &Query) -> Result<Value, Fail> {
        let mut clauses = Vec::new();
        for k in &q.kinds {
            if let Some(c) = self.clause(k, q)? {
                clauses.push(c);
            }
        }
        let query = if clauses.is_empty() {
            json!({"match_none": {}})
        } else {
            json!({"bool": {
                "must_not": [removed()],
                "should": clauses,
                "minimum_should_match": 1,
            }})
        };
        // The limit and one more, to say whether there were more; or, at the
        // window, the window and a count to one past it, which says the same.
        let (size, total) = if q.limit >= self.window {
            (self.window, json!(self.window + 1))
        } else {
            (q.limit + 1, json!(false))
        };
        Ok(json!({
            "size": size,
            "_source": false,
            "track_total_hits": total,
            "query": query,
            "collapse": {"field": "k"},
            "sort": [{"_score": "desc"}, {"k": "asc"}],
        }))
    }

    /// The query of one kind, or none when it lets nothing through.
    fn clause(&self, k: &Kind, q: &Query) -> Result<Option<Value>, Fail> {
        if !type_name(&k.kind) || k.fields.is_empty() {
            return Ok(None);
        }
        let mut filter = vec![term("type", &k.kind)];
        if !k.tenants.all {
            if k.tenants.ids.is_empty() {
                return Ok(None);
            }
            let vs: Vec<String> = k.tenants.ids.iter().map(id).collect();
            filter.push(json!({"terms": {"tenant": vs}}));
        }
        if !k.readable.all {
            if k.readable.ids.is_empty() {
                return Ok(None);
            }
            let vs: Vec<String> = k.readable.ids.iter().map(id).collect();
            filter.push(json!({"ids": {"values": vs}}));
        }
        let mut text = Vec::new();
        let mut seen = BTreeSet::new();
        for &f in &k.fields {
            if f <= 0 || !seen.insert(f) {
                continue;
            }
            text.extend(self.field_queries(f, &k.keys, q)?);
        }
        if text.is_empty() {
            return Ok(None);
        }
        Ok(Some(json!({"bool": {
            "filter": filter,
            "must": [{"dis_max": {"queries": text, "tie_breaker": 0}}],
        }})))
    }

    /// How the text of `q` matches field `f`: a constant score for each
    /// tier, of the field's string and of its map's entries under `keys`.
    fn field_queries(&self, f: i32, keys: &[String], q: &Query) -> Result<Vec<Value>, Fail> {
        let w = weight(f);
        if f == ID_FIELD {
            // No clause at all for a query too short to be compared with an
            // identifier: a kind that names only the identifier is then left
            // out, and a query left with no kind is `match_none` -- never
            // what matches every document.
            let idq = id_query(&q.text);
            if idq.chars().count() < MIN_ID_QUERY {
                return Ok(Vec::new());
            }
            return literal("id", "id", "id.gram", &idq, q.mode, w);
        }
        let mut out = self.text_queries(&string_field(f), f, q, w)?;
        if out.is_empty() {
            return Ok(out);
        }
        // A field's entries if it is a map, which an index that has seen none
        // does not know the path of: `ignore_unmapped`, so that a field that
        // is a string in this type asks nothing of a path that is not there.
        let path = map_field(f);
        let inner = self.text_queries(&format!("{path}.t"), f, q, w)?;
        let mut b = json!({"must": [{"dis_max": {"queries": inner, "tie_breaker": 0}}]});
        if !keys.is_empty() {
            b["filter"] = json!([{"terms": {format!("{path}.k"): keys}}]);
        }
        out.push(json!({"nested": {
            "path": path,
            "query": {"bool": b},
            "score_mode": "max",
            "ignore_unmapped": true,
        }}));
        Ok(out)
    }

    /// The tiers of a text field `name`, field `f` of an entity.
    fn text_queries(&self, name: &str, f: i32, q: &Query, w: i64) -> Result<Vec<Value>, Fail> {
        if q.mode != Mode::Unspecified {
            return literal(
                name,
                &format!("{name}.head"),
                &format!("{name}.gram"),
                &q.text,
                q.mode,
                w,
            );
        }
        if q.text.is_empty() {
            return Ok(Vec::new());
        }
        let whole = utf16_len(&q.text) <= HEAD_UNITS;
        let mut out = Vec::new();
        if whole {
            out.push(scored(
                TIER_EQUAL,
                w,
                term(&format!("{name}.head"), &q.text),
            ));
        }
        out.push(scored(
            TIER_EVERY_WORD,
            w,
            matching(name, &q.text, json!({"operator": "and"})),
        ));
        if !self.every_word {
            out.push(scored(
                TIER_SOME_WORDS,
                w,
                matching(name, &q.text, Value::Null),
            ));
        }
        if f == LONG_TEXT {
            return Ok(out);
        }
        if whole {
            out.push(scored(
                TIER_BEGUN,
                w,
                prefix(&format!("{name}.head"), &q.text),
            ));
        }
        out.push(scored(
            TIER_WORD_BEGUN,
            w,
            matching(&format!("{name}.prefix"), &q.text, Value::Null),
        ));
        // Every term a letter or two from each word, and not the fifty
        // OpenSearch would keep by default, chosen from the terms of the
        // whole index, every tenant's.
        out.push(scored(
            TIER_TYPO,
            w,
            matching(
                &format!("{name}.plain"),
                &q.text,
                json!({"operator": "and", "fuzziness": "AUTO", "fuzzy_rewrite": "constant_score"}),
            ),
        ));
        if q.text.chars().count() >= 2 {
            out.push(scored(
                TIER_FRAGMENT,
                w,
                phrase(&format!("{name}.gram"), &q.text),
            ));
        }
        Ok(out)
    }

    /// The words the analyzer `analyzer` makes of `text`, as the generation
    /// that answers has it: how an operator sees why something is or is not
    /// found. `ko` is what a field's text is kept as, `ko_search` what a
    /// search of it asks; `prefix`, `gram` and `head` are the others
    /// `index.json` defines, and `standard` the one a letter wrong is looked
    /// for with. [`Error::NoIndex`] with no generation.
    pub async fn analyze(&self, analyzer: &str, text: &str) -> Result<Vec<String>, Error> {
        self.bounded(self.c.timeout, |_| async {
            let s = self.list().await?;
            let Some(a) = s.answer() else {
                return Ok(None);
            };
            let v = self
                .c
                .call(
                    Method::POST,
                    &format!("/{}/_analyze", self.marker(&a.gen_)),
                    Some(&json!({"analyzer": analyzer, "text": text})),
                )
                .await?;
            Ok(Some(
                v["tokens"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|t| t["token"].as_str().map(str::to_owned))
                    .collect(),
            ))
        })
        .await?
        .ok_or(Error::NoIndex)
    }
}
