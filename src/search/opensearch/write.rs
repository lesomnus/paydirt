//! What a write sends: every live generation, each op at its version, a
//! removal as a tombstone that keeps the tenant of what it replaced.
use super::{
    OpenSearch,
    client::{Fail, bulk_timeout},
    names::{Generation, State, type_name, writer},
    version,
};
use crate::search::{ID_FIELD, Op, engine::Doc, id};
use futures_util::{StreamExt, stream};
use reqwest::Method;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Instant,
};

/// How many map entries one document holds: each is a nested document of
/// its own, and OpenSearch refuses a document with more than
/// `index.mapping.nested_objects.limit` of them, 10,000 unless an index says
/// otherwise, which these do not. A row with more is refused here, whole,
/// rather than indexed with the first 10,000 of its entries: cut, it would be
/// found by most of its entries and not at all by the rest, and nothing would
/// say so. Refused, it is the loop's row that fails by itself, put off and
/// counted, with the error in the loop's log.
pub(super) const MAX_ENTRIES: usize = 10_000;

/// How many of a write's reads of a removal's tenant are sent at once.
const GETS: usize = 16;

/// What a fill's write to a generation that is not there any more answers.
pub(super) const GONE: &str = "searchopensearch: this index is not being filled any more: it was swapped in, abandoned, or removed by another Begin";

/// Refuses what no caller hands an engine: a document with no type or no
/// identifier, a type that is not one, a line at no field, or an
/// identifier's line that is not the identifier -- and a row of more map
/// entries than a document holds.
pub(super) fn check(ops: &[Op]) -> Result<(), Fail> {
    let n = ops.len();
    for (i, op) in ops.iter().enumerate() {
        let d = &op.doc;
        if !type_name(&d.kind) {
            return Err(Fail::Other(format!(
                "searchopensearch: op {i} of {n}: {:?} is not a type (lower-case letters and digits)",
                d.kind
            )));
        }
        if d.id == [0; 16] {
            return Err(Fail::Other(format!(
                "searchopensearch: op {i} of {n}, of {}: no identifier",
                d.kind
            )));
        }
        if op.remove {
            continue;
        }
        let mut entries = 0;
        for l in &d.lines {
            if l.field <= 0 {
                return Err(Fail::Other(format!(
                    "searchopensearch: op {i} of {n}, of {} {}: a line at field {}, which is no field",
                    d.kind,
                    uuid(&d.id),
                    l.field
                )));
            }
            if l.field == ID_FIELD && (!l.key.is_empty() || l.text != id(&d.id)) {
                return Err(Fail::Other(format!(
                    "searchopensearch: op {i} of {n}, of {} {}: the identifier's line is not its identifier",
                    d.kind,
                    uuid(&d.id)
                )));
            }
            if !l.key.is_empty() {
                entries += 1;
            }
        }
        if entries > MAX_ENTRIES {
            return Err(Fail::Other(format!(
                "searchopensearch: {} {} has {entries} map entries to search, more than the {MAX_ENTRIES} one OpenSearch document holds (index.mapping.nested_objects.limit); it is not indexed, and keeps whatever document it had",
                d.kind,
                uuid(&d.id)
            )));
        }
    }
    Ok(())
}

/// An identifier as a person reads one.
pub(super) fn uuid(v: &[u8; 16]) -> String {
    let h = id(v);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

/// What an index holds of `d`: its type, its tenant and its identifier,
/// which every query is narrowed by, and a field for each field it has lines
/// of, named by number -- `f<number>` for a string, `m<number>` for a map's
/// entries, each `{k, t}`, and `id` for the identifier's line.
fn doc(d: &Doc) -> Value {
    let mut v = Map::new();
    v.insert("type".into(), json!(d.kind));
    v.insert("tenant".into(), json!(id(&d.tenant)));
    v.insert("k".into(), json!(id(&d.id)));
    let mut strs: BTreeMap<i32, Vec<&str>> = BTreeMap::new();
    let mut entries: BTreeMap<i32, Vec<Value>> = BTreeMap::new();
    for l in &d.lines {
        if l.field == ID_FIELD {
            v.insert("id".into(), json!(l.text));
        } else if !l.key.is_empty() {
            entries
                .entry(l.field)
                .or_default()
                .push(json!({"k": l.key, "t": l.text}));
        } else {
            // A map's entry under the empty key is a line with no key, and
            // so a string's here, as it is to a match: matched whatever keys
            // a query names.
            strs.entry(l.field).or_default().push(&l.text);
        }
    }
    for (f, vs) in strs {
        v.insert(string_field(f), json!(vs));
    }
    for (f, vs) in entries {
        v.insert(map_field(f), Value::Array(vs));
    }
    Value::Object(v)
}

/// What an index holds of a row that was removed: a document of its own, put
/// at the removal's version like any other write, which Find and Count pass
/// over and which refuses a put older than it.
fn tombstone(d: &Doc, tenant: &str) -> Value {
    let mut v = json!({"type": d.kind, "k": id(&d.id), "removed": true});
    if !tenant.is_empty() {
        v["tenant"] = json!(tenant);
    }
    v
}

pub(super) fn string_field(n: i32) -> String {
    format!("f{n}")
}
pub(super) fn map_field(n: i32) -> String {
    format!("m{n}")
}

impl OpenSearch {
    /// Writes `ops` to the generations `to`, of state `s`. `refresh` is how
    /// long the bulk request waits for what it wrote to be found; `gone_ok`
    /// says a generation removed since `s` was read is nobody's loss, which
    /// is so for a write and not for a fill's.
    pub(super) async fn write_to(
        &self,
        until: Instant,
        s: State,
        mut to: Vec<Generation>,
        ops: &[Op],
        refresh: &str,
        gone_ok: bool,
    ) -> Result<(), Fail> {
        if to.is_empty() {
            return Ok(());
        }
        let kinds: BTreeSet<&str> = ops.iter().map(|op| op.doc.kind.as_str()).collect();
        let mut made = false;
        for g in &to {
            for kind in &kinds {
                if g.types.contains_key(*kind) {
                    continue;
                }
                let ix = self.index(kind, &g.gen_);
                let mut aliases = vec![writer(&ix)];
                if g.answers {
                    aliases.extend([self.answering(), self.type_alias(kind)]);
                }
                self.create(&ix, &self.body("", false, &aliases)).await?;
                made = true;
            }
        }
        let mut s = s;
        if made {
            // Listed again, for two things that can have happened since: the
            // generation was swapped in while its index was made, which is
            // then given the aliases of the one that answers here, if the
            // swap did not see it; or it was removed, and the index just made
            // is nobody's.
            s = self.list().await?;
            let mut kept = Vec::new();
            for g in &to {
                match s.of(&g.gen_) {
                    Some(now) if now.answers || now.filling => kept.push(now.clone()),
                    now => {
                        if let Some(now) = now {
                            // Not this call's error, which wrote nothing of
                            // it: left, it is nobody's, and a sweep removes it.
                            let _ = self.drop_indexes(&now.names(self)).await;
                        }
                        if !gone_ok {
                            return Err(Fail::Other(GONE.into()));
                        }
                    }
                }
            }
            to = kept;
        }
        self.heal(&s).await?;

        // What each removal's tombstone keeps: the tenant of what it replaces.
        let mut tenants = HashMap::new();
        for g in &to {
            tenants.insert(g.gen_.clone(), self.tenants_of(g, ops).await?);
        }

        let mut body = Vec::new();
        let mut n = 0;
        for (i, op) in ops.iter().enumerate() {
            let v = version(op.doc.version).map_err(|e| {
                Fail::Other(format!(
                    "searchopensearch: {} {}: {e}",
                    op.doc.kind,
                    uuid(&op.doc.id)
                ))
            })?;
            for g in &to {
                let meta = json!({"index": {
                    "_index": writer(&self.index(&op.doc.kind, &g.gen_)),
                    "_id": id(&op.doc.id),
                    "version": v,
                    "version_type": "external_gte",
                }});
                let d = if op.remove {
                    tombstone(&op.doc, tenants[&g.gen_].get(&i).map_or("", String::as_str))
                } else {
                    doc(&op.doc)
                };
                for line in [meta, d] {
                    serde_json::to_writer(&mut body, &line).expect("a JSON value is JSON");
                    body.push(b'\n');
                }
                n += 1;
            }
        }
        if n == 0 {
            return Ok(());
        }
        self.bulk(until, body, n, refresh, gone_ok).await
    }

    /// Gives every index of the generation that answers the aliases of one
    /// that answers, where it has not got them: an index of a type made by a
    /// write while the generation was being swapped in, which neither the
    /// write nor the swap saw the other do.
    ///
    /// Only while the generation still answers: `s` was listed before, and a
    /// Swap can have put the generation out since. So the request first takes
    /// `P-_answering` off the generation's marker, required to be there, and
    /// puts it back -- in one request, applied whole, and refused whole when
    /// a Swap took it off first, which is no error.
    pub(super) async fn heal(&self, s: &State) -> Result<(), Fail> {
        let Some(g) = s.answer() else {
            return Ok(());
        };
        let marker = self.marker(&g.gen_);
        let mut actions = vec![
            json!({"remove": {"index": marker, "alias": self.answering(), "must_exist": true}}),
            json!({"add": {"index": marker, "alias": self.answering()}}),
        ];
        let mut healed = false;
        for (kind, aliased) in &g.types {
            if *aliased {
                continue;
            }
            let ix = self.index(kind, &g.gen_);
            actions.push(json!({"add": {"index": ix, "alias": self.answering()}}));
            actions.push(json!({"add": {"index": ix, "alias": self.type_alias(kind)}}));
            healed = true;
        }
        if !healed {
            return Ok(());
        }
        match self
            .c
            .call(
                Method::POST,
                "/_aliases",
                Some(&json!({"actions": actions})),
            )
            .await
        {
            Ok(_) => Ok(()),
            // The generation put out since it was listed, or its index
            // removed: nothing of it to heal.
            Err(e) if e.is_status(404) || e.is_status(400) => Ok(()),
            Err(e) => {
                Err(e.context("give the indexes of the generation that answers their aliases"))
            }
        }
    }

    /// For each removal in `ops` by its place there, the tenant its
    /// tombstone in `g` keeps: that of the last put of its row before it in
    /// `ops`, and of a removal with none, that of what `g` holds of the row as
    /// this call writes -- a document or another tombstone.
    ///
    /// What `g` holds is read by identifier, one GET of the document's tenant
    /// alone for each row, which is real time: it answers the last write the
    /// index took of the row, refreshed or not. Not `_mget`, which the
    /// security plugin counts as a permission on the cluster.
    async fn tenants_of(&self, g: &Generation, ops: &[Op]) -> Result<HashMap<usize, String>, Fail> {
        let mut seen = BTreeSet::new();
        let mut read = Vec::new();
        for op in ops {
            let r = (op.doc.kind.as_str(), op.doc.id);
            if seen.insert(r) && op.remove {
                read.push(r);
            }
        }
        // Owned, so that what each read is given borrows nothing of `read`.
        let asks: Vec<(String, String)> = read
            .iter()
            .map(|(kind, row)| (self.index(kind, &g.gen_), id(row)))
            .collect();
        let held: Vec<Result<String, Fail>> = stream::iter(asks)
            .map(|(ix, row)| async move { self.tenant_of(&ix, &row).await })
            .buffered(GETS)
            .collect()
            .await;
        let mut tenant: HashMap<(&str, [u8; 16]), String> = HashMap::new();
        for (r, v) in read.iter().zip(held) {
            let v = v.map_err(|e| {
                e.context(format!("read the tenants of {} rows removed", read.len()))
            })?;
            tenant.insert(*r, v);
        }
        let mut out = HashMap::new();
        for (i, op) in ops.iter().enumerate() {
            let r = (op.doc.kind.as_str(), op.doc.id);
            if op.remove {
                out.insert(i, tenant.get(&r).cloned().unwrap_or_default());
            } else {
                // A row's tenant is the one it was made in; a put the index
                // refuses as older says it as well as the one it holds.
                tenant.insert(r, id(&op.doc.tenant));
            }
        }
        Ok(out)
    }

    /// The tenant of what `index` holds of the row `id`, read in real time;
    /// empty when it holds nothing of it, or is not there.
    async fn tenant_of(&self, index: &str, row: &str) -> Result<String, Fail> {
        let path = format!("/{index}/_doc/{row}?realtime=true&_source_includes=tenant");
        match self.c.call(Method::GET, &path, None).await {
            Ok(v) => Ok(v["_source"]["tenant"]
                .as_str()
                .unwrap_or_default()
                .to_owned()),
            Err(e) if e.is_status(404) => Ok(String::new()),
            Err(e) => Err(e),
        }
    }

    /// Sends one bulk request of `n` writes, and answers an error for any it
    /// refused but those it is meant to: an older version than the index
    /// holds, and -- when `gone_ok` -- one to an index removed since it was
    /// listed.
    async fn bulk(
        &self,
        until: Instant,
        body: Vec<u8>,
        n: usize,
        refresh: &str,
        gone_ok: bool,
    ) -> Result<(), Fail> {
        let path = format!(
            "/_bulk?require_alias=true&refresh={refresh}&timeout={}",
            bulk_timeout(until)
        );
        let b = self
            .c
            .send(Method::POST, &path, Some((body, "application/x-ndjson")))
            .await?;
        let v: Value = serde_json::from_slice(&b).map_err(|e| {
            Fail::Other(format!(
                "opensearch: a bulk write answered what is not JSON: {e}"
            ))
        })?;
        if v["errors"] != true {
            return Ok(());
        }
        let (mut failed, mut first, mut gone) = (0, String::new(), false);
        for item in v["items"].as_array().into_iter().flatten() {
            for r in item.as_object().into_iter().flat_map(|o| o.values()) {
                let err = &r["error"];
                if err.is_null() {
                    continue;
                }
                let kind = err["type"].as_str().unwrap_or_default();
                let reason = err["reason"].as_str().unwrap_or_default();
                let (index, row) = (
                    r["_index"].as_str().unwrap_or_default(),
                    r["_id"].as_str().unwrap_or_default(),
                );
                let status = r["status"].as_u64().unwrap_or_default();
                if status == 409 && kind == "version_conflict_engine_exception" {
                    continue;
                }
                if kind == "index_not_found_exception" {
                    gone = true;
                    if gone_ok {
                        continue;
                    }
                    failed += 1;
                    if first.is_empty() {
                        first = format!("{index} {row}: {reason}");
                    }
                    continue;
                }
                failed += 1;
                if first.is_empty() {
                    first = format!("{index} {row}: {status} {kind}: {reason}");
                }
            }
        }
        if failed == 0 {
            return Ok(());
        }
        if gone && !gone_ok {
            return Err(Fail::Other(format!("{GONE} ({first})")));
        }
        Err(Fail::Other(format!(
            "searchopensearch: {failed} of {n} writes refused, the first {first}"
        )))
    }
}
