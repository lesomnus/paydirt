//! The index made again beside the one that answers, and swapped in; what is
//! counted, and what is removed. And the [`Engine`] itself, which is the
//! sum of these and of `write.rs` and `find.rs`.
use super::{
    MAPPING_VERSION, OpenSearch,
    client::{Fail, bulk_timeout},
    find::removed,
    names::{State, gen_of, writer},
    write::{GONE, check},
};
use crate::search::{
    Id, Op,
    engine::{
        Answer, Counter, Engine, Error, Fill, Found, IndexRemover, IndexState, Query, Reindexer,
        TenantRemover,
    },
    id,
};
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// How long Begin waits for a new index's shard: a cluster that cannot
/// allocate one in that long has no room for it, which is an error a reindex
/// is tried again after, not a wait with no end.
const BEGIN_WAIT: Duration = Duration::from_secs(120);

/// How many times a request of aliases that found a generation changed since
/// it was listed is tried, listed again each time.
const TRIES: usize = 5;

/// Whether a request of aliases failed because what it acts on changed since
/// it was listed: an alias it requires gone, or an index. (A required alias
/// missing when the cluster applies the request is a 400, one missing when it
/// reads it a 404.)
fn moved(e: &Fail) -> bool {
    e.is_status(404) || e.is_status(400)
}

impl Engine for OpenSearch {
    /// Applies `ops` to every live generation -- the one that answers, and one
    /// being filled beside it -- as the cluster lists them when it begins, in
    /// one bulk request, and answers once what it wrote can be found. With no
    /// generation it writes nothing, and that is not an error.
    ///
    /// Every write carries its version as OpenSearch's external version,
    /// `external_gte`: a write older than what an index holds of its row is
    /// refused by the index, which is not an error here, and of two of one
    /// version the later is kept. A removal is a tombstone, which keeps the
    /// tenant of what it replaces so that removing the tenant forgets it.
    ///
    /// The set of generations is read as each write begins and kept from none
    /// to the next, so every write that begins after a Begin answered -- in
    /// any process -- writes to that generation too. Bounded as a whole by
    /// the configured timeout: payday's argument that a removal's second
    /// write comes after every put on its way stands on a write landing within
    /// a minute of when it began.
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        Box::pin(self.bounded(self.c.timeout, move |until| async move {
            if ops.is_empty() {
                return Ok(());
            }
            check(ops)?;
            let s = self.list().await?;
            let live = s.live();
            self.write_to(until, s, live, ops, self.refresh, true).await
        }))
    }

    /// Answers what `q` may match, from the generation that answers and never
    /// from one being filled: one search of `P-_answering`, which only that
    /// generation's indexes carry, and [`Error::NoIndex`] when no index
    /// carries it.
    fn find<'a>(&'a self, q: &'a Query) -> Answer<'a, Found> {
        Box::pin(async move {
            self.bounded(self.c.timeout, |_| async { Ok(self.find_in(q).await) })
                .await
                .and_then(|found| found)
        })
    }

    fn tenant_remover(&self) -> Option<&dyn TenantRemover> {
        Some(self)
    }
    fn reindexer(&self) -> Option<&dyn Reindexer> {
        Some(self)
    }
    fn counter(&self) -> Option<&dyn Counter> {
        Some(self)
    }
    fn index_remover(&self) -> Option<&dyn IndexRemover> {
        Some(self)
    }
}

impl Reindexer for OpenSearch {
    /// The generation that answers: whether there is one, what its Begin was
    /// told, and whether any other generation of this deployment's is there
    /// -- one being filled, or what a fill that stopped left.
    ///
    /// A generation that neither answers nor is being filled -- one a Swap
    /// put out and could not remove, or a Begin was removing when it stopped
    /// -- is nobody's and holds documents nobody will read; it is removed here
    /// first ([`Self::sweep`]), and answered as filling only if that fails.
    /// Left to the next Begin, it would read as a fill that stopped part way,
    /// and the loop would hold every removal's second write until somebody
    /// reindexed.
    ///
    /// A generation made by a build whose mapping is not this one's answers a
    /// shape that is not the one it was told, with the mapping it was made
    /// with after it: payday compares it with its own and makes the index
    /// again, as it would for a schema that changed.
    fn index_state(&self) -> Answer<'_, IndexState> {
        Box::pin(self.bounded(self.c.timeout, |_| async {
            let s = self.list().await?;
            let s = self.sweep(s, "").await;
            let mut st = IndexState::default();
            let mut a: Option<&str> = None;
            for g in &s.gens {
                if !g.answers {
                    st.filling = true;
                } else if let Some(other) = a {
                    return Err(Fail::Other(format!(
                        "searchopensearch: two generations answer, {other} and {}; a reindex leaves one",
                        g.gen_
                    )));
                } else {
                    a = Some(&g.gen_);
                }
            }
            let Some(a) = a else {
                return Ok(st);
            };
            let name = self.marker(a);
            let v = self
                .c
                .call(Method::GET, &format!("/{name}/_mapping"), None)
                .await?;
            let m = &v[&name]["mappings"]["_meta"]["payday"];
            let shape = m["shape"].as_str().unwrap_or_default();
            let mapping = m["mapping"].as_i64().unwrap_or_default();
            st.exists = true;
            st.shape = if mapping == MAPPING_VERSION {
                shape.into()
            } else {
                format!("{shape} (searchopensearch mapping {mapping}; this build's is {MAPPING_VERSION})")
            };
            Ok(st)
        }))
    }

    /// Makes a new generation beside the one that answers: first it removes
    /// every other generation there is -- what a fill that stopped part way
    /// left, in this process or another, or one another fill is still filling
    /// -- then makes the new one's marker, with `shape` in it and the filling
    /// alias on it, and an empty index of each type the one that answers has,
    /// and answers once their shards can take a write, within
    /// [`BEGIN_WAIT`]. Every write that begins after it answers lists the
    /// marker and writes to the new generation as well.
    ///
    /// One fill at a time, which payday keeps where it has a lease; where it
    /// has none, a second Begin removes the first's generation, whose writes
    /// and Swap then fail, and a generation the first swapped in after this
    /// listed it is left to answer ([`Self::besides`]).
    fn begin<'a>(&'a self, shape: &'a str) -> Answer<'a, Box<dyn Fill>> {
        Box::pin(async move {
            let until = Instant::now() + BEGIN_WAIT;
            let (f, types) = Self::until(until, |_| async {
                let s = self.besides().await.map_err(|e| {
                    e.context("searchopensearch: remove the indexes beside the one that answers")
                })?;
                let last = s
                    .gens
                    .iter()
                    .map(|g| g.gen_.as_str())
                    .max()
                    .unwrap_or_default();
                // Later than every generation there is, whatever this host's
                // clock says: the order of generations is only ever read to
                // list them, but a new one named as an old one would be one.
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
                let mut gen_ = gen_of(now);
                if gen_.as_str() <= last {
                    gen_ = format!("{:020}", last.parse::<u64>().unwrap_or_default() + 1);
                }
                let marker = self.marker(&gen_);
                self.create(&marker, &self.body(shape, true, &[self.filling()]))
                    .await?;
                let types: Vec<String> = s
                    .answer()
                    .map(|a| a.types.keys().cloned().collect())
                    .unwrap_or_default();
                Ok((
                    OpenFill {
                        e: self.clone(),
                        gen_,
                    },
                    types,
                ))
            })
            .await?;
            let made = Self::until(until, |_| async {
                for kind in &types {
                    let ix = self.index(kind, &f.gen_);
                    self.create(&ix, &self.body("", false, &[writer(&ix)]))
                        .await?;
                }
                Ok(())
            })
            .await;
            if let Err(e) = made {
                // With a deadline of its own: Begin's may be what ended.
                let _ = f.abandon().await;
                return Err(e);
            }
            Ok(Box::new(f) as Box<dyn Fill>)
        })
    }
}

impl OpenSearch {
    /// Removes every generation but the one that answers, and answers the
    /// state it acted on.
    ///
    /// What it removes, it removes in one request of aliases: the filling
    /// alias taken off the marker of each fill's generation, required to be
    /// there, and every index of those generations but their markers
    /// (`remove_index`); a marker goes after, in a request of its own, as the
    /// cluster refuses an alias taken off an index the same request removes.
    /// A Swap of one of them that came first has taken the alias off already,
    /// and the request fails whole and removes nothing: listed again, that
    /// generation answers and is left. One whose marker carries neither alias
    /// -- one whose removal stopped before its marker went -- cannot be
    /// swapped in, since Swap requires the alias too, and is removed outright.
    async fn besides(&self) -> Result<State, Fail> {
        let mut try_ = 1;
        loop {
            let s = self.list().await?;
            let mut actions = Vec::new();
            let mut markers = Vec::new();
            for g in s.gens.iter().filter(|g| !g.answers) {
                let mut names = g.names(self);
                if g.filling {
                    actions.push(json!({"remove": {
                        "index": self.marker(&g.gen_), "alias": self.filling(), "must_exist": true,
                    }}));
                    markers.push(names.remove(0));
                }
                for n in names {
                    actions.push(json!({"remove_index": {"index": n}}));
                }
            }
            if actions.is_empty() {
                return Ok(s);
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
                // Swapped in by nobody from here: a marker without the alias
                // is no fill's, and no write's.
                Ok(_) => {
                    self.drop_indexes(&markers).await?;
                    return Ok(s);
                }
                // Another Swap, Begin or removal acted since the list.
                Err(e) if try_ < TRIES && moved(&e) => try_ += 1,
                Err(e) => return Err(e),
            }
        }
    }

    /// Removes every generation of `s` that neither answers nor is being
    /// filled but `keep`, and answers `s` without them -- or with them when
    /// they could not be removed, which it says in the log.
    ///
    /// Such a generation is nobody's: the one a Swap put out, a fill's whose
    /// Begin or Abandon took its alias off and stopped before its indexes
    /// went, or an index made by a write after its generation's marker was
    /// removed. None is written to and none answers, so nothing reads what
    /// they hold. Its failing is not the caller's error: the index that
    /// answers is right either way.
    async fn sweep(&self, s: State, keep: &str) -> State {
        let mut names = Vec::new();
        let mut kept = State::default();
        for g in &s.gens {
            if g.gen_ == keep || g.answers || g.filling {
                kept.gens.push(g.clone());
            } else {
                names.extend(g.names(self));
            }
        }
        if names.is_empty() {
            return s;
        }
        if let Err(e) = self.drop_indexes(&names).await {
            (self.log)(&format!(
                "searchopensearch: indexes that neither answer nor are being filled were left behind, with what they hold; the next search status, Begin or Swap removes them indexes={names:?} error={e}"
            ));
            return s;
        }
        kept
    }
}

/// A generation being filled: a Begin's.
struct OpenFill {
    e: OpenSearch,
    gen_: String,
}

impl Fill for OpenFill {
    /// Writes `ops` to the new generation alone, at their versions, as a
    /// write does, without waiting for them to be found: nothing searches a
    /// generation before it is swapped in, and Swap makes what it holds found
    /// first. A generation that is not there any more is an error.
    fn write<'a>(&'a self, ops: &'a [Op]) -> Answer<'a, ()> {
        let e = &self.e;
        Box::pin(e.bounded(e.c.timeout, move |until| async move {
            if ops.is_empty() {
                return Ok(());
            }
            check(ops)?;
            let s = e.list().await?;
            let Some(g) = s.of(&self.gen_).filter(|g| g.filling).cloned() else {
                return Err(Fail::Other(GONE.into()));
            };
            e.write_to(until, s, vec![g], ops, "false", false).await
        }))
    }

    /// Makes the new generation the one that answers, in one request that
    /// moves every alias a search and an operator read -- `P-_answering` and
    /// each type's -- off the old generation's indexes and onto the new one's,
    /// so that a search answers from the old or from the new and never from
    /// neither, and takes the filling alias off its marker. Each alias it
    /// takes off is required to be there: a generation another Begin removed,
    /// or is removing, is not swapped in, and neither is one in place of an
    /// old one another Swap already replaced. Then it removes the old
    /// generation, and every other that neither answers nor is being filled
    /// ([`OpenSearch::sweep`]), and no other: a generation begun meanwhile is
    /// another fill's.
    ///
    /// An error is answered only while the old generation still answers. Once
    /// the aliases are moved, what is left is to remove the old one, and a
    /// failure there is said in the log and removed by the next state, Begin
    /// or Swap: an error would be read as "the old one still answers" and the
    /// new one abandoned -- which answers.
    fn swap(&self) -> Answer<'_, ()> {
        let e = &self.e;
        Box::pin(async move {
            e.bounded(e.c.timeout, |_| async {
                let s = e.list().await?;
                let Some(g) = s.of(&self.gen_).filter(|g| g.filling) else {
                    return Err(Fail::Other(GONE.into()));
                };
                let names = g.names(e);
                e.c.call(
                    Method::POST,
                    &format!("/{}/_refresh", names.join(",")),
                    None,
                )
                .await
                .map_err(|err| {
                    err.context("searchopensearch: make what the new index holds found")
                })?;

                let mut actions = vec![json!({"remove": {
                    "index": e.marker(&g.gen_), "alias": e.filling(), "must_exist": true,
                }})];
                if let Some(old) = s.answer().filter(|old| old.gen_ != g.gen_) {
                    actions.push(json!({"remove": {
                        "index": e.marker(&old.gen_), "alias": e.answering(), "must_exist": true,
                    }}));
                    for (kind, _) in old.types.iter().filter(|(_, aliased)| **aliased) {
                        let ix = e.index(kind, &old.gen_);
                        actions.push(json!({"remove": {"index": ix, "alias": e.answering()}}));
                        actions.push(json!({"remove": {"index": ix, "alias": e.type_alias(kind)}}));
                    }
                }
                actions.push(json!({"add": {"index": e.marker(&g.gen_), "alias": e.answering()}}));
                for kind in g.types.keys() {
                    let ix = e.index(kind, &g.gen_);
                    actions.push(json!({"add": {"index": ix, "alias": e.answering()}}));
                    actions.push(json!({"add": {"index": ix, "alias": e.type_alias(kind)}}));
                }
                if let Err(err) =
                    e.c.call(
                        Method::POST,
                        "/_aliases",
                        Some(&json!({"actions": actions})),
                    )
                    .await
                {
                    // An answer lost on the way back is a swap that may have
                    // been made: the cluster says which.
                    let made = e
                        .list()
                        .await
                        .is_ok_and(|s| s.answer().is_some_and(|a| a.gen_ == self.gen_));
                    if !made {
                        return Err(err.context("searchopensearch: swap the new index in"));
                    }
                }
                Ok(())
            })
            .await?;

            // From here the new generation answers, and nothing is an error.
            // An index of a type a write made while the aliases were moved is
            // given them, if the write did not -- and if not here, by the
            // next write.
            let tidy = e
                .bounded(e.c.timeout, |_| async {
                    let s = e.list().await?;
                    let _ = e.heal(&s).await;
                    e.sweep(s, &self.gen_).await;
                    Ok(())
                })
                .await;
            if let Err(err) = tidy {
                (e.log)(&format!(
                    "searchopensearch: a new index was swapped in, and the one it replaced could not be listed to be removed; the next search status, Begin or Swap removes it index={} error={err}",
                    e.prefix
                ));
            }
            Ok(())
        })
    }

    /// Removes the new generation, unless it answers: a Swap whose answer was
    /// an error may have moved the aliases all the same, and a generation that
    /// answers is not a fill's to remove.
    ///
    /// As a Begin removes one: the filling alias taken off its marker,
    /// required to be there, in the request that removes its indexes, and the
    /// marker after. The cluster applies requests of aliases one at a time,
    /// each whole or not at all, and both this and a Swap's require the alias
    /// on the marker: whichever is applied second fails and changes nothing.
    /// So a late Swap either answers -- and this, listing again, leaves it --
    /// or is refused, and the old generation answers.
    fn abandon(&self) -> Answer<'_, ()> {
        let e = &self.e;
        Box::pin(e.bounded(e.c.timeout, |_| async {
            let mut try_ = 1;
            loop {
                let s = e.list().await?;
                let Some(g) = s.of(&self.gen_).filter(|g| !g.answers) else {
                    return Ok(());
                };
                if !g.filling {
                    // Being removed already, by a Begin or an Abandon that
                    // stopped before its marker went: nobody can swap it in.
                    return e.drop_indexes(&g.names(e)).await;
                }
                let mut actions = vec![json!({"remove": {
                    "index": e.marker(&g.gen_), "alias": e.filling(), "must_exist": true,
                }})];
                for kind in g.types.keys() {
                    actions.push(json!({"remove_index": {"index": e.index(kind, &g.gen_)}}));
                }
                match e
                    .c
                    .call(
                        Method::POST,
                        "/_aliases",
                        Some(&json!({"actions": actions})),
                    )
                    .await
                {
                    Ok(_) => return e.drop_indexes(&[e.marker(&g.gen_)]).await,
                    // A Swap or a Begin acted since the list. Listed again,
                    // it says which.
                    Err(err) if try_ < TRIES && moved(&err) => try_ += 1,
                    Err(err) => return Err(err),
                }
            }
        }))
    }
}

impl Counter for OpenSearch {
    /// How many documents of each type the generation that answers holds,
    /// tombstones left out: one search, aggregated by type, which counts
    /// nothing a caller is answered.
    ///
    /// A search counts what was last refreshed, so a count can be a second
    /// behind the writes; it is not refreshed first, since nothing is decided
    /// by it, and a refresh of every index for a number shown to an operator
    /// is a cost to every search meanwhile.
    fn count(&self) -> Answer<'_, BTreeMap<String, usize>> {
        Box::pin(async move {
            let q = json!({
                "size": 0,
                "track_total_hits": false,
                "query": {"bool": {"must_not": [removed()]}},
                "aggs": {"types": {"terms": {"field": "type", "size": 10000}}},
            });
            let v = self
                .bounded(self.c.timeout, |_| async {
                    match self
                        .c
                        .call(
                            Method::POST,
                            &format!("/{}/_search", self.answering()),
                            Some(&q),
                        )
                        .await
                    {
                        Err(e) if e.is_status(404) => Ok(None),
                        v => v.map(Some),
                    }
                })
                .await?
                .ok_or(Error::NoIndex)?;
            Ok(v["aggregations"]["types"]["buckets"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|b| {
                    Some((
                        b["key"].as_str()?.to_owned(),
                        b["doc_count"].as_u64()? as usize,
                    ))
                })
                .collect())
        })
    }
}

impl IndexRemover for OpenSearch {
    /// Removes every index this deployment made -- every generation, whatever
    /// it holds -- and the aliases go with them. What is listed is what parses
    /// as this deployment's, never another's that shares the prefix's start.
    fn remove_indexes(&self) -> Answer<'_, ()> {
        Box::pin(self.bounded(self.c.timeout, |_| async {
            let s = self.list().await?;
            let names: Vec<_> = s.gens.iter().flat_map(|g| g.names(self)).collect();
            self.drop_indexes(&names).await
        }))
    }
}

impl TenantRemover for OpenSearch {
    /// Takes out every document of `tenant`, its tombstones included, from
    /// every generation there is: what was held of the tenant is forgotten, so
    /// that a tenant put back is written again at the versions its rows carry.
    ///
    /// Found a thousand at a time and deleted in bulk, rather than with
    /// `_delete_by_query`, whose scroll the security plugin counts as a
    /// permission on the cluster. The documents are found by a search, which
    /// sees what was last refreshed, so every index is refreshed first: a
    /// fill's puts, which do not wait for a refresh, are found and taken out
    /// with the rest. A write that lands after that refresh began after this
    /// did, and is not this call's.
    ///
    /// OpenSearch remembers a deleted document's version, and refuses a put
    /// older than it, while the node's clock has not moved on by
    /// `index.gc_deletes` since the delete. These indexes set it to -1ms, the
    /// least the cluster takes, which forgets a delete's version within the
    /// tick it is made in: a tenant put back at once is taken.
    ///
    /// A tombstone that replaced nothing has no tenant, and stays: a removal
    /// written to a fill's index before the fill wrote its row. An operator
    /// who restores a tenant reindexes after (docs/guide/search.md).
    fn remove_tenant(&self, tenant: Id) -> Answer<'_, ()> {
        Box::pin(self.bounded(self.c.timeout, move |until| async move {
            let s = self.list().await?;
            let names: Vec<_> = s
                .gens
                .iter()
                .flat_map(|g| g.types.keys().map(|kind| self.index(kind, &g.gen_)))
                .collect();
            if names.is_empty() {
                return Ok(());
            }
            let path = format!("/{}", names.join(","));
            // Refreshed first, so that the tenant's documents a fill wrote
            // before this began are found and taken out with the rest.
            self.c
                .call(
                    Method::POST,
                    &format!("{path}/_refresh?ignore_unavailable=true"),
                    None,
                )
                .await?;
            let q = json!({
                "size": 1000,
                "_source": false,
                "track_total_hits": false,
                "query": {"bool": {"filter": [{"term": {"tenant": {"value": id(&tenant)}}}]}},
            });
            let search = format!("{path}/_search?ignore_unavailable=true");
            loop {
                let v = self.c.call(Method::POST, &search, Some(&q)).await?;
                let hits = v["hits"]["hits"].as_array().cloned().unwrap_or_default();
                if hits.is_empty() {
                    return Ok(());
                }
                let mut body = Vec::new();
                for h in &hits {
                    let line = json!({"delete": {"_index": h["_index"], "_id": h["_id"]}});
                    serde_json::to_writer(&mut body, &line).expect("a JSON value is JSON");
                    body.push(b'\n');
                }
                // Refreshed, so that the next search does not find what was
                // just deleted, and the deletes' versions are forgotten.
                let b = self
                    .c
                    .send(
                        Method::POST,
                        &format!("/_bulk?refresh=true&timeout={}", bulk_timeout(until)),
                        Some((body, "application/x-ndjson")),
                    )
                    .await?;
                let r: Value = serde_json::from_slice(&b).unwrap_or_default();
                if r["errors"] == true {
                    return Err(Fail::Other(
                        "searchopensearch: some of a tenant's documents were not deleted".into(),
                    ));
                }
            }
        }))
    }
}
