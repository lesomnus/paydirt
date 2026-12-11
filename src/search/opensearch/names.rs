//! What the indexes of one deployment are called, under its prefix `P`:
//!
//! ```text
//! P-_<gen>                a generation's marker: what Begin was told, and
//!                         the mapping it was made with, in its `_meta`
//! P-<type>-<gen>          a generation's index of one type
//! P-<type>-<gen>.w        an alias of exactly that index, which a write names
//! P-_answering            an alias of every index of the generation that
//!                         answers, its marker included: what Find asks
//! P-_filling              an alias of the marker of each generation being
//!                         filled, which Swap and Begin each take off it in
//!                         the request that acts on the generation
//! P-<type>                an alias of the index of `type` that answers
//! ```
//!
//! `gen` is when the generation was begun, to the microsecond, as twenty
//! digits. A type is lower-case letters and digits and a prefix has no `_`,
//! so a name with a `_` or a `.` where these have one is no type's and no
//! other deployment's. Listing asks for `P-*` and keeps only what parses as
//! one of the above, which no index of a deployment whose prefix starts with
//! this one's and a dash -- `app-eu` beside `app` -- does: it is never
//! written, counted or removed by this one.
//!
//! Every name here is of lower-case letters, digits, `-`, `.` and `_`, none
//! of which a path escapes.
use super::{OpenSearch, client::Fail};
use reqwest::Method;
use std::collections::BTreeMap;

impl OpenSearch {
    /// The alias Find asks, of the generation that answers.
    pub(super) fn answering(&self) -> String {
        format!("{}-_answering", self.prefix)
    }
    /// The alias on the marker of a generation being filled: made with the
    /// marker, and taken off it -- required to be there -- by exactly one of
    /// the two requests that end a fill, the Swap that puts it in and the
    /// Begin that removes it. The cluster applies one request of aliases at a
    /// time, whole or not at all, so the second of the two fails and changes
    /// nothing.
    pub(super) fn filling(&self) -> String {
        format!("{}-_filling", self.prefix)
    }
    /// The alias of the index of `kind` that answers.
    pub(super) fn type_alias(&self, kind: &str) -> String {
        format!("{}-{kind}", self.prefix)
    }
    /// Generation `gen`'s marker.
    pub(super) fn marker(&self, gen_: &str) -> String {
        format!("{}-_{gen_}", self.prefix)
    }
    /// Generation `gen`'s index of `kind`.
    pub(super) fn index(&self, kind: &str, gen_: &str) -> String {
        format!("{}-{kind}-{gen_}", self.prefix)
    }

    /// Every index of this deployment's and the aliases on each, in one
    /// request: what each write does as it begins, so that a generation
    /// begun a moment before -- in any process -- is one it writes to. Asked
    /// of `P-*` and of nothing wider, which an account narrowed to this
    /// deployment's indexes is allowed.
    pub(super) async fn list(&self) -> Result<State, Fail> {
        let v = match self
            .c
            .call(Method::GET, &format!("/{}-*/_alias", self.prefix), None)
            .await
        {
            Err(e) if e.is_status(404) => return Ok(State::default()),
            v => v?,
        };
        let mut by: BTreeMap<String, Generation> = BTreeMap::new();
        let head = format!("{}-", self.prefix);
        let (answering, filling) = (self.answering(), self.filling());
        for (name, x) in v.as_object().into_iter().flatten() {
            let Some(rest) = name.strip_prefix(&head) else {
                continue;
            };
            let aliases = &x["aliases"];
            let answers = !aliases[&answering].is_null();
            let fills = !aliases[&filling].is_null();
            if let Some(gen_) = rest.strip_prefix('_') {
                if !gen_name(gen_) {
                    continue;
                }
                let g = by
                    .entry(gen_.into())
                    .or_insert_with(|| Generation::new(gen_));
                g.marked = true;
                g.answers = answers;
                g.filling = fills;
                continue;
            }
            let Some((kind, gen_)) = rest.rsplit_once('-') else {
                continue;
            };
            if !type_name(kind) || !gen_name(gen_) {
                continue;
            }
            by.entry(gen_.into())
                .or_insert_with(|| Generation::new(gen_))
                .types
                .insert(kind.into(), answers);
        }
        Ok(State {
            gens: by.into_values().collect(),
        })
    }

    /// Removes indexes by name, a few at a time so that a path stays short.
    /// One already gone is not an error.
    pub(super) async fn drop_indexes(&self, names: &[String]) -> Result<(), Fail> {
        for part in names.chunks(32) {
            match self
                .c
                .call(
                    Method::DELETE,
                    &format!("/{}?ignore_unavailable=true", part.join(",")),
                    None,
                )
                .await
            {
                Ok(_) => {}
                Err(e) if e.is_status(404) => {}
                Err(e) => return Err(e.context(format!("remove {}", part.join(", ")))),
            }
        }
        Ok(())
    }
}

/// The alias a write to `index` names, with `require_alias`: a write to an
/// index removed since it was listed -- a generation swapped out or
/// abandoned -- is refused rather than make the index again, as the cluster
/// would by default, with a mapping of its own guessing.
pub(super) fn writer(index: &str) -> String {
    format!("{index}.w")
}

/// Whether `s` is a type: lower-case letters and digits.
pub(super) fn type_name(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

fn gen_name(s: &str) -> bool {
    s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit())
}

/// A generation as written in a name: `t`, microseconds since 1970, as UTC
/// `YYYYMMDDhhmmss` and the microseconds.
pub(super) fn gen_of(t: i64) -> String {
    let (secs, micros) = (t.div_euclid(1_000_000), t.rem_euclid(1_000_000));
    let (days, day) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's days from civil, backwards.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}{m:02}{d:02}{:02}{:02}{:02}{micros:06}",
        day / 3600,
        day / 60 % 60,
        day % 60
    )
}

/// One generation as the cluster holds it.
#[derive(Clone, Debug)]
pub(super) struct Generation {
    pub(super) gen_: String,
    /// Its marker is there. A generation without one is what an index made
    /// after its generation was removed leaves, written to by nobody; the
    /// next Begin removes it.
    pub(super) marked: bool,
    /// Its marker carries the alias Find asks.
    pub(super) answers: bool,
    /// Its marker carries the filling alias: a fill's, not swapped in, and
    /// not being removed.
    pub(super) filling: bool,
    /// Its indexes, by type, and whether each carries the aliases of the
    /// generation that answers.
    pub(super) types: BTreeMap<String, bool>,
}

impl Generation {
    fn new(gen_: &str) -> Self {
        Self {
            gen_: gen_.into(),
            marked: false,
            answers: false,
            filling: false,
            types: BTreeMap::new(),
        }
    }
    /// Every index name of the generation, its marker first.
    pub(super) fn names(&self, e: &OpenSearch) -> Vec<String> {
        let mut out = Vec::new();
        if self.marked {
            out.push(e.marker(&self.gen_));
        }
        out.extend(self.types.keys().map(|t| e.index(t, &self.gen_)));
        out
    }
}

/// Every generation of this deployment's the cluster holds, oldest first.
#[derive(Clone, Debug, Default)]
pub(super) struct State {
    pub(super) gens: Vec<Generation>,
}

impl State {
    /// Every generation a write reaches: the one that answers, and one being
    /// filled. A marker that carries neither alias is a generation a Begin
    /// is removing, or one whose removal stopped after its indexes went;
    /// writing to it would make its indexes again for nobody.
    pub(super) fn live(&self) -> Vec<Generation> {
        self.gens
            .iter()
            .filter(|g| g.marked && (g.answers || g.filling))
            .cloned()
            .collect()
    }
    /// The generation that answers.
    pub(super) fn answer(&self) -> Option<&Generation> {
        self.gens.iter().find(|g| g.answers)
    }
    pub(super) fn of(&self, gen_: &str) -> Option<&Generation> {
        self.gens.iter().find(|g| g.gen_ == gen_)
    }
}
