//! What the relations decided a call may match, as the store applies it: per
//! entity, keys the call must not match and, where the question was "only
//! these", the only keys it may. payday's `pdDecision`, carried to the store
//! in the call's packet ([crate::session::Packet::Decided]) and met there as a
//! predicate of the call's scope, so a refused row is in no filter, order,
//! cursor or page of it.
//!
//! An allow-list is what a name resolved before the call is held to: a row
//! the name moved to in between is not in it, so a call can only match fewer
//! rows than were decided, never more.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
    /// Keys, in hex, of rows of each entity the call must not match.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub out: BTreeMap<String, BTreeSet<String>>,
    /// Where it is set for an entity, the only keys, in hex, the call may
    /// match of it; none at all matches nothing.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub only: BTreeMap<String, BTreeSet<String>>,
    /// The call was sent undecided, for the store to refuse by validation
    /// before it reads or writes a row: a reference in it names nothing, or
    /// it is past the most items or filters a call may have. A call so
    /// marked that reaches a row fails instead of answering.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub invalid: bool,
}

impl Verdict {
    /// Keeps the row of `entity` whose key is `key` out of the call.
    pub fn exclude(&mut self, entity: &str, key: &[u8]) {
        self.out
            .entry(entity.to_owned())
            .or_default()
            .insert(hex::encode(key));
    }

    /// Narrows the call to the rows of `entity` whose keys are `keys`: those
    /// it was narrowed to already, if it was.
    pub fn limit<'a>(&mut self, entity: &str, keys: impl IntoIterator<Item = &'a [u8]>) {
        let keys: BTreeSet<String> = keys.into_iter().map(hex::encode).collect();
        match self.only.get_mut(entity) {
            Some(v) => v.retain(|k| keys.contains(k)),
            None => {
                self.only.insert(entity.to_owned(), keys);
            }
        }
    }

    /// Whether the call is narrowed to some rows of `entity`.
    pub fn limited(&self, entity: &str) -> bool {
        self.only.contains_key(entity)
    }

    /// The keys of `entity` the call must not match, and the only ones it
    /// may when it is narrowed: as bytes, a key that is not hex left out.
    pub fn of(&self, entity: &str) -> (Vec<Vec<u8>>, Option<Vec<Vec<u8>>>) {
        let bytes = |v: &BTreeSet<String>| {
            v.iter()
                .filter_map(|k| hex::decode(k).ok())
                .collect::<Vec<_>>()
        };
        (
            self.out.get(entity).map(bytes).unwrap_or_default(),
            self.only.get(entity).map(bytes),
        )
    }
}
