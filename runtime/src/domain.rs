//! Names assigned to the domain byte of Payday identifiers.
use crate::{Fault, Policies, Result};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Debug)]
pub struct Domains {
    entities: BTreeMap<String, u8>,
    former_entities: BTreeMap<String, u8>,
    words: BTreeMap<String, BTreeSet<u8>>,
    former_words: BTreeMap<String, BTreeSet<u8>>,
    names: BTreeMap<u8, BTreeSet<String>>,
}

fn only<T: Ord>(set: &BTreeSet<T>) -> Option<&T> {
    if set.len() == 1 { set.first() } else { None }
}

pub fn word(message: &str, declared: &str) -> String {
    if !declared.is_empty() {
        return declared.to_owned();
    }
    let mut out = String::new();
    for c in message.chars() {
        if c.is_ascii_uppercase() && !out.is_empty() {
            out.push('-');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

impl Domains {
    /// `name` is the word its kind goes by, which [word] makes of a declaration.
    pub fn register(&mut self, entity: &str, domain: u8, name: &str) -> Result<()> {
        self.record(entity, domain, name, false)
    }
    /// What the kind of `domain` was called before.
    pub fn formerly(&mut self, entity: &str, domain: u8, name: &str) -> Result<()> {
        self.record(entity, domain, name, true)
    }
    fn record(&mut self, entity: &str, domain: u8, name: &str, former: bool) -> Result<()> {
        if entity.is_empty() || name.is_empty() || domain == 0 {
            return Err(Fault::invalid(
                "an entity, a name and a nonzero domain are required",
            ));
        }
        let (entities, words) = if former {
            (&mut self.former_entities, &mut self.former_words)
        } else {
            (&mut self.entities, &mut self.words)
        };
        if entities.get(entity).is_some_and(|v| *v != domain) {
            return Err(Fault::invalid(format!(
                "{entity} has conflicting domain numbers"
            )));
        }
        entities.insert(entity.to_owned(), domain);
        words.entry(name.to_owned()).or_default().insert(domain);
        if !former {
            let names = self.names.entry(domain).or_default();
            names.insert(name.to_owned());
        }
        Ok(())
    }
    pub fn from_policies(policies: &Policies) -> Result<Self> {
        let mut result = Self::default();
        for (entity, policy) in policies {
            let p = &policy.entity;
            let Some(d) = p["domain"].as_u64() else {
                continue;
            };
            let d = u8::try_from(d).map_err(|_| Fault::invalid("domain exceeds one byte"))?;
            let message = entity.rsplit('.').next().unwrap_or(entity);
            let declared = p["name"].as_str().unwrap_or_default();
            result.register(entity, d, &word(message, declared))?;
            for v in p["formerly"].as_array().into_iter().flatten() {
                let name = v["message"]
                    .as_str()
                    .ok_or_else(|| Fault::invalid("former message required"))?;
                let qualified = entity
                    .rsplit_once('.')
                    .map(|(pkg, _)| format!("{pkg}.{name}"))
                    .unwrap_or_else(|| name.into());
                let declared = v["name"].as_str().unwrap_or_default();
                result.formerly(&qualified, d, &word(name, declared))?;
            }
        }
        Ok(result)
    }
    pub fn lookup(&self, entity: &str) -> Option<u8> {
        self.entities
            .get(entity)
            .or_else(|| self.former_entities.get(entity))
            .copied()
    }
    pub fn domain_of(&self, name: &str) -> Option<u8> {
        self.words
            .get(name)
            .or_else(|| self.former_words.get(name))
            .and_then(only)
            .copied()
    }
    pub fn name(&self, domain: u8) -> String {
        self.names
            .get(&domain)
            .and_then(only)
            .cloned()
            .unwrap_or_else(|| {
                if domain == 0 {
                    "unknown".into()
                } else {
                    format!("domain({domain})")
                }
            })
    }
    pub fn entries(&self) -> impl Iterator<Item = (u8, &str)> {
        self.names
            .iter()
            .filter_map(|(id, names)| Some((*id, only(names)?.as_str())))
    }
    pub fn check_id(&self, id: &[u8], want: u8) -> Result<()> {
        let text =
            paydirt::format_id(id).ok_or_else(|| Fault::invalid("id: expected sixteen bytes"))?;
        if id == [0; 16] {
            return Err(Fault::invalid(
                "id: that one names nobody, so nothing may hold it",
            ));
        }
        let got = id[9];
        if !paydirt::has_domain(id, got) {
            return Err(Fault::invalid(format!(
                "id: {text} is not an identifier this app makes"
            )));
        }
        if got != want {
            return Err(Fault::invalid(format!(
                "id: names a {}, and this is a {}",
                self.name(got),
                self.name(want)
            )));
        }
        if names_no_row(id) {
            return Err(Fault::invalid(format!(
                "id: that one names no {}, so nothing may hold it",
                self.name(got)
            )));
        }
        Ok(())
    }
}

/// Whether `id` is the identifier of no row of its domain (payday's
/// `pdid.None`): the domain and the bits that make it an identifier, and
/// nothing else. A name of no row is sent on as it, so no row may hold it.
pub fn names_no_row(id: &[u8]) -> bool {
    id.len() == 16
        && id.iter().enumerate().all(|(i, b)| match i {
            6 | 8 => *b == 0x80,
            9 => true,
            _ => *b == 0,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No key is stored that names nobody, that is no identifier, that is of
    /// another entity, or that is its entity's identifier of no row
    /// (payday's `pdid.Mint`).
    #[test]
    fn a_key_is_one_this_app_could_make() {
        let mut d = Domains::default();
        d.register("app.Robot", 7, "robot").unwrap();
        d.register("app.Cell", 10, "cell").unwrap();
        let refused = |id: &[u8]| d.check_id(id, 7).unwrap_err().message;
        assert!(d.check_id(&paydirt::mint(7), 7).is_ok());
        assert_eq!(
            refused(&[0; 16]),
            "id: that one names nobody, so nothing may hold it"
        );
        assert_eq!(refused(&[1; 3]), "id: expected sixteen bytes");
        assert!(refused(&[1; 16]).ends_with("is not an identifier this app makes"));
        assert!(refused(&paydirt::mint(10)).starts_with("id: names a "));
        let mut none = [0; 16];
        (none[6], none[8], none[9]) = (0x80, 0x80, 7);
        assert!(
            refused(&none).starts_with("id: that one names no "),
            "{}",
            refused(&none)
        );
        // One bit more is an identifier like any other.
        none[15] = 1;
        assert!(d.check_id(&none, 7).is_ok());
    }
}
