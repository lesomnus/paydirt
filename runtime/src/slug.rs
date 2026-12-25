//! The name a person writes for a row, `@[TENANT/]ALIAS[#KIND]` (payday's
//! `slug`). On the wire a name is a structured reference; this is what a
//! credential, a config file or a command line holds.
use crate::{Fault, domain::Domains, naming};

/// A name for one row. The tenant and the kind may be left to who reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slug {
    tenant: Option<String>,
    alias: String,
    /// 0 where nothing is said.
    domain: u8,
}

/// Why a text is no name, by the part that is wrong.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Alias(String),
    Tenant(String),
    /// The word after the `#` is no kind of thing here.
    NoSuchDomain(String),
    /// It names another kind of thing than is wanted.
    Domain(String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Alias(why) => write!(f, "alias: {why}"),
            Self::Tenant(why) => write!(f, "tenant: {why}"),
            Self::NoSuchDomain(why) | Self::Domain(why) => f.write_str(why),
        }
    }
}
impl std::error::Error for Error {}
impl From<Error> for Fault {
    fn from(e: Error) -> Self {
        Fault::invalid(e.to_string())
    }
}

/// Whether `text` is marked as a name rather than an identifier. An alias may
/// have the shape of a UUID, so the mark is the only thing that tells.
pub fn is(text: &str) -> bool {
    text.trim_start().starts_with('@')
}

impl Slug {
    /// An empty `tenant` and a `domain` of 0 are left to the reader.
    pub fn new(tenant: &str, alias: &str, domain: u8) -> Result<Self, Error> {
        let tenant = (!tenant.is_empty()).then_some(tenant);
        Self::of(tenant, alias, domain)
    }
    fn of(tenant: Option<&str>, alias: &str, domain: u8) -> Result<Self, Error> {
        Ok(Self {
            tenant: tenant
                .map(naming::parse)
                .transpose()
                .map_err(|e| Error::Tenant(e.message))?,
            alias: naming::parse(alias).map_err(|e| Error::Alias(e.message))?,
            domain,
        })
    }
    /// Reads a name as it is written. The `@` may be left out where nothing
    /// but a name is expected; a part that is announced and missing may not.
    pub fn parse(text: &str, domains: &Domains) -> Result<Self, Error> {
        let text = text.trim();
        let text = text.strip_prefix('@').unwrap_or(text);
        let (name, domain) = match text.split_once('#') {
            None => (text, 0),
            Some((name, kind)) => {
                // A word that is not ASCII is looked up as it is written.
                let mut kind = kind.trim().to_owned();
                if kind.is_ascii() {
                    kind.make_ascii_lowercase();
                }
                let domain = domains.domain_of(&kind).ok_or_else(|| {
                    let names: Vec<_> = domains.entries().map(|(_, n)| n).collect();
                    Error::NoSuchDomain(format!(
                        "unknown kind {kind:?}. Expected one of {}",
                        names.join(", ")
                    ))
                })?;
                (name, domain)
            }
        };
        match name.split_once('/') {
            Some((tenant, alias)) => Self::of(Some(tenant), alias, domain),
            None => Self::of(None, name, domain),
        }
    }
    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }
    pub fn alias(&self) -> &str {
        &self.alias
    }
    /// The kind it says it names, and 0 where it says none.
    pub fn domain(&self) -> u8 {
        self.domain
    }
    /// The name read where a `want` is expected: one that says another kind is
    /// refused, and not obeyed.
    pub fn expect(mut self, want: u8, domains: &Domains) -> Result<Self, Error> {
        if self.domain != 0 && self.domain != want {
            return Err(Error::Domain(format!(
                "{} names a {}, and this is a {}",
                self.written(domains),
                domains.name(self.domain),
                domains.name(want)
            )));
        }
        self.domain = want;
        Ok(self)
    }
    /// The one way it is written, with its `@`.
    pub fn written(&self, domains: &Domains) -> String {
        let mut out = String::from("@");
        if let Some(tenant) = &self.tenant {
            out.push_str(tenant);
            out.push('/');
        }
        out.push_str(&self.alias);
        if self.domain != 0 {
            out.push('#');
            out.push_str(&domains.name(self.domain));
        }
        out
    }
}
