//! A deployment's search index in OpenSearch (docs/guide/search.md §15):
//! payday's `search/searchopensearch`, an [`Engine`] and every ability a
//! search asks for beside it, over the cluster's HTTP API. OpenSearch with
//! nori, the Korean analyzer, which splits what was written and what a person
//! types into the words they are made of -- 웹서버 into 웹 and 서버, 의자를
//! into 의자 -- and the image to run it in is payday's `deploy/opensearch`.
//!
//! An app links it with the `search-opensearch` feature and [`register`]s it
//! before it builds the engine its deployment names; a generated app does
//! both. A deployment names it in `app.json`:
//!
//! ```json
//! "search": {"engine": "opensearch", "options": {
//!   "addrs": ["https://search-0:9200", "https://search-1:9200"],
//!   "username": "app", "password_file": "/run/secrets/search",
//!   "ca_file": "/etc/app/search-ca.pem", "index": "app"}}
//! ```
//!
//! See [`Config`] for each option, and what is refused as the process starts.
//!
//! # Indexes
//!
//! One index of each type, behind an alias, under the prefix `index` names
//! (`app` here):
//!
//! ```text
//! app-robot                       the alias of the index of robots that answers
//! app-robot-20261205090000123456  that index: the type, and when its generation was begun
//! app-_20261205090000123456       its generation's marker: what it was made for
//! app-_answering                  the alias every index that answers carries, which a search asks
//! app-_filling                    the alias on the marker of a generation being filled
//! ```
//!
//! A generation is one index of each type, made again together and swapped in
//! together: Begin makes a marker, an index of a type is made by the first
//! write that has a document of it, and Swap moves every alias in one request.
//! A document's fields are named by number -- `f5` for the string at field 5,
//! `m7` for the entries of the map at 7, `id` for the identifier -- so an index
//! needs nothing of an app's schema, and a field renamed is the same field.
//! Every text field is kept five ways (`index.json`): by nori's words, whole
//! (`.head`, the first 1024 UTF-16 units), as each pair of adjacent letters
//! (`.gram`), as the starts of its words (`.prefix`), and as plain words for a
//! letter mistyped (`.plain`).
//!
//! # Writes and versions
//!
//! Every write reaches every generation the cluster lists as it begins,
//! carries its version as an external one, and a removal is a document of its
//! own, a tombstone, rather than a delete OpenSearch would forget a minute
//! later. A row OpenSearch cannot hold is refused whole, with an error that
//! names it and the limit, rather than indexed in part.
//!
//! # Searching
//!
//! Every condition of a query is a filter and never a score, the unspecified
//! mode's order is made of constant scores, and no word is expanded into some
//! of the terms near it chosen across the index: neither what is answered nor
//! its order says anything of documents the caller cannot read.
//!
//! # The account
//!
//! The account a deployment signs in with needs, on the cluster, writing in
//! bulk, and on the indexes under its prefix, everything:
//!
//! ```text
//! PUT _plugins/_security/api/roles/app
//! {"cluster_permissions": ["indices:data/write/bulk"],
//!  "index_permissions": [{"index_patterns": ["app-*"], "allowed_actions": ["indices_all"]}]}
//! ```
//!
//! Nothing is asked of the cluster's state: indexes are listed by asking for
//! `app-*` itself, a removal's tenant by a GET of the document rather than
//! `_mget`, and a tenant's documents taken out by a search and a bulk delete
//! rather than `_delete_by_query`. Two deployments sharing a cluster take two
//! prefixes, neither of which is the other's and a dash.
//!
//! # When the cluster does not answer
//!
//! Every call answers an error: a search is Unavailable, and what a write
//! changed waits in the queue. A node that does not answer is passed over for
//! the next one in `addrs`. The cluster's error is answered as it is, and can
//! hold what was asked, which is why nothing here logs what a search or a
//! write was answered; the one thing said in the log is indexes it meant to
//! remove and could not.
mod client;
mod find;
mod names;
mod reindex;
#[cfg(test)]
mod tests;
mod write;

use super::engine::{Engine, Error, Options, register_engine};
use crate::reach::{Failed, reach};
use client::{Client, Fail};
pub use client::{Sent, Wrap};
use serde_json::{Map, Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// What a deployment names this engine by, in `search.engine`.
pub const NAME: &str = "opensearch";

/// How long a call to the cluster may take, every request of it: the default
/// and the most a deployment may set. payday's contract has every write land
/// within a minute of when it began, or not at all, which is what lets the
/// second write of a removal, a grace later, come after every put that was on
/// its way.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Registers this engine under [`NAME`], so that a deployment selects it by
/// naming it in `search.engine`. Called once, before the engine is built.
pub fn register() -> Result<(), String> {
    register_engine(NAME, |options| {
        Box::pin(async move {
            let c = Config::decode(&options)?;
            Ok(Arc::new(OpenSearch::open(c).await?) as Arc<dyn Engine>)
        })
    })
}

/// What is said of a call that was out of time.
const LATE: &str = "opensearch: the cluster did not answer within the call's deadline";

/// Where a line of the adapter's log goes.
pub type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// What a deployment tells the adapter, as `search.options`.
///
/// The password and the CA are written out, or named by a file:
/// `password_file` and `ca_file`, which this adapter reads once, as the engine
/// is built -- a file's content without one trailing newline (`\n` or
/// `\r\n`) and nothing else trimmed, a file that is not there, not a regular
/// file, empty or over 1 MiB refused, naming the option and the path and never
/// what it holds.
#[derive(Clone, Default)]
pub struct Config {
    /// The cluster's nodes, each as `https://host:9200`. A request that one
    /// does not answer goes to the next.
    pub addrs: Vec<String>,
    /// Who the security plugin's basic authentication signs in. A password
    /// is refused with a node at `http://` that is not on this host's
    /// loopback (`localhost`, 127.0.0.0/8, ::1): it would cross the network
    /// in the clear.
    pub username: String,
    pub password: String,
    /// The path of a file whose content is the password. Not with `password`.
    pub password_file: String,
    /// The PEM bundle the nodes' certificates chain to; empty is the
    /// system's.
    pub ca: String,
    /// The path of a file holding that bundle. Not with `ca`.
    pub ca_file: String,
    /// What this deployment's index names begin with, and what makes them
    /// this deployment's: lower-case letters, digits, `-` and `.`, from a
    /// letter, and not ending in `-` or `.`. Required, with no default.
    pub index: String,
    /// How long a call may take, every request it makes; zero is
    /// [`DEFAULT_TIMEOUT`], which is also the most it may be. Written as
    /// `30s`, `1m`, `1m30s`.
    pub timeout: Duration,
    /// Leaves out, of the unspecified mode, a value found by holding only
    /// some of the words of what was typed: right for an app that puts what
    /// is found into a list it filters, orders and counts itself. It changes
    /// what a search asks and nothing of what is indexed.
    pub every_word: bool,
    /// Makes a write refresh the shards it wrote to at once
    /// (`refresh=true`) and answer then, rather than wait for the index's
    /// next refresh (`refresh=wait_for`, up to a second). Either way what a
    /// write wrote is found when it answers; what differs is who pays.
    pub force_refresh: bool,
    /// Sees every request the adapter sends, and may hold or lose it: a
    /// test's way to see what the cluster was asked. Not configuration.
    pub wrap: Option<Arc<dyn Wrap>>,
    /// Where the adapter says the little it says: indexes it meant to remove
    /// and could not. None is standard error. Not configuration.
    pub log: Option<Log>,
}

impl Config {
    /// The options a deployment wrote. A key there is no option for is
    /// refused, as is a value of the wrong kind, by the option it is for.
    pub fn decode(options: &Options) -> Result<Self, String> {
        let mut c = Self::default();
        let text = |k: &str, v: &Value| -> Result<String, String> {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("search.options.{k}: {v} is not a string"))
        };
        for (k, v) in options {
            match k.as_str() {
                "addrs" => {
                    let vs = v.as_array().ok_or_else(|| {
                        format!("search.options.addrs: {v} is not a list of addresses")
                    })?;
                    c.addrs = vs
                        .iter()
                        .map(|v| text("addrs", v))
                        .collect::<Result<_, _>>()?;
                }
                "username" => c.username = text(k, v)?,
                "password" => c.password = text(k, v)?,
                "password_file" => c.password_file = text(k, v)?,
                "ca" => c.ca = text(k, v)?,
                "ca_file" => c.ca_file = text(k, v)?,
                "index" => c.index = text(k, v)?,
                "timeout" => {
                    c.timeout = duration(&text(k, v)?)
                        .map_err(|e| format!("search.options.timeout: {e}"))?
                }
                "every_word" | "force_refresh" => {
                    let b = v
                        .as_bool()
                        .ok_or_else(|| format!("search.options.{k}: {v} is not true or false"))?;
                    if k == "every_word" {
                        c.every_word = b;
                    } else {
                        c.force_refresh = b;
                    }
                }
                _ => {
                    return Err(format!(
                        "search.options.{k}: is no option of opensearch's; it has addrs, username, password, password_file, ca, ca_file, index, timeout, every_word and force_refresh"
                    ));
                }
            }
        }
        Ok(c)
    }

    /// This with the password and the CA its files hold, read now, as the
    /// configuration reads a file into a value: so a file means here what it
    /// means to every other setting.
    fn read_files(mut self) -> Result<Self, String> {
        if !self.password.is_empty() && !self.password_file.is_empty() {
            return Err(
                "password and password_file: both are said; say the password one way".into(),
            );
        }
        if !self.ca.is_empty() && !self.ca_file.is_empty() {
            return Err("ca and ca_file: both are said; say the CA one way".into());
        }
        if !self.password_file.is_empty() {
            if self.username.is_empty() {
                return Err(
                    "password_file: is set and username is not; a password signs in as somebody"
                        .into(),
                );
            }
            self.password = read_file("password_file", &self.password_file)?;
        }
        if !self.ca_file.is_empty() {
            let v = read_file("ca_file", &self.ca_file)?;
            if !reqwest::Certificate::from_pem_bundle(v.as_bytes()).is_ok_and(|c| !c.is_empty()) {
                return Err(format!(
                    "ca_file: {} holds no PEM certificate",
                    self.ca_file
                ));
            }
            self.ca = v;
        }
        Ok(self)
    }
}

/// The most read of a file `password_file` or `ca_file` names: 1 MiB, room
/// for a system's whole CA bundle.
const MAX_FILE: u64 = 1 << 20;

/// The content of the file at `path`, which option `name` names: a regular
/// file of at most [`MAX_FILE`] bytes, without one trailing `\n` or `\r\n`
/// and nothing else trimmed, and not empty. An error names the option and
/// the path and nothing the file holds.
fn read_file(name: &str, path: &str) -> Result<String, String> {
    use std::io::Read;
    // Looked at before it is opened: opening a FIFO blocks, and a device may
    // never end.
    let meta = std::fs::metadata(path).map_err(|e| format!("{name}: {path}: {e}"))?;
    if !meta.is_file() {
        return Err(format!("{name}: {path} is not a regular file"));
    }
    let mut b = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(MAX_FILE + 1).read_to_end(&mut b))
        .map_err(|e| format!("{name}: read {path}: {e}"))?;
    if b.len() as u64 > MAX_FILE {
        return Err(format!(
            "{name}: {path} is over the {MAX_FILE} bytes read of it"
        ));
    }
    let s = String::from_utf8(b).map_err(|_| format!("{name}: {path} is not UTF-8 text"))?;
    let s = s
        .strip_suffix("\r\n")
        .or_else(|| s.strip_suffix('\n'))
        .unwrap_or(&s);
    if s.is_empty() {
        return Err(format!("{name}: {path} holds nothing"));
    }
    Ok(s.to_owned())
}

/// A duration as Go writes one: numbers each with a unit, `h`, `m`, `s`,
/// `ms`, `us` or `ns` -- `30s`, `1m30s`, `1.5s`.
fn duration(s: &str) -> Result<Duration, String> {
    let wrong = || format!("{s:?} is not a duration such as 30s or 1m");
    let mut rest = s;
    let mut total = 0f64;
    if rest.is_empty() {
        return Err(wrong());
    }
    while !rest.is_empty() {
        let n = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .ok_or_else(wrong)?;
        let value: f64 = rest[..n].parse().map_err(|_| wrong())?;
        rest = &rest[n..];
        let u = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = match &rest[..u] {
            "h" => 3600.0,
            "m" => 60.0,
            "s" => 1.0,
            "ms" => 1e-3,
            "us" | "µs" => 1e-6,
            "ns" => 1e-9,
            _ => return Err(wrong()),
        };
        total += value * unit;
        rest = &rest[u..];
    }
    Ok(Duration::from_secs_f64(total))
}

/// Whether `s` can begin every index name of a deployment: lower case, from
/// a letter, and nothing OpenSearch would read as a pattern, a date math
/// expression or a name of its own.
fn prefix_name(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'.' || c == b'-')
}

/// A deployment's search engine on an OpenSearch cluster: an [`Engine`] that
/// removes a tenant's documents, makes its index again, counts, and removes
/// its indexes. Clones are one engine; many processes may use one cluster at
/// once, since it keeps nothing of the cluster's between calls.
#[derive(Clone)]
pub struct OpenSearch {
    c: Arc<Client>,
    prefix: String,
    log: Log,
    every_word: bool,
    /// What a write's bulk says of a refresh: `wait_for`, or `true`.
    refresh: &'static str,
    /// The most hits one search asks for: [`find::RESULT_WINDOW`], but in a
    /// test.
    window: usize,
    /// Laid over what each index is made with: a test's.
    settings: Arc<Map<String, Value>>,
}

impl OpenSearch {
    /// The engine `c` describes. It asks the cluster nothing; [`Self::open`]
    /// is this and one request that signs the account in.
    pub fn new(c: Config) -> Result<Self, String> {
        Self::with(c, Map::new(), find::RESULT_WINDOW)
    }

    fn with(c: Config, settings: Map<String, Value>, window: usize) -> Result<Self, String> {
        if c.index.is_empty() {
            return Err("index: names no prefix; say what this deployment's index names begin with, such as `app`".into());
        }
        if c.timeout > DEFAULT_TIMEOUT {
            return Err(format!(
                "timeout: {:?} is longer than the minute a write must land within; say 1m or less",
                c.timeout
            ));
        }
        if !prefix_name(&c.index) || c.index.len() > 100 || c.index.ends_with(['-', '.']) {
            return Err(format!(
                "index: {:?} is not the start of an index name: lower-case letters, digits, `-` and `.`, from a letter and not ending in `-` or `.`",
                c.index
            ));
        }
        let c = c.read_files()?;
        let client = Client::new(&c)?;
        let log = c
            .log
            .clone()
            .unwrap_or_else(|| Arc::new(|line: &str| eprintln!("WARN {line}")));
        Ok(Self {
            c: Arc::new(client),
            prefix: c.index,
            log,
            every_word: c.every_word,
            refresh: if c.force_refresh { "true" } else { "wait_for" },
            window,
            settings: Arc::new(settings),
        })
    }

    /// [`Self::new`], and the first contact: the cluster is asked for this
    /// deployment's indexes, so that an address, a password or a CA that is
    /// wrong stops the process as it starts rather than at its first search.
    /// While no node answers it is asked again for a moment
    /// ([`crate::reach`]); what was refused is not.
    pub async fn open(c: Config) -> Result<Self, String> {
        let e = Self::new(c)?;
        reach("search.engine: opensearch", || e.contact()).await?;
        Ok(e)
    }

    /// [`Self::ping`], which says whether anything answered.
    async fn contact(&self) -> Result<(), Failed> {
        match tokio::time::timeout(self.c.timeout, self.list()).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(why)) => Err(Failed {
                said: why.to_string(),
                unreached: matches!(why, Fail::Unreached(_)),
            }),
            Err(_) => Err(Failed {
                said: LATE.into(),
                unreached: true,
            }),
        }
    }

    /// Asks the cluster for this deployment's indexes, which is what every
    /// write begins with: an answer says the cluster is there and lets this
    /// account read its own, whether it has made any or not.
    pub async fn ping(&self) -> Result<(), Error> {
        self.bounded(self.c.timeout, |_| async { self.list().await.map(drop) })
            .await
    }

    /// `f`, given until when it may take, and ended there: `d` from now.
    async fn bounded<T, F: Future<Output = Result<T, Fail>>>(
        &self,
        d: Duration,
        f: impl FnOnce(Instant) -> F,
    ) -> Result<T, Error> {
        Self::until(Instant::now() + d, f).await
    }

    /// `f`, given `until`, and ended there.
    async fn until<T, F: Future<Output = Result<T, Fail>>>(
        until: Instant,
        f: impl FnOnce(Instant) -> F,
    ) -> Result<T, Error> {
        match tokio::time::timeout_at(until.into(), f(until)).await {
            Ok(v) => v.map_err(Error::from),
            Err(_) => Err(Error::Failed(LATE.into())),
        }
    }

    /// What an index is made with: `index.json`, and on a marker, what the
    /// generation was made for.
    fn body(&self, shape: &str, marker: bool, aliases: &[String]) -> Value {
        let mut v: Value = serde_json::from_str(INDEX_JSON).expect("index.json is JSON");
        if marker {
            v["mappings"]["_meta"] =
                json!({"payday": {"shape": shape, "mapping": MAPPING_VERSION}});
        }
        for (k, x) in self.settings.iter() {
            v["settings"]["index"][k] = x.clone();
        }
        if !aliases.is_empty() {
            v["aliases"] = aliases.iter().map(|a| (a.clone(), json!({}))).collect();
        }
        v
    }

    /// Makes an index, and answers once its shard can take a write; whether
    /// it was made here or already was is the answer.
    ///
    /// A new index answers a write or a search with 503 until its primary
    /// shard is allocated: the cluster is asked to wait for that, and when it
    /// stopped waiting first, the index is asked until it answers.
    async fn create(&self, name: &str, body: &Value) -> Result<bool, Fail> {
        let v = match self
            .c
            .call(
                reqwest::Method::PUT,
                &format!("/{name}?wait_for_active_shards=1"),
                Some(body),
            )
            .await
        {
            Err(e) if e.is_type("resource_already_exists_exception") => return Ok(false),
            Err(e) => return Err(e.context(format!("make {name}"))),
            Ok(v) => v,
        };
        if v["shards_acknowledged"] == true {
            return Ok(true);
        }
        loop {
            match self
                .c
                .call(reqwest::Method::GET, &format!("/{name}/_count"), None)
                .await
            {
                Ok(_) => return Ok(true),
                Err(e) if e.is_status(503) => tokio::time::sleep(Duration::from_millis(200)).await,
                Err(e) => return Err(e.context(format!("wait for {name}"))),
            }
        }
    }
}

/// The version of what this adapter makes an index with -- the analyzers,
/// the fields, how a document is written into them -- recorded on each
/// generation's marker. An index made with another holds documents this
/// build would not find the same way, so its state answers a shape that is
/// not payday's, and the loop makes it again. Payday's, so that an index one
/// made is one the other reads.
const MAPPING_VERSION: i64 = 2;

/// What an index is made with: payday's `index.json`, to the byte.
const INDEX_JSON: &str = include_str!("index.json");

/// Microseconds from the start of year one to the Unix epoch.
const YEAR1: i64 = 62_135_596_800_000_000;

/// A document's version as OpenSearch keeps one: a non-negative long,
/// compared as a number. Microseconds since the start of year one, so that
/// order is kept for every time a version can be.
fn version(v: i64) -> Result<i64, String> {
    v.checked_add(YEAR1)
        .filter(|v| *v >= 0)
        .ok_or_else(|| format!("a version of {v} microseconds since 1970, before the year one, which no row is stamped with"))
}
