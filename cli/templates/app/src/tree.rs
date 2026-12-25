//! Schema-derived command paths. Help and completion work before opening a connection.
use crate::operator::Result;
use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
};

pub type Handler = for<'a> fn(
    &'a HttpClient,
    &'a ClientConfig,
    &'a [String],
) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>;
#[derive(Clone)]
pub enum Command {
    Rpc { entity: String, rpc: String },
    Custom(Handler),
    /// `payday.ResourceService/Search`: the `search` command, at the top of
    /// the tree when an entity of it declares a search. Mounted under another
    /// word with `add`, where an entity of the app's own keeps `search`.
    Search,
}
pub struct Tree {
    routes: BTreeMap<String, Command>,
    aliases: BTreeMap<String, String>,
    hidden: BTreeSet<String>,
    qualified: BTreeMap<String, String>,
    /// Each entity of the tree by the word of its group, which `search --type`
    /// names it by.
    entities: BTreeMap<String, String>,
    /// The entities of the app that declare a search (`(payday.entity).search`).
    searched: BTreeSet<String>,
    /// The format when no `-o` is given: a built-in one, a name of `formats` or
    /// a `template=...`. `pretty` unless the app says another.
    pub default: String,
    /// The formats the app adds to `-o`, or puts in the place of one a person
    /// reads: `pretty`, `table` or `wide`. The ones a script reads are not the
    /// app's to replace; see [`Tree::check`].
    pub formats: BTreeMap<String, fn(&Value) -> Result<String>>,
    /// How one message type is shown when no `-o` is given, and only then.
    pub renderers: BTreeMap<String, fn(&Value) -> Result<String>>,
    pub columns: BTreeMap<String, Vec<(&'static str, &'static str)>>,
}
/// The formats every app's `-o` takes, beside `template=...`.
pub const BUILTIN_FORMATS: [&str; 7] = [
    "pretty",
    "json",
    "prototext",
    "protojson",
    "name",
    "table",
    "wide",
];
fn below(path: &str, group: &str) -> bool {
    path == group
        || path
            .strip_prefix(group)
            .is_some_and(|rest| rest.starts_with('/'))
}
fn valid(path: &str) -> bool {
    path.split('/').all(|word| {
        !word.is_empty() && !word.starts_with('-') && !word.chars().any(char::is_whitespace)
    })
}
#[allow(dead_code)]
impl Tree {
    pub fn packages(policies: &paydirt_store::Policies) -> BTreeSet<&str> {
        policies
            .iter()
            .filter(|(_, p)| !p.methods.is_empty())
            .filter_map(|(n, _)| n.rsplit_once('.').map(|(package, _)| package))
            .collect()
    }
    pub fn new(policies: &paydirt_store::Policies) -> Result<Self> {
        Self::new_in(policies, &[])
    }
    pub fn new_in(policies: &paydirt_store::Policies, packages: &[&str]) -> Result<Self> {
        let mut tree = Self {
            routes: Default::default(),
            aliases: Default::default(),
            hidden: Default::default(),
            qualified: Default::default(),
            entities: Default::default(),
            searched: __APP_CRATE__::storage::SEARCH_TABLE
                .map(serde_json::from_str::<Vec<Value>>)
                .transpose()?
                .unwrap_or_default()
                .iter()
                .filter_map(|n| n["entity"].as_str().map(str::to_owned))
                .collect(),
            default: "pretty".into(),
            formats: Default::default(),
            renderers: Default::default(),
            columns: Default::default(),
        };
        let entities: Vec<_> = policies
            .iter()
            .filter(|(n, p)| {
                !p.methods.is_empty()
                    && n.rsplit_once('.')
                        .is_some_and(|(pkg, _)| packages.is_empty() || packages.contains(&pkg))
            })
            .collect();
        let mut counts = BTreeMap::new();
        for (n, _) in &entities {
            *counts
                .entry(n.rsplit('.').next().unwrap().to_lowercase())
                .or_insert(0) += 1;
        }
        for (n, p) in entities {
            let qualified = n.to_lowercase();
            let word = n.rsplit('.').next().unwrap().to_lowercase();
            let path = if counts[&word] == 1 {
                word
            } else {
                qualified.clone()
            };
            for (rpc, m) in &p.methods {
                if m["client_stream"] == true || m.get("closed").is_some() {
                    continue;
                }
                let route = format!("{path}/{}", rpc.to_lowercase());
                tree.add(
                    &route,
                    Command::Rpc {
                        entity: n.clone(),
                        rpc: rpc.clone(),
                    },
                )?;
                if rpc == "List" {
                    tree.alias(&format!("{path}/ls"), &route)?;
                }
            }
            if qualified != path && tree.exists(&path) {
                tree.alias(&qualified, &path)?;
            }
            tree.entities.insert(path.clone(), n.clone());
            tree.qualified.insert(qualified, path);
        }
        // `search` exactly when an entity of the tree declares one, the way an
        // entity has `list` exactly when it declared one; an entity called
        // `search` keeps the word.
        if tree.entities.values().any(|e| tree.searched.contains(e)) && !tree.exists("search") {
            tree.add("search", Command::Search)?;
        }
        Ok(tree)
    }
    /// Refuses a tree that names a format wrongly: one whose `formats` replaces
    /// a format a script reads, which is the same document in every app, or
    /// whose `default` is no format. `operator::run_tree` asks it first, so an
    /// app that got one wrong is refused whatever command was typed.
    pub fn check(&self) -> Result<()> {
        for name in ["json", "protojson", "prototext", "name"] {
            if self.formats.contains_key(name) {
                return Err(format!(
                    "Tree::formats replaces {name:?}, which means the same in every app, \
                     since a script reads it: give the format a name of its own"
                )
                .into());
            }
        }
        crate::operator::check_output(self, &self.default)
            .map_err(|e| format!("Tree::default: {e}").into())
    }
    /// The names `-o` takes, as its help and its refusal list them: the
    /// built-in ones, what the app added, and the one that is a prefix.
    pub fn format_names(&self) -> String {
        let mut names = BUILTIN_FORMATS.to_vec();
        names.extend(
            self.formats
                .keys()
                .map(String::as_str)
                .filter(|n| !BUILTIN_FORMATS.contains(n)),
        );
        names.push("template=...");
        names.join(", ")
    }
    /// The entity the group `word` -- or an alias of it -- is the commands of.
    pub fn entity(&self, word: &str) -> Option<&str> {
        self.entities
            .get(&self.canonical(&word.to_lowercase()))
            .map(String::as_str)
    }
    /// The word of each entity of the tree that declares a search.
    pub fn searched_words(&self) -> Vec<&str> {
        self.entities
            .iter()
            .filter(|(_, e)| self.searched.contains(*e))
            .map(|(w, _)| w.as_str())
            .collect()
    }
    fn canonical(&self, path: &str) -> String {
        let mut path = path.to_owned();
        // Alias destinations are registered as canonical paths. An aliased group may itself contain aliases.
        loop {
            let found = self
                .aliases
                .iter()
                .filter(|(name, _)| below(&path, name))
                .max_by_key(|(name, _)| name.len());
            let Some((name, destination)) = found else {
                return path;
            };
            path = format!("{destination}{}", &path[name.len()..]);
        }
    }
    fn exists(&self, path: &str) -> bool {
        let dest = self.canonical(path);
        self.routes.keys().any(|p| below(p, &dest))
    }
    fn available(&self, path: &str) -> Result<()> {
        if !valid(path) {
            return Err(format!("invalid command word {path}").into());
        }
        if self.exists(path) {
            return Err(format!("{path} already runs {}", self.canonical(path)).into());
        }
        let mut parents = path;
        while let Some((prefix, _)) = parents.rsplit_once('/') {
            if self.routes.contains_key(&self.canonical(prefix))
                || self.aliases.contains_key(prefix)
            {
                return Err(format!("command {prefix} already exists").into());
            }
            parents = prefix;
        }
        Ok(())
    }
    pub fn add(&mut self, path: &str, cmd: Command) -> Result<()> {
        self.available(path)?;
        self.routes.insert(path.into(), cmd);
        Ok(())
    }
    pub fn replace(&mut self, path: &str, cmd: Command) -> Result<()> {
        let key = self.canonical(path);
        *self
            .routes
            .get_mut(&key)
            .ok_or_else(|| format!("unknown command {path}"))? = cmd;
        Ok(())
    }
    pub fn alias(&mut self, alias: &str, path: &str) -> Result<()> {
        if !self.exists(path) {
            return Err(format!("nothing to alias at {path}").into());
        }
        let target = self.canonical(path);
        if self.canonical(alias) == target {
            return Ok(());
        }
        self.available(alias)?;
        if below(alias, &target) {
            return Err("an alias cannot point to its ancestor".into());
        }
        self.aliases.insert(alias.into(), target);
        Ok(())
    }
    /// Install sibling aliases together, including aliases for entity groups.
    pub fn aliases(&mut self, path: &str, words: &[&str]) -> Result<()> {
        if words.is_empty() {
            return Err("no alias to give".into());
        }
        let original = self.aliases.clone();
        for word in words {
            if word.contains('/') || !valid(word) {
                self.aliases = original;
                return Err(format!("invalid alias {word}").into());
            }
            let alias = path.rsplit_once('/').map_or_else(
                || word.to_string(),
                |(parent, _)| format!("{parent}/{word}"),
            );
            if let Err(e) = self.alias(&alias, path) {
                self.aliases = original;
                return Err(e);
            }
        }
        Ok(())
    }
    /// Register a command and its sibling words atomically. Replacements keep existing aliases.
    pub fn add_with_aliases(&mut self, path: &str, cmd: Command, words: &[&str]) -> Result<()> {
        self.add(path, cmd)?;
        if !words.is_empty()
            && let Err(e) = self.aliases(path, words)
        {
            self.routes.remove(path);
            return Err(e);
        }
        Ok(())
    }
    pub fn replace_with_aliases(&mut self, path: &str, cmd: Command, words: &[&str]) -> Result<()> {
        let key = self.canonical(path);
        if !self.routes.contains_key(&key) {
            return Err(format!("unknown command {path}").into());
        }
        if !words.is_empty() {
            self.aliases(path, words)?;
        }
        self.replace(path, cmd)
    }
    pub fn hide(&mut self, path: &str) -> Result<()> {
        if !self.exists(path) {
            return Err(format!("nothing to hide at {path}").into());
        }
        self.hidden.insert(path.into());
        Ok(())
    }
    pub fn drop_path(&mut self, path: &str) -> Result<()> {
        if !self.exists(path) {
            return Err(format!("unknown command {path}").into());
        }
        let target = self.canonical(path);
        self.routes.retain(|r, _| !below(r, &target));
        self.aliases
            .retain(|a, t| !below(t, &target) && !below(a, &target));
        Ok(())
    }
    pub fn mount(&mut self, prefix: &str, package: &str) -> Result<()> {
        let base = format!("{}.", package.to_lowercase());
        let mut pending = Vec::new();
        for (qualified, group) in &self.qualified {
            let Some(short) = qualified.strip_prefix(&base) else {
                continue;
            };
            for (p, cmd) in self.routes.iter().filter(|(p, _)| below(p, group)) {
                let path = format!("{prefix}/{short}{}", &p[group.len()..]);
                self.available(&path)?;
                pending.push((path, cmd.clone()));
            }
        }
        if pending.is_empty() {
            return Err(format!("unknown package {package}").into());
        }
        let mut mounted_aliases = Vec::new();
        for (qualified, group) in &self.qualified {
            if let Some(short) = qualified.strip_prefix(&base) {
                for (alias, target) in &self.aliases {
                    if let Some(suffix) = alias.strip_prefix(&(group.to_owned() + "/"))
                        && below(target, group)
                    {
                        let name = format!("{prefix}/{short}/{suffix}");
                        self.available(&name)?;
                        mounted_aliases
                            .push((name, format!("{prefix}/{short}{}", &target[group.len()..])));
                    }
                }
            }
        }
        self.routes.extend(pending);
        self.aliases.extend(mounted_aliases);
        Ok(())
    }
    pub fn complete(&self, path: &str) -> Vec<String> {
        let key = self.canonical(path);
        if let Some(cmd) = self.routes.get(&key) {
            let mut flags = vec!["--help", "--in", "--out", "--tz", "-o"];
            match cmd {
                Command::Rpc { rpc, .. } => match rpc.as_str() {
                    "List" => flags.extend(["--next", "--order", "--reverse", "--size"]),
                    "Watch" => flags.push("--retry"),
                    _ => flags.push("--files-for"),
                },
                Command::Search => flags.extend([
                    "--field", "--label-key", "--limit", "--match", "--type", "-f", "-n", "-t",
                ]),
                Command::Custom(_) => {}
            }
            flags.sort_unstable();
            return flags.into_iter().map(str::to_owned).collect();
        }
        let prefix = if key.is_empty() {
            String::new()
        } else {
            format!("{key}/")
        };
        self.routes
            .keys()
            .filter(|p| !self.hidden.iter().any(|h| below(p, h)))
            .filter_map(|p| p.strip_prefix(&prefix)?.split('/').next())
            .map(str::to_owned)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    pub fn complete_words(&self, words: &[String]) -> Vec<String> {
        let path = words.join("/");
        if words.is_empty() || self.exists(&path) {
            return self.complete(&path);
        }
        let (partial, parents) = words.split_last().unwrap();
        self.complete(&parents.join("/"))
            .into_iter()
            .filter(|w| w.starts_with(partial))
            .collect()
    }
    pub fn select<'a, 'b>(
        &'a self,
        args: &'b [String],
    ) -> Result<Option<(&'a Command, &'b [String])>> {
        let mut path = String::new();
        for i in 0..=args.len() {
            let key = self.canonical(&path);
            let next = args.get(i).map(String::as_str);
            let help = matches!(next, Some("--help" | "-h"));
            if let Some(cmd) = self.routes.get(&key) {
                if !help {
                    return Ok(Some((cmd, &args[i..])));
                }
                // The help of --tz names the variable this app reads the zone
                // from when no --tz is given (`operator::zone_variable`), and
                // that of -o what it takes in this app.
                let flags: Vec<String> = self
                    .complete(&path)
                    .into_iter()
                    .map(|f| {
                        if f == "--tz" {
                            format!("--tz [${}]", crate::operator::zone_variable())
                        } else if f == "-o" {
                            format!(
                                "-o [one of: {} (default {})]",
                                self.format_names(),
                                self.default
                            )
                        } else {
                            f
                        }
                    })
                    .collect();
                println!("{} {}", path.replace('/', " "), flags.join(" "));
                return Ok(None);
            }
            if help || next.is_none() {
                let mut names = self.complete(&path);
                if path.is_empty() {
                    names.extend(["completion".into(), "config".into()]);
                    names.sort();
                }
                if names.is_empty() {
                    return Err(format!("unknown command {path}").into());
                }
                println!("{}", names.join(" "));
                return Ok(None);
            }
            if i > 0 {
                path.push('/');
            }
            path.push_str(&next.unwrap().to_lowercase());
        }
        Err(format!("unknown command {path}").into())
    }
}
