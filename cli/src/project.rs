use crate::{Result, generate, payday};
use serde_json::Value;
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use toml_edit::{DocumentMut, Item, TableLike};

pub(crate) fn buf() -> Command {
    Command::new(std::env::var_os("PAYDIRT_BUF").unwrap_or_else(|| "buf".into()))
}

pub fn forward(root: &Path, args: &[String]) -> Result<()> {
    if !root.join("buf.yaml").is_file() {
        return Err("project has no buf.yaml".into());
    }
    let status = buf().current_dir(root).args(args).status()?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("buf exited with {status}").into())
    }
}

pub fn entities(root: &Path) -> Result<()> {
    if payday::Schema::read(root)?.is_none() {
        return Err("missing paydirt.schema.json".into());
    }
    let work = tempfile::tempdir()?;
    generate::build(root, work.path())?;
    let policies: std::collections::BTreeMap<String, Value> = serde_json::from_slice(&fs::read(
        work.path().join("generated/storage/policies.json"),
    )?)?;
    println!("DOMAIN\tENTITY\tSCOPE");
    for (name, p) in policies {
        let e = &p["entity"];
        if let Some(domain) = e["domain"].as_u64() {
            let scope = if e.get("global").is_some() {
                "global"
            } else if e.get("tenant").is_some() {
                "tenant"
            } else {
                "tenanted"
            };
            println!("{domain}\t{name}\t{scope}");
        }
    }
    Ok(())
}

struct Edit {
    path: PathBuf,
    before: String,
    after: String,
}
struct Version {
    change: Option<String>,
    name: String,
    current: String,
    target: String,
}
#[derive(Default)]
struct Report {
    rows: Vec<Version>,
    edits: Vec<Edit>,
}

const APP: &str = include_str!("../templates/app/Cargo.toml.in");
const WORKER: &str = include_str!("../templates/sandbox/database/Cargo.toml");
const PAGE: &[(&str, &str, &str)] = &[
    ("@bufbuild/protobuf", "2.12.1", "2.16.0"),
    ("@bufbuild/protoc-gen-es", "2.12.1", "2.16.0"),
    ("@connectrpc/connect", "2.1.2", "2.3.0"),
    ("@connectrpc/connect-web", "2.1.2", "2.3.0"),
    // As payday's own floor at v0.2.0: an older one sends files to `/assets/`, where
    // a server on its default serves them at `/files/`, and has no `pdid.formerly`,
    // which `domains.ts` calls where the schema has a `formerly:`.
    ("@lesomnus/payday", "0.2.0", "0.2.0"),
    ("typescript", "5.9.3", "5.9.3"),
    ("vite", "7.2.0", "8.3.6"),
    ("@vitejs/plugin-react", "5.0.4", "5.0.4"),
];
fn dep_value<'a>(item: &'a Item, key: &str) -> Option<&'a str> {
    item.as_str()
        .filter(|_| key == "version")
        .or_else(|| item.get(key).and_then(Item::as_str))
}

// Retain custom sources, features and app-owned dependencies. Align the dependencies
// whose exact releases or revisions the generated runtime was built against.
fn cargo_group(
    actual: &mut dyn TableLike,
    template: &dyn TableLike,
    rows: &mut Vec<Version>,
    label: &str,
) {
    for (name, reference) in template.iter() {
        let Some(dep) = actual.get_mut(name) else {
            continue;
        };
        let (key, expected) = if let Some(rev) = dep_value(reference, "rev") {
            ("rev", rev)
        } else if let Some(v) = dep_value(reference, "version").filter(|s| s.starts_with('=')) {
            ("version", v)
        } else {
            continue;
        };
        if dep.get("path").is_some()
            || dep.get("git").and_then(Item::as_str) != reference.get("git").and_then(Item::as_str)
        {
            continue;
        }
        let Some(version) = dep_value(dep, key) else {
            continue;
        };
        rows.push(Version {
            change: (version != expected).then(|| expected.to_owned()),
            name: format!("{label} {name}"),
            current: version.to_owned(),
            target: expected.to_owned(),
        });
        if version != expected {
            if dep.is_str() {
                *dep = toml_edit::value(expected);
            } else if let Some(table) = dep.as_table_like_mut() {
                table.insert(key, toml_edit::value(expected));
            }
        }
    }
}
fn cargo(report: &mut Report, path: PathBuf, template: &str) -> Result<()> {
    let before = fs::read_to_string(&path)?;
    let mut doc = before.parse::<DocumentMut>()?;
    let target = template.parse::<DocumentMut>()?;
    let label = path.display().to_string();
    if let (Some(a), Some(b)) = (
        doc.get_mut("dependencies")
            .and_then(Item::as_table_like_mut),
        target.get("dependencies").and_then(Item::as_table_like),
    ) {
        cargo_group(a, b, &mut report.rows, &label);
    }
    if let Some(targets) = target.get("target").and_then(Item::as_table_like) {
        for (cfg, t) in targets.iter() {
            if let (Some(a), Some(b)) = (
                doc.get_mut("target")
                    .and_then(|d| d.get_mut(cfg))
                    .and_then(|d| d.get_mut("dependencies"))
                    .and_then(Item::as_table_like_mut),
                t.get("dependencies").and_then(Item::as_table_like),
            ) {
                cargo_group(a, b, &mut report.rows, &format!("{label} {cfg}"));
            }
        }
    }
    let after = doc.to_string();
    if before != after {
        report.edits.push(Edit {
            path,
            before,
            after,
        });
    }
    Ok(())
}
// The sandbox's page starts the server through `@lesomnus/payday/sandbox`
// (`sandbox/sandbox.js`), which asks more of both packages than the app's `ts/`
// page does. Each floor is also its target, and says why.
const SANDBOX_PAGE: &[(&str, &str, &str)] = &[
    (
        "@lesomnus/payday",
        "0.2.0",
        "sandbox/sandbox.js starts the server it is given with start({ server }), and an older one has no box.dev",
    ),
    (
        "@lesomnus/grpc-dgram",
        "0.1.4",
        "an older one drops a refusal's fields and reason, and does not ask for a door",
    ),
];
fn sandbox_page() -> Vec<(&'static str, &'static str, &'static str)> {
    PAGE.iter()
        .filter(|(name, ..)| SANDBOX_PAGE.iter().all(|(s, ..)| s != name))
        .copied()
        .chain(
            SANDBOX_PAGE
                .iter()
                .map(|&(name, floor, _)| (name, floor, floor)),
        )
        .collect()
}
const PAGE_GROUPS: [&str; 3] = ["dependencies", "devDependencies", "peerDependencies"];
// A declared range or an installed version below the floor. A range that is not
// a plain version (a tag, a path) is the app's own and is left alone.
fn below(version: &str, floor: &str) -> Result<bool> {
    let floor = semver::Version::parse(floor)?;
    let numeric = version.trim_start_matches(['^', '~', '=']);
    Ok(semver::Version::parse(numeric).is_ok_and(|v| v < floor))
}
fn installed(dir: &Path, name: &str) -> Result<Option<String>> {
    let manifest = dir.join("node_modules").join(name).join("package.json");
    if !manifest.is_file() {
        return Ok(None);
    }
    let v: Value = serde_json::from_slice(&fs::read(manifest)?)?;
    Ok(v["version"].as_str().map(str::to_owned))
}
fn page(report: &mut Report, path: PathBuf, floors: &[(&str, &str, &str)]) -> Result<()> {
    let before = fs::read_to_string(&path)?;
    let mut manifest: Value = serde_json::from_str(&before)?;
    let mut changed = false;
    for &(name, floor, target) in floors {
        for group in PAGE_GROUPS {
            let Some(declared) = manifest[group][name].as_str() else {
                continue;
            };
            let observed = installed(path.parent().unwrap(), name)?;
            let mut row = Version {
                change: None,
                name: format!("{} {name}", path.display()),
                current: format!(
                    "{declared} (installed {})",
                    observed.as_deref().unwrap_or("unknown")
                ),
                target: format!(">={floor}"),
            };
            if below(declared, floor)? {
                let numeric = declared.trim_start_matches(['^', '~', '=']);
                let prefix = &declared[..declared.len() - numeric.len()];
                row.change = Some(format!("{prefix}{target}"));
                manifest[group][name] = Value::String(format!("{prefix}{target}"));
                changed = true;
            }
            report.rows.push(row);
        }
    }
    if changed {
        report.edits.push(Edit {
            path,
            before,
            after: format!("{}\n", serde_json::to_string_pretty(&manifest)?),
        });
    }
    Ok(())
}
/// The sandbox's page packages, declared and installed, against what the
/// template's `sandbox.js` needs.
pub fn sandbox_floors(root: &Path) -> Result<()> {
    let dir = root.join("sandbox");
    let manifest: Value = serde_json::from_slice(&fs::read(dir.join("package.json"))?)?;
    for &(name, floor, why) in SANDBOX_PAGE {
        for group in PAGE_GROUPS {
            if let Some(declared) = manifest[group][name].as_str()
                && below(declared, floor)?
            {
                return Err(format!(
                    "sandbox/package.json asks for {name} {declared}, below {floor}: {why}. Run `paydirt upgrade`, then `npm install` in sandbox/"
                )
                .into());
            }
        }
        if let Some(version) = installed(&dir, name)?
            && below(&version, floor)?
        {
            return Err(format!(
                "sandbox/node_modules has {name} {version}, below {floor}: {why}. Run `npm install` in sandbox/"
            )
            .into());
        }
    }
    Ok(())
}
fn render_version(name: &str, mut cmd: Command, args: &[&str], target: &str) {
    let version = cmd
        .args(args)
        .stdin(Stdio::null())
        .output()
        .ok()
        .filter(|r| r.status.success())
        .map(|r| String::from_utf8_lossy(&r.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unavailable".into());
    println!("{name}\t{version}\t{target}");
}
fn inspect(root: &Path) -> Result<Report> {
    let mut report = Report::default();
    cargo(&mut report, root.join("Cargo.toml"), APP)?;
    let worker = root.join("sandbox/database/Cargo.toml");
    if worker.is_file() {
        cargo(&mut report, worker, WORKER)?;
    }
    for dir in ["", "ts"] {
        let p = root.join(dir).join("package.json");
        if p.is_file() {
            page(&mut report, p, PAGE)?;
        }
    }
    let p = root.join("sandbox/package.json");
    if p.is_file() {
        // An old layout is not brought up to the new page's floors, nor to the
        // general floor of a package the new page's are of: its own page files
        // do not use them. It is told to start again instead.
        let floors = match crate::sandbox::legacy(root) {
            Some(_) => PAGE
                .iter()
                .filter(|(name, ..)| SANDBOX_PAGE.iter().all(|(s, ..)| s != name))
                .copied()
                .collect(),
            None => sandbox_page(),
        };
        page(&mut report, p, &floors)?;
    }
    Ok(report)
}
pub fn versions(root: &Path) -> Result<()> {
    let report = inspect(root)?;
    println!("DEPENDENCY\tCURRENT\tSUPPORTED");
    println!(
        "paydirt-cli\t{}\t{}",
        env!("CARGO_PKG_VERSION"),
        env!("CARGO_PKG_VERSION")
    );
    render_version("buf", buf(), &["--version"], "1.72.0");
    render_version("cargo", Command::new("cargo"), &["--version"], "Rust 2024");
    render_version(
        "node",
        Command::new("node"),
        &["--version"],
        ">=22.12.0 for web",
    );
    for r in report.rows {
        println!("{}\t{}\t{}", r.name, r.current, r.target);
    }
    Ok(())
}

fn replace(path: &Path, contents: &str) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    temp.as_file()
        .set_permissions(fs::metadata(path)?.permissions())?;
    temp.write_all(contents.as_bytes())?;
    temp.persist(path)?;
    Ok(())
}
pub fn upgrade(root: &Path, dry: bool) -> Result<()> {
    let lock = fs::File::open(root.join("buf.yaml"))?;
    lock.lock()?;
    let report = inspect(root)?;
    if let Some(legacy) = crate::sandbox::legacy(root) {
        println!("{legacy}");
    }
    if report.edits.is_empty() {
        println!("Dependencies are current.");
        return Ok(());
    }
    for edit in &report.edits {
        println!("update {}", edit.path.display());
    }
    for row in &report.rows {
        if let Some(to) = &row.change {
            println!("  {}  {} -> {to}", row.name, row.current);
        }
    }
    if dry {
        return Ok(());
    }
    for (done, edit) in report.edits.iter().enumerate() {
        if let Err(err) = replace(&edit.path, &edit.after) {
            for prior in report.edits[..done].iter().rev() {
                replace(&prior.path, &prior.before)?;
            }
            return Err(err);
        }
    }
    Ok(())
}

pub fn schema_advice(root: &Path) -> Result<()> {
    let model = paydirt_model::Model::parse(&fs::read(root.join("generated/storage/model.json"))?)?;
    let policies: Value =
        serde_json::from_slice(&fs::read(root.join("generated/storage/policies.json"))?)?;
    account_advice(root, &policies)?;
    for e in &model.entities {
        let p = &policies[&e.name];
        let opts = &p["fields"];
        let people = e.fields.iter().any(|f| opts[&f.name]["personal"] == true);
        for f in &e.fields {
            let o = &opts[&f.name];
            if f.name == e.key
                || !f.target.is_empty()
                || o.get("personal").is_some()
                || o["secret"] == true
            {
                continue;
            }
            let parts: Vec<_> = f.name.split('_').collect();
            let personal = parts.iter().any(|s| {
                matches!(
                    *s,
                    "email"
                        | "phone"
                        | "address"
                        | "birthday"
                        | "passport"
                        | "ssn"
                        | "mobile"
                        | "surname"
                        | "tel"
                        | "telephone"
                        | "fax"
                        | "birth"
                        | "birthdate"
                        | "dob"
                        | "gender"
                        | "sex"
                        | "nationality"
                        | "nickname"
                        | "forename"
                        | "resident"
                        | "portrait"
                        | "avatar"
                        | "photo"
                )
            }) || parts.windows(2).any(|p| {
                (p[1] == "name"
                    && matches!(
                        p[0],
                        "first"
                            | "last"
                            | "given"
                            | "family"
                            | "full"
                            | "middle"
                            | "real"
                            | "legal"
                    ))
                    || p == ["national", "id"]
            });
            if personal || (people && f.kind == "STRING" && f.name != "alias") {
                println!(
                    "schema option: {}.{} should declare personal: true or personal: false",
                    e.name, f.name
                );
            }
        }
        if let Some(why) = p["entity"]["trail"]["off"]["why"].as_str() {
            for f in &e.fields {
                if opts[&f.name]["secret"] == true {
                    println!(
                        "schema option: {} is kept off the trail and holds a secret ({}), reason: {why}",
                        e.name, f.name
                    );
                }
            }
        }
    }
    let config: Value = serde_json::from_slice(&fs::read(root.join("app.json"))?)?;
    if let Some(w) = config.get("watch") {
        let broker = w["broker"]
            .as_str()
            .ok_or("wiring: watch.broker must be declared")?;
        if !matches!(broker, "memory" | "postgres" | "nats" | "none") {
            return Err(format!("wiring: unknown watch.broker {broker}").into());
        }
        if w.get("drain_every_ms").is_some_and(|v| !v.is_null())
            && (w["outbox"] != true
                || broker == "none"
                || w["drain_every_ms"].as_u64().unwrap_or(0) == 0)
        {
            return Err(
                "wiring: draining requires a broker, outbox and a positive drain_every_ms".into(),
            );
        }
        if w["outbox"] == true && broker == "none" {
            return Err("wiring: watch.outbox: true with watch.broker: none queues every change for a broker there is not".into());
        }
        if broker == "nats" && w["dsn"].as_str().unwrap_or_default().is_empty() {
            return Err("wiring: watch.dsn required for NATS".into());
        }
    }
    Ok(())
}

pub fn legacy_diagnostics(root: &Path) -> Result<()> {
    for (file, bytes) in generate::files(&root.join("proto"))? {
        if file.extension().is_none_or(|e| e != "proto") {
            continue;
        }
        let source = std::str::from_utf8(&bytes)?;
        for (n, line) in source.lines().enumerate() {
            let line = line.split("//").next().unwrap_or("");
            if line
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .any(|s| s == "impersonal")
                && line
                    .split("impersonal")
                    .nth(1)
                    .is_some_and(|s| s.trim_start().starts_with(':'))
            {
                return Err(format!("obsolete declaration in proto/{}:{}: replace impersonal: true with personal: false",file.display(),n+1).into());
            }
        }
    }
    Ok(())
}

fn account_advice(root: &Path, policies: &Value) -> Result<()> {
    use syn::visit::Visit;
    #[derive(Default)]
    struct Reads(std::collections::BTreeSet<String>);
    impl<'ast> Visit<'ast> for Reads {
        fn visit_expr_method_call(&mut self, expr: &'ast syn::ExprMethodCall) {
            if expr.method == "account_reads"
                && let Some(syn::Expr::Lit(method)) = expr.args.iter().nth(1)
                && let syn::Lit::Str(method) = &method.lit
            {
                self.0.insert(method.value());
            }
            syn::visit::visit_expr_method_call(self, expr);
        }
    }
    let mut reads = Reads::default();
    if root.join("src").is_dir() {
        for (path, bytes) in generate::files(&root.join("src"))? {
            if path.extension().is_some_and(|x| x == "rs") {
                reads.visit_file(&syn::parse_file(std::str::from_utf8(&bytes)?)?);
            }
        }
    }
    for (entity, policy) in policies.as_object().into_iter().flatten() {
        for (name, method) in policy["methods"].as_object().into_iter().flatten() {
            if method["policy"].get("account").is_none() {
                continue;
            }
            // The built-in memberships sink declares its own account-to-holder relation.
            if policy["entity"]["own"] == "OWN_HOLDER" && name == "Memberships" {
                continue;
            }
            let path = format!("/{entity}Service/{name}");
            if !reads.0.contains(&path) {
                println!(
                    "account scope: {path} has no account_reads declaration. Pass the method path and AccountReads::default() to declare an intentionally empty scope."
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The template's own sandbox is what the floors are for.
    #[test]
    fn the_sandbox_template_meets_its_floors() {
        let manifest: Value =
            serde_json::from_str(include_str!("../templates/sandbox/package.json")).unwrap();
        for &(name, floor, _) in SANDBOX_PAGE {
            let declared = manifest["dependencies"][name].as_str().unwrap();
            assert!(!below(declared, floor).unwrap(), "{name} {declared}");
        }
    }

    #[test]
    fn a_sandbox_below_its_floors_is_told() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("sandbox");
        fs::create_dir_all(dir.join("node_modules/@lesomnus/grpc-dgram")).unwrap();
        let write = |payday: &str| {
            let deps = serde_json::json!({"dependencies": {
                "@lesomnus/payday": payday, "@lesomnus/grpc-dgram": "^0.1.4"}});
            fs::write(dir.join("package.json"), deps.to_string()).unwrap();
        };
        write("^0.1.2");
        let err = sandbox_floors(root.path()).unwrap_err().to_string();
        assert!(
            err.starts_with("sandbox/package.json asks for @lesomnus/payday ^0.1.2, below 0.2.0: "),
            "{err}"
        );
        assert!(err.ends_with("Run `paydirt upgrade`, then `npm install` in sandbox/"));

        write("^0.2.0");
        let installed = dir.join("node_modules/@lesomnus/grpc-dgram/package.json");
        fs::write(&installed, r#"{"version":"0.1.3"}"#).unwrap();
        let err = sandbox_floors(root.path()).unwrap_err().to_string();
        assert_eq!(
            err,
            "sandbox/node_modules has @lesomnus/grpc-dgram 0.1.3, below 0.1.4: an older one drops a refusal's fields and reason, and does not ask for a door. Run `npm install` in sandbox/"
        );

        fs::write(&installed, r#"{"version":"0.1.4"}"#).unwrap();
        sandbox_floors(root.path()).unwrap();
        // A range that is not a plain version is the app's own.
        write("file:../payday/ts");
        sandbox_floors(root.path()).unwrap();
    }

    // The app's `ts/` page keeps the general floors; only the sandbox's page asks
    // for the releases its sandbox.js starts with.
    #[test]
    fn only_the_sandbox_page_has_the_sandbox_floors() {
        let root = tempfile::tempdir().unwrap();
        let deps =
            r#"{"dependencies":{"@lesomnus/payday":"^0.1.2","@lesomnus/grpc-dgram":"0.1.0"}}"#;
        for dir in ["ts", "sandbox"] {
            fs::create_dir_all(root.path().join(dir)).unwrap();
            fs::write(root.path().join(dir).join("package.json"), deps).unwrap();
        }
        let mut report = Report::default();
        page(&mut report, root.path().join("ts/package.json"), PAGE).unwrap();
        let ts: Value = serde_json::from_str(&report.edits[0].after).unwrap();
        assert_eq!(ts["dependencies"]["@lesomnus/payday"], "^0.2.0");
        assert_eq!(ts["dependencies"]["@lesomnus/grpc-dgram"], "0.1.0");
        let mut report = Report::default();
        page(
            &mut report,
            root.path().join("sandbox/package.json"),
            &sandbox_page(),
        )
        .unwrap();
        let after: Value = serde_json::from_str(&report.edits[0].after).unwrap();
        assert_eq!(after["dependencies"]["@lesomnus/payday"], "^0.2.0");
        assert_eq!(after["dependencies"]["@lesomnus/grpc-dgram"], "0.1.4");
    }
}
