use crate::Result;
use std::{fs, path::Path};

static FILES: include_dir::Dir = include_dir::include_dir!("$CARGO_MANIFEST_DIR/templates/sandbox");

/// The page files of the sandbox `paydirt sandbox init` made before the page
/// side became `@lesomnus/payday/sandbox` (paydirt#130).
const LEGACY: &[&str] = &["client.js", "modules.js", "link.ts"];

/// What to do with a sandbox of the old layout, if the project has one. Its
/// page files are the app's to keep or drop, so nothing here changes them.
pub fn legacy(project: &Path) -> Option<String> {
    let dir = project.join("sandbox");
    if !dir.join(".paydirt-sandbox").is_file() {
        return None;
    }
    let found: Vec<_> = LEGACY
        .iter()
        .copied()
        .filter(|f| dir.join(f).is_file())
        .collect();
    (!found.is_empty()).then(|| {
        format!(
            "sandbox/ has the layout from before the sandbox started through @lesomnus/payday/sandbox ({}). Keep a copy of your own changes, remove sandbox/ and run `paydirt sandbox init` again. The new sandbox keeps its database across reloads only with VITE_PAYDAY_SANDBOX=shared.",
            found.join(", ")
        )
    })
}

pub fn init(project: &Path) -> Result<()> {
    let lock = fs::File::open(project.join("buf.yaml"))?;
    lock.lock()?;
    let dest = project.join("sandbox");
    if dest.try_exists()? {
        if !dest.join(".paydirt-sandbox").is_file() {
            return Err("sandbox directory already exists".into());
        }
        if let Some(legacy) = legacy(project) {
            return Err(legacy.into());
        }
        return Ok(());
    }
    let manifest: toml_edit::DocumentMut =
        fs::read_to_string(project.join("Cargo.toml"))?.parse()?;
    let name = manifest["package"]["name"]
        .as_str()
        .ok_or("Cargo.toml names no package")?;
    let schema = crate::payday::Schema::read(project)?.ok_or("missing paydirt.schema.json")?;
    let stage = tempfile::tempdir_in(project)?;
    FILES.extract(stage.path())?;
    // What the app says of itself: who its server is on a page, and the package
    // its first rows are of.
    for (file, mark, own) in [
        ("sandbox-server.js", "__APP_NAME__", name),
        (
            "database/src/first.rs",
            "__APP_PACKAGE__",
            schema.package.as_str(),
        ),
    ] {
        let path = stage.path().join(file);
        fs::write(&path, fs::read_to_string(&path)?.replace(mark, own))?;
    }
    fs::write(
        stage.path().join(".paydirt-sandbox"),
        "Paydirt application sandbox\n",
    )?;
    fs::rename(stage.path(), dest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    // A sandbox made before #130 is named, and left as it is.
    #[test]
    fn init_names_an_old_sandbox_and_leaves_it() {
        let root = tempfile::tempdir().unwrap();
        let project = root.path();
        for (file, text) in [
            ("buf.yaml", "version: v2\n"),
            ("Cargo.toml", "[package]\nname = \"clinic-app\"\n"),
            (
                "paydirt.schema.json",
                r#"{"package":"clinic","go_package":"example.org/clinic"}"#,
            ),
        ] {
            fs::write(project.join(file), text).unwrap();
        }
        let dir = project.join("sandbox");
        fs::create_dir(&dir).unwrap();
        for file in [".paydirt-sandbox", "client.js", "modules.js", "demo.js"] {
            fs::write(dir.join(file), file).unwrap();
        }
        let err = super::init(project).unwrap_err().to_string();
        assert_eq!(
            err,
            "sandbox/ has the layout from before the sandbox started through @lesomnus/payday/sandbox (client.js, modules.js). Keep a copy of your own changes, remove sandbox/ and run `paydirt sandbox init` again. The new sandbox keeps its database across reloads only with VITE_PAYDAY_SANDBOX=shared."
        );
        for file in [".paydirt-sandbox", "client.js", "modules.js", "demo.js"] {
            assert_eq!(fs::read_to_string(dir.join(file)).unwrap(), file);
        }
        assert!(!dir.join("sandbox.js").exists());

        fs::remove_dir_all(&dir).unwrap();
        super::init(project).unwrap();
        assert!(super::legacy(project).is_none());
        assert!(dir.join("sandbox.js").is_file());
        super::init(project).unwrap();

        // The server on the page is this app's by name, and its first rows are
        // of this app's package.
        let server = fs::read_to_string(dir.join("sandbox-server.js")).unwrap();
        assert!(server.contains("name: \"clinic-app\""), "{server}");
        let first = fs::read_to_string(dir.join("database/src/first.rs")).unwrap();
        for entity in ["\"clinic.Tenant\"", "\"clinic.Holder\""] {
            assert!(first.contains(entity), "{first}");
        }
        for text in [server, first] {
            assert!(!text.contains("__APP_"), "{text}");
        }
    }

    // The page side of the sandbox is Payday's (`@lesomnus/payday/sandbox`): no page
    // file of the template starts a worker, speaks to one, or reaches the transport
    // package underneath. The workers themselves are in `public/`.
    #[test]
    fn pages_start_the_sandbox_only_through_payday() {
        let mut starts = 0;
        for file in super::FILES.files() {
            let path = file.path().display().to_string();
            if ![".js", ".ts", ".html"].iter().any(|e| path.ends_with(e)) {
                continue;
            }
            let text = file.contents_utf8().expect("a page file is text");
            for word in [
                "@lesomnus/grpc-dgram",
                "new Worker",
                "MessageChannel",
                "postMessage",
                "WebAssembly",
            ] {
                assert!(!text.contains(word), "{path} uses {word}");
            }
            // A declaration file imports its types and starts nothing.
            if !path.ends_with(".d.ts") {
                starts += text.matches("from \"@lesomnus/payday/sandbox\"").count();
            }
        }
        assert_eq!(starts, 1, "one page file imports @lesomnus/payday/sandbox");
    }
}
