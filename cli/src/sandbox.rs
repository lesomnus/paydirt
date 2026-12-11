use crate::Result;
use std::{fs, path::Path};

static FILES: include_dir::Dir = include_dir::include_dir!("$CARGO_MANIFEST_DIR/templates/sandbox");
pub fn init(project: &Path) -> Result<()> {
    let lock = fs::File::open(project.join("buf.yaml"))?;
    lock.lock()?;
    let dest = project.join("sandbox");
    if dest.try_exists()? {
        if !dest.join(".paydirt-sandbox").is_file() {
            return Err("sandbox directory already exists".into());
        }
        return Ok(());
    }
    let stage = tempfile::tempdir_in(project)?;
    FILES.extract(stage.path())?;
    fs::write(
        stage.path().join(".paydirt-sandbox"),
        "Paydirt application sandbox\n",
    )?;
    fs::rename(stage.path(), dest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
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
            starts += text.matches("from \"@lesomnus/payday/sandbox\"").count();
        }
        assert_eq!(starts, 1, "one page file imports @lesomnus/payday/sandbox");
    }
}
