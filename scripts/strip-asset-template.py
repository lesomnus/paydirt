#!/usr/bin/env python3
"""Takes out of an app's src/transport.rs and src/main.rs what the templates
gained with files (paydirt#145), leaving them as an app made before has them:
an app with no `payday.Asset` field must build after `paydirt gen` without
editing its copy-once files. Each piece must be there to take out."""
import sys
from pathlib import Path

app = Path(sys.argv[1])

TRANSPORT = [
    """    /// The store the gate claims the files a write sets in (`with_assets`).
    assets: Option<Arc<paydirt::asset::Store>>,
""",
    """            assets: None,
""",
    """            // The page's files, claimed in its memory as payday's sandbox does.
            assets: Some(paydirt::asset::Store::in_memory()),
""",
]
MAIN = [
    """    /// Where the files rows refer to are kept (payday's `assets:`).
    #[serde(default)]
    assets: paydirt::asset::Config,
""",
    """    // The files rows refer to: a schema with one does not serve without a
    // store to claim it in, which `assets.dir` names.
    let assets = config.assets.store()?;
""",
    """        .with_assets(assets)
""",
]


def strip(path, pieces, block=None):
    s = path.read_text()
    for p in pieces:
        if s.count(p) != 1:
            sys.exit(f"{path}: expected one of {p!r}")
        s = s.replace(p, "")
    if block:
        start, end = block
        i = s.index(start)
        j = s.index(end, i)
        s = s[:i] + s[j:]
    path.write_text(s)


# Everything from with_assets to the search engine's doc is the asset methods.
strip(app / "src/transport.rs", TRANSPORT,
      ("    /// The store the gate claims the files a write sets in: the server's",
       "    /// The engine a search asks"))
s = (app / "src/main.rs").read_text()
crate = s.split("::storage::check_assets(assets.as_deref())?;\n")[0].rsplit("\n", 1)[1]
strip(app / "src/main.rs", MAIN + [crate + "::storage::check_assets(assets.as_deref())?;\n"])
for f in ("src/transport.rs", "src/main.rs"):
    if "asset" in (app / f).read_text():
        sys.exit(f"{f}: still names an asset")
