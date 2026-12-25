#!/usr/bin/env python3
"""Takes out of an app's src/transport.rs, src/main.rs and src/lib.rs what the
templates gained with files (paydirt#145), leaving them as an app made before
has them:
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
    """/// The tables of the files kept in the app's database, for `migrate`. Of
/// app.json it reads `assets` alone.
async fn migrate_files(url: &str) -> Result<(), Box<dyn Error>> {
    #[derive(Deserialize)]
    struct Only {
        #[serde(default)]
        assets: paydirt::asset::Config,
    }
    let bytes = match fs::read("app.json") {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let only: Only = serde_json::from_slice(&bytes)?;
    if only.assets.database {
        only.assets.store_in(Some(paydirt_store::files_connector(url))).await?;
    }
    Ok(())
}
""",
    """        migrate_files(&url).await?;
""",
    """    /// Where the files rows refer to are kept (payday's `assets:`).
    #[serde(default)]
    assets: paydirt::asset::Config,
""",
    """    // The files rows refer to: a schema with one does not serve without a
    // store to claim it in, which `assets.dir` names, or the app's database
    // with `assets.database: true` -- its tables made here, as the app's
    // are as it opens the database, and connected to as the app's are.
    let assets = config.assets.store_in(Some(paydirt_store::files_connector(&url))).await?;
""",
    """    if let Some(files) = &assets { files.check().await?; }
""",
    """        .with_assets(assets)
""",
]
# The file route: `serve` handing back the handler, and its mount.
MAIN_SWAPS = [
    ("""    serve,
    transport""", """    router,
    transport"""),
    ("""    let (routes, files) = serve(db.clone(), config.service_name.clone());
    // The app's own routes, which serve a request as a call of an RPC through
    // the same router the calls are served with (`paydirt_server::webcall`).
    let routes = std::sync::Arc::new(routes);
    let door = paydirt_server::webcall::Door::new(routes.clone(), &config.serving).map_err(|e| e as Box<dyn Error>)?;
    let mut http = routes::http(&db, &door);
    // The files rows refer to, at `assets.path`, through the gate the calls go through.
    if let Some(files) = files {
        http = http.merge(__CRATE__::storage::asset_routes(files));
    }
    let listener = paydirt_server::Host::bind_with_routes(addr, config.serving, &config.service_name, routes, http)""",
     """    let routes = router(db.clone(), config.service_name.clone());
    let listener = paydirt_server::Host::bind_with_routes(addr, config.serving, &config.service_name, routes, routes::http(&db))"""),
]
LIB_SWAPS = [
    ("""pub fn router(database: transport::Database, name: String) -> connectrpc::Router {
    serve(database, name).0
}

/// The calls, and the handler of the files rows refer to where the server
/// keeps any: one gate and one set of interceptors for both.
pub fn serve(
    database: transport::Database,
    name: String,
) -> (connectrpc::Router, Option<paydirt::asset::handler::Handler>) {
""", """pub fn router(database: transport::Database, name: String) -> connectrpc::Router {
"""),
    ("""    let app = App(name);
    let interceptors = storage::Layers::interceptors(&app);
    let files = database.assets().cloned().map(|store| {
        let db = database.clone();
        storage::asset_handler(database.clone(), &app, interceptors.clone(), store).with_aliases(
            std::sync::Arc::new(move |alias| {
                let db = db.clone();
                Box::pin(async move { db.tenant_by_alias(alias).await })
            }),
        )
    });
    (
        storage::mount_with(connectrpc::Router::new(), database, &app, interceptors),
        files,
    )
}""", """    storage::mount(connectrpc::Router::new(), database, &App(name))
}"""),
]


def strip(path, pieces, block=None, swaps=()):
    s = path.read_text()
    for p in pieces:
        if s.count(p) != 1:
            sys.exit(f"{path}: expected one of {p!r}")
        s = s.replace(p, "")
    for new, old in swaps:
        if s.count(new) != 1:
            sys.exit(f"{path}: expected one of {new!r}")
        s = s.replace(new, old)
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
strip(app / "src/main.rs", MAIN + [crate + "::storage::check_assets(assets.as_deref())?;\n"],
      swaps=[(n.replace("__CRATE__", crate.strip()), o) for n, o in MAIN_SWAPS])
strip(app / "src/lib.rs", [], swaps=LIB_SWAPS)
# The routes as an app made before had them: no door (paydirt_server::webcall).
(app / "src/routes.rs").write_text("""//! Application-owned HTTP routes on the primary and optional browser listeners.
pub fn http(_db: &CRATE::transport::Database) -> paydirt_server::axum::Router {
    paydirt_server::axum::Router::new()
}
""".replace("CRATE", crate.strip()))
for f in ("src/transport.rs", "src/main.rs", "src/lib.rs"):
    if "asset" in (app / f).read_text() or "fn serve(" in (app / f).read_text():
        sys.exit(f"{f}: still names an asset")
