//! The browser sandbox's server: what `sandbox/public/server.js` runs once the
//! page has started it (`@lesomnus/payday/sandbox`).
//!
//! A page calls as `authorization: Plain @<tenant>/<holder>`, and what it finds at
//! first is this app's own to say, in `sandbox/database/src/first.rs`: a page
//! passes nothing for either. What `app.json` says of the served app is said
//! here by `sandbox/build.sh` as it compiles this. A test may start the server
//! otherwise by its environment, by the names in `paydirt::environment`:
//! `PAYDIRT_PRINCIPALS` and `PAYDIRT_ACCOUNT_HEADER` as the native server reads
//! them, and `SANDBOX_NAMES`.
//!
//! A connection comes in by a door: the one with no name serves what the native
//! server serves, and `dev` the same with general writes open.
//!
//! The page's files travel the same connections as its calls: the bridge
//! (`paydirt::asset::bridge`) serves `box.assets` with the handler the native
//! server serves over HTTP. They are kept where the database is
//! (`paydirt::asset::sandbox`): in memory, or under the generation's directory
//! in the origin's private file system.
use crate::{
    serve as app,
    transport::{Database, Dev},
};
use paydirt::asset::{bridge::Bridged, sandbox::Files};
use paydirt::environment as env;
use serde_json::{Value, json};
use std::{collections::HashMap, num::NonZeroU32, sync::Arc};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    /// `server.js`'s: this server is gone, and why. A panic leaves nothing of it
    /// to go on with, and a start it was met in would never settle.
    #[wasm_bindgen(js_name = paydirtPanicked)]
    fn panicked(message: &str);
}
#[wasm_bindgen(start)]
fn say_panics() {
    std::panic::set_hook(Box::new(|p| panicked(&p.to_string())));
}

/// What `build.sh` read in app.json, if it said it.
fn built(value: Option<&'static str>) -> Option<&'static str> {
    value.filter(|v| !v.is_empty())
}

/// One server, which serves every connection it is handed: a page in `shared`
/// mode hands it one per tab, and they all reach the same handlers, the same
/// watch broker and the same database, as calls to the native server do.
#[wasm_bindgen]
pub struct AppServer {
    routes: Shared,
    files: Files,
    epoch: NonZeroU32,
    storage: String,
    next: u32,
    ports: HashMap<u32, drpc_rs::PortServer>,
}
#[wasm_bindgen]
impl AppServer {
    /// `vars` is the start message's environment, as a JSON object of strings.
    /// The files are taken as the server starts, waiting a moment for a
    /// server the page has just ended to let go of them.
    pub async fn start(vars: String, epoch: u32) -> Result<AppServer, JsError> {
        let epoch = NonZeroU32::new(epoch).ok_or_else(|| JsError::new("zero epoch"))?;
        let vars: HashMap<String, String> = serde_json::from_str(&vars)
            .map_err(|e| JsError::new(&format!("sandbox environment: {e}")))?;
        let var = |name: &str| vars.get(name).map(String::as_str).filter(|v| !v.is_empty());
        let principals = var(env::PAYDIRT_PRINCIPALS).unwrap_or("{}");
        let general_writes = var(env::PAYDIRT_ALLOW_GENERAL_WRITES)
            .or(built(option_env!("PAYDIRT_SANDBOX_GENERAL_WRITES")));
        let general_writes = match general_writes {
            None | Some("0" | "false") => false,
            Some("1" | "true") => true,
            Some(v) => {
                return Err(JsError::new(&format!(
                    "{}={v:?}: expected true or false",
                    env::PAYDIRT_ALLOW_GENERAL_WRITES
                )));
            }
        };
        let mut db = Database::worker(principals)
            .map_err(|e| JsError::new(&format!("{}: {e}", env::PAYDIRT_PRINCIPALS)))?
            .allow_general_writes(general_writes);
        if let Some(doc) = var(env::PAYDIRT_POLICY) {
            let rules = serde_json::from_str(doc)
                .map_err(|e| JsError::new(&format!("{}: {e}", env::PAYDIRT_POLICY)))?;
            let snapshot = paydirt::rbac::Snapshot::new(rules).map_err(|e| JsError::new(&e))?;
            db = db.with_policy(paydirt::rbac::Policy::new(snapshot));
        }
        if let Some(header) = var(env::PAYDIRT_ACCOUNT_HEADER) {
            db = db
                .with_account_header(header.to_owned())
                .map_err(|e| JsError::new(&e))?;
        }
        let name = var(env::PAYDIRT_SERVICE_NAME)
            .or(built(option_env!("PAYDIRT_SANDBOX_SERVICE_NAME")))
            .unwrap_or(env!("CARGO_PKG_NAME"));
        let storage = storage(&vars, principals).map_err(|e| JsError::new(&e))?;
        let files = Files::open(var(env::PAYDAY_SANDBOX_DIR).unwrap_or(""))
            .await
            .map_err(|e| JsError::new(&e))?;
        let (router, handler) = app(db.with_assets(Some(files.store())), name.to_owned());
        Ok(Self {
            routes: Shared {
                router: Arc::new(Bridged::new(router, handler)),
                dev: false,
            },
            files,
            epoch,
            storage,
            next: 0,
            ports: HashMap::new(),
        })
    }
    /// What the database worker opens with: where the database is kept, the
    /// tenants of `PAYDIRT_PRINCIPALS`, and the rows of `PAYDIRT_SEEDS`, which an
    /// empty database starts with in place of the app's own first rows.
    pub fn storage(&self) -> String {
        self.storage.clone()
    }
    /// Serves one more connection, for as long as this server lives or until
    /// [`AppServer::forget`] is told its peer said goodbye. `door` is the way in
    /// it was asked for; every one leads to this server and its data. One there
    /// is not is refused, and never served as another.
    pub fn serve(&mut self, port: web_sys::MessagePort, door: &str) -> Result<u32, JsError> {
        let dev = match door {
            "" => false,
            "dev" => true,
            _ => return Err(JsError::new(&format!("this server has no door {door:?}"))),
        };
        self.next += 1;
        let routes = Shared {
            dev,
            ..self.routes.clone()
        };
        let server = drpc_rs::PortServer::bind(port, self.epoch, routes);
        self.ports.insert(self.next, server);
        Ok(self.next)
    }
    pub fn forget(&mut self, id: u32) {
        self.ports.remove(&id);
    }
    /// Lets go of the files, so that the next server takes them at once: what
    /// `server.js` calls once this one will serve no more.
    pub fn close(&mut self) {
        self.ports.clear();
        self.files.close();
    }
}

fn storage(vars: &HashMap<String, String>, principals: &str) -> Result<String, String> {
    let var = |name: &str| vars.get(name).map(String::as_str).filter(|v| !v.is_empty());
    let named = |name: &str, e: serde_json::Error| format!("{name}: {e}");
    // A principal is a tenant ID, or an object naming one.
    let principals: HashMap<String, Value> =
        serde_json::from_str(principals).map_err(|e| named(env::PAYDIRT_PRINCIPALS, e))?;
    let mut tenants: Vec<&str> = principals
        .values()
        .filter_map(|p| p.as_str().or_else(|| p["tenant"].as_str()))
        .filter(|t| !t.is_empty())
        .collect();
    tenants.sort_unstable();
    tenants.dedup();
    let seeds: Value = match var(env::PAYDIRT_SEEDS) {
        Some(doc) => serde_json::from_str(doc).map_err(|e| named(env::PAYDIRT_SEEDS, e))?,
        None => Value::Null,
    };
    if !seeds.is_array() && !seeds.is_null() {
        return Err(format!("{}: expected an array of {{entity, row}}", env::PAYDIRT_SEEDS));
    }
    Ok(json!({"dir": var(env::PAYDAY_SANDBOX_DIR), "tenants": tenants, "seeds": seeds}).to_string())
}

/// The router, built once and shared by every connection, with the bridge in
/// front of it, behind one door of the server.
#[derive(Clone)]
struct Shared {
    router: Arc<Bridged<connectrpc::Router>>,
    dev: bool,
}
impl Shared {
    fn enter(&self, mut ctx: connectrpc::RequestContext) -> connectrpc::RequestContext {
        if self.dev {
            ctx.extensions_mut().insert(Dev);
        }
        ctx
    }
}
impl connectrpc::Dispatcher for Shared {
    fn lookup(&self, path: &str) -> Option<connectrpc::MethodDescriptor> {
        self.router.lookup(path)
    }
    fn call_unary(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        request: connectrpc::Payload,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::UnaryResult {
        self.router.call_unary(path, self.enter(ctx), request, format)
    }
    fn call_server_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        request: bytes::Bytes,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::StreamingResult {
        self.router.call_server_streaming(path, self.enter(ctx), request, format)
    }
    fn call_client_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        requests: connectrpc::dispatcher::RequestStream,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::UnaryResult {
        self.router.call_client_streaming(path, self.enter(ctx), requests, format)
    }
    fn call_bidi_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        requests: connectrpc::dispatcher::RequestStream,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::StreamingResult {
        self.router.call_bidi_streaming(path, self.enter(ctx), requests, format)
    }
}
