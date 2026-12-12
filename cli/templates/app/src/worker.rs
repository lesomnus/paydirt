//! The browser sandbox's server: what `sandbox/public/server.js` runs once the
//! page has started it (`@lesomnus/payday/sandbox`).
//!
//! The page hands over its start values as environment variables, and they are
//! read here rather than in JavaScript, by the names `paydirt::environment`
//! gives them: `PAYDIRT_PRINCIPALS` and `PAYDIRT_ACCOUNT_HEADER` as the native
//! server reads them, and `SANDBOX_NAMES` for what a native server takes from
//! `app.json` or a file.
//!
//! The page's files travel the same connections as its calls: the bridge
//! (`paydirt::asset::bridge`) serves `box.assets` with the handler the native
//! server serves over HTTP. They are kept where the database is
//! (`paydirt::asset::sandbox`): in memory, or under the generation's directory
//! in the origin's private file system.
use crate::{serve as app, transport::Database};
use paydirt::asset::{bridge::Bridged, sandbox::Files};
use paydirt::environment as env;
use serde_json::{Value, json};
use std::{collections::HashMap, num::NonZeroU32, sync::Arc};
use wasm_bindgen::prelude::*;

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
        let general_writes = match var(env::PAYDIRT_ALLOW_GENERAL_WRITES) {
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
        let name = var(env::PAYDIRT_SERVICE_NAME).unwrap_or(env!("CARGO_PKG_NAME"));
        let storage = storage(&vars, principals).map_err(|e| JsError::new(&e))?;
        let files = Files::open(var(env::PAYDAY_SANDBOX_DIR).unwrap_or(""))
            .await
            .map_err(|e| JsError::new(&e))?;
        let (router, handler) = app(db.with_assets(Some(files.store())), name.to_owned());
        Ok(Self {
            routes: Shared(Arc::new(Bridged::new(router, handler))),
            files,
            epoch,
            storage,
            next: 0,
            ports: HashMap::new(),
        })
    }
    /// What the database worker opens with: where the database is kept, the
    /// callers' tenants, and the rows an empty database starts with.
    pub fn storage(&self) -> String {
        self.storage.clone()
    }
    /// Serves one more connection, for as long as this server lives or until
    /// [`AppServer::forget`] is told its peer said goodbye.
    pub fn serve(&mut self, port: web_sys::MessagePort) -> u32 {
        self.next += 1;
        let server = drpc_rs::PortServer::bind(port, self.epoch, self.routes.clone());
        self.ports.insert(self.next, server);
        self.next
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
        None => json!([]),
    };
    if !seeds.is_array() {
        return Err(format!("{}: expected an array of {{entity, row}}", env::PAYDIRT_SEEDS));
    }
    Ok(json!({"dir": var(env::PAYDAY_SANDBOX_DIR), "tenants": tenants, "seeds": seeds}).to_string())
}

/// The router, built once and shared by every connection, with the bridge in
/// front of it.
#[derive(Clone)]
struct Shared(Arc<Bridged<connectrpc::Router>>);
impl connectrpc::Dispatcher for Shared {
    fn lookup(&self, path: &str) -> Option<connectrpc::MethodDescriptor> {
        self.0.lookup(path)
    }
    fn call_unary(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        request: connectrpc::Payload,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::UnaryResult {
        self.0.call_unary(path, ctx, request, format)
    }
    fn call_server_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        request: bytes::Bytes,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::StreamingResult {
        self.0.call_server_streaming(path, ctx, request, format)
    }
    fn call_client_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        requests: connectrpc::dispatcher::RequestStream,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::UnaryResult {
        self.0.call_client_streaming(path, ctx, requests, format)
    }
    fn call_bidi_streaming(
        &self,
        path: &str,
        ctx: connectrpc::RequestContext,
        requests: connectrpc::dispatcher::RequestStream,
        format: connectrpc::CodecFormat,
    ) -> connectrpc::dispatcher::StreamingResult {
        self.0.call_bidi_streaming(path, ctx, requests, format)
    }
}
