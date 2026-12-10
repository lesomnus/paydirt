use base64::{Engine, engine::general_purpose::STANDARD};
use diesel::{Connection, RunQueryDsl, sql_types::BigInt, sqlite::SqliteConnection};
use paydirt_store::{Call, Packet, Policies, Scope, Store};
use serde_json::{Value, json};
use sqlite_wasm_vfs::sahpool::{OpfsSAHError, OpfsSAHPoolCfgBuilder, install};
use wasm_bindgen::{JsCast, prelude::*};
const MODEL: &str = include_str!("../../../generated/storage/model.json");
const POLICIES: &str = include_str!("../../../generated/storage/policies.json");
const FILE: &str = "paydirt.sqlite3";
// How long a kept database may stay held by another worker before opening it fails.
const HELD_MS: f64 = 5_000.0;

/// What the server worker opens the database with (`AppServer::storage`).
#[derive(serde::Deserialize)]
struct Config {
    /// `PAYDAY_SANDBOX_DIR`: the OPFS directory the database is kept under, or
    /// none for a database in memory.
    dir: Option<String>,
    tenants: Vec<String>,
    seeds: Vec<Seed>,
}
#[derive(serde::Deserialize)]
struct Seed {
    entity: String,
    row: Value,
}

#[wasm_bindgen]
pub struct AppDatabase(Store);
#[wasm_bindgen]
impl AppDatabase {
    pub async fn open(config: &str) -> Result<AppDatabase, JsError> {
        let config: Config = serde_json::from_str(config)?;
        // Decided once, before the schema exists: a kept database that already
        // has tables was seeded by the server that made it.
        let (url, empty) = match &config.dir {
            None => (":memory:", true),
            Some(dir) => {
                pool(dir).await?;
                let mut probe = SqliteConnection::establish(FILE)?;
                let tables: i64 = diesel::dsl::sql::<BigInt>(
                    "SELECT count(*) FROM sqlite_master WHERE type = 'table'",
                )
                .get_result(&mut probe)?;
                (FILE, tables == 0)
            }
        };
        let mut db = Store::open(url, MODEL, POLICIES)?.with_resources(
            serde_json::from_str(include_str!("../../../resources.json"))?,
            include_bytes!("../../../generated/storage/descriptors.binpb"),
            include_str!("../../../generated/storage/admission.json"))?.with_trail(serde_json::from_str(include_str!("../../../trail.json"))?, include_bytes!("../../../generated/storage/descriptors.binpb"),include_str!("../../../generated/storage/admission.json"))?;
        let policies: Policies = serde_json::from_str(POLICIES)?;
        let tenant = policies
            .iter()
            .find(|(_, p)| p.entity["own"] == "OWN_TENANT")
            .ok_or_else(|| JsError::new("missing tenant schema"))?
            .0;
        let seeds = if empty { config.seeds } else { vec![] };
        let (tenant_rows, rows): (Vec<_>, Vec<_>) = seeds
            .into_iter()
            .map(|s| (s.entity, s.row))
            .partition(|(name, _)| name == tenant);
        db.seed(tenant_rows)?;
        // Every caller's tenant, on every start: a page may start a kept
        // database with callers the one that made it did not have.
        for hex in config.tenants {
            let id = STANDARD.encode(hex::decode(&hex)?);
            let call = |method: &str, request: Value| Call {
                entity: tenant.clone(),
                method: method.into(),
                request,
            };
            match db.call(&Scope::Internal, call("Get", json!({"ref":{"id":id}}))) {
                Ok(_) => {}
                Err(f) if f.code == "not_found" => {
                    let alias = if hex.starts_with(|c: char| c.is_ascii_digit()) {
                        format!("tenant-{hex}")
                    } else {
                        hex
                    };
                    db.call(&Scope::Internal, call("Add", json!({"id":id,"alias":alias})))?;
                }
                Err(e) => return Err(e.into()),
            }
        }
        db.seed(rows)?;
        Ok(Self(db))
    }
    pub fn execute(&mut self, request: &str) -> Result<String, JsError> {
        let packet: Packet = serde_json::from_str(request)?;
        Ok(serde_json::to_string(&self.0.handle(packet))?)
    }
}

/// pool makes `dir` the default VFS's home. A pool holds its files for as long
/// as its worker lives, and the worker of a server another tab ran can outlive
/// that tab for a moment, so a held pool is asked for again until `HELD_MS`.
async fn pool(dir: &str) -> Result<(), JsError> {
    let cfg = OpfsSAHPoolCfgBuilder::new().directory(dir).build();
    let since = js_sys::Date::now();
    let mut wait = 50;
    loop {
        match install::<sqlite_wasm_rs::WasmOsCallback>(&cfg, true).await {
            Ok(_) => return Ok(()),
            Err(OpfsSAHError::Opfs { operation: "acquire sync access handle", .. })
                if js_sys::Date::now() - since < HELD_MS =>
            {
                sleep(wait).await;
                wait = (wait * 2).min(500);
            }
            Err(OpfsSAHError::Opfs { operation: "acquire sync access handle", message, .. }) => {
                return Err(JsError::new(&format!(
                    "the sandbox database in {dir} is held by another worker -- the server of a tab that closed, or of one still running -- and was not let go within {HELD_MS} ms: {message}"
                )));
            }
            Err(e) => return Err(JsError::new(&format!("open the sandbox database in {dir}: {e}"))),
        }
    }
}

async fn sleep(ms: i32) {
    let wait = js_sys::Promise::new(&mut |resolve, _| {
        let scope: web_sys::WorkerGlobalScope = js_sys::global().unchecked_into();
        let _ = scope.set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, ms);
    });
    let _ = wasm_bindgen_futures::JsFuture::from(wait).await;
}
