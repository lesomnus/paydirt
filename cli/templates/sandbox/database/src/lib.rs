mod first;

use base64::{Engine, engine::general_purpose::STANDARD};
use diesel::{Connection, RunQueryDsl, sql_types::BigInt, sqlite::SqliteConnection};
use paydirt_store::{Call, Fault, Packet, Policies, Scope, Store};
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
    /// `PAYDIRT_SEEDS`: what an empty database starts with in place of the
    /// app's own first rows (`first.rs`).
    seeds: Option<Vec<Seed>>,
}
#[derive(serde::Deserialize)]
struct Seed {
    entity: String,
    row: Value,
}

#[wasm_bindgen]
extern "C" {
    /// `database.js`'s: this database is gone, and why.
    #[wasm_bindgen(js_name = paydirtPanicked)]
    fn panicked(message: &str);
}
#[wasm_bindgen(start)]
fn say_panics() {
    std::panic::set_hook(Box::new(|p| panicked(&p.to_string())));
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
        if empty && config.seeds.is_none() {
            db.transaction(&Scope::Internal, first::rows)?;
        }
        let seeds = config.seeds.filter(|_| empty).unwrap_or_default();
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
        // Not a packet: no JSON begins so. The server asks who a page's
        // credential names (`Database::believed` in src/transport.rs).
        if let Some(who) = request.strip_prefix("Plain ") {
            return Ok(serde_json::to_string(&self.holder(who))?);
        }
        let packet: Packet = serde_json::from_str(request)?;
        Ok(serde_json::to_string(&self.0.handle(packet))?)
    }
}
impl AppDatabase {
    /// The holder `who` names, in the two ways payday's `auth.ParseName` reads:
    /// `@<tenant>/<holder>` by alias, or an identifier. Anything else, and one
    /// that names nobody, is no credential.
    fn holder(&mut self, who: &str) -> Result<Value, Fault> {
        let nobody = |why: &str| {
            Fault::unauthenticated(format!(
                "Plain: {why}; one is written \"@tenant/alias\", or as an identifier"
            ))
        };
        let who = who.trim();
        let key = match who.strip_prefix('@') {
            Some(name) => {
                let (tenant, alias) = name
                    .split_once('/')
                    .filter(|_| !name.contains('#'))
                    .ok_or_else(|| nobody("this is not a name"))?;
                json!({"slug": {"tenant": {"alias": tenant}, "alias": alias}})
            }
            None => {
                let uuid = who.len() == 36 && [8, 13, 18, 23].iter().all(|&i| who.as_bytes()[i] == b'-');
                let digits = if uuid { who.replace('-', "") } else { who.to_owned() };
                let id = hex::decode(digits).ok().filter(|id| id.len() == 16);
                let id = id.ok_or_else(|| nobody("this is not a name"))?;
                json!({"id": STANDARD.encode(id)})
            }
        };
        let policies: Policies = serde_json::from_str(POLICIES).map_err(|e| Fault::internal(e.to_string()))?;
        let entity = |own: &str| {
            let found = policies.iter().find(|(_, p)| p.entity["own"] == own);
            found.map(|(name, _)| name.clone()).ok_or_else(|| Fault::internal(format!("no {own} schema")))
        };
        let (holders, tenants) = (entity("OWN_HOLDER")?, entity("OWN_TENANT")?);
        self.0
            .transaction(&Scope::Internal, |tx| {
                let mut get = |entity, key| {
                    tx.call(Call { entity, method: "Get".into(), request: json!({ "ref": key }) })
                };
                let holder = get(holders, key)?;
                let tenant = get(tenants, json!({"id": holder["tenant"]["id"]}))?;
                let id = |row: &Value| STANDARD.decode(row["id"].as_str().unwrap_or_default());
                let alias = |row: &Value| row["alias"].as_str().unwrap_or_default().to_owned();
                Ok(json!({
                    "tenant": id(&tenant).map_err(|e| Fault::internal(e.to_string()))?,
                    "actor": id(&holder).map_err(|e| Fault::internal(e.to_string()))?,
                    "name": format!("@{}/{}", alias(&tenant), alias(&holder)),
                }))
            })
            .map_err(|f| match f.code.as_str() {
                "not_found" | "invalid_argument" => nobody("this names nobody here"),
                _ => f,
            })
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
