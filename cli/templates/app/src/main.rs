mod commands;
mod routes;
mod grants;
mod operator;
mod tree;
use __APP_CRATE__::{
    serve,
    transport::{Database, MODEL, POLICIES},
};

use paydirt::watch::{Broker, Memory, nats::Nats, postgres::Postgres};
use paydirt_store::outbox;
use serde::Deserialize;
use std::{error::Error, fs, sync::Arc, time::Duration};

#[derive(Deserialize,Default)]
struct Watch {
    #[serde(default)]
    broker: String,
    #[serde(default)]
    dsn: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    outbox: bool,
    drain_every_ms: Option<u64>,
}
impl Watch {
    async fn connect(&self, url: &str) -> Result<Option<Arc<dyn Broker>>, Box<dyn Error>> {
        if self.drain_every_ms.is_some()
            && (!self.outbox || self.drain_every_ms == Some(0) || self.broker == "none")
        {
            return Err("draining requires outbox, a broker and a positive interval".into());
        }
        if self.outbox && self.broker == "none" {
            return Err("watch.outbox: true with watch.broker: none queues every change for a broker there is not. Name a broker, or take outbox out".into());
        }
        Ok(match self.broker.as_str() {
            "memory" => Some(Arc::new(Memory::default())),
            "postgres" => Some(Arc::new(Postgres::open(if self.dsn.is_empty() {
                url
            } else {
                &self.dsn
            }).await?)),
            "nats" => Some(Arc::new(Nats::connect(&self.dsn, &self.namespace).await?)),
            "none" => None,
            "" => return Err("set watch.broker explicitly. A process-local memory broker cannot notify a second replica".into()),
            name => Some(paydirt::watch::registered_broker(name, paydirt::watch::BrokerSettings {
                database: url.into(), dsn: self.dsn.clone(), namespace: self.namespace.clone()
            }).await?),
        })
    }
}
#[derive(Deserialize)]
struct Meter {
    directory: std::path::PathBuf,
    every_ms: Option<u64>,
    retry_ms: Option<u64>,
}
#[derive(Deserialize)]
struct PastExpiry {
    window: paydirt_store::past_expiry::Window,
    every_ms: u64,
}
#[derive(Deserialize)]
struct Operator {actor:String,tenant:String,address:String}
/// The search engine that keeps this deployment's index (payday's
/// docs/guide/search.md §12): a name an adapter registered
/// (`paydirt::search::register_engine`) -- `opensearch`, which this binary
/// links (`paydirt::search::opensearch`), or one the app registers itself --
/// and its options. None named is no engine, and a search reads each type's
/// List.
#[derive(Deserialize, Default)]
struct Search {
    #[serde(default)]
    engine: String,
    #[serde(default)]
    options: paydirt::search::Options,
}
/// The app's schema, every file it imports with it.
const DESCRIPTORS: &[u8] = include_bytes!("../generated/storage/descriptors.binpb");
/// The full name of the message each RPC path takes, from the app's descriptors.
fn rpc_inputs() -> Result<std::collections::HashMap<String, String>, Box<dyn Error>> {
    let pool = buffa_reflect::DescriptorPool::decode(DESCRIPTORS)?;
    Ok(pool
        .services()
        .flat_map(|s| {
            s.methods()
                .map(|m| (format!("{}/{}", s.full_name(), m.name()), m.input().full_name().to_owned()))
                .collect::<Vec<_>>()
        })
        .collect())
}
/// The tables of the files kept in the app's database, for `migrate`. Of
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
/// Whether app.json names a search engine, for the commands that write
/// without serving: every write of a searched row then puts a line on the
/// queue its index is kept from, whatever wrote it.
fn names_engine() -> Result<bool, Box<dyn Error>> {
    #[derive(Deserialize)]
    struct Only {
        #[serde(default)]
        search: Search,
    }
    match fs::read("app.json") {
        Ok(bytes) => Ok(!serde_json::from_slice::<Only>(&bytes)?.search.engine.is_empty()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
/// The store every write of this process goes through.
fn open(url: &str, search: bool) -> paydirt_store::Result<paydirt_store::Store> {
    __APP_CRATE__::resource::record(paydirt_store::Store::open(url, MODEL, POLICIES)?)?.with_search(search)
}
#[derive(Deserialize)]
struct Config {
    operator:Option<Operator>,
    #[serde(default)]
    watch: Watch,
    authentication: Option<paydirt_server::authentication::Config>,
    /// A page's sign-in through an issuer (`Database::sign_in_routes`).
    sign_in: Option<paydirt_server::sign_in::Config>,
    #[serde(default)]
    serving: paydirt_server::Serving,
    rate: Option<paydirt_server::Rate>,
    recheck_every_ms: Option<u64>,
    meter: Option<Meter>,
    notification_expiry_ms: Option<u64>,
    past_expiry: Option<PastExpiry>,
    #[serde(default)]
    search: Search,

    grant_source: Option<grants::Source>,
    #[serde(default)]
    worker_lease: Option<String>,
    listen: std::net::SocketAddr,
    service_name: String,
    #[serde(default)]
    allow_general_writes: bool,
    /// Where the files rows refer to are kept (payday's `assets:`).
    #[serde(default)]
    assets: paydirt::asset::Config,
}

impl Config {
    fn load() -> Result<Self, Box<dyn Error>> {
        let mut config: Self = serde_json::from_slice(&fs::read("app.json")?)?;
        if let Some(broker) = std::env::var_os(paydirt::environment::PAYDIRT_WATCH_BROKER) {
            config.watch.broker = broker.into_string().map_err(|_| "invalid watch broker")?;
        }
        if let Some(lease) = std::env::var_os(paydirt::environment::PAYDIRT_WORKER_LEASE) {
            config.worker_lease = Some(lease.into_string().map_err(|_| "invalid worker lease")?);
        }
        Ok(config)
    }

    fn print_environment(&self, state: bool) -> Result<(), Box<dyn Error>> {
        let mut names: std::collections::BTreeSet<_> =
            paydirt::environment::NAMES.iter().copied().map(String::from).collect();
        // The display zone is read from this app's own `<APP>_TZ`.
        names.remove(paydirt::environment::APP_TZ);
        names.insert(operator::zone_variable());
        names.extend(self.authentication.as_ref().and_then(|v| v.introspection.as_ref()).map(|v| v.bearer_env.clone()));
        names.extend(self.grant_source.as_ref().and_then(|v| v.bearer_env.clone()));
        for name in &names {
            if name.is_empty() || !name.bytes().enumerate().all(|(i,c)| c.is_ascii_alphabetic() || c == b'_' || (i > 0 && c.is_ascii_digit())) {
                return Err("invalid environment variable name in app.json".into());
            }
        }
        for name in names {
            if state {
                let mark = if std::env::var_os(&name).is_some() { "set" } else { "-" };
                println!("{name}\t{mark}");
            } else {
                println!("{name}");
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = std::env::var(paydirt::environment::DATABASE_URL).unwrap_or_else(|_| "paydirt.sqlite3".into());
    let args: Vec<_> = std::env::args().skip(1).collect();
    // What the commands write and read of an `Any`; a server's Database does it too.
    __APP_CRATE__::storage::register_types();
    if args.first().map(String::as_str) == Some("config") {
        return match args.as_slice() {
            [_, cmd] if cmd == "env" => Config::load()?.print_environment(false),
            [_, cmd, flag] if cmd == "env" && flag == "--set" => Config::load()?.print_environment(true),
            [_] | [_, _] if args.len() == 1 || matches!(args[1].as_str(), "-h" | "--help") => { println!("env"); Ok(()) },
            [_, cmd, flag] if cmd == "env" && matches!(flag.as_str(), "-h" | "--help") => { println!("config env [--set]"); Ok(()) },
            _ => Err("usage: config env [--set]".into()),
        };
    }
    // Brings the database into shape and serves nothing, for a deployment that
    // migrates in a step of its own. The server does the same as it opens the
    // store, so nothing has to run this. It needs the database, and of the
    // configuration nothing but where the files are kept.
    if args.first().map(String::as_str) == Some("migrate") {
        if args.len() > 1 {
            return Err("expected migrate, with nothing after it".into());
        }
        paydirt_store::Store::open(&url, MODEL, POLICIES)?;
        migrate_files(&url).await?;
        return Ok(());
    }
    if let [command, tenant, config]=args.as_slice() && command=="past-expire" {
        #[derive(Deserialize)]
        struct Expiry {window:paydirt_store::past_expiry::Window,#[serde(default)]dry_run:bool}
        let req:Expiry=serde_json::from_str(config)?;
        let mut store=open(&url,names_engine()?)?;
        println!("{}",serde_json::to_string(&store.expire_past(paydirt::parse_id(tenant).ok_or("invalid tenant UUID")?,&req.window,req.dry_run)?)?);
        return Ok(());
    }
    if let [command, entity, request]=args.as_slice() && command=="trail-record" {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Record { action: String, ids: Vec<String>, #[serde(default)] erased:bool, #[serde(default)] reason:String }
        let req:Record=serde_json::from_str(request)?;
        let ids=req.ids.iter().map(|v|paydirt::parse_id(v).ok_or("invalid row UUID")).collect::<Result<Vec<_>,_>>()?;
        let mut store=open(&url,names_engine()?)?;
        let archive=paydirt_store::archive_files::Archive::verification_from_environment()?;
        println!("{}",store.transaction(&paydirt_store::Scope::Internal,|tx|{tx.because(&req.reason)?;tx.record_objects_with_archive(entity,&ids,&req.action,req.erased,archive.as_ref())})?);
        return Ok(());
    }
    if let [command, entity]=args.as_slice() && command=="trail-scan" {
        let archive=paydirt_store::archive_files::Archive::verification_from_environment()?;
        let mut store=__APP_CRATE__::resource::record(paydirt_store::Store::open(&url,MODEL,POLICIES)?)?;
        let report=store.check_kind(entity,archive.as_ref())?;
        println!("{}",serde_json::to_string(&report)?);
        return Ok(());
    }
    if let [command, entity, id]=args.as_slice() && command=="trail-row" {
        let mut store=__APP_CRATE__::resource::record(paydirt_store::Store::open(&url,MODEL,POLICIES)?)?;
        let archive=paydirt_store::archive_files::Archive::verification_from_environment()?;
        let f=store.verify_object_with_archive(entity,paydirt::parse_id(id).ok_or("invalid row UUID")?,archive.as_ref())?;
        println!("{}",serde_json::to_string(&f)?);
        return Ok(());
    }
    // A pass runs with an archive, a digest key, or both: with no window it still
    // pays the erasures owed.
    if args.first().map(String::as_str)==Some("trail-pass")
        && [paydirt::environment::PAYDIRT_ARCHIVE_DIR,paydirt::environment::PAYDIRT_ARCHIVE_KEY].iter().all(|v|std::env::var_os(v).is_none())
    {
        if std::env::var_os(paydirt::environment::PAYDIRT_AUDIT_KEY).is_none() {
            return Err("trail-pass needs an archive (PAYDIRT_ARCHIVE_DIR and PAYDIRT_ARCHIVE_KEY) or a digest key (PAYDIRT_AUDIT_KEY)".into());
        }
        if args.len()>1 && args[1..]!=["--dry-run"] {return Err("expected trail-pass [--dry-run]".into())}
        let mut store=open(&url,names_engine()?)?;
        println!("{}",serde_json::to_string(&store.sweep_trail_without_archive(args.len()==2)?)?);
        return Ok(());
    }
    if matches!(args.first().map(String::as_str),Some("trail-pass"|"trail-receipts")) {
        let vault=paydirt_store::archive_files::Archive::from_environment(paydirt::environment::PAYDIRT_ARCHIVE_DIR,paydirt::environment::PAYDIRT_ARCHIVE_KEY)?;
        let result=match args.as_slice(){
            [cmd] if cmd=="trail-receipts"=>serde_json::to_value(vault.trail_receipts()?)?,
            _ if args[0]=="trail-pass" && (args.len()==1 || args[1..]==["--dry-run"])=>{
                let mut store=open(&url,names_engine()?)?;
                serde_json::to_value(store.sweep_trail(&vault,args.len()==2)?)?
            }
            _=>return Err("expected trail-pass [--dry-run] or trail-receipts".into()),
        };
        println!("{}",serde_json::to_string(&result)?);
        return Ok(());
    }
    if let [command, argument] = args.as_slice() && matches!(command.as_str(),"trail"|"trail-check"|"trail-read") {
        use paydirt_store::archive_files::Archive;
        let archive=Archive::from_environment;
        let vault=archive(paydirt::environment::PAYDIRT_ARCHIVE_DIR,paydirt::environment::PAYDIRT_ARCHIVE_KEY)?;
        let export=std::env::var_os(paydirt::environment::PAYDIRT_EXPORT_DIR).map(|_|archive(paydirt::environment::PAYDIRT_EXPORT_DIR,paydirt::environment::PAYDIRT_EXPORT_KEY)).transpose()?;
        let mut store=open(&url,names_engine()?)?;
        if command=="trail-read"{
            let tenant=paydirt::parse_id(argument).ok_or("invalid tenant identifier")?;
            println!("{}",serde_json::to_string(&store.read_tenant_trail(&vault,tenant)?)?);
            return Ok(());
        }
        if command=="trail-check"{
            let result=match argument.as_str(){
                "checkpoint"|"verify"=>serde_json::to_value(store.attest_trail(&vault,argument=="checkpoint")?)?,
                "review"=>serde_json::to_value(store.review_trail(&vault)?)?,
                json if json.trim_start().starts_with('{')=>serde_json::to_value(store.accept_trail_restore(&vault,serde_json::from_str(json)?)?)?,
                _=>return Err("expected verify, checkpoint, review or a restore acceptance".into()),
            };
            println!("{}",serde_json::to_string(&result)?);
            return Ok(());
        }
        println!("{}",serde_json::to_string(&store.manage_trail(&vault,export.as_ref(),serde_json::from_str(argument)?)?)?);
        return Ok(())
    }
    if !args.is_empty() {
        // Preserve the host-only provisioning command. Ordinary lowercase verbs use the deployed API.
        if !matches!(args.as_slice(),[entity,method,_] if entity.contains('.') && method.as_bytes().first().is_some_and(u8::is_ascii_uppercase))
        {
            return operator::run(&args).await;
        }
        let [entity, method, argument] = args.as_slice() else {
            return Err("usage: APP ENTITY METHOD JSON".into());
        };
        let config = Config::load()?;
        let broker = config.watch.connect(&url).await?;
        let mut store = open(&url, !config.search.engine.is_empty())?.with_outbox(config.watch.outbox);
        let call = paydirt_store::Call {
            entity: entity.clone(),
            method: method.clone(),
            request: serde_json::from_str(argument)?,
        };
        let result=if let Some(op)=config.operator{
            store.operator_as(call,paydirt::parse_id(&op.actor).ok_or("invalid operator ID")?,paydirt::parse_id(&op.tenant).ok_or("invalid operator tenant")?,op.address)?
        }else{store.operator(call)?};
        if let (Some(event), Some(broker)) = (store.take_committed(), broker) {
            if let Err(e) = broker.publish(event).await {
                eprintln!("watch publication failed: {e}");
            }
        }
        println!("{}", result);
        return Ok(());
    }
    let mut config = Config::load()?;
    let addr = match std::env::var(paydirt::environment::PAYDIRT_LISTEN) {
        Ok(addr) => addr.parse()?,
        Err(std::env::VarError::NotPresent) => config.listen,
        Err(e) => return Err(e.into()),
    };
    // Who may call is said, or nothing is served: an app that was told nothing
    // would answer every call as if its caller were wrong.
    let principals = match std::env::var(paydirt::environment::PAYDIRT_PRINCIPALS) {
        Ok(principals) => principals,
        Err(std::env::VarError::NotPresent)
            if config.authentication.as_ref().is_some_and(|a| {
                a.oidc.is_some() || a.introspection.is_some() || a.sessions || !a.bindings.is_empty()
            }) => "{}".into(),
        Err(std::env::VarError::NotPresent) => return Err(
            "nothing says how a credential is read, so nothing is served: set PAYDIRT_PRINCIPALS to the JSON map of bearer tokens to who they are ('{}' serves what is public and nobody else), or name oidc, introspection, sessions or bindings under authentication in app.json".into(),
        ),
        Err(e) => return Err(e.into()),
    };
    let broker = config.watch.connect(&url).await?;
    // The engine the deployment names, and none for none: whether a write is
    // queued for it, whether the loop that keeps its index runs, and what a
    // search asks are all decided by this one value. OpenSearch is linked in
    // and registered here, so that `"engine": "opensearch"` names it.
    paydirt::search::opensearch::register()?;
    let engine = paydirt::search::named_engine(&config.search.engine, config.search.options.clone()).await?;
    let search = engine.is_some();
    // The files rows refer to: a schema with one does not serve without a
    // store to claim it in, which `assets.dir` names, or the app's database
    // with `assets.database: true` -- its tables made here, as the app's
    // are as it opens the database, and connected to as the app's are.
    let assets = config.assets.store_in(Some(paydirt_store::files_connector(&url))).await?;
    __APP_CRATE__::storage::check_assets(assets.as_deref())?;
    if let Some(files) = &assets { files.check().await?; }
    let store = open(&url, search)?.with_outbox(config.watch.outbox);
    let mut db = Database::from_store(store, &principals)?
        .with_broker(broker.clone())
        .with_assets(assets)
        .allow_general_writes(config.allow_general_writes);
    if let Some(rate) = config.rate {
        db = db.with_rate(paydirt_server::Limiter::new(rate).map_err(|e| e as Box<dyn Error>)?);
    }
    if let Some(every) = config.recheck_every_ms {
        db = db.with_recheck(Duration::from_millis(every)).map_err(|e| format!("recheck_every_ms: {e}"))?;
    }
    if let Some(auth) = config.authentication {
        db = db.with_authentication(auth)?;
    }
    if let Some(page) = config.sign_in {
        db = db.with_sign_in(page)?;
    }
    if let Ok(path) = std::env::var(paydirt::environment::PAYDIRT_POLICY_FILE) {
        let refresh = std::env::var(paydirt::environment::PAYDIRT_POLICY_REFRESH_MS)
            .ok()
            .map(|s| s.parse())
            .transpose()?
            .unwrap_or(5000);
        db = db.with_policy(paydirt::rbac::Policy::file(
            path.into(),
            std::time::Duration::from_millis(refresh),
        )?);
    }
    if let Ok(header) = std::env::var(paydirt::environment::PAYDIRT_ACCOUNT_HEADER) {
        // A page on a named origin may send the account header this server reads.
        if let Some(web) = config.serving.web.as_mut() {
            web.account_header = Some(header.clone());
        }
        db = db.with_account_header(header)?;
    }
    use paydirt::spin::{Lease, Placement};
    let lease = match config.worker_lease.as_deref() {
        None | Some("local") => Lease::Local,
        Some("postgres") => Lease::Postgres {
            dsn: url.clone(),
            retry: Duration::from_secs(1),
        },
        Some(v) => return Err(format!("unknown worker lease {v}").into()),
    };
    let declared:paydirt_store::Policies=serde_json::from_str(POLICIES)?;
    let table = paydirt::search::Names::parse(__APP_CRATE__::storage::SEARCH_TABLE.unwrap_or("[]"))?;
    let source = |url: &str| -> Result<Arc<paydirt_store::search::Source>, String> {
        let store = paydirt_store::Store::open(url, MODEL, POLICIES).map_err(|e| e.to_string())?;
        Ok(Arc::new(paydirt_store::search::Source::new(store, table.clone()).map_err(|e| e.to_string())?))
    };
    // The loop that keeps the engine's index from the queue, under the lease
    // as one process at a time; and what a call wrote, indexed before it answers.
    let indexer = match engine {
        Some(engine) => {
            let rows = source(&url)?;
            let mut x = paydirt::search::Indexer::new(rows.clone(), rows, engine);
            x.shape = paydirt::search::shape_of(&table);
            x.lease = Some(Arc::new(lease.clone()));
            db = db.with_search(paydirt::search::Fresh::new(x.clone()), Default::default());
            Some(x)
        }
        None => None,
    };
    let mut workers = __APP_CRATE__::workers(&db)?;
    if let Some(x) = indexer {
        workers.add(paydirt::search::INDEXER_NAME, Placement::Singleton, move |stop| {
            let x = x.clone();
            async move { x.spin(stop.cancelled()).await }
        })?;
    } else if declared.values().any(|p| p.entity["own"] == "OWN_SEARCH_STALE") {
        // With no engine, every process says so on the queue, for one named
        // again to know what it missed.
        let queue = source(&url)?;
        workers.add(paydirt::search::UNKEPT_NAME, Placement::Everywhere, move |stop| {
            let queue = queue.clone();
            async move {
                paydirt::search::unkept(queue, paydirt::search::stderr(), stop.cancelled()).await;
                Ok(())
            }
        })?;
    }
    let has_retention=declared.values().any(|p|p.application["notify"]["keep"]["days"].as_u64().is_some_and(|days|days>0));
    if let Some(ms) = config.notification_expiry_ms.or(has_retention.then_some(3_600_000)) {
        if ms == 0 {
            return Err("notification expiry interval must be positive".into());
        }
        let url = url.clone();
        let broker = broker.clone();
        let outbox = config.watch.outbox;
        workers.add("payday.notify.expire",Placement::Singleton,move |stop|{
            let url=url.clone();
            let broker=broker.clone();
            async move {
                let mut store=paydirt_store::Store::open(&url,MODEL,POLICIES).map_err(|e|e.to_string())?.with_outbox(outbox);
                store.notification_keep().map_err(|e|e.to_string())?;
                loop {
                    if stop.stopped(){return Ok(())}
                    match store.expire_notifications(None,500) {
                        Ok(n)=>{
                            if let (Some(event),Some(b))=(store.take_committed(),broker.as_ref()){
                                if let Err(e)=b.publish(event).await{eprintln!("notification expiry invalidation: {e}")}
                            }
                            if n==500{tokio::task::yield_now().await;continue}
                        }
                        Err(e)=>eprintln!("notification expiry: {e}"),
                    }
                    tokio::select!{_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(ms))=>{}}
                }
            }
        })?;
    }
    if let (Some(ms), Some(broker)) = (config.watch.drain_every_ms.or(config.watch.outbox.then_some(1_000)), broker) {
        let every = Duration::from_millis(ms);
        // Every process looks at the queue, whichever drains it: that none
        // does is seen nowhere else.
        let queue = url.clone();
        workers.add("paydirt.outbox.late", Placement::Everywhere, move |stop| {
            let url = queue.clone();
            async move {
                let mut store =
                    paydirt_store::Store::open(&url, MODEL, POLICIES).map_err(|e| e.to_string())?;
                outbox::warn_late(&mut store, every, outbox::LATE, stop.cancelled()).await;
                Ok(())
            }
        })?;
        let url = url.clone();
        workers.add("paydirt.outbox", Placement::Singleton, move |stop| {
            let url = url.clone();
            let broker = broker.clone();
            async move {
                let mut store =
                    paydirt_store::Store::open(&url, MODEL, POLICIES).map_err(|e| e.to_string())?;
                outbox::spin(&mut store, &*broker, every, stop.cancelled()).await;
                Ok(())
            }
        })?;
    }
    if let Some(meter) = config.meter {
        let every = Duration::from_millis(meter.every_ms.unwrap_or(86_400_000));
        let retry = Duration::from_millis(meter.retry_ms.unwrap_or(60_000));
        if every.is_zero() || retry.is_zero() || meter.directory.as_os_str().is_empty() {
            return Err("meter intervals and directory are required".into());
        }
        let url = url.clone();
        workers.add("payday.meter.read", Placement::Singleton, move |stop| {
            let url = url.clone();
            let dir = meter.directory.clone();
            async move {
                let mut store =
                    paydirt_store::Store::open(&url, MODEL, POLICIES).map_err(|e| e.to_string())?;
                paydirt_store::meter::periodic(stop, every, retry, |pass| {
                    pass.run(&mut store, |rows| {
                        paydirt_store::meter::directory_sink(&dir, rows)
                    })
                })
                .await
                .map_err(|e| e.to_string())
            }
        })?;
    }
    if let Some(expiry) = config.past_expiry {
        if expiry.every_ms == 0 {return Err("past expiry interval must be positive".into());}
        let url = url.clone();
        workers.add("payday.past.expire", Placement::Singleton, move |stop| {
            let url=url.clone();
            let window=expiry.window.clone();
            async move {
                let mut store=open(&url,search).map_err(|e|e.to_string())?;
                loop {
                    if stop.stopped(){return Ok(())}
                    match store.expire_all_past(|_|Ok(window.clone())) {
                        Ok(results)=>for (tenant,result) in results {if let Err(e)=result{eprintln!("past expiry for {}: {e}",paydirt::format_id(&tenant).unwrap_or_default())}},
                        Err(e)=>eprintln!("past expiry: {e}"),
                    }
                    tokio::select!{_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(expiry.every_ms))=>{}}
                }
            }
        })?;
    }
    if let Some(source) = config.grant_source {
        grants::register(&mut workers, &url, source)?;
    }
    // The message each RPC takes, which a body that is not one is told it is not.
    config.serving.inputs = rpc_inputs()?;
    config.serving.descriptors = Some(DESCRIPTORS);
    // What probes this process, at `/healthz` and `/readyz`: it is ready while
    // the database answers, until it is told to stop.
    let ping = paydirt_store::Ping::new(&url)?;
    let ready = Arc::new(paydirt_server::ready::Ready::default().check(move || {
        let said = ping.ask();
        async move { said.await.map_err(|e| e.to_string()) }
    }));
    config.serving.ready = Some(ready.clone());
    let drain = Duration::from_millis(config.serving.drain_ms);
    let (routes, files) = serve(db.clone(), config.service_name.clone());
    // The app's own routes, which serve a request as a call of an RPC through
    // the same router the calls are served with (`paydirt_server::webcall`).
    let routes = std::sync::Arc::new(routes);
    let door = paydirt_server::webcall::Door::new(routes.clone(), &config.serving).map_err(|e| e as Box<dyn Error>)?;
    let mut http = routes::http(&db, &door);
    // The files rows refer to, at `assets.path`, through the gate the calls go through.
    if let Some(files) = files {
        http = http.merge(__APP_CRATE__::storage::asset_routes(files));
    }
    let listener = paydirt_server::Host::bind_with_routes(addr, config.serving, &config.service_name, routes, http)
        .await
        .map_err(|e| e as Box<dyn Error>)?;
    let told = async {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            if let Ok(mut term) = signal(SignalKind::terminate()) {
                tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
                return;
            }
        }
        let _ = tokio::signal::ctrl_c().await;
    };
    // With a drain, everything goes on as it was until it is over, the workers
    // with it; one of them that fails, or a listener, ends it.
    workers
        .run(lease, ready.stop(told, drain), move |stop| async move {
            let served=listener.serve(stop).await.map_err(|e| e.to_string());
            // What was read while the server stopped, written when nothing is
            // answered any longer. A database that does not take it costs those
            // rows, which the log says, and not the exit.
            let lost = match tokio::time::timeout(Duration::from_secs(2), db.flush_access()).await {
                Ok(written) => written.err().map(|e| e.to_string()),
                Err(_) => Some("the database did not answer for 2s".to_owned()),
            };
            if let Some(err) = lost {
                paydirt::log::say(&format!(
                    "level=ERROR msg=\"access: the record waiting to be written was lost as the server stopped\" err={err:?}"
                ));
            }
            served
        })
        .await
        .map_err(Into::into)
}
