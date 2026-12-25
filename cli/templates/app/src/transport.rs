#[path = "past.rs"]
pub mod past;
#[path = "access.rs"]
pub mod access;
#[path = "presence.rs"]
pub mod presence;
#[cfg(not(target_arch = "wasm32"))]
#[path = "providers.rs"]
mod providers;
use connectrpc::{ConnectError, RequestContext};
use futures_util::{FutureExt, StreamExt};
use paydirt::refusal::{Reason, refuse};
use paydirt::watch::{Broker, Interest, Memory, Subscription};
use paydirt_store::{Call, Fault, Frame, Packet};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

pub const ADMISSION_SCHEMA: &str = include_str!("../generated/storage/admission.json");
pub const MODEL: &str = include_str!("../generated/storage/model.json");
static TRAIL_POLICIES:std::sync::LazyLock<paydirt_store::Policies>=std::sync::LazyLock::new(||serde_json::from_str(POLICIES).expect("service policies"));
pub const POLICIES: &str = include_str!("../generated/storage/policies.json");
/// The current and former names from this application's schema.
pub fn domains() -> &'static paydirt_store::domain::Domains {
    static DOMAINS: std::sync::LazyLock<paydirt_store::domain::Domains> =
        std::sync::LazyLock::new(|| {
            let policies = serde_json::from_str(POLICIES).expect("generated policies");
            paydirt_store::domain::Domains::from_policies(&policies).expect("generated domains")
        });
    &DOMAINS
}

/// The app's storage model, read once.
pub fn model() -> &'static paydirt_store::paydirt_model::Model {
    static SCHEMA: std::sync::LazyLock<paydirt_store::paydirt_model::Model> =
        std::sync::LazyLock::new(|| {
            paydirt_store::paydirt_model::Model::parse(MODEL.as_bytes())
                .expect("generated storage model")
        });
    &SCHEMA
}
/// A relation Guard over this app's entities (payday's `pd.NewRelations`):
/// `checker` asked about what `options` selects, installed with
/// [Database::with_relations].
pub fn relations(
    checker: Arc<dyn paydirt_store::relation::Checker>,
    options: paydirt_store::relation::Options,
) -> Result<paydirt_store::relation::Guard, Fault> {
    let names = paydirt_store::relation::Names::from_storage(MODEL, POLICIES)?;
    paydirt_store::relation::Guard::new(checker, options, names)
}
pub fn header<M: buffa::MessageName + serde::Serialize>(
    row: &M,
) -> Result<paydirt_store::header::Header, Fault> {
    let entity = model().entity(M::FULL_NAME).map_err(Fault::invalid)?;
    paydirt_store::header::Header::read(model(), entity, row)
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Credential {
    Tenant(String),
    Account {
        #[serde(default)]
        topics: paydirt_store::TopicGrants,
        /// The app's own word about this token, handed to its handlers on
        /// the frame ([Frame::token_scope]); nothing generated reads it.
        #[serde(default)]
        scope: String,
        account: String,
        tenant: Option<String>,
        methods: Option<Vec<String>>,
    },
    Principal {
        #[serde(default)]
        topics: paydirt_store::TopicGrants,
        /// As an account's: the app's own word about this token.
        #[serde(default)]
        scope: String,
        tenant: String,
        name: Option<String>,
        actor: Option<String>,
        caller: Option<String>,
        caller_tenant: Option<String>,
        methods: Option<Vec<String>>,
        tenants: Option<Vec<String>>,
        sets: Option<Vec<String>>,
    },
}

#[derive(Clone)]
struct Principal {
    name: Option<String>,
    frame: Frame,
    methods: Option<Vec<String>>,
}

fn tokens(config: &str) -> Result<HashMap<String, Principal>, String> {
    fn id(hex: &str, domain: u8) -> Result<Vec<u8>, String> {
        let bytes = hex::decode(hex).map_err(|e| e.to_string())?;
        if !paydirt::has_domain(&bytes, domain) {
            return Err(format!("invalid domain {domain} ID"));
        }
        Ok(bytes)
    }
    let credentials: HashMap<String, Credential> =
        serde_json::from_str(config).map_err(|e| e.to_string())?;
    credentials
        .into_iter()
        .map(|(token, c)| {
            if token.is_empty() {
                return Err("empty bearer token".into());
            }
            let topics = match &c {
                Credential::Tenant(_) => Default::default(),
                Credential::Principal { topics, .. } | Credential::Account { topics, .. } => {
                    topics.clone()
                }
            };
            let token_scope = match &c {
                Credential::Tenant(_) => String::new(),
                Credential::Principal { scope, .. } | Credential::Account { scope, .. } => {
                    scope.clone()
                }
            };
            let (tenant, actor, caller, caller_tenant, methods, tenants, sets, account, name) =
                match c {
                    Credential::Tenant(tenant) => {
                        (Some(tenant), None, None, None, None, None, None, None, None)
                    }
                    Credential::Account {
                        topics: _,
                        scope: _,
                        account,
                        tenant,
                        methods,
                    } => (
                        tenant,
                        None,
                        None,
                        None,
                        methods,
                        None,
                        None,
                        Some(account),
                        None,
                    ),
                    Credential::Principal {
                        topics: _,
                        scope: _,
                        name,
                        tenant,
                        actor,
                        caller,
                        caller_tenant,
                        methods,
                        tenants,
                        sets,
                    } => (
                        Some(tenant),
                        actor,
                        caller,
                        caller_tenant,
                        methods,
                        tenants,
                        sets,
                        None,
                        name,
                    ),
                };
            if caller.is_some() != caller_tenant.is_some() || (caller.is_some() && actor.is_none())
            {
                return Err("incomplete represented principal".into());
            }
            Ok((
                token,
                Principal {
                    frame: Frame {
                        address: None,
                        delegated: false,
                        nobody: false,
                        methods: None,
                        row: None,
                        caller_row: None,
                        counterpart: None,
                        topics,
                        tenant: tenant
                            .as_deref()
                            .map(|v| id(v, 1))
                            .transpose()?
                            .unwrap_or_default(),
                        account: account
                            .map(|v| {
                                paydirt::parse_id(&v)
                                    .filter(|id| *id != [0; 16])
                                    .map(|id| id.to_vec())
                                    .ok_or("invalid account ID")
                            })
                            .transpose()?,
                        tenants: tenants
                            .map(|v| v.iter().map(|t| id(t, 1)).collect::<Result<_, _>>())
                            .transpose()?,
                        sets: sets
                            .map(|v| {
                                v.iter()
                                    .map(|t| {
                                        let bytes = hex::decode(t).map_err(|e| e.to_string())?;
                                        if bytes.len() != 16
                                            || !paydirt::has_domain(&bytes, bytes[9])
                                        {
                                            return Err("invalid set ID".into());
                                        }
                                        Ok(bytes)
                                    })
                                    .collect::<Result<_, String>>()
                            })
                            .transpose()?,
                        actor: actor.as_deref().map(|v| id(v, 2)).transpose()?,
                        caller: caller.as_deref().map(|v| id(v, 2)).transpose()?,
                        caller_tenant: caller_tenant.as_deref().map(|v| id(v, 1)).transpose()?,
                        presence: None,
                        token_scope,
                        trace: Vec::new(),
                        action: String::new(),
                    },
                    methods,
                    name,
                },
            ))
        })
        .collect()
}

/// What a stream is told of a broker that failed: its words are the log's.
/// A stream the broker cut off for falling behind is told so, as payday's
/// `watch.ErrBehind`: ResourceExhausted, and to ask again.
fn broken(ctx: &RequestContext, e: impl Into<String>) -> ConnectError {
    let e = e.into();
    if e == paydirt::watch::BEHIND {
        return refuse(Reason::FellBehind, e);
    }
    let method = ctx.extensions().get::<Frame>().map(|f| f.action.clone()).unwrap_or_default();
    error(Fault::internal(e).within(&method))
}
/// What a caller is told of `f`: as it is in a code a caller acts on, and in
/// words of the server's own, its cause said on the log, when its words are
/// not the caller's (`Fault::told`).
pub fn error(f: Fault) -> ConnectError {
    f.into_connect()
}

pub type TenantPolicy=dyn Fn(&Frame,&str)->Result<Option<Vec<[u8;16]>>,ConnectError>+Send+Sync;
#[derive(Clone)]
pub struct Database {
    flushing_access:Arc<std::sync::atomic::AtomicBool>,
    presence: Option<Arc<presence::Verify>>,
    #[cfg(not(target_arch = "wasm32"))]
    providers: Option<Arc<providers::Providers>>,
    #[cfg(not(target_arch = "wasm32"))]
    rate: Option<Arc<paydirt_server::Limiter>>,
    #[cfg(not(target_arch = "wasm32"))]
    search: Option<Arc<Searched>>,
    capture_origin: bool,
    pub(crate) broker: Option<Arc<dyn Broker>>,
    principals: Arc<HashMap<String, Principal>>,
    lock: Arc<async_lock::Mutex<()>>,
    general_writes: bool,
    policy: Option<paydirt::rbac::Policy>,
    tenant_policy: Option<Arc<TenantPolicy>>,
    account_header: String,
    resolve: Option<Arc<Resolver>>,
    /// How often an open stream's caller is asked about (`with_recheck`).
    recheck: std::time::Duration,
    /// The store the gate claims the files a write sets in (`with_assets`).
    assets: Option<Arc<paydirt::asset::Store>>,
    /// What every call to the store is asked about first (`with_relations`).
    relations: Option<paydirt_store::relation::Guard>,
    /// Which sets a caller may see (`with_sets`).
    sets: Option<Arc<SetsOf>>,
    #[cfg(not(target_arch = "wasm32"))]
    queue: std::sync::mpsc::Sender<(
        Packet,
        futures_channel::oneshot::Sender<Result<Value, Fault>>,
    )>,
}

/// payday's `frame.Sets`: which sets, the rows of the entity a schema's
/// field 3 names, the party of `frame` may see -- `None` for every one.
pub type SetsOf = dyn Fn(&Frame) -> futures_util::future::BoxFuture<'static, Result<Option<Vec<[u8; 16]>>, ConnectError>>
    + Send
    + Sync;
/// What a call's sets are asked from, kept for a stream to ask again each
/// time it reads: the credential's grant and the caller asked as a party.
#[derive(Clone)]
struct SetsAsked {
    grant: Option<Vec<Vec<u8>>>,
    caller: Option<Frame>,
}
/// The RPC a read is made inside, where it is not the read's own method: what
/// the relations are asked about it as (payday's `grpc.Method`), the read's
/// own method their operation -- `/payday.ResourceService/Search` for the
/// Lists and Gets a search reads its rows by.
#[derive(Clone, Copy)]
pub(crate) struct Within(pub &'static str);
/// A read made in a transaction of its own whose answer nothing reads until
/// the transaction is closed -- a stream's -- holds here what the relations
/// are still to be asked of its answer, and asks it with the store free.
#[derive(Clone, Default)]
struct Later(Arc<std::sync::Mutex<Option<(Option<Frame>, paydirt_store::relation::Decided)>>>);
/// The call a request was decided as before its transaction began, until the
/// call is made.
#[derive(Clone)]
struct Predecided(Arc<std::sync::Mutex<Option<(Call, paydirt_store::relation::Decided)>>>);
/// The frame the relations are asked about for a call made in `ctx`, before
/// its transaction or in it: the caller's, as the search it is made for when
/// it is one ([Within]).
fn asked(ctx: &RequestContext) -> Option<Frame> {
    // Nobody is asked of no relation: a call with no credential is one with
    // no frame to ask about.
    let mut f = Database::caller(ctx)?.clone();
    if let Some(w) = ctx.extensions().get::<Within>() {
        f.action = w.0.into();
    }
    Some(f)
}
type Resolver = dyn Fn(&RequestContext) -> Result<Option<String>, ConnectError> + Send + Sync;
type Reply = Pin<Box<dyn Future<Output = Result<Value, ConnectError>> + Send>>;
type Pending = futures_util::future::BoxFuture<'static, Result<Value, Fault>>;
#[derive(Clone)]
struct Session(String);
#[derive(Clone)]
struct PolicyRevision(u64);
#[derive(Clone)]
struct ResolvedKey(String);
/// What an open stream's caller is asked about again with, put on every call
/// that was let in (payday's `gate.Recheck`). A method anybody may call is asked
/// only whether the credential ran out: nobody can be stopped from calling it.
#[derive(Clone)]
struct Standing {
    db: Database,
    public: bool,
    entity: String,
    method: String,
    direct: bool,
    account_method: bool,
}
/// The gate is asked again about a stream that is open, and nobody is calling.
#[derive(Clone)]
struct Again;
/// The call is made inside a stream that is open, as whom it was opened by:
/// its credential is not asked about again here, but beside the stream, where
/// a store that cannot answer ends nothing.
#[derive(Clone)]
pub(crate) struct Opened;
/// Whether `e`, of asking about a credential again, says that it is no good
/// any more, rather than that nobody could say (payday's `gate.IsRefusal`).
/// Unimplemented is a server asked that has no such method.
pub(crate) fn stands_refused(e: &ConnectError) -> bool {
    use connectrpc::ErrorCode::*;
    matches!(
        e.code,
        PermissionDenied | Unauthenticated | NotFound | FailedPrecondition | InvalidArgument
    )
}
/// The call came in by the sandbox's `dev` door (`src/worker.rs`): general
/// writes are not closed to it, and everything else is as it is on any other.
/// A native server has no such door, and no such type.
#[cfg(target_arch = "wasm32")]
#[derive(Clone)]
pub(crate) struct Dev;
/// `ctx` with the one `authorization` header payday reads of several: the first
/// that is of the scheme this server reads, whatever the others are, and none
/// where none is.
fn one_credential(mut ctx: RequestContext) -> RequestContext {
    let read = |v: &[u8]| {
        v.starts_with(b"Bearer ") || cfg!(target_arch = "wasm32") && v.starts_with(b"Plain ")
    };
    let mut headers = ctx.headers().clone();
    let first = headers.get_all("authorization").iter().find(|v| read(v.as_bytes())).cloned();
    headers.remove("authorization");
    if let Some(v) = first {
        headers.insert("authorization", v);
    }
    let extensions = std::mem::take(ctx.extensions_mut());
    let one = RequestContext::new(headers)
        .with_deadline(ctx.deadline())
        .with_extensions(extensions)
        .with_spec(ctx.spec())
        .with_protocol(ctx.protocol());
    match ctx.path() {
        Some(path) => one.with_path(path),
        None => one,
    }
}
/// Who a sandbox's `authorization: Plain` was read as.
#[cfg(target_arch = "wasm32")]
#[derive(Clone)]
struct Believed(Principal);
/// A general write is how the servers write and not how a caller asks, so it is
/// refused whoever asks (payday's `grpcx.ErrClosed`).
fn closed(action: &str) -> ConnectError {
    refuse(
        Reason::MethodClosed,
        format!("{action} is not served; it is how the servers write, not how a caller asks"),
    )
}

impl Database {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open(url: &str, config: &str) -> Result<Self, String> {
        let store = paydirt_store::Store::open(url, MODEL, POLICIES).map_err(|e| e.to_string())?;
        Self::from_store(store, config)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_store(mut store: paydirt_store::Store, config: &str) -> Result<Self, String> {
        crate::storage::register_types();
        let capture_origin = store.has_admission();
        let principals = Arc::new(tokens(config)?);
        let (queue, events) = std::sync::mpsc::channel::<(
            Packet,
            futures_channel::oneshot::Sender<Result<Value, Fault>>,
        )>();
        std::thread::Builder::new()
            .name("paydirt-database".into())
            .spawn(move || {
                for (packet, reply) in events {
                    // A panic is the packet's: this thread serves every call.
                    let _ = reply.send(store.serve(packet));
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self {
            providers: None,
            rate: None,
            search: None,
            capture_origin,
            principals,
            lock: Default::default(),
            flushing_access:Default::default(),
            queue,
            broker: Some(Arc::new(Memory::default())),
            general_writes: false,
            policy: None,
            tenant_policy: None,
            account_header: "paydirt-tenant".into(),
            presence: None,
            resolve: None,
            recheck: std::time::Duration::from_secs(60),
            assets: None,
            relations: None,
            sets: None,
        })
    }
    #[cfg(target_arch = "wasm32")]
    pub fn worker(config: &str) -> Result<Self, String> {
        crate::storage::register_types();
        Ok(Self {
            capture_origin: true,
            principals: Arc::new(tokens(config)?),
            lock: Default::default(),
            flushing_access:Default::default(),
            broker: Some(Arc::new(Memory::default())),
            general_writes: false,
            policy: None,
            tenant_policy: None,
            account_header: "paydirt-tenant".into(),
            presence: None,
            resolve: None,
            recheck: std::time::Duration::from_secs(60),
            // The page's files, claimed in its memory as payday's sandbox does.
            assets: Some(paydirt::asset::Store::in_memory()),
            relations: None,
            sets: None,
        })
    }
    /// Resolve an application credential to a host-registered principal.
    pub fn with_broker(mut self, broker: Option<Arc<dyn Broker>>) -> Self {
        self.broker = broker;
        self
    }
    /// Asks `guard` about every call to the store -- each generated operation
    /// and each one an app's own RPC makes -- before it is sent, and about what
    /// a read carried before it is answered (payday's `Sink.WithRelations`).
    /// With none, a call is sent as it is, at no cost.
    pub fn with_relations(mut self, guard: paydirt_store::relation::Guard) -> Self {
        self.relations = Some(guard);
        self
    }
    /// Narrows every read of a schema with a set at field 3 to the sets `of`
    /// says the caller may see (payday's `pd.Grouped(of)`), beside the wall:
    /// a set of another tenant opens none of its rows.
    ///
    /// `of` answers for the actor alone. A represented call that is not
    /// delegated sees what both of its parties may see, each asked; the
    /// credential's sets narrow what is left. A call an account makes as
    /// itself is not asked. It is asked once a call, and by a stream each
    /// time it reads, before any transaction is begun; an error fails the
    /// call: answer `None` for every set, never an empty list for an engine
    /// that could not say.
    pub fn with_sets(
        mut self,
        of: impl Fn(&Frame) -> futures_util::future::BoxFuture<'static, Result<Option<Vec<[u8; 16]>>, ConnectError>>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.sets = Some(Arc::new(of));
        self
    }
    /// The sets of `frame`'s call: what `of` says of each party asked, met,
    /// and then with the credential's grant.
    async fn sets_of(&self, frame: &Frame, asked: &SetsAsked) -> Result<Option<Vec<Vec<u8>>>, ConnectError> {
        let Some(of) = &self.sets else {
            return Ok(asked.grant.clone());
        };
        fn meet(a: Option<Vec<Vec<u8>>>, b: Option<Vec<Vec<u8>>>) -> Option<Vec<Vec<u8>>> {
            match (a, b) {
                (None, b) => b,
                (a, None) => a,
                (Some(a), Some(b)) => Some(a.into_iter().filter(|v| b.contains(v)).collect()),
            }
        }
        let ask = |f: &Frame| {
            let answer = of(f);
            async move {
                let Some(vs) = answer.await? else { return Ok(None) };
                if vs.iter().any(|id| !paydirt::has_domain(id, id[9]) || *id == [0; 16]) {
                    return Err(ConnectError::internal("sets returned an invalid identifier"));
                }
                Ok::<_, ConnectError>(Some(vs.into_iter().map(|id| id.to_vec()).collect()))
            }
        };
        let mut given = ask(frame).await?;
        if let Some(caller) = &asked.caller {
            let caller = Frame {
                action: frame.action.clone(),
                ..caller.clone()
            };
            given = meet(given, ask(&caller).await?);
        }
        Ok(meet(given, asked.grant.clone()))
    }
    /// Who is calling, by the frame `authorize` made: none for a call with
    /// no credential, which a method the deployment made public is served
    /// to as nobody ([Frame::nobody]). Ask this where "signed in" is meant:
    /// `ctx.extensions().get::<Frame>()` is `Some` on such a call too.
    pub fn caller(ctx: &RequestContext) -> Option<&Frame> {
        ctx.extensions().get::<Frame>().filter(|f| !f.is_nobody())
    }
    /// The Guard installed, if any.
    pub fn relations(&self) -> Option<&paydirt_store::relation::Guard> {
        self.relations.as_ref()
    }
    /// The store the gate claims the files a write sets in: the server's, which
    /// `assets.dir` makes, or one the app hands in. A schema with a field that
    /// is a `payday.Asset` does not serve without one.
    pub fn with_assets(mut self, store: Option<Arc<paydirt::asset::Store>>) -> Self {
        self.assets = store;
        self
    }
    pub fn assets(&self) -> Option<&Arc<paydirt::asset::Store>> {
        self.assets.as_ref()
    }
    /// The tenant of `alias`, read outside any caller's wall: what the file
    /// route resolves `@alias` with, once the call was admitted.
    pub async fn tenant_by_alias(&self, alias: String) -> Result<Option<[u8; 16]>, ConnectError> {
        let found = {
            let _guard = self.lock.lock_arc().await;
            self.send(Packet::TenantByAlias { alias }).await?
        };
        if found.is_null() {
            return Ok(None);
        }
        use base64::Engine;
        found
            .as_str()
            .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
            .and_then(|v| <[u8; 16]>::try_from(v).ok())
            .map(Some)
            .ok_or_else(|| ConnectError::internal("invalid tenant of an alias"))
    }
    /// Every file a row of this app refers to (payday's generated
    /// `AssetRefs`), by the columns that are a `payday.Asset` or hold
    /// them, claimed or stamped: a tenant and a digest for each place of a row
    /// that holds one, as often as rows hold it. Read below the wall -- every tenant's rows, and a row
    /// erased by a stamp with them -- a column at a time, a page at a time; a
    /// read that fails is yielded, and is the end. A `ref` this server did not
    /// write is a digest of no tenant, every tenant's.
    ///
    /// What the history of a row and the trail hold is not here: a file is
    /// the rows' while a row holds it.
    #[allow(dead_code)]
    pub fn asset_refs(
        &self,
    ) -> impl futures_util::Stream<Item = Result<paydirt::asset::Held, ConnectError>> + Send + '_ {
        use futures_util::TryStreamExt;
        futures_util::stream::try_unfold(Some(None::<Value>), move |after| async move {
            let Some(after) = after else {
                return Ok::<_, ConnectError>(None);
            };
            let page = {
                let _guard = self.lock.lock_arc().await;
                self.send(Packet::AssetRefs { after }).await?
            };
            let refs: Vec<Result<paydirt::asset::Held, ConnectError>> = page["refs"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|r| {
                    Ok(paydirt::asset::Held {
                        tenant: r["tenant"].as_str().and_then(paydirt::parse_id),
                        digest: r["digest"].as_str().unwrap_or_default().to_owned(),
                    })
                })
                .collect();
            let next = page.get("next").filter(|v| !v.is_null()).cloned().map(Some);
            Ok(Some((futures_util::stream::iter(refs), next)))
        })
        .try_flatten()
    }
    /// Erases the files `digests` of `tenant` now, except those a row still
    /// refers to -- a row of `tenant`'s, or a `ref` whose tenant cannot be
    /// read -- which it passes over, and answers which it erased and which it
    /// kept (payday's generated `AssetErase`). What an app that forgets a
    /// person calls, after erasing or emptying the rows that held the
    /// person's files. It reads every row's file to know ([Self::asset_refs]);
    /// a digest the app keeps in a column of its own is not read, and such an
    /// app asks its own rows and calls the store's `erase`.
    #[allow(dead_code)]
    pub async fn asset_erase(
        &self,
        tenant: &[u8; 16],
        digests: &[&str],
    ) -> Result<(Vec<String>, Vec<String>), ConnectError> {
        use futures_util::TryStreamExt;
        let store = self.assets.clone().ok_or_else(|| {
            ConnectError::failed_precondition("this server keeps no files: it was given no store")
        })?;
        let held: Vec<paydirt::asset::Held> = self
            .asset_refs()
            .try_filter(|h| std::future::ready(h.tenant.is_none_or(|t| t == *tenant)))
            .try_collect()
            .await?;
        store
            .erase_unheld(tenant, digests, held)
            .await
            .map_err(ConnectError::internal)
    }
    /// The tenant of the row a write sets a file of, read through the
    /// caller's wall outside any request's transaction: what the gate claims
    /// the file for.
    pub(crate) async fn asset_tenant(
        &self,
        ctx: &RequestContext,
        entity: &str,
        row: paydirt::asset::gate::Row,
    ) -> Result<[u8; 16], ConnectError> {
        let frame = Database::caller(ctx)
            .cloned()
            .ok_or_else(|| ConnectError::unauthenticated("recognized credential required"))?;
        let (add, index, mut request) = match row {
            paydirt::asset::gate::Row::Item { index, item } => (true, index, item),
            paydirt::asset::gate::Row::Ref(r) => (false, None, r),
        };
        let mut frame = frame;
        let mut verdict = None;
        if let Some(guard) = &self.relations {
            // The row it reads -- the one an Add's item names first on its
            // way to the tenant, or the one a write writes -- is decided as
            // that row's Get before it is read, for the frame the call is
            // decided as, and read by the key it was decided as.
            let reader = frame.clone();
            frame = asked(ctx).ok_or_else(|| ConnectError::unauthenticated("recognized credential required"))?;
            let (target, at) = if add {
                let (json, target) =
                    paydirt_store::asset_first_hop(model(), &TRAIL_POLICIES, entity).map_err(error)?;
                (target, Some(json))
            } else {
                (entity.to_owned(), None)
            };
            let named = match &at {
                Some(json) => request.get(json).cloned(),
                None => Some(request.clone()),
            };
            let mut decided = paydirt_store::relation::Verdict::default();
            if let Some(r) = named.filter(|v| !v.is_null()) {
                let call = Call { entity: target, method: "Get".into(), request: serde_json::json!({ "ref": r }) };
                let d = guard
                    .decide(model(), Some(&frame), call, &self.peeking(reader))
                    .await
                    .map_err(error)?;
                let r = d.call.request["ref"].clone();
                match &at {
                    Some(json) => request[json.as_str()] = r,
                    None => request = r,
                }
                decided = d.verdict;
            }
            verdict = Some(decided);
        }
        let packet = Packet::AssetTenant { frame, entity: entity.into(), add, index, request, verdict };
        let found = {
            let _guard = self.lock.lock_arc().await;
            self.send(packet).await?
        };
        use base64::Engine;
        found
            .as_str()
            .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
            .and_then(|v| <[u8; 16]>::try_from(v).ok())
            .ok_or_else(|| ConnectError::internal("invalid tenant of a row"))
    }
    /// The engine a search asks (payday's docs/guide/search.md §7), and what a
    /// call wrote indexed before it answers (§14).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_search(mut self, fresh: paydirt::search::Fresh, limits: SearchLimits) -> Self {
        self.search = Some(Arc::new(Searched {
            fresh,
            calls: Arc::new(tokio::sync::Semaphore::new(limits.engine_calls.max(1))),
            limits,
        }));
        self
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn searched(&self) -> Option<&Searched> {
        self.search.as_deref()
    }
    async fn subscribe(
        &self,
        ctx: &RequestContext,
        interest: Interest,
        entity: &str,
    ) -> Result<Subscription, ConnectError> {
        let broker = self
            .broker
            .as_ref()
            .ok_or_else(|| refuse(Reason::NoBroker, "nothing to watch: watch.broker is none"))?;
        let mut changes = broker
            .subscribe(interest)
            .await
            .map_err(|e| broken(ctx, e))?;
        // A membership change can invalidate the frame even when the selected rows do not change.
        if Database::caller(ctx).is_some_and(|f| f.account.is_some() && !f.tenant.is_empty())
        {
            let package = entity.rsplit_once('.').map(|(p, _)| p).unwrap_or("");
            for name in ["Tenant", "Holder"] {
                let members = broker
                    .subscribe(Interest {
                        service: format!("/{package}.{name}Service/"),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| broken(ctx, e))?;
                changes = futures_util::stream::select(changes, members).boxed();
            }
        }
        Ok(changes)
    }
    async fn next_change(
        &self,
        ctx: &RequestContext,
        stream: &mut Subscription,
        reconcile_topics: bool,
    ) -> Result<(), ConnectError> {
        // Whether the caller may still have the stream is asked beside it
        // (`enforce_presence`), however long nothing changes.
        let first = if reconcile_topics {
            let read = stream.next().fuse();
            let tick = futures_timer::Delay::new(std::time::Duration::from_secs(1)).fuse();
            futures_util::pin_mut!(read, tick);
            futures_util::select_biased! {
                event=read=>event,
                _=tick=>return Ok(()),
            }
        } else {
            stream.next().await
        };
        // And whatever else is already queued, as payday's `watch.Next`: the
        // caller reads every row once for all of them, so a stream that fell
        // behind gets cheaper rather than further behind.
        let mut event = first;
        loop {
            event
                .ok_or_else(|| refuse(Reason::FellBehind, paydirt::watch::BEHIND))?
                .map_err(|e| broken(ctx, e))?;
            match stream.next().now_or_never() {
                Some(next) => event = next,
                None => return Ok(()),
            }
        }
    }
    pub fn with_resolver(
        mut self,
        resolve: impl Fn(&RequestContext) -> Result<Option<String>, ConnectError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.resolve = Some(Arc::new(resolve));
        self
    }
    /// How often everything a new call would be asked is asked of an open
    /// stream's caller. A minute where nothing is said, as payday's.
    pub fn with_recheck(mut self, every: std::time::Duration) -> Result<Self, String> {
        if every.is_zero() {
            return Err("asking about an open stream again takes a positive interval".into());
        }
        self.recheck = every;
        Ok(self)
    }
    pub fn allow_general_writes(mut self, allow: bool) -> Self {
        self.general_writes = allow;
        self
    }
    /// Install the application's method admission and tenant scope policy.
    pub fn with_tenant_policy(mut self, policy:impl Fn(&Frame,&str)->Result<Option<Vec<[u8;16]>>,ConnectError>+Send+Sync+'static)->Self {
        self.tenant_policy=Some(Arc::new(policy));self
    }
    pub fn with_policy(mut self, policy: paydirt::rbac::Policy) -> Self {
        self.policy = Some(policy);
        self
    }
    pub fn with_account_header(mut self, header: String) -> Result<Self, String> {
        if header.is_empty()
            || header.starts_with("grpc-")
            || header.ends_with("-bin")
            || !header
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err("invalid account tenant header".into());
        }
        self.account_header = header;
        Ok(self)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_rate(mut self, limiter: paydirt_server::Limiter) -> Self {
        self.rate = Some(Arc::new(limiter));
        self
    }
    pub async fn authorize(
        &self,
        ctx: RequestContext,
        entity: &str,
        method: &str,
        public: bool,
        direct: bool,
        account_method: bool,
    ) -> Result<RequestContext, ConnectError> {
        self.authorize_cost(ctx, entity, method, public, direct, account_method, 1)
            .await
    }
    pub async fn authorize_cost(
        &self,
        mut ctx: RequestContext,
        entity: &str,
        method: &str,
        public: bool,
        direct: bool,
        account_method: bool,
        cost: usize,
    ) -> Result<RequestContext, ConnectError> {
        let action = format!("/{entity}Service/{method}");
        #[cfg(target_arch = "wasm32")]
        {
            use wasm_bindgen::prelude::*;
            #[wasm_bindgen]
            extern "C" {
                #[wasm_bindgen(js_namespace=console,js_name=debug)]
                fn debug(format: &str, service: &str, method: &str);
            }
            if ctx.extensions().get::<Again>().is_none() {
                debug(
                    &format!("%c{entity}Service/%c{method}"),
                    "color:#5985a8",
                    "color:#688155",
                );
            }
        }
        // Refused below, once the caller and the policy were asked: a call with
        // no caller is Unauthenticated first, closed or not.
        let shut = !self.general_writes && matches!(method, "Patch" | "Apply");
        #[cfg(target_arch = "wasm32")]
        let shut = shut && ctx.extensions().get::<Dev>().is_none();
        let opened = ctx.extensions().get::<Opened>().is_some();
        if ctx.headers().get_all("authorization").iter().count() > 1 {
            if !public || direct {
                return Err(ConnectError::unauthenticated(
                    "multiple authorization headers",
                ));
            }
            ctx = one_credential(ctx);
        }
        let resolved = if opened {
            ctx.extensions().get::<ResolvedKey>().map(|k| k.0.clone())
        } else {
            self.resolve
                .as_ref()
                .map(|r| r(&ctx))
                .transpose()?
                .flatten()
        };
        let header = ctx.headers().get("authorization");

        let token = resolved.as_deref().or_else(|| {
            header?
                .to_str()
                .ok()?
                .split_once(' ')
                .filter(|(s, _)| s.eq_ignore_ascii_case("Bearer"))
                .map(|(_, v)| v)
        });
        let presented = token.is_some();
        let mut principal = token.and_then(|t| self.principals.get(t)).cloned();
        // A credential that names nobody here, on a method that needs nobody:
        // the call is nobody's, and is refused as this says where it cannot be.
        #[cfg_attr(target_arch = "wasm32", allow(unused_mut))]
        let mut refused: Option<ConnectError> = None;
        #[cfg(not(target_arch = "wasm32"))]
        if principal.is_none()
            && let Some(auth) = &self.providers
        {
            let read = async {
                let Some(e) = (if opened {
                    self.evidence(&ctx).cloned()
                } else {
                    auth.verify(&ctx).await?
                }) else {
                    return Ok(None);
                };
                let selected=auth.principal(&e,&action)?;
                if auth.uses_session(&ctx)? && let Some(actor)=selected.frame.actor.as_ref().filter(|a|paydirt::has_domain(a,2)) {
                    let session=ctx.extensions().get::<Session>().map(|s|s.0.clone());
                    let _guard=if session.is_none(){Some(self.lock.lock_arc().await)}else{None};
                    self.send(Packet::SessionHolder{session,tenant:selected.frame.tenant.clone(),actor:actor.clone()}).await?;
                }
                Ok::<_, ConnectError>(Some((selected, e)))
            };
            match read.await {
                Ok::<_, ConnectError>(Some((selected, e))) => {
                    principal = Some(selected);
                    ctx.extensions_mut().insert(providers::Verified(e));
                }
                Ok(None) => {}
                // Not of a call already admitted, whose caller is asked about
                // again; nor a credential that could not be asked about, which
                // is Unavailable.
                Err(e) if public
                    && !direct
                    && e.code == connectrpc::ErrorCode::Unauthenticated
                    && ctx.extensions().get::<providers::Verified>().is_none() =>
                {
                    refused = Some(e);
                }
                Err(e) => return Err(e),
            }
        }
        #[cfg(target_arch = "wasm32")]
        if principal.is_none() && resolved.is_none() {
            principal = self.believed(&mut ctx).await?;
        }
        let Some(mut principal) = principal else {
            let refused = refused
                .or_else(|| presented.then(|| refuse(Reason::UnknownToken, "no such token")));
            // Whom it says it represents is nothing: there is no credential to
            // represent them with.
            if public && !direct {
                // The caller is told nothing of what was wrong, so the log is;
                // but the cookie of a session this server does not know is
                // cleared, or the page would send it with every call.
                if let Some(e) = &refused {
                    paydirt::log::say(&format!(
                        "level=WARN msg=\"a credential refused, and its call served as nobody\" method={action} cause={:?}",
                        e.message.as_deref().unwrap_or_default()
                    ));
                    #[cfg(not(target_arch = "wasm32"))]
                    paydirt_server::call::say(&ctx, e.response_headers());
                }
                if shut {
                    return Err(closed(&action));
                }
                // Served as nobody: in no tenant, so the store reads it the
                // rows of a type in none and refuses the rest, and counted
                // against nobody's bucket, since nobody has one.
                let address = ctx
                    .extensions()
                    .get::<std::net::SocketAddr>()
                    .map(|a| a.ip().to_string());
                let frame = Frame::nobody(action, address);
                access::Attempt::frame(&ctx, &frame, &frame.action);
                ctx.extensions_mut().insert(frame);
                return Ok(ctx);
            }
            if let Some(e) = refused {
                return Err(e);
            }
            return Err(ConnectError::unauthenticated(
                "recognized credential required",
            ));
        };
        // What the call says it is for, read off every call: here for the
        // calls no generated gate started.
        if ctx.extensions().get::<access::Said>().is_none()
            && let Some(v) = access::said(&ctx)?
        {
            ctx.extensions_mut().insert(access::Said(v));
        }
        if let Some(key) = resolved {
            ctx.extensions_mut().insert(ResolvedKey(key));
        }
        if !opened {
            ctx.extensions_mut().insert(Standing {
                db: self.clone(),
                public,
                entity: entity.into(),
                method: method.into(),
                direct,
                account_method,
            });
        }
        if let Some(remote)=ctx.extensions().get::<std::net::SocketAddr>(){principal.frame.address=Some(remote.ip().to_string());}
        access::Attempt::frame(&ctx,&principal.frame,&action);
        let private = ["OWN_AUDIT","OWN_ACCESS"].contains(&TRAIL_POLICIES.get(entity).and_then(|p|p.entity["own"].as_str()).unwrap_or(""));
        if private && (!access::OPTIONS.reads || !access::OPTIONS.holders && self.policy.is_none() && principal.methods.is_none()) {
            return Err(ConnectError::permission_denied("explicit trail read grant required"));
        }
        if principal.methods.as_ref().is_some_and(|allowed| {
            !allowed
                .iter()
                .any(|grant| paydirt::tenant::covers(grant, &action))
        }) {
            return Err(ConnectError::permission_denied(
                "method outside credential grant",
            ));
        }
        let (principal, bound) = self.represented(&mut ctx, principal, &action, direct)?;
        if direct && principal.frame.caller.is_some() {
            return Err(ConnectError::permission_denied(
                "direct credential required",
            ));
        }
        let mut frame = principal.frame.clone();
        let mut name = principal.name.clone();
        if let Some(account) = &frame.account {
            if account_method {
                if !frame.tenant.is_empty() {
                    return Err(ConnectError::permission_denied(
                        "credential is bound to a tenant",
                    ));
                }
                frame.actor = Some(account.clone());
            } else {
                let mut headers = ctx.headers().get_all(&self.account_header).iter();
                let selector = headers
                    .next()
                    .map(|v| v.to_str())
                    .transpose()
                    .map_err(|_| ConnectError::invalid_argument("invalid tenant selector"))?
                    .unwrap_or("");
                if headers.next().is_some() {
                    return Err(ConnectError::invalid_argument("multiple tenant selectors"));
                }
                let _guard = self.lock.lock_arc().await;
                #[derive(Deserialize)]
                struct Member {
                    actor: Vec<u8>,
                    tenant: Vec<u8>,
                    name: String,
                }
                let found = self
                    .send(Packet::ResolveAccount {
                        account: account.clone(),
                        bound: (!frame.tenant.is_empty()).then(|| frame.tenant.clone()),
                        selector: selector.to_string(),
                    })
                    .await?;
                let member: Member = serde_json::from_value(found)
                    .map_err(|_| ConnectError::internal("invalid membership"))?;
                frame.actor = Some(member.actor);
                frame.tenant = member.tenant;
                name = Some(member.name);
            }
        } else if account_method {
            return Err(ConnectError::failed_precondition(
                "an account makes this call as itself",
            ));
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(limiter) = &self.rate
            && cost > 0
        {
            let tenant = if frame.tenant.is_empty() {
                frame.account.as_deref().unwrap_or_default()
            } else {
                &frame.tenant
            };
            if !tenant.is_empty() {
                limiter.charge(tenant, cost)?;
            }
        }
        #[cfg(target_arch = "wasm32")]
        let _ = cost;
        if let Some(policy) = &self.policy {
            let (revision, snapshot) = policy.pin();
            if !account_method && !name.as_deref().is_some_and(|n| snapshot.allows(n, &action)) {
                return Err(ConnectError::permission_denied(
                    "method outside holder roles",
                ));
            }
            ctx.extensions_mut().insert(PolicyRevision(revision));
        }
        if !frame.tenant.is_empty()
            && (self.tenant_policy.is_some() || bound.caller.is_some() || bound.grant.is_some())
        {
            // What a party may see: the tenant policy's answer for it, or,
            // where it gives none, the tenants the party holds.
            let holds = |f: &Frame| -> Result<Vec<Vec<u8>>, ConnectError> {
                if let Some(policy) = &self.tenant_policy
                    && let Some(owners) = policy(f, &action)?
                {
                    if owners.iter().any(|id| !paydirt::has_domain(id, 1)) {
                        return Err(ConnectError::internal(
                            "tenant policy returned an invalid identifier",
                        ));
                    }
                    return Ok(owners.into_iter().map(|id| id.to_vec()).collect());
                }
                Ok(f.tenants.clone().unwrap_or_else(|| vec![f.tenant.clone()]))
            };
            // A represented call that is not delegated sees what both of its
            // parties see, each asked; the credential's grant last, since it
            // can only take away.
            let mut tenants = holds(&frame)?;
            if let Some(caller) = &bound.caller {
                let theirs = holds(caller)?;
                tenants.retain(|t| theirs.contains(t));
            }
            if let Some(granted) = &bound.grant {
                tenants.retain(|t| granted.contains(t));
            }
            frame.tenants = Some(tenants);
        }
        if shut {
            return Err(closed(&action));
        }
        frame.action = action;
        if self.sets.is_some() && !frame.tenant.is_empty() {
            let asked = SetsAsked {
                grant: frame.sets.clone(),
                caller: bound.caller.clone(),
            };
            frame.sets = self.sets_of(&frame, &asked).await?;
            ctx.extensions_mut().insert(asked);
        }
        if let Some(trace) = ctx
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split('-').nth(1))
            .filter(|s| s.len() == 32)
            .and_then(|v| hex::decode(v).ok())
        {
            frame.trace = trace;
        }
        access::Attempt::frame(&ctx,&frame,&frame.action);
        ctx.extensions_mut().insert(frame);
        Ok(ctx)
    }
    /// Who `authorization: Plain <who>` says is calling, believed as payday's
    /// `auth.Plain` believes it: `@<tenant>/<holder>` by alias, or a holder's
    /// identifier. None where the header says something else. There is nobody
    /// in a page to lie to its sandbox; a native server never has this.
    #[cfg(target_arch = "wasm32")]
    async fn believed(&self, ctx: &mut RequestContext) -> Result<Option<Principal>, ConnectError> {
        let Some(said) = ctx
            .headers()
            .get("authorization")
            .and_then(|v| std::str::from_utf8(v.as_bytes()).ok())
            .filter(|v| v.starts_with("Plain "))
            .map(str::to_owned)
        else {
            return Ok(None);
        };
        // A call made inside a request's transaction is the same caller's, and
        // the connection is that transaction's.
        if ctx.extensions().get::<Session>().is_some()
            && let Some(Believed(p)) = ctx.extensions().get()
        {
            return Ok(Some(p.clone()));
        }
        #[derive(Deserialize)]
        struct Holder {
            tenant: Vec<u8>,
            actor: Vec<u8>,
            name: String,
        }
        let found = {
            let _guard = self.lock.lock_arc().await;
            self.ask(&said).await.map_err(error)?
        };
        let found: Holder =
            serde_json::from_value(found).map_err(|_| ConnectError::internal("invalid holder"))?;
        let mut frame = Frame::nobody(String::new(), None);
        frame.nobody = false;
        frame.tenant = found.tenant;
        frame.actor = Some(found.actor);
        let principal = Principal {
            name: Some(found.name),
            frame,
            // Everything, and said so: the header narrows nothing (payday's
            // `frame.Whole`), and what asks for an explicit grant has one.
            methods: Some(vec!["/*.*/*".into()]),
        };
        ctx.extensions_mut().insert(Believed(principal.clone()));
        Ok(Some(principal))
    }
    pub async fn begin(&self, ctx: &mut RequestContext) -> Result<Option<Guard>, ConnectError> {
        self.begin_operation(ctx, None, false).await
    }
    pub async fn begin_request<I: Serialize>(
        &self,
        ctx: &mut RequestContext,
        entity: &str,
        method: &str,
        request: impl FnOnce() -> I,
    ) -> Result<Option<Guard>, ConnectError> {
        let decides = self.relations.is_some()
            && matches!(method, "Get" | "List" | "Add" | "AddMany" | "Patch" | "Apply" | "Erase")
            && ctx.extensions().get::<Session>().is_none()
            && ctx.extensions().get::<Within>().is_none()
            && ctx.extensions().get::<paydirt_store::AccountReads>().is_none()
            && ctx.extensions().get::<Frame>().is_some();
        let origin = if self.capture_origin || matches!(method,"Add"|"AddMany") || decides {
            Some(Call {
                entity: entity.to_owned(),
                method: method.to_owned(),
                request: paydirt::any::to_value(&request())
                    .map_err(|e| ConnectError::internal(e.to_string()))?,
            })
        } else {
            None
        };
        if decides && let Some(call) = &origin {
            self.decide_first(ctx, call.clone()).await?;
        }
        // Where a Guard is installed, an Add is begun with its origin, which
        // checks its input, only once it was decided; otherwise its input is
        // checked by the Add itself, after the Guard decided it.
        let origin = origin
            .filter(|_| self.capture_origin || matches!(method, "Add" | "AddMany"))
            .filter(|_| decides || self.relations.is_none() || !matches!(method, "Add" | "AddMany"));
        self.begin_operation(ctx, origin, decides).await
    }
    /// The call a request makes of the store, decided before its transaction
    /// begins: its names read in short reads of their own, and the engine
    /// asked with no transaction open and nothing else waiting on it. The
    /// call is then made by the keys it was decided as, and a refusal ends
    /// the request before anything is begun.
    async fn decide_first(&self, ctx: &mut RequestContext, call: Call) -> Result<(), ConnectError> {
        let (Some(guard), Some(reader)) = (&self.relations, ctx.extensions().get::<Frame>().cloned()) else {
            return Ok(());
        };
        let peek = self.peeking(reader);
        let frame = asked(ctx);
        let decided = guard.decide(model(), frame.as_ref(), call.clone(), &peek).await.map_err(error)?;
        ctx.extensions_mut().insert(Predecided(Arc::new(std::sync::Mutex::new(Some((call, decided))))));
        Ok(())
    }
    /// How a call is decided before its transaction: each read the Guard
    /// makes in a transaction of its own as `reader` sees the store.
    fn peeking(&self, reader: Frame) -> impl Fn(Call) -> futures_util::future::BoxFuture<'static, Result<Value, Fault>> + Sync + use<> {
        let db = self.clone();
        move |call: Call| -> futures_util::future::BoxFuture<'static, Result<Value, Fault>> {
            let (db, frame) = (db.clone(), reader.clone());
            Box::pin(async move { db.peek(frame, call).await })
        }
    }
    /// `call` answered in a transaction of its own as `frame` sees the store,
    /// and rolled back: a read of what a call names, made before the call's
    /// transaction is begun.
    async fn peek(&self, frame: Frame, call: Call) -> Result<Value, Fault> {
        let permit = self.lock.lock_arc().await;
        let id = hex::encode(paydirt::mint(0));
        // Dropped while it is open, as a request is when its caller goes
        // away, it queues its rollback before the lock passes on.
        let mut open = Guard {
            access: None,
            db: self.clone(),
            id: Some(id.clone()),
            permit: Some(permit),
        };
        self.send_fault(Packet::Begin { id: id.clone(), frame }).await?;
        let answer = self.send_fault(Packet::Call { id: id.clone(), call }).await;
        open.id = None;
        let finished = self.send_fault(Packet::Finish { id, commit: false }).await;
        drop(open);
        let answer = answer?;
        finished?;
        Ok(answer)
    }
    async fn begin_operation(
        &self,
        ctx: &mut RequestContext,
        origin: Option<Call>,
        decided: bool,
    ) -> Result<Option<Guard>, ConnectError> {
        if ctx.extensions().get::<Session>().is_some(){return Ok(None);}
        // Nobody's frame too: nobody's call is served by the store, in
        // nobody's scope.
        let Some(frame) = ctx.extensions().get::<Frame>().cloned() else {
            return Ok(None);
        };
        let permit = self.lock.lock_arc().await;
        let id = hex::encode(paydirt::mint(0));
        let guard = Guard {
            db: self.clone(),
            id: Some(id.clone()),
            access:ctx.extensions().get::<access::Attempt>().cloned(),
            permit: Some(permit),
        };
        self.send(match origin {
            Some(origin) => Packet::BeginOrigin {
                id: id.clone(),
                frame,
                origin,
                decided,
            },
            None => Packet::Begin {
                id: id.clone(),
                frame,
            },
        })
        .await?;
        // What the call said it is for, on every line of the trail its writes make.
        if let Some(access::Said(reason)) = ctx.extensions().get::<access::Said>() {
            self.send(Packet::Because {
                id: id.clone(),
                reason: Some(reason.clone()),
            })
            .await?;
        }
        ctx.extensions_mut().insert(Session(id));
        Ok(Some(guard))
    }
    /// Sets a second filing tenant for subsequent writes in the handler's current transaction.
    pub async fn concerning(&self,ctx:&RequestContext,tenant:Option<[u8;16]>)->Result<(),ConnectError>{
        let session=ctx.extensions().get::<Session>().ok_or_else(||ConnectError::failed_precondition("an active application transaction is required"))?;
        self.send(Packet::Concerning{id:session.0.clone(),tenant:tenant.map(|id|id.to_vec())}).await.map(|_|())
    }
    /// Says why the writes the call makes from here on are made, over what the
    /// caller said in `payday-reason-bin` (payday's `audit.Because`): what a
    /// layer that knows better says, from a field of its own request, or
    /// nothing, which takes out what the caller said. Trimmed; longer than a
    /// line of the trail keeps is `InvalidArgument`. It holds for this context
    /// and what it is handed on to, and for the call's transaction if one is
    /// open.
    pub async fn because(&self, ctx: &mut RequestContext, reason: &str) -> Result<(), ConnectError> {
        let reason = paydirt_store::audit_content::because(reason).map_err(error)?;
        match &reason {
            Some(v) => {
                ctx.extensions_mut().insert(access::Said(v.clone()));
            }
            None => {
                ctx.extensions_mut().remove::<access::Said>();
            }
        }
        if let Some(session) = ctx.extensions().get::<Session>() {
            self.send(Packet::Because { id: session.0.clone(), reason }).await?;
        }
        Ok(())
    }
    /// Set the entities and predicates an app-owned account method reads on this context.
    pub fn account_reads(
        &self,
        mut ctx: RequestContext,
        method: &str,
        reads: paydirt_store::AccountReads,
    ) -> Result<RequestContext, ConnectError> {
        static OPTIONS: std::sync::LazyLock<paydirt_store::Policies> =
            std::sync::LazyLock::new(|| {
                serde_json::from_str(POLICIES).expect("generated method policy")
            });
        let (service, rpc) = method
            .strip_prefix('/')
            .and_then(|s| s.rsplit_once('/'))
            .ok_or_else(|| ConnectError::internal("invalid account method"))?;
        let declared = service
            .strip_suffix("Service")
            .and_then(|n| OPTIONS.get(n))
            .and_then(|p| p.methods.get(rpc))
            .is_some_and(|m| m["policy"].get("account").is_some());
        if !declared {
            return Err(ConnectError::internal(
                "method is not declared account-only",
            ));
        }
        let frame = Database::caller(&ctx)
            .ok_or_else(|| ConnectError::unauthenticated("no caller frame"))?;
        if frame.tenant.is_empty() {
            if frame.account.is_none() || frame.action != method {
                return Err(ConnectError::permission_denied(
                    "account declaration is for another call",
                ));
            }
            ctx.extensions_mut().insert(reads);
        }
        Ok(ctx)
    }
    pub async fn rpc<I: Serialize, O: DeserializeOwned>(
        &self,
        ctx: &RequestContext,
        entity: &str,
        method: &str,
        request: &I,
    ) -> Result<O, ConnectError> {
        let id = &ctx
            .extensions()
            .get::<Session>()
            .ok_or_else(|| ConnectError::unauthenticated("no request transaction"))?
            .0;
        let call = Call {
            entity: entity.into(),
            method: method.into(),
            request: paydirt::refusal::request(request)?,
        };
        if let Some(guard) = &self.relations {
            let out = self.decided(guard, ctx, id, call).await?;
            return paydirt::any::from_value(out)
                .map_err(|_| ConnectError::internal("invalid response from storage"));
        }
        let packet = match ctx.extensions().get::<paydirt_store::AccountReads>() {
            Some(reads) => Packet::AccountCall {
                id: id.clone(),
                call,
                reads: reads.clone(),
            },
            None => Packet::Call {
                id: id.clone(),
                call,
            },
        };
        let out = self.send(packet).await?;
        paydirt::any::from_value(out)
            .map_err(|_| ConnectError::internal("invalid response from storage"))
    }
    /// `call` asked about first, sent with what was decided, and its answer
    /// asked about before it is returned; see [Database::with_relations].
    async fn decided(
        &self,
        guard: &paydirt_store::relation::Guard,
        ctx: &RequestContext,
        id: &str,
        call: Call,
    ) -> Result<Value, ConnectError> {
        let frame = asked(ctx);
        let frame = frame.as_ref();
        let reads = ctx.extensions().get::<paydirt_store::AccountReads>().cloned();
        let packet = |call: Call| match &reads {
            Some(reads) => Packet::AccountCall {
                id: id.to_owned(),
                call,
                reads: reads.clone(),
            },
            None => Packet::Call {
                id: id.to_owned(),
                call,
            },
        };
        let send = |call: Call| self.send_fault(packet(call));
        // Decided before the transaction began, when it is the call that was.
        let first = ctx.extensions().get::<Predecided>().and_then(|p| {
            let mut p = p.0.lock().unwrap();
            match p.as_ref() {
                Some((c, _)) if c.entity == call.entity && c.method == call.method && c.request == call.request => {
                    p.take().map(|(_, d)| d)
                }
                _ => None,
            }
        });
        let decided = match first {
            Some(d) => d,
            None => guard.decide(model(), frame, call, &send).await.map_err(error)?,
        };
        let mut out = self
            .send(Packet::Decided {
                id: id.to_owned(),
                call: decided.call.clone(),
                reads: reads.clone(),
                verdict: decided.verdict.clone(),
            })
            .await?;
        // A read whose answer nothing reads inside its transaction has what
        // it carried asked about once the transaction is closed ([Later]).
        if let Some(later) = ctx.extensions().get::<Later>() {
            let mut l = later.0.lock().unwrap();
            if l.is_none() {
                *l = Some((frame.cloned(), decided));
                return Ok(out);
            }
        }
        // Asked with the store held: the answer is handed to what is above
        // the sink in the call's transaction -- the app's own layers -- so
        // what it carried is asked about first. The Guard's timeout bounds
        // how long, and with no slot free it is refused at once.
        guard
            .answered(frame, &decided, &mut out)
            .await
            .map_err(error)?;
        Ok(out)
    }
    /// Write a declared domain event and the changed facts in this Core call's transaction.
    pub async fn event<E: buffa::Message + buffa::MessageName, I: Serialize>(
        &self,
        ctx: &RequestContext,
        entity: &str,
        kind: &str,
        payload: &E,
        before: &I,
        after: &I,
    ) -> Result<Value, ConnectError> {
        let value = buffa_types::google::protobuf::Any::pack(
            payload,
            format!("type.googleapis.com/{}", E::FULL_NAME),
        );
        self.rpc(
            ctx,
            entity,
            "$event",
            &paydirt::any::stored(|| serde_json::json!({"kind":kind,"value":value,"cause":past::cause(ctx),"before":before,"after":after})),
        )
        .await
    }
    pub async fn entitlement(
        &self,
        ctx: &RequestContext,
        entity: &str,
        key: &str,
        lock: bool,
    ) -> Result<paydirt_store::entitle::Allowance, ConnectError> {
        self.rpc(
            ctx,
            entity,
            "$entitlement",
            &serde_json::json!({"key":key,"lock":lock}),
        )
        .await
    }
    pub async fn state(
        &self,
        ctx: &RequestContext,
        entity: &str,
        reference: Value,
        at: &str,
        known: Option<&str>,
    ) -> Result<Value, ConnectError> {
        self.rpc(
            ctx,
            entity,
            "$state",
            &serde_json::json!({"ref":reference,"at":at,"known":known}),
        )
        .await
    }
    /// Whether what the caller of `ctx` was let in with still stands, as far
    /// as this process knows by itself: its expiry, its session, the app's
    /// resolver and the roles. A session is looked up and nothing more: being
    /// asked is not use of it. Everything else is [Database::ask_again]'s.
    pub(crate) async fn check_credential(&self, ctx: &RequestContext) -> Result<(), ConnectError> {
        let public = ctx.extensions().get::<Standing>().is_some_and(|s| s.public);
        #[cfg(not(target_arch = "wasm32"))]
        if let (Some(auth), Some(original)) = (
            &self.providers,
            ctx.extensions().get::<providers::Verified>(),
        ) {
            if original.0.live().is_err() {
                return Err(refuse(
                    Reason::CredentialExpired,
                    "the credential this stream was opened with has expired",
                ));
            }
            if !public
                && auth.uses_session(ctx)?
                && auth.verify(ctx).await?.as_ref() != Some(&original.0)
            {
                return Err(refuse(
                    Reason::CredentialChanged,
                    "credential changed; reconnect",
                ));
            }
        }
        if public {
            return Ok(());
        }
        if let (Some(resolve), Some(original)) =
            (&self.resolve, ctx.extensions().get::<ResolvedKey>())
            && resolve(ctx)?.as_deref() != Some(&original.0)
        {
            return Err(refuse(
                Reason::CredentialChanged,
                "credential changed; reconnect",
            ));
        }
        if let (Some(policy), Some(revision)) =
            (&self.policy, ctx.extensions().get::<PolicyRevision>())
        {
            if policy.pin().0 != revision.0 {
                return Err(refuse(Reason::CredentialChanged, "policy changed; reconnect"));
            }
        }
        Ok(())
    }
    /// Asks of the caller of an open stream what a call it made now would be
    /// asked, by the gate itself: the credential, wherever it is known, the
    /// holder's row, the roles and the tenants. It costs nothing of the rate
    /// limit and is not recorded, and a verifier of the app's is not asked
    /// again: a presence is its lease's to withdraw.
    async fn ask_again(&self, ctx: &RequestContext, s: &Standing) -> Result<(), ConnectError> {
        let (db, asked) = (self.clone(), s.clone());
        let mut again = ctx.clone();
        again.extensions_mut().remove::<access::Attempt>();
        again.extensions_mut().insert(Again);
        let (tell, told) = futures_channel::oneshot::channel();
        // A task of its own, since the gate holds the store's lock as it reads
        // the holder: a stream nobody is reading from is not polled, and would
        // keep it.
        let job = async move {
            let _ = tell.send(
                db.authorize_cost(
                    again,
                    &asked.entity,
                    &asked.method,
                    false,
                    asked.direct,
                    asked.account_method,
                    0,
                )
                .await,
            );
        };
        #[cfg(not(target_arch = "wasm32"))]
        tokio::spawn(job);
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(job);
        let now = told
            .await
            .map_err(|_| ConnectError::unavailable("could not ask who is calling"))??;
        #[cfg(not(target_arch = "wasm32"))]
        let same = self.evidence(&now) == self.evidence(ctx);
        #[cfg(target_arch = "wasm32")]
        let same = true;
        let who = |c: &RequestContext| {
            c.extensions()
                .get::<Frame>()
                .map(|f| (f.actor.clone(), f.tenant.clone()))
        };
        if !same || who(&now) != who(ctx) {
            return Err(refuse(
                Reason::CredentialChanged,
                "credential changed; reconnect",
            ));
        }
        Ok(())
    }
    async fn read(
        &self,
        ctx: &RequestContext,
        entity: &str,
        op: &str,
        request: &Value,
    ) -> Result<Value, ConnectError> {
        if let Err(e) = self.check_credential(ctx).await
            && stands_refused(&e)
        {
            return Err(e);
        }
        if let Some(frame) = Database::caller(ctx)
            && let Some(account) = &frame.account
            && !frame.tenant.is_empty()
        {
            let _guard = self.lock.lock_arc().await;
            let member = self
                .send(Packet::ResolveAccount {
                    account: account.clone(),
                    bound: Some(frame.tenant.clone()),
                    selector: String::new(),
                })
                .await?;
            if serde_json::to_value(&frame.actor).ok().as_ref() != member.get("actor") {
                return Err(refuse(Reason::CredentialChanged, "membership changed"));
            }
        }
        let mut ctx = ctx.clone();
        // A stream reads over its whole life, and the sets it was opened with
        // are a membership nobody could take away: asked again each read.
        if let Some(asked) = ctx.extensions().get::<SetsAsked>().cloned()
            && let Some(mut frame) = Database::caller(&ctx).cloned()
        {
            frame.sets = self.sets_of(&frame, &asked).await?;
            ctx.extensions_mut().insert(frame);
        }
        let guard = self
            .begin(&mut ctx)
            .await?
            .ok_or_else(|| ConnectError::unauthenticated("watch requires a caller"))?;
        let later = Later::default();
        ctx.extensions_mut().insert(later.clone());
        let response = self.rpc::<Value, Value>(&ctx, entity, op, request).await;
        guard.finish(response.is_ok()).await?;
        let mut response = response?;
        let asked = later.0.lock().unwrap().take();
        if let (Some(g), Some((frame, decided))) = (&self.relations, asked) {
            g.answered(frame.as_ref(), &decided, &mut response)
                .await
                .map_err(error)?;
        }
        Ok(response)
    }

    pub async fn listen<I: Serialize, O: DeserializeOwned + Send + 'static>(
        &self,
        ctx: RequestContext,
        entity: &'static str,
        req: &I,
    ) -> connectrpc::ServiceResult<connectrpc::ServiceStream<O>> {
        let mut request = serde_json::to_value(req)
            .map_err(|_| ConnectError::invalid_argument("invalid listen request"))?;
        let routes = serde_json::from_value(
            self.read(&ctx, entity, "$listen_interest", &request)
                .await?,
        )
        .map_err(|_| ConnectError::internal("invalid notification routes"))?;
        let mut changes = self
            .subscribe(
                &ctx,
                Interest {
                    routes,
                    ..Default::default()
                },
                entity,
            )
            .await?;
        let start = self.read(&ctx, entity, "$listen", &request).await?;
        // The reader it began with is its reader: one that is another by now ends it.
        request["readerId"] = start["readerId"].clone();
        let db = self.clone();
        let stream = async_stream::try_stream! {
            let mut old=start["revisions"].clone();
            yield serde_json::from_value(serde_json::json!({"ready":{"readerId":start["readerId"]}})).map_err(|_|ConnectError::internal("invalid listen reply"))?;
            loop{
                db.next_change(&ctx,&mut changes,true).await?;
                let batch=db.read(&ctx,entity,"$listen",&request).await?;
                let changed:Vec<_>=batch["topics"].as_array().into_iter().flatten().enumerate().filter(|(i,_)|old[*i]!=batch["revisions"][*i]).map(|(_,v)|v).collect();
                if !changed.is_empty(){yield serde_json::from_value(serde_json::json!({"invalidated":{"topics":changed}})).map_err(|_|ConnectError::internal("invalid listen change"))?;}
                old=batch["revisions"].clone();
            }
        };
        connectrpc::Response::stream_ok(stream)
    }
    pub async fn watch<I: Serialize, O: DeserializeOwned + Send + 'static>(
        &self,
        ctx: RequestContext,
        entity: &'static str,
        request: &I,
    ) -> connectrpc::ServiceResult<connectrpc::ServiceStream<O>> {
        let request = paydirt::refusal::request(request)?;
        let key_of = |id: &serde_json::Value| {
            use base64::Engine;
            let raw = base64::engine::general_purpose::STANDARD
                .decode(id.as_str()?)
                .ok()?;
            paydirt::format_id(&raw)
        };
        let named = request["filters"]
            .as_array()
            .and_then(|fs| fs.iter().map(|f| key_of(&f["ref"]["id"])).collect::<Option<Vec<_>>>());
        // The rows a watch is about are resolved before it subscribes, as
        // payday's `watch<Entity>Keys`: a filter naming a row by its slug
        // watches that row's key, not every change of the service.
        let (keys, watching) = match named {
            Some(keys) => (keys, None),
            None => {
                let mut ask = request.clone();
                ask["skipSnapshot"] = serde_json::Value::Bool(true);
                let ids = self.read(&ctx, entity, "$watch_start", &ask).await?["ids"].take();
                let keys = ids
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(key_of)
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| ConnectError::internal("invalid watch keys"))?;
                (keys, Some(ids))
            }
        };
        let mut changes = self
            .subscribe(
                &ctx,
                Interest {
                    service: format!("/{entity}Service/"),
                    keys,
                    ..Default::default()
                },
                entity,
            )
            .await?;
        let mut snapshot = request.clone();
        if watching.is_some() && self.relations.is_some() {
            // Its rows were asked about when it was opened, as its Get asks.
            // A caller cannot set this: `request` is serialized from the
            // RPC's typed message, which has no field of this name.
            snapshot[paydirt_store::relation::OPENED] = serde_json::Value::Bool(true);
        }
        let start = self.read(&ctx, entity, "$watch_start", &snapshot).await?;
        let db = self.clone();
        let stream = async_stream::try_stream! {
            let mut seen=std::collections::HashSet::new();
            for page in start["pages"].as_array().into_iter().flatten(){
                for item in page["items"].as_array().into_iter().flatten(){seen.insert(item["id"].as_str().unwrap().to_owned());}
                yield paydirt::any::from_value(page.clone()).map_err(|_|ConnectError::internal("invalid watch snapshot"))?;
            }
            let mut poll=serde_json::json!({"ids":watching.unwrap_or_else(||start["ids"].clone()),"revision":start["revision"]});
            loop {
                db.next_change(&ctx,&mut changes,false).await?;
                let batch=db.read(&ctx,entity,"$watch_poll",&poll).await?;
                poll["revision"]=batch["revision"].clone();
                let mut items=Vec::new();
                for item in batch["items"].as_array().into_iter().flatten(){
                    let id=item["id"].as_str().unwrap();
                    if item.get("value").is_some(){seen.insert(id.to_owned());}
                    else if !seen.remove(id){continue;}
                    items.push(item);
                }
                if !items.is_empty(){
                    yield paydirt::any::from_value(serde_json::json!({"items":items})).map_err(|_|ConnectError::internal("invalid watch response"))?;
                }
            }
        };
        connectrpc::Response::stream_ok(stream)
    }
    fn send(&self, packet: Packet) -> Reply {
        let reply = self.send_fault(packet);
        Box::pin(async move { reply.await.map_err(error) })
    }
    /// Where a Guard is installed, a packet is sent only as the Guard decides
    /// it, or of a kind that touches nothing it decides
    /// ([paydirt_store::relation::sendable]).
    fn send_fault(&self, packet: Packet) -> Pending {
        if self.relations.is_some()
            && let Err(f) = paydirt_store::relation::sendable(&packet)
        {
            return Box::pin(async move { Err(f) });
        }
        self.post(packet)
    }
    // Enqueue synchronously. A dropped RPC always queues its rollback before the lock passes to the next call.
    #[cfg(not(target_arch = "wasm32"))]
    fn post(&self, packet: Packet) -> Pending {
        let (tx, rx) = futures_channel::oneshot::channel();
        let _ = self.queue.send((packet, tx));
        Box::pin(async move {
            rx.await
                .map_err(|_| Fault::unavailable("database stopped"))?
        })
    }
    #[cfg(target_arch = "wasm32")]
    fn post(&self, packet: Packet) -> Pending {
        match serde_json::to_string(&packet) {
            Ok(p) => self.ask(&p),
            Err(_) => Box::pin(async { Err(Fault::internal("invalid worker request")) }),
        }
    }
    /// Asks the database worker: a packet, or a `Plain` credential, which it
    /// answers with the holder it names (`sandbox/database/src/lib.rs`).
    #[cfg(target_arch = "wasm32")]
    fn ask(&self, request: &str) -> Pending {
        use wasm_bindgen::prelude::*;
        #[wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_name=paydirtQuery,catch)]
            fn query(request: &str) -> Result<js_sys::Promise, JsValue>;
        }
        let pending = query(request)
            .map_err(|_| Fault::unavailable("database worker not connected"))
            .map(|p| send_wrapper::SendWrapper::new(wasm_bindgen_futures::JsFuture::from(p)));
        Box::pin(async move {
            let text = pending?
                .await
                .map_err(|_| Fault::unavailable("database worker stopped"))?
                .as_string()
                .ok_or_else(|| Fault::internal("invalid worker reply"))?;
            serde_json::from_str::<Result<Value, Fault>>(&text)
                .map_err(|_| Fault::internal("invalid worker reply"))?
        })
    }
}

pub struct Guard {
    access:Option<access::Attempt>,
    db: Database,
    id: Option<String>,
    permit: Option<async_lock::MutexGuardArc<()>>,
}

/// The bounds of a search with an engine. Each default is payday's, and none
/// is a deployment's setting: a test sets them to see a bound reached.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Copy, Debug)]
pub struct SearchLimits {
    /// How long the engine is waited for, every time it is asked in one
    /// search together.
    pub engine_timeout: std::time::Duration,
    /// How many candidates past the limit and one it is first asked for, so
    /// that a few dropped in the read back are made up for without asking
    /// it again.
    pub slack: usize,
    /// The most candidates one search reads back, over every time it is asked.
    pub candidates: usize,
    /// How many calls to it one server waits on at once; a search that finds
    /// them all taken is Unavailable at once.
    pub engine_calls: usize,
}

#[cfg(not(target_arch = "wasm32"))]
impl Default for SearchLimits {
    fn default() -> Self {
        Self {
            engine_timeout: std::time::Duration::from_secs(3),
            slack: 64,
            candidates: 1000,
            engine_calls: 64,
        }
    }
}

/// The engine a deployment names, as its servers ask it.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct Searched {
    pub(crate) fresh: paydirt::search::Fresh,
    pub(crate) calls: Arc<tokio::sync::Semaphore>,
    pub(crate) limits: SearchLimits,
}
impl Guard {
    pub async fn finish(mut self, commit: bool) -> Result<(), ConnectError> {
        let id = self.id.take().expect("active transaction");
        let value=if let Some(a)=&self.access{
            let settlement=self.db.send(Packet::Settle{id,commit}).await?;
            *a.refused.lock().unwrap()=serde_json::from_value(settlement["refused"].clone()).map_err(|_|ConnectError::internal("invalid access settlement"))?;
            if let Some(f)=settlement.get("fault"){return Err(error(serde_json::from_value(f.clone()).map_err(|_|ConnectError::internal("invalid transaction fault"))?));}
            let receipt=settlement["receipt"].clone();
            a.committed(&receipt);receipt
        }else{self.db.send(Packet::Finish{id,commit}).await?};
        // The rows the call wrote, indexed before it answers once the
        // connection is free for the next call; never failing the call.
        #[cfg(not(target_arch = "wasm32"))]
        let searched = self
            .db
            .searched()
            .map(|_| written(&value))
            .filter(|v| !v.is_empty())
            .map(|v| (value["m"].as_str().unwrap_or_default().to_owned(), v));
        if let Some(broker) = &self.db.broker {
            if !value.is_null() {
                let event: paydirt::watch::Event = serde_json::from_value(value)
                    .map_err(|_| ConnectError::internal("invalid commit receipt"))?;
                // A call that only put lines on the search queue changed nothing a
                // watch sees. The database has committed. A broker failure cannot
                // roll it back.
                if !event.changes.is_empty()
                    && let Err(e) = broker.publish(event).await
                {
                    eprintln!("watch publication failed: {e}");
                }
            }
        }
        // The connection is the next call's before what this one wrote is indexed.
        drop(self.permit.take());
        #[cfg(not(target_arch = "wasm32"))]
        if let (Some((method, lines)), Some(s)) = (searched, self.db.searched()) {
            s.fresh.after(&method, &lines).await;
        }
        Ok(())
    }
}

/// The rows a commit receipt says the call put on the search queue.
#[cfg(not(target_arch = "wasm32"))]
fn written(receipt: &Value) -> Vec<paydirt::search::Stale> {
    receipt["searched"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| {
            Some(paydirt::search::Stale {
                id: [0; 16],
                kind: paydirt::search::StaleKind::Row,
                of: v["type"].as_str()?.to_owned(),
                object: paydirt::parse_id(v["id"].as_str()?)?,
                at: v["at"].as_i64()?,
                due: 0,
                failed: 0,
            })
        })
        .collect()
}
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            drop(self.db.send(Packet::Finish { id, commit: false }));
        }
    }
}
