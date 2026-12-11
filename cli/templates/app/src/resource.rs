//! Optional cross-entity ResourceService. Recording and publishing share the same configuration.
use crate::{
    proto::payday::{
        SearchHit, SearchIncomplete, SearchRequest, SearchResponse, WatchEvent, WatchRequest,
        search_incomplete::Reason,
    },
    services::payday::{ResourceService, ResourceServiceExt},
    transport::{ADMISSION_SCHEMA, Database, POLICIES, error},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa::Message;
use buffa_types::google::protobuf::Any;
use connectrpc::{
    ConnectError, ErrorCode, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    ServiceStream,
};
use futures_util::{StreamExt, future::BoxFuture};
use paydirt::search::{Degree, Mode, Name, Names, fold};
use paydirt_store::resource::{Options, PublicEvents};
use std::sync::{Arc, LazyLock};
const DESCRIPTORS: &[u8] = include_bytes!("../generated/storage/descriptors.binpb");
static OPTIONS: LazyLock<Options> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../resources.json")).expect("resource configuration")
});
static EVENTS: LazyLock<PublicEvents> = LazyLock::new(|| {
    PublicEvents::new(DESCRIPTORS, ADMISSION_SCHEMA).expect("generated resource descriptors")
});
static POLICIES_BY_NAME: LazyLock<paydirt_store::Policies> =
    LazyLock::new(|| serde_json::from_str(POLICIES).expect("generated service policies"));
pub fn record(store: paydirt_store::Store) -> paydirt_store::Result<paydirt_store::Store> {
    let options = serde_json::from_str(include_str!("../resources.json"))
        .map_err(|e| paydirt_store::Fault::invalid(e.to_string()))?;
    let store=store.with_trail(crate::transport::access::OPTIONS.clone(),DESCRIPTORS,ADMISSION_SCHEMA)?;
    #[cfg(not(target_arch="wasm32"))]
    let store = match paydirt_store::integrity::Keys::from_environment()? {
        Some(keys) => store.with_audit_keys(keys)?,
        None => store,
    };
    store.with_resources(options, DESCRIPTORS, ADMISSION_SCHEMA)
}
/// Serves the resource stream, and the search of the entities that declare one
/// (`search`, which the generated `storage::mount` makes of the stack it serves).
/// `public` is the methods served to callers with no credential.
pub fn mount(
    router: Router,
    db: Database,
    public: &'static [&'static str],
    search: Option<Searching>,
) -> Router {
    if OPTIONS.entities.is_empty() && search.is_none() {
        return router;
    }
    ResourceServiceExt::register(Arc::new(Resources { db, public, search }), router)
}
struct Resources {
    db: Database,
    public: &'static [&'static str],
    search: Option<Searching>,
}
#[allow(refining_impl_trait)]
impl ResourceService for Resources {
    async fn watch(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, WatchRequest>,
    ) -> ServiceResult<ServiceStream<WatchEvent>> {
        let ctx = Database::presence_request(ctx, || req.to_owned_message())?;
        let expr = req.to_owned_message().filter;
        if expr.len() > 16 << 10 {
            return Err(ConnectError::invalid_argument("filter exceeds 16 KiB"));
        }
        #[cfg(all(feature = "resource-cel", not(target_arch = "wasm32")))]
        let filter = (!expr.is_empty())
            .then(|| paydirt_store::resource_filter::Filter::compile(&expr, EVENTS.pool()))
            .transpose()
            .map_err(error)?;
        #[cfg(not(all(feature = "resource-cel", not(target_arch = "wasm32"))))]
        if !expr.is_empty() {
            return Err(ConnectError::unimplemented(
                "this build accepts only an empty resource filter",
            ));
        }
        let db = self.db.clone();
        let ctx = db
            .authorize(ctx, "payday.Resource", "Watch", false, false, false)
            .await?;
        let mut events = db
            .broker
            .as_ref()
            .ok_or_else(|| ConnectError::unavailable("resource broker disabled"))?
            .subscribe(Default::default())
            .await
            .map_err(ConnectError::unavailable)?;
        let lifetime = ctx.clone();
        let stream = async_stream::try_stream! {
            while let Some(batch)=events.next().await{
                for change in &batch.map_err(ConnectError::resource_exhausted)?.changes{
                    if change.resource.is_empty(){continue}
                    let bytes=STANDARD.decode(&change.resource).map_err(|_|ConnectError::internal("invalid resource envelope"))?;
                    let(doc,wire)=EVENTS.public(&bytes).map_err(error)?;
                    let mut allowed=true;
                    for image in ["previous","value"].iter().filter_map(|k|doc.get(k)){
                        let ty=image["@type"].as_str().and_then(|v|v.rsplit('/').next()).ok_or_else(||ConnectError::internal("resource type missing"))?;
                        if !OPTIONS.entities.contains(ty){allowed=false;break}
                        let policy=&POLICIES_BY_NAME[ty].methods["Get"]["policy"];
                        if policy.get("download").is_some(){allowed=false;break}
                        let mut read=match db.authorize_cost(ctx.clone(),ty,"Get",false,policy.get("direct").is_some(),false,0).await{
                            Ok(c)=>c,Err(e) if matches!(e.code,ErrorCode::PermissionDenied|ErrorCode::NotFound|ErrorCode::Unimplemented)=>{allowed=false;break},Err(e)=>Err(e)?
                        };
                        let guard=db.begin(&mut read).await?.ok_or_else(||ConnectError::unauthenticated("resource watch requires a caller"))?;
                        let visible:Result<bool,_>=db.rpc(&read,ty,"$resource_visible",image).await;
                        guard.finish(visible.is_ok()).await?;
                        if !visible?{allowed=false;break}
                    }
                    if !allowed{continue}
                    #[cfg(all(feature="resource-cel",not(target_arch="wasm32")))]
                    if let Some(f)=&filter && !f.matches(&doc,EVENTS.pool()).map_err(error)?{continue}
                    yield WatchEvent::decode_from_slice(&wire).map_err(|_|ConnectError::internal("invalid resource event"))?;
                }
            }
            Err(ConnectError::resource_exhausted("resource subscription ended; reconcile with List"))?;
        };
        Ok(Response::new(Database::enforce_presence(&lifetime, Box::pin(stream))).with_header("paydirt-watch-ready","1"))
    }
    /// The search with no engine (payday's docs/guide/search.md §7–§8): each type
    /// read by its List, page by page, as the caller -- held first to the method
    /// it is read by -- and each row matched as the List answered it.
    async fn search(
        &self,
        ctx: RequestContext,
        req: ServiceRequest<'_, SearchRequest>,
    ) -> ServiceResult<SearchResponse> {
        let Some(x) = &self.search else {
            return Err(ConnectError::unimplemented(
                "search: this app declares no search, so this server serves none",
            ));
        };
        let ctx = Database::presence_request(ctx, || req.to_owned_message())?;
        let req = req.to_owned_message();
        // What was asked is said wrong before anything is said about who asked it.
        let q = Asked::parse(&x.names, &req)?;
        // One for each type it searches: every type when it names none, and a
        // type named twice, or one it does not find, no more than there are.
        let cost = if q.named {
            req.types.len().min(x.names.len())
        } else {
            x.names.len()
        };
        self.db
            .authorize_cost(
                ctx.clone(),
                "payday.Resource",
                "Search",
                self.public.contains(&"/payday.ResourceService/Search"),
                false,
                false,
                cost.max(1),
            )
            .await?;
        let mut left = ROWS_PER_CALL;
        let mut matched = Vec::new();
        let mut skipped = Vec::new();
        for k in &q.kinds {
            let Some(read) = self.allow(ctx.clone(), k.name, q.named).await? else {
                continue;
            };
            if k.name.list.is_empty() {
                skipped.push(incomplete(k.name, Reason::REASON_NO_LIST));
                continue;
            }
            let (found, n, finished) = match x.scan(read, k, &q, ROWS_PER_TYPE.min(left)).await {
                Ok(v) => v,
                Err((n, e)) => {
                    left -= n;
                    match e.code {
                        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated if q.named => {
                            return Err(e);
                        }
                        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => {}
                        ErrorCode::Unimplemented if !q.named => {
                            skipped.push(incomplete(k.name, Reason::REASON_UNLISTABLE))
                        }
                        ErrorCode::ResourceExhausted if !q.named => {
                            skipped.push(incomplete(k.name, Reason::REASON_TOO_MANY))
                        }
                        _ => return Err(e),
                    }
                    continue;
                }
            };
            left -= n;
            if !finished {
                skipped.push(incomplete(k.name, Reason::REASON_UNFINISHED));
            }
            matched.extend(found);
        }
        // Better first; then in the order of the types, and of each List.
        matched.sort_by(|a: &(Degree, Any), b| b.0.cmp(&a.0));
        let more = matched.len() > q.limit;
        matched.truncate(q.limit);
        Response::ok(SearchResponse {
            hits: matched
                .into_iter()
                .map(|(_, value)| SearchHit {
                    value: value.into(),
                    ..Default::default()
                })
                .collect(),
            more,
            incomplete: skipped,
            ..Default::default()
        })
    }
}

impl Resources {
    /// The caller's context for reading `n` by the method it is read by -- its
    /// List, or its Get where it has none -- held to that method's grant, policy
    /// and public set as a call of it is, and charged nothing: the search was.
    /// A type the caller may not read is left out of a search of every type,
    /// and is the refusal where the request names it.
    async fn allow(
        &self,
        ctx: RequestContext,
        n: &Name,
        named: bool,
    ) -> Result<Option<RequestContext>, ConnectError> {
        let action = if n.list.is_empty() { &n.get } else { &n.list };
        let method = action.rsplit('/').next().unwrap_or_default();
        let direct = POLICIES_BY_NAME[n.entity.as_str()].methods[method]["policy"]
            .get("direct")
            .is_some();
        let public = self.public.iter().any(|m| m == action);
        match self
            .db
            .authorize_cost(ctx, &n.entity, method, public, direct, false, 0)
            .await
        {
            Ok(ctx) => Ok(Some(ctx)),
            Err(e)
                if !named
                    && matches!(
                        e.code,
                        ErrorCode::PermissionDenied
                            | ErrorCode::Unauthenticated
                            | ErrorCode::Unimplemented
                            | ErrorCode::InvalidArgument
                    ) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

const MAX_QUERY: usize = 256;
const MAX_FOLDED_QUERY: usize = 1024;
const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;
const MAX_NAMES: usize = 64;
const ROWS_PER_TYPE: usize = 1000;
const ROWS_PER_CALL: usize = 5000;

/// A page of a type's List as a search reads it: each row in its JSON form,
/// which its lines are read off, and as the `Any` a hit carries.
pub struct Page {
    rows: Vec<(serde_json::Value, Any)>,
    next: String,
}
impl Page {
    pub fn of<M: Message + serde::Serialize>(
        entity: &str,
        items: &[M],
        next: String,
    ) -> Result<Self, ConnectError> {
        let rows = items
            .iter()
            .map(|m| {
                let json = serde_json::to_value(m)
                    .map_err(|_| ConnectError::internal("search: a row found cannot be encoded"))?;
                let any = Any {
                    type_url: format!("type.googleapis.com/{entity}"),
                    value: m.encode_to_vec().into(),
                    ..Default::default()
                };
                Ok((json, any))
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(Self { rows, next })
    }
}

/// How a search reads a type's List as the caller: `paydirt gen` writes it for
/// the stack an app serves (`storage::SearchReads`).
pub trait Reads: Send + Sync + 'static {
    fn list<'a>(
        &'a self,
        ctx: RequestContext,
        entity: &'a str,
        after: String,
        size: i32,
    ) -> BoxFuture<'a, Result<Page, ConnectError>>;
}

/// What ResourceService.Search finds and how it reads it.
pub struct Searching {
    names: Names,
    reads: Box<dyn Reads>,
}
impl Searching {
    pub fn new(table: &str, reads: impl Reads) -> Self {
        Self {
            names: Names::parse(table).expect("generated search table"),
            reads: Box::new(reads),
        }
    }

    /// Reads `k`'s List as `ctx` until it ends or `most` rows were read, and
    /// matches each row as it was answered: what matched, how many were read,
    /// and whether the List was read to its end.
    async fn scan(
        &self,
        ctx: RequestContext,
        k: &Kind<'_>,
        q: &Asked<'_>,
        most: usize,
    ) -> Result<(Vec<(Degree, Any)>, usize, bool), (usize, ConnectError)> {
        let mut out = Vec::new();
        let mut read = 0;
        let mut after = String::new();
        let size = i32::try_from(k.name.list_page).unwrap_or(i32::MAX);
        loop {
            if read >= most {
                return Ok((out, read, false));
            }
            let page = self
                .reads
                .list(ctx.clone(), &k.name.entity, after.clone(), size)
                .await
                .map_err(|e| (read, e))?;
            for (row, any) in page.rows {
                if read >= most {
                    return Ok((out, read, false));
                }
                read += 1;
                let d = k.degree(&row, q.mode, &q.text).map_err(|e| (read, e))?;
                if d > Degree::Missed {
                    out.push((d, any));
                }
            }
            if page.next.is_empty() {
                return Ok((out, read, true));
            }
            if page.next == after {
                return Err((
                    read,
                    ConnectError::internal(format!(
                        "search: the List of {} answered the cursor it was asked with",
                        k.name.entity
                    )),
                ));
            }
            after = page.next;
        }
    }
}

/// A search request as it is read: the query folded, and each type with the
/// fields of it that are matched.
struct Asked<'n> {
    text: String,
    mode: Mode,
    kinds: Vec<Kind<'n>>,
    limit: usize,
    named: bool,
}

struct Kind<'n> {
    name: &'n Name,
    fields: Vec<i32>,
    maps: Vec<i32>,
    keys: Vec<String>,
}

impl Kind<'_> {
    /// The best degree of the lines of `row` this search matches.
    fn degree(&self, row: &serde_json::Value, mode: Mode, text: &str) -> Result<Degree, ConnectError> {
        let lines = self.name.lines(row).map_err(|_| {
            ConnectError::internal(format!(
                "search: a row of {} is not the shape the search table says",
                self.name.entity
            ))
        })?;
        Ok(lines
            .iter()
            .filter(|l| self.fields.contains(&l.field))
            .filter(|l| {
                !self.maps.contains(&l.field) || self.keys.is_empty() || self.keys.contains(&l.key)
            })
            .map(|l| l.degree(mode, text))
            .max()
            .unwrap_or(Degree::Missed))
    }
}

impl<'n> Asked<'n> {
    fn parse(names: &'n Names, req: &SearchRequest) -> Result<Self, ConnectError> {
        let invalid = ConnectError::invalid_argument;
        if req.query.len() > MAX_QUERY {
            return Err(invalid(format!("query: at most {MAX_QUERY} bytes")));
        }
        let text = fold(req.query.trim());
        if text.len() > MAX_FOLDED_QUERY {
            return Err(invalid(format!(
                "query: at most {MAX_FOLDED_QUERY} bytes once folded"
            )));
        }
        if text.is_empty() {
            return Err(invalid("query: nothing to search for".to_owned()));
        }
        let mode = match req.r#match.to_i32() {
            0 => Mode::Unspecified,
            1 => Mode::Exact,
            2 => Mode::Prefix,
            3 => Mode::Contains,
            n => return Err(invalid(format!("match: {n} is not a way a search matches"))),
        };
        for (name, n) in [
            ("types", req.types.len()),
            ("fields", req.fields.len()),
            ("label_keys", req.label_keys.len()),
        ] {
            if n > MAX_NAMES {
                return Err(invalid(format!("{name}: at most {MAX_NAMES}")));
            }
        }
        let named = !req.types.is_empty();
        let mut chosen: Vec<&Name> = Vec::new();
        if named {
            for (i, v) in req.types.iter().enumerate() {
                let Some(n) = names.entity(v) else {
                    let mut all: Vec<_> = names.types().map(|n| n.entity.as_str()).collect();
                    all.sort();
                    return Err(invalid(format!(
                        "types[{i}]: {v:?} is no type a search finds; they are {}",
                        all.join(", ")
                    )));
                };
                if !chosen.iter().any(|m| m.kind == n.kind) {
                    chosen.push(n);
                }
            }
        } else {
            chosen = names.types().collect();
        }
        for (i, f) in req.fields.iter().enumerate() {
            if !chosen.iter().any(|n| n.fields.iter().any(|v| &v.name == f)) {
                return Err(invalid(format!(
                    "fields[{i}]: {f:?} is declared by none of the types searched"
                )));
            }
        }
        let kinds = chosen
            .into_iter()
            .filter_map(|name| {
                let fields: Vec<_> = name
                    .fields
                    .iter()
                    .filter(|f| req.fields.is_empty() || req.fields.contains(&f.name))
                    .collect();
                (!fields.is_empty()).then(|| Kind {
                    name,
                    fields: fields.iter().map(|f| f.number).collect(),
                    maps: fields.iter().filter(|f| f.map).map(|f| f.number).collect(),
                    keys: req.label_keys.clone(),
                })
            })
            .collect();
        let limit = match req.limit as usize {
            0 => DEFAULT_LIMIT,
            n => n.min(MAX_LIMIT),
        };
        Ok(Self {
            text,
            mode,
            kinds,
            limit,
            named,
        })
    }
}

fn incomplete(n: &Name, why: Reason) -> SearchIncomplete {
    SearchIncomplete {
        r#type: n.entity.clone(),
        reason: why.into(),
        ..Default::default()
    }
}
