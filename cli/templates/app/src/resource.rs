//! Optional cross-entity ResourceService. Recording and publishing share the same configuration.
use crate::{
    proto::payday::{
        SearchHit, SearchIncomplete, SearchRequest, SearchResponse, WatchEvent, WatchRequest,
        search_incomplete::Reason,
    },
    services::payday::{ResourceService, ResourceServiceExt},
    transport::{ADMISSION_SCHEMA, Database, POLICIES, Within, error},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use buffa::Message;
use buffa_types::google::protobuf::Any;
use connectrpc::{
    ConnectError, ErrorCode, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    ServiceStream,
};
use futures_util::{StreamExt, future::BoxFuture};
use paydirt::refusal::{Reason as Refusal, refuse};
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
/// The method the relations are told the stream's reads are made under.
const WATCH: &str = "/payday.ResourceService/Watch";
/// Whether the relations let the subscriber of `ctx` read `image`, a row of
/// `ty`, as its Get would. An entity they do not decide is not asked about.
/// An image whose key is no identifier of its entity's, and any image of a
/// stream with nobody to ask about, is not sent, without asking.
async fn related(
    db: &Database,
    ctx: &RequestContext,
    ty: &str,
    image: &serde_json::Value,
) -> Result<bool, ConnectError> {
    let Some(g) = db.relations() else {
        return Ok(true);
    };
    if !g.decides(WATCH, ty) {
        return Ok(true);
    }
    // Nobody's stream is sent no image of an entity the relations decide,
    // and the engine is not asked: they are of somebody (payday's
    // relationships guide, on the stream).
    let frame = Database::caller(ctx);
    if frame.is_none_or(|f| f.actor.is_none() && f.caller.is_none()) {
        return Ok(false);
    }
    let Some(id) = image["id"]
        .as_str()
        .and_then(|v| STANDARD.decode(v).ok())
        .and_then(|k| g.identifies(ty, &k))
    else {
        return Ok(false);
    };
    let by = format!("/{ty}Service/Get");
    let item = paydirt_store::relation::Item::read(ty, id);
    let allowed = g
        .streamed(frame, WATCH, &by, std::slice::from_ref(&item))
        .await
        .map_err(|f| match error(f).code {
            // An engine too busy is not the subscriber having fallen behind.
            ErrorCode::Unavailable => ConnectError::unavailable(
                "watch resource authorization is unavailable; subscribe again",
            ),
            ErrorCode::DeadlineExceeded => ConnectError::deadline_exceeded(
                "watch resource authorization did not answer in time; subscribe again",
            ),
            _ => ConnectError::internal("watch resource authorization failed"),
        })?;
    Ok(allowed[0])
}
/// Whether `e` says that a call may not be made, rather than that nobody could
/// say (payday's `gate.IsRefusal`): a type a caller is refused is left out, and
/// any other error ends the stream or fails the search.
fn refusal(e: &ConnectError) -> bool {
    matches!(
        e.code,
        ErrorCode::PermissionDenied
            | ErrorCode::Unauthenticated
            | ErrorCode::NotFound
            | ErrorCode::FailedPrecondition
            | ErrorCode::InvalidArgument
            | ErrorCode::Unimplemented
    )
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
        let public = self.public;
        let ctx = db
            .authorize(
                ctx,
                "payday.Resource",
                "Watch",
                public.contains(&"/payday.ResourceService/Watch"),
                false,
                false,
            )
            .await?;
        // Nobody is sent a row only of a type whose Get is public as well:
        // a stream for nobody where none is would be open and silent.
        let nobody = ctx
            .extensions()
            .get::<paydirt_store::Frame>()
            .is_some_and(|f| f.is_nobody());
        if nobody
            && !OPTIONS
                .entities
                .iter()
                .any(|ty| public.contains(&format!("/{ty}Service/Get").as_str()))
        {
            return Err(ConnectError::unauthenticated(
                "watch: this stream sends rows read as somebody, and nobody is calling",
            ));
        }
        let mut events = db
            .broker
            .as_ref()
            .ok_or_else(|| refuse(Refusal::NoBroker, "this deployment publishes no changes, so there is nothing to watch"))?
            .subscribe(Default::default())
            .await
            .map_err(ConnectError::unavailable)?;
        let lifetime = ctx.clone();
        // Each row is read as whom the stream was opened by.
        let mut ctx = ctx;
        ctx.extensions_mut().insert(crate::transport::Opened);
        let stream = async_stream::try_stream! {
            while let Some(batch)=events.next().await{
                if let Err(e)=db.check_credential(&ctx,false).await && crate::transport::stands_refused(&e){Err(e)?}
                for change in &batch.map_err(|e| refuse(Refusal::FellBehind, e))?.changes{
                    if change.resource.is_empty(){continue}
                    let bytes=STANDARD.decode(&change.resource).map_err(|_|ConnectError::internal("invalid resource envelope"))?;
                    let(doc,wire)=EVENTS.public(&bytes).map_err(error)?;
                    let mut allowed=true;
                    for image in ["previous","value"].iter().filter_map(|k|doc.get(k)){
                        let ty=image["@type"].as_str().and_then(|v|v.rsplit('/').next()).ok_or_else(||ConnectError::internal("resource type missing"))?;
                        if !OPTIONS.entities.contains(ty){allowed=false;break}
                        let policy=&POLICIES_BY_NAME[ty].methods["Get"]["policy"];
                        if crate::transport::access::OPTIONS.downloads.contains(&format!("/{ty}Service/Get")){allowed=false;break}
                        let get=format!("/{ty}Service/Get");
                        // Nobody is refused a type it may not read, which is
                        // not sent, rather than the stream: there is no
                        // credential to go bad.
                        let mut read=match db.authorize_cost(ctx.clone(),ty,"Get",public.contains(&get.as_str()),policy.get("direct").is_some(),false,0).await{
                            Ok(c)=>c,Err(e) if refusal(&e)&&(nobody||e.code!=ErrorCode::Unauthenticated)=>{allowed=false;break},Err(e)=>Err(e)?
                        };
                        let guard=db.begin(&mut read).await?.ok_or_else(||ConnectError::unauthenticated("resource watch requires a caller"))?;
                        let visible:Result<bool,_>=db.rpc(&read,ty,"$resource_visible",image).await;
                        guard.finish(visible.is_ok()).await?;
                        // A type behind the wall has no tenant to read nobody's row in.
                        let visible=match visible{Err(e) if nobody&&e.code==ErrorCode::Unauthenticated=>Ok(false),v=>v};
                        if !visible?{allowed=false;break}
                        // The relations are asked of an image the wall let
                        // through once its transaction is closed, on the
                        // stream's own slots: a refused one is not sent, and
                        // an engine that cannot answer ends the subscription.
                        if !related(&db,&ctx,ty,image).await?{allowed=false;break}
                    }
                    if !allowed{continue}
                    #[cfg(all(feature="resource-cel",not(target_arch="wasm32")))]
                    if let Some(f)=&filter && !f.matches(&doc,EVENTS.pool()).map_err(error)?{continue}
                    yield WatchEvent::decode_from_slice(&wire).map_err(|_|ConnectError::internal("invalid resource event"))?;
                }
            }
            Err(refuse(Refusal::FellBehind, "resource subscription ended; reconcile with List"))?;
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
        let mut ctx = Database::presence_request(ctx, || req.to_owned_message())?;
        let req = req.to_owned_message();
        // The access record keeps what was asked but what was typed, which
        // is kept nowhere (payday's search guide, §11).
        let attempt = crate::transport::access::Attempt::start(
            &mut ctx,
            "payday.SearchRequest",
            "payday.SearchResponse",
            SEARCH,
            false,
            || {
                let kept = SearchRequest {
                    query: String::new(),
                    ..req.clone()
                };
                serde_json::to_value(&kept)
                    .map_err(|_| ConnectError::invalid_argument("invalid access request"))
            },
        )?;
        let answer: ServiceResult<SearchResponse> = async {
        // What was asked is said wrong before anything is said about who asked it.
        let q = Asked::parse(&x.names, &req)?;
        // One for each type it searches: every type when it names none, and a
        // type named twice, or one it does not find, no more than there are.
        let cost = if q.named {
            req.types.len().min(x.names.len())
        } else {
            x.names.len()
        };
        let searching = self
            .db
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
        // Each type's List is decided under what the verifier said of Search,
        // which it is asked once.
        if let Some(asked) = searching
            .extensions()
            .get::<crate::transport::presence::Asked>()
            .cloned()
        {
            ctx.extensions_mut().insert(asked);
        }
        // The search is recorded once, as Search: its reads of each type are
        // not records of their own.
        ctx.extensions_mut()
            .remove::<crate::transport::access::Attempt>();
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(s) = self.db.searched() {
            return self.engine(ctx, x, &q, s).await;
        }
        let mut l = Listing::new(q.named);
        for k in &q.kinds {
            let Some(read) = self.allow(ctx.clone(), k.name, q.named).await? else {
                continue;
            };
            l.search(x, read, k, &q).await?;
        }
        Response::ok(l.answer(Vec::new(), q.limit, false))
        }
        .await;
        match answer {
            Ok(response) => {
                attempt
                    .output::<SearchResponse, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
            Err(e) => Err(attempt.failed(&self.db, e).await),
        }
    }
}

/// The types a search reads by their Lists -- every type with no engine, and
/// with one the types it is not asked about -- and what was matched and said
/// of them, in the order they were searched.
struct Listing {
    named: bool,
    left: usize,
    matched: Vec<(Degree, Any)>,
    skipped: Vec<SearchIncomplete>,
}

impl Listing {
    fn new(named: bool) -> Self {
        Self {
            named,
            left: ROWS_PER_CALL,
            matched: Vec::new(),
            skipped: Vec::new(),
        }
    }

    /// Reads `k` by its List as `read`, to its cap and the call's, and keeps
    /// what matched -- or says why it could not. An error it answers fails
    /// the search.
    async fn search(
        &mut self,
        x: &Searching,
        read: RequestContext,
        k: &Kind<'_>,
        q: &Asked<'_>,
    ) -> Result<(), ConnectError> {
        if k.name.list.is_empty() {
            // Its rows are read one at a time by key, and a search that reads
            // a type by its List has no keys to read.
            self.skipped.push(incomplete(k.name, Reason::REASON_NO_LIST));
            return Ok(());
        }
        let (found, n, finished) = match x.scan(read, k, q, ROWS_PER_TYPE.min(self.left)).await {
            Ok(v) => v,
            Err((n, e)) => {
                self.left -= n;
                return self.failed(k.name, e);
            }
        };
        self.left -= n;
        if !finished {
            self.skipped.push(incomplete(k.name, Reason::REASON_UNFINISHED));
        }
        // What was matched of a type that failed is not answered: a type is
        // searched or reported, never half of each.
        self.matched.extend(found);
        Ok(())
    }

    /// What a read of `n` that answered `e` comes to: the type's refusal, left
    /// out of a search of every type; the type said, for the two errors such
    /// a search says; and the error otherwise.
    fn failed(&mut self, n: &Name, e: ConnectError) -> Result<(), ConnectError> {
        match e.code {
            ErrorCode::PermissionDenied | ErrorCode::Unauthenticated if self.named => Err(e),
            ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => Ok(()),
            ErrorCode::Unimplemented if !self.named => {
                self.skipped.push(incomplete(n, Reason::REASON_UNLISTABLE));
                Ok(())
            }
            ErrorCode::FailedPrecondition if !self.named => {
                self.skipped.push(incomplete(n, Reason::REASON_TOO_MANY));
                Ok(())
            }
            _ => Err(e),
        }
    }

    /// `first`, then every row the Lists matched -- better first; then in the
    /// order of the types, and of each List -- to `limit`; `more` when
    /// anything was left out by it.
    fn answer(mut self, first: Vec<Any>, limit: usize, more: bool) -> SearchResponse {
        self.matched.sort_by(|a, b| b.0.cmp(&a.0));
        let mut rows: Vec<Any> = first
            .into_iter()
            .chain(self.matched.into_iter().map(|(_, v)| v))
            .collect();
        let more = more || rows.len() > limit;
        rows.truncate(limit);
        SearchResponse {
            hits: rows
                .into_iter()
                .map(|value| SearchHit {
                    value: value.into(),
                    ..Default::default()
                })
                .collect(),
            more,
            incomplete: self.skipped,
            ..Default::default()
        }
    }
}

impl Resources {
    /// The caller's context for reading `n` by the method it is read by -- its
    /// List, or its Get where it has none -- held to that method's grant, policy
    /// and public set as a call of it is, and charged nothing: the search was.
    /// What the relations are asked of its reads is asked as the search, the
    /// method read by their operation.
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
            Ok(mut ctx) => {
                ctx.extensions_mut().insert(Within(SEARCH));
                Ok(Some(ctx))
            }
            Err(e)
                if !named
                    && refusal(&e) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

/// The search with an engine (payday's docs/guide/search.md §7): the engine
/// asked for candidates in the tenants each type is narrowed to, and each read
/// back as the caller -- a type a read of which is narrowed by more than that
/// is searched by its List, as with no engine.
#[cfg(not(target_arch = "wasm32"))]
mod engine {
    use super::*;
    use crate::transport::Searched;
    use paydirt::search::{Candidate, Level, Query, Set};
    use std::collections::{HashMap, HashSet};
    use tokio::time::Instant;

    impl Resources {
        pub(super) async fn engine(
            &self,
            ctx: RequestContext,
            x: &Searching,
            q: &Asked<'_>,
            s: &Searched,
        ) -> ServiceResult<SearchResponse> {
            let mut l = Listing::new(q.named);
            let mut query = Query {
                text: q.text.clone(),
                mode: q.mode,
                kinds: Vec::new(),
                limit: 0,
            };
            let mut by = Vec::new();
            for k in &q.kinds {
                let Some(read) = self.allow(ctx.clone(), k.name, q.named).await? else {
                    continue;
                };
                let tenants = match self.narrowing(&read, k.name).await {
                    Ok(Some(v)) => v,
                    Ok(None) => {
                        l.search(x, read, k, q).await?;
                        continue;
                    }
                    Err(e) => {
                        l.failed(k.name, e)?;
                        continue;
                    }
                };
                if !tenants.all && tenants.ids.is_empty() {
                    continue;
                }
                let readable = match self.readable(&read, k.name).await {
                    Ok(v) => v,
                    Err(e) => {
                        l.failed(k.name, e)?;
                        continue;
                    }
                };
                if !readable.all && readable.ids.is_empty() {
                    continue;
                }
                query.kinds.push(paydirt::search::Kind {
                    kind: k.name.kind.clone(),
                    tenants,
                    readable,
                    fields: k.fields.clone(),
                    keys: k.keys.clone(),
                });
                by.push((k, read));
            }
            let (rows, more) = if query.kinds.is_empty() {
                (Vec::new(), false)
            } else {
                candidates(x, s, q, query, &by).await?
            };
            Response::ok(l.answer(rows, q.limit, more))
        }

        /// The tenants an engine is asked about `n` in for the caller of
        /// `read`; none where a read of it is narrowed by more than its tenants
        /// -- an account calling as itself, its sets, a host's scope rule -- and
        /// it is searched by its List.
        async fn narrowing(
            &self,
            read: &RequestContext,
            n: &Name,
        ) -> Result<Option<Set>, ConnectError> {
            match read.extensions().get::<paydirt_store::Frame>() {
                Some(f) if !f.tenant.is_empty() || f.is_nobody() => {}
                _ => return Ok(None),
            }
            let mut probe = read.clone();
            let Some(guard) = self.db.begin(&mut probe).await? else {
                return Ok(None);
            };
            let said: Result<serde_json::Value, _> = self
                .db
                .rpc(&probe, &n.entity, "$search_narrowing", &serde_json::Value::Null)
                .await;
            guard.finish(said.is_ok()).await?;
            let said = said?;
            if said["narrowed"] != false {
                return Ok(None);
            }
            Ok(Some(match said["tenants"].as_array() {
                None => Set::every(),
                Some(vs) => Set::only(vs.iter().filter_map(|v| paydirt::parse_id(v.as_str()?))),
            }))
        }

        /// The rows of `n` the relations let the caller of `read` read, as its
        /// List would be narrowed: what their Lister answers, asked as the
        /// search with the method read by as its operation; every row where no
        /// Guard is installed or none decides it.
        async fn readable(&self, read: &RequestContext, n: &Name) -> Result<Set, ConnectError> {
            let Some(guard) = self.db.relations() else {
                return Ok(Set::every());
            };
            let by = if n.list.is_empty() { &n.get } else { &n.list };
            // Nobody is asked of no relation, as on a call.
            let frame = Database::caller(read);
            match guard
                .readable(frame, SEARCH, by, &n.entity)
                .await
                .map_err(error)?
            {
                paydirt_store::relation::Readable::All => Ok(Set::every()),
                paydirt_store::relation::Readable::Ids(ids) => Ok(Set::only(ids)),
            }
        }
    }

    /// Asks the engine `query` and reads back what it answers: the rows that
    /// survived, in its order -- the limit and one when there were that many
    /// -- and whether there may be more.
    ///
    /// The engine is asked for the limit, one and the slack more; when fewer
    /// than the limit and one survive and it answered as many as it was asked
    /// for, it is asked again from the top for four times as many, up to the
    /// most candidates a search reads, and only what was not read already is
    /// read. Whether it may have more is read from how many it answered, never
    /// from its own `more`.
    async fn candidates(
        x: &Searching,
        s: &Searched,
        q: &Asked<'_>,
        mut query: Query,
        by: &[(&Kind<'_>, RequestContext)],
    ) -> Result<(Vec<Any>, bool), ConnectError> {
        let want = q.limit + 1;
        let most = s.limits.candidates.max(want);
        let mut ask = (want + s.limits.slack).min(most);
        let until = Instant::now() + s.limits.engine_timeout;
        // Every candidate read back so far: the row as read, or none for one
        // dropped. Asked again, the engine answers what it answered before
        // first, and none of it is read twice.
        let mut read: HashMap<(String, [u8; 16]), Option<Any>> = HashMap::new();
        loop {
            query.limit = ask;
            let mut cs = find(s, until, &query).await?;
            let full = cs.len() >= ask;
            cs.truncate(ask);

            // Only those the query could have let through, and of those no
            // more than the cap, over every time it was asked.
            let mut capped = false;
            let mut kept = Vec::new();
            let mut seen = HashSet::new();
            let mut ids: HashMap<&str, Vec<[u8; 16]>> = HashMap::new();
            for Candidate { kind, id } in cs {
                let Some((k, _)) = by.iter().find(|(k, _)| k.name.kind == kind) else {
                    continue;
                };
                if !paydirt::has_domain(&id, k.name.domain) {
                    continue;
                }
                if !query.kinds.iter().any(|q| q.kind == kind && q.readable.has(&id)) {
                    continue;
                }
                let key = (kind, id);
                if !seen.insert(key.clone()) {
                    continue;
                }
                if !read.contains_key(&key) {
                    if read.len() >= most {
                        capped = true;
                        break;
                    }
                    read.insert(key.clone(), None);
                    ids.entry(k.name.kind.as_str()).or_default().push(id);
                }
                kept.push(key);
            }

            for (k, ctx) in by {
                let Some(ids) = ids.get(k.name.kind.as_str()) else {
                    continue;
                };
                let rows = read_back(x, ctx, k, ids).await?;
                for id in ids {
                    let Some((row, any)) = rows.get(id) else {
                        continue;
                    };
                    // An index is a copy and may be late, and an engine's
                    // analyzer is not this one: a literal mode is matched
                    // again, as the row was read.
                    if q.mode != Mode::Unspecified && k.degree(row, q.mode, &q.text)? == Degree::Missed {
                        continue;
                    }
                    read.insert((k.name.kind.clone(), *id), Some(any.clone()));
                }
            }

            let out: Vec<Any> = kept
                .iter()
                .filter_map(|k| read.get(k).cloned().flatten())
                .collect();
            if out.len() >= want {
                return Ok((out, true));
            }
            if !full && !capped {
                return Ok((out, false));
            }
            if capped || ask >= most {
                // At the cap, the search did not see everything: "there may
                // be more", and never "there is no more".
                return Ok((out, true));
            }
            ask = (ask * 4).min(most);
        }
    }

    /// The rows `ids` names read as the caller of `ctx`: by the type's List
    /// filtered by reference where it can be, as many at once as it takes
    /// filters, and by its Get each otherwise. A row neither answers is one
    /// the caller may not read, or one there is not.
    async fn read_back(
        x: &Searching,
        ctx: &RequestContext,
        k: &Kind<'_>,
        ids: &[[u8; 16]],
    ) -> Result<HashMap<[u8; 16], (serde_json::Value, Any)>, ConnectError> {
        let mut out = HashMap::new();
        let chunk = if k.name.list_by_ref {
            (k.name.list_filters as usize).max(1)
        } else {
            ids.len().max(1)
        };
        for part in ids.chunks(chunk) {
            let page = x.reads.refs(ctx.clone(), &k.name.entity, part.to_vec()).await?;
            for (row, any) in page.rows {
                let id = row["id"]
                    .as_str()
                    .and_then(|v| STANDARD.decode(v).ok())
                    .and_then(|v| <[u8; 16]>::try_from(v).ok());
                if let Some(id) = id.filter(|id| part.contains(id)) {
                    out.insert(id, (row, any));
                }
            }
        }
        Ok(out)
    }

    /// Asks the engine under the search's deadline for it, `until`. An error,
    /// the deadline passing, or a panic is Unavailable in these words and
    /// never the engine's, which may hold the query: no row is answered from
    /// an engine that failed, nor from a scan of the tables instead.
    ///
    /// The engine is asked on a task of its own, which holds one of the
    /// server's places for a call to it until the engine's call really ends,
    /// whether or not it was waited for; a search that finds none free is
    /// Unavailable at once, without asking.
    async fn find(s: &Searched, until: Instant, q: &Query) -> Result<Vec<Candidate>, ConnectError> {
        let log = &s.fresh.indexer.log;
        let Ok(place) = s.calls.clone().try_acquire_owned() else {
            log(
                Level::Warn,
                "search: every call to the search engine this server allows is still waiting",
            );
            return Err(ConnectError::unavailable(
                "search: the search engine is busy; search again",
            ));
        };
        let engine = s.fresh.indexer.engine.clone();
        let q = q.clone();
        let call = tokio::spawn(async move {
            let _place = place;
            engine.find(&q).await
        });
        let why = match tokio::time::timeout_at(until, call).await {
            Ok(Ok(Ok(found))) => return Ok(found.hits),
            Ok(_) => "failed",
            Err(_) => "did not answer in time",
        };
        log(Level::Warn, &format!("search: the search engine {why}"));
        Err(ConnectError::unavailable(
            "search: the search engine could not answer; search again",
        ))
    }
}

/// What a search's reads are asked of the relations as.
const SEARCH: &str = "/payday.ResourceService/Search";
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

/// How a search reads a type as the caller: `paydirt gen` writes it for the
/// stack an app serves (`storage::SearchReads`).
pub trait Reads: Send + Sync + 'static {
    /// One page of its List, every field selected, after the cursor `after`.
    fn list<'a>(
        &'a self,
        ctx: RequestContext,
        entity: &'a str,
        after: String,
        size: i32,
    ) -> BoxFuture<'a, Result<Page, ConnectError>>;
    /// The rows `ids` names that the caller reads, every field selected: by
    /// one List filtered by reference to each, where its List takes such a
    /// filter, and by its Get each otherwise.
    fn refs<'a>(
        &'a self,
        ctx: RequestContext,
        entity: &'a str,
        ids: Vec<[u8; 16]>,
    ) -> BoxFuture<'a, Result<Page, ConnectError>>;
}

/// An identifier as a message's JSON holds it.
pub fn encoded(id: &[u8; 16]) -> String {
    STANDARD.encode(id)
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
