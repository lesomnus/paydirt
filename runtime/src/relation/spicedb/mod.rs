//! Ask SpiceDB what the relations ask (payday's `relation/relationspicedb`): a
//! [Checker] and a [Lister] backed by one engine, behind the
//! `relations-spicedb` feature, so that an app that asks no engine builds no
//! client.
//!
//! ```ignore
//! let names = Names::from_storage(transport::MODEL, transport::POLICIES)?;
//! let client = spicedb::connect("http://spicedb:50051", Some("token"))?;
//! let adapter = spicedb::Adapter::new(Arc::new(client), spicedb::Options { names, ..Default::default() })?;
//! let guard = transport::relations(Arc::new(adapter), Options { entities: vec!["app.Robot".into()], ..Default::default() })?;
//! ```
//!
//! # What is asked
//!
//! Every name is the default the name table gives ([Names]): an object's type
//! is its entity's table name, its id the identifier's text, and the
//! permission the action's value. One [Checker::check] is one
//! CheckBulkPermissions request however many items it carries:
//!
//! ```text
//! Read   of a robot     robot:<id>#read
//! Patch  of a robot     robot:<id>#patch, and cell:<new cell>#add_robot when it moves
//!                       and robot:<id>#clear_cell when it takes it out of its cell
//! Erase  of a robot     robot:<id>#erase
//! Add    of a robot     cell:<its cell>#add_robot -- the parent, not the row
//! ```
//!
//! each asked of `holder:<actor>`, the caller. An Add is asked of the parent
//! the row is put under, because an engine holds no tuples about a row that
//! does not exist yet. An entity's parents are the edges the name table says
//! its row can hang from, nearest first ([Names::parents]), unless
//! [Options::parents] names one or none; and the parent of a write is the
//! nearest of them its item sets. A write that sets one -- an Add, or a Patch
//! that carries it -- is asked `add_<type>` of the row it names, by one rule,
//! so an Add and a move into the same parent can never be answered
//! differently. An Add that sets no parent, or whose parent names nothing the
//! caller can see, is refused without asking. A Patch that sets no parent is
//! decided by the row's own `patch`.
//!
//! A write that clears one of its parents is asked `clear_<field>` of the row
//! itself, beside its `patch`, and needs both: the request that clears a cell
//! names the row, and the engine holds the row's present relations.
//!
//! A represented call -- a person at a device, [Frame::caller] -- is asked for
//! the person and the device, and allowed only when both are; a delegated one
//! for the person alone. A call with no actor, or one of an entity the name
//! table does not have, is refused without asking.
//!
//! # What it does not do
//!
//! It writes no tuples, writes no schema, retries nothing and keeps no answer:
//! a failure is an error, which the Guard answers `Unavailable`, and an answer
//! kept is a revocation not seen.
#![cfg(not(target_arch = "wasm32"))]

#[path = "generated/messages/mod.rs"]
pub mod proto;
#[path = "generated/services/mod.rs"]
pub mod services;

use super::{Action, Checker, Failed, Id, Item, Lister, Listing, Names, Query, Readable};
use crate::Frame;
use futures_util::{
    future::BoxFuture,
    stream::{BoxStream, StreamExt},
};
use proto::authzed::api::v1::{
    __buffa::oneof, CheckBulkPermissionsRequest, CheckBulkPermissionsRequestItem,
    CheckBulkPermissionsResponse, Consistency as Wire, LookupPermissionship,
    LookupResourcesRequest, LookupResourcesResponse, ObjectReference, SubjectReference, ZedToken,
    check_permission_response::Permissionship,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

/// The two calls of SpiceDB's PermissionsService the adapter makes. Two and not
/// the whole service, so that a test can fake it and nothing here can write.
/// [connect] makes one over a connection; the generated client is in
/// [services].
pub trait Client: Send + Sync + 'static {
    fn check_bulk_permissions(
        &self,
        request: CheckBulkPermissionsRequest,
    ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>>;
    /// The stream of answers; dropping it ends the call.
    fn lookup_resources(
        &self,
        request: LookupResourcesRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>>;
}

type Remote = services::authzed::api::v1::PermissionsServiceClient<connectrpc::client::HttpClient>;

impl Client for Remote {
    fn check_bulk_permissions(
        &self,
        request: CheckBulkPermissionsRequest,
    ) -> BoxFuture<'_, Result<CheckBulkPermissionsResponse, Failed>> {
        Box::pin(async move {
            Ok(
                services::authzed::api::v1::PermissionsServiceClient::check_bulk_permissions(
                    self, request,
                )
                .await?
                .into_owned(),
            )
        })
    }
    fn lookup_resources(
        &self,
        request: LookupResourcesRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<LookupResourcesResponse, Failed>>, Failed>>
    {
        Box::pin(async move {
            let stream = services::authzed::api::v1::PermissionsServiceClient::lookup_resources(
                self, request,
            )
            .await?;
            let out = futures_util::stream::unfold(Some(stream), |s| async move {
                let mut s = s?;
                match s.message().await {
                    Ok(Some(v)) => Some((Ok(v.to_owned_message()), Some(s))),
                    Ok(None) => None,
                    Err(e) => Some((Err(Failed::from(e)), None)),
                }
            });
            Ok(out.boxed())
        })
    }
}

/// A client of the SpiceDB at `uri` (`http://host:port`, cleartext HTTP/2),
/// speaking gRPC and presenting `token` as its bearer. A deployment that
/// needs TLS or its own transport makes the generated client itself
/// ([services]) and hands it in as a [Client] of its own.
pub fn connect(uri: &str, token: Option<&str>) -> Result<Remote, Failed> {
    let uri: http::Uri = uri
        .parse()
        .map_err(|e| Failed(format!("relation spicedb: {uri}: {e}")))?;
    let mut config =
        connectrpc::client::ClientConfig::new(uri).with_protocol(connectrpc::Protocol::Grpc);
    if let Some(t) = token {
        let v = http::HeaderValue::from_str(&format!("Bearer {t}"))
            .map_err(|_| Failed("relation spicedb: the token is no header value".into()))?;
        config = config.with_default_header(http::header::AUTHORIZATION, v);
    }
    Ok(services::authzed::api::v1::PermissionsServiceClient::new(
        connectrpc::client::HttpClient::plaintext_http2_only(),
        config,
    ))
}

/// How fresh the engine's data must be for a request that only reads. A
/// request with any write in it is always [Consistency::FullyConsistent].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Consistency {
    /// The engine's newest data, bypassing its caches: a tuple deleted a
    /// moment ago is not seen by the next request. The default, and the slow
    /// one, because the fast ones let a revoked permission through for as
    /// long as a cache holds it -- a choice an app makes knowing that, not
    /// one it inherits.
    #[default]
    FullyConsistent,
    /// Whatever the engine has nearest, cached or not.
    MinimizeLatency,
    /// Data at least as new as the ZedToken [Options::token] answers; with no
    /// token to give, fully consistent.
    AtLeastAsFresh,
}

/// Who a party of a call is to the engine: its type and id, or none for
/// nobody, which refuses the call.
pub type Subject = Arc<dyn Fn(&Frame) -> Option<(String, String)> + Send + Sync>;
/// The ZedToken an [Consistency::AtLeastAsFresh] read is held to, from the
/// frame -- a Guard hands an adapter nothing else of the request -- or the
/// app's own state; none reads fully consistent.
pub type Token = Arc<dyn Fn(&Frame) -> Option<String> + Send + Sync>;

/// How an app's names become the engine's. Only `names` is required.
#[derive(Clone, Default)]
pub struct Options {
    /// The app's name table: `Names::from_storage(MODEL, POLICIES)`.
    pub names: Names,
    /// The entities whose names are held to SpiceDB's rules, as the patterns
    /// the Guard's [super::Options::entities] takes -- give it the same ones.
    /// None is every entity in the table. A pattern that matches nothing is
    /// refused. The types a caller can be are held to the rules whatever this
    /// says: a subject is on every request.
    pub entities: Option<Vec<String>>,
    /// Put before every type, with a slash: `myapp` asks about `myapp/robot`.
    pub prefix: String,
    /// An entity's type, by its full name, in place of its table name. The
    /// prefix is put before it too.
    pub types: BTreeMap<String, String>,
    /// The permission an action is asked as, by the action. The one of `add`
    /// is the stem of the parent's permission: `create` asks
    /// `cell:…#create_robot`. An action of the app's own is asked once it is
    /// given a permission here; one with none is refused. It does not rename
    /// `clear_<field>`.
    pub permissions: BTreeMap<String, String>,
    /// Which edge of an entity is the parent a write that sets it is asked
    /// about, by the entity's full name and the edge's field; "" is none. An
    /// entity not here has the parents the name table says, nearest first.
    pub parents: BTreeMap<String, String>,
    /// Who a party of a call is, in place of its actor typed from the table:
    /// called for the person and, on a represented call that is not
    /// delegated, for the device. The type it answers is the engine's as it
    /// stands: the prefix is not put before it. What it answers is held to
    /// SpiceDB's rules on every call, before anything is sent.
    pub subject: Option<Subject>,
    /// The consistency of a request that only reads. Writes are always fully
    /// consistent.
    pub reads: Consistency,
    /// Required for [Consistency::AtLeastAsFresh].
    pub token: Option<Token>,
}

/// How [Adapter::sets] asks. The default is fully consistent.
#[derive(Clone, Default)]
pub struct SetsOptions {
    /// The consistency of the lookup. It is not only a read's: a set narrows
    /// every query of the store, the ones a write matches its row by among
    /// them, so what is relaxed here is relaxed for the writes the set
    /// narrows too. That is why it is an option of its own, and not
    /// [Options::reads].
    pub reads: Consistency,
    /// Required for [Consistency::AtLeastAsFresh].
    pub token: Option<Token>,
}

/// A [Checker] and a [Lister] answered by SpiceDB. It may be called
/// concurrently.
pub struct Adapter {
    client: Arc<dyn Client>,
    names: Names,
    /// Each entity this asks about, as the engine is told it.
    named: HashMap<String, Named>,
    perms: BTreeMap<String, String>,
    subject: Option<Subject>,
    reads: Consistency,
    token: Option<Token>,
    prefix: String,
    types: BTreeMap<String, String>,
    /// The entities a caller can be, whose types were held to the rules.
    subjects: HashSet<String>,
}

/// One entity as the engine is told it: its type, the parents a write that
/// sets one is asked of, nearest first, and the permission asked of the one
/// it sets (`add_robot`).
#[derive(Clone, Debug)]
struct Named {
    kind: String,
    parents: Vec<Parent>,
    add: String,
}

/// One edge a row can hang from: its field, the type of the row it points
/// at, and the permission a write that clears it is asked of the row itself.
#[derive(Clone, Debug)]
struct Parent {
    field: String,
    kind: String,
    clear: String,
}

/// SpiceDB's own rules, from authzed/api's validation: an object type, a
/// permission, an object id.
fn is_name(v: &str, max: usize) -> bool {
    let b = v.as_bytes();
    b.len() >= 3
        && b.len() <= max
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
        && (b[b.len() - 1].is_ascii_lowercase() || b[b.len() - 1].is_ascii_digit())
}
fn object_type(t: &str) -> Result<(), Failed> {
    let mut parts: Vec<&str> = t.split('/').collect();
    let last = parts.pop().unwrap_or_default();
    if t.len() <= 128 && is_name(last, 64) && parts.iter().all(|p| is_name(p, 63)) {
        Ok(())
    } else {
        Err(Failed(format!("{t:?} is no object type SpiceDB takes")))
    }
}
fn permission(p: &str) -> Result<(), Failed> {
    if p.is_empty() {
        return Err(Failed("empty".into()));
    }
    if is_name(p, 64) {
        Ok(())
    } else {
        Err(Failed(format!("{p:?} is no permission SpiceDB takes")))
    }
}
fn object_id(id: &str) -> Result<(), Failed> {
    let ok = id == "*"
        || (!id.is_empty()
            && id.len() <= 1024
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"/_|-=+".contains(&c)));
    if ok {
        Ok(())
    } else {
        Err(Failed(format!("{id:?} is no object id SpiceDB takes")))
    }
}

fn text(id: &Id) -> String {
    paydirt::format_id(id).unwrap_or_default()
}

/// One question an item becomes, before it is put to each party: the object,
/// the permission, and whether it is of an entity's none -- asked, and
/// answered no whatever comes.
#[derive(Clone)]
struct Asked {
    object: ObjectReference,
    perm: String,
    none: bool,
}

impl Adapter {
    /// Resolves the options against the name table, and refuses every name
    /// SpiceDB would refuse -- a type, a permission, an `add_<type>`, a
    /// `clear_<field>` -- now rather than on the first request that carries
    /// it.
    pub fn new(client: Arc<dyn Client>, o: Options) -> Result<Self, Failed> {
        let err = |m: String| Failed(format!("relation spicedb: {m}"));
        if o.names.entities().is_empty() {
            return Err(err("no names; give it the app's name table".into()));
        }
        if o.reads == Consistency::AtLeastAsFresh && o.token.is_none() {
            return Err(err("reads at least as fresh as a token need a token".into()));
        }
        let mut prefix = o.prefix.clone();
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let mut perms: BTreeMap<String, String> = ["read", "add", "patch", "erase"]
            .iter()
            .map(|v| (v.to_string(), v.to_string()))
            .collect();
        for (k, v) in &o.types {
            if o.names.get(k).is_none() {
                return Err(err(format!(
                    "a type for {k}, which is not in the name table"
                )));
            }
            let _ = v;
        }
        for (k, v) in &o.permissions {
            permission(v).map_err(|e| err(format!("the permission of {k:?}: {}", e.0)))?;
            perms.insert(k.clone(), v.clone());
        }
        let mut a = Self {
            client,
            names: o.names.clone(),
            named: HashMap::new(),
            perms,
            subject: o.subject.clone(),
            reads: o.reads,
            token: o.token.clone(),
            prefix,
            types: o.types.clone(),
            subjects: HashSet::new(),
        };
        let selected: Vec<String> = match &o.entities {
            None => o.names.entities(),
            Some(ps) if ps.is_empty() => {
                return Err(err(
                    "entities is empty; leave it none for every entity".into()
                ));
            }
            Some(ps) => select(&o.names, ps).map_err(err)?,
        };
        for k in o.parents.keys() {
            if !selected.contains(k) {
                return Err(err(format!(
                    "a parent for {k}, which is not among the entities"
                )));
            }
        }
        // Which entity each type this can put on the wire is: two entities
        // told to the engine as one type would make a yes about a row of one a
        // yes about the row of the other that shares its id.
        let mut typed: HashMap<String, String> = HashMap::new();
        let mut claim = |e: &str, t: &str| -> Result<(), Failed> {
            if let Some(other) = typed.get(t)
                && other != e
            {
                return Err(err(format!("{other} and {e} are both {t:?}")));
            }
            typed.insert(t.into(), e.into());
            Ok(())
        };
        for e in &selected {
            let t = a.type_of(e);
            object_type(&t).map_err(|v| err(format!("the type of {e}: {}", v.0)))?;
            claim(e, &t)?;
            a.named.insert(
                e.clone(),
                Named {
                    kind: t,
                    parents: Vec::new(),
                    add: String::new(),
                },
            );
        }
        for e in &selected {
            let fields: Vec<String> = match o.parents.get(e) {
                Some(f) if f.is_empty() => Vec::new(),
                Some(f) => vec![f.clone()],
                None => o.names.parents(e).to_vec(),
            };
            if fields.is_empty() {
                continue;
            }
            let mut n = a.named[e].clone();
            for field in fields {
                let Some(target) = o
                    .names
                    .edges(e)
                    .iter()
                    .find(|v| v.field == field)
                    .map(|v| v.entity.clone())
                else {
                    return Err(err(format!("{e} has no edge {field:?} to be its parent")));
                };
                let pt = a.type_of(&target);
                object_type(&pt)
                    .map_err(|v| err(format!("the type of {target}, a parent of {e}: {}", v.0)))?;
                claim(&target, &pt)?;
                // Held to the rules for every parent, whether or not a write
                // can clear it: that is the schema's, which the table does
                // not say.
                let clear = format!("clear_{field}");
                permission(&clear).map_err(|v| {
                    err(format!(
                        "the permission a write of {e} that clears its {field} is asked of the row: {}",
                        v.0
                    ))
                })?;
                n.parents.push(Parent {
                    field,
                    kind: pt,
                    clear,
                });
            }
            n.add = format!("{}_{}", a.perms["add"], a.bare(e));
            permission(&n.add).map_err(|v| {
                err(format!(
                    "the permission a write of {e} is asked of its parent: {}",
                    v.0
                ))
            })?;
            a.named.insert(e.clone(), n);
        }
        // Every type a caller can be, whatever the relations decide: a subject
        // is on every request.
        for e in o.names.subjects() {
            let t = a.type_of(&e);
            object_type(&t)
                .map_err(|v| err(format!("the type of {e}, which a caller can be: {}", v.0)))?;
            claim(&e, &t)?;
            a.subjects.insert(e);
        }
        Ok(a)
    }

    /// The entity's type without the prefix: what an `add_<type>` names.
    fn bare(&self, entity: &str) -> String {
        if let Some(t) = self.types.get(entity) {
            return t.clone();
        }
        self.names.kind(entity).unwrap_or_default().to_owned()
    }

    /// The entity's type as the engine is told it.
    fn type_of(&self, entity: &str) -> String {
        format!("{}{}", self.prefix, self.bare(entity))
    }

    /// Who a call is asked for: the person, and the device too on a
    /// represented call that is not delegated. None when either is nobody to
    /// the engine. An error is a subject the engine could not take.
    fn parties(&self, f: &Frame) -> Result<Vec<SubjectReference>, Failed> {
        let mut frames = vec![f.clone()];
        if let Some(device) = f.caller.as_ref().filter(|_| !f.delegated) {
            frames.push(Frame {
                tenant: f.caller_tenant.clone().unwrap_or_default(),
                actor: Some(device.clone()),
                row: f.caller_row.clone(),
                caller: None,
                caller_row: None,
                caller_tenant: None,
                delegated: false,
                ..f.clone()
            });
        }
        let mut out = Vec::new();
        for v in &frames {
            match self.party(v)? {
                Some(p) => out.push(p),
                None => return Ok(Vec::new()),
            }
        }
        Ok(out)
    }

    /// Who one frame is to the engine: none for nobody, and an error for
    /// somebody the engine would refuse to be told about.
    fn party(&self, f: &Frame) -> Result<Option<SubjectReference>, Failed> {
        let reference = |t: String, id: String| SubjectReference {
            object: ObjectReference {
                object_type: t,
                object_id: id,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        if let Some(subject) = &self.subject {
            let Some((t, id)) = subject(f) else {
                return Ok(None);
            };
            // The app's answer, which `new` never saw: held to the engine's
            // rules here, so that a mistake in it is this call failing and
            // not a malformed request on the wire.
            object_type(&t)
                .map_err(|e| Failed(format!("relation spicedb: the subject: {}", e.0)))?;
            object_id(&id)
                .map_err(|e| Failed(format!("relation spicedb: the subject: {}", e.0)))?;
            if id == "*" {
                return Err(Failed(
                    "relation spicedb: the subject is the wildcard, which is nobody's".into(),
                ));
            }
            return Ok(Some(reference(t, id)));
        }
        let Some(actor) = f
            .actor
            .as_deref()
            .filter(|v| v.len() == 16 && v.iter().any(|b| *b != 0))
        else {
            return Ok(None);
        };
        let Some(e) = self.names.entity_of(actor).map(str::to_owned) else {
            return Ok(None);
        };
        let t = self.type_of(&e);
        if !self.subjects.contains(&e) {
            // An actor of an entity the table does not say a caller can be,
            // whose type `new` did not hold to the rules.
            object_type(&t).map_err(|v| {
                Failed(format!(
                    "relation spicedb: the type of {e}, the caller: {}",
                    v.0
                ))
            })?;
        }
        Ok(Some(reference(
            t,
            paydirt::format_id(actor).unwrap_or_default(),
        )))
    }

    /// What an item is asked as, or none to refuse it without asking.
    fn questions(&self, n: &Named, v: &Item) -> Option<Vec<Asked>> {
        // The question of the nearest parent the item sets: none when it sets
        // none, and Err when the one it sets names no row.
        let parent = || -> Option<Result<Asked, ()>> {
            for p in &n.parents {
                for l in v.edges.iter().filter(|l| l.field == p.field) {
                    if l.object == [0; 16] || l.object == super::none(l.object[9]) {
                        // Named by something nothing resolved, or by a name of
                        // no row the caller can see: not a parent it may put
                        // anything under, and still the parent this write
                        // named, so the next one out is not asked in its place.
                        return Some(Err(()));
                    }
                    return Some(Ok(Asked {
                        object: ObjectReference {
                            object_type: p.kind.clone(),
                            object_id: text(&l.object),
                            ..Default::default()
                        },
                        perm: n.add.clone(),
                        none: false,
                    }));
                }
            }
            None
        };
        if v.action == Action::add() {
            // The parent and nothing else: the row does not exist yet.
            return match parent() {
                Some(Ok(k)) => Some(vec![k]),
                _ => None,
            };
        }
        // An action this was told nothing about is never yes.
        let perm = self.perms.get(v.action.as_str())?;
        let me = Asked {
            object: ObjectReference {
                object_type: n.kind.clone(),
                object_id: text(&v.object),
                ..Default::default()
            },
            perm: perm.clone(),
            // Asked rather than refused here: a name of no row is asked as
            // none, and a name of a row the engine refuses is asked as the
            // row, so one that cost nothing would tell the two apart by the
            // time they took.
            none: v.object == super::none(v.object[9]),
        };
        let mut qs = vec![me.clone()];
        if v.action == Action::patch() {
            // A row moved is put under its new parent: an Add's question of
            // that parent, by the same rule.
            match parent() {
                Some(Err(())) => return None,
                Some(Ok(k)) => qs.push(k),
                None => {}
            }
            // A row taken out of a parent is asked of itself.
            for p in &n.parents {
                if v.cleared.contains(&p.field) {
                    qs.push(Asked {
                        object: me.object.clone(),
                        perm: p.clear.clone(),
                        none: me.none,
                    });
                }
            }
        }
        Some(qs)
    }

    /// What a request is asked at: fully consistent with a write in it, and
    /// otherwise what the options say.
    fn consistency(&self, f: &Frame, write: bool) -> Wire {
        if write {
            return wire(Consistency::FullyConsistent, None, f);
        }
        wire(self.reads, self.token.as_ref(), f)
    }

    /// The sets of a schema with a set at field 3 -- the objects of `entity`
    /// the caller may read, by the same LookupResources [Lister::readable]
    /// makes -- for the app's `with_sets` (payday's `Adapter.Sets`):
    ///
    /// ```ignore
    /// let adapter = Arc::new(spicedb::Adapter::new(client, o)?);
    /// let db = db.with_sets(adapter.sets("app.Cell", spicedb::SetsOptions::default())?);
    /// ```
    ///
    /// It asks for the frame's actor alone: `with_sets` asks it once for the
    /// person and once for the device of a represented call and meets the
    /// two. Nobody to ask about is no set at all. An engine that cannot answer
    /// is `Unavailable`, and more sets than [super::DEFAULT_MOST] is
    /// `FailedPrecondition`: no Guard stands between it and the caller to say a
    /// bound or turn an error into a status.
    pub fn sets(
        self: &Arc<Self>,
        entity: &str,
        o: SetsOptions,
    ) -> Result<
        impl Fn(&Frame) -> BoxFuture<'static, Result<Option<Vec<Id>>, connectrpc::ConnectError>>
        + Send
        + Sync
        + 'static,
        Failed,
    > {
        let Some(n) = self.named.get(entity) else {
            return Err(Failed(format!(
                "relation spicedb: {entity} is not among the entities this adapter was made for"
            )));
        };
        if o.reads == Consistency::AtLeastAsFresh && o.token.is_none() {
            return Err(Failed(
                "relation spicedb: sets at least as fresh as a token need a token".into(),
            ));
        }
        let kind = n.kind.clone();
        let entity = entity.to_owned();
        let a = self.clone();
        Ok(move |f: &Frame| {
            let unavailable =
                || connectrpc::ConnectError::unavailable("relationships are unavailable");
            let (a, f, kind, entity, o) = (
                a.clone(),
                f.clone(),
                kind.clone(),
                entity.clone(),
                o.clone(),
            );
            Box::pin(async move {
                let Some(p) = a.party(&f).map_err(|_| unavailable())? else {
                    return Ok(Some(Vec::new()));
                };
                let c = wire(o.reads, o.token.as_ref(), &f);
                let (ids, over) = a
                    .lookup(&entity, &kind, p, super::DEFAULT_MOST, c)
                    .await
                    .map_err(|_| unavailable())?;
                if over {
                    return Err(paydirt::refusal::refuse(
                        paydirt::refusal::Reason::TooManyReadable,
                        format!(
                            "relations: this caller may read more than {} of {entity}",
                            super::DEFAULT_MOST
                        ),
                    ));
                }
                Ok(Some(ids))
            }) as BoxFuture<'static, _>
        })
    }

    async fn checked(&self, q: &Query) -> Result<Vec<bool>, Failed> {
        let mut out = vec![false; q.items.len()];
        for v in &q.items {
            if !self.named.contains_key(&v.entity) {
                // Asked about an entity `new` did not check the names of: the
                // Guard and this were given different entities, which fails
                // rather than hide behind a no.
                return Err(Failed(format!(
                    "relation spicedb: {} is not among the entities this adapter was made for",
                    v.entity
                )));
            }
        }
        let ps = self.parties(&q.frame)?;
        if ps.is_empty() {
            return Ok(out);
        }
        let mut write = false;
        let mut questions = Vec::with_capacity(q.items.len());
        for v in &q.items {
            write = write || !v.action.is_read();
            questions.push(self.questions(&self.named[&v.entity], v));
        }
        let mut items = Vec::new();
        for qs in questions.iter().flatten() {
            for k in qs {
                for p in &ps {
                    items.push(CheckBulkPermissionsRequestItem {
                        resource: k.object.clone().into(),
                        permission: k.perm.clone(),
                        subject: p.clone().into(),
                        ..Default::default()
                    });
                }
            }
        }
        if items.is_empty() {
            return Ok(out);
        }
        let res = self
            .client
            .check_bulk_permissions(CheckBulkPermissionsRequest {
                consistency: self.consistency(&q.frame, write).into(),
                items: items.clone(),
                ..Default::default()
            })
            .await?;
        if res.pairs.len() != items.len() {
            // One pair for each item, in order; anything else cannot be lined
            // up with what was asked, and a pair read against the wrong item
            // is somebody else's yes.
            return Err(Failed(format!(
                "relation spicedb: {} answers to {} checks",
                res.pairs.len(),
                items.len()
            )));
        }
        let mut answers = vec![false; items.len()];
        for (j, v) in res.pairs.iter().enumerate() {
            // Believed only when it says it answers the item at its place.
            let echoed = v.request.as_option();
            if !echoed.is_some_and(|r| {
                r.resource == items[j].resource
                    && r.permission == items[j].permission
                    && r.subject == items[j].subject
            }) {
                return Err(Failed(format!(
                    "relation spicedb: answer {j} is not to the check at its place"
                )));
            }
            match &v.response {
                Some(oneof::check_bulk_permissions_pair::Response::Item(r)) => {
                    match r.permissionship.as_known() {
                        Some(Permissionship::PERMISSIONSHIP_HAS_PERMISSION) => answers[j] = true,
                        // A caveat this sent no context for: not a yes.
                        Some(
                            Permissionship::PERMISSIONSHIP_NO_PERMISSION
                            | Permissionship::PERMISSIONSHIP_CONDITIONAL_PERMISSION,
                        ) => {}
                        _ => {
                            return Err(Failed(format!(
                                "relation spicedb: check {j} answered {:?}",
                                r.permissionship
                            )));
                        }
                    }
                }
                Some(oneof::check_bulk_permissions_pair::Response::Error(e)) => {
                    // A type or a permission the schema does not have: closed
                    // quietly as a no, it would hide a misconfiguration.
                    return Err(Failed(format!(
                        "relation spicedb: check {j} failed: {}",
                        e.message
                    )));
                }
                None => {
                    return Err(Failed(format!("relation spicedb: check {j} has no answer")));
                }
            }
        }
        let mut j = 0;
        for (i, qs) in questions.iter().enumerate() {
            let Some(qs) = qs else { continue };
            let mut yes = true;
            for k in qs {
                for _ in &ps {
                    yes = yes && answers[j];
                    j += 1;
                }
                if k.none {
                    yes = false;
                }
            }
            out[i] = yes;
        }
        Ok(out)
    }

    async fn listed(&self, q: &Listing) -> Result<Readable, Failed> {
        let Some(n) = self.named.get(&q.entity) else {
            return Err(Failed(format!(
                "relation spicedb: {} is not among the entities this adapter was made for",
                q.entity
            )));
        };
        let ps = self.parties(&q.frame)?;
        if ps.is_empty() {
            return Ok(Readable::Ids(Vec::new()));
        }
        let most = if q.most == 0 {
            super::DEFAULT_MOST
        } else {
            q.most
        };
        let mut out: Vec<Id> = Vec::new();
        for (i, p) in ps.into_iter().enumerate() {
            let (ids, over) = self
                .lookup(
                    &q.entity,
                    &n.kind,
                    p,
                    most,
                    self.consistency(&q.frame, false),
                )
                .await?;
            if over {
                // More than the bound for one party: answered as read, for the
                // Guard to refuse as too long.
                return Ok(Readable::Ids(ids));
            }
            if i == 0 {
                out = ids;
            } else {
                out.retain(|v| ids.contains(v));
            }
        }
        Ok(Readable::Ids(out))
    }

    /// The ids of `entity` the subject may read, up to `most` and one more;
    /// whether it stopped there.
    async fn lookup(
        &self,
        entity: &str,
        kind: &str,
        p: SubjectReference,
        most: usize,
        c: Wire,
    ) -> Result<(Vec<Id>, bool), Failed> {
        // No limit: SpiceDB says a lookup with one may answer a resource
        // twice, so a short list could read as whole. It streams until this
        // has most and one distinct rows or the engine has no more; the
        // stream is dropped, which ends the call, on the way out.
        let mut stream = self
            .client
            .lookup_resources(LookupResourcesRequest {
                consistency: c.into(),
                resource_object_type: kind.into(),
                permission: self.perms["read"].clone(),
                subject: p.into(),
                ..Default::default()
            })
            .await?;
        let domain = self.names.get(entity).map(|v| v.domain).unwrap_or_default();
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        while let Some(v) = stream.next().await {
            let v = v?;
            if v.permissionship.as_known()
                != Some(LookupPermissionship::LOOKUP_PERMISSIONSHIP_HAS_PERMISSION)
            {
                // Conditional on a caveat this sent no context for.
                continue;
            }
            // Not an identifier, or one in a spelling a check never asks:
            // SpiceDB keeps an object id as the string it was given, so a
            // tuple under another spelling is another object to it.
            let Some(id) = paydirt::parse_id(&v.resource_object_id)
                .filter(|id| text(id) == v.resource_object_id)
            else {
                continue;
            };
            if !paydirt::has_domain(&id, domain) || id == super::none(domain) || !seen.insert(id) {
                continue;
            }
            ids.push(id);
            if ids.len() > most {
                return Ok((ids, true));
            }
        }
        Ok((ids, false))
    }
}

/// What a request that only reads is asked at under `reads`.
fn wire(reads: Consistency, token: Option<&Token>, f: &Frame) -> Wire {
    let full = Wire {
        requirement: Some(oneof::consistency::Requirement::FullyConsistent(true)),
        ..Default::default()
    };
    match reads {
        Consistency::FullyConsistent => full,
        Consistency::MinimizeLatency => Wire {
            requirement: Some(oneof::consistency::Requirement::MinimizeLatency(true)),
            ..Default::default()
        },
        Consistency::AtLeastAsFresh => match token.and_then(|t| t(f)) {
            Some(t) if !t.is_empty() => Wire {
                requirement: Some(oneof::consistency::Requirement::AtLeastAsFresh(Box::new(
                    ZedToken {
                        token: t,
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            },
            _ => full,
        },
    }
}

/// The entities `patterns` select, as the Guard selects them.
fn select(names: &Names, patterns: &[String]) -> Result<Vec<String>, String> {
    names
        .select(patterns)
        .map(|v| v.into_iter().collect())
        .map_err(|e| e.message)
}

impl Checker for Adapter {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(self.checked(q))
    }
    fn lister(&self) -> Option<&dyn Lister> {
        Some(self)
    }
}

impl Lister for Adapter {
    fn readable<'a>(&'a self, q: &'a Listing) -> BoxFuture<'a, Result<Readable, Failed>> {
        Box::pin(self.listed(q))
    }
}

#[cfg(test)]
mod tests;
