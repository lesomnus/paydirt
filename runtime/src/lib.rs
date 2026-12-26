//! Transactional entity storage for generated Payday applications.
mod account;
pub use account::{AccountReads, ReadFilter};
pub use tenancy::asset_first_hop;
pub mod access;
pub mod admission;
mod apply;
#[cfg(not(target_arch = "wasm32"))]
pub mod archive_files;
#[cfg(not(target_arch = "wasm32"))]
pub mod attestation;
pub mod audit_content;
pub mod auth;
mod crud;
pub mod domain;
pub mod header;
pub mod integrity;
#[cfg(not(target_arch = "wasm32"))]
pub mod rekor;
#[cfg(not(target_arch = "wasm32"))]
pub mod retention;
pub use paydirt_model;
mod driver;
pub mod entitle;
mod list;
#[cfg(not(target_arch = "wasm32"))]
pub mod manifest;
pub mod meter;
mod migrate;
pub mod naming;
pub mod notify;
pub mod outbox;
mod past;
pub mod past_expiry;
mod past_facts;
mod past_values;
#[cfg(not(target_arch = "wasm32"))]
mod ping;
pub mod relation;
mod relations;
pub mod resource;
pub mod search;
pub mod secrets;
mod seen;
mod session;
pub mod slug;
mod tenancy;
#[cfg(not(target_arch = "wasm32"))]
pub mod tenant_keys;
mod trail;
pub mod trail_page;
mod value;
mod watch;
pub use driver::Connection;
use driver::Driver;
#[cfg(feature = "assets-sql")]
pub use driver::files_connector;
pub use notify::TopicGrants;
use paydirt::refusal::{self, ConnectError, Reason};
use paydirt_model::Model;
#[cfg(not(target_arch = "wasm32"))]
pub use ping::Ping;
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use session::{Frame, Packet, PrincipalRow};
use std::collections::BTreeMap;

pub type Result<T> = std::result::Result<T, Fault>;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Violation {
    pub field: String,
    pub description: String,
}
impl Violation {
    pub fn new(field: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            description: description.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fault {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub violations: Vec<Violation>,
    /// Why, for a cause a caller has to tell from another of the same code
    /// ([refusal::Reason]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<Reason>,
    /// The words a caller is answered, when `message` is a cause that is the
    /// log's and not the caller's ([Fault::told]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    /// The RPC the fault was met in, for the log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
}
impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Fault {}
macro_rules! faults {($($f:ident=>$code:literal),*)=>{$(pub fn $f(msg:impl Into<String>)->Self{Self{code:$code.into(),message:msg.into(),field:None,violations:Vec::new(),reason:None,answer:None,method:None}})*};}
impl Fault {
    faults!(unavailable=>"unavailable",deadline=>"deadline_exceeded",exhausted=>"resource_exhausted",invalid=>"invalid_argument", conflict=>"already_exists",precondition=>"failed_precondition",aborted=>"aborted",internal=>"internal",unsupported=>"unimplemented",denied=>"permission_denied",unauthenticated=>"unauthenticated");
    pub fn field(name: &str, message: &str) -> Self {
        Self {
            code: "invalid_argument".into(),
            message: message.into(),
            field: Some(name.into()),
            violations: Vec::new(),
            reason: None,
            answer: None,
            method: None,
        }
    }
    pub fn validation(violations: impl IntoIterator<Item = Violation>) -> Self {
        let violations: Vec<_> = violations.into_iter().collect();
        if violations.is_empty() {
            return Self::internal("a request was refused and nothing said why");
        }
        let message = violations
            .iter()
            .map(|v| {
                if v.field.is_empty() {
                    v.description.clone()
                } else {
                    format!("{}: {}", v.field, v.description)
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        Self {
            code: "invalid_argument".into(),
            message,
            field: None,
            violations,
            reason: None,
            answer: None,
            method: None,
        }
    }
    pub fn at(self, parent: &str) -> Self {
        if self.code != "invalid_argument" && self.code != "unknown" {
            return self;
        }
        let mut violations = self.violations;
        if violations.is_empty() {
            violations.push(Violation::new(self.field.unwrap_or_default(), self.message))
        }
        for v in &mut violations {
            if !parent.is_empty() {
                v.field = if v.field.is_empty() {
                    parent.to_owned()
                } else if v.field.starts_with('[') {
                    format!("{parent}{}", v.field)
                } else {
                    format!("{parent}.{}", v.field)
                };
            }
        }
        Self {
            reason: self.reason,
            ..Self::validation(violations)
        }
    }
    /// A refusal for `reason`, in its code (payday's `pderr.Refusef`).
    pub fn refused(reason: Reason, message: impl Into<String>) -> Self {
        Self {
            code: reason.code().as_str().into(),
            message: message.into(),
            reason: Some(reason),
            field: None,
            violations: Vec::new(),
            answer: None,
            method: None,
        }
    }
    /// A Patch's or an Apply's test of the row that did not hold.
    pub(crate) fn patch_test() -> Self {
        Self::refused(Reason::PatchTestFailed, "a test in the patch did not hold")
    }
    /// The Connect error a caller is answered with: what it is told of this
    /// fault ([Fault::told]), and the fields and the reason beside it.
    pub fn into_connect(self) -> ConnectError {
        let f = self.told();
        // A code told is one of Connect's ([Fault::told]).
        let code = f.code.parse().unwrap_or(refusal::ErrorCode::Internal);
        let mut err = ConnectError::new(code, f.message.as_str());
        if code == refusal::ErrorCode::InvalidArgument {
            if !f.violations.is_empty() {
                let vs = f.violations.iter();
                err = refusal::violating(vs.map(|v| (&*v.field, &*v.description)), err);
            } else if let Some(field) = &f.field {
                err = refusal::violating([(&**field, &*f.message)], err);
            }
        }
        match f.reason {
            Some(reason) => refusal::because(reason, err),
            None => err,
        }
    }
    /// NotFound for a row of `entity` (`app.Robot`) the call names and the
    /// caller cannot reach: `Robot not found`, whether nobody has it, it is
    /// behind the wall, or its name goes through a row behind the wall.
    pub fn no_row(entity: &str) -> Self {
        let short = entity.rsplit('.').next().unwrap_or(entity);
        Self {
            message: format!("{short} not found"),
            ..Self::missing()
        }
    }
    pub fn missing() -> Self {
        Self {
            code: "not_found".into(),
            message: "row not found".into(),
            field: None,
            violations: Vec::new(),
            reason: None,
            answer: None,
            method: None,
        }
    }
    /// A fault whose words are `words` for the caller, and whose message is
    /// its cause, for the log.
    pub fn answered(mut self, words: impl Into<String>) -> Self {
        self.answer = Some(words.into());
        self
    }
    /// The fault as `method` met it, if nothing has said where it was met.
    pub fn within(mut self, method: &str) -> Self {
        if self.method.is_none() && !method.is_empty() {
            self.method = Some(method.into());
        }
        self
    }
    /// What a caller is told of this fault. A fault in a code a caller acts
    /// on is told as it is. One whose words are not the caller's -- an
    /// internal failure, a store that could not be reached, a code nobody
    /// declared -- is said on the log, one line with the method and the
    /// cause, and told in words of the server's own.
    pub fn told(self) -> Self {
        const TOLD: [&str; 12] = [
            "unavailable",
            "deadline_exceeded",
            "resource_exhausted",
            "invalid_argument",
            "already_exists",
            "failed_precondition",
            "aborted",
            "not_found",
            "permission_denied",
            "unauthenticated",
            "unimplemented",
            "canceled",
        ];
        if self.answer.is_none() && TOLD.contains(&self.code.as_str()) {
            return self;
        }
        let code = if TOLD.contains(&self.code.as_str()) {
            self.code.clone()
        } else {
            "internal".to_owned()
        };
        paydirt::log::say(&format!(
            "level=ERROR msg=\"answered a failure in words of its own\" method={} code={} cause={:?}",
            self.method.as_deref().unwrap_or("-"),
            self.code,
            self.message
        ));
        let words = self.answer.unwrap_or_else(|| FAILED.to_owned());
        Fault {
            code,
            message: words,
            field: None,
            violations: Vec::new(),
            reason: None,
            answer: None,
            method: self.method,
        }
    }
}
/// What a caller is told of a failure that is the server's: the cause is on
/// its log.
pub const FAILED: &str = "the server failed to answer this; it is on its log";
/// What a caller with no credential is told of anything but a read of a type
/// in no tenant: payday's words for a call with no frame.
pub const NOBODY: &str = "who is asking?";
/// What a caller is told when the store could not be reached.
pub const UNREACHABLE: &str = "the server could not reach what it stores in; try again";
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Scope {
    Internal,
    Tenant(Vec<u8>),
    Account {
        id: Vec<u8>,
        reads: AccountReads,
    },
    Granted {
        tenants: Vec<Vec<u8>>,
        sets: Option<Vec<Vec<u8>>>,
    },
    /// A caller with no credential, served a public method ([Frame::nobody]):
    /// in no tenant, so it reads the rows of a type in none and nothing
    /// else, and writes nothing. A type behind the wall has no tenant to
    /// narrow such a read by, and refuses it `unauthenticated`, as payday's
    /// wall refuses a call with no frame.
    ///
    /// Which methods are public is the transport's to know, not the store's:
    /// the app's `authorize` makes this scope only for a method its public
    /// set names, and refuses the rest before the store is reached. What the
    /// store holds nobody to is the least scope there is -- a read of a type
    /// in no tenant -- whatever method opened it, so a public RPC of the
    /// app's own that reads another type inside its call reads it as nobody,
    /// as payday's generated layers serve a frameless in-process read of a
    /// type in no tenant.
    Nobody,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Call {
    pub entity: String,
    pub method: String,
    pub request: Value,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Policy {
    #[serde(default)]
    pub notification: bool,
    #[serde(default)]
    pub application: Value,
    #[serde(default)]
    pub entity: Value,
    #[serde(default)]
    pub fields: BTreeMap<String, Value>,
    #[serde(default)]
    pub methods: BTreeMap<String, Value>,
    /// The fields that hold a file (`payday.Asset`), which the gate claims as a
    /// write sets them: each `{name, json, number, immutable}`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assets: Vec<Value>,
    /// The fields that hold a file the app's own layer claims and stamps: no
    /// request writes them, and a row refers to their files all the same.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stamped_assets: Vec<String>,
    /// What each of the fields above holds, by name, where it holds files --
    /// a message, a list or a map of them -- rather than being one.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub holds: BTreeMap<String, paydirt::asset::Shape>,
}
pub type Policies = BTreeMap<String, Policy>;
/// Time and identity sources shared by all writes in a store, including nested writes.
pub struct Inputs {
    clock: Box<dyn Fn() -> chrono::DateTime<chrono::Utc> + Send + Sync>,
    mint: Box<dyn Fn(u8) -> [u8; 16] + Send + Sync>,
}
impl Inputs {
    pub fn new(
        clock: impl Fn() -> chrono::DateTime<chrono::Utc> + Send + Sync + 'static,
        mint: impl Fn(u8) -> [u8; 16] + Send + Sync + 'static,
    ) -> Self {
        Self {
            clock: Box::new(clock),
            mint: Box::new(mint),
        }
    }
    fn stamp(&self) -> Value {
        serde_json::json!((self.clock)().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
    }
}
impl Default for Inputs {
    fn default() -> Self {
        Self::new(chrono::Utc::now, paydirt::mint)
    }
}
/// A host hook can narrow an entity's existing visibility with typed equality predicates.
pub type ScopeRule =
    std::sync::Arc<dyn Fn(&str, Option<&Frame>) -> Result<Vec<(String, Value)>> + Send + Sync>;
/// The most items one AddMany adds.
pub const MOST_ITEMS: usize = 1000;
/// The most filters one List or Watch is given.
pub const MOST_FILTERS: usize = 32;
/// What is shown every packet a store is handed, before it is handled.
pub type Tap = std::sync::Arc<dyn Fn(&Packet) + Send + Sync>;
pub struct Store {
    tap: Option<Tap>,
    scope_rules: Option<Vec<ScopeRule>>,
    pending_reads: Vec<Value>,
    trail: Option<audit_content::Recorder>,
    resources: Option<resource::Recorder>,
    topic_policy: Option<Box<dyn notify::Policy>>,
    inputs: Inputs,
    admission: Option<admission::Rules>,
    outbox: bool,
    search: bool,
    committed: Option<paydirt::watch::Event>,
    namer: Box<dyn naming::Namer>,
    db: Connection,
    /// Where `db` was opened, to open it again once it is lost.
    url: String,
    /// The connection was found lost; the next transaction opens another.
    lost: bool,
    session: Option<session::Session>,
    model: Model,
    policies: Policies,
}
impl Store {
    /// Opens the database `url` names, and brings it into shape. A PostgreSQL
    /// this process has not reached yet and that does not answer is waited for
    /// for up to ten seconds, on this thread, each attempt on the log
    /// ([paydirt::reach]).
    pub fn open(url: &str, model_json: &str, policy_json: &str) -> Result<Self> {
        let model = Model::parse(model_json.as_bytes()).map_err(Fault::invalid)?;
        let policies: Policies =
            serde_json::from_str(policy_json).map_err(|e| Fault::invalid(e.to_string()))?;
        let mut db = Connection::first(url)?;
        db.transaction(|tx| {
            migrate::install(tx, &model, &policies)?;
            if policies.values().any(|p| p.notification) {
                notify::install(tx)?;
            }
            watch::install(tx)
        })?;
        Ok(Self {
            trail: None,
            resources: None,
            topic_policy: None,
            admission: None,
            inputs: Inputs::default(),
            namer: Box::new(naming::names),
            outbox: true,
            search: false,
            committed: None,
            db,
            url: url.to_owned(),
            lost: false,
            session: None,
            pending_reads: vec![],
            scope_rules: None,
            tap: None,
            model,
            policies,
        })
    }
    /// Shows `tap` every packet this store is handed, as it is handed it: what
    /// a test says a call cost the store by. The store's statements follow from
    /// the packets and the rows alone.
    pub fn with_tap(mut self, tap: Tap) -> Self {
        self.tap = Some(tap);
        self
    }
    pub fn with_scopes(mut self, rules: Vec<ScopeRule>) -> Result<Self> {
        if self.scope_rules.is_some() {
            return Err(Fault::invalid(
                "provide all scope rules together in with_scopes",
            ));
        }
        self.scope_rules = Some(rules);
        Ok(self)
    }
    pub fn with_inputs(mut self, inputs: Inputs) -> Self {
        self.inputs = inputs;
        self
    }
    pub fn with_outbox(mut self, enabled: bool) -> Self {
        self.outbox = enabled;
        self
    }
    pub fn take_committed(&mut self) -> Option<paydirt::watch::Event> {
        self.committed.take()
    }
    pub fn has_admission(&self) -> bool {
        self.admission.is_some()
    }
    pub fn with_admission(
        mut self,
        schema: &str,
        options: admission::Options,
        policy: impl Fn(admission::Decision) -> Result<()> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.admission = Some(admission::Rules::new(
            schema,
            &self.policies,
            options,
            std::sync::Arc::new(policy),
        )?);
        Ok(self)
    }
    pub fn with_namer(mut self, namer: impl naming::Namer + 'static) -> Self {
        self.namer = Box::new(namer);
        self
    }

    /// Host-only operations used by the application executable and sandbox bootstrap.
    pub fn operator(&mut self, call: Call) -> Result<Value> {
        let p = self.policies.get(&call.entity);
        if p.is_some_and(|p| p.entity["own"] == "OWN_TENANT") && call.method == "Measure" {
            let tenant = value::bytes(&call.request["id"])?;
            return serde_json::to_value(self.measure(&tenant)?)
                .map_err(|e| Fault::internal(e.to_string()));
        }
        if p.is_some_and(|p| p.entity["own"] == "OWN_ENTITLEMENT") {
            match call.method.as_str() {
                "Follow" => {
                    let events = call.request["events"]
                        .as_array()
                        .ok_or_else(|| Fault::invalid("grant events required"))?;
                    let mut pages = call.request["pages"].as_array().into_iter().flatten();
                    self.follow_grants(events.iter().cloned().map(Ok), |_| {
                        pages
                            .next()
                            .cloned()
                            .ok_or_else(|| Fault::precondition("incomplete grant list"))
                    })?;
                    return Ok(Value::Null);
                }
                "Sync" => {
                    let tenant = call.request.get("tenantId").map(value::bytes).transpose()?;
                    let mut pages = call.request["pages"].as_array().into_iter().flatten();
                    let report = self.reconcile_grants(tenant.as_deref(), |_| {
                        pages
                            .next()
                            .cloned()
                            .ok_or_else(|| Fault::precondition("incomplete grant list"))
                    })?;
                    return serde_json::to_value(report)
                        .map_err(|e| Fault::internal(e.to_string()));
                }
                _ => {}
            }
        }
        if self.trail.is_some()
            && p.is_some_and(|p| !p.notification && p.methods.contains_key(&call.method))
        {
            let frame =
                entitle::deployment(vec![], &format!("/{}Service/{}", call.entity, call.method));
            self.operator_framed(call, frame)
        } else {
            self.call(&Scope::Internal, call)
        }
    }
    pub fn seed(&mut self, rows: Vec<(String, Value)>) -> Result<()> {
        self.transaction(&Scope::Internal, |tx| {
            for (name, row) in rows {
                if tx.policies.get(&name).is_some_and(|p| p.past_write("Add")) {
                    return Err(Fault::denied("a past is written by the past package"));
                }
                let e = tx.model.entity(&name).map_err(Fault::invalid)?;
                let key = &e.key().map_err(Fault::invalid)?.json;
                let id = row
                    .get(key)
                    .ok_or_else(|| Fault::invalid("seed requires a stable key"))?;
                match tx.lookup(e, &serde_json::json!({key:id}), true) {
                    Ok(_) => {}
                    Err(f) if f.code == "not_found" => {
                        tx.insert(e, &row)?;
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        })
    }
    pub fn call(&mut self, scope: &Scope, call: Call) -> Result<Value> {
        self.transaction(scope, |tx| tx.call(call))
    }
    pub fn transaction<T>(
        &mut self,
        scope: &Scope,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.transaction_as(scope, None, f)
    }
    fn transaction_as<T>(
        &mut self,
        scope: &Scope,
        frame: Option<&Frame>,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.recover()?;
        let result = self.transaction_once(scope, frame, None, f);
        self.note(result)
    }
    /// [Store::transaction], every read of it met with what the relations
    /// `decided`: a verdict marked invalid reaches no row.
    pub(crate) fn transaction_decided<T>(
        &mut self,
        scope: &Scope,
        decided: Option<&relation::Verdict>,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.recover()?;
        let result = self.transaction_once(scope, None, decided, f);
        self.note(result)
    }
    /// Opens the connection again if it was found lost, when no request
    /// holds it. The store that could not be reached is told as one.
    pub(crate) fn recover(&mut self) -> Result<()> {
        if self.lost && self.session.is_none() {
            self.db = Connection::open(&self.url)?;
            self.lost = false;
        }
        Ok(())
    }
    /// Throws away what a panic left of a transaction. A connection that does
    /// not take another one is opened again by the next.
    pub(crate) fn discard(&mut self) {
        self.committed = None;
        if !self.db.discard() {
            self.lost = true;
        }
    }
    /// Notes a fault that says the connection is lost.
    pub(crate) fn note<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(f) = &result
            && f.answer.as_deref() == Some(UNREACHABLE)
        {
            self.lost = true;
        }
        result
    }
    fn transaction_once<T>(
        &mut self,
        scope: &Scope,
        frame: Option<&Frame>,
        decided: Option<&relation::Verdict>,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        if self.session.is_some() {
            return Err(Fault::aborted("another request owns this connection"));
        }
        let (model, policies) = (&self.model, &self.policies);
        let mut changes = Vec::new();
        self.committed = None;
        let mut written = access::Subjects::new();
        let mut searched = Vec::new();
        let result = self.db.transaction(|db| {
            let mut undecided;
            let db: &mut dyn Driver = if decided.is_some_and(|d| d.invalid) {
                undecided = driver::Undecided(db);
                &mut undecided
            } else {
                db
            };
            let mut seen = seen::Seen::default();
            let mut tx = Transaction {
                scope_rules: self.scope_rules.as_deref().unwrap_or_default(),
                pending_access: frame.map(|_| &mut written),
                admission: self.admission.as_ref(),
                origin: None,
                seen: Some(&mut seen),
                changes: &mut changes,
                outbox: self.outbox,
                searched: self.search.then_some(&mut searched),
                trail: self.trail.as_ref(),
                resources: self.resources.as_ref(),
                topic_policy: self.topic_policy.as_deref(),
                inputs: &self.inputs,
                namer: &*self.namer,
                db,
                model,
                policies,
                scope,
                frame,
                failed: None,
                ends: None,
                reason: None,
                decided,
            };
            let result = f(&mut tx);
            if let Some(err) = tx.failed {
                return Err(err);
            }
            let result = result?;
            if let Some(frame) = frame {
                let groups = tx
                    .pending_access
                    .take()
                    .map(std::mem::take)
                    .unwrap_or_default();
                tx.frame = None;
                tx.flush_written(frame, groups)?;
            }
            Ok(result)
        })?;
        if !changes.is_empty() {
            self.committed = Some(paydirt::watch::Event {
                changes,
                ..Default::default()
            });
        }
        Ok(result)
    }
}
pub struct Transaction<'a> {
    scope_rules: &'a [ScopeRule],
    pending_access: Option<&'a mut access::Subjects>,
    trail: Option<&'a audit_content::Recorder>,
    resources: Option<&'a resource::Recorder>,
    topic_policy: Option<&'a dyn notify::Policy>,
    admission: Option<&'a admission::Rules>,
    origin: Option<Call>,
    seen: Option<&'a mut seen::Seen>,
    changes: &'a mut Vec<paydirt::watch::Change>,
    outbox: bool,
    /// The lines this transaction put on the search queue, when the
    /// deployment has an engine; none when it has none.
    searched: Option<&'a mut Vec<paydirt::search::Stale>>,
    inputs: &'a Inputs,
    namer: &'a dyn naming::Namer,
    db: &'a mut dyn Driver,
    model: &'a Model,
    policies: &'a Policies,
    scope: &'a Scope,
    frame: Option<&'a Frame>,
    failed: Option<Fault>,
    /// A refusal met in a call that ends the request's transaction all the
    /// same: an admission policy's, which payday's guard on a transaction a
    /// server joined keeps refused whatever joins it after
    /// (`TestAdmissionOuterRequestAndJoinedRefusal`). Only a transaction
    /// that carries the admission rules can meet one: a session's call
    /// ([Store::handle]) and a transaction of its own ([Store::call]). Every
    /// second `Transaction` built over the same driver -- the Memberships
    /// reader and the commit's in `session.rs`, `trail.rs`, `notify.rs`,
    /// `entitle.rs` -- carries `admission: None`, so none has an `ends` to
    /// hand on.
    ends: Option<Fault>,
    /// Why this transaction's writes are made: on every line of the trail it writes.
    reason: Option<String>,
    /// What the relations decided this call may match, met in every wall
    /// ([relation::Verdict]); none for a call no Guard decided.
    decided: Option<&'a relation::Verdict>,
}
impl Policy {
    fn past_write(&self, method: &str) -> bool {
        matches!(self.entity["own"].as_str(), Some("OWN_EVENT" | "OWN_FACT"))
            && matches!(method, "Add" | "AddMany" | "Patch" | "Apply" | "Erase")
    }
    fn deployment_method(&self, method: &str) -> bool {
        match self.entity["own"].as_str() {
            Some("OWN_TENANT") => matches!(method, "Add" | "AddMany" | "Erase"),
            Some("OWN_AUDIT" | "OWN_ACCESS" | "OWN_EVENT" | "OWN_FACT") => {
                matches!(method, "Add" | "AddMany" | "Patch" | "Apply" | "Erase")
            }
            _ => false,
        }
    }
}
impl Transaction<'_> {
    pub fn call(&mut self, call: Call) -> Result<Value> {
        if self
            .policies
            .get(&call.entity)
            .is_some_and(|p| p.past_write(&call.method))
        {
            let fault = Fault::denied("a past is written by the past package");
            self.failed = Some(fault.clone());
            return Err(fault);
        }
        if !matches!(self.scope, Scope::Internal)
            && self
                .policies
                .get(&call.entity)
                .is_some_and(|p| p.deployment_method(&call.method))
        {
            let err = Fault::unsupported("the deployment owns this operation");
            self.failed = Some(err.clone());
            return Err(err);
        }
        if self.frame.is_some_and(|frame| frame.caller.is_some())
            && self
                .policies
                .get(&call.entity)
                .and_then(|p| p.methods.get(&call.method))
                .is_some_and(|m| m["policy"].get("direct").is_some())
        {
            self.failed = Some(Fault::denied("direct credential required"));
            return Err(Fault::denied("direct credential required"));
        }
        if matches!(self.scope, Scope::Account { .. })
            && !matches!(call.method.as_str(), "Get" | "List" | "$relation_names")
        {
            return Err(Fault::denied("account read scopes permit Get and List"));
        }
        if matches!(self.scope, Scope::Nobody)
            && !matches!(
                call.method.as_str(),
                "Get" | "List" | "$resource_visible" | "$search_narrowing"
            )
        {
            return Err(Fault::unauthenticated(NOBODY));
        }
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        let implicit = self.admission.is_some() && self.origin.is_none();
        if implicit && self.frame.is_some() && matches!(call.method.as_str(), "Add" | "AddMany") {
            let e = self.model.entity(&call.entity).map_err(Fault::invalid)?;
            let many = call.method == "AddMany";
            let items = if many {
                call.request["items"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_default()
            } else {
                std::slice::from_ref(&call.request)
            };
            for (i, item) in items.iter().enumerate() {
                if let Err(err) = self.check_stamps(e, item) {
                    let err = Self::item_error(err, i, many);
                    self.failed = Some(err.clone());
                    return Err(err);
                }
            }
        }
        if implicit {
            self.origin = Some(call.clone());
        }
        let result = if self
            .policies
            .get(&call.entity)
            .is_some_and(|p| p.notification)
        {
            self.notify(&call.entity, &call.method, &call.request)
        } else {
            self.model
                .entity(&call.entity)
                .map_err(Fault::invalid)
                .and_then(|entity| self.dispatch(entity, &call.method, &call.request))
        };
        if implicit {
            self.origin = None;
        }
        if let Err(err) = &result {
            self.failed = Some(err.clone());
        }
        result
    }
}

#[cfg(all(test, any(feature = "sqlite", feature = "postgres")))]
mod session_test;

#[cfg(all(feature = "resource-cel", not(target_arch = "wasm32")))]
pub mod resource_filter;
