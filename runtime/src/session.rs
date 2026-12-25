use crate::{Call, Fault, Result, Scope, Store, Transaction};
use paydirt_model::Dialect;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A protobuf JSON row resolved for an authenticated principal by the host.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrincipalRow {
    pub entity: String,
    pub value: Value,
}

/// Established by the host's credential resolver before calling the application.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Frame {
    pub tenant: Vec<u8>,
    #[serde(default)]
    pub account: Option<Vec<u8>>,
    #[serde(default)]
    pub topics: crate::TopicGrants,
    #[serde(default)]
    pub actor: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<PrincipalRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_row: Option<PrincipalRow>,
    #[serde(default)]
    pub tenants: Option<Vec<Vec<u8>>>,
    #[serde(default)]
    pub sets: Option<Vec<Vec<u8>>>,
    #[serde(default)]
    pub caller: Option<Vec<u8>>,
    #[serde(default)]
    pub caller_tenant: Option<Vec<u8>>,
    #[serde(default)]
    pub presence: Option<String>,
    /// The app's own word about the token the call was made with
    /// (`TokenIntrospectResponse.scope`, payday's `Frame.TokenScope`): carried
    /// to the app's handlers and scope rules, and read by nothing here. Empty
    /// is a token that carries none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token_scope: String,
    #[serde(default)]
    pub trace: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counterpart: Option<Vec<u8>>,
    pub action: String,
    /// The call is a person's, made by a device acting for them: asked as the
    /// person alone (payday's `Frame.Delegated`). A represented call that is
    /// not delegated is asked as both parties, `caller` beside `actor`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delegated: bool,
    /// A caller with no credential, served a method the deployment made
    /// public ([Frame::nobody]). Said, not read off the frame's shape: a frame
    /// that names no tenant, account, actor or caller by mistake is refused
    /// as before, and is not taken for nobody.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nobody: bool,
    /// The methods the credential may call, `None` where it says none: what a
    /// cursor is bound to, and asked of nothing here. The transport has
    /// refused what they do not cover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub methods: Option<Vec<String>>,
}

impl Frame {
    /// The frame of a caller with no credential, served `action` because the
    /// deployment made it public: nobody, in no tenant, from `address`.
    pub fn nobody(action: String, address: Option<String>) -> Self {
        Self {
            tenant: Vec::new(),
            account: None,
            topics: Default::default(),
            actor: None,
            row: None,
            caller_row: None,
            tenants: None,
            sets: None,
            caller: None,
            caller_tenant: None,
            presence: None,
            token_scope: String::new(),
            trace: Vec::new(),
            address,
            counterpart: None,
            delegated: false,
            nobody: true,
            methods: None,
            action,
        }
    }
    /// Whether this is [Frame::nobody]'s. The store serves it only in its
    /// shape -- in no tenant, naming no account, actor or caller.
    pub fn is_nobody(&self) -> bool {
        self.nobody
    }
    /// Whether this is nobody's frame and in nobody's shape: what the store
    /// opens a transaction of nobody's for.
    pub(crate) fn nobody_shaped(&self) -> bool {
        self.nobody
            && self.tenant.is_empty()
            && self.account.is_none()
            && self.actor.is_none()
            && self.caller.is_none()
            && self.tenants.is_none()
            && self.sets.is_none()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Packet {
    Observe(crate::access::Observation),
    BufferObservation(crate::access::Observation),
    FlushAccess,
    BeginOrigin {
        id: String,
        frame: Frame,
        origin: Call,
        /// The call was decided by the relations before it was begun. Where a
        /// Guard is installed, only a call so decided is begun with its
        /// origin, and so only its input is checked here, after the Guard
        /// was asked about every row it names ([crate::relation::sendable]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        decided: bool,
    },
    SessionHolder {
        session: Option<String>,
        tenant: Vec<u8>,
        actor: Vec<u8>,
    },
    ResolveAccount {
        account: Vec<u8>,
        bound: Option<Vec<u8>>,
        selector: String,
    },
    Begin {
        id: String,
        frame: Frame,
    },
    /// The tenant of the row a write puts up (`add`, from the item an Add
    /// names, `index` its place in an AddMany) or writes (from its `ref`),
    /// read through the caller's wall: what the gate claims a file the write
    /// sets for. Outside any request's transaction, as the gate reads it.
    AssetTenant {
        frame: Frame,
        entity: String,
        add: bool,
        #[serde(default)]
        index: Option<usize>,
        request: Value,
        /// What the relations decided of the row it reads, met as a predicate
        /// of the read, as a call's verdict is: required where a Guard is
        /// installed ([crate::relation::sendable]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verdict: Option<crate::relation::Verdict>,
    },
    /// The tenant of `alias`, read outside any caller's wall, as payday's
    /// file handler resolves `@alias` with the app's ungated read: none for an
    /// alias of no tenant.
    TenantByAlias {
        alias: String,
    },
    /// The tenant of the holder `holder`, read outside any caller's wall: what
    /// a sign-in through an issuer that names a holder is served in. None for
    /// a holder who is not there.
    TenantOfHolder {
        holder: Vec<u8>,
    },
    /// A page of the files the rows refer to, read below the wall -- every
    /// tenant's rows, erased ones with them -- from where the last page's
    /// `next` says (none: the first page). payday's generated `AssetRefs`.
    AssetRefs {
        #[serde(default)]
        after: Option<Value>,
    },
    AccountCall {
        id: String,
        call: Call,
        reads: crate::AccountReads,
    },
    Call {
        id: String,
        call: Call,
    },
    /// A call the relations decided: [Packet::Call], or [Packet::AccountCall]
    /// with `reads`, whose every read meets `verdict` as a predicate.
    Decided {
        id: String,
        call: Call,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reads: Option<crate::AccountReads>,
        verdict: crate::relation::Verdict,
    },
    Concerning {
        id: String,
        tenant: Option<Vec<u8>>,
    },
    /// Why the writes of the request's transaction are made, from here on
    /// (payday's `audit.Because`): what the caller said, or what a layer says
    /// over it. None, or nothing once trimmed, takes it out.
    Because {
        id: String,
        reason: Option<String>,
    },
    Settle {
        id: String,
        commit: bool,
    },
    ObservedNames {
        observation: crate::access::Observation,
        named: crate::access::Subjects,
        refused: crate::access::Subjects,
        buffered: bool,
    },
    RefusedWrites {
        observation: crate::access::Observation,
        subjects: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
        buffered: bool,
    },
    Finish {
        id: String,
        commit: bool,
    },
}
impl Packet {
    /// The name of the packet's kind, as [crate::relation::sendable] lists it.
    pub fn kind(&self) -> &'static str {
        match self {
            Packet::Observe(_) => "Observe",
            Packet::BufferObservation(_) => "BufferObservation",
            Packet::FlushAccess => "FlushAccess",
            Packet::BeginOrigin { .. } => "BeginOrigin",
            Packet::SessionHolder { .. } => "SessionHolder",
            Packet::ResolveAccount { .. } => "ResolveAccount",
            Packet::Begin { .. } => "Begin",
            Packet::AssetTenant { .. } => "AssetTenant",
            Packet::TenantByAlias { .. } => "TenantByAlias",
            Packet::TenantOfHolder { .. } => "TenantOfHolder",
            Packet::AssetRefs { .. } => "AssetRefs",
            Packet::AccountCall { .. } => "AccountCall",
            Packet::Call { .. } => "Call",
            Packet::Decided { .. } => "Decided",
            Packet::Concerning { .. } => "Concerning",
            Packet::Because { .. } => "Because",
            Packet::Settle { .. } => "Settle",
            Packet::ObservedNames { .. } => "ObservedNames",
            Packet::RefusedWrites { .. } => "RefusedWrites",
            Packet::Finish { .. } => "Finish",
        }
    }
}
pub(crate) struct Session {
    written: crate::access::Subjects,
    operations: std::collections::BTreeSet<String>,
    origin: Option<Call>,
    pub seen: crate::seen::Seen,
    changes: Vec<paydirt::watch::Change>,
    /// The lines its writes put on the search queue.
    searched: Vec<paydirt::search::Stale>,
    pub id: String,
    pub frame: Frame,
    /// Why the call's writes are made, for every line of the trail they write.
    pub reason: Option<String>,
    pub failed: Option<Fault>,
}

impl Store {
    /// The server serializes transactions, including across its private Worker port.
    /// Only a session opened on this connection can issue operations or finish it.
    /// Handles `packet`, and says of a fault the RPC it was met in.
    pub fn handle(&mut self, packet: Packet) -> Result<Value> {
        if let Some(tap) = &self.tap {
            tap(&packet);
        }
        let method = match &packet {
            Packet::Begin { frame, .. } | Packet::BeginOrigin { frame, .. } => {
                Some(frame.action.clone())
            }
            _ => self.session.as_ref().map(|s| s.frame.action.clone()),
        };
        let result = match self.recover() {
            Ok(()) => self.handle_packet(packet),
            Err(f) => Err(f),
        };
        let result = self.note(result);
        match method {
            Some(method) => result.map_err(|f| f.within(&method)),
            None => result,
        }
    }
    /// [Store::handle] for a store that serves on after a panic, as the thread
    /// that owns it does. What panics fails the packet it was met in, and what
    /// it left half done is thrown away: a request's transaction is refused
    /// from there on and rolled back as it ends, and one that was the packet's
    /// own is rolled back here.
    pub fn serve(&mut self, packet: Packet) -> Result<Value> {
        // Read before, since the panic may take the session with it.
        let method = match &packet {
            Packet::Begin { frame, .. } | Packet::BeginOrigin { frame, .. } => {
                Some(frame.action.clone())
            }
            _ => self.session.as_ref().map(|s| s.frame.action.clone()),
        };
        let within = !matches!(
            packet,
            Packet::Begin { .. }
                | Packet::BeginOrigin { .. }
                | Packet::Settle { .. }
                | Packet::Finish { .. }
        );
        let run = std::panic::AssertUnwindSafe(|| self.handle(packet));
        let panic = match std::panic::catch_unwind(run) {
            Ok(result) => return result,
            Err(panic) => panic,
        };
        let what = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        let mut fault = Fault::internal(format!("panic: {what}"));
        if let Some(method) = method {
            fault = fault.within(&method);
        }
        match &mut self.session {
            Some(session) if within => session.failed = Some(fault.clone()),
            _ => {
                self.session = None;
                self.discard();
            }
        }
        Err(fault)
    }
    fn handle_packet(&mut self, packet: Packet) -> Result<Value> {
        match packet {
            Packet::Concerning { id, tenant } => {
                if tenant.as_ref().is_some_and(|v| !paydirt::has_domain(v, 1)) {
                    return Err(Fault::invalid("expected a tenant identifier"));
                }
                let session = self
                    .session
                    .as_mut()
                    .filter(|s| s.id == id)
                    .ok_or_else(|| Fault::denied("unknown request transaction"))?;
                session.frame.counterpart = tenant;
                Ok(Value::Null)
            }
            Packet::Because { id, reason } => {
                let reason = crate::audit_content::because(reason.as_deref().unwrap_or_default())?;
                let session = self
                    .session
                    .as_mut()
                    .filter(|s| s.id == id)
                    .ok_or_else(|| Fault::denied("unknown request transaction"))?;
                session.reason = reason;
                Ok(Value::Null)
            }
            Packet::Settle { id, commit } => {
                let groups = self
                    .session
                    .as_ref()
                    .filter(|s| s.id == id)
                    .ok_or_else(|| Fault::denied("unknown request transaction"))?
                    .written
                    .clone();
                let result = self.handle(Packet::Finish { id, commit });
                let refused = if !commit || result.is_err() {
                    groups
                } else {
                    Default::default()
                };
                Ok(match result {
                    Ok(receipt) => serde_json::json!({"receipt":receipt,"refused":refused}),
                    Err(fault) => serde_json::json!({"fault":fault,"refused":refused}),
                })
            }
            Packet::ObservedNames {
                observation,
                named,
                refused,
                buffered,
            } => self.observe_named(observation, buffered, refused, named),
            Packet::RefusedWrites {
                observation,
                subjects,
                buffered,
            } => self.observe_with_writes(observation, buffered, subjects),
            Packet::Observe(o) => self.observe(o, false),
            Packet::BufferObservation(o) => self.observe(o, true),
            Packet::FlushAccess => self.flush_access().map(|n| serde_json::json!(n)),
            Packet::SessionHolder {
                session,
                tenant,
                actor,
            } => {
                let entity = self
                    .policies
                    .iter()
                    .find(|(_, policy)| policy.entity["own"] == "OWN_HOLDER")
                    .map(|(name, _)| name.clone())
                    .ok_or_else(|| Fault::unsupported("application has no OWN_HOLDER schema"))?;
                let call = Call {
                    entity,
                    method: "$session_holder".into(),
                    request: serde_json::json!({"tenant":crate::value::encoded(&tenant),"actor":crate::value::encoded(&actor)}),
                };
                match session {
                    Some(id) => self.session_call(id, call, None, None),
                    None => self.call(&Scope::Tenant(tenant), call),
                }
            }
            Packet::ResolveAccount {
                account,
                bound,
                selector,
            } => self.transaction(&Scope::Internal, |tx| {
                tx.resolve_account(&account, bound.as_deref(), &selector)
            }),
            Packet::AssetTenant {
                frame,
                entity,
                add,
                index,
                request,
                verdict,
            } => {
                if frame.tenant.is_empty() {
                    return Err(Fault::denied("an account call writes no file"));
                }
                let scope = Scope::Granted {
                    tenants: frame
                        .tenants
                        .clone()
                        .unwrap_or_else(|| vec![frame.tenant.clone()]),
                    sets: frame.sets.clone(),
                };
                self.transaction_decided(&scope, verdict.as_ref(), |tx| {
                    tx.asset_tenant(&entity, add, index, &request)
                })
            }
            Packet::TenantByAlias { alias } => {
                self.transaction(&Scope::Internal, |tx| tx.tenant_by_alias(&alias))
            }
            Packet::TenantOfHolder { holder } => {
                self.transaction(&Scope::Internal, |tx| tx.tenant_of_holder(&holder))
            }
            Packet::AssetRefs { after } => {
                self.transaction(&Scope::Internal, |tx| tx.asset_refs(after.as_ref()))
            }
            Packet::BeginOrigin {
                id, frame, origin, ..
            } => {
                let result = self.handle(Packet::Begin {
                    id: id.clone(),
                    frame,
                })?;
                if matches!(origin.method.as_str(), "Add" | "AddMany")
                    && self.model.entity(&origin.entity).is_ok()
                {
                    let preflight = Call {
                        entity: origin.entity.clone(),
                        method: if origin.method == "Add" {
                            "$check_add"
                        } else {
                            "$check_add_many"
                        }
                        .into(),
                        request: origin.request.clone(),
                    };
                    if let Err(err) = self.session_call(id.clone(), preflight, None, None) {
                        self.handle(Packet::Finish { id, commit: false })?;
                        return Err(err);
                    }
                }
                self.session.as_mut().unwrap().origin = Some(origin);
                Ok(result)
            }
            Packet::Begin { id, frame } => {
                if self.session.is_some() {
                    return Err(Fault::aborted("another request owns this connection"));
                }
                if frame.nobody && !frame.nobody_shaped() {
                    return Err(Fault::unauthenticated("invalid request frame"));
                }
                let as_account = frame.tenant.is_empty()
                    && frame.account.as_ref().is_some_and(|a| {
                        a.len() == 16
                            && a.iter().any(|&b| b != 0)
                            && frame.actor.as_ref() == Some(a)
                    });
                if (!paydirt::has_domain(&frame.tenant, 1) && !as_account && !frame.nobody_shaped())
                    || id.is_empty()
                {
                    return Err(Fault::unauthenticated("invalid request frame"));
                }
                let db = self.db.driver()?;
                db.batch(if db.dialect() == Dialect::Sqlite {
                    "BEGIN IMMEDIATE"
                } else {
                    "BEGIN"
                })?;
                self.session = Some(Session {
                    origin: None,
                    written: Default::default(),
                    operations: Default::default(),
                    seen: Default::default(),
                    changes: Vec::new(),
                    searched: Vec::new(),
                    id,
                    frame,
                    reason: None,
                    failed: None,
                });
                Ok(Value::Null)
            }
            Packet::Call { id, call } => self.session_call(id, call, None, None),
            Packet::AccountCall { id, call, reads } => {
                self.session_call(id, call, Some(reads), None)
            }
            Packet::Decided {
                id,
                call,
                reads,
                verdict,
            } => self.session_call(id, call, reads, Some(verdict)),
            Packet::Finish { id, commit } => {
                if !self.session.as_ref().is_some_and(|s| s.id == id) {
                    return Err(Fault::denied("unknown request transaction"));
                }
                let mut session = self.session.take().expect("validated session");
                let db = self.db.driver()?;
                let failed = session.failed.take();
                let written: Vec<_> = session.written.values().flatten().cloned().collect();
                if commit && failed.is_none() {
                    let mut tx = Transaction {
                        scope_rules: self.scope_rules.as_deref().unwrap_or_default(),
                        pending_access: None,
                        admission: None,
                        origin: None,
                        seen: None,
                        changes: &mut session.changes,
                        outbox: false,
                        searched: None,
                        trail: self.trail.as_ref(),
                        resources: None,
                        topic_policy: None,
                        inputs: &self.inputs,
                        namer: &*self.namer,
                        db,
                        model: &self.model,
                        policies: &self.policies,
                        scope: &Scope::Internal,
                        frame: None,
                        failed: None,
                        ends: None,
                        reason: None,
                        decided: None,
                    };
                    let result = tx
                        .flush_written(&session.frame, std::mem::take(&mut session.written))
                        .and_then(|_| tx.db.batch("COMMIT"));
                    if let Err(err) = result {
                        tx.db.batch("ROLLBACK")?;
                        return Err(err);
                    }
                } else {
                    db.batch("ROLLBACK")?;
                }
                if !commit {
                    return Ok(Value::Null);
                }
                if let Some(err) = failed {
                    return Err(err);
                }
                let searched: Vec<_> = crate::search::noted(&session.searched)
                    .into_iter()
                    .map(|v| serde_json::json!({"type":v.of,"id":paydirt::format_id(&v.object),"at":v.at}))
                    .collect();
                if session.changes.is_empty() && searched.is_empty() {
                    return Ok(Value::Null);
                }
                let event = paydirt::watch::Event {
                    actor: session
                        .frame
                        .actor
                        .as_deref()
                        .and_then(paydirt::format_id)
                        .unwrap_or_default(),
                    tenant: paydirt::format_id(&session.frame.tenant).unwrap_or_default(),
                    method: session.frame.action,
                    changes: session.changes,
                };
                let mut receipt =
                    serde_json::to_value(event).map_err(|e| Fault::internal(e.to_string()))?;
                receipt["writtenSubjects"] = serde_json::json!(written);
                if !searched.is_empty() {
                    receipt["searched"] = serde_json::json!(searched);
                }
                Ok(receipt)
            }
        }
    }
    fn session_call(
        &mut self,
        id: String,
        call: Call,
        reads: Option<crate::AccountReads>,
        decided: Option<crate::relation::Verdict>,
    ) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .filter(|s| s.id == id)
            .ok_or_else(|| Fault::denied("unknown request transaction"))?;
        if let Some(e) = &session.failed {
            return Err(e.clone());
        }
        let call_method_children = call.method == "$event_children";
        let beginning = call.method == "$begin_event";
        let reference = match call.method.as_str() {
            "$begin_event" | "$event" => call.request["cause"].as_str(),
            "$event_facts" | "$event_children" | "$correct_fact" | "$correct_event" => {
                Some(call.request["event"].as_str().unwrap_or(""))
            }

            _ => None,
        };
        if reference.is_some_and(|key| !session.operations.contains(key)) {
            return Err(Fault::precondition(
                "operation belongs to another transaction",
            ));
        }
        let scope = if session.frame.is_nobody() {
            Scope::Nobody
        } else if let (true, Some(id)) = (session.frame.tenant.is_empty(), &session.frame.account) {
            Scope::Account {
                id: id.clone(),
                reads: reads.unwrap_or_default(),
            }
        } else {
            Scope::Granted {
                tenants: session
                    .frame
                    .tenants
                    .clone()
                    .unwrap_or_else(|| vec![session.frame.tenant.clone()]),
                sets: session.frame.sets.clone(),
            }
        };
        let driver = self.db.driver()?;
        // Each call runs under a savepoint of its own: one the store refuses
        // is undone alone, and the request's transaction goes on.
        driver.batch(&format!("SAVEPOINT {CALL}"))?;
        let before = Before {
            written: session.written.clone(),
            changes: session.changes.len(),
            searched: session.searched.len(),
        };
        let mut undecided;
        let db: &mut dyn crate::driver::Driver = if decided.as_ref().is_some_and(|d| d.invalid) {
            undecided = crate::driver::Undecided(driver);
            &mut undecided
        } else {
            driver
        };
        let mut tx = Transaction {
            scope_rules: self.scope_rules.as_deref().unwrap_or_default(),
            pending_access: Some(&mut session.written),
            admission: self.admission.as_ref(),
            origin: session.origin.clone(),
            seen: (!session.frame.tenant.is_empty()).then_some(&mut session.seen),
            changes: &mut session.changes,
            outbox: self.outbox,
            searched: self.search.then_some(&mut session.searched),
            trail: self.trail.as_ref(),
            resources: self.resources.as_ref(),
            topic_policy: self.topic_policy.as_deref(),
            inputs: &self.inputs,
            namer: &*self.namer,
            db,
            policies: &self.policies,
            model: &self.model,
            scope: &scope,
            frame: Some(&session.frame),
            failed: None,
            ends: None,
            reason: session.reason.clone(),
            decided: decided.as_ref(),
        };
        let result = if matches!(call.method.as_str(), "$check_add" | "$check_add_many")
            && !session.frame.tenant.is_empty()
        {
            match tx.model.entity(&call.entity).map_err(Fault::invalid) {
                Ok(e) => tx.check_add_input(e, &call.request, call.method == "$check_add_many"),
                Err(err) => Err(err),
            }
        } else if session.frame.tenant.is_empty() && !session.frame.is_nobody() {
            let declared = self.policies.get(&call.entity).is_some_and(|p| {
                p.entity["own"] == "OWN_HOLDER"
                    && p.methods.get("Memberships").unwrap_or(&Value::Null)["policy"]
                        .get("account")
                        .is_some()
            });
            let selected = session
                .frame
                .action
                .strip_prefix('/')
                .and_then(|s| s.rsplit_once("Service/"))
                .and_then(|(e, m)| self.policies.get(e)?.methods.get(m))
                .is_some_and(|m| m["policy"].get("account").is_some());
            let direct = self
                .policies
                .get(&call.entity)
                .and_then(|p| p.methods.get(&call.method))
                .is_some_and(|m| m["policy"].get("account").is_some());
            if !selected && !direct {
                Err(Fault::denied(
                    "account credential requires an account method",
                ))
            } else if self
                .policies
                .get(&call.entity)
                .is_some_and(|p| p.notification)
                && call.entity.ends_with(".NotificationAccount")
                && session
                    .frame
                    .action
                    .starts_with(&format!("/{}Service/", call.entity))
            {
                tx.notify(&call.entity, &call.method, &call.request)
            } else if declared
                && (session.frame.action.is_empty()
                    || session.frame.action == format!("/{}Service/Memberships", call.entity))
                && call.method == "Memberships"
            {
                let mut reader = Transaction {
                    scope_rules: tx.scope_rules,
                    pending_access: tx.pending_access.as_deref_mut(),
                    admission: None,
                    origin: None,
                    seen: None,
                    changes: tx.changes,
                    outbox: tx.outbox,
                    searched: tx.searched.as_deref_mut(),
                    trail: tx.trail,
                    resources: tx.resources,
                    topic_policy: tx.topic_policy,
                    inputs: tx.inputs,
                    namer: tx.namer,
                    db: tx.db,
                    model: tx.model,
                    policies: tx.policies,
                    scope: &Scope::Internal,
                    frame: tx.frame,
                    failed: None,
                    ends: None,
                    reason: tx.reason.clone(),
                    decided: tx.decided,
                };
                reader
                    .memberships(session.frame.account.as_ref().unwrap(), None, "", false)
                    .map(|rows| serde_json::json!({"items":rows}))
            } else if matches!(call.method.as_str(), "Get" | "List" | "$relation_names") {
                tx.call(call)
            } else {
                Err(Fault::denied(
                    "account method has no declared read of this entity",
                ))
            }
        } else {
            tx.call(call)
        };
        if beginning
            && let Ok(row) = &result
            && row["done"] != true
            && let Some(id) = row["id"].as_str()
        {
            session.operations.insert(id.into());
        }
        if call_method_children && let Ok(children) = &result {
            for child in children
                .as_array()
                .into_iter()
                .flatten()
                .filter(|r| r["done"] != true)
            {
                if let Some(id) = child["id"].as_str() {
                    session.operations.insert(id.to_owned());
                }
            }
        }
        let held = tx.failed.take();
        let admission = tx.ends.take();
        drop(tx);
        // What ends the request's transaction, rather than refusing this one
        // call: a fault that is no refusal, from the call or met inside it,
        // or a refusal that ends it all the same (an admission policy's).
        let ending = result
            .as_ref()
            .err()
            .into_iter()
            .chain(held.as_ref())
            .find(|f| !refuses_one_call(f))
            .cloned();
        let ends = admission
            .or(ending)
            .or_else(|| result.as_ref().ok().and(held));
        let db = match self.db.driver() {
            Ok(db) => db,
            Err(err) => {
                session.failed = Some(err.clone());
                return Err(err);
            }
        };
        if ends.is_some() {
            // Left as it is: the request's transaction is rolled back whole
            // when it finishes.
            session.failed = ends;
            return result;
        }
        if result.is_err() {
            // Refused: the call leaves nothing -- no row, no line of the
            // trail or the outbox, no tick of the watch clock, no search
            // line, no record of access -- and the rows read in it are read
            // again.
            let undone = db
                .batch(&format!("ROLLBACK TO SAVEPOINT {CALL}"))
                .and_then(|_| db.batch(&format!("RELEASE SAVEPOINT {CALL}")));
            if let Err(err) = undone {
                session.failed = Some(err.clone());
                return Err(err);
            }
            session.written = before.written;
            session.changes.truncate(before.changes);
            session.searched.truncate(before.searched);
            session.seen.clear();
            return result;
        }
        if let Err(err) = db.batch(&format!("RELEASE SAVEPOINT {CALL}")) {
            session.failed = Some(err.clone());
            return Err(err);
        }
        result
    }
}

/// The savepoint each call of a request's transaction runs under.
const CALL: &str = "paydirt_call";

/// What a request's session held before a call, put back when the store
/// refuses the call.
struct Before {
    written: crate::access::Subjects,
    changes: usize,
    searched: usize,
}

/// Whether `f` refuses the one call it answers -- the store answered it from
/// what it was asked or what it read, the way payday's sink refuses a call
/// inside a transaction it joined -- so that the call is undone alone and
/// the request's transaction goes on. Anything else ends that transaction:
/// a store that failed or could not be reached (`internal`, `unavailable`,
/// `unknown`, `data_loss`), a write that raced another transaction
/// (`aborted`, a serialization failure), a call out of time
/// (`deadline_exceeded`, `canceled`), and a call the relations sent to be
/// refused by validation that reached a row ([crate::relation::Verdict]'s
/// `invalid`, `internal`).
///
/// A key or a name already taken (`already_exists`) is a refusal here on
/// SQLite and PostgreSQL alike: the savepoint takes the unique violation's
/// abort on PostgreSQL with it, so an app's Add followed by a Get answers the
/// same on either. payday's PostgreSQL sink ends the transaction it joined
/// at a constraint violation instead.
fn refuses_one_call(f: &Fault) -> bool {
    matches!(
        f.code.as_str(),
        "invalid_argument"
            | "not_found"
            | "already_exists"
            | "permission_denied"
            | "failed_precondition"
            | "out_of_range"
            | "unauthenticated"
            | "unimplemented"
            | "resource_exhausted"
    )
}
