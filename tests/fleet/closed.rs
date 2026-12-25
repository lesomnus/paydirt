#![cfg(feature = "client")]
//! payday's cases of a write the schema does not serve to callers: a verb
//! `closed` names (`closed_test.go`), and every write of an entity in no
//! tenant until `global: {writes: {}}` opens them (`global_test.go`). Each is
//! asked as the sandbox's `dev` door serves it, with Patch and Apply open.
use base64::{Engine as _, engine::general_purpose::{STANDARD, STANDARD_NO_PAD}};
use connectrpc::RequestContext;
use fleet::{
    storage::{FleetCalls, Next, StintCalls},
    transport::{Database, Guard, MODEL, POLICIES},
};
use paydirt_store::{Call, Scope};
use serde_json::{Value, json};
use std::collections::BTreeSet;

const MEMBER: &str = "Bearer member";
const OTHER: &str = "Bearer other";
/// An account that is a holder of the member's tenant and of no other.
const ACCOUNT: &str = "Bearer account";
const WRITES: [&str; 5] = ["Add", "AddMany", "Patch", "Apply", "Erase"];

fn key(id: [u8; 16]) -> Value {
    json!({"id": STANDARD.encode(id)})
}

struct Deployment {
    fixture: paydirt_test::Fixture,
    db: Database,
    tenant: [u8; 16],
}

/// The fleet with two tenants, a member of each, and the policy `methods` of
/// both when there is one.
fn deployment(methods: Option<&[&str]>) -> Deployment {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let (tenant, other) = (paydirt_test::id(1, 360), paydirt_test::id(1, 361));
    for (id, alias) in [(tenant, "acme"), (other, "other")] {
        store
            .seed(vec![("app.Tenant".into(), json!({"id":STANDARD.encode(id),"alias":alias}))])
            .unwrap();
    }
    let account = paydirt_test::id(40, 368);
    store
        .seed(vec![(
            "app.Holder".into(),
            json!({"id":STANDARD.encode(paydirt_test::id(2, 369)),"alias":"person","tenant":key(tenant),"account":STANDARD.encode(account)}),
        )])
        .unwrap();
    let who = |t: [u8; 16], n, name| json!({"tenant":hex::encode(t),"actor":hex::encode(paydirt_test::id(2, n)),"name":name});
    let principals = json!({
        "member":who(tenant, 362, "@acme/admin"),
        "other":who(other, 363, "@other/admin"),
        "account":{"account":paydirt::format_id(&account).unwrap()},
    });
    let mut db = Database::from_store(store, &principals.to_string())
        .unwrap()
        .allow_general_writes(true);
    if let Some(methods) = methods {
        let rules = serde_json::from_value(json!({
            "roles":{"@acme/all":{"methods":methods},"@other/all":{"methods":methods}},
            "bindings":[
                {"role":"@acme/all","holder":"@acme/admin"},
                {"role":"@other/all","holder":"@other/admin"},
            ],
        }))
        .unwrap();
        db = db.with_policy(paydirt::rbac::Policy::new(paydirt::rbac::Snapshot::new(rules).unwrap()));
    }
    Deployment { fixture, db, tenant }
}

impl Deployment {
    /// `path` called over Connect as `who`, or with no credential.
    async fn call(&self, who: &str, path: &str, request: &Value) -> (http::StatusCode, Value) {
        let mut headers = vec![("content-type", "application/json"), ("connect-protocol-version", "1")];
        if !who.is_empty() {
            headers.push(("authorization", who));
        }
        let router = fleet::router(self.db.clone(), "closed".into());
        let (status, body) =
            paydirt_test::raw(router, path, &headers, serde_json::to_vec(request).unwrap()).await;
        (status, serde_json::from_slice(&body).unwrap())
    }

    async fn served(&self, who: &str, path: &str, request: &Value) -> Value {
        let (status, body) = self.call(who, path, request).await;
        assert!(status.is_success(), "{path}: {body}");
        body
    }

    /// Fails unless `path` is refused with `code` and `message`, and wrote
    /// nothing.
    async fn refused(&self, who: &str, path: &str, request: &Value, code: &str, message: &str) {
        let before = self.fixture.rows();
        let (_, body) = self.call(who, path, request).await;
        assert_eq!((&body["code"], &body["message"]), (&json!(code), &json!(message)), "{path} as {who:?}");
        assert_eq!(self.fixture.rows(), before, "{path} as {who:?} wrote");
        // And why, for a page that reads no sentence.
        let why: Vec<_> = body["details"].as_array().into_iter().flatten().map(|d| {
            let value = STANDARD_NO_PAD.decode(d["value"].as_str().unwrap().trim_end_matches('=')).unwrap();
            (d["type"].as_str().unwrap().to_owned(), String::from_utf8_lossy(&value).contains("METHOD_CLOSED"))
        }).collect();
        let closed = message.contains("how the servers write");
        assert_eq!(why, if closed { vec![("google.rpc.ErrorInfo".into(), true)] } else { vec![] }, "{path}: {body}");
    }

    /// `method` of `entity` called beneath the servers.
    fn under(&self, entity: &str, method: &str, request: Value) -> Value {
        self.fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .call(&Scope::Tenant(self.tenant.to_vec()), Call { entity: entity.into(), method: method.into(), request })
            .unwrap_or_else(|e| panic!("{entity}.{method}: {e:?}"))
    }

    /// What a layer of the app's own is handed, in a call of `rpc` the member
    /// made: the servers beneath the gate, and the call's context and
    /// transaction.
    async fn beneath(&self, rpc: &str) -> (Next, RequestContext, Guard) {
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", http::HeaderValue::from_static(MEMBER));
        let ctx = RequestContext::new(headers);
        let mut ctx = self.db.authorize(ctx, "app.Robot", rpc, false, false, false).await.unwrap();
        let guard = self.db.begin(&mut ctx).await.unwrap().unwrap();
        (Next(self.db.clone()), ctx, guard)
    }
}

/// Each generated write of `service`, of the row `reference` names where it is
/// of one, with the erase last.
fn writes(service: &str, reference: &Value, alias: &str) -> Vec<(String, Value)> {
    let set = json!({"delta":{"entries":[{
        "targets":{"selectors":[{"key":{"field":{"name":"alias"}}}]},
        "assign":{"value":{"s":format!("{alias}-applied")}},
    }]}});
    [
        ("Add", json!({"alias":alias})),
        ("AddMany", json!({"items":[{"alias":format!("{alias}-many")}]})),
        ("Patch", json!({"ref":reference,"alias":format!("{alias}-moved")})),
        ("Apply", json!({"ref":reference,"patch":set})),
        ("Erase", reference.clone()),
    ]
    .map(|(verb, request)| (format!("/{service}/{verb}"), request))
    .into()
}

/// The app's own binary with `args`: whether it succeeded, what it printed
/// and what it said.
async fn command(args: &'static [&'static str], url: String) -> (bool, String, String) {
    tokio::task::spawn_blocking(move || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_fleet"))
            .args(args)
            .env("PAYDIRT_URL", url)
            .env("PAYDIRT_TOKEN", "member")
            .output()
            .unwrap();
        let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
        (out.status.success(), text(out.stdout), text(out.stderr))
    })
    .await
    .unwrap()
}

/// TestAWriteTheSchemaClosesIsTheAppsAlone: a Stint closes its Add, and has a
/// Patch and an Erase it does not close.
#[tokio::test]
async fn a_write_the_schema_closes_is_the_apps_alone() {
    let closed = "/app.StintService/Add is not served; it is how the servers write, not how a caller asks: a robot is put in a cell by the operation that moves it";
    let d = deployment(None);
    let event = STANDARD.encode(paydirt_test::id(17, 364));
    let add = |tenant| json!({"tenant":key(tenant),"robotId":STANDARD.encode(paydirt_test::id(7, 365)),"eventId":event});

    // Whoever asks, and before anything is read: a tenant that is not there is
    // the same answer. Who is calling is asked first, as of any closed method.
    for who in [MEMBER, OTHER, ACCOUNT] {
        for to in [d.tenant, paydirt_test::id(1, 366)] {
            d.refused(who, "/app.StintService/Add", &add(to), "unimplemented", closed).await;
        }
    }
    let (_, nobody) = d.call("", "/app.StintService/Add", &add(d.tenant)).await;
    assert_eq!(nobody["code"], "unauthenticated");
    // And no policy opens it.
    let open = deployment(Some(&["/*.*/*"]));
    open.refused(MEMBER, "/app.StintService/Add", &add(open.tenant), "unimplemented", closed).await;

    // The app writes one: its layers are beneath the gate.
    let (next, ctx, call) = d.beneath("Move").await;
    let v = next
        .app_stint()
        .add_owned(&ctx, serde_json::from_value(add(d.tenant)).unwrap())
        .await
        .unwrap();
    call.finish(true).await.unwrap();
    // And what is not closed is served.
    let row = json!({"id":STANDARD.encode(&v.id)});
    let at = STANDARD.encode(paydirt_test::id(17, 367));
    d.served(MEMBER, "/app.StintService/Patch", &json!({"ref":row,"eventId":at})).await;
    let got = d.served(MEMBER, "/app.StintService/Get", &json!({"ref":row})).await;
    assert_eq!(got["eventId"], json!(at));
    d.served(MEMBER, "/app.StintService/Erase", &row).await;

    // There is no command for it.
    let (ok, words, said) = command(&["stint", "--help"], "http://127.0.0.1:1".into()).await;
    assert!(ok, "{said}");
    assert_eq!(words.split_whitespace().collect::<Vec<_>>(), ["erase", "get", "patch"]);
    let (ok, _, said) = command(&["stint", "add", "{}"], "http://127.0.0.1:1".into()).await;
    assert!(!ok && said.contains("unknown command stint"), "{said}");
}

/// TestAGlobalEntitysWritesAreClosedUntilTheSchemaOpensThem: a Fleet is
/// `global: {}`, so every generated write of it is refused to a caller of any
/// tenant, with a policy that admits everything too. It is read as it was, and
/// what the app writes itself is written.
#[tokio::test(flavor = "multi_thread")]
async fn a_global_entitys_writes_are_closed_until_the_schema_opens_them() {
    let words = |path: &str| {
        format!("{path}: this entity is global, its rows in no tenant, and its writes are not open to callers")
    };
    // Every write there is, so that one added to the entity is one this asks.
    let policies: Value = serde_json::from_str(POLICIES).unwrap();
    let methods = policies["app.Fleet"]["methods"].as_object().unwrap();
    assert!(WRITES.iter().all(|w| methods.contains_key(*w)));

    for methods in [None, Some(&["/*.*/*"][..])] {
        let d = deployment(methods);
        let east = d.under("app.Fleet", "Add", json!({"alias":"east"}));
        let row = json!({"id":east["id"]});
        for who in [MEMBER, OTHER, ACCOUNT] {
            if who == ACCOUNT && methods.is_some() {
                continue; // the policy binds holders, and this one to no role
            }
            for (path, request) in writes("app.FleetService", &row, "west") {
                d.refused(who, &path, &request, "permission_denied", &words(&path)).await;
            }
            let got = d.served(who, "/app.FleetService/Get", &json!({"ref":row})).await;
            assert_eq!(got["alias"], "east", "a read is not a write");
        }
        for (path, request) in writes("app.FleetService", &row, "west") {
            let (_, nobody) = d.call("", &path, &request).await;
            assert_eq!(nobody["code"], "unauthenticated", "{path}");
        }
    }

    // From the command line, which has the command.
    let d = deployment(None);
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let router = fleet::router(d.db.clone(), "closed".into());
    let task = tokio::spawn(async move {
        let _ = server.serve(router).await;
    });
    let (ok, _, said) = command(&["fleet", "add", r#"{"alias":"west"}"#], url).await;
    assert!(!ok && said.contains("its writes are not open to callers"), "{said}");
    task.abort();

    // What the app writes is not a caller's write.
    let own = d.under("app.Fleet", "Add", json!({"alias":"own"}));
    let row = json!({"id":own["id"]});
    let (next, ctx, call) = d.beneath("Move").await;
    let next = next.app_fleet();
    for (path, request) in writes("app.FleetService", &row, "south") {
        let failed = |e| panic!("{path}: {e}");
        macro_rules! write {
            ($call:ident) => {{
                let request = serde_json::from_value(request.clone()).unwrap();
                next.$call(&ctx, request).await.map(drop).unwrap_or_else(failed)
            }};
        }
        match path.rsplit('/').next().unwrap() {
            "Add" => write!(add_owned),
            "AddMany" => write!(add_many_owned),
            "Patch" => write!(patch_owned),
            "Apply" => write!(apply_owned),
            _ => write!(erase_owned),
        }
    }
    call.finish(true).await.unwrap();
    let (_, gone) = d.call(MEMBER, "/app.FleetService/Get", &json!({"ref":row})).await;
    assert_eq!(gone["code"], "not_found", "the erase was the app's");
}

/// TestAGlobalEntityThatOpensItsWritesIsWrittenByAnyTenant: a Thing is
/// `global: {writes: {}}`, and a policy still refuses one.
#[tokio::test]
async fn a_global_entity_that_opens_its_writes_is_written_by_any_tenant() {
    let d = deployment(None);
    let v = d.served(MEMBER, "/shared.ThingService/Add", &json!({"alias":"bolt"})).await;
    let row = json!({"id":v["id"]});
    for (path, request) in writes("shared.ThingService", &row, "nut") {
        if path.ends_with("/AddMany") {
            continue; // a Thing has none
        }
        d.served(OTHER, &path, &request).await;
    }

    let d = deployment(Some(&["/shared.ThingService/Get"]));
    let (_, refused) = d.call(MEMBER, "/shared.ThingService/Add", &json!({"alias":"screw"})).await;
    assert_eq!((&refused["code"], &refused["message"]), (&json!("permission_denied"), &json!("method outside holder roles")));
}

/// TestNoGlobalEntityOfPaydaysHasAGeneratedWrite: payday's own global tables
/// are written beneath the servers. One given an RPC that writes would be
/// refused to the framework's own callers.
#[test]
fn no_global_entity_of_paydays_has_a_generated_write() {
    let policies: Value = serde_json::from_str(POLICIES).unwrap();
    let mut seen = BTreeSet::new();
    for (name, policy) in policies.as_object().unwrap() {
        let entity = &policy["entity"];
        if entity.get("own").is_none() || entity.get("global").is_none() {
            continue;
        }
        seen.insert(name.as_str());
        for w in WRITES {
            assert!(policy["methods"].get(w).is_none(), "{name} has a generated {w}");
        }
    }
    let want = ["app.Archived", "app.Outbox", "app.Owed", "app.SearchStale", "app.StoreMark"];
    assert_eq!(seen, want.into());
}

/// What nobody may call is said after who is calling and what the policy
/// allows, as of any method: putting a tenant up or taking one down, and a row
/// of the past written by hand.
#[tokio::test]
async fn what_nobody_may_call_asks_who_is_calling_first() {
    let past = "a past is written by the past package";
    let d = deployment(None);
    let narrow = deployment(Some(&["/app.TenantService/Get"]));
    let policies: Value = serde_json::from_str(POLICIES).unwrap();
    let mut asked = 0;
    for (service, verbs, code) in [
        ("Tenant", &["Add", "AddMany", "Erase"][..], "unimplemented"),
        ("Event", &WRITES[..], "permission_denied"),
        ("Fact", &WRITES[..], "permission_denied"),
    ] {
        for verb in verbs {
            if policies[format!("app.{service}")]["methods"].get(verb).is_none() {
                continue;
            }
            asked += 1;
            let path = format!("/app.{service}Service/{verb}");
            let before = d.fixture.rows();
            let (_, nobody) = d.call("", &path, &json!({})).await;
            assert_eq!(nobody["code"], "unauthenticated", "{path}");
            let (_, stranger) = d.call("Bearer stranger", &path, &json!({})).await;
            assert_eq!(stranger["code"], "unauthenticated", "{path}");
            let (_, said) = d.call(MEMBER, &path, &json!({})).await;
            assert_eq!(said["code"], code, "{path}: {said}");
            assert!(service == "Tenant" || said["message"] == past, "{path}: {said}");
            assert_eq!(d.fixture.rows(), before, "{path} wrote");
            let (_, said) = narrow.call(MEMBER, &path, &json!({})).await;
            assert_eq!((&said["code"], &said["message"]), (&json!("permission_denied"), &json!("method outside holder roles")), "{path}");
        }
    }
    assert!(asked >= 6, "{asked}");
}

/// An app that does not say `holders` in `trail.json`, as this one does not,
/// serves its trail only to a caller its policy or its credential grants it.
#[tokio::test]
async fn a_trail_not_open_to_holders_is_read_by_a_grant() {
    for service in ["Audit", "Access"] {
        let path = format!("/app.{service}Service/List");
        let (_, said) = deployment(None).call(MEMBER, &path, &json!({})).await;
        assert_eq!((&said["code"], &said["message"]), (&json!("permission_denied"), &json!("explicit trail read grant required")), "{path}");
        deployment(Some(&["/*.*/*"])).served(MEMBER, &path, &json!({})).await;
    }
}
