#![cfg(feature = "client")]
//! payday's files claimed by the gate as a write sets them (payday#413,
//! `internal/apptest/cmd/asset_test.go`), through this app's own router,
//! in-process: `Robot.manual` one step from its tenant and written by every
//! write there is, `Pairing.plan` two steps, `Tenant.logo` the tenant's own
//! and `Holder.portrait` a personal one. A test a test, each named after the
//! one it ports; the files are put in the store as an upload would put them,
//! the upload over HTTP being the handler's, which this app does not serve
//! yet.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    router,
    services::app::{PairingServiceClient, RobotServiceClient, TenantServiceClient},
    storage::check_assets,
    transport::{Database, MODEL, POLICIES},
};
use paydirt::asset::{self, Asset, Store, flob};
use paydirt_store::{Call, Scope};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

/// A deployment of this app keeping its files in `assets`, with a member of
/// `acme` and a second tenant, `other`, nobody of the test's is in.
struct Built {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    other: [u8; 16],
    assets: Arc<Store>,
}

/// Clients of a server of the app, as the member.
struct Served {
    robots: RobotServiceClient<Transport>,
    pairings: PairingServiceClient<Transport>,
    tenants: TenantServiceClient<Transport>,
}

fn build() -> Built {
    build_on(Arc::new(flob::MemStores::new()))
}

fn build_on(stores: Arc<dyn flob::Stores>) -> Built {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, other) = (paydirt_test::id(1, 300), paydirt_test::id(1, 301));
    let assets = asset::Config::default().on(stores).unwrap();
    let b = Built {
        fixture,
        tenant,
        other,
        assets,
    };
    b.fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .seed(vec![
            ("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"})),
            ("app.Tenant".into(), json!({"id":STANDARD.encode(other),"alias":"other"})),
        ])
        .unwrap();
    b
}

impl Built {
    /// A server whose caller sees `tenants`: the member's own tenant alone,
    /// or several.
    fn serve(&self, tenants: Option<Vec<[u8; 16]>>) -> Served {
        let mut db = Database::from_store(
            self.fixture.store(MODEL, POLICIES).unwrap(),
            &json!({"member":hex::encode(self.tenant)}).to_string(),
        )
        .unwrap()
        .allow_general_writes(true)
        .with_assets(Some(self.assets.clone()));
        if let Some(tenants) = tenants {
            db = db.with_tenant_policy(move |_, _| Ok(Some(tenants.clone())));
        }
        let (transport, config) = paydirt_test::client(router(db, "assets".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        );
        Served {
            robots: RobotServiceClient::new(transport.clone(), config.clone()),
            pairings: PairingServiceClient::new(transport.clone(), config.clone()),
            tenants: TenantServiceClient::new(transport, config),
        }
    }

    fn served(&self) -> Served {
        self.serve(None)
    }

    /// `content` put in the namespace of `tenant`, as an upload that names it
    /// would, and the asset a request writes for it: the digest alone.
    async fn uploaded_for(&self, tenant: [u8; 16], content: &str) -> Value {
        let (a, _) = self
            .assets
            .upload(&tenant, &mut futures_util::io::Cursor::new(content.as_bytes().to_vec()))
            .await
            .unwrap();
        json!({"ref":{"digest":a.reference().unwrap().digest}})
    }

    fn url(&self, tenant: [u8; 16], a: &Value) -> String {
        self.assets.url(&tenant, a["ref"]["digest"].as_str().unwrap())
    }

    /// What the namespace of `tenant` holds under the URL's digest.
    async fn download(&self, tenant: [u8; 16], url: &str) -> Option<String> {
        use futures_util::io::AsyncReadExt;
        let digest = url.rsplit('/').next().unwrap();
        let (mut r, _, _) = self.assets.open(&tenant, digest).await.ok()?;
        let mut s = String::new();
        r.read_to_string(&mut s).await.unwrap();
        Some(s)
    }

    fn tenant_ref(&self) -> Value {
        json!({"id":STANDARD.encode(self.tenant)})
    }
}

/// A file nothing was uploaded as: a digest the store holds in no namespace.
fn nowhere(content: &str) -> Value {
    json!({"ref":{"digest":flob::Digest::from_bytes(content.as_bytes()).into_string()}})
}

fn request<T: DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

fn row<T: serde::Serialize>(v: T) -> Value {
    serde_json::to_value(v).unwrap()
}

/// The fields the violations of `err` name, from its `google.rpc.BadRequest`.
fn violated(err: &ConnectError) -> Vec<String> {
    fn varint(b: &[u8], i: &mut usize) -> u64 {
        let (mut v, mut shift) = (0, 0);
        loop {
            let byte = b[*i];
            *i += 1;
            v |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return v;
            }
            shift += 7;
        }
    }
    fn fields(b: &[u8]) -> Vec<(u64, &[u8])> {
        let (mut i, mut out) = (0, Vec::new());
        while i < b.len() {
            let tag = varint(b, &mut i);
            let n = varint(b, &mut i) as usize;
            out.push((tag, &b[i..i + n]));
            i += n;
        }
        out
    }
    let mut vs = Vec::new();
    for d in err.details.iter().filter(|d| d.type_url.ends_with("google.rpc.BadRequest")) {
        let b = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(d.value.as_deref().unwrap_or("").trim_end_matches('='))
            .unwrap();
        for (_, v) in fields(&b) {
            if let Some((_, f)) = fields(v).into_iter().find(|(t, _)| *t == 10) {
                vs.push(String::from_utf8(f.to_vec()).unwrap());
            }
        }
    }
    vs
}

/// TestAFileGoesUpIsWrittenOnARowAndComesDown: written on a robot by its
/// digest through the served chain, read back with the size and the URL the
/// server wrote -- not the URL the request said -- and downloaded by it.
#[tokio::test]
async fn a_file_goes_up_is_written_on_a_row_and_comes_down() {
    let b = build();
    let s = b.served();
    let content = "how to keep a robot";
    let mut sent = b.uploaded_for(b.tenant, content).await;
    sent["ref"]["url"] = json!("https://elsewhere.example/manual.pdf");
    sent["name"] = json!("manual.pdf");
    sent["mediaType"] = json!("application/pdf");

    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":sent})))
        .await
        .unwrap()
        .into_owned());
    let got = row(s
        .robots
        .get(request(json!({"ref":{"id":v["id"]}})))
        .await
        .unwrap()
        .into_owned());
    let manual = &got["manual"];
    assert_eq!(manual["ref"]["digest"], sent["ref"]["digest"]);
    assert_eq!(manual["ref"]["size"], json!(content.len().to_string()));
    assert_eq!(
        manual["ref"]["url"],
        b.url(b.tenant, &sent),
        "the row keeps a URL the server did not write"
    );
    assert_eq!(manual["name"], "manual.pdf");
    assert_eq!(manual["mediaType"], "application/pdf");
    assert_eq!(
        b.download(b.tenant, manual["ref"]["url"].as_str().unwrap()).await.as_deref(),
        Some(content)
    );

    // A size the request says is held to the store's.
    let mut wrong = b.uploaded_for(b.tenant, content).await;
    wrong["ref"]["size"] = json!((content.len() + 1).to_string());
    let err = s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-02","manual":wrong})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::InvalidArgument, "{err}");
    assert_eq!(violated(&err), ["manual.ref.size"]);
}

/// TestAFileOfAnotherTenantIsClaimedByItsDigest: a digest uploaded under
/// another tenant's namespace is taken into this one's by a row that names it,
/// whether a row of the other refers to it or not.
#[tokio::test]
async fn a_file_of_another_tenant_is_claimed_by_its_digest() {
    let b = build();
    let s = b.served();
    let uploaded = b.uploaded_for(b.other, "other's, uploaded").await;
    let held = b.uploaded_for(b.other, "other's, held").await;
    b.assets
        .claim(&b.other, Some(&Asset::from_json(&held).unwrap()))
        .await
        .unwrap();
    for (what, a) in [("uploaded", uploaded), ("held", held)] {
        let url = b.url(b.tenant, &a);
        assert_eq!(b.download(b.tenant, &url).await, None, "{what}");
        let v = row(s
            .robots
            .add(request(json!({"tenant":b.tenant_ref(),"alias":format!("arm-{what}"),"manual":a})))
            .await
            .unwrap()
            .into_owned());
        assert_eq!(v["manual"]["ref"]["url"], url, "{what}");
        assert_eq!(
            b.download(b.tenant, &url).await,
            Some(format!("other's, {what}"))
        );
    }
}

/// TestACallerOfSeveralTenantsClaimsInTheRowsTenant: one call may see several
/// tenants and write in any of them, and the file is the row's tenant's --
/// never the caller's own, wherever it was uploaded.
#[tokio::test]
async fn a_caller_of_several_tenants_claims_in_the_rows_tenant() {
    let b = build();
    let s = b.serve(Some(vec![b.tenant, b.other]));
    let mine = b.uploaded_for(b.tenant, "for acme").await;
    let theirs = b.uploaded_for(b.other, "for other").await;
    let other = json!({"id":STANDARD.encode(b.other)});

    let v = row(s
        .robots
        .add(request(json!({"tenant":other,"alias":"arm-01","manual":theirs})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["manual"]["ref"]["url"], b.url(b.other, &theirs));

    // A file uploaded for the caller's own tenant is taken into the row's.
    let v = row(s
        .robots
        .add(request(json!({"tenant":other,"alias":"arm-02","manual":mine})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(
        v["manual"]["ref"]["url"],
        b.url(b.other, &mine),
        "a file of the caller's tenant was claimed in the caller's"
    );

    // And the same for a Patch, whose tenant is read from the row.
    let again = b.uploaded_for(b.other, "for other, again").await;
    let v = row(s
        .robots
        .patch(request(json!({"ref":{"id":v["id"]},"manual":again,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["manual"]["ref"]["url"], b.url(b.other, &again));
}

/// TestAFileWrittenInTheCallIsKeptAsARef: `embedded` is stored in the row's
/// tenant's namespace, and the row keeps the `ref` to it and none of its
/// bytes. (Go reads the trail too; the trail is written below the gate, from
/// the claimed request.)
#[tokio::test]
async fn a_file_written_in_the_call_is_kept_as_a_ref() {
    let b = build();
    let s = b.served();
    let content = "a file small enough to send in the call, and findable";
    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01",
            "manual":{"embedded":STANDARD.encode(content),"name":"note.txt"}})))
        .await
        .unwrap()
        .into_owned());
    assert!(v["manual"].get("ref").is_some());
    assert!(v["manual"].get("embedded").is_none());

    let got = b
        .fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .call(
            &Scope::Internal,
            Call {
                entity: "app.Robot".into(),
                method: "Get".into(),
                request: json!({"ref":{"id":v["id"]}}),
            },
        )
        .unwrap();
    assert!(got["manual"].get("embedded").is_none());
    assert!(!got.to_string().contains(&STANDARD.encode(content)));
    assert_eq!(got["manual"]["name"], "note.txt");
    assert_eq!(
        b.download(b.tenant, got["manual"]["ref"]["url"].as_str().unwrap())
            .await
            .as_deref(),
        Some(content)
    );
}

/// flob stores that count how often a namespace is used: whether a write
/// touched the store at all.
struct Counted(flob::MemStores, Arc<AtomicUsize>);
impl flob::Stores for Counted {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.store(id)
    }
}

/// TestAPatchClaimsWhatItWritesAndTouchesNothingElse: a value is claimed; a
/// `_null` clears and a field not mentioned stays, and neither asks the store
/// anything.
#[tokio::test]
async fn a_patch_claims_what_it_writes_and_touches_nothing_else() {
    let used = Arc::new(AtomicUsize::new(0));
    let b = build_on(Arc::new(Counted(flob::MemStores::new(), used.clone())));
    let s = b.served();
    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01"})))
        .await
        .unwrap()
        .into_owned());
    let reference = json!({"id":v["id"]});

    let a = b.uploaded_for(b.tenant, "the manual").await;
    let v = row(s
        .robots
        .patch(request(json!({"ref":reference,"manual":a,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["manual"]["ref"]["url"], b.url(b.tenant, &a));

    let n = used.load(Ordering::SeqCst);
    let v = row(s
        .robots
        .patch(request(json!({"ref":reference,"alias":"arm-02","dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(n, used.load(Ordering::SeqCst), "a Patch that does not mention the file asked the store");
    assert_eq!(v["manual"]["ref"]["digest"], a["ref"]["digest"]);

    // Cleared, with a value beside it that names nothing: the clear wins.
    let v = row(s
        .robots
        .patch(request(json!({"ref":reference,"manual":{"ref":{"digest":"sha256:none"}},
            "manualNull":true,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(n, used.load(Ordering::SeqCst), "a Patch that clears the file asked the store");
    assert!(v.get("manual").is_none_or(Value::is_null), "{v}");

    // And one that names a file nobody uploaded is refused at it.
    let err = s
        .robots
        .patch(request(json!({"ref":reference,"manual":nowhere("never"),"dateUpdatedForce":true})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "{err}");
    assert_eq!(violated(&err), ["manual.ref.digest"]);
}

/// A document that writes `a` to the robot's manual.
fn assigned(a: &Value) -> Value {
    let mut r = vec![json!({"key":{"name":"digest"},"value":{"s":a["ref"]["digest"]}})];
    if let Some(url) = a["ref"].get("url") {
        r.push(json!({"key":{"name":"url"},"value":{"s":url}}));
    }
    json!({"targets":{"selectors":[{"key":{"field":{"name":"manual"}}}]},
        "assign":{"value":{"m":{"fields":[
            {"key":{"name":"ref"},"value":{"m":{"fields":r}}},
            {"key":{"name":"name"},"value":{"s":a.get("name").cloned().unwrap_or(json!(""))}},
        ]}}}})
}

fn document(entries: Vec<Value>) -> Value {
    json!({"delta":{"entries":entries}})
}

/// TestAnApplyWritesTheFileItClaimed: a document that writes the column is
/// claimed, and what is stored is the file the claim answered, not the one
/// the document said. (Go reads the trail too; see above.)
#[tokio::test]
async fn an_apply_writes_the_file_it_claimed() {
    let b = build();
    let s = b.served();
    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01"})))
        .await
        .unwrap()
        .into_owned());
    let reference = json!({"id":v["id"]});

    let mut a = b.uploaded_for(b.tenant, "the manual, applied").await;
    a["ref"]["url"] = json!("https://elsewhere.example/manual.pdf");
    a["name"] = json!("manual.pdf");
    let v = row(s
        .robots
        .apply(request(json!({"ref":reference,"patch":document(vec![assigned(&a)])})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["manual"]["ref"]["url"], b.url(b.tenant, &a));
    assert_eq!(v["manual"]["ref"]["size"], json!("the manual, applied".len().to_string()));
    assert_eq!(v["manual"]["name"], "manual.pdf");
    assert!(!v.to_string().contains("elsewhere.example"));

    // A file nobody uploaded is refused at the field.
    let err = s
        .robots
        .apply(request(json!({"ref":reference,"patch":document(vec![assigned(&nowhere("never"))])})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "{err}");
    assert_eq!(violated(&err), ["manual.ref.digest"]);

    // Written twice in one document, which is not rewritten.
    let err = s
        .robots
        .apply(request(json!({"ref":reference,"patch":document(vec![assigned(&a),assigned(&a)])})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::Unimplemented, "{err}");

    // And a clear is passed as it is.
    let v = row(s
        .robots
        .apply(request(json!({"ref":reference,"patch":document(vec![
            json!({"targets":{"selectors":[{"key":{"field":{"name":"manual"}}}]},"remove":{}})
        ])})))
        .await
        .unwrap()
        .into_owned());
    assert!(v.get("manual").is_none_or(Value::is_null), "{v}");
}

/// TestAnAddManyRefusalSaysWhichItemAndWhichField: each item is claimed as an
/// Add is, and the refusal of one names its place in the request.
#[tokio::test]
async fn an_add_many_refusal_says_which_item_and_which_field() {
    let b = build();
    let s = b.served();
    let t = b.tenant_ref();
    let vs = row(s
        .robots
        .add_many(request(json!({"items":[
            {"tenant":t,"alias":"arm-01","manual":b.uploaded_for(b.tenant, "one").await},
            {"tenant":t,"alias":"arm-02"},
            {"tenant":t,"alias":"arm-03","manual":b.uploaded_for(b.tenant, "three").await},
        ]})))
        .await
        .unwrap()
        .into_owned());
    let items = vs["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(
        items[2]["manual"]["ref"]["url"],
        b.assets.url(&b.tenant, flob::Digest::from_bytes(b"three").as_str())
    );
    assert!(items[1].get("manual").is_none_or(Value::is_null));

    let err = s
        .robots
        .add_many(request(json!({"items":[
            {"tenant":t,"alias":"arm-04","manual":b.uploaded_for(b.tenant, "four").await},
            {"tenant":t,"alias":"arm-05","manual":nowhere("five, never uploaded")},
        ]})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "{err}");
    assert_eq!(violated(&err), ["items[1].manual.ref.digest"]);
}

/// TestAFileIsTheTenantsOfItsRowHoweverFarAway: a pairing reaches its tenant
/// through its lead robot, and its file is claimed for that tenant on an Add
/// and on a Patch; a tenant's own file is attached by a Patch, and refused on
/// an Add.
#[tokio::test]
async fn a_file_is_the_tenants_of_its_row_however_far_away() {
    let b = build();
    let s = b.served();
    let t = b.tenant_ref();

    // two steps
    let lead = row(s
        .robots
        .add(request(json!({"tenant":t,"alias":"lead"})))
        .await
        .unwrap()
        .into_owned());
    let follow = row(s
        .robots
        .add(request(json!({"tenant":t,"alias":"follow"})))
        .await
        .unwrap()
        .into_owned());
    let pair = |plan: Value| {
        json!({"lead":{"id":lead["id"]},"follow":{"id":follow["id"]},"plan":plan})
    };
    let err = s
        .pairings
        .add(request(pair(nowhere("a plan never uploaded"))))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "{err}");
    assert_eq!(violated(&err), ["plan.ref.digest"]);

    let plan = b.uploaded_for(b.tenant, "the plan").await;
    let v = row(s.pairings.add(request(pair(plan.clone()))).await.unwrap().into_owned());
    assert_eq!(v["plan"]["ref"]["url"], b.url(b.tenant, &plan));

    let again = b.uploaded_for(b.tenant, "the plan, again").await;
    let v = row(s
        .pairings
        .patch(request(json!({"ref":{"id":v["id"]},"plan":again})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["plan"]["ref"]["url"], b.url(b.tenant, &again));

    // Uploaded for another tenant, and taken into the row's.
    let theirs = b.uploaded_for(b.other, "another tenant's plan").await;
    let v = row(s
        .pairings
        .patch(request(json!({"ref":{"id":v["id"]},"plan":theirs})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["plan"]["ref"]["url"], b.url(b.tenant, &theirs));

    // the tenant's own
    let err = s
        .tenants
        .add(request(json!({"alias":"new",
            "logo":b.uploaded_for(b.tenant, "a logo for a tenant that is not there").await})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::InvalidArgument, "{err}");
    assert_eq!(violated(&err), ["logo"]);

    let logo = b.uploaded_for(b.tenant, "the logo").await;
    let v = row(s
        .tenants
        .patch(request(json!({"ref":t,"logo":logo,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["logo"]["ref"]["url"], b.url(b.tenant, &logo));

    // Another tenant's upload is taken into this one's, and another tenant's
    // row is not one this caller can attach anything to.
    let theirs = b.uploaded_for(b.other, "other's logo").await;
    let v = row(s
        .tenants
        .patch(request(json!({"ref":t,"logo":theirs,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["logo"]["ref"]["url"], b.url(b.tenant, &theirs));
    let err = s
        .tenants
        .patch(request(json!({"ref":{"id":STANDARD.encode(b.other)},
            "logo":b.uploaded_for(b.other, "other's logo, for other").await,"dateUpdatedForce":true})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
}

/// TestAWriteBehindTheGateIsNotClaimed: the gate claims what a caller's
/// request sets, and a write that does not pass it is stored as it was
/// written.
#[tokio::test]
async fn a_write_behind_the_gate_is_not_claimed() {
    let b = build();
    let a = b.uploaded_for(b.tenant, "written behind the gate").await;
    let v = b
        .fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .call(
            &Scope::Tenant(b.tenant.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":a}),
            },
        )
        .unwrap();
    assert!(
        v["manual"]["ref"].get("url").is_none(),
        "a write that did not pass the gate was claimed"
    );
    let kept = b
        .assets
        .claim(&b.tenant, Some(&Asset::from_json(&a).unwrap()))
        .await
        .unwrap()
        .unwrap();
    assert!(!kept.reference().unwrap().url.is_empty());
}

/// TestNoDirectoryIsNoStart, as the server's own check: a schema with a file
/// does not serve with no store to claim it in, and names its files.
#[test]
fn no_directory_is_no_start() {
    let why = check_assets(None).unwrap_err();
    for f in ["app.Robot.manual", "app.Pairing.plan", "app.Tenant.logo", "app.Holder.portrait"] {
        assert!(why.contains(f), "{why}");
    }
    assert!(why.contains("assets.dir"), "{why}");
    let store = asset::Config::default()
        .on(Arc::new(flob::MemStores::new()))
        .unwrap();
    check_assets(Some(&store)).unwrap();
}
