#![cfg(feature = "client")]
//! payday's files claimed by the gate as a write sets them (payday#413,
//! `internal/apptest/cmd/asset_test.go`), through this app's own router,
//! in-process: `Robot.manual` one step from its tenant and written by every
//! write there is, `Pairing.plan` two steps, `Tenant.logo` the tenant's own
//! and `Holder.portrait` a personal one. A test a test, each named after the
//! one it ports; the files are put in the store as an upload would put them.
//! The upload and the download over HTTP, through the same gate as a call
//! (`asset/handler_test.go` with the app's own chain), are at the end.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    router,
    services::app::{HolderServiceClient, PairingServiceClient, RobotServiceClient, TenantServiceClient},
    storage::check_assets,
    transport::{ADMISSION_SCHEMA, Database, MODEL, POLICIES},
};
use paydirt::asset::{self, Asset, Store, flob, handler::Handler};
use paydirt_store::{Call, Scope};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

const DESCRIPTORS: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/generated/storage/descriptors.binpb"
));

/// A deployment of this app keeping its files in `assets`, with a member of
/// `acme` and a second tenant, `other`, nobody of the test's is in; `admin`,
/// a holder of `acme`. With `trail`, the trail keeps each write's value.
struct Built {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    other: [u8; 16],
    holder: [u8; 16],
    assets: Arc<Store>,
    trail: bool,
}

/// Clients of a server of the app, as the member.
struct Served {
    robots: RobotServiceClient<Transport>,
    pairings: PairingServiceClient<Transport>,
    tenants: TenantServiceClient<Transport>,
    holders: HolderServiceClient<Transport>,
}

fn build() -> Built {
    build_on(Arc::new(flob::MemStores::new()))
}

fn build_on(stores: Arc<dyn flob::Stores>) -> Built {
    build_with(stores, asset::Config::default())
}

fn build_with(stores: Arc<dyn flob::Stores>, config: asset::Config) -> Built {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, other) = (paydirt_test::id(1, 300), paydirt_test::id(1, 301));
    let holder = paydirt_test::id(2, 302);
    let assets = config.on(stores).unwrap();
    let b = Built {
        fixture,
        tenant,
        other,
        holder,
        assets,
        trail: false,
    };
    b.fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .seed(vec![
            ("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"})),
            ("app.Tenant".into(), json!({"id":STANDARD.encode(other),"alias":"other"})),
            (
                "app.Holder".into(),
                json!({"id":STANDARD.encode(holder),"tenant":{"id":STANDARD.encode(tenant)},"alias":"admin"}),
            ),
        ])
        .unwrap();
    b
}

/// [build], with the trail keeping the value of each write: what keeps the
/// most.
fn keeping() -> Built {
    Built {
        trail: true,
        ..build()
    }
}

impl Built {
    /// A server whose caller sees `tenants`: the member's own tenant alone,
    /// or several.
    fn store(&self) -> paydirt_store::Store {
        let store = self.fixture.store(MODEL, POLICIES).unwrap();
        if !self.trail {
            return store;
        }
        store
            .with_trail(
                serde_json::from_value(json!({"default":"value"})).unwrap(),
                DESCRIPTORS,
                ADMISSION_SCHEMA,
            )
            .unwrap()
    }

    /// The trail's lines of the row `id`, in the order they were written.
    fn trail_of(&self, id: &Value) -> Vec<Value> {
        let audit = self
            .fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .call(
                &Scope::Internal,
                Call {
                    entity: "app.Audit".into(),
                    method: "List".into(),
                    request: json!({}),
                },
            )
            .unwrap();
        audit["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|line| line["objectId"] == *id)
            .cloned()
            .collect()
    }

    fn database(&self, tenants: Option<Vec<[u8; 16]>>) -> Database {
        let mut db = Database::from_store(
            self.store(),
            &json!({"member":hex::encode(self.tenant),"outsider":hex::encode(self.other)})
                .to_string(),
        )
        .unwrap()
        .allow_general_writes(true)
        .with_assets(Some(self.assets.clone()));
        if let Some(tenants) = tenants {
            db = db.with_tenant_policy(move |_, _| Ok(Some(tenants.clone())));
        }
        db
    }

    /// The file handler of a server of the app, behind its gate.
    fn files(&self, tenants: Option<Vec<[u8; 16]>>) -> Handler {
        fleet::serve(self.database(tenants), "assets".into())
            .1
            .expect("a deployment with a store serves its files")
    }

    fn serve(&self, tenants: Option<Vec<[u8; 16]>>) -> Served {
        let db = self.database(tenants);
        let (transport, config) = paydirt_test::client(router(db, "assets".into()));
        let config: ClientConfig = config.with_default_header(
            "authorization",
            http::HeaderValue::from_static("Bearer member"),
        );
        Served {
            robots: RobotServiceClient::new(transport.clone(), config.clone()),
            pairings: PairingServiceClient::new(transport.clone(), config.clone()),
            tenants: TenantServiceClient::new(transport.clone(), config.clone()),
            holders: HolderServiceClient::new(transport, config),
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

/// TestAFileGoesUpIsWrittenOnARowAndComesDown: uploaded over HTTP, written
/// on a robot by its digest through the served chain, read back with the size
/// and the URL the server wrote -- not the URL the request said -- and
/// downloaded over HTTP by it.
#[tokio::test]
async fn a_file_goes_up_is_written_on_a_row_and_comes_down() {
    let b = build();
    let s = b.served();
    let h = b.files(None);
    let content = "how to keep a robot";
    let (status, _, body) = send(&h, "POST", "/files/", &[MEMBER], sized(content)).await;
    assert_eq!(status, 201, "{body}");
    let mut sent = uploaded(&body);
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
    let (status, _, body) = send(&h, "GET", manual["ref"]["url"].as_str().unwrap(), &[MEMBER], nothing()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, content);

    // A size the request says is held to the store's: a wrong one is not
    // kept, it is refused. The same bytes again are the same answer.
    let (status, _, body) = send(&h, "POST", "/files/", &[MEMBER], sized(content)).await;
    assert_eq!(status, 200, "{body}");
    let mut wrong = uploaded(&body);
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

/// TestAFileOfAnotherTenantIsNotClaimedByItsDigest: a digest another tenant's
/// namespace holds, a row of it refers to it or not, is to a row of this one a
/// digest nobody holds, whatever size is said, and the other's is as it was.
/// The app's own copy is taken.
#[tokio::test]
async fn a_file_of_another_tenant_is_not_claimed_by_its_digest() {
    let b = build();
    let (s, h) = (b.served(), b.files(None));
    let uploaded = b.uploaded_for(b.other, "other's, uploaded").await;
    let held = b.uploaded_for(b.other, "other's, held").await;
    let theirs = Asset::from_json(&held).unwrap();
    b.assets.claim(&b.other, Some(&theirs)).await.unwrap();
    for (what, a) in [("uploaded", uploaded), ("held", held)] {
        let (url, content) = (b.url(b.tenant, &a), format!("other's, {what}"));
        let add = |a: &Value| request(json!({"tenant":b.tenant_ref(),"alias":format!("arm-{what}"),"manual":a}));
        for size in [0, content.len(), content.len() + 1] {
            let sized = |mut a: Value| { a["ref"]["size"] = json!(size.to_string()); a };
            let err = s.robots.add(add(&sized(a.clone()))).await.err().unwrap();
            assert_eq!((err.code, violated(&err)), (ErrorCode::FailedPrecondition, vec!["manual.ref.digest".to_owned()]));
            let none = s.robots.add(add(&sized(nowhere("never uploaded")))).await.err().unwrap();
            assert_eq!(format!("{err:?}"), format!("{none:?}"), "told from a digest nobody holds");
        }
        assert_eq!(send(&h, "GET", &url, &[MEMBER], nothing()).await.0, 404, "{what}");
        assert_eq!(b.download(b.other, &url).await.as_ref(), Some(&content), "the other's is the other's");
        b.assets.copy(&b.other, &b.tenant, a["ref"]["digest"].as_str().unwrap()).await.unwrap();
        let v = row(s.robots.add(add(&a)).await.expect("a refused write stored a row").into_owned());
        assert_eq!(v["manual"]["ref"]["url"], url, "{what}");
        let (status, _, body) = send(&h, "GET", &url, &[MEMBER], nothing()).await;
        assert_eq!((status.as_u16(), body), (200, content));
    }
}

/// TestACallerOfSeveralTenantsClaimsInTheRowsTenant: one call may see several
/// tenants and write in any of them, and the file is the row's tenant's --
/// never the caller's own, which a row of the other does not take from.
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

    // One uploaded for the caller's own is refused until sent for the other.
    let add = || request(json!({"tenant":other,"alias":"arm-02","manual":mine}));
    let err = s.robots.add(add()).await.err().unwrap();
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "{err}");
    assert_eq!(violated(&err), ["manual.ref.digest"]);
    b.uploaded_for(b.other, "for acme").await;
    let v = row(s.robots.add(add()).await.unwrap().into_owned());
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
/// tenant's namespace, and the row -- and so the trail -- keeps the `ref` to
/// it and none of its bytes.
#[tokio::test]
async fn a_file_written_in_the_call_is_kept_as_a_ref() {
    let b = keeping();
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

    let lines = b.trail_of(&v["id"]);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let (patch, value) = (bytes_at(&lines[0], "patch"), bytes_at(&lines[0], "value"));
    assert!(!patch.contains(content) && !value.contains(content), "the trail holds the bytes");
    assert!(
        patch.contains(got["manual"]["ref"]["digest"].as_str().unwrap()),
        "the trail does not say what the row refers to"
    );

    let (status, _, body) = send(
        &b.files(None),
        "GET",
        got["manual"]["ref"]["url"].as_str().unwrap(),
        &[MEMBER],
        nothing(),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, content);
}

/// The bytes of the trail line's `part`, as text where they are.
fn bytes_at(line: &Value, part: &str) -> String {
    let b = STANDARD.decode(line[part].as_str().unwrap_or_default()).unwrap();
    String::from_utf8_lossy(&b).into_owned()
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
/// claimed, and what is stored -- and what the trail records the document as
/// -- is the file the claim answered, not the one the document said.
#[tokio::test]
async fn an_apply_writes_the_file_it_claimed() {
    let b = keeping();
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
    let lines = b.trail_of(&v["id"]);
    let applied = lines
        .iter()
        .find(|l| l["action"] == "/app.RobotService/Apply")
        .unwrap_or_else(|| panic!("the Apply is not on the trail: {lines:?}"));
    let patch = bytes_at(applied, "patch");
    assert!(
        patch.contains(&b.url(b.tenant, &a)),
        "the trail records a document the server did not store"
    );
    assert!(!patch.contains("elsewhere.example"));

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
/// and on a Patch, and no other's; a tenant's own is attached by a Patch, not
/// by an Add.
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

    // Uploaded for another tenant: refused, and taken once the app copied it.
    let theirs = b.uploaded_for(b.other, "another tenant's plan").await;
    let patch = || request(json!({"ref":{"id":v["id"]},"plan":theirs}));
    let err = s.pairings.patch(patch()).await.err().unwrap();
    assert_eq!((err.code, violated(&err)), (ErrorCode::FailedPrecondition, vec!["plan.ref.digest".to_owned()]));
    let kept = row(s.pairings.get(request(json!({"ref":{"id":v["id"]}}))).await.unwrap().into_owned());
    assert_eq!(kept["plan"]["ref"]["url"], b.url(b.tenant, &again), "the refused patch changed the plan");
    b.assets.copy(&b.other, &b.tenant, theirs["ref"]["digest"].as_str().unwrap()).await.unwrap();
    assert_eq!(row(s.pairings.patch(patch()).await.unwrap().into_owned())["plan"]["ref"]["url"], b.url(b.tenant, &theirs));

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

    // Another tenant's upload is not this one's to attach, and another tenant's
    // row is not one this caller can attach anything to.
    let theirs = b.uploaded_for(b.other, "other's logo").await;
    let err = s
        .tenants
        .patch(request(json!({"ref":t,"logo":theirs,"dateUpdatedForce":true})))
        .await
        .err()
        .unwrap();
    assert_eq!((err.code, violated(&err)), (ErrorCode::FailedPrecondition, vec!["logo.ref.digest".to_owned()]));
    let err = s
        .tenants
        .patch(request(json!({"ref":{"id":STANDARD.encode(b.other)},
            "logo":b.uploaded_for(b.other, "other's logo, for other").await,"dateUpdatedForce":true})))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
}

/// TestAPersonalFileIsNotOnTheTrail: a holder's portrait is declared
/// personal, and the trail keeps that it was written and none of it -- its
/// digest, its name -- at the level that keeps the most.
#[tokio::test]
async fn a_personal_file_is_not_on_the_trail() {
    let b = keeping();
    let s = b.served();
    let mut portrait = b.uploaded_for(b.tenant, "a face").await;
    portrait["name"] = json!("kim-somebody.png");
    let id = json!(STANDARD.encode(b.holder));
    let v = row(s
        .holders
        .patch(request(json!({"ref":{"id":id},"portrait":portrait,"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["portrait"]["ref"]["url"], b.url(b.tenant, &portrait));

    let lines = b.trail_of(&id);
    let patched = lines
        .iter()
        .find(|l| l["action"] == "/app.HolderService/Patch")
        .unwrap_or_else(|| panic!("the Patch is not on the trail: {lines:?}"));
    assert_eq!(patched["fields"], json!([17]));
    for part in ["patch", "value"] {
        let text = bytes_at(patched, part);
        assert!(
            !text.contains(portrait["ref"]["digest"].as_str().unwrap()),
            "the trail holds the portrait's digest"
        );
        assert!(!text.contains("kim-somebody"), "the trail holds the portrait's name");
    }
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

/// TestAFileARowLetGoOfStays: a row erased for good lets go of its file, and
/// the file is downloaded all the same. Nothing of the server removes a file
/// no row refers to.
#[tokio::test]
async fn a_file_a_row_let_go_of_stays() {
    let b = build();
    let s = b.served();
    let a = b.uploaded_for(b.tenant, "a manual of a robot about to go").await;
    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm","manual":a})))
        .await
        .unwrap()
        .into_owned());
    b.fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .call(
            &Scope::Internal,
            Call {
                entity: "app.Robot".into(),
                method: "Erase".into(),
                request: json!({"id":v["id"]}),
            },
        )
        .unwrap();
    let (status, _, body) = send(
        &b.files(None),
        "GET",
        v["manual"]["ref"]["url"].as_str().unwrap(),
        &[MEMBER],
        nothing(),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "a manual of a robot about to go");
}

/// TestATenantEmptiedIsNotListed: a tenant that leaves is emptied, and its
/// namespace is no more.
#[tokio::test]
async fn a_tenant_emptied_is_not_listed() {
    use flob::Namespacer;
    use futures_util::StreamExt;
    let stores = Arc::new(flob::MemStores::new());
    let b = build_on(stores.clone());
    let s = b.served();
    let a = b.uploaded_for(b.tenant, "a manual of a tenant that leaves").await;
    s.robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm","manual":a})))
        .await
        .unwrap();
    b.uploaded_for(b.tenant, "an upload of a tenant that leaves").await;

    let listed = async || -> Vec<String> { stores.namespaces().map(Result::unwrap).collect().await };
    assert!(listed().await.contains(&asset::namespace_of(&b.tenant)));

    let n = b.assets.empty(&b.tenant).await.unwrap();
    assert_eq!(n, 2, "the manual and the upload no row refers to");
    for v in listed().await {
        assert_ne!(v, asset::namespace_of(&b.tenant));
        assert!(!v.contains(&id(b.tenant)), "{v}");
    }
}

/// TestEraseNowPassesOverWhatARowRefersTo: what an app that forgets a person
/// erases now goes from the tenant's namespace at once, and a file a row still
/// refers to is passed over and said to be.
#[tokio::test]
async fn erase_now_passes_over_what_a_row_refers_to() {
    let b = build();
    let s = b.served();
    let a = b.uploaded_for(b.tenant, "a manual a robot refers to").await;
    let v = row(s
        .robots
        .add(request(
            json!({"tenant":b.tenant_ref(),"alias":"arm","manual":a}),
        ))
        .await
        .unwrap()
        .into_owned());
    let held = v["manual"]["ref"]["digest"].as_str().unwrap().to_owned();
    let gone = b
        .uploaded_for(b.tenant, "a portrait of a person forgotten")
        .await;
    b.assets
        .claim(&b.tenant, Some(&Asset::from_json(&gone).unwrap()))
        .await
        .unwrap();
    let gone = gone["ref"]["digest"].as_str().unwrap().to_owned();

    let (erased, kept) = b
        .database(None)
        .asset_erase(&b.tenant, &[&held, &gone])
        .await
        .unwrap();
    assert_eq!(erased, vec![gone.clone()]);
    assert_eq!(kept, vec![held.clone()]);

    assert!(
        b.assets.held(&b.tenant, &gone).await.is_err(),
        "erased, and downloaded"
    );
    assert!(
        b.assets.held(&b.tenant, &held).await.is_ok(),
        "erased while a row refers to it"
    );
}

/// TestTheReadOfTheRowsIsEveryRowInPages: the read of the columns is below the
/// wall and of every tenant, and reaches past a page: more rows than a page,
/// each with a file of its own, and every one is read.
#[tokio::test]
async fn the_read_of_the_rows_is_every_row_in_pages() {
    use futures_util::TryStreamExt;
    use std::collections::HashMap;
    const N: usize = 1003;
    let b = build();
    let mut store = b.fixture.store(MODEL, POLICIES).unwrap();
    let mut want = HashMap::new();
    for i in 0..N {
        let tenant = if i % 2 == 1 { b.other } else { b.tenant };
        let manual = Asset {
            body: Some(asset::Body::Embedded(format!("manual {i}").into_bytes())),
            ..Default::default()
        };
        let a = b
            .assets
            .claim(&tenant, Some(&manual))
            .await
            .unwrap()
            .unwrap();
        store
            .call(
                &Scope::Internal,
                Call {
                    entity: "app.Robot".into(),
                    method: "Add".into(),
                    request: json!({
                        "tenant":{"id":STANDARD.encode(tenant)},
                        "alias":format!("arm-{i:04}"),
                        "manual":a.to_json(),
                    }),
                },
            )
            .unwrap();
        want.insert((tenant, a.reference().unwrap().digest.clone()), true);
    }

    let read: Vec<asset::Held> = b.database(None).asset_refs().try_collect().await.unwrap();
    let mut got: HashMap<([u8; 16], String), usize> = HashMap::new();
    for h in read {
        *got.entry((
            h.tenant.expect("a ref this server wrote names its tenant"),
            h.digest,
        ))
        .or_default() += 1;
    }
    assert_eq!(got.len(), N);
    for r in want.keys() {
        assert_eq!(got.get(r), Some(&1), "{r:?}");
    }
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

/// `method` at `path` of the app's file handler, as the server hands it a
/// request from 127.0.0.1, with `headers`; a POST is of
/// `application/octet-stream` and says its length unless `headers` says
/// otherwise. The answer's status, headers and body.
async fn send(
    h: &Handler,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: paydirt_server::axum::body::Body,
) -> (http::StatusCode, http::HeaderMap, String) {
    use paydirt_server::axum::body::to_bytes;
    let mut r = http::Request::builder().method(method).uri(path);
    if method == "POST" && !headers.iter().any(|(k, _)| *k == "content-type") {
        r = r.header("content-type", "application/octet-stream");
    }
    for (k, v) in headers {
        r = r.header(*k, *v);
    }
    let mut r = r.body(body).unwrap();
    r.extensions_mut()
        .insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
    let res = paydirt_server::assets::serve(h, r).await;
    let (parts, body) = res.into_parts();
    let b = to_bytes(body, usize::MAX).await.unwrap();
    (parts.status, parts.headers, String::from_utf8_lossy(&b).into_owned())
}

/// `content` with its length said, as a client sends a body it holds.
fn sized(content: &str) -> paydirt_server::axum::body::Body {
    paydirt_server::axum::body::Body::from(content.to_owned())
}

fn nothing() -> paydirt_server::axum::body::Body {
    paydirt_server::axum::body::Body::empty()
}

const MEMBER: (&str, &str) = ("authorization", "Bearer member");
const OUTSIDER: (&str, &str) = ("authorization", "Bearer outsider");

/// What an upload answered, as a client reads it: the digest, and no URL --
/// a URL is a row's, which a claim writes.
fn uploaded(body: &str) -> Value {
    let v: Value = serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"));
    assert!(v["ref"].get("url").is_none(), "{v}");
    json!({"ref":{"digest":v["ref"]["digest"]}})
}

fn code_of(body: &str) -> String {
    let v: Value = serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"));
    v["code"].as_str().unwrap().to_owned()
}

fn id(t: [u8; 16]) -> String {
    paydirt::format_id(&t).unwrap()
}

/// TestAFileGoesUpIsToldAndComesDown: the whole of it, round once, through
/// the app's gate.
#[tokio::test]
async fn a_file_goes_up_is_told_and_comes_down() {
    let b = build();
    let h = b.files(None);
    let content = "a file a row refers to";
    let (status, headers, body) = send(&h, "POST", "/files/", &[MEMBER], sized(content)).await;
    assert_eq!(status, 201, "{body}");
    let a = uploaded(&body);
    let digest = a["ref"]["digest"].as_str().unwrap().to_owned();
    assert_eq!(headers["etag"], format!("\"{digest}\"").as_str());

    // Before a row has it, too: the digest is the access right.
    let path = format!("/files/{}/{digest}", id(b.tenant));
    let (status, _, body) = send(&h, "GET", &path, &[MEMBER], nothing()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, content);

    // What a write of the app's own does with the request's asset.
    let kept = b
        .assets
        .claim(&b.tenant, Some(&Asset::from_json(&a).unwrap()))
        .await
        .unwrap()
        .unwrap();
    let r = kept.reference().unwrap();
    assert_eq!(r.url, path);
    assert_eq!(r.size, content.len() as i64);

    let (status, headers, body) = send(&h, "GET", &r.url, &[MEMBER], nothing()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, content);
    assert_eq!(headers["content-type"], "application/octet-stream");
    assert_eq!(headers["content-disposition"], "attachment");
    assert_eq!(headers["x-content-type-options"], "nosniff");

    let (status, headers, body) =
        send(&h, "GET", &path, &[MEMBER, ("range", "bytes=2-5")], nothing()).await;
    assert_eq!(status, 206);
    assert_eq!(body, "file");

    let etag = headers["etag"].to_str().unwrap().to_owned();
    let (status, _, body) =
        send(&h, "GET", &path, &[MEMBER, ("if-none-match", &etag)], nothing()).await;
    assert_eq!(status, 304);
    assert!(body.is_empty());

    let (status, headers, body) = send(&h, "HEAD", &path, &[MEMBER], nothing()).await;
    assert_eq!(status, 200);
    assert!(body.is_empty());
    assert_eq!(headers["content-length"], content.len().to_string().as_str());
}

/// TestAFileIsForWhoeverKnowsItsDigest: with `asset::any_tenant`. No credential is
/// nobody, whom the gate refuses -- before a name in the path is looked up, `_` being the caller's,
/// whom only the gate knows; anybody it admits downloads a file by its
/// digest, whichever tenant's namespace the URL names, and puts a file in any
/// namespace, `@alias` looked up past the caller's wall. What a namespace does
/// not hold is NotFound, in one set of words.
#[tokio::test]
async fn a_file_is_for_whoever_knows_its_digest() {
    let b = build();
    let h = b.files(None).with_tenant_rule(asset::any_tenant());
    let (status, _, body) =
        send(&h, "POST", &format!("/files/{}", id(b.tenant)), &[MEMBER], sized("acme's")).await;
    assert_eq!(status, 201, "{body}");
    let kept = b
        .assets
        .claim(&b.tenant, Some(&Asset::from_json(&uploaded(&body)).unwrap()))
        .await
        .unwrap()
        .unwrap();
    let url = kept.reference().unwrap().url.clone();
    let digest = kept.reference().unwrap().digest.clone();

    for (m, p) in [
        ("POST", "/files/".to_owned()),
        ("POST", "/files/_".to_owned()),
        ("POST", "/files/@acme".to_owned()),
        ("GET", url.clone()),
        ("GET", format!("/files/_/{digest}")),
        ("GET", format!("/files/@acme/{digest}")),
    ] {
        let (status, _, body) = send(&h, m, &p, &[], sized("anybody's")).await;
        assert_eq!(status, 401, "{m} {p}: {body}");
        assert_eq!(code_of(&body), "unauthenticated");
    }

    let (status, _, body) = send(&h, "GET", &url, &[OUTSIDER], nothing()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "acme's");
    let (status, _, body) =
        send(&h, "GET", &format!("/files/@acme/{digest}"), &[OUTSIDER], nothing()).await;
    assert_eq!(status, 200, "{body}");

    let missing = flob::Digest::from_bytes(b"never uploaded").into_string();
    let theirs = send(&h, "GET", &format!("/files/{}/{missing}", id(b.tenant)), &[OUTSIDER], nothing()).await;
    let none = send(&h, "GET", &format!("/files/{}/{missing}", id(b.other)), &[OUTSIDER], nothing()).await;
    let nobody = send(&h, "GET", &format!("/files/@nobody/{digest}"), &[OUTSIDER], nothing()).await;
    assert_eq!(theirs.0, 404, "{}", theirs.2);
    assert_eq!((none.0, &none.2), (theirs.0, &theirs.2));
    assert_eq!((nobody.0, &nobody.2), (theirs.0, &theirs.2));

    let (status, _, body) =
        send(&h, "POST", &format!("/files/{}", id(b.tenant)), &[OUTSIDER], sized("other's")).await;
    assert_eq!(status, 201, "{body}");
    b.assets
        .claim(&b.tenant, Some(&Asset::from_json(&uploaded(&body)).unwrap()))
        .await
        .expect("put in the namespace the path named");
    let (status, _, body) = send(&h, "POST", "/files/@acme", &[OUTSIDER], sized("by alias")).await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(b.download(b.tenant, uploaded(&body)["ref"]["digest"].as_str().unwrap()).await.as_deref(), Some("by alias"));
}

/// TestAPolicyDecidesTheFileMethods: an upload and a download are asked of
/// the tenant policy by their names, as any call is; and of the app's
/// interceptors, as any call is.
#[tokio::test]
async fn a_policy_decides_the_file_methods() {
    let b = build();
    let digest = uploaded(&serde_json::to_string(&b.uploaded_for(b.tenant, "already here").await).unwrap())["ref"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = asked.clone();
    let db = b.database(None).with_tenant_policy(move |_, method| {
        seen.lock().unwrap().push(method.to_owned());
        if method == "/payday.AssetService/Upload" {
            return Err(ConnectError::permission_denied(format!("{method}: not here")));
        }
        Ok(None)
    });
    let h = fleet::serve(db, "assets".into()).1.unwrap();
    let (status, _, body) = send(&h, "POST", "/files/", &[MEMBER], sized("x")).await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(code_of(&body), "permission_denied");
    let (status, _, body) =
        send(&h, "GET", &format!("/files/{}/{digest}", id(b.tenant)), &[MEMBER], nothing()).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        *asked.lock().unwrap(),
        ["/payday.AssetService/Upload", "/payday.AssetService/Download"]
    );

    let h = b.files(None);
    let (status, _, body) =
        send(&h, "POST", "/files/", &[MEMBER, ("x-refuse-file", "1")], sized("refused")).await;
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("application interceptor refused this file"), "{body}");
    let refused = flob::Digest::from_bytes(b"refused").into_string();
    assert!(b.assets.open(&b.tenant, &refused).await.is_err());
}

/// TestTheFileMethodsDrawOnTheCallersBucket: one limiter, the app's, and an
/// upload is a call of it as an RPC is.
#[tokio::test]
async fn the_file_methods_draw_on_the_callers_bucket() {
    let b = build();
    let digest = b.uploaded_for(b.tenant, "here").await["ref"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let limiter = paydirt_server::Limiter::new(paydirt_server::Rate {
        per_second: 0.001,
        burst: 2,
    })
    .unwrap();
    let db = b.database(None).with_rate(limiter);
    let (routes, files) = fleet::serve(db, "assets".into());
    let h = files.unwrap();
    let (transport, config) = paydirt_test::client(routes);
    let robots = RobotServiceClient::new(
        transport,
        config.with_default_header("authorization", http::HeaderValue::from_static("Bearer member")),
    );
    robots.list(request(json!({}))).await.unwrap();
    let (status, _, body) = send(&h, "POST", "/files/", &[MEMBER], sized("x")).await;
    assert_eq!(status, 201, "{body}");

    // Two of two: the upload took the second, so the RPC has none.
    let err = robots.list(request(json!({}))).await.err().unwrap();
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err}");
    let (status, _, body) =
        send(&h, "GET", &format!("/files/{}/{digest}", id(b.tenant)), &[MEMBER], nothing()).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(code_of(&body), "resource_exhausted");
}

/// TestAFileTooLargeOrOfAnotherTypeIsNotKept.
#[tokio::test]
async fn a_file_too_large_or_of_another_type_is_not_kept() {
    let b = build_with(
        Arc::new(flob::MemStores::new()),
        asset::Config {
            max_upload_size: 8,
            ..Default::default()
        },
    );
    let h = b.files(None);
    let content = "nine byte";
    let (status, headers, body) = send(&h, "POST", "/files/", &[MEMBER], sized(content)).await;
    assert_eq!(status, 413, "{body}");
    assert_eq!(code_of(&body), "resource_exhausted");
    // Refused before its body was read, whose rest is then not read either.
    assert_eq!(headers["connection"], "close");

    // Streamed, with no length to refuse it by: found out by reading.
    let streamed = paydirt_server::axum::body::Body::from_stream(futures_util::stream::iter([
        Ok::<_, std::io::Error>(bytes_of("nine ")),
        Ok(bytes_of("byte")),
    ]));
    let (status, _, body) = send(&h, "POST", "/files/", &[MEMBER], streamed).await;
    assert_eq!(status, 413, "{body}");

    let err = b
        .assets
        .claim(&b.tenant, Some(&Asset::from_json(&nowhere(content)).unwrap()))
        .await
        .err()
        .expect("nothing of it was kept");
    assert_eq!(err.into_connect().code, ErrorCode::FailedPrecondition);

    let (status, _, body) = send(
        &h,
        "POST",
        "/files/",
        &[MEMBER, ("content-type", "multipart/form-data; boundary=x")],
        sized("x"),
    )
    .await;
    assert_eq!(status, 415, "{body}");
}

fn bytes_of(s: &'static str) -> paydirt_server::axum::body::Bytes {
    paydirt_server::axum::body::Bytes::from_static(s.as_bytes())
}

/// TestAnUploadOutlastsTheCallTimeout: the gate admits a call, and a file
/// that takes longer to arrive than a call may is not cut by it -- here no
/// deadline is the file route's at all (`deadline_ms` is the Connect
/// service's); the body arrives over 360 ms.
#[tokio::test]
async fn an_upload_outlasts_the_call_timeout() {
    let b = build();
    let h = b.files(None);
    let slow = futures_util::stream::unfold(0, |n| async move {
        if n == 6 {
            return None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        Some((Ok::<_, std::io::Error>(bytes_of("slow ")), n + 1))
    });
    let (status, _, body) = send(
        &h,
        "POST",
        "/files/",
        &[MEMBER],
        paydirt_server::axum::body::Body::from_stream(slow),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    let kept = b
        .assets
        .claim(&b.tenant, Some(&Asset::from_json(&uploaded(&body)).unwrap()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.reference().unwrap().size, 30);
}

/// TestAFileIsNamedByAliasOrAsTheCallersOwn: `@acme` is the tenant of that
/// alias, by this app's own lookup, and `_` the caller's; each for an upload,
/// an ask and a download. An alias of nobody is a file that is not there, and
/// what the server writes holds the identifier.
#[tokio::test]
async fn a_file_is_named_by_alias_or_as_the_callers_own() {
    let b = build();
    let h = b.files(None);
    let content = "named by alias";
    let digest = flob::Digest::from_bytes(content.as_bytes()).into_string();
    let (status, _, body) = send(&h, "POST", "/files/@acme", &[MEMBER], sized(content)).await;
    assert_eq!(status, 201, "{body}");
    assert!(b.assets.open(&b.tenant, &digest).await.is_ok(), "in acme's namespace");

    for p in [
        format!("/files/@acme/{digest}"),
        format!("/files/_/{digest}"),
        b.assets.url(&b.tenant, &digest),
    ] {
        let (status, _, body) = send(&h, "GET", &p, &[MEMBER], nothing()).await;
        assert_eq!(status, 200, "{p}: {body}");
        assert_eq!(body, content);
    }

    let asked = flob::Digest::from_bytes(b"asked").into_string();
    let (status, _, body) = send(
        &h,
        "POST",
        "/files/@acme",
        &[MEMBER, ("content-type", "application/json")],
        sized(&json!({"ref":{"digest":asked,"size":"5"}}).to_string()),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({"upload":{"method":"POST","url":format!("/files/{}", id(b.tenant))}})
    );

    let missing = flob::Digest::from_bytes(b"nowhere").into_string();
    let none = send(&h, "GET", &b.assets.url(&b.tenant, &missing), &[MEMBER], nothing()).await;
    let nobody = send(&h, "GET", &format!("/files/@nobody/{digest}"), &[MEMBER], nothing()).await;
    assert_eq!(nobody.0, 404, "{}", nobody.2);
    assert_eq!((none.0, &none.2), (nobody.0, &nobody.2));

    let (status, _, body) = send(&h, "GET", &format!("/files/@acme/{digest}"), &[], nothing()).await;
    assert_eq!(status, 401, "{body}");
}

/// A represented call claims a file as it writes a row: where both of its
/// parties see the row's tenant (payday's `docs/guide/representing.md`). A
/// credential naming a person of `acme` and a caller of `other` writes no
/// row in `acme`, so claims nothing there; the same person with a caller of
/// `acme` writes the row and claims the file.
#[tokio::test]
async fn a_represented_call_claims_where_both_parties_see() {
    let b = build();
    let (device, person) = (paydirt_test::id(2, 310), paydirt_test::id(2, 311));
    let pair = |caller_tenant: [u8; 16]| {
        json!({"tenant":hex::encode(b.tenant),"actor":hex::encode(person),"caller":hex::encode(device),"caller_tenant":hex::encode(caller_tenant)})
    };
    let db = Database::from_store(
        b.store(),
        &json!({"member":hex::encode(b.tenant),"away":pair(b.other),"home":pair(b.tenant)}).to_string(),
    )
    .unwrap()
    .allow_general_writes(true)
    .with_assets(Some(b.assets.clone()));
    let (served, h) = fleet::serve(db, "assets".into());
    let h = h.expect("files are served");
    let (transport, config) = paydirt_test::client(served);
    let robots = |token: &str| {
        RobotServiceClient::new(
            transport.clone(),
            config.clone().with_default_header("authorization", http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap()),
        )
    };
    let a = json!({"embedded":STANDARD.encode("a represented call's manual")});
    let url = b.url(b.tenant, &nowhere("a represented call's manual"));
    let err = robots("away")
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-away","manual":a})))
        .await
        .err()
        .expect("a row in a tenant the caller does not see");
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
    let (status, _, body) = send(&h, "GET", &url, &[MEMBER], nothing()).await;
    assert_eq!(status, 404, "claimed by a write that was refused: {body}");
    let v = row(robots("home")
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-home","manual":a})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(v["manual"]["ref"]["url"], url);
    let (status, _, body) = send(&h, "GET", &url, &[MEMBER], nothing()).await;
    assert_eq!(status, 200, "{body}");
}

impl Built {
    /// A server of the app on a port of its own, its calls and its files at
    /// one address, as `serve` runs it; the address.
    async fn listening(&self, tenants: Option<Vec<[u8; 16]>>) -> String {
        let (routes, files) = fleet::serve(self.database(tenants), "assets".into());
        let files = fleet::storage::asset_routes(files.expect("a deployment with a store serves its files"));
        let host = paydirt_server::Host::bind_with_routes(
            "127.0.0.1:0".parse().unwrap(),
            Default::default(),
            "assets",
            routes,
            files,
        )
        .await
        .unwrap();
        let addr = host.local_addr().unwrap();
        tokio::spawn(paydirt::spin::Workers::default().run(
            paydirt::spin::Lease::Local,
            std::future::pending(),
            move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
        ));
        format!("http://{addr}")
    }
}

/// The file client of the server at `base`, as `token`, or as nobody.
fn files_of(base: &str, token: Option<&str>) -> asset::client::Client {
    let c = asset::client::Client::new(base).unwrap();
    match token {
        Some(t) => c.with_header("authorization", &format!("Bearer {t}")).unwrap(),
        None => c,
    }
}

/// TestTheGoClientGoesUpAndComesDown, of the Rust client: uploaded by the
/// client, written on a row by a call, read back, and downloaded by the
/// client the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_goes_up_and_comes_down() {
    use asset::client::Upload;
    let b = build();
    let base = b.listening(None).await;
    let c = files_of(&base, Some("member"));
    let content = b"how to keep a robot, from Rust";

    let up = c
        .upload_bytes(content, Upload::default().name("manual.txt").media_type("text/plain"))
        .await
        .unwrap();
    let s = b.served();
    let v = row(s
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":up.to_json()})))
        .await
        .unwrap()
        .into_owned());
    let got = row(s
        .robots
        .get(request(json!({"ref":{"id":v["id"]}})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(got["manual"]["name"], "manual.txt");
    assert_eq!(got["manual"]["mediaType"], "text/plain");
    let digest = up.reference().unwrap().digest.clone();
    assert_eq!(got["manual"]["ref"]["url"], b.assets.url(&b.tenant, &digest));

    let down = c.download(&Asset::from_json(&got["manual"]).unwrap()).await.unwrap();
    assert_eq!(down, content);
}

/// TestTheGoClientIsRefusedByCode, of the Rust client: each refusal is an
/// error of the code the server refused with -- no credential, too large, a
/// file not there -- and the write the upload was for is refused at its
/// field.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_is_refused_by_code() {
    use asset::client::Upload;
    let b = build_with(
        Arc::new(flob::MemStores::new()),
        asset::Config {
            max_upload_size: 8,
            ..Default::default()
        },
    );
    let base = b.listening(None).await;
    let c = files_of(&base, Some("member"));

    // no credential
    let err = files_of(&base, None).upload_bytes(b"x", Upload::default()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{err}");
    // too large
    let err = c.upload_bytes(b"nine byte", Upload::default()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted, "{err}");
    // a file not there
    let never = flob::Digest::from_bytes(b"never").into_string();
    let a = Asset::from_json(&json!({"ref":{"url":b.assets.url(&b.tenant, &never)}})).unwrap();
    let err = c.download(&a).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound, "{err}");
    // a name that is not one, at the write
    let up = c.upload_bytes(b"x", Upload::default().name("a/b")).await.unwrap();
    let err = b
        .served()
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":up.to_json()})))
        .await
        .err()
        .expect("a name that is not one");
    assert_eq!(err.code, ErrorCode::InvalidArgument, "{err}");
    assert_eq!(violated(&err), vec!["manual.name"]);
    assert_eq!(
        asset::client::violations(&err).into_iter().map(|(f, _)| f).collect::<Vec<_>>(),
        vec!["manual.name"]
    );
}

/// payday's `portrait_test.go`: a route of the app's own served through the
/// chain (`paydirt_server::webcall`), `GET /holders/{id}/portrait`, a
/// holder's picture as an image, served as `HolderService/Get`
/// (`fleet::portrait`). What is shown is that it is the same door the RPC is
/// -- the credential, the policy, the bucket, the access record and the frame
/// it makes -- and that what panics after the chain is answered as a call's
/// panic is.
mod portraits {
    use super::*;
    use paydirt_server::axum::{self, body::Body};
    use tower::ServiceExt;

    /// The bytes of a picture: enough of a PNG to be called one.
    pub(super) const A_FACE: &[u8] = b"\x89PNG\r\n\x1a\na face";

    /// The calls and the portrait route of a server on `db`, through one
    /// router.
    pub(super) struct Door {
        /// The calls, as the server answers them under the same serving.
        pub(super) rpc: axum::Router,
        pub(super) door: paydirt_server::webcall::Door,
        pub(super) http: axum::Router,
    }

    pub(super) fn door(db: Database) -> Door {
        door_serving(db, paydirt_server::Serving::default)
    }

    /// The same, with the server serving as `serving` says.
    pub(super) fn door_serving(db: Database, serving: impl Fn() -> paydirt_server::Serving) -> Door {
        let routes = Arc::new(fleet::serve(db.clone(), "portrait".into()).0);
        let door = paydirt_server::webcall::Door::new(routes.clone(), &serving()).unwrap();
        let rpc = paydirt_server::connect_service(routes, &serving()).unwrap();
        let http = fleet::portrait::routes(&db, &door);
        Door { rpc, door, http }
    }

    impl Door {
        /// `GET path` as `token`, or as nobody, from 127.0.0.1.
        pub(super) async fn get(&self, path: &str, headers: &[(&str, &str)]) -> (http::StatusCode, http::HeaderMap, Vec<u8>) {
            let mut r = http::Request::get(path);
            for (k, v) in headers {
                r = r.header(*k, *v);
            }
            let mut r = r.body(Body::empty()).unwrap();
            r.extensions_mut().insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
            let res = self.http.clone().oneshot(r).await.unwrap();
            let (parts, body) = res.into_parts();
            let b = axum::body::to_bytes(body, usize::MAX).await.unwrap();
            (parts.status, parts.headers, b.to_vec())
        }

        /// The RPC the route is served as, over Connect's JSON as a page
        /// calls it: what the route's refusals are held to.
        pub(super) async fn get_holder(&self, holder: [u8; 16], headers: &[(&str, &str)]) -> (http::StatusCode, String) {
            let mut r = http::Request::post(fleet::portrait::METHOD)
                .header("content-type", "application/json")
                .header("connect-protocol-version", "1");
            for (k, v) in headers {
                r = r.header(*k, *v);
            }
            let body = json!({"ref":{"id":STANDARD.encode(holder)},"select":{"portrait":true}}).to_string();
            let mut r = r.body(Body::from(body)).unwrap();
            r.extensions_mut().insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
            self.post(r).await
        }

        /// `method` over Connect's JSON with `body`, as a page calls it.
        pub(super) async fn rpc(&self, method: &str, body: Value, headers: &[(&str, &str)]) -> (http::StatusCode, String) {
            let mut r = http::Request::post(method)
                .header("content-type", "application/json")
                .header("connect-protocol-version", "1");
            for (k, v) in headers {
                r = r.header(*k, *v);
            }
            let mut r = r.body(Body::from(body.to_string())).unwrap();
            r.extensions_mut().insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
            self.post(r).await
        }

        async fn post(&self, r: http::Request<Body>) -> (http::StatusCode, String) {
            let res = self.rpc.clone().oneshot(r).await.unwrap();
            let (parts, body) = res.into_parts();
            let b = axum::body::to_bytes(body, usize::MAX).await.unwrap();
            (parts.status, String::from_utf8_lossy(&b).into_owned())
        }
    }

    impl Built {
        /// The portrait put on `holder` of `tenant`, as a write of theirs
        /// would, and the route's path for it.
        pub(super) async fn portrayed(&self, holder: [u8; 16], tenant: [u8; 16]) -> String {
            let (a, _) = self
                .assets
                .upload(&tenant, &mut futures_util::io::Cursor::new(A_FACE.to_vec()))
                .await
                .unwrap();
            let url = self.assets.url(&tenant, &a.reference().unwrap().digest);
            self.store()
                .call(
                    &Scope::Internal,
                    Call {
                        entity: "app.Holder".into(),
                        method: "Patch".into(),
                        request: json!({"ref":{"id":STANDARD.encode(holder)},"portrait":{"ref":{"digest":a.reference().unwrap().digest,"url":url}},"dateUpdatedForce":true}),
                    },
                )
                .unwrap();
            format!("/holders/{}/portrait", id(holder))
        }

        /// A holder of `tenant`, `admin`.
        pub(super) fn holder_of(&self, tenant: [u8; 16]) -> [u8; 16] {
            let v = self
                .store()
                .call(
                    &Scope::Internal,
                    Call {
                        entity: "app.Holder".into(),
                        method: "Add".into(),
                        request: json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":"admin"}),
                    },
                )
                .unwrap();
            STANDARD.decode(v["id"].as_str().unwrap()).unwrap().try_into().unwrap()
        }
    }
}

/// TestAPortraitIsTheHoldersGet: the picture, as an image, to whoever the
/// RPC shows the holder to; and to nobody else, in the RPC's words.
#[tokio::test]
async fn a_portrait_is_the_holders_get() {
    let b = build();
    let path = b.portrayed(b.holder, b.tenant).await;
    let them = b.holder_of(b.other);
    let theirs = b.portrayed(them, b.other).await;
    let d = portraits::door(b.database(None));

    let (status, h, body) = d.get(&path, &[MEMBER]).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(body, portraits::A_FACE);
    assert_eq!(h["content-type"], "image/png");
    assert_eq!(h["x-content-type-options"], "nosniff");

    // Another tenant's holder is one the wall does not show, so there is no
    // picture of them either -- in the words the RPC says it in.
    let (status, _, body) = d.get(&theirs, &[MEMBER]).await;
    let (code, rpc) = d.get_holder(them, &[MEMBER]).await;
    assert_eq!(code, 404, "{rpc}");
    assert_eq!(status, code);
    assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), serde_json::from_str::<Value>(&rpc).unwrap());

    // And to them, theirs.
    let (status, _, body) = d.get(&theirs, &[("authorization", "Bearer outsider")]).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    // A holder named another way is not one.
    let (status, _, _) = d.get(&path.to_uppercase().replace("/HOLDERS/", "/holders/").replace("/PORTRAIT", "/portrait"), &[MEMBER]).await;
    assert_eq!(status, 400);
}

/// TestAPortraitWithNoCredentialIsRefusedAsTheCallIs: the authentication is
/// the chain's, so the refusal is the call's, to the byte.
#[tokio::test]
async fn a_portrait_with_no_credential_is_refused_as_the_call_is() {
    let b = build();
    let path = b.portrayed(b.holder, b.tenant).await;
    let d = portraits::door(b.database(None));
    for headers in [&[][..], &[("authorization", "Bearer not a name")][..]] {
        let (status, h, body) = d.get(&path, headers).await;
        let (code, rpc) = d.get_holder(b.holder, headers).await;
        assert_eq!(code, 401, "{rpc}");
        assert_eq!(status, code);
        assert_eq!(h["content-type"], "application/json");
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), serde_json::from_str::<Value>(&rpc).unwrap());
    }
}

/// TestAPolicyThatRefusesTheGetRefusesThePortrait: the route is asked of the
/// policy by the RPC's name, so a rule about the RPC is a rule about it.
#[tokio::test]
async fn a_policy_that_refuses_the_get_refuses_the_portrait() {
    let b = build();
    let path = b.portrayed(b.holder, b.tenant).await;
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = asked.clone();
    let db = b.database(None).with_tenant_policy(move |_, method| {
        seen.lock().unwrap().push(method.to_owned());
        if method == fleet::portrait::METHOD {
            return Err(ConnectError::permission_denied(format!("{method}: not here")));
        }
        Ok(None)
    });
    let d = portraits::door(db);
    let (status, _, body) = d.get(&path, &[MEMBER]).await;
    let body = String::from_utf8_lossy(&body).into_owned();
    assert_eq!(status, 403, "{body}");
    assert_eq!(code_of(&body), "permission_denied");
    assert_eq!(*asked.lock().unwrap(), [fleet::portrait::METHOD]);
}

/// TestAPortraitDrawsOnTheCallersBucket: one limiter, the server's.
#[tokio::test]
async fn a_portrait_draws_on_the_callers_bucket() {
    let b = build();
    let path = b.portrayed(b.holder, b.tenant).await;
    let limiter = paydirt_server::Limiter::new(paydirt_server::Rate {
        per_second: 0.001,
        burst: 2,
    })
    .unwrap();
    let d = portraits::door(b.database(None).with_rate(limiter));
    let (code, body) = d.get_holder(b.holder, &[MEMBER]).await;
    assert_eq!(code, 200, "{body}");
    let (status, _, _) = d.get(&path, &[MEMBER]).await;
    assert_eq!(status, 200);

    // Two of two: the portrait took the second, so neither has another.
    let (code, body) = d.get_holder(b.holder, &[MEMBER]).await;
    assert_eq!(code, 429, "{body}");
    let (status, _, body) = d.get(&path, &[MEMBER]).await;
    let body = String::from_utf8_lossy(&body).into_owned();
    assert_eq!(status, 429, "{body}");
    assert_eq!(code_of(&body), "resource_exhausted");
}

/// TestAPortraitIsOnTheAccessRecord: a picture of somebody is their data, and
/// the record has the request under the RPC it was served as, of whom, and
/// from where.
#[tokio::test]
async fn a_portrait_is_on_the_access_record() {
    let b = build();
    let path = b.portrayed(b.holder, b.tenant).await;
    // The trail, which keeps the access record.
    let store = b
        .fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .with_trail(
            serde_json::from_value(json!({"default":"value","access":true})).unwrap(),
            DESCRIPTORS,
            ADMISSION_SCHEMA,
        )
        .unwrap();
    let db = Database::from_store(store, &json!({"member":hex::encode(b.tenant)}).to_string())
        .unwrap()
        .with_assets(Some(b.assets.clone()));
    let d = portraits::door(db.clone());
    let records = |db: &Database| {
        let _ = db;
        b.store()
            .call(
                &Scope::Internal,
                Call {
                    entity: "app.Access".into(),
                    method: "List".into(),
                    request: json!({"size": 1000}),
                },
            )
            .unwrap()["items"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    };
    db.flush_access().await.unwrap();
    let before = records(&db).len();
    let (status, _, _) = d.get(&path, &[MEMBER]).await;
    assert_eq!(status, 200);
    db.flush_access().await.unwrap();
    let rs = records(&db);
    let rs = &rs[before..];
    assert_eq!(rs.len(), 1, "{rs:?}");
    let r = &rs[0];
    assert_eq!(r["kind"], "read", "{r}");
    assert_eq!(r["action"], fleet::portrait::METHOD);
    assert_eq!(r["result"], "ok");
    assert_eq!(r["subjects"], json!([STANDARD.encode(b.holder)]));
    let detail = <fleet::proto::payday::AccessDetail as buffa::Message>::decode_from_slice(
        &STANDARD.decode(r["value"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert!(!detail.address.is_empty(), "where the request came from");
}

/// TestAPanicAfterTheChainIsAnsweredAsACallsIs: the file is opened once the
/// chain has answered, outside it, and what panics there is said on the log
/// under the method and answered Internal, as a call's panic is -- not a
/// connection dropped with nothing said.
#[tokio::test]
async fn a_panic_after_the_chain_is_answered_as_a_calls_is() {
    use std::sync::atomic::AtomicBool;
    static HEARD: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    /// Stores whose files panic as they are opened, once told to.
    struct Opening(flob::MemStores, Arc<AtomicBool>);
    impl flob::Stores for Opening {
        fn store(&self, id: &str) -> Arc<dyn flob::Store> {
            Arc::new(OpeningStore(self.0.store(id), self.1.clone()))
        }
    }
    struct OpeningStore(Arc<dyn flob::Store>, Arc<AtomicBool>);
    impl flob::Store for OpeningStore {
        fn add<'a>(&'a self, meta: flob::AddMeta, reader: &'a mut dyn flob::Source) -> flob::BoxFuture<'a, flob::Result<flob::Meta>> {
            self.0.add(meta, reader)
        }
        fn stat<'a>(&'a self, d: &'a flob::Digest) -> flob::BoxFuture<'a, flob::Result<flob::Info>> {
            self.0.stat(d)
        }
        fn open<'a>(&'a self, d: &'a flob::Digest) -> flob::BoxFuture<'a, flob::Result<(Box<dyn flob::BlobReader>, flob::Info)>> {
            if self.1.load(Ordering::SeqCst) {
                panic!("a store that opens nothing");
            }
            self.0.open(d)
        }
        fn label<'a>(&'a self, d: &'a flob::Digest, l: flob::Labels) -> flob::BoxFuture<'a, flob::Result<()>> {
            self.0.label(d, l)
        }
        fn erase<'a>(&'a self, d: &'a flob::Digest) -> flob::BoxFuture<'a, flob::Result<()>> {
            self.0.erase(d)
        }
    }
    paydirt::log::hear(|line| HEARD.lock().unwrap().push(line.to_owned()));
    let panics = Arc::new(AtomicBool::new(false));
    let b = build_on(Arc::new(Opening(flob::MemStores::new(), panics.clone())));
    let path = b.portrayed(b.holder, b.tenant).await;
    let d = portraits::door(b.database(None));

    panics.store(true, Ordering::SeqCst);
    let (status, _, body) = d.get(&path, &[MEMBER]).await;
    let body = String::from_utf8_lossy(&body).into_owned();
    assert_eq!(status, 500, "{body}");
    assert_eq!(code_of(&body), "internal");
    assert!(body.contains("\"internal error\""), "the words a call's panic is answered with: {body}");
    let heard = HEARD.lock().unwrap().join("\n");
    assert!(heard.contains("panic"), "{heard}");
    assert!(heard.contains(fleet::portrait::METHOD), "{heard}");
    assert!(heard.contains("a store that opens nothing"), "{heard}");
}

/// A route's call is held to the deadline the server holds a call to: a
/// handler slower than it is answered DeadlineExceeded through the door as
/// through the RPC, in the same words; one within it is answered.
#[tokio::test]
async fn a_routes_call_is_held_to_the_calls_deadline() {
    use paydirt_server::axum::{http, response::IntoResponse};
    const PAUSE: &str = "/app.RobotService/Pause";
    let b = build();
    let d = portraits::door_serving(b.database(None), || paydirt_server::Serving {
        deadline_ms: Some(200),
        ..Default::default()
    });
    let call = |ms: i32| {
        let mut r = http::Request::get("/slow").header(MEMBER.0, MEMBER.1).body(()).unwrap();
        r.extensions_mut().insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
        let (parts, _) = r.into_parts();
        let message = buffa::Message::encode_to_vec(&fleet::proto::app::StreamNumber {
            value: ms,
            ..Default::default()
        });
        let door = d.door.clone();
        async move { door.call(&parts, PAUSE, message.into()).await }
    };

    let called = call(10).await.expect("a call within the deadline is answered");
    let n = <fleet::proto::app::StreamNumber as buffa::Message>::decode_from_slice(&called.message).unwrap();
    assert_eq!(n.value, 10);

    let refused = call(1500).await.expect_err("a call past the deadline is not answered");
    assert_eq!(refused.error.code, ErrorCode::DeadlineExceeded);
    let res = refused.into_response();
    let status = res.status();
    let body = axum_body(res).await;
    let (code, rpc) = d.rpc(PAUSE, json!({"value": 1500}), &[MEMBER]).await;
    assert_eq!(code_of(&rpc), "deadline_exceeded", "{rpc}");
    assert_eq!(status, code);
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), serde_json::from_str::<Value>(&rpc).unwrap());
}

async fn axum_body(res: paydirt_server::axum::response::Response) -> String {
    let b = paydirt_server::axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
    String::from_utf8_lossy(&b).into_owned()
}

/// The files of `asset_config` as `serve` opens them, on the fixture's
/// database: connected to as the app's own database is.
async fn files_in(fixture: &paydirt_test::Fixture, config: &asset::Config) -> Result<Option<Arc<Store>>, String> {
    config.store_in(Some(paydirt_store::files_connector(&fixture.url()))).await
}

fn in_database() -> asset::Config {
    asset::Config {
        database: true,
        ..Default::default()
    }
}

/// TestAServerWhoseFilesHaveNoTablesDoesNotStart: under `assets.database`
/// the files' tables are made as the server opens the database, as the app's
/// own are, after the app's: a database with the app's tables and none of
/// the files' gets them as it starts. Tables of a layout this build does not
/// know are refused as it starts, naming them, and the server does not
/// start; the same database with them made serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_whose_files_tables_are_not_its_own_does_not_start() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    fixture.store(MODEL, POLICIES).unwrap();
    assert_eq!(fixture.count("flob_meta"), None, "no table of the files'");

    fixture.execute("CREATE TABLE flob_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL); INSERT INTO flob_meta (k, v) VALUES ('schema', '0');");
    let err = files_in(&fixture, &in_database()).await.err().expect("tables of another layout");
    assert!(err.contains("assets.database"), "{err}");
    assert!(err.contains("not this build's"), "{err}");
    assert!(err.contains("flob_"), "{err}");

    fixture.execute("DROP TABLE flob_meta;");
    let assets = files_in(&fixture, &in_database()).await.unwrap().expect("a store");
    check_assets(Some(&assets)).unwrap();
    for table in ["flob_blob", "flob_chunk", "flob_ref", "flob_meta"] {
        assert!(fixture.count(table).is_some(), "{table} was not made");
    }
}

/// TestFilesElsewhereAreAskedNothing: a directory has nothing to make in the
/// database, which is not connected to; and memory is handed in, with no
/// database to ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn files_elsewhere_are_asked_nothing() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    fixture.store(MODEL, POLICIES).unwrap();
    let dir = std::env::temp_dir().join(format!("files-{}", uuid::Uuid::now_v7()));
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    let url = fixture.url();
    let connect: flob::SqlConnector = Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        paydirt_store::files_connector(&url)()
    });
    let config = asset::Config {
        dir: Some(dir.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let assets = config.store_in(Some(connect)).await.unwrap().expect("the directory's");
    check_assets(Some(&assets)).unwrap();
    let memory = asset::Config::default().on(Arc::new(flob::MemStores::new())).unwrap();
    check_assets(Some(&memory)).unwrap();
    assert_eq!(asked.load(Ordering::SeqCst), 0, "the database was asked");
    assert_eq!(fixture.count("flob_meta"), None);
    let _ = std::fs::remove_dir_all(dir);
}

/// TestTheFilesAreKeptInOnePlace: a directory and the database both is
/// refused as the server starts, naming both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_files_are_kept_in_one_place() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let config = asset::Config {
        dir: Some(std::env::temp_dir().to_string_lossy().into_owned()),
        database: true,
        ..Default::default()
    };
    let err = files_in(&fixture, &config).await.err().expect("both");
    assert!(err.contains("assets.dir and assets.database"), "{err}");
    let err = in_database().store().err().expect("no database to keep them in");
    assert!(err.contains("assets.database"), "{err}");
}

/// TestAFileInTheDatabaseIsInItsTablesForTheNextProcess: under
/// `database: true` an upload and the row's claim are rows beside the app's,
/// and a second process on the same database -- the next start, or another
/// replica -- serves the file the first was sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_in_the_database_is_in_its_tables_for_the_next_process() {
    use asset::client::Upload;
    let mut b = build();
    assert_eq!(b.fixture.count("flob_meta"), None, "no table before the server opens the database");
    b.assets = files_in(&b.fixture, &in_database()).await.unwrap().unwrap();

    let content = b"a file kept beside the rows";
    let c = files_of(&b.listening(None).await, Some("member"));
    let up = c.upload_bytes(content, Upload::default().name("manual.txt")).await.unwrap();
    let v = row(b
        .served()
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":up.to_json()})))
        .await
        .unwrap()
        .into_owned());
    assert_eq!(b.fixture.count("flob_ref"), Some(1), "the upload's, which the claim found where it was");
    assert_eq!(b.fixture.count("flob_blob"), Some(1), "one copy of the bytes");

    let again = Built {
        assets: files_in(&b.fixture, &in_database()).await.unwrap().unwrap(),
        ..b
    };
    let c = files_of(&again.listening(None).await, Some("member"));
    let down = c.download(&Asset::from_json(&v["manual"]).unwrap()).await.unwrap();
    assert_eq!(down, content);
}

/// TestARowKeepsThePathItWasWrittenAt: the path of `assets.path` is in each
/// row's URL, so one written under another is served by nothing here -- and its
/// file is held all the same -- until the row is written again with the file it
/// holds, which gives it the URL of now.
#[tokio::test]
async fn a_row_keeps_the_path_it_was_written_at() {
    let stores: Arc<dyn flob::Stores> = Arc::new(flob::MemStores::new());
    let old = asset::Config {
        path: Some("/assets/".into()),
        ..Default::default()
    };
    let mut b = build_with(stores.clone(), old);
    let (status, _, body) = send(&b.files(None), "POST", "/assets/", &[MEMBER], sized("a manual")).await;
    assert_eq!(status, 201, "{body}");
    let manual = uploaded(&body);
    let v = row(b
        .served()
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm-01","manual":manual})))
        .await
        .unwrap()
        .into_owned());
    let old = v["manual"]["ref"]["url"].as_str().unwrap().to_owned();
    assert!(old.starts_with("/assets/"), "{old}");

    // The next start of the server, on the same database and files.
    b.assets = asset::Config::default().on(stores).unwrap();
    let (s, h) = (b.served(), b.files(None));
    let got = row(s.robots.get(request(json!({"ref":{"id":v["id"]}}))).await.unwrap().into_owned());
    assert_eq!(got["manual"]["ref"]["url"], old, "the row keeps the URL it was written with");
    let (status, _, body) = send(&h, "GET", &old, &[MEMBER], nothing()).await;
    assert_eq!(status, 404, "{body}");
    let digest = manual["ref"]["digest"].as_str().unwrap();
    let (_, kept) = b.database(None).asset_erase(&b.tenant, &[digest]).await.unwrap();
    assert_eq!(kept, [digest], "a row of the old path refers to its file");

    let v = row(s
        .robots
        .patch(request(json!({"ref":{"id":v["id"]},"manual":got["manual"],"dateUpdatedForce":true})))
        .await
        .unwrap()
        .into_owned());
    let now = v["manual"]["ref"]["url"].as_str().unwrap();
    assert!(now.starts_with("/files/"), "{now}");
    let (status, _, body) = send(&h, "GET", now, &[MEMBER], nothing()).await;
    assert_eq!((status.as_u16(), body.as_str()), (200, "a manual"));
}

/// TestAServerWhoseBucketSignsNoUploadDoesNotStart, of the app's own server:
/// a bucket that refuses what it is asked is found out as the server starts,
/// unless the deployment takes the uploads itself; one that gives no answer is
/// no reason not to start.
#[test]
fn a_server_whose_bucket_signs_no_upload_does_not_start() {
    use std::io::{BufRead, BufReader, Read, Write};
    // A bucket that answers every write with `status`.
    let bucket = |status: u16| {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        std::thread::spawn(move || {
            for c in l.incoming() {
                let mut r = BufReader::new(c.unwrap());
                let (mut length, mut line) = (0, String::new());
                while r.read_line(&mut line).unwrap_or(0) > 2 {
                    if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap();
                    }
                    line.clear();
                }
                let _ = r.read_exact(&mut vec![0; length]);
                let _ = write!(r.get_mut(), "HTTP/1.1 {status} Refused\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            }
        });
        at
    };
    // What the server said if it did not start, and none if it serves.
    let refused = |status: u16, through: bool| -> Option<String> {
        let dir = std::env::temp_dir().join(format!("fleet-bucket-{}", id(paydirt::mint(1))));
        std::fs::create_dir_all(&dir).unwrap();
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut config: Value = serde_json::from_slice(&std::fs::read(root.join("app.json")).unwrap()).unwrap();
        config["assets"] = json!({"upload_through_server": through});
        std::fs::write(dir.join("app.json"), config.to_string()).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let mut server = std::process::Command::new(env!("CARGO_BIN_EXE_fleet"))
            .current_dir(&dir)
            .env("DATABASE_URL", dir.join("app.db"))
            .env("PAYDIRT_LISTEN", port.to_string())
            .env("FLEET_S3", bucket(status))
            .env("PAYDIRT_PRINCIPALS", "{}")
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        for _ in 0..600 {
            if server.try_wait().unwrap().is_some() {
                let mut said = String::new();
                server.stderr.take().unwrap().read_to_string(&mut said).unwrap();
                return Some(said);
            }
            if std::net::TcpStream::connect(port).is_ok() {
                server.kill().unwrap();
                server.wait().unwrap();
                return None;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        server.kill().unwrap();
        panic!("neither served nor stopped");
    };
    let why = refused(403, false).expect("it served");
    assert!(why.contains("403") && why.contains("assets.upload_through_server: true"), "{why}");
    assert_eq!(refused(403, true), None);
    assert_eq!(refused(503, false), None);
}

/// TestEraseNowOnABucket: the same as [erase_now_passes_over_what_a_row_refers_to]
/// where the files are in a bucket a client uploads straight to. What goes is
/// gone for a claim too, though the same bytes were sent again and wait in the
/// bucket for a row, or never had one. On the bucket PAYDIRT_TEST_S3 names.
#[tokio::test]
async fn erase_now_on_a_bucket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok(raw) = std::env::var("PAYDIRT_TEST_S3") else {
        assert!(std::env::var_os("CI").is_none(), "CI names a bucket");
        return eprintln!("skipped: PAYDIRT_TEST_S3 is not set");
    };
    let (auth, at) = raw.strip_prefix("http://").unwrap().split_once('@').unwrap();
    let ((key, secret), (host, bucket)) = (auth.split_once(':').unwrap(), at.split_once('/').unwrap());
    let stores = Arc::new(
        flob::S3Stores::new(flob::S3Config {
            endpoint: format!("http://{host}"),
            bucket: bucket.into(),
            prefix: format!("fleet-{}", id(paydirt::mint(1))),
            path_style: true,
            credentials: Some(Arc::new(flob::Credentials {
                access_key_id: key.into(),
                secret_access_key: secret.into(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .unwrap(),
    );
    let b = build_on(stores);
    // A request that sends `content` straight to the bucket for the tenant, as
    // an ask answers one.
    let sign = async |content: &str| {
        let d = flob::Digest::from_bytes(content.as_bytes());
        match b.assets.ask(&b.tenant, &d, content.len() as i64).await.unwrap() {
            asset::Ticket::Upload { method, url, headers, .. } => {
                let path = url.strip_prefix(&format!("http://{host}")).expect("straight to the bucket");
                let mut r = format!("{method} {path} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n");
                for (k, v) in headers {
                    r += &format!("{k}: {v}\r\n");
                }
                if !r.contains("content-length: ") {
                    r += &format!("content-length: {}\r\n", content.len());
                }
                (d.into_string(), format!("{r}\r\n{content}"))
            }
            held => panic!("{held:?}"),
        }
    };
    let send = async |request: &str| {
        let mut c = tokio::net::TcpStream::connect(host).await.unwrap();
        c.write_all(request.as_bytes()).await.unwrap();
        let mut said = String::new();
        c.read_to_string(&mut said).await.unwrap();
        assert!(said.starts_with("HTTP/1.1 200"), "{said}");
    };
    let claim = async |d: &str| {
        let a = Asset::from_json(&json!({"ref":{"digest":d}})).unwrap();
        b.assets.claim(&b.tenant, Some(&a)).await.map_err(|e| e.code)
    };

    let (held, sent) = sign("a manual a robot refers to").await;
    send(&sent).await;
    b.served()
        .robots
        .add(request(json!({"tenant":b.tenant_ref(),"alias":"arm","manual":{"ref":{"digest":held}}})))
        .await
        .unwrap();
    let (gone, sent) = sign("a portrait of a person forgotten").await;
    send(&sent).await;
    claim(&gone).await.unwrap();
    send(&sent).await;
    let (never, sent) = sign("a portrait no row was written for").await;
    send(&sent).await;

    let (erased, kept) = b
        .database(None)
        .asset_erase(&b.tenant, &[&held, &gone, &never])
        .await
        .unwrap();
    assert_eq!(erased, [gone.clone(), never.clone()]);
    assert_eq!(kept, [held.clone()]);
    for d in [&gone, &never] {
        assert_eq!(claim(d).await.unwrap_err(), ErrorCode::FailedPrecondition);
    }
    claim(&held).await.unwrap();
}

/// TestAFileIsItsOwnTenantsToReach: the app's handler told nothing. A caller of
/// another tenant is refused acme's file by its URL and an upload to acme's
/// namespace, as what is not there, though its policy lets it read acme's rows;
/// acme's own caller reaches both.
#[tokio::test]
async fn a_file_is_its_own_tenants_to_reach() {
    let b = build();
    let h = b.files(Some(vec![b.tenant, b.other]));
    let acme = format!("/files/{}", id(b.tenant));
    let (status, _, body) = send(&h, "POST", &acme, &[MEMBER], sized("acme's")).await;
    assert_eq!(status, 201, "{body}");
    let at = b.url(b.tenant, &uploaded(&body));

    let (status, _, body) = send(&h, "GET", &at, &[MEMBER], nothing()).await;
    assert_eq!((status.as_u16(), body.as_str()), (200, "acme's"));
    let (status, _, body) = send(&h, "GET", &at, &[OUTSIDER], nothing()).await;
    assert_eq!(status, 404, "{body}");
    let (status, _, body) = send(&h, "POST", &acme, &[OUTSIDER], sized("other's")).await;
    assert_eq!(status, 404, "{body}");
}

/// TestAFileIsHeldToTheTenantsTheAppSays: an upload to the caller's own tenant,
/// and a download from any the wall lets it see. A caller of another tenant is
/// refused acme's file by its URL and by `@acme`, as a file that is not there,
/// and its upload to acme's namespace as a tenant that is not there; its own
/// namespace is as before. Given a policy that lets it see acme, it downloads
/// acme's file, and still does not upload to it. The policy is asked by the
/// method, so what it lets a download see is not what it lets a List see.
#[tokio::test]
async fn a_file_is_held_to_the_tenants_the_app_says() {
    let b = build();
    let rule = || asset::by_method(asset::own_tenant(), asset::in_scope());
    let h = b.files(None).with_tenant_rule(rule());
    let (status, _, body) = send(&h, "POST", "/files/@acme", &[MEMBER], sized("acme's")).await;
    assert_eq!(status, 201, "{body}");
    let kept = uploaded(&body);
    let (at, digest) = (b.url(b.tenant, &kept), kept["ref"]["digest"].as_str().unwrap());

    let missing = flob::Digest::from_bytes(b"never uploaded").into_string();
    let own = id(b.other);
    let (_, _, not_held) = send(&h, "GET", &format!("/files/{own}/{missing}"), &[OUTSIDER], nothing()).await;
    for p in [at.clone(), format!("/files/@acme/{digest}"), b.assets.url(&b.tenant, &missing)] {
        let (status, _, body) = send(&h, "GET", &p, &[OUTSIDER], nothing()).await;
        assert_eq!((status.as_u16(), &body), (404, &not_held), "{p}: as a file that is not there");
    }

    let acme = format!("/files/{}", id(b.tenant));
    let (_, _, no_tenant) = send(&h, "POST", "/files/@nobody", &[OUTSIDER], sized("x")).await;
    let (status, _, body) = send(&h, "POST", &acme, &[OUTSIDER], sized("other's")).await;
    assert_eq!((status.as_u16(), body), (404, no_tenant));
    let others = nowhere("other's");
    assert!(b.download(b.tenant, others["ref"]["digest"].as_str().unwrap()).await.is_none(), "nothing came into acme's namespace");

    for p in ["/files/_".to_owned(), "/files/@other".into(), format!("/files/{own}")] {
        let (status, _, body) = send(&h, "POST", &p, &[OUTSIDER], sized("other's own")).await;
        assert!([200, 201].contains(&status.as_u16()), "{p}: {status}: {body}");
    }
    let mine = flob::Digest::from_bytes(b"other's own").into_string();
    let (status, _, body) = send(&h, "GET", &format!("/files/_/{mine}"), &[OUTSIDER], nothing()).await;
    assert_eq!(status, 200, "{body}");

    let both = vec![b.tenant, b.other];
    let seeing = |method: &'static str| {
        let both = both.clone();
        let db = b.database(None).with_tenant_policy(move |_, m| Ok((m == method).then(|| both.clone())));
        fleet::serve(db, "assets".into()).1.unwrap().with_tenant_rule(rule())
    };
    let h = seeing("/payday.AssetService/Download");
    let (status, _, body) = send(&h, "GET", &at, &[OUTSIDER], nothing()).await;
    assert_eq!((status.as_u16(), body.as_str()), (200, "acme's"));
    let (status, _, body) = send(&h, "POST", &acme, &[OUTSIDER], sized("other's")).await;
    assert_eq!(status, 404, "an upload is its own tenant's: {body}");
    let h = seeing("/app.RobotService/List");
    let (status, _, body) = send(&h, "GET", &at, &[OUTSIDER], nothing()).await;
    assert_eq!(status, 404, "the scope is the file method's: {body}");
}

/// Not a port: `asset::in_scope` is asked of the tenants a represented call was
/// left with, which are both parties', and of a credential's grant.
#[tokio::test]
async fn a_represented_call_reaches_the_files_both_parties_see() {
    let b = build();
    let (device, person) = (paydirt_test::id(2, 310), paydirt_test::id(2, 311));
    let pair = |caller_tenant: [u8; 16]| {
        json!({"tenant":hex::encode(b.tenant),"actor":hex::encode(person),"caller":hex::encode(device),"caller_tenant":hex::encode(caller_tenant)})
    };
    let people = json!({"away":pair(b.other),"home":pair(b.tenant)}).to_string();
    let db = Database::from_store(b.store(), &people).unwrap().with_assets(Some(b.assets.clone()));
    let h = fleet::serve(db, "assets".into()).1.unwrap().with_tenant_rule(asset::in_scope());
    let at = b.url(b.tenant, &b.uploaded_for(b.tenant, "acme's").await);
    for (who, want) in [("Bearer home", 200), ("Bearer away", 404)] {
        let (status, _, body) = send(&h, "GET", &at, &[("authorization", who)], nothing()).await;
        assert_eq!(status, want, "{who}: {body}");
    }
}

/// The cookie of a session this server does not know, on the file route as on
/// a call: where the deployment made the download public it is served as nobody
/// is, and the cookie is cleared on the answer, a refusal's too; the upload,
/// which is not, is refused with it cleared.
#[tokio::test]
async fn a_file_nobody_may_read_is_served_beside_a_session_that_is_gone() {
    let b = build();
    let sessions = serde_json::from_value(json!({"sessions": true})).unwrap();
    let db = b.database(None).with_authentication(sessions).unwrap();
    let h = fleet::serve_public(db, "assets".into(), &["/payday.AssetService/Download"])
        .1
        .unwrap()
        .with_tenant_rule(asset::any_tenant());
    let content = "anybody's";
    let a = b.uploaded_for(b.tenant, content).await;
    let digest = a["ref"]["digest"].as_str().unwrap();
    let at = format!("/files/{}/{digest}", id(b.tenant));
    let missing = flob::Digest::from_bytes(b"never uploaded").into_string();
    let none = format!("/files/{}/{missing}", id(b.tenant));

    let gone = ("cookie", "__Host-pd_session=gone");
    let cleared = "__Host-pd_session=; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=0";
    for (path, status) in [(&at, 200), (&none, 404)] {
        let nobody = send(&h, "GET", path, &[], nothing()).await;
        assert_eq!(nobody.0, status, "{}", nobody.2);
        assert!(!nobody.1.contains_key("set-cookie"));
        let r = send(&h, "GET", path, &[gone], nothing()).await;
        assert_eq!((r.0, &r.2), (nobody.0, &nobody.2));
        let set: Vec<_> = r.1.get_all("set-cookie").iter().collect();
        assert_eq!(set, [cleared], "{path}");
    }
    let r = send(&h, "POST", "/files/", &[gone], sized(content)).await;
    assert_eq!(r.0, 401, "{}", r.2);
    assert_eq!(r.1["set-cookie"], cleared);
}
