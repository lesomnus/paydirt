#![cfg(feature = "client")]
//! payday's files inside a column (payday#510,
//! `internal/apptest/cmd/asset_nested_test.go`), through this app's own router:
//! `Robot.picture` a message with a file and a list of variants each with one,
//! `Robot.photos` a list of files and `Robot.sheets` a map of them; and
//! `Robot.portrait`, payday's own `EditableImage` (`asset_image_test.go`). A
//! test a test, each named after the one it ports. The files are put in the
//! store as an upload would put them.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, ErrorCode};
use fleet::{
    services::app::RobotServiceClient,
    transport::{ADMISSION_SCHEMA, Database, MODEL, POLICIES},
};
use futures_util::TryStreamExt;
use paydirt::asset::{self, Store, flob};
use paydirt_store::{Call, Scope};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

const DESCRIPTORS: &[u8] =
    include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/generated/storage/descriptors.binpb"));
const ELSEWHERE: &str = "https://elsewhere.example/x";

/// flob stores that count how often a namespace is used: whether a write
/// touched the store at all.
struct Counted(flob::MemStores, Arc<AtomicUsize>);
impl flob::Stores for Counted {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.store(id)
    }
}

type Robots =
    RobotServiceClient<connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>>;

/// A deployment of this app with two tenants and a member of the first, whose
/// trail keeps the value of each write.
struct Built {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    other: [u8; 16],
    assets: Arc<Store>,
    used: Arc<AtomicUsize>,
}

fn key(id: [u8; 16]) -> Value {
    json!({"id":STANDARD.encode(id)})
}

fn build() -> Built {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let (tenant, other) = (paydirt_test::id(1, 300), paydirt_test::id(1, 301));
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    for (id, alias) in [(tenant, "acme"), (other, "other")] {
        let row = json!({"id":STANDARD.encode(id),"alias":alias});
        store.seed(vec![("app.Tenant".into(), row)]).unwrap();
    }
    let used = Arc::new(AtomicUsize::new(0));
    let stores = Arc::new(Counted(flob::MemStores::new(), used.clone()));
    let assets = asset::Config::default().on(stores).unwrap();
    Built { fixture, tenant, other, assets, used }
}

impl Built {
    /// A server's database, whose caller sees `tenants`.
    fn database(&self, tenants: Vec<[u8; 16]>) -> Database {
        let trail = serde_json::from_value(json!({"default":"value"})).unwrap();
        let store = self.fixture.store(MODEL, POLICIES).unwrap();
        let store = store.with_trail(trail, DESCRIPTORS, ADMISSION_SCHEMA).unwrap();
        Database::from_store(store, &json!({"member":hex::encode(self.tenant)}).to_string())
            .unwrap()
            .allow_general_writes(true)
            .with_assets(Some(self.assets.clone()))
            .with_tenant_policy(move |_, _| Ok(Some(tenants.clone())))
    }

    fn robots(&self, tenants: Vec<[u8; 16]>) -> Robots {
        let router = fleet::router(self.database(tenants), "nested".into());
        let (transport, config) = paydirt_test::client(router);
        let member = http::HeaderValue::from_static("Bearer member");
        RobotServiceClient::new(transport, config.with_default_header("authorization", member))
    }

    /// `content` as an upload for `tenant` puts it, and the asset a request
    /// writes for it, with a URL of the caller's choosing.
    async fn uploaded_for(&self, tenant: [u8; 16], content: &str) -> Value {
        let mut b = futures_util::io::Cursor::new(content.as_bytes().to_vec());
        let (a, _) = self.assets.upload(&tenant, &mut b).await.unwrap();
        json!({"ref":{"digest":a.reference().unwrap().digest,"url":ELSEWHERE}})
    }
    async fn uploaded(&self, content: &str) -> Value {
        self.uploaded_for(self.tenant, content).await
    }

    fn url(&self, tenant: [u8; 16], a: &Value) -> String {
        self.assets.url(&tenant, digest(a))
    }

    /// `a` as a row of the member's tenant keeps it once claimed.
    fn claimed(&self, a: &Value, content: &str) -> Value {
        let mut a = a.clone();
        a["ref"]["url"] = json!(self.url(self.tenant, &a));
        a["ref"]["size"] = json!(content.len().to_string());
        a
    }

    fn call(&self, method: &str, request: Value) -> Value {
        let call = Call { entity: "app.Robot".into(), method: method.into(), request };
        self.fixture.store(MODEL, POLICIES).unwrap().call(&Scope::Internal, call).unwrap()
    }

    fn row(&self, id: &Value) -> Value {
        self.call("Get", json!({"ref":{"id":id}}))
    }

    /// How many places of the rows hold each file, every one the member's
    /// tenant's.
    async fn counts(&self) -> BTreeMap<String, usize> {
        let refs = self.database(vec![self.tenant]);
        let refs: Vec<asset::Held> = refs.asset_refs().try_collect().await.unwrap();
        let mut out = BTreeMap::new();
        for r in refs {
            assert_eq!(r.tenant, Some(self.tenant));
            *out.entry(r.digest).or_default() += 1;
        }
        out
    }

    /// Erases `files` now, and answers which went and which a row held.
    async fn erase(&self, files: &[&Value]) -> (Vec<String>, Vec<String>) {
        let digests: Vec<_> = files.iter().map(|a| digest(a)).collect();
        let db = self.database(vec![self.tenant]);
        let (erased, kept) = db.asset_erase(&self.tenant, &digests).await.unwrap();
        for (all, there) in [(&erased, false), (&kept, true)] {
            for d in all {
                assert_eq!(self.assets.held(&self.tenant, d).await.is_ok(), there, "{d}");
            }
        }
        (erased, kept)
    }
}

/// `$method` of the robots with `$request`: the answer as JSON.
macro_rules! call {
    ($robots:expr, $method:ident, $request:expr) => {
        $robots
            .$method(serde_json::from_value($request).unwrap())
            .await
            .map(|v| serde_json::to_value(v.into_owned()).unwrap())
    };
}

fn digest(a: &Value) -> &str {
    a["ref"]["digest"].as_str().unwrap()
}
fn digests(of: &[&Value]) -> Vec<String> {
    of.iter().map(|a| digest(a).to_owned()).collect()
}

/// A file nothing was uploaded as.
fn nowhere(content: &str) -> Value {
    json!({"ref":{"digest":flob::Digest::from_bytes(content.as_bytes()).into_string()}})
}

fn image(file: &Value, width: u32) -> Value {
    json!({"file":file,"width":width,"height":width})
}

fn picture(original: &Value, variants: &[&Value]) -> Value {
    let variants: Vec<_> = variants.iter().zip([128, 256, 512]).map(|(v, w)| image(v, w)).collect();
    json!({"original":image(original, 1024),"caption":"the robot","variants":variants})
}

/// Every file `v` holds inside its columns, in the order the gate claims
/// them.
fn files(v: &Value) -> Vec<&Value> {
    let mut out = Vec::new();
    out.extend(v["picture"]["original"].get("file"));
    out.extend(v["picture"]["variants"].as_array().into_iter().flatten().map(|v| &v["file"]));
    out.extend(v["photos"].as_array().into_iter().flatten());
    out.extend(["back", "front"].iter().filter_map(|k| v["sheets"].get(k)));
    out
}

fn urls(v: &Value) -> Vec<&str> {
    files(v).into_iter().map(|a| a["ref"]["url"].as_str().unwrap()).collect()
}

/// Fails unless `r` is refused with `code` at `place`.
#[track_caller]
fn refused(r: Result<Value, ConnectError>, code: ErrorCode, place: &str) {
    let err = r.expect_err(place);
    assert_eq!(err.code, code, "{err}");
    let at: Vec<_> = paydirt::refusal::violations(&err).into_iter().map(|v| v.0).collect();
    assert_eq!(at, [place], "{err}");
}

/// TestAFileInsideAColumnGoesUpIsWrittenOnARowAndComesDown: each file of the
/// columns is read back with the size and the URL the server wrote, and
/// downloads by it; what is beside them is as it was written.
#[tokio::test]
async fn a_file_inside_a_column_is_written_on_a_row_and_comes_down() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let contents = ["the original, uncropped", "a small variant", "a large variant", "a photo", "a photo", "a sheet"];
    let mut sent = Vec::new();
    for c in contents {
        sent.push(b.uploaded(c).await);
    }
    sent[0]["name"] = json!("original.png");
    let add = |alias: &str, large: &Value| {
        json!({"tenant":key(b.tenant),"alias":alias,"picture":picture(&sent[0], &[&sent[1], large]),
            "photos":[sent[3],sent[4]],"sheets":{"front":sent[5]}})
    };
    let v = call!(s, add, add("arm-01", &sent[2])).unwrap();
    let got = call!(s, get, json!({"ref":{"id":v["id"]}})).unwrap();
    assert_eq!(got["picture"]["caption"], "the robot");
    assert_eq!(got["picture"]["variants"][0]["width"], 128);
    let want: Vec<_> = sent.iter().zip(contents).map(|(a, c)| b.claimed(a, c)).collect();
    assert_eq!(files(&got), want.iter().collect::<Vec<_>>());
    assert!(!b.row(&v["id"]).to_string().contains("elsewhere"));

    let h = fleet::serve(b.database(vec![b.tenant]), "nested".into()).1.unwrap();
    for (url, content) in urls(&got).into_iter().zip(contents) {
        let mut r = http::Request::get(url).header("authorization", "Bearer member");
        r.extensions_mut().unwrap().insert("127.0.0.1:4242".parse::<std::net::SocketAddr>().unwrap());
        let r = r.body(paydirt_server::axum::body::Body::empty()).unwrap();
        let res = paydirt_server::assets::serve(&h, r).await;
        assert_eq!(res.status(), 200);
        let body = paydirt_server::axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body, content);
    }

    // A size the request says is held to the store's, wherever it is said.
    let mut wrong = sent[2].clone();
    wrong["ref"]["size"] = json!((contents[2].len() + 1).to_string());
    let r = call!(s, add, add("arm-02", &wrong));
    refused(r, ErrorCode::InvalidArgument, "picture.variants[1].file.ref.size");
}

/// TestAFileNobodyUploadedInsideAColumnIsRefusedAtItsPlace, and nothing is
/// stored: the alias the refused row would have taken is free.
#[tokio::test]
async fn a_file_nobody_uploaded_inside_a_column_is_refused_at_its_place() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (held, never) = (b.uploaded("a file that is there").await, nowhere("never uploaded"));
    for (field, v, place) in [
        ("picture", picture(&never, &[&held]), "picture.original.file.ref.digest"),
        ("picture", picture(&held, &[&held, &never]), "picture.variants[1].file.ref.digest"),
        ("photos", json!([held, never]), "photos[1].ref.digest"),
        ("sheets", json!({"front":held,"back":never}), r#"sheets["back"].ref.digest"#),
    ] {
        let mut add = json!({"tenant":key(b.tenant),"alias":"arm-refused"});
        let free = add.clone();
        add[field] = v;
        refused(call!(s, add, add), ErrorCode::FailedPrecondition, place);
        let v = call!(s, add, free).expect("the refused write stored a row");
        b.call("Erase", json!({"id":v["id"]}));
    }
}

/// TestAFileInsideAColumnIsTheRowsTenants: a caller of two tenants writing a
/// row of the other has every file in it claimed in the other's namespace, on
/// an Add and on a Patch; one uploaded for the caller's own is refused at its
/// place, and a caller of one cannot reach a row of another.
#[tokio::test]
async fn a_file_inside_a_column_is_the_rows_tenants() {
    let b = build();
    let both = b.robots(vec![b.tenant, b.other]);
    let one = b.robots(vec![b.tenant]);
    let mine = b.uploaded_for(b.tenant, "for acme").await;
    let theirs = b.uploaded_for(b.other, "for other").await;
    let add = |alias: &str, variant: &Value| {
        json!({"tenant":key(b.other),"alias":alias,"picture":picture(&theirs, &[variant]),"photos":[mine]})
    };
    let r = call!(both, add, add("arm-01", &theirs));
    refused(r, ErrorCode::FailedPrecondition, "photos[0].ref.digest");

    b.uploaded_for(b.other, "for acme").await;
    let v = call!(both, add, add("arm-01", &mine)).expect("uploaded for the row's");
    let (u1, u2) = (b.url(b.other, &theirs), b.url(b.other, &mine));
    assert_eq!(urls(&v), [&u1, &u2, &u2]);

    let again = b.uploaded_for(b.tenant, "for acme, again").await;
    let patch = json!({"ref":{"id":v["id"]},"picture":picture(&again, &[]),"dateUpdatedForce":true});
    let r = call!(both, patch, patch.clone());
    refused(r, ErrorCode::FailedPrecondition, "picture.original.file.ref.digest");
    b.uploaded_for(b.other, "for acme, again").await;
    let v = call!(both, patch, patch.clone()).unwrap();
    assert_eq!(urls(&v), [&b.url(b.other, &again), &u2]);

    // Of one tenant, a row of the other is not there to write.
    assert_eq!(call!(one, patch, patch).unwrap_err().code, ErrorCode::NotFound);
    assert_eq!(call!(one, add, add("arm-02", &mine)).unwrap_err().code, ErrorCode::NotFound);
}

/// TestAPatchClaimsTheWholeColumnItWrites: a clear, a column not mentioned and
/// one with no file in it ask the store nothing.
#[tokio::test]
async fn a_patch_claims_the_whole_column_it_writes() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-01"})).unwrap();
    let patch = |mut fields: Value| {
        fields["ref"] = json!({"id":v["id"]});
        fields["dateUpdatedForce"] = json!(true);
        fields
    };
    let (one, two) = (b.uploaded("one").await, b.uploaded("two").await);
    let all = json!({"picture":picture(&one, &[&two, &one]),"photos":[two],"sheets":{"front":one}});
    let v = call!(s, patch, patch(all)).unwrap();
    let (u1, u2) = (b.url(b.tenant, &one), b.url(b.tenant, &two));
    let want = [&u1, &u2, &u1, &u2, &u1];
    assert_eq!(urls(&v), want);

    let n = b.used.load(Ordering::SeqCst);
    let v = call!(s, patch, patch(json!({"alias":"arm-02"}))).unwrap();
    assert_eq!(urls(&v), want);
    let v = call!(s, patch, patch(json!({"picture":{"caption":"no file at all"}}))).unwrap();
    assert_eq!(v["picture"], json!({"caption":"no file at all"}));
    // Cleared, with a value beside it that names nothing: the clear wins.
    let none = json!({"ref":{"digest":"sha256:none"}});
    let v = call!(s, patch, patch(json!({"picture":picture(&none, &[]),"pictureNull":true}))).unwrap();
    assert!(v["picture"].is_null(), "{v}");
    assert_eq!(b.used.load(Ordering::SeqCst), n, "a Patch with no file to claim asked the store");

    let r = call!(s, patch, patch(json!({"photos":[one, nowhere("never")]})));
    refused(r, ErrorCode::FailedPrecondition, "photos[1].ref.digest");
}

fn message(fields: Vec<(&str, Value)>) -> Value {
    let fields: Vec<_> =
        fields.into_iter().map(|(k, v)| json!({"key":{"name":k},"value":v})).collect();
    json!({"m":{"fields":fields}})
}
fn list(values: Vec<Value>) -> Value {
    json!({"l":{"values":values}})
}
/// `a` as a document writes it, a URL it says among it.
fn literal(a: &Value) -> Value {
    let mut r = vec![("digest", json!({"s":a["ref"]["digest"]}))];
    r.extend(a["ref"].get("url").map(|u| ("url", json!({"s":u}))));
    message(vec![("ref", message(r)), ("name", json!({"s":"applied.png"}))])
}
fn shot(a: &Value, width: u32) -> Value {
    message(vec![("file", literal(a)), ("width", json!({"u32":width})), ("height", json!({"u32":width}))])
}
fn applied(original: &Value, variants: &[&Value]) -> Value {
    message(vec![
        ("original", message(vec![("file", literal(original))])),
        ("caption", json!({"s":"applied"})),
        ("variants", list(variants.iter().map(|v| message(vec![("file", literal(v))])).collect())),
    ])
}
fn on(fields: &[&str], op: &str, v: Value) -> Value {
    let selectors: Vec<_> = fields.iter().map(|f| json!({"key":{"field":{"name":f}}})).collect();
    json!({"targets":{"selectors":selectors},op:v})
}
fn set(field: &str, v: Value) -> Value {
    on(&[field], "assign", json!({"value":v}))
}
/// An entry of `target` in the container the names and indexes of `path`
/// lead to.
fn inside(path: Value, target: Value, op: &str, v: Value) -> Value {
    json!({"path":{"segments":path},"targets":{"selectors":[target]},op:v})
}
fn apply(id: &Value, entries: Vec<Value>) -> Value {
    json!({"ref":{"id":id},"patch":{"delta":{"entries":entries}}})
}

/// TestAnApplyWritesTheColumnItClaimed: what is stored, and what the trail
/// records the document as, is the files the claims answered.
#[tokio::test]
async fn an_apply_writes_the_column_it_claimed() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-01"})).unwrap();
    let id = &v["id"];
    let (a, c) = (b.uploaded("the original, applied").await, b.uploaded("a variant, applied").await);
    let v = call!(s, apply, apply(id, vec![
        set("picture", applied(&a, &[&c, &a])),
        set("photos", list(vec![literal(&c)])),
        set("sheets", json!({"map":{"entries":[{"key":{"s":"front"},"value":literal(&a)}]}})),
    ])).unwrap();
    let (ua, uc) = (b.url(b.tenant, &a), b.url(b.tenant, &c));
    assert_eq!(urls(&v), [&ua, &uc, &ua, &uc, &ua]);
    let original = &v["picture"]["original"]["file"];
    assert_eq!(original["ref"]["size"], "the original, applied".len().to_string());
    assert_eq!(original["name"], "applied.png");
    assert_eq!(v["picture"]["caption"], "applied");

    let audit = Call { entity: "app.Audit".into(), method: "List".into(), request: json!({}) };
    let lines = b.fixture.store(MODEL, POLICIES).unwrap().call(&Scope::Internal, audit).unwrap();
    let line = lines["items"].as_array().unwrap().iter().find(|l| l["objectId"] == *id && l["action"] == "/app.RobotService/Apply").unwrap();
    let document = STANDARD.decode(line["patch"].as_str().unwrap()).unwrap();
    let document = String::from_utf8_lossy(&document);
    assert!(document.contains(&ua) && document.contains(&uc), "the trail records another document");
    assert!(!document.contains("elsewhere"));

    let never = applied(&a, &[&c, &nowhere("never")]);
    let r = call!(s, apply, apply(id, vec![set("picture", never)]));
    refused(r, ErrorCode::FailedPrecondition, "picture.variants[1].file.ref.digest");

    // And a clear is passed as it is, of a message and of a list.
    let clear = vec![on(&["picture"], "remove", json!({})), on(&["photos"], "remove", json!({}))];
    let v = call!(s, apply, apply(id, clear)).unwrap();
    assert_eq!(urls(&v), [&ua]);
    assert!(v["picture"].is_null(), "{v}");
}

/// TestAWriteInsideAColumnThatHoldsFilesIsRefused, whatever it writes, saying
/// to set the whole field, and the row is as it was.
#[tokio::test]
async fn a_write_inside_a_column_that_holds_files_is_refused() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (one, two) = (b.uploaded("one").await, b.uploaded("two").await);
    let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-01","picture":picture(&one, &[&two]),
        "photos":[one,two],"sheets":{"front":one}})).unwrap();
    let was = b.row(&v["id"]);
    let photos = || json!([{"field":{"name":"photos"}}]);
    let sheets = || json!([{"field":{"name":"sheets"}}]);
    let at = |i: u32| json!({"key":{"index":i}});
    let k = |k: &str| json!({"key":{"mapKey":{"s":k}}});
    let value = |a: &Value| json!({"value":literal(a)});
    for (what, entries) in [
        ("an element of a list set", vec![inside(photos(), at(0), "assign", value(&nowhere("never")))]),
        ("an element of a list removed", vec![inside(photos(), at(0), "remove", json!({}))]),
        ("an append", vec![inside(photos(), json!({"append":{}}), "insert", value(&two))]),
        ("a nest", vec![on(&["photos"], "nest", json!({"delta":{"entries":[
            {"targets":{"selectors":[at(1)]},"assign":value(&one)}]}}))]),
        ("a key of a map set", vec![inside(sheets(), k("back"), "assign", value(&two))]),
        ("a key of a map removed", vec![inside(sheets(), k("front"), "remove", json!({}))]),
        ("the list emptied by its container", vec![json!({"path":{"segments":photos()},"container":{},"remove":{}})]),
        ("written twice", vec![set("photos", list(vec![literal(&one)])), set("photos", list(vec![literal(&two)]))]),
        ("written with another column in its entry", vec![on(&["picture", "date_attested"], "remove", json!({}))]),
    ] {
        let err = call!(s, apply, apply(&v["id"], entries)).expect_err(what);
        assert_eq!(err.code, ErrorCode::Unimplemented, "{what}: {err}");
        assert!(err.message.as_deref().unwrap().contains("set the whole field"), "{what}: {err}");
        assert_eq!(b.row(&v["id"]), was, "{what}: a refused document changed the row");
    }
}

/// TestAnAddManyRefusalSaysWhichItemAndWhereInTheColumn.
#[tokio::test]
async fn an_add_many_refusal_says_which_item_and_where_in_the_column() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (one, three) = (b.uploaded("one").await, b.uploaded("three").await);
    let item = |alias: &str, field: &str, v: Value| json!({"tenant":key(b.tenant),"alias":alias,field:v});
    let vs = call!(s, add_many, json!({"items":[
        item("arm-01", "picture", picture(&one, &[&one])),
        item("arm-02", "name", json!("no file")),
        item("arm-03", "photos", json!([three])),
    ]})).unwrap();
    let (u1, u3) = (b.url(b.tenant, &one), b.url(b.tenant, &three));
    assert_eq!(urls(&vs["items"][0]), [&u1, &u1]);
    assert!(urls(&vs["items"][1]).is_empty());
    assert_eq!(urls(&vs["items"][2]), [&u3]);

    let never = nowhere("five, never uploaded");
    let r = call!(s, add_many, json!({"items":[
        item("arm-04", "picture", picture(&one, &[])),
        item("arm-05", "picture", picture(&one, &[&one, &never])),
    ]}));
    refused(r, ErrorCode::FailedPrecondition, "items[1].picture.variants[1].file.ref.digest");
    call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-04"})).expect("an AddMany refused stored an item");
}

/// TestAWriteBehindTheGateIsNotClaimedInsideAColumn: the deployment's own
/// write is stored as it was written, and claims its files itself.
#[tokio::test]
async fn a_write_behind_the_gate_is_not_claimed_inside_a_column() {
    let b = build();
    let mut a = b.uploaded("written behind the gate").await;
    a["ref"].as_object_mut().unwrap().remove("url");
    let v = b.call("Add", json!({"tenant":key(b.tenant),"alias":"arm-01","picture":picture(&a, &[])}));
    assert_eq!(b.row(&v["id"])["picture"]["original"]["file"], a);
}

/// TestEraseNowCountsEveryFileInsideAColumn: every place of a column that
/// holds a file is a reference, and a row erased softly holds its files still.
#[tokio::test]
async fn erase_now_counts_every_file_inside_a_column() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let mut all = Vec::new();
    for c in ["an original", "a variant twice in one picture", "a photo two robots have", "a sheet",
        "the picture of a robot erased softly", "on no row"] {
        all.push(b.uploaded(c).await);
    }
    let [original, twice, shared, sheet, erased, loose] = &all[..] else { unreachable!() };
    let mut robots = Vec::new();
    for (alias, mut row) in [
        ("a", json!({"picture":picture(original, &[twice, twice]),"sheets":{"front":sheet,"back":original}})),
        ("b", json!({"photos":[shared]})),
        ("c", json!({"photos":[shared,shared]})),
        ("gone", json!({"picture":picture(erased, &[])})),
    ] {
        row["tenant"] = key(b.tenant);
        row["alias"] = json!(format!("arm-{alias}"));
        robots.push(call!(s, add, row).unwrap()["id"].clone());
    }
    call!(s, erase, json!({"id":robots[3]})).unwrap();
    let want = [(original, 2), (twice, 2), (shared, 3), (sheet, 1), (erased, 1)];
    assert_eq!(b.counts().await, want.map(|(a, n)| (digest(a).to_owned(), n)).into());

    let (gone, kept) = b.erase(&[original, twice, shared, sheet, erased, loose]).await;
    assert_eq!(gone, digests(&[loose]));
    assert_eq!(kept, digests(&[original, twice, shared, sheet, erased]));

    // The picture let go of: its original is still held by the map beside it.
    // The photo let go of by one robot is the other's still.
    let patch = |i: usize, field: &str, v: Value| json!({"ref":{"id":robots[i]},field:v,"dateUpdatedForce":true});
    call!(s, patch, patch(0, "pictureNull", json!(true))).unwrap();
    call!(s, patch, patch(1, "photos", json!([sheet]))).unwrap();
    let (gone, kept) = b.erase(&[original, twice, shared]).await;
    assert_eq!((gone, kept), (digests(&[twice]), digests(&[original, shared])));

    call!(s, patch, patch(2, "photos", json!([sheet]))).unwrap();
    let (gone, kept) = b.erase(&[shared, sheet]).await;
    assert_eq!((gone, kept), (digests(&[shared]), digests(&[sheet])));
}

/// TestAnEditableImageIsClaimedFileByFileAndReadBackAsWritten: with the URL
/// and the size the server wrote in each file, and nothing else changed.
#[tokio::test]
async fn an_editable_image_is_claimed_file_by_file_and_read_back_as_written() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (mut sent, mut kept) = (Vec::new(), Vec::new());
    for c in ["the original, 3000×2000", "the crop at 128", "the crop at 512"] {
        let mut a = b.uploaded(c).await;
        a["name"] = json!("portrait.jpg");
        a["mediaType"] = json!("image/jpeg");
        kept.push(b.claimed(&a, c));
        sent.push(a);
    }
    let crop = json!({"left":0.25,"top":0.125,"right":0.25,"bottom":0.125,"rotation":-12.5});
    let whole = |f: &[Value]| {
        json!({"original":{"file":f[0],"width":3000,"height":2000},"crop":crop,
            "variants":[image(&f[1], 128),image(&f[2], 512)]})
    };
    let no_original = |f: &[Value]| json!({"crop":crop,"variants":[image(&f[1], 128)]});
    // The original is a variant: two places of one file.
    let shared = |f: &[Value]| json!({"original":image(&f[1], 128),"variants":[image(&f[1], 128)]});
    for (alias, sent, want) in [
        ("arm-whole", whole(&sent), whole(&kept)),
        ("arm-no-original", no_original(&sent), no_original(&kept)),
        ("arm-shared", shared(&sent), shared(&kept)),
    ] {
        let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":alias,"portrait":sent})).unwrap();
        let got = call!(s, get, json!({"ref":{"id":v["id"]}})).unwrap();
        assert_eq!(got["portrait"], want, "{alias}");
    }
}

/// TestAFileNobodyUploadedInAnEditableImageIsRefusedAtItsPlace.
#[tokio::test]
async fn a_file_nobody_uploaded_in_an_editable_image_is_refused_at_its_place() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let held = b.uploaded("a file that is there").await;
    let mut add = json!({"tenant":key(b.tenant),"alias":"arm-refused"});
    let free = add.clone();
    add["portrait"] = json!({"original":image(&held, 1024),
        "variants":[image(&held, 128),image(&nowhere("never uploaded"), 512),image(&held, 1024)]});
    refused(call!(s, add, add), ErrorCode::FailedPrecondition, "portrait.variants[1].file.ref.digest");
    call!(s, add, free).expect("the refused write stored a row");
}

/// TestAnEditableImageIsReplacedWhole: a Patch sets all of it, and an Apply
/// sets it whole or not at all. payday's engine refuses a path inside a
/// message; here the gate does, as it refuses one inside a list.
#[tokio::test]
async fn an_editable_image_is_replaced_whole() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (original, small, large) =
        (b.uploaded("the original").await, b.uploaded("small").await, b.uploaded("large").await);
    let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-01","portrait":{
        "original":image(&original, 2000),"crop":{"left":0.1,"right":0.1},
        "variants":[image(&small, 128),image(&large, 512)]}})).unwrap();
    let id = &v["id"];

    // Edited again: no crop, one variant. What the row held before is gone.
    let v = call!(s, patch, json!({"ref":{"id":id},"dateUpdatedForce":true,
        "portrait":{"original":image(&original, 2000),"variants":[image(&small, 64)]}})).unwrap();
    assert_eq!(v["portrait"], json!({"original":image(&b.claimed(&original, "the original"), 2000),
        "variants":[image(&b.claimed(&small, "small"), 64)]}));

    // Applied whole, it is claimed as it is set.
    let v = call!(s, apply, apply(id, vec![set("portrait", message(vec![
        ("original", shot(&original, 1000)),
        ("crop", message(vec![("top", json!({"f64":0.5}))])),
        ("variants", list(vec![shot(&small, 128), shot(&large, 500)])),
    ]))])).unwrap();
    assert_eq!(v["portrait"]["crop"], json!({"top":0.5}));
    assert_eq!(v["portrait"]["variants"][1]["width"], 500);
    for (file, a, content) in [
        (&v["portrait"]["original"]["file"], &original, "the original"),
        (&v["portrait"]["variants"][0]["file"], &small, "small"),
        (&v["portrait"]["variants"][1]["file"], &large, "large"),
    ] {
        assert_eq!(file["ref"], b.claimed(a, content)["ref"]);
    }

    let was = b.row(id);
    let of = |names: &[&str]| -> Value { names.iter().map(|n| json!({"field":{"name":n}})).collect() };
    let field = |n: &str| json!({"key":{"field":{"name":n}}});
    for (what, entry) in [
        ("a number of the crop", inside(of(&["portrait", "crop"]), field("left"), "assign", json!({"value":{"f64":0.2}}))),
        ("the crop", inside(of(&["portrait"]), field("crop"), "remove", json!({}))),
        ("a variant appended", inside(of(&["portrait", "variants"]), json!({"append":{}}), "insert", json!({"value":shot(&large, 1024)}))),
        ("the original's width set", inside(of(&["portrait", "original"]), field("width"), "assign", json!({"value":{"u32":7}}))),
    ] {
        let err = call!(s, apply, apply(id, vec![entry])).expect_err(what);
        assert_eq!(err.code, ErrorCode::Unimplemented, "{what}: {err}");
        assert_eq!(b.row(id), was, "{what}: a refused document changed the row");
    }
}

/// TestEraseNowCountsEachPlaceOfAnEditableImage: a file that is the original
/// and a variant is kept while either place holds it.
#[tokio::test]
async fn erase_now_counts_each_place_of_an_editable_image() {
    let b = build();
    let s = b.robots(vec![b.tenant]);
    let (original, small) = (b.uploaded("an original small enough to show").await, b.uploaded("a variant").await);
    let v = call!(s, add, json!({"tenant":key(b.tenant),"alias":"arm-01","portrait":{
        "original":image(&original, 400),"variants":[image(&small, 128),image(&original, 400)]}})).unwrap();
    let want = [(digest(&original).to_owned(), 2), (digest(&small).to_owned(), 1)];
    assert_eq!(b.counts().await, want.into());

    // The original left unset: it is a variant still.
    let patch = |field: &str, to: Value| json!({"ref":{"id":v["id"]},field:to,"dateUpdatedForce":true});
    call!(s, patch, patch("portrait", json!({"variants":[image(&original, 400)]}))).unwrap();
    let (gone, kept) = b.erase(&[&original, &small]).await;
    assert_eq!((gone, kept), (digests(&[&small]), digests(&[&original])));

    call!(s, patch, patch("portraitNull", json!(true))).unwrap();
    let (gone, kept) = b.erase(&[&original]).await;
    assert_eq!((gone, kept), (digests(&[&original]), vec![]));
}
