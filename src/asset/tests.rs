//! payday's `asset/asset_test.go` and `asset/patch_test.go`, a test for a
//! test, each named after the one it ports.
use super::*;
use connectrpc::ErrorCode;
use flob::{BoxFuture, MemStores, Meta, Store as _};
use futures_util::io::{AsyncReadExt, AsyncSeekExt, Cursor};
use serde_json::{Value, json};

/// The stores every behaviour is tried on: memory, and a directory, which is
/// what a deployment configures.
pub(super) async fn each_stores<F, Fut>(f: F)
where
    F: Fn(Arc<dyn Stores>, Option<std::path::PathBuf>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    f(Arc::new(MemStores::new()), None).await;
    let dir = temp_dir();
    f(Arc::new(flob::FsStores::new(&dir)), Some(dir.clone())).await;
    let _ = std::fs::remove_dir_all(dir);
}

pub(super) fn temp_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "paydirt-asset-{}",
        crate::format_id(&crate::mint(1)).unwrap()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(super) fn new_store(stores: Arc<dyn Stores>, o: Options) -> Store {
    Store::new(stores, o).unwrap()
}

pub(super) fn new_tenant() -> Tenant {
    crate::mint(1)
}

pub(super) fn digest_of(b: &[u8]) -> String {
    flob::Digest::from_bytes(b).into_string()
}

pub(super) async fn upload(s: &Store, tenant: &Tenant, b: &[u8]) -> String {
    let (a, _) = s
        .upload(tenant, &mut Cursor::new(b.to_vec()))
        .await
        .unwrap();
    a.reference().unwrap().digest.clone()
}

pub(super) fn reference(digest: &str, size: i64) -> Asset {
    Asset {
        body: Some(Body::Ref(Ref {
            digest: digest.into(),
            size,
            url: String::new(),
        })),
        ..Default::default()
    }
}

fn embedded(b: &[u8]) -> Asset {
    Asset {
        body: Some(Body::Embedded(b.to_vec())),
        ..Default::default()
    }
}

/// What Open answers for `digest` of `tenant`, whole.
pub(super) async fn read(s: &Store, tenant: &Tenant, digest: &str) -> Result<Vec<u8>, Error> {
    let (mut r, size, _) = s.open(tenant, digest).await?;
    let mut b = Vec::new();
    r.read_to_end(&mut b).await.unwrap();
    assert_eq!(b.len() as u64, size);
    Ok(b)
}

/// The code of `err` and the field its one violation names.
fn violated(err: &Error) -> (ErrorCode, String) {
    assert_eq!(err.violations.len(), 1, "{err:?}");
    (err.code, err.violations[0].field.clone())
}

/// Whether any file under `root` has `b` in it.
fn holds(root: &std::path::Path, b: &[u8]) -> bool {
    let mut stack = vec![root.to_path_buf()];
    while let Some(p) = stack.pop() {
        for e in std::fs::read_dir(p).unwrap() {
            let e = e.unwrap();
            let t = e.file_type().unwrap();
            if t.is_dir() {
                stack.push(e.path());
            } else if t.is_file() {
                let v = std::fs::read(e.path()).unwrap();
                if v.windows(b.len()).any(|w| w == b) {
                    return true;
                }
            }
        }
    }
    false
}

/// Stores whose namespaces cannot link, as flob's HTTP stores.
struct Unlinked(MemStores);
impl Stores for Unlinked {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        Arc::new(Plain(self.0.store(id)))
    }
}

/// A store with the five methods of one and nothing else.
pub(super) struct Plain(pub(super) Arc<dyn flob::Store>);
impl flob::Store for Plain {
    fn add<'a>(
        &'a self,
        meta: AddMeta,
        reader: &'a mut dyn Source,
    ) -> BoxFuture<'a, flob::Result<Meta>> {
        self.0.add(meta, reader)
    }
    fn stat<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<flob::Info>> {
        self.0.stat(d)
    }
    fn open<'a>(
        &'a self,
        d: &'a flob::Digest,
    ) -> BoxFuture<'a, flob::Result<(Box<dyn BlobReader>, flob::Info)>> {
        self.0.open(d)
    }
    fn label<'a>(
        &'a self,
        d: &'a flob::Digest,
        l: flob::Labels,
    ) -> BoxFuture<'a, flob::Result<()>> {
        self.0.label(d, l)
    }
    fn erase<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<()>> {
        self.0.erase(d)
    }
}

/// Stores whose every look fails, in words a caller must not see.
pub(super) struct Broken(pub(super) MemStores);
impl Stores for Broken {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        Arc::new(BrokenStore(self.0.store(id)))
    }
}
struct BrokenStore(Arc<dyn flob::Store>);
pub(super) const SECRET: &str = "stat /srv/secret/repos/x: permission denied";
impl flob::Store for BrokenStore {
    fn add<'a>(
        &'a self,
        meta: AddMeta,
        reader: &'a mut dyn Source,
    ) -> BoxFuture<'a, flob::Result<Meta>> {
        self.0.add(meta, reader)
    }
    fn stat<'a>(&'a self, _: &'a flob::Digest) -> BoxFuture<'a, flob::Result<flob::Info>> {
        Box::pin(async { Err(flob::Error::other(SECRET)) })
    }
    fn open<'a>(
        &'a self,
        _: &'a flob::Digest,
    ) -> BoxFuture<'a, flob::Result<(Box<dyn BlobReader>, flob::Info)>> {
        Box::pin(async { Err(flob::Error::other(SECRET)) })
    }
    fn label<'a>(
        &'a self,
        d: &'a flob::Digest,
        l: flob::Labels,
    ) -> BoxFuture<'a, flob::Result<()>> {
        self.0.label(d, l)
    }
    fn erase<'a>(&'a self, d: &'a flob::Digest) -> BoxFuture<'a, flob::Result<()>> {
        self.0.erase(d)
    }
    fn inner(&self) -> Option<&dyn flob::Store> {
        Some(&*self.0)
    }
}

/// TestNew.
#[test]
fn test_new() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    assert_eq!(s.path(), "/files/");
    assert_eq!(s.upload_limit(), 64 << 20);
    assert_eq!(s.embedded_limit(), 64 << 10);
    assert_eq!(s.redirect_ttl(), Duration::from_secs(300));
    assert_eq!(s.upload_ttl(), Duration::from_secs(300));
    // A path that is not one directory of the root's.
    for p in ["files/", "/files", "files"] {
        let o = Options {
            path: Some(p.into()),
            ..Default::default()
        };
        assert!(Store::new(Arc::new(MemStores::new()), o).is_err(), "{p}");
    }
    // Stores that cannot link are stores like any other.
    Store::new(Arc::new(Unlinked(MemStores::new())), Options::default()).unwrap();
}

/// TestNamespaceOf.
#[test]
fn test_namespace_of() {
    let tenant = new_tenant();
    assert_eq!(
        namespace_of(&tenant),
        format!("asset-{}", crate::format_id(&tenant).unwrap())
    );
}

/// TestUpload.
#[tokio::test]
async fn test_upload() {
    each_stores(|stores, _| async move {
        let s = new_store(stores, Options::default());
        let tenant = new_tenant();
        let b = b"a manual";
        let (a, created) = s
            .upload(&tenant, &mut Cursor::new(b.to_vec()))
            .await
            .unwrap();
        assert!(created);
        let r = a.reference().unwrap();
        assert_eq!(r.digest, digest_of(b));
        assert_eq!(r.size, b.len() as i64);
        assert!(r.url.is_empty(), "a URL is a row's, which a claim writes");

        let (again, created) = s
            .upload(&tenant, &mut Cursor::new(b.to_vec()))
            .await
            .unwrap();
        assert!(!created);
        assert_eq!(a, again);

        // In the namespace the upload named, and in no other.
        assert_eq!(read(&s, &tenant, &r.digest).await.unwrap(), b);
        let err = read(&s, &new_tenant(), &r.digest).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::NotFound);
    })
    .await;
}

/// TestUploadHoldsToTheLimit.
#[tokio::test]
async fn test_upload_holds_to_the_limit() {
    each_stores(|stores, dir| async move {
        let s = new_store(
            stores,
            Options {
                upload_limit: 8,
                ..Default::default()
            },
        );
        let tenant = new_tenant();
        s.upload(&tenant, &mut Cursor::new(b"12345678".to_vec()))
            .await
            .expect("the limit itself is taken");

        let over = b"123456789 is one too many";
        let err = s
            .upload(&tenant, &mut Cursor::new(over.to_vec()))
            .await
            .unwrap_err();
        assert!(err.is_too_large());
        assert_eq!(err.code, ErrorCode::ResourceExhausted);

        let held = s.stores().store(&namespace_of(&tenant));
        for b in [&over[..], &over[..9]] {
            let d = flob::Digest::from_bytes(b);
            assert!(
                matches!(held.stat(&d).await, Err(flob::Error::NotExist)),
                "the first bytes kept as though they were the file"
            );
        }
        if let Some(dir) = dir {
            assert!(
                !holds(&dir, &over[..9]),
                "the bytes are left in the directory"
            );
        }
    })
    .await;
}

/// TestOpen.
#[tokio::test]
async fn test_open() {
    each_stores(|stores, _| async move {
        let s = new_store(stores, Options::default());
        let tenant = new_tenant();
        let b = b"a drawing";
        let d = upload(&s, &tenant, b).await;
        s.claim(&tenant, Some(&reference(&d, 0))).await.unwrap();

        let (mut r, size, at) = s.open(&tenant, &d).await.unwrap();
        assert_eq!(size, b.len() as u64);
        assert!(at.is_some());
        r.seek(std::io::SeekFrom::Start(2)).await.unwrap();
        let mut rest = Vec::new();
        r.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, &b[2..]);

        for v in [
            digest_of(b"never uploaded"),
            format!("sha256:{}", "A".repeat(64)),
            format!("../{d}"),
            String::new(),
        ] {
            let err = s.open(&tenant, &v).await.err().unwrap();
            assert_eq!(err.code, ErrorCode::NotFound, "{v}");
        }
    })
    .await;
}

/// TestClaim, the table of payday#411, a row a case.
#[tokio::test]
async fn test_claim() {
    each_stores(|stores, _| async move {
        let s = new_store(
            stores,
            Options {
                embedded_limit: 16,
                ..Default::default()
            },
        );
        let tenant = new_tenant();
        let claim = |a: Asset| {
            let s = &s;
            async move { s.claim(&tenant, Some(&a)).await.map(Option::unwrap) }
        };

        // nil is nil
        assert_eq!(s.claim(&tenant, None).await.unwrap(), None);

        // neither a ref nor embedded
        let err = claim(Asset {
            name: "a.pdf".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
        assert_eq!(violated(&err), (ErrorCode::InvalidArgument, String::new()));

        // a digest that is not sha256's
        let hex = digest_of(b"x").trim_start_matches("sha256:").to_owned();
        for d in [
            String::new(),
            hex.clone(),
            format!("sha512:{hex}{hex}"),
            format!("md5:{}", &hex[..32]),
            format!("sha256:{}", hex.to_uppercase()),
            format!("sha256:{}", &hex[..63]),
            format!("sha256:{hex}0"),
            format!("sha256:{}g", &hex[..63]),
        ] {
            let err = claim(reference(&d, 0)).await.unwrap_err();
            assert_eq!(
                violated(&err),
                (ErrorCode::InvalidArgument, "ref.digest".into()),
                "{d}"
            );
        }

        // in the tenant's namespace, passed as it is
        let b = b"held already";
        let d = upload(&s, &tenant, b).await;
        let a = claim(reference(&d, b.len() as i64)).await.unwrap();
        let r = a.reference().unwrap();
        assert_eq!(r.digest, d);
        assert_eq!(r.size, b.len() as i64);
        assert_eq!(r.url, s.url(&tenant, &d));
        claim(reference(&d, 0))
            .await
            .expect("and again, for a second row");

        // erased since its upload
        let d = upload(&s, &tenant, b"uploaded and erased").await;
        s.erase(&tenant, &[&d]).await.unwrap();
        let err = claim(reference(&d, 0)).await.unwrap_err();
        assert_eq!(
            violated(&err),
            (ErrorCode::FailedPrecondition, "ref.digest".into())
        );

        // nowhere
        let err = claim(reference(&digest_of(b"never uploaded"), 0))
            .await
            .unwrap_err();
        assert_eq!(
            violated(&err),
            (ErrorCode::FailedPrecondition, "ref.digest".into())
        );

        // a size that is not the file's
        let d = upload(&s, &tenant, b"eight by").await;
        for size in [7, 9, -8] {
            let err = claim(reference(&d, size)).await.unwrap_err();
            assert_eq!(
                violated(&err),
                (ErrorCode::InvalidArgument, "ref.size".into())
            );
        }
        claim(reference(&d, 8)).await.unwrap();

        // embedded within the limit, stored and a ref
        let b = b"sixteen bytes ok";
        let given = Asset {
            name: "ok.txt".into(),
            media_type: "text/plain".into(),
            ..embedded(b)
        };
        let a = claim(given.clone()).await.unwrap();
        let r = a.reference().expect("a ref, and not embedded");
        assert_eq!(r.digest, digest_of(b));
        assert_eq!(r.size, b.len() as i64);
        assert_eq!(a.name, "ok.txt");
        assert_eq!(a.media_type, "text/plain");
        assert_eq!(read(&s, &tenant, &r.digest).await.unwrap(), b);
        let again = claim(given).await.expect("the same bytes embedded twice");
        assert_eq!(a, again);
        let empty = claim(embedded(b"")).await.expect("an empty file is a file");
        assert_eq!(empty.reference().unwrap().size, 0);

        // embedded over the limit
        let b = b"seventeen bytes!!";
        let err = claim(embedded(b)).await.unwrap_err();
        assert_eq!(
            violated(&err),
            (ErrorCode::InvalidArgument, "embedded".into())
        );
        let err = read(&s, &tenant, &digest_of(b)).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::NotFound, "stored anyway");

        // a name that is not one file's
        for name in [
            "a/b.pdf".to_owned(),
            r"a\b.pdf".into(),
            "/".into(),
            ".".into(),
            "..".into(),
            "a\nb.pdf".into(),
            "a\0.pdf".into(),
            "a\x7f.pdf".into(),
            "a\u{85}.pdf".into(),
            "a".repeat(252) + ".pdf",
        ] {
            let b = format!("named {name}").into_bytes();
            let err = claim(Asset {
                name: name.clone(),
                ..embedded(&b[..b.len().min(16)])
            })
            .await
            .unwrap_err();
            assert_eq!(
                violated(&err),
                (ErrorCode::InvalidArgument, "name".into()),
                "{name:?}"
            );
        }
        for name in [
            String::new(),
            "manual.pdf".into(),
            "..manual".into(),
            "설명서 v2.pdf".into(),
            "a".repeat(251) + ".pdf",
        ] {
            claim(Asset {
                name: name.clone(),
                ..embedded(b"x")
            })
            .await
            .unwrap_or_else(|e| panic!("{name:?}: {e:?}"));
        }

        // a media type that is not one
        for v in [
            "pdf",
            "application/",
            "/pdf",
            "text/plain; charset",
            "application/pdf\n",
            "a b/c",
        ] {
            let err = claim(Asset {
                media_type: v.into(),
                ..embedded(b"x")
            })
            .await
            .unwrap_err();
            assert_eq!(
                violated(&err),
                (ErrorCode::InvalidArgument, "media_type".into()),
                "{v:?}"
            );
        }
        for v in [
            "",
            "application/pdf",
            "text/plain; charset=utf-8",
            "image/svg+xml",
            "Application/PDF",
        ] {
            let a = claim(Asset {
                media_type: v.into(),
                ..embedded(b"x")
            })
            .await
            .unwrap_or_else(|e| panic!("{v:?}: {e:?}"));
            assert_eq!(a.media_type, v, "kept as written");
        }

        // the answer's ref is the server's, and the request is left as it was
        let b = b"pointed elsewhere";
        let d = upload(&s, &tenant, b).await;
        let given = Asset {
            body: Some(Body::Ref(Ref {
                digest: d.clone(),
                size: 0,
                url: "https://elsewhere.example/x".into(),
            })),
            name: "x.bin".into(),
            media_type: "application/octet-stream".into(),
        };
        let was = given.clone();
        let a = s.claim(&tenant, Some(&given)).await.unwrap().unwrap();
        assert_eq!(
            a.reference().unwrap().url,
            format!("/files/{}/{d}", crate::format_id(&tenant).unwrap())
        );
        assert_eq!(a.reference().unwrap().size, b.len() as i64);
        assert_eq!(a.name, "x.bin");
        assert_eq!(was, given, "the request was changed");

        // a caller puts the path under its own field
        let err = claim(Asset {
            name: "a/b".into(),
            ..embedded(b"x")
        })
        .await
        .unwrap_err();
        assert_eq!(
            violated(&at("file", err)),
            (ErrorCode::InvalidArgument, "file.name".into())
        );
        let err = claim(reference(&digest_of(b"nor this"), 0))
            .await
            .unwrap_err();
        assert_eq!(
            violated(&at("file", err)),
            (ErrorCode::FailedPrecondition, "file.ref.digest".into())
        );
    })
    .await;
}

/// TestAt.
#[tokio::test]
async fn test_at() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    let nowhere = reference(&digest_of(b"never uploaded"), 0);

    // an InvalidArgument moves
    let err = s
        .claim(&tenant, Some(&reference("md5:x", 0)))
        .await
        .unwrap_err();
    assert_eq!(
        violated(&at("file", err)),
        (ErrorCode::InvalidArgument, "file.ref.digest".into())
    );

    // the FailedPrecondition moves and keeps its code and its detail
    let err = s.claim(&tenant, Some(&nowhere)).await.unwrap_err();
    let moved = at("file", err.clone());
    assert_eq!(
        violated(&moved),
        (ErrorCode::FailedPrecondition, "file.ref.digest".into())
    );
    assert!(
        moved.message.starts_with("file.ref.digest: "),
        "{}",
        moved.message
    );
    let told = moved.clone().into_connect();
    assert_eq!(
        crate::refusal::reason_of(&told),
        Some(crate::refusal::Reason::FileNotUploaded)
    );
    assert_eq!(crate::refusal::violations(&told)[0].0, "file.ref.digest");
    // And twice, by the bracket rule.
    assert_eq!(
        violated(&at("items[2]", moved)),
        (
            ErrorCode::FailedPrecondition,
            "items[2].file.ref.digest".into()
        )
    );
    assert_eq!(
        violated(&at("items", at("[2]", err))),
        (ErrorCode::FailedPrecondition, "items[2].ref.digest".into())
    );
    // The refusal every claim answers with is where it was.
    let again = s.claim(&tenant, Some(&nowhere)).await.unwrap_err();
    assert_eq!(violated(&again).1, "ref.digest");
    assert_eq!(
        error::unclaimable().message,
        "ref.digest: nothing was uploaded under this digest"
    );

    // what names no field comes back as it was
    let broken = new_store(Arc::new(Broken(MemStores::new())), Options::default());
    let failed = broken.claim(&tenant, Some(&nowhere)).await.unwrap_err();
    let no_tenant = s.claim(&[0; 16], Some(&nowhere)).await.unwrap_err();
    let about_nothing = Error::new(ErrorCode::FailedPrecondition, "about no field");
    for err in [failed.clone(), no_tenant, about_nothing] {
        let moved = at("file", err.clone());
        assert_eq!(
            (moved.code, moved.message, moved.violations),
            (err.code, err.message, err.violations)
        );
    }
    assert!(at("file", failed).cause().is_some());
}

/// TestAClaimDoesNotTakeFromThePool, and TestADigestAloneReachesNothing: a
/// digest only another tenant's namespace holds is, to a claim and to an ask,
/// a digest nobody holds -- with its size, a wrong one or none -- and nothing
/// comes to the namespace asked for. What works is the bytes sent for the
/// row's tenant, by an upload or in the call.
#[tokio::test]
async fn test_a_claim_does_not_take_from_the_pool() {
    each_stores(|stores, _| async move {
        let s = new_store(stores, Options::default());
        let (a, b) = (new_tenant(), new_tenant());

        let content = b"A's upload";
        let d = upload(&s, &a, content).await;
        let nobody = digest_of(b"nobody's!!");
        let n = content.len() as i64;
        let parse = |d: &str| flob::Digest::parse(d).unwrap();
        for size in [0, n, n + 1] {
            let err = s.claim(&b, Some(&reference(&d, size))).await.unwrap_err();
            assert_eq!(
                violated(&err),
                (ErrorCode::FailedPrecondition, "ref.digest".into()),
                "size {size}"
            );
            let none = s
                .claim(&b, Some(&reference(&nobody, size)))
                .await
                .unwrap_err();
            assert_eq!(
                (err.message, err.violations),
                (none.message, none.violations)
            );

            let theirs = s.ask(&b, &parse(&d), size).await.unwrap();
            assert!(matches!(theirs, Ticket::Upload { .. }), "{theirs:?}");
            assert_eq!(theirs, s.ask(&b, &parse(&nobody), size).await.unwrap());
        }
        let err = read(&s, &b, &d).await.unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::NotFound,
            "B's namespace took something"
        );
        assert_eq!(read(&s, &a, &d).await.expect("A's is as it was"), content);
        assert!(matches!(
            s.ask(&a, &parse(&d), n).await.unwrap(),
            Ticket::Held(_)
        ));

        // sent for B, it is B's
        assert_eq!(upload(&s, &b, content).await, d);
        let got = s.claim(&b, Some(&reference(&d, n))).await.unwrap().unwrap();
        assert_eq!(got.reference().unwrap().url, s.url(&b, &d));
        let written = b"A's, and written by B";
        let d = upload(&s, &a, written).await;
        s.claim(&b, Some(&embedded(written))).await.unwrap();
        assert_eq!(read(&s, &b, &d).await.unwrap(), written);

        // for a tenant of nobody
        let nobody = [0; 16];
        let x = digest_of(b"x");
        let err = s.claim(&nobody, Some(&reference(&x, 0))).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        let err = s
            .upload(&nobody, &mut Cursor::new(b"x".to_vec()))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        let err = s.open(&nobody, &x).await.err().unwrap();
        assert_eq!(err.code, ErrorCode::Internal);
    })
    .await;
}

/// Stores that keep the namespace `.0` in one pool and every other in another,
/// as an app that keeps some tenants' files in another bucket does.
struct Split(String, MemStores, MemStores);
impl Stores for Split {
    fn store(&self, id: &str) -> Arc<dyn flob::Store> {
        if id == self.0 { &self.1 } else { &self.2 }.store(id)
    }
}

/// TestCopy: a file one tenant's namespace holds is put in another's by the
/// app's own call, and claimed there as an upload for it would be; the first
/// keeps it.
#[tokio::test]
async fn test_copy() {
    async fn copies(s: Store, a: Tenant) {
        let b = new_tenant();
        let content = b"A's, for B too";
        let d = upload(&s, &a, content).await;
        assert!(s.claim(&b, Some(&reference(&d, 0))).await.is_err());

        let got = s.copy(&a, &b, &d).await.unwrap();
        assert_eq!(got, reference(&d, content.len() as i64));
        let kept = s.claim(&b, Some(&got)).await.unwrap().unwrap();
        assert_eq!(kept.reference().unwrap().url, s.url(&b, &d));
        for tenant in [a, b] {
            assert_eq!(read(&s, &tenant, &d).await.unwrap(), content);
        }

        s.copy(&a, &b, &d).await.expect("held already");
        s.copy(&a, &a, &d).await.expect("to where it is");
        for (from, to, digest, code) in [
            (b, a, &*digest_of(b"not B's"), ErrorCode::NotFound),
            (a, b, "sha256:no", ErrorCode::NotFound),
            ([0; 16], b, &d, ErrorCode::Internal),
            (a, [0; 16], &d, ErrorCode::Internal),
        ] {
            let err = s.copy(&from, &to, digest).await.unwrap_err();
            assert_eq!(err.code, code, "{err}");
        }
    }
    each_stores(|stores, _| copies(new_store(stores, Options::default()), new_tenant())).await;
    // Stores that link nothing, and stores of two pools: read and added.
    let plain = Unlinked(MemStores::new());
    copies(new_store(Arc::new(plain), Options::default()), new_tenant()).await;
    let a = new_tenant();
    let split = Split(namespace_of(&a), MemStores::new(), MemStores::new());
    copies(new_store(Arc::new(split), Options::default()), a).await;
}

/// TestAStoreThatFailsIsNotQuoted. Go's second half, a store that stopped
/// because the call's context ended, has no Rust counterpart: a call that
/// ends drops its future, and the store is never asked to answer it.
#[tokio::test]
async fn test_a_store_that_fails_is_not_quoted() {
    let s = new_store(Arc::new(Broken(MemStores::new())), Options::default());
    let tenant = new_tenant();
    let d = digest_of(b"x");
    let claimed = s.claim(&tenant, Some(&reference(&d, 0))).await.unwrap_err();
    let opened = s.open(&tenant, &d).await.err().unwrap();
    for err in [claimed.clone(), opened, at("file", claimed)] {
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(!err.message.contains("secret"));
        assert!(!err.to_string().contains("secret"));
        let connect = err.clone().into_connect();
        assert!(!connect.message.unwrap_or_default().contains("secret"));
        assert!(
            err.cause().unwrap().to_string().contains("secret"),
            "the cause is for a log"
        );
    }
}

/// A document of the patch protocol, as protobuf JSON: `entries` its delta.
fn doc(entries: Vec<Value>) -> Value {
    json!({"delta":{"entries":entries}})
}

fn target(name: &str) -> Value {
    json!({"selectors":[{"key":{"field":{"name":name}}}]})
}

/// A document entry assigning `a` to the file.
fn writes(a: &Asset) -> Value {
    let r = a.reference().unwrap();
    let mut rf = vec![json!({"key":{"name":"digest"},"value":{"s":r.digest}})];
    if !r.url.is_empty() {
        rf.push(json!({"key":{"name":"url"},"value":{"s":r.url}}));
    }
    json!({"targets":target("file"),"assign":{"value":{"m":{"fields":[
        {"key":{"name":"ref"},"value":{"m":{"fields":rf}}},
        {"key":{"name":"name"},"value":{"s":a.name}},
    ]}}}})
}

/// TestClaimPatch. Go compiles each document against an entity built at
/// runtime (`docEntity`, a file at 3); here the column is named as the
/// generated gate names it.
#[tokio::test]
async fn test_claim_patch() {
    let s = new_store(Arc::new(MemStores::new()), Options::default());
    let tenant = new_tenant();
    let file = Column {
        name: "file",
        json: "file",
        number: 3,
    };
    // asked counts the reads of the row's tenant: one only for a file.
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let claim = |doc: Value| {
        let (s, asked) = (&s, &asked);
        asked.store(0, std::sync::atomic::Ordering::SeqCst);
        async move {
            claim_patch(s, &doc, file, || async {
                asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(tenant)
            })
            .await
        }
    };
    let asked = || asked.load(std::sync::atomic::Ordering::SeqCst);

    // a document that does not write the file is passed as it is
    let out = claim(doc(vec![
        json!({"targets":target("name"),"assign":{"value":{"s":"x"}}}),
    ]))
    .await
    .unwrap();
    assert!(out.is_none());
    assert_eq!(asked(), 0);

    // as is one that clears it
    let out = claim(doc(vec![json!({"targets":target("file"),"remove":{}})]))
        .await
        .unwrap();
    assert!(out.is_none());
    assert_eq!(asked(), 0);

    // a file is claimed, and written in a copy
    let d = upload(&s, &tenant, b"the file").await;
    let given = doc(vec![
        json!({"targets":target("name"),"assign":{"value":{"s":"x"}}}),
        writes(&Asset {
            body: Some(Body::Ref(Ref {
                digest: d.clone(),
                size: 0,
                url: "https://elsewhere.example/".into(),
            })),
            name: "a.txt".into(),
            ..Default::default()
        }),
    ]);
    let before = given.clone();
    let out = claim(given.clone()).await.unwrap().unwrap();
    assert_eq!(before, given, "the document it was given was changed");
    assert_eq!(asked(), 1);
    let got = Asset::from_literal(&out["delta"]["entries"][1]["assign"]["value"]).unwrap();
    assert_eq!(got.reference().unwrap().url, s.url(&tenant, &d));
    assert_eq!(got.reference().unwrap().size, "the file".len() as i64);
    assert_eq!(got.name, "a.txt");
    assert_eq!(
        out["delta"]["entries"][0], given["delta"]["entries"][0],
        "the rest of the document was lost"
    );

    // a refusal is at the field
    let err = claim(doc(vec![writes(&reference(&digest_of(b"never"), 0))]))
        .await
        .unwrap_err();
    assert_eq!(
        violated(&err),
        (ErrorCode::FailedPrecondition, "file.ref.digest".into())
    );

    // a file written twice is declined
    let d = upload(&s, &tenant, b"twice").await;
    let a = reference(&d, 0);
    let err = claim(doc(vec![writes(&a), writes(&a)])).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unimplemented, "{err:?}");
    assert_eq!(asked(), 0, "a declined document asked for the tenant");

    // a write that is neither a set nor a clear is declined: Go edits the
    // compiled plan by hand; a document writes one by nesting into the column.
    let err = claim(doc(vec![
        json!({"targets":target("file"),"nest":{"delta":{"entries":[
            {"targets":target("name"),"assign":{"value":{"s":"x"}}}
        ]}}}),
    ]))
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unimplemented, "{err:?}");
    assert_eq!(asked(), 0);
}

/// payday's `asset/ref_test.go`: the tenant a stored `ref` is read of is the
/// one its URL names before the digest, whatever path is before them, and a
/// `ref` this server did not write is the digest of no tenant.
#[test]
fn a_ref_is_read_of_the_tenant_its_url_names() {
    let tenant = new_tenant();
    let id = crate::format_id(&tenant).unwrap();
    let d = digest_of(b"a file");
    let of = |v: Value| ref_of(&Asset::from_json(&v).unwrap());

    let held = of(json!({"ref":{"digest":d,"url":format!("/old/path/{id}/{d}")}})).unwrap();
    assert_eq!(
        held,
        Some(Held {
            tenant: Some(tenant),
            digest: d.clone()
        })
    );
    assert_eq!(of(json!({"embedded":"aGVsbG8="})).unwrap(), None);
    assert_eq!(of(json!({"name":"x"})).unwrap(), None);

    for v in [
        json!({"ref":{"digest":d}}),
        json!({"ref":{"digest":d,"url":format!("/files/{id}/{}", digest_of(b"another"))}}),
        json!({"ref":{"digest":d,"url":format!("/files/not-a-tenant/{d}")}}),
        json!({"ref":{"digest":d,"url":format!("/files/{}/{d}", id.to_uppercase())}}),
        json!({"ref":{"digest":d,"url":format!("/files/{}/{d}", crate::format_id(&[0; 16]).unwrap())}}),
    ] {
        let (h, why) = of(v.clone()).unwrap_err();
        assert_eq!(
            h,
            Held {
                tenant: None,
                digest: d.clone()
            },
            "{v}"
        );
        assert!(!why.is_empty());
        assert_eq!(
            held_by(&v),
            Some(Held {
                tenant: None,
                digest: d.clone()
            })
        );
    }
    let (h, _) = of(json!({"ref":{"digest":"md5:x","url":"/a/b"}})).unwrap_err();
    assert_eq!(h.tenant, None);
}
