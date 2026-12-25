#[cfg(test)]
mod operator_tests {
    use super::*;
    #[test]
    fn uuid_options_distinguish_trace_bytes_from_identifiers() {
        let schema: Value = serde_json::from_str(fleet::transport::ADMISSION_SCHEMA).unwrap();
        let bytes = STANDARD.encode([0xfe; 16]);
        let mut audit = json!({"id":bytes,"traceId":bytes});
        translate(&mut audit, "app.Audit", &schema, false, None).unwrap();
        assert_eq!(audit["traceId"], bytes);
        assert_eq!(audit["id"], "fefefefe-fefe-fefe-fefe-fefefefefefe");
        translate(&mut audit, "app.Audit", &schema, true, None).unwrap();
        assert_eq!(audit["id"], bytes);
        let mut shown = json!({"id":bytes,"traceId":bytes});
        translate(&mut shown, "app.Audit", &schema, false, None).unwrap();
        display::pretty(&mut shown, "app.Audit", &schema);
        assert_eq!(shown["traceId"], "(16 bytes)");
        assert_eq!(shown["id"], "fefefefe-fefe-fefe-fefe-fefefefefefe");
    }
}

#[cfg(test)]
mod operator_tree_tests {
    use super::*;
    use crate::tree::{Command, Tree};
    fn rpc() -> Command {
        Command::Rpc {
            entity: "app.Robot".into(),
            rpc: "Get".into(),
        }
    }
    #[test]
    fn package_selection_alias_collisions_and_narrowing_follow_the_schema() {
        let policies: paydirt_store::Policies = serde_json::from_str(POLICIES).unwrap();
        assert!(Tree::packages(&policies).is_superset(&["app", "shared"].into()));
        assert!(
            Tree::new_in(&policies, &["payday"])
                .unwrap()
                .complete("")
                .is_empty()
        );
        let t = Tree::new_in(&policies, &["shared"]).unwrap();
        assert!(t.complete("").contains(&"thing".into()));
        assert!(t.complete("robot").is_empty());
        let mut t = Tree::new(&policies).unwrap();
        for verb in ["get", "list", "watch", "add", "patch", "erase"] {
            assert!(t.complete("robot").contains(&verb.into()));
        }
        assert!(!t.complete("cell").contains(&"list".into()));
        t.aliases("tenant", &["ws"]).unwrap();
        assert_eq!(t.complete("ws"), t.complete("tenant"));
        assert!(!t.complete("").contains(&"ws".into()));
        assert!(t.complete("robot/ls").contains(&"--next".into()));
        assert!(!t.complete("robot").contains(&"ls".into()));
        for (path, words) in [
            ("tenant", vec!["robot"]),
            ("robot/get", vec!["list"]),
            ("robot", vec!["ws"]),
            ("robot/get", vec!["ls"]),
            ("unknown", vec!["ws"]),
            ("robot", vec![]),
            ("robot", vec!["valid", "two words"]),
        ] {
            assert!(t.aliases(path, &words).is_err());
        }
        assert!(t.select(&["valid".into(), "get".into()]).is_err());
        t.aliases("robot/list", &["ls"]).unwrap();
        for route in ["robot/ls", "ws", "robot/get", "robot/get/child"] {
            assert!(t.add(route, rpc()).is_err());
        }
        assert!(t.add_with_aliases("robot/count", rpc(), &["get"]).is_err());
        assert!(!t.complete("robot").contains(&"count".into()));
        assert!(
            t.replace_with_aliases("robot/erase", rpc(), &["get"])
                .is_err()
        );
        assert_eq!(
            t.complete_words(&["robot".into(), "ls".into(), "--n".into()]),
            ["--next"]
        );
        assert!(t.hide("missing").is_err());
        assert!(t.replace("cell/list", rpc()).is_err());
        assert!(t.replace("holder/gett", rpc()).is_err());
        t.drop_path("holder/erase").unwrap();
        assert!(t.select(&["holder".into(), "erase".into()]).is_err());
        assert!(t.complete("holder").contains(&"get".into()));
        t.drop_path("audit").unwrap();
        assert!(!t.complete("").contains(&"audit".into()));
        assert!(t.select(&["app.audit".into(), "get".into()]).is_err());
    }
    #[tokio::test]
    async fn commands_open_and_release_their_connector_once_and_return_its_errors() {
        use std::cell::Cell;
        struct Close<'a>(&'a Cell<usize>);
        impl Drop for Close<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }
        let policies = serde_json::from_str(POLICIES).unwrap();
        let mut tree = Tree::new(&policies).unwrap();
        tree.add(
            "local",
            Command::Custom(|_, _, _| Box::pin(async { Ok(()) })),
        )
        .unwrap();
        let opened = Cell::new(0);
        let closed = Cell::new(0);
        let connect = || {
            opened.set(opened.get() + 1);
            let (c, v) = rpc_client("http://127.0.0.1:1", None)?;
            Ok((c, v, Close(&closed)))
        };
        run_tree(
            &["robot".into(), "--help".into()],
            &policies,
            &tree,
            connect,
            || Ok(None),
        )
        .await
        .unwrap();
        assert_eq!(opened.get(), 0);
        run_tree(&["local".into()], &policies, &tree, connect, || Ok(None))
            .await
            .unwrap();
        assert_eq!((opened.get(), closed.get()), (1, 1));
        let e = run_tree::<()>(&["local".into()], &policies, &tree, || {
            Err("server.addr names nothing".into())
        }, || Ok(None))
        .await
        .unwrap_err();
        assert_eq!(e.to_string(), "server.addr names nothing");
    }
}

/// payday's `assetclient_test.go`, of the command line: `"@path"` where a
/// `payday.Asset` is expected is that file, against the app as it is served
/// -- its calls and its files at one address, through the app's chain.
#[cfg(test)]
mod operator_file_tests {
    use super::*;
    use crate::tree::Tree;
    use fleet::transport::{Database, MODEL};
    use paydirt::asset::{self, client::Client};
    use paydirt_store::{Call, Scope};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Served {
        fixture: paydirt_test::Fixture,
        tenant: [u8; 16],
        other: [u8; 16],
        holder: [u8; 16],
        assets: Arc<asset::Store>,
        base: String,
        /// The requests the file route was sent.
        uploads: Arc<AtomicUsize>,
    }

    /// The app served with `tenants` as what every caller sees (none: the
    /// caller's own), its files in memory; `acme` with a holder, and `other`.
    async fn served_by(tenants: bool, rule: asset::TenantRule) -> Served {
        let fixture = paydirt_test::Fixture::new().unwrap();
        let (tenant, other) = (paydirt_test::id(1, 400), paydirt_test::id(1, 401));
        let holder = paydirt_test::id(2, 402);
        let assets = asset::Config::default()
            .on(Arc::new(asset::flob::MemStores::new()))
            .unwrap();
        fixture
            .store(MODEL, POLICIES)
            .unwrap()
            .seed(vec![
                ("app.Tenant".into(), json!({"id":STANDARD.encode(tenant),"alias":"acme"})),
                ("app.Tenant".into(), json!({"id":STANDARD.encode(other),"alias":"other"})),
                ("app.Holder".into(), json!({"id":STANDARD.encode(holder),"tenant":{"id":STANDARD.encode(tenant)},"alias":"admin"})),
            ])
            .unwrap();
        let mut db = Database::from_store(
            fixture.store(MODEL, POLICIES).unwrap(),
            &json!({"member":hex::encode(tenant)}).to_string(),
        )
        .unwrap()
        .allow_general_writes(true)
        .with_assets(Some(assets.clone()));
        if tenants {
            db = db.with_tenant_policy(move |_, _| Ok(Some(vec![tenant, other])));
        }
        let (routes, files) = fleet::serve(db, "files".into());
        let uploads = Arc::new(AtomicUsize::new(0));
        let counted = uploads.clone();
        let files = fleet::storage::asset_routes(files.unwrap().with_tenant_rule(rule)).layer(
            paydirt_server::axum::middleware::from_fn(move |r: paydirt_server::axum::extract::Request, next: paydirt_server::axum::middleware::Next| {
                counted.fetch_add(1, Ordering::SeqCst);
                next.run(r)
            }),
        );
        let host = paydirt_server::Host::bind_with_routes(
            "127.0.0.1:0".parse().unwrap(),
            Default::default(),
            "files",
            routes,
            files,
        )
        .await
        .unwrap();
        let base = format!("http://{}", host.local_addr().unwrap());
        tokio::spawn(paydirt::spin::Workers::default().run(
            paydirt::spin::Lease::Local,
            std::future::pending(),
            move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
        ));
        Served { fixture, tenant, other, holder, assets, base, uploads }
    }

    impl Served {
        /// The command line `args` against the server as the member, its
        /// files uploaded by a client of the server's address or, with
        /// `client` false, sent inside the call; and how often it connected.
        async fn run(&self, args: &[&str], client: bool) -> (Result<()>, usize) {
            let policies: paydirt_store::Policies = serde_json::from_str(POLICIES).unwrap();
            let tree = Tree::new(&policies).unwrap();
            let args: Vec<String> = args.iter().map(|v| v.to_string()).collect();
            let connected = std::cell::Cell::new(0);
            let base = self.base.clone();
            let r = run_tree(
                &args,
                &policies,
                &tree,
                || {
                    connected.set(connected.get() + 1);
                    let (c, v) = rpc_client(&base, Some("member"))?;
                    Ok((c, v, ()))
                },
                || {
                    Ok(client.then(|| {
                        Client::new(&self.base)
                            .unwrap()
                            .with_header("authorization", "Bearer member")
                            .unwrap()
                    }))
                },
            )
            .await;
            (r, connected.get())
        }

        /// The robot `alias` of `tenant`, read below the wall, if there is one.
        fn robot(&self, tenant: [u8; 16], alias: &str) -> Option<Value> {
            self.fixture
                .store(MODEL, POLICIES)
                .unwrap()
                .call(
                    &Scope::Internal,
                    Call {
                        entity: "app.Robot".into(),
                        method: "Get".into(),
                        request: json!({"ref":{"slug":{"tenant":{"id":STANDARD.encode(tenant)},"alias":alias}}}),
                    },
                )
                .ok()
        }
    }

    /// A file of `content` named `name`, in a directory of the test's.
    fn written(name: &str, content: &[u8]) -> String {
        let dir = std::env::temp_dir().join(format!("files-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, content).unwrap();
        p.to_string_lossy().into_owned()
    }

    fn digest(content: &[u8]) -> String {
        asset::flob::Digest::from_bytes(content).into_string()
    }

    fn connect_error(e: &Box<dyn std::error::Error>) -> &connectrpc::ConnectError {
        e.downcast_ref::<connectrpc::ConnectError>()
            .unwrap_or_else(|| panic!("not a refusal of the server: {e}"))
    }

    /// TestACommandUploadsAFileItNames: `"@path"` is that file, asked about
    /// and sent over HTTP before the call, and written as the `ref` the
    /// upload answered, with the file's name and the type its extension says;
    /// an extension nobody knows says no type at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_uploads_a_file_it_names() {
        let s = served(false).await;
        let content = b"%PDF-1.7 how to keep a robot";
        let p = written("manual.pdf", content);
        let (r, _) = s
            .run(&["robot", "add", "-o", "json", "@acme/arm-01", &format!(r#"{{"manual": "@{p}"}}"#)], true)
            .await;
        r.unwrap();
        assert_eq!(s.uploads.load(Ordering::SeqCst), 2, "the file was not asked about and sent over HTTP");
        let v = s.robot(s.tenant, "arm-01").expect("the row");
        assert_eq!(v["manual"]["ref"]["digest"], digest(content));
        assert_eq!(v["manual"]["name"], "manual.pdf");
        assert_eq!(v["manual"]["mediaType"], "application/pdf");
        assert_eq!(v["manual"]["ref"]["url"], s.assets.url(&s.tenant, &digest(content)));

        let other = b"revised";
        let q = written("manual.rev7", other);
        let (r, _) = s
            .run(&["robot", "patch", "@acme/arm-01", &format!(r#"{{"manual": "@{q}", "date_updated_force": true}}"#)], true)
            .await;
        r.unwrap();
        let v = s.robot(s.tenant, "arm-01").unwrap();
        assert_eq!(v["manual"]["ref"]["digest"], digest(other));
        assert_eq!(v["manual"]["name"], "manual.rev7");
        assert!(v["manual"].get("mediaType").is_none_or(|t| t == ""), "{v}");
    }

    /// TestACommandWithNoClientSendsTheFileInTheCall: with no client the
    /// file's bytes are written inside the call and kept as an upload is; one
    /// larger than the server takes there is refused by the server, saying
    /// what the command was missing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_with_no_client_sends_the_file_in_the_call() {
        use futures_util::io::AsyncReadExt;
        let s = served(false).await;
        let content = b"small enough for the call";
        let p = written("note.txt", content);
        let (r, _) = s.run(&["robot", "add", "@acme/arm-01", &format!(r#"{{"manual": "@{p}"}}"#)], false).await;
        r.unwrap();
        assert_eq!(s.uploads.load(Ordering::SeqCst), 0);
        let v = s.robot(s.tenant, "arm-01").unwrap();
        assert_eq!(v["manual"]["name"], "note.txt");
        assert_eq!(v["manual"]["mediaType"], "text/plain");
        let (mut f, _, _) = s
            .assets
            .open(&s.tenant, v["manual"]["ref"]["digest"].as_str().unwrap())
            .await
            .unwrap();
        let mut kept = Vec::new();
        f.read_to_end(&mut kept).await.unwrap();
        assert_eq!(kept, content);

        let large = written("large.bin", &vec![7; 70 << 10]);
        let (r, _) = s.run(&["robot", "add", "@acme/arm-02", &format!(r#"{{"manual": "@{large}"}}"#)], false).await;
        let e = r.unwrap_err();
        let c = connect_error(&e);
        assert_eq!(c.code, connectrpc::ErrorCode::InvalidArgument, "{e}");
        let fields: Vec<String> = asset::client::violations(c).into_iter().map(|(f, _)| f).collect();
        assert_eq!(fields, vec!["manual.embedded"]);
        assert!(e.to_string().contains(&large), "{e}");
        assert!(e.to_string().contains("server's HTTP address"), "{e}");
    }

    /// TestACommandRefusesAFileItCannotReadBeforeAnyCall: a file not there,
    /// or a directory, is the command line's mistake, said before anything is
    /// uploaded or connected -- even with another file before it that could
    /// be sent (here two items of one AddMany: a command takes one request
    /// document, where payday's takes several).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_refuses_a_file_it_cannot_read_before_any_call() {
        let s = served(false).await;
        let there = written("there.txt", b"there");
        let missing = std::env::temp_dir().join(format!("missing-{}.pdf", uuid::Uuid::now_v7()));
        let missing = missing.to_string_lossy().into_owned();
        let dir = std::env::temp_dir().to_string_lossy().into_owned();
        let tenant = STANDARD.encode(s.tenant);
        for (what, args, at) in [
            ("missing", vec!["robot".to_owned(), "add".into(), "@acme/arm-01".into(), format!(r#"{{"manual": "@{missing}"}}"#)], "REQ: manual:"),
            ("directory", vec!["robot".into(), "add".into(), "@acme/arm-01".into(), format!(r#"{{"manual": "@{dir}"}}"#)], "REQ: manual:"),
            (
                "the second of two",
                vec!["robot".into(), "addmany".into(), format!(
                    r#"{{"items":[{{"tenant":{{"id":"{tenant}"}},"alias":"arm-01","manual":"@{there}"}},{{"tenant":{{"id":"{tenant}"}},"alias":"arm-02","manual":"@{missing}"}}]}}"#
                )],
                "REQ: items.1.manual:",
            ),
        ] {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let (r, connected) = s.run(&args, true).await;
            let e = r.expect_err(what);
            assert!(e.to_string().contains(at), "{what}: {e}");
            assert_eq!(connected, 0, "{what}: connected");
            assert_eq!(s.uploads.load(Ordering::SeqCst), 0, "{what}: a file was uploaded");
        }
    }

    /// TestAStrictRequestNamesNoFile: `--in protojson` reads no `"@path"`,
    /// as it reads no reference: a string is not a `payday.Asset` there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_strict_request_names_no_file() {
        let s = served(false).await;
        let p = written("note.txt", b"x");
        let (r, _) = s
            .run(&["robot", "add", "--in", "protojson", "@acme/arm-01", &format!(r#"{{"manual": "@{p}"}}"#)], true)
            .await;
        let e = r.unwrap_err();
        assert!(e.to_string().contains("REQ:"), "{e}");
        assert!(s.robot(s.tenant, "arm-01").is_none());
        assert_eq!(s.uploads.load(Ordering::SeqCst), 0);
    }

    /// TestACommandUploadsForTheTenantItIsTold: a caller who sees two tenants
    /// attaches a file to a row of the one that is not their own. Without
    /// --files-for the file goes to their own tenant's namespace, which the row
    /// does not take from; with it, to the row's. An identifier of something
    /// else is the command line's mistake.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_uploads_for_the_tenant_it_is_told() {
        let s = served_by(true, asset::in_scope()).await;
        let content = b"a manual for the other tenant's arm";
        let p = written("manual.pdf", content);
        let req = format!(r#"{{"manual": "@{p}"}}"#);
        let other = paydirt::format_id(&s.other).unwrap();

        let (r, _) = s.run(&["robot", "add", "@other/arm-01", &req], true).await;
        let e = r.unwrap_err().to_string();
        assert!(e.contains("manual.ref.digest"), "{e}");
        assert!(e.contains("was uploaded for the caller's own tenant, and a row takes only a file uploaded for its own: for a row of another tenant, say that tenant with --files-for <tenant>"), "{e}");

        // With the flag naming a tenant the row is not of, which of them it was.
        let own = paydirt::format_id(&s.tenant).unwrap();
        let (r, _) = s.run(&["robot", "add", "--files-for", &own, "@other/arm-01", &req], true).await;
        let e = r.unwrap_err().to_string();
        assert!(e.contains(&format!("was uploaded for tenant {own} (--files-for)")), "{e}");
        for alias in ["arm-01", "arm-03"] {
            let (r, _) = s.run(&["robot", "add", "--files-for", &other, &format!("@other/{alias}"), &req], true).await;
            r.unwrap();
            let v = s.robot(s.other, alias).expect(alias);
            assert_eq!(v["manual"]["ref"]["digest"], digest(content));
            assert_eq!(v["manual"]["ref"]["url"], s.assets.url(&s.other, &digest(content)));
        }
        // Where each went: without the flag to the caller's own tenant, with
        // it to the row's alone (a file of its own, so that the first does
        // not answer for it).
        assert!(s.assets.open(&s.tenant, &digest(content)).await.is_ok());
        let only = b"only the other tenant's";
        let q = written("manual.pdf", only);
        let (r, _) = s
            .run(&["robot", "add", "--files-for", &other, "@other/arm-04", &format!(r#"{{"manual": "@{q}"}}"#)], true)
            .await;
        r.unwrap();
        assert!(s.assets.open(&s.other, &digest(only)).await.is_ok());
        assert!(s.assets.open(&s.tenant, &digest(only)).await.is_err(), "the file went to the caller's own tenant");

        let holder = paydirt::format_id(&s.holder).unwrap();
        let (r, connected) = s.run(&["robot", "add", "--files-for", &holder, "@other/arm-02", &req], true).await;
        let e = r.unwrap_err();
        assert!(e.to_string().contains("--files-for"), "{e}");
        assert_eq!(connected, 0);

        // A server told nothing takes files for the caller's own tenant alone.
        let closed = served(true).await;
        let other = paydirt::format_id(&closed.other).unwrap();
        let (r, _) = closed.run(&["robot", "add", "--files-for", &other, "@other/arm-01", &req], true).await;
        let e = r.unwrap_err();
        assert_eq!(e.downcast_ref::<connectrpc::ConnectError>().unwrap().code, connectrpc::ErrorCode::NotFound, "{e}");
        assert!(e.to_string().contains(&format!("the server takes no file from this caller for tenant {other}")), "{e}");
    }

    /// A server that was told no rule of which tenants' files a caller reaches.
    async fn served(tenants: bool) -> Served {
        served_by(tenants, asset::own_tenant()).await
    }
}
