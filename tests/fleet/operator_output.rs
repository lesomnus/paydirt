//! What the operator's command line prints, and where: payday's
//! `pdcmd_test.go`, by the app's own binary against the app as it is served.
use base64::{Engine, engine::general_purpose::STANDARD};
use fleet::transport::{Database, MODEL, POLICIES};
use serde_json::{Value, json};
use std::process::Command;

struct Served {
    _fixture: paydirt_test::Fixture,
    base: String,
}

/// An Invitation with two items of its own, and one with none.
const FULL: u8 = 1;
const BARE: u8 = 2;

fn invitation(n: u8) -> [u8; 16] {
    paydirt_test::id(81, n.into())
}

/// The app served to `member` of `acme`, which has three robots.
async fn served() -> Served {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let tenant = paydirt_test::id(1, 500);
    let mut rows = vec![(
        "app.Tenant".into(),
        json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
    )];
    for (n, alias) in [(501, "arm-01"), (502, "arm-02"), (503, "arm-03")] {
        rows.push((
            "app.Robot".into(),
            json!({"id":STANDARD.encode(paydirt_test::id(7, n)),"tenant":{"id":STANDARD.encode(tenant)},"alias":alias}),
        ));
    }
    for (n, items) in [
        (FULL, json!([{"what":"weld"},{"what":"paint"}])),
        (BARE, json!([])),
    ] {
        rows.push((
            "app.Invitation".into(),
            json!({"id":STANDARD.encode(invitation(n)),"recipient":STANDARD.encode(tenant),"items":items}),
        ));
    }
    fixture
        .store(MODEL, POLICIES)
        .unwrap()
        .seed(rows)
        .unwrap();
    let db = Database::from_store(
        fixture.store(MODEL, POLICIES).unwrap(),
        &json!({"member":hex::encode(tenant)}).to_string(),
    )
    .unwrap()
    .with_assets(Some(
        paydirt::asset::Config::default()
            .on(std::sync::Arc::new(paydirt::asset::flob::MemStores::new()))
            .unwrap(),
    ));
    let (routes, _) = fleet::serve(db, "output".into());
    let host = paydirt_server::Host::bind(
        "127.0.0.1:0".parse().unwrap(),
        Default::default(),
        "output",
        routes,
    )
    .await
    .unwrap();
    let base = format!("http://{}", host.local_addr().unwrap());
    tokio::spawn(paydirt::spin::Workers::default().run(
        paydirt::spin::Lease::Local,
        std::future::pending(),
        move |stop| async move { host.serve(stop).await.map_err(|e| e.to_string()) },
    ));
    Served {
        _fixture: fixture,
        base,
    }
}

/// What a command answered: whether it did, its stdout and its stderr.
struct Said(bool, String, String);

/// Runs the app's command line `args` against `base`, its tree built with the
/// formats and the default `options` names (`tests/fleet/commands.rs`).
fn run(base: &str, options: &[(&str, &str)], args: &[&str]) -> Said {
    let out = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(args)
        .env("PAYDIRT_URL", base)
        .env("PAYDIRT_TOKEN", "member")
        .envs(options.iter().copied())
        .output()
        .unwrap();
    let text = |v| String::from_utf8(v).unwrap();
    Said(out.status.success(), text(out.stdout), text(out.stderr))
}

const FORMATS: &str = "FLEET_TEST_FORMATS";
const DEFAULT: &str = "FLEET_TEST_DEFAULT";
/// Where nothing listens: what is refused, or helped, before a connection.
const NOWHERE: &str = "http://127.0.0.1:1";

/// TestAPageWithMoreSaysSoBesideTheRows: a table and `-o name` have no place
/// for `next`, so a list with another page says it on stderr, with the cursor
/// that carries on, and stdout is the rows; nothing is said on the last page,
/// nor by the formats that have the cursor in them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_with_more_says_so_beside_the_rows() {
    let s = served().await;
    let list = |options: &[(&str, &str)], args: &[&str]| {
        let Said(ok, out, err) = run(&s.base, options, &[&["robot", "list"], args].concat());
        assert!(ok, "{args:?}: {err}");
        (out, err)
    };
    const MORE: &str = "list: there are more rows than are shown; carry on with --next ";

    for (format, head) in [("name", 0), ("table", 1), ("wide", 1)] {
        let (out, err) = list(&[], &["-o", format, "--size", "2"]);
        assert_eq!(out.lines().count(), head + 2, "{format}: {out}");
        let next = err.strip_prefix(MORE).unwrap_or_else(|| panic!("{format}: {err:?}"));
        assert_eq!(err.lines().count(), 1, "{format}: {err}");

        let (out, err) = list(&[], &["-o", format, "--size", "2", "--next", next.trim()]);
        assert_eq!(out.lines().count(), head + 1, "{format}: {out}");
        assert_eq!(err, "", "{format}: the last page");

        let (_, err) = list(&[], &["-o", format]);
        assert_eq!(err, "", "{format}: a list that is one page");
    }

    // A table by default, and one of the app's own.
    for options in [vec![(DEFAULT, "table")], vec![(DEFAULT, "table"), (FORMATS, "table")]] {
        let (_, err) = list(&options, &["--size", "2"]);
        assert!(err.starts_with(MORE), "{options:?}: {err}");
    }
    for format in ["pretty", "json", "protojson", "prototext"] {
        let (out, err) = list(&[], &["-o", format, "--size", "2"]);
        assert!(out.contains("next"), "{format}: {out}");
        assert_eq!(err, "", "{format}");
    }
}

/// TestAFormatAnAppAddedIsInTheHelp: `-o`'s help lists what it takes in this
/// app and which is the default, and a refusal lists the same names.
#[test]
fn a_format_an_app_added_is_in_the_help() {
    let options = [(FORMATS, "shout,csv,table"), (DEFAULT, "shout")];
    // `label` is the fleet's own, in every tree of it.
    const ALL: &str =
        "pretty, json, prototext, protojson, name, table, wide, csv, label, shout, template=...";

    for args in [
        vec!["holder", "get", "--help"],
        vec!["holder", "list", "--help"],
        vec!["holder", "add", "--help"],
        vec!["search", "--help"],
    ] {
        let Said(ok, out, err) = run(NOWHERE, &options, &args);
        assert!(ok, "{args:?}: {err}");
        assert!(out.contains(&format!("one of: {ALL} (default shout)")), "{args:?}: {out}");
    }
    for args in [
        vec!["holder", "get", "-o", "yaml", "@acme/admin"],
        vec!["search", "-o", "yaml", "arm"],
    ] {
        let Said(ok, _, err) = run(NOWHERE, &options, &args);
        assert!(!ok, "{args:?}");
        assert!(err.contains(&format!("-o yaml: not a format; one of {ALL}")), "{args:?}: {err}");
    }
}

/// TestWhatAScriptReadsIsNotReplaced: `-o json` is the same document in every
/// app, so a tree that gives the name another meaning is refused whatever
/// command is typed, and so is one whose default is no format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_script_reads_is_not_replaced() {
    // The connection is never asked for: help and completion are refused too.
    let refused = |options: &[(&str, &str)], says: &str| {
        for args in [
            vec!["--help"],
            vec!["completion", "robot"],
            vec!["robot", "list"],
        ] {
            let Said(ok, out, err) = run(NOWHERE, options, &args);
            assert!(!ok, "{options:?} {args:?}: {out}");
            // The error is printed as `main` returns it, its quotes escaped.
            assert!(err.replace('\\', "").contains(says), "{options:?} {args:?}: {err}");
        }
    };
    for name in ["json", "protojson", "prototext", "name"] {
        refused(
            &[(FORMATS, name)],
            &format!("Tree::formats replaces \"{name}\", which means the same in every app"),
        );
    }
    refused(
        &[(DEFAULT, "tabel")],
        "Tree::default: -o tabel: not a format; one of pretty, json,",
    );
    for name in ["json", "template={{.id}}", "csv"] {
        let Said(ok, _, err) = run(NOWHERE, &[(FORMATS, "csv"), (DEFAULT, name)], &["--help"]);
        assert!(ok, "{name}: {err}");
    }

    // What a person reads is the app's to replace, asked for or not.
    let s = served().await;
    for args in [
        vec!["tenant", "get", "@acme"],
        vec!["tenant", "get", "-o", "pretty", "@acme"],
    ] {
        let Said(ok, out, err) = run(&s.base, &[(FORMATS, "pretty")], &args);
        assert!(ok, "{args:?}: {err}");
        assert_eq!(out, "mine\n", "{args:?}");
    }
    // And the default is what no `-o` prints, of a search as of the rest.
    let Said(ok, out, err) = run(&s.base, &[(DEFAULT, "name")], &["search", "-t", "robot", "arm-01"]);
    assert!(ok, "{err}");
    assert_eq!(out.trim().len(), 36, "one identifier: {out}");
}

/// TestAnEntitysItemsAreItsOwn: a message is a list because it is what a List
/// answers with, and not because it has a field called `items`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entitys_items_are_its_own() {
    let s = served().await;
    let get = |n: u8, format: &str| {
        let id = paydirt::format_id(&invitation(n)).unwrap();
        let Said(ok, out, err) = run(&s.base, &[], &["invitation", "get", "-o", format, &id]);
        assert!(ok, "{format}: {err}");
        (id, out)
    };

    let (id, out) = get(FULL, "name");
    assert_eq!(out, format!("{id}\n"));
    let (id, out) = get(FULL, "pretty");
    let shown: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(shown["id"], id);
    assert_eq!(shown["items"], json!([{"what":"weld"},{"what":"paint"}]));
    let (id, out) = get(FULL, "wide");
    assert!(!out.contains("weld"), "{out}");
    assert_eq!(out.lines().count(), 2, "a header and the Invitation: {out}");
    assert!(out.contains(&id), "{out}");

    // One with none is not a list with nothing in it.
    for format in ["json", "protojson", "prototext"] {
        let (_, out) = get(BARE, format);
        assert!(!out.contains("items"), "{format}: {out}");
    }
    let (_, out) = get(BARE, "table");
    assert!(!out.contains("(none)"), "{out}");
}

/// TestListReadsTheOtherWayAndInANamedOrder, of the name alone: `--order` is
/// the order of that name and not the one at a place in the schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_is_read_in_the_order_it_names() {
    let s = served().await;
    let list = |args: &[&str]| {
        let Said(ok, out, err) = run(&s.base, &[], &[&["robot", "list", "-o", "json"], args].concat());
        assert!(ok, "{args:?}: {err}");
        let v: Value = serde_json::from_str(&out).unwrap();
        let rows = v["items"].as_array().unwrap();
        rows.iter().map(|r| r["alias"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    let up = ["arm-01", "arm-02", "arm-03"];
    let down = ["arm-03", "arm-02", "arm-01"];
    assert_eq!(list(&["--order", "alias"]), up);
    assert_eq!(list(&["--order", "ALIAS", "--reverse"]), down);
}
