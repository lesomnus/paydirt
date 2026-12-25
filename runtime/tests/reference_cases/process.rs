//! What a store says of itself, and what of it stops a server: payday's
//! `storemark_test.go`, `migrate_test.go` and the index of `valid_test.go`.
//! A server here migrates as it opens the store, so opening is all there is.
use super::*;
use diesel::{QueryableByName, RunQueryDsl, sql_types::Text};

/// The one text `sql` reads from the database at `url`, as `value`.
fn read(url: &str, sql: &str) -> Option<String> {
    #[derive(QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        value: String,
    }
    let q = diesel::sql_query(sql);
    let mut rows: Vec<Row> = if url.starts_with("postgres") {
        #[cfg(feature = "postgres")]
        {
            q.load(&mut diesel::PgConnection::establish(url).unwrap())
                .unwrap()
        }
        #[cfg(not(feature = "postgres"))]
        unreachable!()
    } else {
        q.load(&mut diesel::SqliteConnection::establish(url).unwrap())
            .unwrap()
    };
    assert!(rows.len() < 2, "{sql}: more than one row");
    rows.pop().map(|r| r.value)
}
const MARK: &str = "\"pd_app__StoreMark\"";
fn says(url: &str, columns: &str) -> String {
    read(url, &format!("SELECT {columns} AS value FROM {MARK}")).expect("the store says nothing")
}
fn refused(r: paydirt_store::Result<Store>) -> String {
    let e = r.err().expect("the store was opened");
    assert_eq!(e.code, "failed_precondition", "{e}");
    e.message
}

#[test]
fn a_store_says_which_app_it_is_and_which_format_wrote_it() {
    backends(|input, url, sql| {
        let policies = input.policies.to_string();
        let open = || Store::open(url, &input.model, &policies);
        open().unwrap();
        assert_eq!(says(url, "CAST(f8 AS TEXT) || ':' || f9"), "1:app");
        assert!(says(url, "f10").starts_with("paydirt "));
        let id = if url.starts_with("postgres") {
            "encode(f1,'hex')"
        } else {
            "lower(hex(f1))"
        };
        assert_eq!(says(url, id), "000000000000800080fd000000000001");
        let first = says(url, "f11");
        assert_eq!(first, says(url, "f15"));

        // Opened again with nothing to migrate, and marked by this build.
        open().unwrap();
        assert_eq!(says(url, "f11"), first);
        // Last migrated by another build, of the same format.
        sql(&format!("UPDATE {MARK} SET f10 = 'an older build'"));
        open().unwrap();
        assert!(says(url, "f10").starts_with("paydirt "));
        assert!(says(url, "f11") > first);
        assert_eq!(says(url, "f15"), first, "when it was first marked");
        // A store from before there was a mark in it.
        sql(&format!("DELETE FROM {MARK}"));
        open().unwrap();
        assert_eq!(says(url, "CAST(f8 AS TEXT) || ':' || f9"), "1:app");

        for (set, why) in [
            (
                "f8 = 7, f10 = 'v0.9.0'",
                "a newer paydirt wrote this store: its format is 7, last migrated by v0.9.0",
            ),
            (
                "f9 = 'roster'",
                "this store is another app's: it says it is \"roster\"'s, and this app is \"app\"",
            ),
        ] {
            sql(&format!("UPDATE {MARK} SET {set}"));
            let said = refused(open());
            assert!(said.starts_with(why), "{said}");
            sql(&format!("UPDATE {MARK} SET f8 = 1, f9 = 'app'"));
        }
        // Said before the recorded model is read, which this build may not be
        // able to: a newer one wrote it.
        sql(&format!(
            "UPDATE {MARK} SET f8 = 7; UPDATE paydirt_schema SET model = '{{\"version\":9}}' WHERE id = 1"
        ));
        let said = refused(open());
        assert!(
            said.starts_with("a newer paydirt wrote this store"),
            "{said}"
        );
    });
}

/// Another package's app has its mark in a table of its own name, and nothing
/// is added to its store.
#[test]
fn a_store_of_another_package_is_another_apps() {
    backends(|input, url, _| {
        let policies = input.policies.to_string();
        let roster = |s: &str| s.replace("app.StoreMark", "roster.StoreMark");
        Store::open(url, &roster(&input.model), &roster(&policies)).unwrap();
        let said = refused(Store::open(url, &input.model, &policies));
        assert!(
            said.starts_with("this store is another app's: it says it is \"roster\"'s"),
            "{said}"
        );
        let tables = if url.starts_with("postgres") {
            "SELECT relname::text AS value FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND relname='pd_app__StoreMark'"
        } else {
            "SELECT name AS value FROM sqlite_master WHERE name='pd_app__StoreMark'"
        };
        assert_eq!(read(url, tables), None);
    });
}

#[test]
fn an_index_the_schema_does_not_declare_stays_and_stops_nothing() {
    backends(|input, url, sql| {
        let policies = input.policies.to_string();
        let open = || Store::open(url, &input.model, &policies);
        open().unwrap();
        sql("CREATE INDEX outbox_queue ON \"pd_app__Outbox\" (f1)");
        open().unwrap();
        open().unwrap();
        // There still, since nothing dropped it.
        sql("DROP INDEX outbox_queue");
        open().unwrap();

        // One the schema does declare is still missed.
        let declared = if url.starts_with("postgres") {
            "SELECT min(c.relname)::text AS value FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_class t ON t.oid=i.indrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname='pd_app__Robot' AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid=c.oid)"
        } else {
            "SELECT min(name) AS value FROM sqlite_master WHERE type='index' AND tbl_name='pd_app__Robot' AND sql IS NOT NULL"
        };
        let name = read(url, declared).unwrap();
        sql(&format!("DROP INDEX \"{name}\""));
        let said = refused(open());
        assert!(said.contains("drifted"), "{said}");
    });
}

/// Processes that start at once on one new database: each migrates it, one
/// after another, and none fails on a table another has just made. payday
/// promises it of PostgreSQL alone; here a file waits its turn too.
#[test]
fn servers_that_start_together_all_migrate() {
    backends(|input, url, _| {
        let policies = input.policies.to_string();
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|s| {
            let all: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        Store::open(url, &input.model, &policies).map(|_| ())
                    })
                })
                .collect();
            for t in all {
                t.join().unwrap().unwrap();
            }
        });
        assert_eq!(says(url, "CAST(f8 AS TEXT) || ':' || f9"), "1:app");
    });
}
