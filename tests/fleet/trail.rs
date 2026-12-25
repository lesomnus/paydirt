//! `storage::TABLES`, payday's `pd.Tables` (`internal/apptest/cmd/tables_test.go`),
//! as an application reads it: whose the rows of every table are, and an order
//! they can be deleted in. That the list is the tables the database has is held
//! over the whole reference schema, in the store's `reference_cases/trail.rs`.
use fleet::{
    storage::TABLES,
    transport::{MODEL, POLICIES},
};
use paydirt_store::{
    Policies,
    paydirt_model::{Model, Of},
};

#[test]
fn every_table_of_the_app_is_listed_once_children_first() {
    let model = Model::parse(MODEL.as_bytes()).unwrap();
    let policies: Policies = serde_json::from_str(POLICIES).unwrap();
    let mut made: Vec<_> = model
        .entities
        .iter()
        .flat_map(|e| e.managed_tables())
        .collect();
    let mut listed: Vec<_> = TABLES.iter().map(|t| t.name).collect();
    let at = |name: &str| TABLES.iter().position(|t| t.name == name).unwrap();
    for e in &model.entities {
        for f in e.fields.iter().filter(|f| f.is_column()) {
            let Ok(to) = model.entity(&f.target) else {
                continue;
            };
            if to.name != e.name {
                assert!(at(&e.table()) < at(&to.table()), "{} to {}", e.name, to.name);
            }
        }
    }
    made.sort();
    listed.sort();
    assert_eq!(listed, made);
    for t in TABLES {
        assert_eq!(policies[t.entity].entity["domain"], t.domain);
    }
    let of = |entity: &str| TABLES.iter().find(|t| t.entity == entity).unwrap().of;
    assert_eq!(of("app.Robot"), Of::Tenant);
    assert_eq!(of("app.Reading"), Of::Tenant);
    assert_eq!(of("app.Audit"), Of::Payday);
}
