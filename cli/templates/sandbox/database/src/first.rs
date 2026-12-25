//! What this app's sandbox starts with, on a database with nothing in it: who a
//! page may sign in as, and what it finds. Yours to change.
//!
//! A page calls as `authorization: Plain @acme/admin`, so an app whose server is
//! also built by another implementation of payday says the same aliases in both.
//! Identifiers are new with each database: a page finds a row by its alias.
use paydirt_store::{Call, Fault, Transaction};
use serde_json::{Value, json};

/// Written below the wall and all at once, where a tenant can be put up. The rows
/// are requests of each entity's `Add`, as protobuf JSON.
pub fn rows(tx: &mut Transaction<'_>) -> Result<(), Fault> {
    let tenant = add(tx, "__APP_PACKAGE__.Tenant", json!({"alias": "acme", "name": "Acme"}))?;
    add(
        tx,
        "__APP_PACKAGE__.Holder",
        json!({"tenant": {"id": tenant["id"]}, "alias": "admin"}),
    )?;
    Ok(())
}

fn add(tx: &mut Transaction<'_>, entity: &str, request: Value) -> Result<Value, Fault> {
    tx.call(Call { entity: entity.into(), method: "Add".into(), request })
}
