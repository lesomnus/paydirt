//! What the fleet app's sandbox starts with, in place of the one `paydirt sandbox
//! init` writes: the first rows payday's `internal/apptest/ts/CONFORMANCE.md` asks
//! of the sandbox its browser suite starts. The tenant `acme`, and in it the
//! holders `admin` and `op-000` to `op-199`, with the same identifiers every time
//! they are written.
use base64::{Engine, engine::general_purpose::STANDARD};
use paydirt_store::{Call, Fault, Transaction};
use serde_json::{Value, json};

pub fn rows(tx: &mut Transaction<'_>) -> Result<(), Fault> {
    let acme = id(1, 0);
    add(tx, "app.Tenant", json!({"id": acme, "alias": "acme"}))?;
    let holders = std::iter::once("admin".to_owned()).chain((0..200).map(|i| format!("op-{i:03}")));
    for (i, alias) in holders.enumerate() {
        add(
            tx,
            "app.Holder",
            json!({"id": id(2, i as u8), "tenant": {"id": acme}, "alias": alias}),
        )?;
    }
    Ok(())
}

/// The `n`th identifier of `domain`, as protobuf JSON has one.
fn id(domain: u8, n: u8) -> String {
    STANDARD.encode([
        0x01, 0x99, 0xc3, 0xf4, 0x2a, 0x10, 0x8a, 0xbc, 0x8a, domain, 0, 0, 0, 0, 0, n,
    ])
}

fn add(tx: &mut Transaction<'_>, entity: &str, request: Value) -> Result<Value, Fault> {
    tx.call(Call {
        entity: entity.into(),
        method: "Add".into(),
        request,
    })
}
