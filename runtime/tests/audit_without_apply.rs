#![cfg(all(not(target_arch = "wasm32"), feature = "sqlite"))]
//! An app whose entities have no Apply has no `patch/patch.proto` among its descriptors, and its writes are
//! recorded with their patch all the same.
use base64::{Engine, engine::general_purpose::STANDARD};
use paydirt_store::{Call, Frame, Packet, Scope, Store};
use serde_json::json;

const PATCH: &[u8] = b"patch/patch.proto";

fn holds(file: &[u8], text: &[u8]) -> bool {
    file.windows(text.len()).any(|w| w == text)
}
/// The descriptors without the files that are, or import, the patch schema: `FileDescriptorSet` is its files,
/// one after another, each the bytes of field 1.
fn without_apply(mut set: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut dropped = 0;
    while let Some(body) = set.strip_prefix(&[0x0a]) {
        let width = 1 + body.iter().position(|b| b & 0x80 == 0).unwrap();
        let len = body[..width]
            .iter()
            .rev()
            .fold(0, |n, b| n << 7 | usize::from(b & 0x7f));
        let (file, rest) = set.split_at(1 + width + len);
        if holds(file, PATCH) {
            dropped += 1;
        } else {
            out.extend_from_slice(file);
        }
        set = rest;
    }
    assert!(set.is_empty());
    assert!(dropped > 1, "the sample app declares an Apply");
    out
}

#[test]
fn a_write_is_recorded_with_its_patch() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(
        dir.path().join("app.db").to_str().unwrap(),
        include_str!("../../generated/storage/model.json"),
        include_str!("../../generated/storage/policies.json"),
    )
    .unwrap()
    .with_trail(
        Default::default(),
        &without_apply(include_bytes!("../../generated/storage/descriptors.binpb")),
        include_str!("../../generated/storage/admission.json"),
    )
    .unwrap();
    let tenant = paydirt::mint(1);
    let t = STANDARD.encode(tenant);
    let call = |entity: &str, method: &str, request| Call {
        entity: entity.into(),
        method: method.into(),
        request,
    };
    store
        .call(
            &Scope::Internal,
            call("app.Tenant", "Add", json!({"id":t,"alias":"t"})),
        )
        .unwrap();
    let frame: Frame = serde_json::from_value(
        json!({"tenant":tenant,"actor":paydirt::mint(2),"action":"/app.CellService/Add"}),
    )
    .unwrap();
    let id = || "r".to_owned();
    store.handle(Packet::Begin { id: id(), frame }).unwrap();
    let row = store
        .handle(Packet::Call {
            id: id(),
            call: call(
                "app.Cell",
                "Add",
                json!({"tenant":{"id":t},"alias":"cell-alias"}),
            ),
        })
        .unwrap();
    store
        .handle(Packet::Finish {
            id: id(),
            commit: true,
        })
        .unwrap();
    let page = store
        .call(
            &Scope::Internal,
            call(
                "app.Audit",
                "List",
                json!({"filters":[{"objectId":row["id"]}]}),
            ),
        )
        .unwrap();
    let audit = page["items"].as_array().unwrap();
    assert_eq!(audit.len(), 1, "{page}");
    let patch = STANDARD
        .decode(audit[0]["patch"].as_str().unwrap())
        .unwrap();
    assert!(holds(&patch, b"app.Cell") && holds(&patch, b"cell-alias"));
}
