//! What reaches the store where a Guard is installed: every kind of
//! [Packet] is one the Guard decides, or one listed here with why it reads
//! and writes nothing the relations decide. A kind on neither list is not
//! sent ([sendable]), so a kind added to the store is refused where a Guard
//! is installed until it is put on one of them.
use crate::{Fault, Packet, Result};

/// The kinds the Guard decides, each with how.
pub const GUARDED_PACKETS: &[(&str, &str)] = &[
    (
        "Decided",
        "a call to the store with what the Guard decided of it, met as a predicate of every read",
    ),
    (
        "Call",
        "only the Guard's own reads (GUARDS_OWN_READS), under the wall alone, which decide a call",
    ),
    (
        "AccountCall",
        "only the Guard's own reads (GUARDS_OWN_READS), as Call",
    ),
    (
        "AssetTenant",
        "the read of the row a file is claimed for, decided as that row's Get and sent with its verdict",
    ),
    (
        "BeginOrigin",
        "a transaction begun with the call it is for, whose input it checks: only of a call the Guard decided before it was begun",
    ),
];

/// The kinds sent as they are, each with why: none reads or writes a row of
/// an entity a Guard can select for a caller's call.
pub const UNGUARDED_PACKETS: &[(&str, &str)] = &[
    ("Begin", "begins a transaction, and reads and writes no row"),
    ("Finish", "ends a transaction, and reads and writes no row"),
    (
        "Settle",
        "ends a transaction, and says which access records it leaves",
    ),
    (
        "Concerning",
        "names the second tenant the transaction's writes are filed for",
    ),
    (
        "Because",
        "says why the transaction's writes are made, for the trail",
    ),
    (
        "Observe",
        "writes an access record, an entity no pattern selects",
    ),
    (
        "BufferObservation",
        "buffers an access record, an entity no pattern selects",
    ),
    ("FlushAccess", "writes the buffered access records"),
    (
        "ObservedNames",
        "writes an access record of the names a call carried",
    ),
    (
        "RefusedWrites",
        "writes an access record of the writes a call was refused",
    ),
    (
        "SessionHolder",
        "the caller's own holder, read to know who calls before any call",
    ),
    (
        "ResolveAccount",
        "the account's membership, read to know who calls before any call",
    ),
    (
        "TenantByAlias",
        "the file route's `@alias`, read as payday's file handler reads it, with the app's ungated read: a file is not asked about",
    ),
    (
        "TenantOfHolder",
        "the tenant of whom an issuer signed in, read to know who calls before any call",
    ),
    (
        "AssetRefs",
        "the deployment's own read of the files rows hold, below every wall, for no caller",
    ),
];

/// The store's calls the Guard makes itself, through [super::Reach], while it
/// decides a call: the only calls sent in a [Packet::Call] or a
/// [Packet::AccountCall] where a Guard is installed.
pub const GUARDS_OWN_READS: &[&str] = &["$relation_names", "$past_subjects"];

/// Whether `packet` may be sent to the store where a Guard is installed: a
/// kind the Guard decides, sent as it decides it, or a kind listed as
/// touching nothing it decides. Anything else is `Internal`, and logged: it
/// is the server's own mistake, never the caller's.
pub fn sendable(packet: &Packet) -> Result<()> {
    let kind = packet.kind();
    let refused = |why: &str| {
        paydirt::log::say(&format!(
            "level=ERROR msg=\"relations: a packet was not sent\" kind={kind:?} why={why:?}"
        ));
        Err(Fault::internal(NOT_SENT))
    };
    if UNGUARDED_PACKETS.iter().any(|(k, _)| *k == kind) {
        return Ok(());
    }
    if !GUARDED_PACKETS.iter().any(|(k, _)| *k == kind) {
        return refused("a kind the relations say nothing of");
    }
    match packet {
        Packet::Call { call, .. } | Packet::AccountCall { call, .. }
            if !GUARDS_OWN_READS.contains(&call.method.as_str()) =>
        {
            refused("a call not decided")
        }
        Packet::AssetTenant { verdict: None, .. } => refused("a read of a row not decided"),
        Packet::BeginOrigin {
            decided: false,
            origin,
            ..
        } if matches!(origin.method.as_str(), "Add" | "AddMany") => {
            refused("an input checked before its call was decided")
        }
        _ => Ok(()),
    }
}

/// What a packet [sendable] refuses is answered with.
pub const NOT_SENT: &str = "relations: this packet is not sent where a Guard is installed";
