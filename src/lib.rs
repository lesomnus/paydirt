//! Core types shared by native and WebAssembly Payday applications.
pub mod any;
pub mod asset;
pub mod environment;
pub mod log;
pub mod page;
#[cfg(all(feature = "watch-postgres", not(target_arch = "wasm32")))]
mod postgres;
pub mod rbac;
#[cfg(not(target_arch = "wasm32"))]
pub mod reach;
pub mod refusal;
pub mod search;
#[cfg(not(target_arch = "wasm32"))]
pub mod slow;
#[cfg(all(feature = "watch-postgres", not(target_arch = "wasm32")))]
pub mod spin;
pub mod tenant;

use uuid::Uuid;

/// A time-ordered Payday UUIDv8. The low twelve sequence bits come from UUIDv7.
pub fn mint(domain: u8) -> [u8; 16] {
    let mut bytes = Uuid::now_v7().into_bytes();
    bytes[6] = 0x80 | (bytes[6] & 15);
    bytes[9] = domain;
    bytes
}

pub fn format_id(bytes: &[u8]) -> Option<String> {
    Uuid::from_slice(bytes).ok().map(|u| u.to_string())
}

/// The UUID `v` writes: plain, braced, a URN or without hyphens, its digits in
/// either case. Whether a Payday app makes such a one is [domain_of]'s to say.
pub fn parse_id(v: &str) -> Option<[u8; 16]> {
    // The `uuid` crate takes the prefix of a URN in capitals, and payday does not.
    if v.starts_with(['u', 'U']) && !v.starts_with("urn:uuid:") {
        return None;
    }
    Uuid::parse_str(v).ok().map(|u| u.into_bytes())
}

/// The domain `bytes` name, if they are an identifier a Payday app makes
/// (payday's `pdid.From`). Domain 0 is of that shape, and names no kind.
pub fn domain_of(bytes: &[u8]) -> Option<u8> {
    (bytes.len() == 16 && bytes[6] >> 4 == 8 && bytes[8] >> 6 == 2).then(|| bytes[9])
}

pub fn has_domain(bytes: &[u8], domain: u8) -> bool {
    domain_of(bytes) == Some(domain)
}

// What `tests/refusing` calls this crate by.
#[cfg(test)]
extern crate self as paydirt;
#[cfg(all(
    test,
    any(
        feature = "watch-postgres",
        feature = "watch-nats",
        feature = "search-opensearch"
    )
))]
#[path = "../tests/refusing/mod.rs"]
mod refusing;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_go_ids_and_checks_shape() {
        // Layout example from Payday's pdid package.
        let id = Uuid::parse_str("0199c3f4-2a10-8abc-8a03-9f2e1c4d5b6a")
            .unwrap()
            .into_bytes();
        assert!(has_domain(&id, 3));
        assert!(!has_domain(&id, 7));
        assert!(!has_domain(&id[..15], 3));
        let mut wrong = id;
        wrong[8] = 0xc0;
        assert!(!has_domain(&wrong, 3));
        wrong = id;
        wrong[6] = 0x7a;
        assert!(!has_domain(&wrong, 3));
        let fresh = mint(7);
        assert!(has_domain(&fresh, 7));
        assert_ne!(fresh, mint(7));
    }

    #[test]
    fn authenticates_only_provisioned_tenant_tokens() {
        use std::collections::HashMap;
        let id = mint(1);
        let tokens =
            tenant::TenantTokens::new(HashMap::from([("first".into(), id.to_vec())]), 1).unwrap();
        assert_eq!(tokens.resolve("bearer first"), Some(id.as_slice()));
        assert_eq!(tokens.resolve("Bearer second"), None);
        assert_eq!(tokens.resolve("Basic first"), None);
        assert!(
            tenant::TenantTokens::new(HashMap::from([("first".into(), mint(7).to_vec())]), 1)
                .is_err()
        );
    }
}

pub mod watch;
