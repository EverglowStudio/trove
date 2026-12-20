//! Versioned deterministic random ordering keys (`trove.random.v1`).
//!
//! Never uses process-random `HashMap`/`RandomState`, page index, display position,
//! or localized names. Adding a child inserts it at its hash position while keeping
//! all unchanged siblings in their exact prior relative order.

use super::super::RANDOM_ORDER_VERSION;
use std::cmp::Ordering;

/// Generate a fresh persisted random seed (16 lowercase hex characters).
pub fn generate_random_seed() -> String {
    let mut bytes = [0u8; 8];
    #[cfg(unix)]
    {
        if getrandom::getrandom(&mut bytes).is_err() {
            let fallback = blake3::hash(uuid::Uuid::now_v7().as_bytes());
            bytes.copy_from_slice(&fallback.as_bytes()[..8]);
        }
    }
    #[cfg(not(unix))]
    {
        let fallback = blake3::hash(uuid::Uuid::now_v7().as_bytes());
        bytes.copy_from_slice(&fallback.as_bytes()[..8]);
    }
    encode_lower_hex(&bytes)
}

/// Compute the canonical versioned BLAKE3 sort digest for one child inside a
/// specific parent group path:
/// `blake3_derive_key("trove.random.v1", canonical_encode(version, seed, parent_scope_stable_ids, child_stable_id))`.
pub fn canonical_random_key(
    seed: &str,
    parent_scope_stable_ids: &[&str],
    child_stable_id: &str,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key(RANDOM_ORDER_VERSION);
    update_str(&mut hasher, RANDOM_ORDER_VERSION);
    update_str(&mut hasher, seed);
    hasher.update(&(parent_scope_stable_ids.len() as u64).to_be_bytes());
    for parent_id in parent_scope_stable_ids {
        update_str(&mut hasher, parent_id);
    }
    update_str(&mut hasher, child_stable_id);
    *hasher.finalize().as_bytes()
}

/// Canonical lowercase hex representation of `canonical_random_key` for cursor encoding.
pub fn canonical_random_key_hex(
    seed: &str,
    parent_scope_stable_ids: &[&str],
    child_stable_id: &str,
) -> String {
    encode_lower_hex(&canonical_random_key(
        seed,
        parent_scope_stable_ids,
        child_stable_id,
    ))
}

/// Deterministic comparison between two sibling stable IDs under a persisted random seed,
/// breaking exact hash ties by `child_stable_id ASC`.
pub fn compare_random_siblings(
    seed: &str,
    parent_scope_stable_ids: &[&str],
    left_id: &str,
    right_id: &str,
) -> Ordering {
    canonical_random_key(seed, parent_scope_stable_ids, left_id)
        .cmp(&canonical_random_key(
            seed,
            parent_scope_stable_ids,
            right_id,
        ))
        .then_with(|| left_id.cmp(right_id))
}

fn update_str(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn encode_lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_keys_are_deterministic_scope_isolated_and_insertion_stable() {
        let k1 = canonical_random_key("6b8e34c1", &["01-exact", "01-2GB+"], "cluster-a");
        let k2 = canonical_random_key("6b8e34c1", &["01-exact", "01-2GB+"], "cluster-a");
        assert_eq!(k1, k2);

        // Changing parent scope changes the derived key cleanly.
        let other_scope =
            canonical_random_key("6b8e34c1", &["01-exact", "02-500MB-2GB"], "cluster-a");
        assert_ne!(k1, other_scope);

        // Changing seed changes the derived key cleanly.
        let other_seed = canonical_random_key("1a2b3c4d", &["01-exact", "01-2GB+"], "cluster-a");
        assert_ne!(k1, other_seed);

        // Inserting a new sibling never alters the relative order of unchanged siblings.
        let mut base = vec!["c1", "c2", "c3", "c4", "c5"];
        base.sort_by(|a, b| compare_random_siblings("6b8e34c1", &["01-exact", "01-2GB+"], a, b));
        let mut expanded = vec!["c1", "c2", "c3", "c4", "c5", "c6", "c7"];
        expanded
            .sort_by(|a, b| compare_random_siblings("6b8e34c1", &["01-exact", "01-2GB+"], a, b));
        let projected: Vec<&str> = expanded
            .into_iter()
            .filter(|id| base.contains(id))
            .collect();
        assert_eq!(projected, base);
    }

    #[test]
    fn generated_seeds_are_valid_lowercase_hex_and_distinct() {
        let a = generate_random_seed();
        let b = generate_random_seed();
        assert_eq!(a.len(), 16);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_ne!(a, b);
    }
}
