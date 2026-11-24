//! Host-only admission of the record registry the v0.2.5 release wrote
//! (`ADR-0384` decisions 7 and 19(b), the epoch-1 reader of the conversion).
//!
//! The v0.2.5 binary completes every store it opens to its final record
//! registry. Storage format V2 keys durable envelopes by compact tag and
//! revision, so that registry's rows decode under this binary unchanged; only
//! the digest differs, through record schemas this binary has since extended.
//! The ordinary open admits no such digest and refuses the store before
//! reading a row. The stopped-node conversion host, and nothing else, enables
//! this admission for its own process, after it holds the store's exclusive
//! maintenance owner and has classified its markers as v0.2.5's. A process
//! that enabled it never serves: the host exits when its run ends.

use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_types::SchemaHash;

/// The record-registry digest a v0.2.5 store carries once that binary has
/// opened it (`riffdb.previous-binaries/v1`, v0.2.5 `9aff4ad80`).
pub(crate) const V025_FINAL_REGISTRY: SchemaHash = SchemaHash::from_bytes([
    53, 110, 71, 104, 90, 191, 186, 231, 82, 230, 71, 227, 209, 110, 94, 182, 171, 3, 26, 71, 146,
    149, 76, 232, 98, 151, 81, 0, 131, 61, 109, 122,
]);

static CONVERSION_PROCESS: AtomicBool = AtomicBool::new(false);

/// Admits [`V025_FINAL_REGISTRY`] for the rest of this process. Called only by
/// the conversion intake under the exclusive maintenance owner.
pub(crate) fn enter_conversion_process() {
    CONVERSION_PROCESS.store(true, Ordering::Release);
}

/// Whether `digest` is the v0.2.5 registry and this process is the
/// conversion host. Every gate that admits the current registry admits this
/// digest as it would the current one, and nowhere else.
pub(crate) fn admits(digest: &SchemaHash) -> bool {
    *digest == V025_FINAL_REGISTRY && CONVERSION_PROCESS.load(Ordering::Acquire)
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CVT-006
    #[test]
    fn the_v025_registry_is_not_the_current_one() {
        assert_ne!(
            V025_FINAL_REGISTRY,
            riffdb_storage_api::proto_codec::current_record_registry_digest()
        );
    }
}
