//! The changelog history and source-hold table definitions every V3 store
//! holds. Nothing activates V3 on an earlier store (ADR-0399): the ADR-0186
//! activation primitive is deleted, and Fresh V3 creation installs the roots.

use redb::TableDefinition;
#[cfg(test)]
use redb::{ReadableTable, TableHandle};
use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
#[cfg(test)]
use riffdb_storage_api::{
    AdministrationSequenceAllocator, ApplicationSequenceAllocator, AuthoritativeMutationV3,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryStateV3, ChangelogLineageV3, ChangelogTransactionAllocator,
    ReplicationFollowerStateV3, StorageError, StorageErrorKind, proto_codec::*,
};
use riffdb_types::SchemaHash;
#[cfg(test)]
use riffdb_types::{AdministrationSequence, CommitSequence, DualFrontier};

#[cfg(test)]
use crate::{error::storage_error, layout::*};

// Exact merged tag-67 registry, independently frozen by the compatibility test.
pub(crate) const PRE_V3_REGISTRY: SchemaHash = SchemaHash::from_bytes([
    0x9c, 0x44, 0xee, 0x37, 0x89, 0x21, 0x10, 0x1a, 0x16, 0x32, 0x4e, 0xb2, 0x23, 0x26, 0xc2, 0x6c,
    0x04, 0x8e, 0xdd, 0xab, 0x0f, 0xcf, 0xe5, 0xcb, 0x9a, 0x14, 0x08, 0x89, 0x0a, 0x5f, 0x54, 0xed,
]);

pub(crate) const HISTORY: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ChangelogHistory.table());
pub(crate) const SOURCE_HOLDS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ReplicationSourceHolds.table());

#[cfg(test)]
fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

pub(crate) fn activation_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_WP772_ACTIVATION_CRASH").as_deref() == Ok(_edge) {
        std::process::exit(91);
    }
}

#[cfg(test)]
#[path = "changelog_v3_activation_tests.rs"]
mod tests;
