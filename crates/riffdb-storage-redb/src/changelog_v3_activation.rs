//! Atomic installation primitive for ADR-0186. Production startup must supply
//! complete structural/catalog validation before upgrading an existing inactive
//! store. Fresh V2 creation belongs only to the transaction that proved Empty;
//! ordinary startup still validates every root before granting operational ports.

use redb::{Durability, ReadableTable, TableDefinition, TableHandle, WriteTransaction};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, ApplicationSequenceAllocator, AuthoritativeMutationV3,
    AuthoritativeNamespaceV1 as N, AuthoritativeStateCatalogV1, AuthoritativeStateCatalogV2,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogTransactionAllocator, ReplicationFollowerStateV3, ReplicationPrimaryAdmissionV1,
    StorageError, StorageErrorKind, proto_codec::*,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DualFrontier, SchemaHash};

use crate::{
    error::{codec_error, precommit_storage_error, storage_error, table_error},
    layout::*,
};

// Exact merged tag-67 registry, independently frozen by the compatibility test.
pub(crate) const PRE_V3_REGISTRY: SchemaHash = SchemaHash::from_bytes([
    0x9c, 0x44, 0xee, 0x37, 0x89, 0x21, 0x10, 0x1a, 0x16, 0x32, 0x4e, 0xb2, 0x23, 0x26, 0xc2, 0x6c,
    0x04, 0x8e, 0xdd, 0xab, 0x0f, 0xcf, 0xe5, 0xcb, 0x9a, 0x14, 0x08, 0x89, 0x0a, 0x5f, 0x54, 0xed,
]);

pub(crate) const HISTORY: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ChangelogHistory.table());
pub(crate) const SOURCE_HOLDS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ReplicationSourceHolds.table());

fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

/// Stages complete activation in the caller's one hardened transaction. The
/// live owner commits through SharedRedb and drops/aborts on any staging error.
/// No older receipt is synthesized. The supplied fence is rechecked against
/// transaction-current retained metadata, never an independent latest view.
/// Isolated fixtures stage an unnamed store; startup stages through
/// [`stage_validated_at`].
#[cfg(test)]
pub(crate) fn stage_validated(
    transaction: &mut WriteTransaction,
    lineage: ChangelogLineageV3,
    frontier: DualFrontier,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    stage_validated_at(transaction, lineage, frontier, std::path::Path::new(""))
}

/// [`stage_validated`] for the store at `store`, whose file name a test
/// build's activation identity is derived from.
pub(crate) fn stage_validated_at(
    transaction: &mut WriteTransaction,
    lineage: ChangelogLineageV3,
    frontier: DualFrontier,
    store: &std::path::Path,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    // This existing activation installs only V1 roots. A supported codec does
    // not authorize upgrading their catalog or omitting required V2 admission.
    if lineage.catalog_digest() != AuthoritativeStateCatalogV1.digest() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let store_instance = activated_store_instance(lineage, store)?;
    stage(transaction, lineage, frontier, None, store_instance)
}

/// Activating the changelog of a store written before V3 gives a store that
/// has no instance identity (ADR-0398). No binary of this release mints one
/// for it: such a store was written before ADR-0398 and is refused, as every
/// store without an instance identity is. Only the frozen pre-V3 fixtures of
/// the test build, which no release writes, activate with a fixture identity.
fn activated_store_instance(
    lineage: ChangelogLineageV3,
    store: &std::path::Path,
) -> Result<riffdb_types::StoreInstanceId, StorageError> {
    #[cfg(any(test, feature = "test-fixtures"))]
    {
        crate::store::fixture_store_instance_id(lineage.database_id(), store)
    }
    #[cfg(not(any(test, feature = "test-fixtures")))]
    {
        let _ = (lineage, store);
        Err(storage_error(StorageErrorKind::IncompatibleFormat))
    }
}

/// Called exclusively by the Empty arm of database initialization, in the SAME
/// transaction as empty-layout classification and initial metadata creation.
/// No existing database, missing admission row, or startup failure selects this.
/// The catalog V3 test leg compiles this catalog V2 recipe out (ADR-0384
/// decision 6).
#[cfg(not(all(feature = "test-fixtures", riffdb_catalog_v3_leg)))]
pub(crate) fn stage_new_source(
    transaction: &mut WriteTransaction,
    database_id: riffdb_types::DatabaseId,
    store_instance: riffdb_types::StoreInstanceId,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let lineage = ChangelogLineageV3::new_with_catalog(
        database_id,
        1,
        riffdb_types::LeadershipEpochV1::initial(),
        AuthoritativeStateCatalogV2.digest(),
    )
    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    stage(
        transaction,
        lineage,
        DualFrontier::INITIAL,
        None,
        store_instance,
    )
}

pub(crate) fn stage_validated_completed(
    transaction: &mut WriteTransaction,
    lineage: ChangelogLineageV3,
    frontier: DualFrontier,
    proof: &crate::startup::CompleteRegistryValidation,
    store: &std::path::Path,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    if lineage.catalog_digest() != AuthoritativeStateCatalogV1.digest() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let store_instance = activated_store_instance(lineage, store)?;
    stage(transaction, lineage, frontier, Some(proof), store_instance)
}

fn stage(
    transaction: &mut WriteTransaction,
    lineage: ChangelogLineageV3,
    frontier: DualFrontier,
    completion: Option<&crate::startup::CompleteRegistryValidation>,
    store_instance: riffdb_types::StoreInstanceId,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let catalog = if lineage.catalog_digest() == AuthoritativeStateCatalogV1.digest() {
        encode_authoritative_state_catalog_v1(AuthoritativeStateCatalogV1)
    } else if lineage.catalog_digest() == AuthoritativeStateCatalogV2.digest() {
        encode_authoritative_state_catalog_v2(AuthoritativeStateCatalogV2)
    } else {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    .map_err(codec_error)?;
    transaction.set_two_phase_commit(true);
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    for (count, table) in transaction
        .list_tables()
        .map_err(precommit_storage_error)?
        .enumerate()
    {
        if count >= N::ALL.len() {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        if table.name() == N::ChangelogHistory.table()
            || table.name() == N::ReplicationSourceHolds.table()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    let mut meta = transaction.open_table(META).map_err(table_error)?;
    // V1 cannot interpret successor admission state. Even a malformed or
    // foreign row must refuse; ignoring it could discard durable fence evidence.
    let admission_key = riffdb_storage_api::AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    if meta
        .get(admission_key)
        .map_err(precommit_storage_error)?
        .is_some()
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    for namespace in N::ALL
        .into_iter()
        .filter(|n| n.requires_v3_activation() && n.metadata_key().is_some())
    {
        if meta
            .get(key(namespace)?)
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    let read = |key: &str| -> Result<Vec<u8>, StorageError> {
        let value = meta
            .get(key)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if value.value().len() > 512 {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        Ok(value.value().to_vec())
    };
    let database = decode_database_identity_v1(&read(META_DATABASE_ID)?)
        .map_err(codec_error)?
        .into_parts()
        .0;
    let incarnation = decode_history_incarnation_v1(&read(META_HISTORY_INCARNATION)?)
        .map_err(codec_error)?
        .into_parts()
        .0;
    let application = decode_application_sequence_allocator_v1(&read(META_APPLICATION_SEQUENCE)?)
        .map_err(codec_error)?
        .into_parts()
        .0;
    let administration =
        decode_administration_sequence_allocator_v1(&read(META_ADMINISTRATION_SEQUENCE)?)
            .map_err(codec_error)?
            .into_parts()
            .0;
    let application = match application {
        ApplicationSequenceAllocator::Next(next) => CommitSequence::new(next.get() - 1),
        ApplicationSequenceAllocator::Exhausted => CommitSequence::new(u64::MAX),
    };
    let administration = match administration {
        AdministrationSequenceAllocator::Next(next) => AdministrationSequence::new(next.get() - 1),
        AdministrationSequenceAllocator::Exhausted => AdministrationSequence::new(u64::MAX),
    };
    if database != lineage.database_id()
        || incarnation != lineage.history_incarnation()
        || DualFrontier::new(application, administration) != frontier
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let before_registry = read(META_RECORD_REGISTRY)?;
    let before_digest = decode_record_registry_digest(&before_registry)
        .map_err(codec_error)?
        .into_parts()
        .0;
    if before_digest != PRE_V3_REGISTRY {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let registry = if let Some(proof) = completion {
        proof.activation_registry(&before_registry, lineage)?
    } else {
        encode_record_registry_v3(StoredRecordRegistry::pending(
            current_record_registry_digest(),
        ))
        .map_err(codec_error)?
    };
    // Exact inactive registry replacement, never a current-registry repair.
    // The canonical expected-state helper owns SHA-256.
    let mutations = vec![
        AuthoritativeMutationV3::replace(
            N::RecordRegistry,
            META_RECORD_REGISTRY.as_bytes(),
            &before_registry,
            registry.as_bytes(),
        )
        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
    ];
    let (sequence, allocator) = ChangelogTransactionAllocator::initial()
        .allocate_one()
        .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))?;
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            predecessor: None,
            sequence,
            predecessor_frontier: frontier,
            covered_frontier: frontier,
            prior_history_hash: [0; 32],
        },
        ChangelogAttributionV3::V3Activation,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let point = ChangelogHistoryPointV3::from_receipt(&receipt)
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let history = ChangelogHistoryStateV3::new(lineage, point, point, point)
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let roots = [
        (N::AuthoritativeStateCatalog, Ok(catalog)),
        (
            N::LeadershipEpoch,
            encode_leadership_epoch_v1(lineage.leadership_epoch()),
        ),
        (
            N::ChangelogHistoryState,
            encode_changelog_history_state_v3(history),
        ),
        (
            N::NextChangelogTransaction,
            encode_changelog_transaction_allocator_v3(allocator),
        ),
        (
            N::ReplicationFollowerState,
            encode_replication_follower_state_v3(ReplicationFollowerStateV3::detached(
                store_instance,
            )),
        ),
    ]
    .into_iter()
    .map(|(namespace, value)| value.map(|value| (namespace, value)).map_err(codec_error))
    .collect::<Result<Vec<_>, _>>()?;
    let receipt = receipt
        .encode()
        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    activation_edge("preflight");
    for (namespace, value) in roots {
        meta.insert(key(namespace)?, value.as_bytes())
            .map_err(precommit_storage_error)?;
    }
    if lineage.catalog_digest() == AuthoritativeStateCatalogV2.digest() {
        let admission = ReplicationPrimaryAdmissionV1::active(lineage)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let encoded = encode_replication_primary_admission_v1(&admission).map_err(codec_error)?;
        meta.insert(admission_key, encoded.as_bytes())
            .map_err(precommit_storage_error)?;
    }
    meta.insert(META_RECORD_REGISTRY, registry.as_bytes())
        .map_err(precommit_storage_error)?;
    drop(meta);
    activation_edge("roots");
    transaction.open_table(SOURCE_HOLDS).map_err(table_error)?;
    transaction
        .open_table(HISTORY)
        .map_err(table_error)?
        .insert(sequence.get().to_be_bytes().as_slice(), receipt.as_slice())
        .map_err(precommit_storage_error)?;
    activation_edge("receipt");
    Ok(history)
}

/// Isolated format/crash fixtures have no live publication owner. Production
/// always stages through `stage_validated_at` and commits through SharedRedb.
#[cfg(test)]
pub(crate) fn activate_validated(
    mut transaction: WriteTransaction,
    lineage: ChangelogLineageV3,
    frontier: DualFrontier,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let history = stage_validated(&mut transaction, lineage, frontier)?;
    transaction.commit().map_err(crate::error::commit_error)?;
    activation_edge("committed");
    Ok(history)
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
