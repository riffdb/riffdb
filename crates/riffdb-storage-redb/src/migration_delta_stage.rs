//! `Changelog V3` delta catch-up stage implementation and follower parallel
//! stage coordination for `RedbContractMigrationStage` (`ADR-0352`, `MIG-022`, `MIG-023`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use redb::ReadableTable;
use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N,
    BackupIntegrityChecksumV1, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
    ChangelogLineageV3, ContractMigrationArtifactFileV1, ContractMigrationJournalStepV1,
    ContractMigrationOperationArtifactsV1, EntityChainHeadV1, EntityChainStateV1, EntityTarget,
    IncrementalMigrationWitnessV1, MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH, MigrationStageError,
    OfflineBackupManifestIdentityV1, OnlineMigrationDeltaEntityChangeV1,
    OnlineMigrationDeltaPostChecksV1, OnlineMigrationDeltaPriorCleanupV1,
    OnlineMigrationDeltaResolvedActionV1, OnlineMigrationDeltaResolvedTransactionV1,
    OnlineMigrationDeltaSliceV1, OnlineMigrationDeltaStagePort, OnlineMigrationDeltaTransactionV1,
    OnlineMigrationPhaseV1, OnlineMigrationPrepareV1, OnlineMigrationReplicationEventV1,
    ReplicationFollowerStateV3, ReplicationSourceHoldIdV1, StorageError, StorageErrorKind,
    StoredContractMigrationJournalV2, StoredContractMigrationJournalV2Parts, StoredEntityRecordV1,
    StoredRetiredEntityRecordV1, StructurallyDecodedIndexRangePrefixV1,
    decode_entity_chain_head_v1, derive_entity_record_hash_v1, encode_entity_chain_head_v1,
    proto_codec::{
        decode_replication_follower_state_v3, encode_changelog_history_state_v3,
        encode_changelog_transaction_allocator_v3, encode_replication_follower_state_v3,
        encode_retired_entity_record_v1,
    },
};
use riffdb_types::{
    ActorId, ActorKind, BackupNameV1, CapabilityId, ContractMigrationOperationId, HashDomain,
    ProjectionId, RequestId, ServiceIngressKindV1, Timestamp, hash,
};

use crate::changelog_v3_write::{
    PreparedHistoryAdvance, apply_mutation, check_predecessor, table_inventory,
};
use crate::codec::{decode_entity_record_v1, encode_entity_record_v1, encode_index_entry_v2};
use crate::error::storage_error;
use crate::hooks::RedbTestOperation;
use crate::journal::JournalTable;
use crate::keys::{
    decode_online_migration_sync_key, encode_contract_migration_journal_v2_key, encode_entity_key,
    encode_index_entry_key, encode_retired_entity_key, is_online_migration_sync_key,
};
use crate::layout::{
    CONTRACT_MIGRATION_JOURNAL, ENTITIES, ENTITY_CHAIN_HEADS, META, META_ADMINISTRATION_SEQUENCE,
    META_APPLICATION_SEQUENCE, RETIRED_ENTITIES, SECONDARY_INDEXES,
};
use crate::store::RedbOperationalPorts;

use super::{
    RedbContractMigrationContext, RedbContractMigrationStage, capture_v3_history, corrupt,
    read_active, read_database_id, read_journal_v2_raw, read_journal_v2_read, stage_error,
    validate_online_witness_counts, verify_raw_write_table_counts, write_journal_v2_raw,
};

/// Decodes one `AuthoritativeTransactionV3` into an `OnlineMigrationDeltaTransactionV1`
/// by pairing `Entities` and `EntityChainHeads` mutations in canonical key order (`MIG-022`).
pub fn decode_delta_transaction(
    receipt: riffdb_storage_api::AuthoritativeTransactionV3,
) -> Result<OnlineMigrationDeltaTransactionV1, StorageError> {
    let mut entity_mutations: BTreeMap<Vec<u8>, &AuthoritativeMutationV3> = BTreeMap::new();
    let mut head_mutations: BTreeMap<Vec<u8>, &AuthoritativeMutationV3> = BTreeMap::new();
    for mutation in receipt.mutations() {
        match mutation.namespace().as_v1() {
            Some(N::Entities)
                if entity_mutations
                    .insert(mutation.key().to_vec(), mutation)
                    .is_some() =>
            {
                return Err(corrupt());
            }
            Some(N::EntityChainHeads)
                if head_mutations
                    .insert(mutation.key().to_vec(), mutation)
                    .is_some() =>
            {
                return Err(corrupt());
            }
            _ => {}
        }
    }
    if entity_mutations.len() != head_mutations.len() {
        return Err(corrupt());
    }
    let mut changes = Vec::with_capacity(entity_mutations.len());
    for (key, entity_mut) in entity_mutations {
        let head_mut = head_mutations.remove(&key).ok_or_else(corrupt)?;
        let head_after = head_mut.value().ok_or_else(corrupt)?;
        let chain_head = decode_entity_chain_head_v1(head_after)
            .map_err(|_| corrupt())?
            .into_parts()
            .0;
        if encode_entity_key(chain_head.target().key()) != key.as_slice() {
            return Err(corrupt());
        }
        match entity_mut.value() {
            Some(entity_after) => {
                let record = decode_entity_record_v1(entity_after)?.into_parts().0;
                if record.target() != chain_head.target() {
                    return Err(corrupt());
                }
                changes.push(OnlineMigrationDeltaEntityChangeV1::Upsert {
                    target: record.target().clone(),
                    v1_record: record,
                    v1_chain_head: chain_head,
                });
            }
            None => {
                if entity_mut.expected_hash().is_none()
                    || chain_head.state() != EntityChainStateV1::Deleted
                {
                    return Err(corrupt());
                }
                changes.push(OnlineMigrationDeltaEntityChangeV1::Delete {
                    target: chain_head.target().clone(),
                    v1_deleted_chain_head: chain_head,
                });
            }
        }
    }
    Ok(OnlineMigrationDeltaTransactionV1::new(receipt, changes))
}

/// Extracts any replicated `OnlineMigrationReplicationEventV1` records carried
/// inside one `AuthoritativeTransactionV3` (`MIG-023`).
pub fn extract_online_migration_sync_events(
    receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
) -> Result<Vec<OnlineMigrationReplicationEventV1>, StorageError> {
    let mut events = Vec::new();
    for mutation in receipt.mutations() {
        if mutation.namespace().as_v1() == Some(N::ContractMigrationJournal)
            && is_online_migration_sync_key(mutation.key())
            && let Some(after) = mutation.value()
        {
            let key_op = decode_online_migration_sync_key(mutation.key()).map_err(|_| corrupt())?;
            let decoded = OnlineMigrationReplicationEventV1::decode_canonical(after)
                .map_err(|_| corrupt())?;
            if decoded.operation_id() != key_op {
                return Err(corrupt());
            }
            events.push(decoded);
        }
    }
    Ok(events)
}

/// Reads up to `MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH` (`64`) committed V3 delta
/// transactions after `stage_point` from `shared_ports` (`MIG-022`).
pub(crate) fn read_delta_slice_from_shared(
    operational: &RedbOperationalPorts,
    lineage: ChangelogLineageV3,
    stage_point: ChangelogHistoryPointV3,
) -> Result<OnlineMigrationDeltaSliceV1, StorageError> {
    let access = operational.begin_composite_read()?;
    let mut cursor = crate::changelog_v3_cursor::open(&access, lineage, stage_point).map_err(
        |error| match error {
            riffdb_storage_api::ChangelogCursorErrorV3::Storage(inner) => inner,
            riffdb_storage_api::ChangelogCursorErrorV3::InvalidPosition => {
                storage_error(StorageErrorKind::HistoryPruned)
            }
            _ => corrupt(),
        },
    )?;
    let live_point = cursor.history().tail();
    let mut txns = Vec::new();
    while txns.len() < MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH {
        let Some(receipt) = cursor.next_receipt().map_err(|error| match error {
            riffdb_storage_api::ChangelogCursorErrorV3::Storage(inner) => inner,
            riffdb_storage_api::ChangelogCursorErrorV3::InvalidPosition => {
                storage_error(StorageErrorKind::HistoryPruned)
            }
            _ => corrupt(),
        })?
        else {
            break;
        };
        txns.push(decode_delta_transaction(receipt)?);
    }
    OnlineMigrationDeltaSliceV1::new(stage_point, live_point, txns)
        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))
}

impl RedbContractMigrationStage {
    /// Opens or resumes a parallel online contract migration stage on an
    /// attached follower (`ADR-0352` Decision 2, `MIG-023`).
    pub fn open_follower_online(
        store: crate::RedbFollowerStore,
        prepare: &OnlineMigrationPrepareV1,
        follower_anchor_point: ChangelogHistoryPointV3,
    ) -> Result<Self, StorageError> {
        let ports = store.into_follower_migration_stage_ports();
        let transaction = ports.begin_read()?;
        let active = read_active(&transaction)?;
        if active.bundle_hash() != prepare.artifacts().parent()
            || prepare.database_id() != read_database_id(&transaction)?
        {
            return Err(corrupt());
        }
        let history = capture_v3_history(&transaction)?.ok_or_else(corrupt)?;
        if history.lineage().database_id() != prepare.database_id() {
            return Err(corrupt());
        }
        let hold_id = derive_follower_stage_hold_id(prepare.operation_id())?;
        if let Some(journal) = read_journal_v2_read(&transaction, prepare.operation_id())? {
            if journal.database_id() != prepare.database_id()
                || journal.operation_id() != prepare.operation_id()
                || journal.input_hash() != prepare.input_hash()
                || journal.artifacts() != prepare.artifacts()
                || journal.source_hold_id() != Some(hold_id)
                || journal.witness().anchor_v3_point() != Some(follower_anchor_point)
                || journal.step() == ContractMigrationJournalStepV1::Complete
            {
                return Err(corrupt());
            }
            validate_online_witness_counts(&transaction, &ports, &journal.witness(), history)?;
        } else if history.tail() != follower_anchor_point {
            return Err(corrupt());
        }
        drop(transaction);

        let placeholder_artifact = ContractMigrationArtifactFileV1::new(1, [0x52; 32])
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let context = RedbContractMigrationContext {
            operation_id: prepare.operation_id(),
            input_hash: prepare.input_hash(),
            artifacts: prepare.artifacts(),
            operation_artifacts: ContractMigrationOperationArtifactsV1::new(
                placeholder_artifact,
                placeholder_artifact,
            ),
            backup_name: BackupNameV1::new("follower-parallel-stage")
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
            backup_manifest: OfflineBackupManifestIdentityV1::new(
                BackupIntegrityChecksumV1::new(vec![0x52; 32])
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
                prepare.database_id(),
                follower_anchor_point.frontier().application(),
            ),
            principal: AuditPrincipalV1::new(
                ActorId::new("follower-migration-stage")
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
                ActorKind::Service,
                CapabilityId::from_bytes([
                    0x01, 0x8f, 0x9a, 0x4a, 0x7a, 0x00, 0x70, 0x52, 0x82, 0x52, 0x52, 0x52, 0x52,
                    0x52, 0x52, 0x52,
                ])
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
                NonZeroU64::MIN,
            ),
            approval_id: None,
            request_id: RequestId::from_bytes([
                0x01, 0x8f, 0x9a, 0x4a, 0x7a, 0x00, 0x70, 0x53, 0x82, 0x53, 0x53, 0x53, 0x53, 0x53,
                0x53, 0x53,
            ])
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
            timestamp: Timestamp::new(1_700_000_000, 0)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
            ingress: ServiceIngressKindV1::Grpc,
        };
        Ok(Self {
            ports,
            context,
            immutable_history_digest: [0_u8; 32],
            immutable_v3_history: Some(history),
            online_anchor: Some((hold_id, follower_anchor_point)),
            secondary_index_full_scans: AtomicU64::new(0),
            secondary_index_point_removes: AtomicU64::new(0),
        })
    }

    /// Validates and removes the stage-local `0x67` V2 journal row immediately
    /// before `ContractMigrationCutover` so primary and follower stages share
    /// identical `CONTRACT_MIGRATION_JOURNAL` predecessor rows at cutover (`MIG-023`).
    pub fn clear_online_journal_v2_before_cutover(
        &self,
        required_projections: &[ProjectionId],
    ) -> Result<StoredContractMigrationJournalV2, MigrationStageError> {
        let (expected_hold, expected_anchor) =
            self.online_anchor.ok_or(MigrationStageError::Integrity)?;
        let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        let journal_v2 = read_journal_v2_raw(transaction, self.context.operation_id)
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if journal_v2.step() != ContractMigrationJournalStepV1::ReadyForCutover
            || journal_v2.artifacts() != self.context.artifacts
            || journal_v2.source_hold_id() != Some(expected_hold)
            || journal_v2.witness().anchor_v3_point() != Some(expected_anchor)
            || (journal_v2.required_projections() != required_projections
                && !journal_v2.required_projections().is_empty())
        {
            return Err(MigrationStageError::Integrity);
        }
        verify_raw_write_table_counts(
            transaction,
            journal_v2.witness().live_entity_count(),
            journal_v2.witness().secondary_index_count(),
            journal_v2.witness().retired_entity_count(),
            journal_v2.witness().stage_v3_point(),
        )?;
        let key = encode_contract_migration_journal_v2_key(self.context.operation_id);
        transaction
            .open_table(CONTRACT_MIGRATION_JOURNAL)
            .map_err(|_| MigrationStageError::Integrity)?
            .remove(key.as_slice())
            .map_err(|_| MigrationStageError::Integrity)?;
        access
            .commit_for(RedbTestOperation::ContractMigrationBatch)
            .map_err(stage_error)?;
        Ok(journal_v2)
    }

    /// Clears the stage-local `0x67` V2 journal row and atomically applies
    /// Primary's replicated `ContractMigrationCutover` V3 receipt onto an
    /// attached follower's converged stage (`MIG-023`).
    pub fn apply_replicated_cutover_receipt_on_follower_stage(
        &self,
        required_projections: &[ProjectionId],
        cutover_receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
    ) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if self.ports.is_source_mode()
            || cutover_receipt.attribution()
                != riffdb_storage_api::ChangelogAttributionV3::ContractMigrationCutover
        {
            return Err(MigrationStageError::Integrity);
        }
        let (expected_hold, expected_anchor) =
            self.online_anchor.ok_or(MigrationStageError::Integrity)?;
        let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        let journal_v2 = read_journal_v2_raw(transaction, self.context.operation_id)
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if journal_v2.step() != ContractMigrationJournalStepV1::ReadyForCutover
            || journal_v2.artifacts() != self.context.artifacts
            || journal_v2.source_hold_id() != Some(expected_hold)
            || journal_v2.witness().anchor_v3_point() != Some(expected_anchor)
            || (journal_v2.required_projections() != required_projections
                && !journal_v2.required_projections().is_empty())
        {
            return Err(MigrationStageError::Integrity);
        }
        verify_raw_write_table_counts(
            transaction,
            journal_v2.witness().live_entity_count(),
            journal_v2.witness().secondary_index_count(),
            journal_v2.witness().retired_entity_count(),
            journal_v2.witness().stage_v3_point(),
        )?;

        let mut history = transaction
            .read_checkpoint_roots()
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        let (lineage, applied, acknowledged) =
            read_follower_state_in_write(transaction.raw_write())?
                .ok_or(MigrationStageError::Integrity)?;
        if history.lineage() != lineage || history.tail() != applied {
            return Err(MigrationStageError::Integrity);
        }

        let key_v2 = encode_contract_migration_journal_v2_key(self.context.operation_id);
        transaction
            .open_table(CONTRACT_MIGRATION_JOURNAL)
            .map_err(|_| MigrationStageError::Integrity)?
            .remove(key_v2.as_slice())
            .map_err(|_| MigrationStageError::Integrity)?;

        let tables = table_inventory(transaction.raw_write()).map_err(stage_error)?;
        for mutation in cutover_receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(MigrationStageError::Integrity);
            }
            check_predecessor(transaction.raw_write(), mutation).map_err(stage_error)?;
        }
        for mutation in cutover_receipt.mutations() {
            apply_mutation(transaction.raw_write(), mutation).map_err(stage_error)?;
        }

        history = history
            .advance(cutover_receipt)
            .map_err(|_| MigrationStageError::Integrity)?;
        stage_follower_roots_in_write(transaction.raw_write(), history, lineage, acknowledged)?;
        if transaction.read_checkpoint_roots().map_err(stage_error)? != Some(history) {
            return Err(MigrationStageError::Integrity);
        }

        access
            .commit_for(RedbTestOperation::ContractMigrationCutover)
            .map_err(stage_error)?;
        Ok(history.tail())
    }
}

impl OnlineMigrationDeltaStagePort for RedbContractMigrationStage {
    fn stage_delta_v3_point(&self) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if !self.is_online() {
            return Err(MigrationStageError::Integrity);
        }
        self.stage_v3_history()
            .map_err(stage_error)?
            .map(|h| h.tail())
            .ok_or(MigrationStageError::Integrity)
    }

    fn delta_commits_applied(&self) -> Result<u64, MigrationStageError> {
        let journal = self
            .durable_online_journal()
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        Ok(journal.delta_commits_applied())
    }

    fn migration_index_prefix_has_any_entry(
        &self,
        prefix: &StructurallyDecodedIndexRangePrefixV1,
    ) -> Result<bool, MigrationStageError> {
        let upper = crate::reads::exclusive_prefix_end(prefix.as_bytes())
            .ok_or(MigrationStageError::Integrity)?;
        let access = self.ports.begin_composite_read().map_err(stage_error)?;
        let entries = access
            .read_range(JournalTable::SecondaryIndexes, prefix.as_bytes(), &upper, 1)
            .map_err(stage_error)?;
        Ok(!entries.is_empty())
    }

    fn apply_resolved_delta_slice<F>(
        &mut self,
        transactions: Vec<OnlineMigrationDeltaResolvedTransactionV1>,
        post_checks: &OnlineMigrationDeltaPostChecksV1,
        mut derive_cleanup: F,
    ) -> Result<(ChangelogHistoryPointV3, u64), MigrationStageError>
    where
        F: FnMut(
            &StoredEntityRecordV1,
        ) -> Result<OnlineMigrationDeltaPriorCleanupV1, MigrationStageError>,
    {
        let (expected_hold, expected_anchor) =
            self.online_anchor.ok_or(MigrationStageError::Integrity)?;
        if transactions.is_empty() || transactions.len() > MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH {
            return Err(MigrationStageError::LimitExceeded);
        }

        let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        let prior = read_journal_v2_raw(transaction, self.context.operation_id)
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if prior.step() != ContractMigrationJournalStepV1::ReadyForCutover
            || prior.artifacts() != self.context.artifacts
            || prior.source_hold_id() != Some(expected_hold)
            || prior.witness().anchor_v3_point() != Some(expected_anchor)
        {
            return Err(MigrationStageError::Integrity);
        }
        verify_raw_write_table_counts(
            transaction,
            prior.witness().live_entity_count(),
            prior.witness().secondary_index_count(),
            prior.witness().retired_entity_count(),
            prior.witness().stage_v3_point(),
        )?;

        let mut history = transaction
            .read_checkpoint_roots()
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        let follower_attached = read_follower_state_in_write(transaction.raw_write())?;
        let tables = table_inventory(transaction.raw_write()).map_err(stage_error)?;

        let mut entities_count = prior.witness().live_entity_count();
        let mut indexes_count = prior.witness().secondary_index_count();
        let mut retired_count = prior.witness().retired_entity_count();
        let mut delta_commits_applied = prior.delta_commits_applied();
        let mut batch_preimage = Vec::with_capacity(64 + transactions.len() * 8);
        batch_preimage.extend_from_slice(b"riffdb-online-migration-delta-slice-v1");
        batch_preimage.extend_from_slice(prior.journal_hash().as_bytes());

        for resolved_txn in &transactions {
            let receipt = resolved_txn.receipt();
            batch_preimage.extend_from_slice(&receipt.binding().sequence.get().to_be_bytes());

            let primary_advance = if follower_attached.is_none() {
                Some(
                    PreparedHistoryAdvance::prepare_chained(
                        transaction.raw_write(),
                        history,
                        receipt,
                    )
                    .map_err(stage_error)?,
                )
            } else {
                None
            };

            // 1. Replay non-entity, non-secondary-index authoritative mutations verbatim.
            for mutation in receipt.mutations() {
                if matches!(
                    mutation.namespace().as_v1(),
                    Some(
                        N::Entities
                            | N::EntityChainHeads
                            | N::SecondaryIndexes
                            | N::RetiredEntities
                    )
                ) {
                    continue;
                }
                if !tables.contains(mutation.namespace().table()) {
                    return Err(MigrationStageError::Integrity);
                }
                check_predecessor(transaction.raw_write(), mutation).map_err(stage_error)?;
            }
            for mutation in receipt.mutations() {
                if matches!(
                    mutation.namespace().as_v1(),
                    Some(
                        N::Entities
                            | N::EntityChainHeads
                            | N::SecondaryIndexes
                            | N::RetiredEntities
                    )
                ) {
                    continue;
                }
                apply_mutation(transaction.raw_write(), mutation).map_err(stage_error)?;
            }

            // 2. Apply transformed v2 entity, retired archive, index, and chain-head transitions.
            {
                let mut entities = transaction
                    .open_table(ENTITIES)
                    .map_err(|_| MigrationStageError::Integrity)?;
                let mut chain_heads = transaction
                    .open_table(ENTITY_CHAIN_HEADS)
                    .map_err(|_| MigrationStageError::Integrity)?;
                let mut indexes = transaction
                    .open_table(SECONDARY_INDEXES)
                    .map_err(|_| MigrationStageError::Integrity)?;
                let mut retired = transaction
                    .open_table(RETIRED_ENTITIES)
                    .map_err(|_| MigrationStageError::Integrity)?;

                for action in resolved_txn.actions() {
                    let source_target = action_source_target(action);
                    let source_key = encode_entity_key(source_target.key());
                    let retired_key =
                        encode_retired_entity_key(self.context.operation_id, source_target)
                            .map_err(|_| MigrationStageError::Integrity)?;

                    let prior_v1_row = if let Some(retired_guard) = retired
                        .remove(retired_key.as_slice())
                        .map_err(|_| MigrationStageError::Integrity)?
                    {
                        retired_count = retired_count
                            .checked_sub(1)
                            .ok_or(MigrationStageError::Integrity)?;
                        let decoded_retired =
                            riffdb_storage_api::proto_codec::decode_retired_entity_record_v1(
                                retired_guard.value(),
                            )
                            .map_err(|_| MigrationStageError::Integrity)?
                            .into_parts()
                            .0;
                        let v1_row =
                            decode_entity_record_v1(decoded_retired.original_entity_envelope())
                                .map_err(stage_error)?
                                .into_parts()
                                .0;
                        Some(v1_row)
                    } else {
                        entities
                            .get(source_key)
                            .map_err(|_| MigrationStageError::Integrity)?
                            .map(|guard| decode_entity_record_v1(guard.value()))
                            .transpose()
                            .map_err(stage_error)?
                            .map(|item| item.into_parts().0)
                            .filter(|row| {
                                row.schema_binding().bundle_hash()
                                    != self.context.artifacts.candidate()
                            })
                    };

                    if let Some(prior_v1) = &prior_v1_row {
                        let cleanup = derive_cleanup(prior_v1)?;
                        if let Some(stage_entity_target) = &cleanup.remove_stage_entity {
                            if entities
                                .remove(encode_entity_key(stage_entity_target.key()))
                                .map_err(|_| MigrationStageError::Integrity)?
                                .is_some()
                            {
                                entities_count = entities_count
                                    .checked_sub(1)
                                    .ok_or(MigrationStageError::Integrity)?;
                            } else {
                                return Err(MigrationStageError::Integrity);
                            }
                        }
                        if let Some(rekey_dest) = &cleanup.remove_rekeyed_chain_head {
                            chain_heads
                                .remove(encode_entity_key(rekey_dest.key()))
                                .map_err(|_| MigrationStageError::Integrity)?;
                        }
                        for obsolete_idx in &cleanup.obsolete_stage_indexes {
                            if indexes
                                .remove(encode_index_entry_key(obsolete_idx))
                                .map_err(|_| MigrationStageError::Integrity)?
                                .is_some()
                            {
                                indexes_count = indexes_count
                                    .checked_sub(1)
                                    .ok_or(MigrationStageError::Integrity)?;
                            }
                            let _ = self
                                .secondary_index_point_removes
                                .fetch_add(1, Ordering::Relaxed);
                        }
                    }

                    match action {
                        OnlineMigrationDeltaResolvedActionV1::Transformed {
                            v1_source,
                            post_image,
                            rebuilt_indexes,
                            v1_chain_head,
                        } => {
                            let dest_key = encode_entity_key(post_image.target().key());
                            if entities
                                .get(dest_key)
                                .map_err(|_| MigrationStageError::Integrity)?
                                .is_some()
                            {
                                return Err(MigrationStageError::TargetCollision(
                                    post_image.target().entity_type_id(),
                                ));
                            }
                            insert_retired_v1_row(
                                &mut retired,
                                self.context.operation_id,
                                self.context.artifacts.migration(),
                                v1_source,
                            )?;
                            retired_count = retired_count
                                .checked_add(1)
                                .ok_or(MigrationStageError::LimitExceeded)?;

                            let encoded_post =
                                encode_entity_record_v1(post_image).map_err(stage_error)?;
                            entities
                                .insert(dest_key, encoded_post.as_bytes())
                                .map_err(|_| MigrationStageError::Integrity)?;
                            entities_count = entities_count
                                .checked_add(1)
                                .ok_or(MigrationStageError::LimitExceeded)?;

                            for index in rebuilt_indexes {
                                let encoded_idx =
                                    encode_index_entry_v2(index).map_err(stage_error)?;
                                if indexes
                                    .insert(
                                        encode_index_entry_key(index.key()),
                                        encoded_idx.as_bytes(),
                                    )
                                    .map_err(|_| MigrationStageError::Integrity)?
                                    .is_some()
                                {
                                    return Err(MigrationStageError::Integrity);
                                }
                                indexes_count = indexes_count
                                    .checked_add(1)
                                    .ok_or(MigrationStageError::LimitExceeded)?;
                            }

                            let post_state = EntityChainStateV1::Live {
                                version: post_image.entity_version(),
                                value_hash: derive_entity_record_hash_v1(post_image)
                                    .map_err(|_| MigrationStageError::Integrity)?,
                            };
                            if post_image.target() == source_target {
                                let next_head = v1_chain_head
                                    .apply_contract_migration(self.context.operation_id, post_state)
                                    .map_err(|_| MigrationStageError::Integrity)?;
                                insert_chain_head(&mut chain_heads, source_key, &next_head)?;
                            } else {
                                let retired_source_head = v1_chain_head
                                    .apply_contract_migration(
                                        self.context.operation_id,
                                        EntityChainStateV1::Deleted,
                                    )
                                    .map_err(|_| MigrationStageError::Integrity)?;
                                insert_chain_head(
                                    &mut chain_heads,
                                    source_key,
                                    &retired_source_head,
                                )?;
                                let prior_dest_head = chain_heads
                                    .get(dest_key)
                                    .map_err(|_| MigrationStageError::Integrity)?
                                    .map(|raw| {
                                        decode_entity_chain_head_v1(raw.value())
                                            .map(|item| item.into_parts().0)
                                    })
                                    .transpose()
                                    .map_err(|_| MigrationStageError::Integrity)?;
                                let dest_head =
                                    EntityChainHeadV1::apply_contract_migration_rekey_target(
                                        prior_dest_head.as_ref(),
                                        v1_chain_head,
                                        self.context.operation_id,
                                        post_image.target().clone(),
                                        post_state,
                                    )
                                    .map_err(|_| MigrationStageError::Integrity)?;
                                insert_chain_head(&mut chain_heads, dest_key, &dest_head)?;
                            }
                        }
                        OnlineMigrationDeltaResolvedActionV1::Retired {
                            v1_source,
                            v1_chain_head,
                        } => {
                            insert_retired_v1_row(
                                &mut retired,
                                self.context.operation_id,
                                self.context.artifacts.migration(),
                                v1_source,
                            )?;
                            retired_count = retired_count
                                .checked_add(1)
                                .ok_or(MigrationStageError::LimitExceeded)?;
                            let retired_head = v1_chain_head
                                .apply_contract_migration(
                                    self.context.operation_id,
                                    EntityChainStateV1::Deleted,
                                )
                                .map_err(|_| MigrationStageError::Integrity)?;
                            insert_chain_head(&mut chain_heads, source_key, &retired_head)?;
                        }
                        OnlineMigrationDeltaResolvedActionV1::Unchanged {
                            v1_record,
                            rebuilt_indexes,
                            v1_chain_head,
                        } => {
                            if entities
                                .get(source_key)
                                .map_err(|_| MigrationStageError::Integrity)?
                                .is_some()
                            {
                                return Err(MigrationStageError::TargetCollision(
                                    source_target.entity_type_id(),
                                ));
                            }
                            let encoded =
                                encode_entity_record_v1(v1_record).map_err(stage_error)?;
                            entities
                                .insert(source_key, encoded.as_bytes())
                                .map_err(|_| MigrationStageError::Integrity)?;
                            entities_count = entities_count
                                .checked_add(1)
                                .ok_or(MigrationStageError::LimitExceeded)?;
                            for index in rebuilt_indexes {
                                let encoded_idx =
                                    encode_index_entry_v2(index).map_err(stage_error)?;
                                if indexes
                                    .insert(
                                        encode_index_entry_key(index.key()),
                                        encoded_idx.as_bytes(),
                                    )
                                    .map_err(|_| MigrationStageError::Integrity)?
                                    .is_some()
                                {
                                    return Err(MigrationStageError::Integrity);
                                }
                                indexes_count = indexes_count
                                    .checked_add(1)
                                    .ok_or(MigrationStageError::LimitExceeded)?;
                            }
                            insert_chain_head(&mut chain_heads, source_key, v1_chain_head)?;
                        }
                        OnlineMigrationDeltaResolvedActionV1::Deleted {
                            target: _,
                            v1_deleted_chain_head,
                        } => {
                            insert_chain_head(&mut chain_heads, source_key, v1_deleted_chain_head)?;
                        }
                    }
                }
            }

            // 3. Advance stage V3 history (Primary `HISTORY` + roots, or Follower attached roots).
            if let Some(advance) = primary_advance {
                history = advance.successor();
                advance
                    .stage(transaction.raw_write())
                    .map_err(stage_error)?;
            } else if let Some((lineage, _, acknowledged)) = follower_attached {
                history = history
                    .advance(receipt)
                    .map_err(|_| MigrationStageError::Integrity)?;
                stage_follower_roots_in_write(
                    transaction.raw_write(),
                    history,
                    lineage,
                    acknowledged,
                )?;
            }

            let app_before = receipt
                .binding()
                .predecessor_frontier
                .application()
                .map_or(0, |s| s.get());
            let app_after = receipt
                .binding()
                .covered_frontier
                .application()
                .map_or(0, |s| s.get());
            if app_after > app_before {
                delta_commits_applied = delta_commits_applied
                    .checked_add(app_after - app_before)
                    .ok_or(MigrationStageError::LimitExceeded)?;
            }
        }

        let batch_digest: [u8; 32] = *hash(HashDomain::CanonicalValue, &batch_preimage).as_bytes();
        let next_witness = IncrementalMigrationWitnessV1::from_stored_parts(
            prior.witness().anchor_v3_point(),
            Some(history.tail()),
            entities_count,
            indexes_count,
            retired_count,
            batch_digest,
            None,
        );
        verify_raw_write_table_counts(
            transaction,
            next_witness.live_entity_count(),
            next_witness.secondary_index_count(),
            next_witness.retired_entity_count(),
            next_witness.stage_v3_point(),
        )?;

        let frozen_frontier = history.tail().frontier().application();
        let next_journal =
            StoredContractMigrationJournalV2::new(StoredContractMigrationJournalV2Parts {
                database_id: prior.database_id(),
                operation_id: prior.operation_id(),
                input_hash: prior.input_hash(),
                artifacts: prior.artifacts(),
                online_phase: OnlineMigrationPhaseV1::CatchingUp,
                step: ContractMigrationJournalStepV1::ReadyForCutover,
                source_hold_id: prior.source_hold_id(),
                cursor: prior.cursor().clone(),
                checked_rows: prior.checked_rows(),
                changed_rows: prior.changed_rows(),
                batch_count: prior.batch_count(),
                delta_commits_applied,
                frozen_application_frontier: frozen_frontier,
                required_projections: prior.required_projections().to_vec(),
                witness: next_witness,
                previous_hash: Some(prior.journal_hash()),
            })
            .map_err(|_| MigrationStageError::Integrity)?;
        write_journal_v2_raw(transaction, &next_journal).map_err(stage_error)?;

        // F-73: Verify inbound/outbound relationships and successor unique keys
        // inside the same uncommitted write transaction so an invalid delta
        // slice is never durably committed on crash.
        verify_delta_post_checks_in_write(transaction.raw_write(), post_checks)?;

        access
            .commit_for(RedbTestOperation::ContractMigrationBatch)
            .map_err(stage_error)?;
        Ok((history.tail(), entities_count))
    }

    fn refresh_online_ready_for_cutover(
        &mut self,
        required_projections: &[ProjectionId],
    ) -> Result<(), MigrationStageError> {
        let (expected_hold, expected_anchor) =
            self.online_anchor.ok_or(MigrationStageError::Integrity)?;
        let locator_digest = if self.ports.is_source_mode() {
            self.persist_locator_snapshot().map_err(stage_error)?
        } else {
            None
        };
        let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        let prior = read_journal_v2_raw(transaction, self.context.operation_id)
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if prior.step() != ContractMigrationJournalStepV1::ReadyForCutover
            || prior.artifacts() != self.context.artifacts
            || prior.source_hold_id() != Some(expected_hold)
            || prior.witness().anchor_v3_point() != Some(expected_anchor)
        {
            return Err(MigrationStageError::Integrity);
        }
        verify_raw_write_table_counts(
            transaction,
            prior.witness().live_entity_count(),
            prior.witness().secondary_index_count(),
            prior.witness().retired_entity_count(),
            prior.witness().stage_v3_point(),
        )?;
        let next_witness = super::attach_locator_snapshot_digest(prior.witness(), locator_digest);
        let next = StoredContractMigrationJournalV2::new(StoredContractMigrationJournalV2Parts {
            database_id: prior.database_id(),
            operation_id: prior.operation_id(),
            input_hash: prior.input_hash(),
            artifacts: prior.artifacts(),
            online_phase: OnlineMigrationPhaseV1::CatchingUp,
            step: ContractMigrationJournalStepV1::ReadyForCutover,
            source_hold_id: prior.source_hold_id(),
            cursor: prior.cursor().clone(),
            checked_rows: prior.checked_rows(),
            changed_rows: prior.changed_rows(),
            batch_count: prior.batch_count(),
            delta_commits_applied: prior.delta_commits_applied(),
            frozen_application_frontier: prior.frozen_application_frontier(),
            required_projections: required_projections.to_vec(),
            witness: next_witness,
            previous_hash: Some(prior.journal_hash()),
        })
        .map_err(|_| MigrationStageError::Integrity)?;
        write_journal_v2_raw(transaction, &next).map_err(stage_error)?;
        access
            .commit_for(RedbTestOperation::ContractMigrationBatch)
            .map_err(stage_error)
    }
}

/// Computes the deterministic sibling stage path for a follower's parallel
/// online migration stage (`MIG-023`).
pub fn follower_online_migration_stage_path(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> PathBuf {
    let file_name = follower_db_path.file_name().map_or_else(
        || "db.redb".to_owned(),
        |n| n.to_string_lossy().into_owned(),
    );
    follower_db_path.with_file_name(format!(
        ".{file_name}.follower-migration-{operation_id}.stage"
    ))
}

/// Snapshots a follower `.redb` and its `.riffdb-format` marker into a private
/// sibling stage path for parallel online contract migration (`MIG-023`).
pub fn snapshot_follower_for_online_migration(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> Result<PathBuf, StorageError> {
    let stage_path = follower_online_migration_stage_path(follower_db_path, operation_id);
    discard_follower_online_migration_stage(follower_db_path, operation_id)?;
    std::fs::copy(follower_db_path, &stage_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let src_marker = crate::durable_format_marker_path(follower_db_path);
    let dst_marker = crate::durable_format_marker_path(&stage_path);
    std::fs::copy(&src_marker, &dst_marker)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let src_locator = crate::locator_snapshot::locator_snapshot_path(follower_db_path);
    let dst_locator = crate::locator_snapshot::locator_snapshot_path(&stage_path);
    if let Ok(bytes) = std::fs::read(&src_locator) {
        let _ = std::fs::write(&dst_locator, bytes);
    }
    Ok(stage_path)
}

fn verify_delta_post_checks_in_write(
    transaction: &redb::WriteTransaction,
    post_checks: &OnlineMigrationDeltaPostChecksV1,
) -> Result<(), MigrationStageError> {
    if post_checks.inbound_delete_checks.is_empty()
        && post_checks.outbound_relationship_checks.is_empty()
        && post_checks.unique_checks.is_empty()
    {
        return Ok(());
    }
    let entities = transaction
        .open_table(ENTITIES)
        .map_err(|_| MigrationStageError::Integrity)?;
    let indexes = transaction
        .open_table(SECONDARY_INDEXES)
        .map_err(|_| MigrationStageError::Integrity)?;

    for (deleted, inbound_prefixes) in &post_checks.inbound_delete_checks {
        let deleted_key = encode_entity_key(deleted.key());
        if entities
            .get(deleted_key)
            .map_err(|_| MigrationStageError::Integrity)?
            .is_some()
        {
            continue;
        }
        for (source_entity, prefix) in inbound_prefixes {
            let upper = crate::reads::exclusive_prefix_end(prefix.as_bytes())
                .ok_or(MigrationStageError::Integrity)?;
            let mut range = indexes
                .range(prefix.as_bytes()..upper.as_slice())
                .map_err(|_| MigrationStageError::Integrity)?;
            if range
                .next()
                .transpose()
                .map_err(|_| MigrationStageError::Integrity)?
                .is_some()
            {
                return Err(MigrationStageError::RelationshipMissing(*source_entity));
            }
        }
    }

    for (source_target, source_entity, required_target) in &post_checks.outbound_relationship_checks
    {
        let source_key = encode_entity_key(source_target.key());
        if entities
            .get(source_key)
            .map_err(|_| MigrationStageError::Integrity)?
            .is_none()
        {
            continue;
        }
        let target_key = encode_entity_key(required_target.key());
        if entities
            .get(target_key)
            .map_err(|_| MigrationStageError::Integrity)?
            .is_none()
        {
            return Err(MigrationStageError::RelationshipMissing(*source_entity));
        }
    }

    for (owner_target, entity_id, prefix, expected_key) in &post_checks.unique_checks {
        let owner_key = encode_entity_key(owner_target.key());
        if entities
            .get(owner_key)
            .map_err(|_| MigrationStageError::Integrity)?
            .is_none()
        {
            continue;
        }
        let upper = crate::reads::exclusive_prefix_end(prefix.as_bytes())
            .ok_or(MigrationStageError::Integrity)?;
        let expected_encoded = encode_index_entry_key(expected_key);
        let mut range = indexes
            .range(prefix.as_bytes()..upper.as_slice())
            .map_err(|_| MigrationStageError::Integrity)?;
        let first = range
            .next()
            .transpose()
            .map_err(|_| MigrationStageError::Integrity)?;
        let second = range
            .next()
            .transpose()
            .map_err(|_| MigrationStageError::Integrity)?;
        let exact_match =
            matches!(first, Some((k, _)) if k.value() == expected_encoded) && second.is_none();
        if !exact_match {
            return Err(MigrationStageError::UniqueConflict {
                entity: *entity_id,
                index: prefix.index_id(),
            });
        }
    }
    Ok(())
}

/// Attempts to resume an existing on-disk follower parallel migration stage for
/// `prepare` across restarts or bounded step deadlines (`MIG-023`, F-48).
///
/// Returns `Ok(Some((stage_path, anchor_point)))` when a valid, non-complete
/// durable stage matches `prepare`. Discards and returns `Ok(None)` when no
/// stage exists or a partial copy failed validation so the caller can snapshot
/// cleanly.
pub fn try_resume_follower_online_migration_stage(
    follower_db_path: &Path,
    prepare: &OnlineMigrationPrepareV1,
) -> Result<Option<(PathBuf, ChangelogHistoryPointV3)>, StorageError> {
    let stage_path = follower_online_migration_stage_path(follower_db_path, prepare.operation_id());
    if !stage_path
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Ok(None);
    }
    let stage_marker = crate::durable_format_marker_path(&stage_path);
    if !stage_marker
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        discard_follower_online_migration_stage(follower_db_path, prepare.operation_id())?;
        return Ok(None);
    }
    let inspect = (|| -> Result<Option<ChangelogHistoryPointV3>, StorageError> {
        let store = crate::RedbFollowerStore::open(&stage_path)?;
        let ports = store.into_follower_migration_stage_ports();
        let transaction = ports.begin_read()?;
        let active = read_active(&transaction)?;
        if active.bundle_hash() != prepare.artifacts().parent()
            || prepare.database_id() != read_database_id(&transaction)?
        {
            return Ok(None);
        }
        let history = match capture_v3_history(&transaction)? {
            Some(history) if history.lineage().database_id() == prepare.database_id() => history,
            _ => return Ok(None),
        };
        let hold_id = derive_follower_stage_hold_id(prepare.operation_id())?;
        if let Some(journal) = read_journal_v2_read(&transaction, prepare.operation_id())? {
            let Some(anchor_point) = journal.witness().anchor_v3_point() else {
                return Ok(None);
            };
            if journal.database_id() != prepare.database_id()
                || journal.operation_id() != prepare.operation_id()
                || journal.input_hash() != prepare.input_hash()
                || journal.artifacts() != prepare.artifacts()
                || journal.source_hold_id() != Some(hold_id)
                || journal.step() == ContractMigrationJournalStepV1::Complete
            {
                return Ok(None);
            }
            if validate_online_witness_counts(&transaction, &ports, &journal.witness(), history)
                .is_err()
            {
                return Ok(None);
            }
            Ok(Some(anchor_point))
        } else {
            Ok(Some(history.tail()))
        }
    })();
    match inspect {
        Ok(Some(anchor_point)) => Ok(Some((stage_path, anchor_point))),
        Ok(None) | Err(_) => {
            discard_follower_online_migration_stage(follower_db_path, prepare.operation_id())?;
            Ok(None)
        }
    }
}

/// Returns the bounded disk delta-spill sidecar path for a follower's active
/// parallel online migration stage (`F-48`).
#[must_use]
pub fn follower_online_migration_delta_spill_path(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> PathBuf {
    let stage_path = follower_online_migration_stage_path(follower_db_path, operation_id);
    let mut os = stage_path.into_os_string();
    os.push(".delta-spill");
    PathBuf::from(os)
}

/// Atomically swaps a completed follower parallel migration stage into the
/// follower's configured `.redb` path after the old `RedbFollowerApplier` closes (`MIG-023`).
pub fn publish_follower_online_migration_stage(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> Result<(), StorageError> {
    let stage_path = follower_online_migration_stage_path(follower_db_path, operation_id);
    let spill_path = follower_online_migration_delta_spill_path(follower_db_path, operation_id);
    match std::fs::remove_file(&spill_path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    crate::backup::sync_parent(follower_db_path)?;
    // Commit point: replace the authoritative `.redb` file BEFORE mutating any
    // target sidecar so a pre-rename crash leaves the predecessor store intact
    // and a post-rename crash is completed on reopen (F-130/F-131).
    std::fs::rename(&stage_path, follower_db_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    crate::backup::sync_parent(follower_db_path)?;
    finalize_published_follower_online_migration_sidecars(follower_db_path, &stage_path)
}

fn finalize_published_follower_online_migration_sidecars(
    follower_db_path: &Path,
    stage_path: &Path,
) -> Result<(), StorageError> {
    let stage_marker = crate::durable_format_marker_path(stage_path);
    let target_marker = crate::durable_format_marker_path(follower_db_path);
    let stage_locator = crate::locator_snapshot::locator_snapshot_path(stage_path);
    let target_locator = crate::locator_snapshot::locator_snapshot_path(follower_db_path);
    let stage_derived = crate::store::derived_store_path(stage_path);
    let stage_has_derived = stage_derived
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    if stage_has_derived {
        crate::store::discard_replaced_derived_sidecar(follower_db_path)?;
        let target_derived = crate::store::derived_store_path(follower_db_path);
        std::fs::rename(&stage_derived, &target_derived)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    } else if stage_marker
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        // F-130/F-131: When the promoted v2 stage has no derived sidecar, discard
        // any stale v1 derived sidecar BEFORE finalizing `stage_marker` so v1
        // derived projection state is never left beside the v2 authoritative DB.
        crate::store::discard_replaced_derived_sidecar(follower_db_path)?;
    }
    let stage_has_locator = stage_locator
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    if stage_has_locator {
        std::fs::rename(&stage_locator, &target_locator)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    } else if stage_marker
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        // Only discard target locator while stage_marker has not yet been finalized.
        crate::locator_snapshot::discard_locator_snapshot_files(follower_db_path);
    }
    // F-65: sync parent directory before renaming the format marker so the
    // marker cannot become durable ahead of derived-sidecar replacement.
    crate::backup::sync_parent(follower_db_path)?;
    if stage_marker
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        std::fs::rename(&stage_marker, &target_marker)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    }
    crate::backup::sync_parent(follower_db_path)?;
    Ok(())
}

/// Completes a follower online-migration cutover interrupted after
/// `fs::rename(&stage_path, follower_db_path)` and before all stage sidecars
/// (derived store, locator snapshot, format marker) were moved into place
/// (F-130/F-131).
///
/// Because `discard_follower_stage_path` removes `stage_marker` before the base
/// `.stage` file, finding a missing `.stage` paired with an existing
/// `.stage.riffdb-format*` marker alongside `follower_db_path` unambiguously
/// proves the base rename already committed.
pub fn complete_interrupted_follower_online_migration_cutover_if_needed(
    follower_db_path: &Path,
) -> Result<bool, StorageError> {
    if !follower_db_path
        .try_exists()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Ok(false);
    }
    let Some(parent) = follower_db_path.parent() else {
        return Ok(false);
    };
    let Some(file_name) = follower_db_path.file_name().and_then(|s| s.to_str()) else {
        return Ok(false);
    };
    let prefix = format!(".{file_name}.follower-migration-");
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    let mut interrupted_stages: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(rest) = name_str.strip_prefix(&prefix) else {
            continue;
        };
        let Some((op_str, _)) = rest.split_once(".stage.") else {
            continue;
        };
        if op_str.len() != 36 || !op_str.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
            continue;
        }
        let stage_path = parent.join(format!("{prefix}{op_str}.stage"));
        if interrupted_stages.contains(&stage_path) {
            continue;
        }
        let base_exists = stage_path
            .try_exists()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let marker_exists = crate::durable_format_marker_path(&stage_path)
            .try_exists()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if !base_exists && marker_exists {
            interrupted_stages.push(stage_path);
        }
    }
    if interrupted_stages.is_empty() {
        return Ok(false);
    }
    if interrupted_stages.len() > 1 {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    finalize_published_follower_online_migration_sidecars(
        follower_db_path,
        &interrupted_stages[0],
    )?;
    Ok(true)
}

/// Discards any sibling follower online migration stage and sidecars (`MIG-023`).
pub fn discard_follower_online_migration_stage(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> Result<(), StorageError> {
    let stage_path = follower_online_migration_stage_path(follower_db_path, operation_id);
    discard_follower_stage_path(&stage_path)
}

fn discard_follower_stage_path(stage_path: &Path) -> Result<(), StorageError> {
    let stage_copying = stage_path.with_extension("stage.copying");
    match std::fs::remove_file(&stage_copying) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let mut spill_os = stage_path.as_os_str().to_os_string();
    spill_os.push(".delta-spill");
    match std::fs::remove_file(PathBuf::from(spill_os)) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    crate::store::discard_replaced_derived_sidecar(stage_path)?;
    crate::locator_snapshot::discard_locator_snapshot_files(stage_path);
    crate::backup::remove_sealed_extents_beside(stage_path)?;
    // Remove the format marker before the base `.stage` file so an interrupted
    // discard can never look like an interrupted post-rename cutover
    // (`!stage.exists() && stage_marker.exists()`, F-130/F-131).
    let stage_marker = crate::durable_format_marker_path(stage_path);
    match std::fs::remove_file(&stage_marker) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    for owned in crate::store::owned_store_files(stage_path) {
        match std::fs::remove_file(&owned) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
        }
    }
    Ok(())
}

/// Sweeps any orphaned `.{file_name}.follower-migration-*.stage` files and any
/// orphaned `*.stage.*` sidecars in the follower's directory whose operation ID
/// is not in `active_operation_ids` (F-48).
pub fn sweep_orphaned_follower_online_migration_stages(
    follower_db_path: &Path,
    active_operation_ids: &[ContractMigrationOperationId],
) -> Result<(), StorageError> {
    let Some(parent) = follower_db_path.parent() else {
        return Ok(());
    };
    let file_name = follower_db_path.file_name().map_or_else(
        || "db.redb".to_owned(),
        |n| n.to_string_lossy().into_owned(),
    );
    let prefix = format!(".{file_name}.follower-migration-");
    let keep_names: std::collections::BTreeSet<String> = active_operation_ids
        .iter()
        .map(|op_id| format!("{prefix}{op_id}.stage"))
        .collect();
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    for entry in entries {
        let entry = entry.map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with(&prefix) {
            continue;
        }
        let Some(stage_pos) = name_str.find(".stage") else {
            continue;
        };
        let stage_base_end = stage_pos + ".stage".len();
        let rest = &name_str[stage_base_end..];
        if !rest.is_empty() && !rest.starts_with('.') {
            continue;
        }
        let base_name = &name_str[..stage_base_end];
        if keep_names.contains(base_name) {
            continue;
        }
        discard_follower_stage_path(&parent.join(base_name))?;
        if !rest.is_empty() {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
            }
        }
    }
    Ok(())
}

fn derive_follower_stage_hold_id(
    operation_id: ContractMigrationOperationId,
) -> Result<ReplicationSourceHoldIdV1, StorageError> {
    let mut preimage = Vec::with_capacity(64);
    preimage.extend_from_slice(b"riffdb-follower-online-migration-stage-hold-v1");
    preimage.extend_from_slice(&operation_id.into_bytes());
    let digest = hash(HashDomain::CanonicalValue, &preimage);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    if bytes == [0_u8; 16] {
        bytes[0] = 1;
    }
    ReplicationSourceHoldIdV1::new(bytes).ok_or_else(corrupt)
}

fn action_source_target(action: &OnlineMigrationDeltaResolvedActionV1) -> &EntityTarget {
    match action {
        OnlineMigrationDeltaResolvedActionV1::Transformed { v1_source, .. }
        | OnlineMigrationDeltaResolvedActionV1::Retired { v1_source, .. } => v1_source.target(),
        OnlineMigrationDeltaResolvedActionV1::Unchanged { v1_record, .. } => v1_record.target(),
        OnlineMigrationDeltaResolvedActionV1::Deleted { target, .. } => target,
    }
}

fn insert_retired_v1_row(
    retired: &mut redb::Table<'_, &[u8], &[u8]>,
    operation_id: ContractMigrationOperationId,
    migration: riffdb_types::MigrationBundleHash,
    v1_source: &StoredEntityRecordV1,
) -> Result<(), MigrationStageError> {
    let predecessor_envelope = encode_entity_record_v1(v1_source)
        .map_err(stage_error)?
        .into_bytes();
    let retained_record = StoredRetiredEntityRecordV1::new(
        operation_id,
        migration,
        v1_source.target().clone(),
        predecessor_envelope,
    )
    .map_err(|_| MigrationStageError::Integrity)?;
    let retained_envelope = encode_retired_entity_record_v1(&retained_record)
        .map_err(|_| MigrationStageError::Integrity)?;
    let retained_key = encode_retired_entity_key(operation_id, v1_source.target())
        .map_err(|_| MigrationStageError::Integrity)?;
    if retired
        .insert(retained_key.as_slice(), retained_envelope.as_bytes())
        .map_err(|_| MigrationStageError::Integrity)?
        .is_some()
    {
        return Err(MigrationStageError::Integrity);
    }
    Ok(())
}

fn insert_chain_head(
    chain_heads: &mut redb::Table<'_, &[u8], &[u8]>,
    key: &[u8],
    head: &EntityChainHeadV1,
) -> Result<(), MigrationStageError> {
    let encoded = encode_entity_chain_head_v1(head).map_err(|_| MigrationStageError::Integrity)?;
    chain_heads
        .insert(key, encoded.as_bytes())
        .map_err(|_| MigrationStageError::Integrity)?;
    Ok(())
}

fn read_follower_state_in_write(
    write: &redb::WriteTransaction,
) -> Result<
    Option<(
        ChangelogLineageV3,
        ChangelogHistoryPointV3,
        Option<ChangelogHistoryPointV3>,
    )>,
    MigrationStageError,
> {
    let meta_key = N::ReplicationFollowerState
        .metadata_key()
        .ok_or(MigrationStageError::Integrity)?;
    let meta = write
        .open_table(META)
        .map_err(|_| MigrationStageError::Integrity)?;
    let Some(row) = meta
        .get(meta_key)
        .map_err(|_| MigrationStageError::Integrity)?
    else {
        return Ok(None);
    };
    let state = *decode_replication_follower_state_v3(row.value())
        .map_err(|_| MigrationStageError::Integrity)?
        .value();
    Ok(state.attached_state())
}

fn stage_follower_roots_in_write(
    write: &redb::WriteTransaction,
    history: ChangelogHistoryStateV3,
    lineage: ChangelogLineageV3,
    acknowledged: Option<ChangelogHistoryPointV3>,
) -> Result<(), MigrationStageError> {
    let meta = write
        .open_table(META)
        .map_err(|_| MigrationStageError::Integrity)?;
    let app = meta
        .get(META_APPLICATION_SEQUENCE)
        .map_err(|_| MigrationStageError::Integrity)?
        .ok_or(MigrationStageError::Integrity)?;
    let admin = meta
        .get(META_ADMINISTRATION_SEQUENCE)
        .map_err(|_| MigrationStageError::Integrity)?
        .ok_or(MigrationStageError::Integrity)?;
    let frontier = crate::changelog_v3_roots::decode_physical_frontier(app.value(), admin.value())
        .map_err(stage_error)?;
    if frontier != history.tail().frontier() {
        return Err(MigrationStageError::Integrity);
    }
    drop(app);
    drop(admin);
    drop(meta);

    let follower = ReplicationFollowerStateV3::attached(lineage, history.tail(), acknowledged)
        .map_err(|_| MigrationStageError::Integrity)?;
    let mut meta = write
        .open_table(META)
        .map_err(|_| MigrationStageError::Integrity)?;
    for (namespace, encoded) in [
        (
            N::ChangelogHistoryState,
            encode_changelog_history_state_v3(history)
                .map_err(|_| MigrationStageError::Integrity)?,
        ),
        (
            N::NextChangelogTransaction,
            encode_changelog_transaction_allocator_v3(history.expected_allocator())
                .map_err(|_| MigrationStageError::Integrity)?,
        ),
        (
            N::ReplicationFollowerState,
            encode_replication_follower_state_v3(follower)
                .map_err(|_| MigrationStageError::Integrity)?,
        ),
    ] {
        let k = namespace
            .metadata_key()
            .ok_or(MigrationStageError::Integrity)?;
        meta.insert(k, encoded.as_bytes())
            .map_err(|_| MigrationStageError::Integrity)?;
    }
    Ok(())
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

    #[test]
    fn sweep_orphaned_follower_stages_removes_orphan_sidecars_and_preserves_active_ones() {
        let dir = tempfile::TempDir::with_prefix("riffdb-follower-stage-sweep-").expect("tmp");
        let follower_db = dir.path().join("db.redb");
        let active_op =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(10, [0x11; 10])
                .expect("active op");
        let orphan_op_with_base =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(11, [0x22; 10])
                .expect("orphan op 1");
        let orphan_op_sidecars_only =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(12, [0x33; 10])
                .expect("orphan op 2");

        let active_base = follower_online_migration_stage_path(&follower_db, active_op);
        let orphan1_base = follower_online_migration_stage_path(&follower_db, orphan_op_with_base);
        let orphan2_base =
            follower_online_migration_stage_path(&follower_db, orphan_op_sidecars_only);

        let sidecars = [
            ".riffjournal",
            ".riffdb-format",
            ".derived.redb",
            ".locator-snapshot",
            ".copying",
        ];
        // Active operation has base + all sidecars.
        std::fs::write(&active_base, b"active").unwrap();
        for suffix in sidecars {
            std::fs::write(format!("{}{suffix}", active_base.display()), b"active").unwrap();
        }
        // Orphan 1 has base + all sidecars.
        std::fs::write(&orphan1_base, b"orphan1").unwrap();
        for suffix in sidecars {
            std::fs::write(format!("{}{suffix}", orphan1_base.display()), b"orphan1").unwrap();
        }
        // Orphan 2 has ONLY sidecars left behind (no primary `.stage` file!).
        for suffix in sidecars {
            std::fs::write(format!("{}{suffix}", orphan2_base.display()), b"orphan2").unwrap();
        }

        sweep_orphaned_follower_online_migration_stages(&follower_db, &[active_op])
            .expect("sweep orphaned follower stages");

        // Active base + sidecars are untouched.
        assert!(active_base.exists(), "active stage base preserved");
        for suffix in sidecars {
            assert!(
                PathBuf::from(format!("{}{suffix}", active_base.display())).exists(),
                "active stage sidecar {suffix} preserved"
            );
        }
        // Both orphans and ALL their sidecars are gone.
        assert!(!orphan1_base.exists(), "orphan1 stage base removed");
        for suffix in sidecars {
            assert!(
                !PathBuf::from(format!("{}{suffix}", orphan1_base.display())).exists(),
                "orphan1 sidecar {suffix} removed"
            );
            assert!(
                !PathBuf::from(format!("{}{suffix}", orphan2_base.display())).exists(),
                "orphan2 sidecar {suffix} removed even when base .stage was absent"
            );
        }
    }

    // req: REP-005, REC-001
    #[test]
    fn interrupted_follower_post_rename_cutover_finalizes_sidecars_and_ignores_discarded_stage() {
        let dir = crate::test_path::ScopedDirectory::new("follower-cutover-resume");
        let follower_db = dir.join("follower.redb");
        let op = ContractMigrationOperationId::from_unix_milliseconds_and_random(21, [0x44; 10])
            .expect("op id");
        let stage_path = follower_online_migration_stage_path(&follower_db, op);

        // Simulate crash immediately after `fs::rename(&stage_path, &follower_db)`:
        // target db has v2 bytes, base `.stage` is gone, stage sidecars + marker remain.
        std::fs::write(&follower_db, b"v2-db").unwrap();
        std::fs::write(
            crate::store::derived_store_path(&follower_db),
            b"v1-derived",
        )
        .unwrap();
        std::fs::write(
            crate::durable_format_marker_path(&follower_db),
            b"v1-marker",
        )
        .unwrap();
        std::fs::write(crate::store::derived_store_path(&stage_path), b"v2-derived").unwrap();
        std::fs::write(
            crate::locator_snapshot::locator_snapshot_path(&stage_path),
            b"v2-locator",
        )
        .unwrap();
        std::fs::write(crate::durable_format_marker_path(&stage_path), b"v2-marker").unwrap();

        let resumed =
            complete_interrupted_follower_online_migration_cutover_if_needed(&follower_db)
                .expect("resume interrupted follower cutover");
        assert!(
            resumed,
            "interrupted post-rename follower cutover must be resumed"
        );
        assert_eq!(
            std::fs::read(crate::store::derived_store_path(&follower_db)).unwrap(),
            b"v2-derived"
        );
        assert_eq!(
            std::fs::read(crate::locator_snapshot::locator_snapshot_path(&follower_db)).unwrap(),
            b"v2-locator"
        );
        assert_eq!(
            std::fs::read(crate::durable_format_marker_path(&follower_db)).unwrap(),
            b"v2-marker"
        );
        assert!(!crate::durable_format_marker_path(&stage_path).exists());

        // Re-running after completion is an idempotent no-op.
        assert!(
            !complete_interrupted_follower_online_migration_cutover_if_needed(&follower_db)
                .expect("idempotent second resume")
        );

        // A discarded stage (marker removed before base) is never misidentified as interrupted cutover.
        let discarded_op =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(22, [0x55; 10])
                .expect("discarded op");
        let discarded_stage = follower_online_migration_stage_path(&follower_db, discarded_op);
        std::fs::write(&discarded_stage, b"aborted-stage").unwrap();
        std::fs::write(
            crate::durable_format_marker_path(&discarded_stage),
            b"aborted-marker",
        )
        .unwrap();
        discard_follower_online_migration_stage(&follower_db, discarded_op)
            .expect("discard follower stage");
        assert!(
            !complete_interrupted_follower_online_migration_cutover_if_needed(&follower_db)
                .expect("discarded stage must not resume")
        );
        assert_eq!(
            std::fs::read(crate::durable_format_marker_path(&follower_db)).unwrap(),
            b"v2-marker"
        );

        // F-130/F-131: When a promoted stage has no `.derived` sidecar, finalizing
        // while `stage_marker` is still present MUST discard the stale v1 `.derived`
        // sidecar so v1 derived state is never left beside the v2 authoritative DB.
        let no_derived_op =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(23, [0x66; 10])
                .expect("no-derived op");
        let no_derived_stage = follower_online_migration_stage_path(&follower_db, no_derived_op);
        std::fs::write(
            crate::store::derived_store_path(&follower_db),
            b"stale-v1-derived",
        )
        .unwrap();
        std::fs::write(
            crate::durable_format_marker_path(&no_derived_stage),
            b"v3-marker",
        )
        .unwrap();
        assert!(
            complete_interrupted_follower_online_migration_cutover_if_needed(&follower_db)
                .expect("finalize stage without derived sidecar")
        );
        assert!(
            !crate::store::derived_store_path(&follower_db).exists(),
            "stale v1 .derived sidecar must be discarded when promoted stage has none"
        );
        assert_eq!(
            std::fs::read(crate::durable_format_marker_path(&follower_db)).unwrap(),
            b"v3-marker"
        );
    }
}
