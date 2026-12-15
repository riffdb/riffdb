//! Cutover compose and commit on source and follower migration stages, and
//! the durable proposal files beside them (`ADR-0380` decisions 7, 8 and 18,
//! `MIG-022`, `MIG-023`).
//!
//! *Compose* builds `C` in a stage transaction and aborts it, then probes the
//! composed bytes in a second aborted stage transaction: the stage is left
//! logically unchanged and ready. *Commit* clears the stage-local `0x67`
//! journal row and applies `C`'s exact bytes in one stage-local write with a
//! prepared history advance, on a source stage and on a follower stage. The
//! only public commit entries need the durable `Activating` receipt (source)
//! or the durable prepared marker named by a held notice (follower).

use redb::ReadableTable as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogHistoryPointV3, ComposedCutoverV1,
    ContractMigrationJournalStepV1, CutoverHeldNoticeV1, DecodedProposalSidecarV1,
    MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES, MAX_PROPOSAL_SIDECAR_BYTES, MigrationCutover,
    MigrationStageError, OnlineMigrationPreparedMarkerV1, OnlineMigrationProposalSidecarV1,
    StorageError, StorageErrorKind, StoredContractMigrationJournalV2,
};
use riffdb_types::{ContractMigrationOperationId, ProjectionId};

use crate::RedbFollowerApplier;
use crate::changelog_v3_write::{
    PreparedHistoryAdvance, apply_mutation, check_predecessor, table_inventory,
};
use crate::error::storage_error;
use crate::hooks::RedbTestOperation;
use crate::keys::encode_contract_migration_journal_v2_key;
use crate::layout::CONTRACT_MIGRATION_JOURNAL;
use crate::store::StageLocalWriteTransaction;

use super::delta_stage::{read_follower_state_in_write, stage_follower_roots_in_write};
use super::{
    RedbContractMigrationStage, read_journal_v2_raw, stage_error, verify_raw_write_table_counts,
    write_cutover_records,
};

/// One durable edge of the cutover proposal, named for crash tests.
#[derive(Clone, Copy)]
pub(crate) enum CutoverEdge {
    /// The proposal sidecar is synced and its directory entry durable.
    SidecarDurable,
    /// The receipt is durably `Proposed`.
    ReceiptProposed,
    /// The receipt is durably `Activating`.
    ReceiptActivating,
    /// `C` is committed on a source stage.
    SourceCommitted,
    /// The follower's prepared marker is synced and its entry durable.
    MarkerDurable,
    /// Trial apply on a follower stage succeeded, before the marker is written.
    FollowerBeforeMarker,
    /// `C` is committed on a follower stage.
    FollowerCommitted,
    /// The withdrawal sync row is committed, before the receipt changes.
    WithdrawalCommitted,
    /// One batch of a proposal's written-ahead audit intents is committed,
    /// before the next batch and before the sidecar is removed.
    IntentBatchCommitted,
}

/// Kills the process, without unwinding, right after `edge` when a
/// `test-fixtures` crash-test child names it in `RIFFDB_ONLINE_CUTOVER_EDGE`.
pub(crate) fn cutover_edge(_edge: CutoverEdge) {
    #[cfg(feature = "test-fixtures")]
    {
        let name = match _edge {
            CutoverEdge::SidecarDurable => "sidecar-durable",
            CutoverEdge::ReceiptProposed => "receipt-proposed",
            CutoverEdge::ReceiptActivating => "receipt-activating",
            CutoverEdge::SourceCommitted => "source-committed",
            CutoverEdge::MarkerDurable => "marker-durable",
            CutoverEdge::FollowerBeforeMarker => "follower-before-marker",
            CutoverEdge::FollowerCommitted => "follower-committed",
            CutoverEdge::WithdrawalCommitted => "withdrawal-committed",
            CutoverEdge::IntentBatchCommitted => "intent-batch-committed",
        };
        if std::env::var("RIFFDB_ONLINE_CUTOVER_EDGE").as_deref() == Ok(name) {
            crate::hooks::abort_without_core_dump();
        }
    }
}

impl RedbContractMigrationStage {
    /// Validates the stage-local `0x67` V2 journal row of a stage ready for
    /// cutover inside `transaction`, without changing it.
    pub(super) fn ready_online_journal_v2(
        &self,
        transaction: &StageLocalWriteTransaction,
        required_projections: &[ProjectionId],
    ) -> Result<StoredContractMigrationJournalV2, MigrationStageError> {
        let (expected_hold, expected_anchor) =
            self.online_anchor.ok_or(MigrationStageError::Integrity)?;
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
        Ok(journal_v2)
    }

    /// Composes the cutover transaction `C` on a source stage that is ready
    /// for cutover (`ADR-0380` decision 7).
    ///
    /// `C` is built by the same writes `finalize_migration` commits, sealed,
    /// and aborted; its bytes are then applied at `P` in a second aborted
    /// stage transaction, the probe. Nothing becomes durable: the stage, its
    /// journal row included, is logically unchanged and still ready, so
    /// compose can run any number of times.
    pub fn compose_cutover(
        &self,
        cutover: &MigrationCutover,
    ) -> Result<ComposedCutoverV1, MigrationStageError> {
        if !self.ports.is_source_mode()
            || cutover.parent() != self.context.artifacts.parent()
            || cutover.candidate().bundle_hash() != self.context.artifacts.candidate()
            || cutover.migration() != self.context.artifacts.migration()
        {
            return Err(MigrationStageError::Integrity);
        }
        let (journal_v2, predecessor) = {
            let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
            let transaction = access.transaction().map_err(stage_error)?;
            let journal_v2 =
                self.ready_online_journal_v2(transaction, cutover.required_projections())?;
            let predecessor = transaction
                .read_checkpoint_roots()
                .map_err(stage_error)?
                .ok_or(MigrationStageError::Integrity)?
                .tail();
            access.abort().map_err(stage_error)?;
            (journal_v2, predecessor)
        };
        let access = self
            .ports
            .begin_attributed_write(ChangelogAttributionV3::ContractMigrationCutover)
            .map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        // The row is not cleared here; `Some(journal_v2)` stands for it, as
        // in `finalize_migration` after its clearing commit.
        let _ = write_cutover_records(&self.context, transaction, cutover, Some(journal_v2))?;
        let (receipt, successor) = access.compose_and_abort().map_err(stage_error)?;
        let sealed = ComposedCutoverV1::from_receipt(predecessor, receipt)
            .map_err(|_| MigrationStageError::Integrity)?;
        // The probe applies the receipt decoded from the sealed bytes, the
        // only form of `C` that is ever stored, sent or committed.
        let composed = ComposedCutoverV1::decode(predecessor, sealed.encoded())
            .map_err(|_| MigrationStageError::Integrity)?;
        if composed != sealed || successor.tail() != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        let reached = self.apply_cutover_on_stage(
            cutover.required_projections(),
            composed.receipt(),
            composed.predecessor(),
            false,
        )?;
        if reached != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        Ok(composed)
    }

    /// Refuses unless this follower stage is the one `store` stages for the
    /// marker's operation, and both the live store and the stage follow the
    /// marker's lineage with the store exactly at `P` (`ADR-0380` decision
    /// 8). A store past `P` would lose its later transactions when the stage
    /// is renamed over it.
    fn check_follower_at_marker(
        &self,
        store: &RedbFollowerApplier,
        marker: &OnlineMigrationPreparedMarkerV1,
    ) -> Result<(), MigrationStageError> {
        if self.ports.is_source_mode()
            || marker.operation_id() != self.context.operation_id
            || self.ports.database_path()
                != super::delta_stage::follower_online_migration_stage_path(
                    store.database_path(),
                    self.context.operation_id,
                )
                .as_path()
            || self.immutable_v3_history.map(|history| history.lineage()) != Some(marker.lineage())
        {
            return Err(MigrationStageError::Integrity);
        }
        let store_history = store.materialized_history().map_err(stage_error)?;
        let journal_tail = store.journal_tail_history().map_err(stage_error)?;
        if store_history != journal_tail
            || store_history.lineage() != marker.lineage()
            || store_history.tail() != marker.cutover().predecessor()
        {
            return Err(MigrationStageError::Integrity);
        }
        Ok(())
    }

    /// Trial-applies a composed `C` on an attached follower's ready stage at
    /// exactly `P` in an aborted stage transaction, then durably writes the
    /// prepared marker beside the follower's store (`ADR-0380` decision 8).
    /// `store` is the live follower store this stage was staged from; it
    /// must be exactly at `P` and the stage and store must follow the
    /// marker's lineage. The stage is unchanged; a marker is not an
    /// acknowledgement of `C`.
    ///
    /// The vote check of `ADR-0387` decision 6(a) and the report lock belong
    /// to the caller that owns them.
    pub fn prepare_follower_cutover(
        &self,
        store: &RedbFollowerApplier,
        required_projections: &[ProjectionId],
        marker: &OnlineMigrationPreparedMarkerV1,
    ) -> Result<(), MigrationStageError> {
        self.check_follower_at_marker(store, marker)?;
        #[cfg(feature = "test-fixtures")]
        if std::env::var_os("RIFFDB_TEST_FOLLOWER_FORCE_TRIAL_FAILURE").is_some() {
            return Err(MigrationStageError::Integrity);
        }
        let composed = marker.cutover();
        let reached = self.apply_cutover_on_stage(
            required_projections,
            composed.receipt(),
            composed.predecessor(),
            false,
        )?;
        if reached != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        cutover_edge(CutoverEdge::FollowerBeforeMarker);
        let encoded = marker
            .encode_canonical()
            .map_err(|_| MigrationStageError::Integrity)?;
        write_file_durably(
            &follower_prepared_marker_path(store.database_path(), self.context.operation_id),
            &encoded,
        )
        .map_err(stage_error)?;
        cutover_edge(CutoverEdge::MarkerDurable);
        Ok(())
    }

    /// Commits `C` from the follower's durable prepared marker when the
    /// primary's held notice names exactly its attempt and `C` (`ADR-0380`
    /// decision 10). `store` must still be exactly at `P`, as for prepare.
    /// The marker stays until the caller has renamed the stage, reopened the
    /// successor and discards it with [`discard_follower_prepared_marker`].
    pub fn commit_prepared_follower_cutover(
        &self,
        store: &RedbFollowerApplier,
        required_projections: &[ProjectionId],
        notice: &CutoverHeldNoticeV1,
    ) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if self.ports.is_source_mode() {
            return Err(MigrationStageError::Integrity);
        }
        let marker = read_prepared_marker(&follower_prepared_marker_path(
            store.database_path(),
            self.context.operation_id,
        ))
        .map_err(stage_error)?
        .ok_or(MigrationStageError::Integrity)?;
        if !marker.is_named_by(notice) {
            return Err(MigrationStageError::Integrity);
        }
        self.check_follower_at_marker(store, &marker)?;
        let composed = marker.cutover();
        let reached = self.apply_cutover_on_stage(
            required_projections,
            composed.receipt(),
            composed.predecessor(),
            true,
        )?;
        if reached != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        cutover_edge(CutoverEdge::FollowerCommitted);
        Ok(reached)
    }

    /// Commits `C` from the follower's durable prepared marker when the
    /// follower store is closed — used by a prepared designee's drain before
    /// designation and by direct-fence promotion (`ADR-0380` decision 14).
    /// The closed follower store must still be exactly at the marker's `P`.
    /// The marker remains on disk until the successor knows `C` is held.
    pub fn commit_prepared_follower_cutover_closed(
        &self,
        follower_db_path: &Path,
        required_projections: &[ProjectionId],
        expected_marker: &OnlineMigrationPreparedMarkerV1,
    ) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if self.ports.is_source_mode()
            || expected_marker.operation_id() != self.context.operation_id
            || self.ports.database_path()
                != super::delta_stage::follower_online_migration_stage_path(
                    follower_db_path,
                    self.context.operation_id,
                )
                .as_path()
        {
            return Err(MigrationStageError::Integrity);
        }
        let marker = read_prepared_marker(&follower_prepared_marker_path(
            follower_db_path,
            self.context.operation_id,
        ))
        .map_err(stage_error)?
        .ok_or(MigrationStageError::Integrity)?;
        if marker != *expected_marker {
            return Err(MigrationStageError::Integrity);
        }
        let store_history = closed_store_history(follower_db_path)
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if store_history.lineage() != marker.lineage()
            || store_history.tail() != marker.cutover().predecessor()
        {
            return Err(MigrationStageError::Integrity);
        }
        let composed = marker.cutover();
        let reached = self.apply_cutover_on_stage(
            required_projections,
            composed.receipt(),
            composed.predecessor(),
            true,
        )?;
        if reached != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        cutover_edge(CutoverEdge::FollowerCommitted);
        Ok(reached)
    }

    /// Returns whether this is the source stage at `stage_path` that the
    /// online receipt staged: its operation, input, artifacts, backup
    /// manifest (which with the operation derives the receipt's stage
    /// identity) and source hold and anchor.
    pub(crate) fn belongs_to_online_receipt(
        &self,
        stage_path: &Path,
        receipt: &riffdb_storage_api::OnlineContractMigrationReceiptV1,
    ) -> bool {
        self.ports.is_source_mode()
            && self.ports.database_path() == stage_path
            && receipt.stage_identity().is_some()
            && self.context.operation_id == receipt.operation_id()
            && self.context.input_hash == receipt.input_hash()
            && self.context.artifacts == receipt.artifacts()
            && receipt.backup_manifest() == Some(&self.context.backup_manifest)
            && self.context.backup_manifest.database_id() == receipt.database_id()
            && receipt.anchor_v3_point().is_some_and(|anchor| {
                self.online_anchor == Some((receipt.source_hold_id(), anchor))
            })
    }

    /// Commits a composed `C` on this source stage. Only
    /// `RedbOnlineMigrationController::commit_activated_cutover` calls it,
    /// after it has read the durable `Activating` receipt and its sidecar.
    pub(crate) fn commit_composed_source_cutover(
        &self,
        required_projections: &[ProjectionId],
        composed: &ComposedCutoverV1,
    ) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if !self.ports.is_source_mode() {
            return Err(MigrationStageError::Integrity);
        }
        let reached = self.apply_cutover_on_stage(
            required_projections,
            composed.receipt(),
            composed.predecessor(),
            true,
        )?;
        if reached != composed.position() {
            return Err(MigrationStageError::Integrity);
        }
        cutover_edge(CutoverEdge::SourceCommitted);
        Ok(reached)
    }

    /// Applies `cutover_receipt` on this ready stage at exactly
    /// `predecessor` in one stage-local write: it clears the `0x67` V2
    /// journal row, checks every predecessor value, applies every mutation and
    /// stages the history advance (source roots on a source stage, attached
    /// follower roots on a follower stage). With `commit` it commits;
    /// otherwise it aborts and nothing changes. Returns the position reached.
    pub(super) fn apply_cutover_on_stage(
        &self,
        required_projections: &[ProjectionId],
        cutover_receipt: &AuthoritativeTransactionV3,
        predecessor: ChangelogHistoryPointV3,
        commit: bool,
    ) -> Result<ChangelogHistoryPointV3, MigrationStageError> {
        if cutover_receipt.attribution() != ChangelogAttributionV3::ContractMigrationCutover {
            return Err(MigrationStageError::Integrity);
        }
        let access = self.ports.begin_stage_local_write().map_err(stage_error)?;
        let transaction = access.transaction().map_err(stage_error)?;
        let _ = self.ready_online_journal_v2(transaction, required_projections)?;
        let history = transaction
            .read_checkpoint_roots()
            .map_err(stage_error)?
            .ok_or(MigrationStageError::Integrity)?;
        if history.tail() != predecessor {
            return Err(MigrationStageError::Integrity);
        }
        let follower = read_follower_state_in_write(transaction.raw_write())?;
        if follower.is_some() == self.ports.is_source_mode() {
            return Err(MigrationStageError::Integrity);
        }
        if let Some((lineage, applied, _)) = follower
            && (history.lineage() != lineage || history.tail() != applied)
        {
            return Err(MigrationStageError::Integrity);
        }
        let source_advance = if follower.is_none() {
            Some(
                PreparedHistoryAdvance::prepare_chained(
                    transaction.raw_write(),
                    history,
                    cutover_receipt,
                )
                .map_err(stage_error)?,
            )
        } else {
            None
        };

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

        let successor = match (source_advance, follower) {
            (Some(advance), _) => {
                let successor = advance.successor();
                advance
                    .stage(transaction.raw_write())
                    .map_err(stage_error)?;
                successor
            }
            (None, Some((lineage, _, _))) => {
                let successor = history
                    .advance(cutover_receipt)
                    .map_err(|_| MigrationStageError::Integrity)?;
                // ADR-0415 decision 3: the follower's acknowledged point is
                // its applied point after the cutover commit, so the swap
                // that publishes this stage writes no second transaction.
                stage_follower_roots_in_write(
                    transaction.raw_write(),
                    successor,
                    lineage,
                    Some(successor.tail()),
                )?;
                successor
            }
            (None, None) => return Err(MigrationStageError::Integrity),
        };
        if transaction.read_checkpoint_roots().map_err(stage_error)? != Some(successor) {
            return Err(MigrationStageError::Integrity);
        }
        if commit {
            access
                .commit_for(RedbTestOperation::ContractMigrationCutover)
                .map_err(stage_error)?;
        } else {
            access.abort().map_err(stage_error)?;
        }
        Ok(successor.tail())
    }
}

/// The follower's prepared marker for `operation_id`, beside its store as
/// `.{store file}.online-prepared-{operation}-v1`.
///
/// It is not a stage file: no stage discard, stale-stage sweep or
/// publication removes it, because after `C` commits on the stage it is the
/// follower's record of that commit until the successor has reopened. Only
/// [`discard_follower_prepared_marker`] removes it.
#[must_use]
pub fn follower_prepared_marker_path(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> PathBuf {
    let file_name = follower_db_path.file_name().map_or_else(
        || "db.redb".to_owned(),
        |name| name.to_string_lossy().into_owned(),
    );
    follower_db_path.with_file_name(format!(".{file_name}.online-prepared-{operation_id}-v1"))
}

/// Reads and validates the follower's prepared marker for `operation_id`.
pub fn read_follower_prepared_marker(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> Result<Option<OnlineMigrationPreparedMarkerV1>, StorageError> {
    let marker = read_prepared_marker(&follower_prepared_marker_path(
        follower_db_path,
        operation_id,
    ))?;
    if marker
        .as_ref()
        .is_some_and(|marker| marker.operation_id() != operation_id)
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(marker)
}

/// Durably removes the follower's prepared marker for `operation_id`, as a
/// follower does after any transaction after `P` other than `C`, or after
/// its successor has reopened (`ADR-0380` decisions 10 and 12).
pub fn discard_follower_prepared_marker(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
) -> Result<(), StorageError> {
    remove_file_durably(&follower_prepared_marker_path(
        follower_db_path,
        operation_id,
    ))
}

/// Removes the follower's prepared marker for `operation_id` when it no
/// longer describes the store (`ADR-0380` decisions 12 and 14): the store's
/// history `store` follows another lineage, or its tail is neither the
/// marker's `P` nor its `C`. A store still at `P` keeps the marker (it is
/// re-reported), and so does a store at `C` (it does not know `C` is held
/// and must not serve until it learns so). Returns whether it was removed.
pub fn discard_stale_follower_prepared_marker(
    follower_db_path: &Path,
    operation_id: ContractMigrationOperationId,
    store: &riffdb_storage_api::ChangelogHistoryStateV3,
) -> Result<bool, StorageError> {
    let Some(marker) = read_follower_prepared_marker(follower_db_path, operation_id)? else {
        return Ok(false);
    };
    let current = store.lineage() == marker.lineage()
        && (store.tail() == marker.cutover().predecessor()
            || store.tail() == marker.cutover().position());
    if current {
        return Ok(false);
    }
    discard_follower_prepared_marker(follower_db_path, operation_id)?;
    Ok(true)
}

/// Longest directory listing a marker sweep reads (`ADR-0380`: no unbounded
/// scan); a follower's directory holds its store, sidecars and stages.
const MAX_MARKER_SWEEP_ENTRIES: usize = 4_096;

/// Removes every prepared marker beside the follower store at
/// `follower_db_path` that is stale for `store` or names an operation not in
/// `active_operations`, as start-up and re-bootstrap do (`ADR-0380` decision
/// 12). Returns how many were removed. More directory entries than the sweep
/// bound are refused rather than skipped.
pub fn sweep_stale_follower_prepared_markers(
    follower_db_path: &Path,
    store: &riffdb_storage_api::ChangelogHistoryStateV3,
    active_operations: &[ContractMigrationOperationId],
) -> Result<usize, StorageError> {
    let Some(parent) = follower_db_path.parent() else {
        return Ok(0);
    };
    let file_name = follower_db_path.file_name().map_or_else(
        || "db.redb".to_owned(),
        |name| name.to_string_lossy().into_owned(),
    );
    let prefix = format!(".{file_name}.online-prepared-");
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    let active: std::collections::BTreeMap<std::ffi::OsString, ContractMigrationOperationId> =
        active_operations
            .iter()
            .map(|operation| {
                (
                    follower_prepared_marker_path(follower_db_path, *operation)
                        .file_name()
                        .map(std::ffi::OsStr::to_os_string)
                        .unwrap_or_default(),
                    *operation,
                )
            })
            .collect();
    let mut orphaned = Vec::new();
    for (seen, entry) in entries.enumerate() {
        if seen >= MAX_MARKER_SWEEP_ENTRIES {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let entry = entry.map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let name = entry.file_name();
        let is_marker = name
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix) && name.ends_with("-v1"));
        if is_marker && !active.contains_key(&name) {
            // ADR-0380 decisions 14 and 16: when a follower is already at an
            // unheld `C`, its `0x68` sync row is `Cutover` (no longer `Prepare`),
            // so `active_operations` does not list it. Retain the marker whenever
            // it binds `store`'s exact cutover position so the restarted node
            // remains silent until it learns `C` is held or abandoned.
            let keep_unheld_cutover_marker =
                read_prepared_marker(&entry.path())?.is_some_and(|marker| {
                    store.lineage() == marker.lineage()
                        && store.tail() == marker.cutover().position()
                });
            if !keep_unheld_cutover_marker {
                orphaned.push(entry.path());
            }
        }
    }
    let mut removed = 0;
    for path in orphaned {
        remove_file_durably(&path)?;
        removed += 1;
    }
    for operation in active.values() {
        if discard_stale_follower_prepared_marker(follower_db_path, *operation, store)? {
            removed += 1;
        }
    }
    Ok(removed)
}

/// Reads the unique prepared marker beside `follower_db_path`, if any
/// (`ADR-0380` decisions 8, 9, 14, and 16). Fails closed if more than one
/// marker file exists or the directory exceeds `MAX_MARKER_SWEEP_ENTRIES`.
pub fn read_active_follower_prepared_marker(
    follower_db_path: &Path,
) -> Result<Option<OnlineMigrationPreparedMarkerV1>, StorageError> {
    let Some(parent) = follower_db_path.parent() else {
        return Ok(None);
    };
    let file_name = follower_db_path.file_name().map_or_else(
        || "db.redb".to_owned(),
        |name| name.to_string_lossy().into_owned(),
    );
    let prefix = format!(".{file_name}.online-prepared-");
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    let mut found: Option<OnlineMigrationPreparedMarkerV1> = None;
    for (seen, entry) in entries.enumerate() {
        if seen >= MAX_MARKER_SWEEP_ENTRIES {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let entry = entry.map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let name = entry.file_name();
        let is_marker = name
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix) && name.ends_with("-v1"));
        if !is_marker {
            continue;
        }
        if found.is_some() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let marker = read_prepared_marker(&entry.path())?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let expected_name = follower_prepared_marker_path(follower_db_path, marker.operation_id());
        if expected_name.file_name() != Some(name.as_os_str()) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        found = Some(marker);
    }
    Ok(found)
}

/// Reads the durable history roots of a closed store at `path` without opening
/// it for writing; `None` when the file is absent.
pub fn read_closed_store_history(
    path: &Path,
) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
    closed_store_history(path)
}

/// Durably writes an `RDBOMPV1` prepared marker beside `db_path` (temp file
/// fsynced, atomically renamed, and parent directory fsynced).
pub fn write_follower_prepared_marker_durably(
    db_path: &Path,
    marker: &OnlineMigrationPreparedMarkerV1,
) -> Result<(), StorageError> {
    let encoded = marker
        .encode_canonical()
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let path = follower_prepared_marker_path(db_path, marker.operation_id());
    write_file_durably(&path, &encoded)
}

/// Refuses to rename a follower stage over its store unless the store is
/// still exactly at the prepared marker's `P` and the stage holds its `C`
/// (`ADR-0380` decisions 8 and 10). Without a marker there is nothing to
/// check here: the stage was cut over by a `C` frame.
pub(crate) fn check_follower_store_at_marker_before_rename(
    follower_db_path: &Path,
    stage_path: &Path,
    operation_id: ContractMigrationOperationId,
    verified_store: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
) -> Result<(), StorageError> {
    let Some(marker) = read_follower_prepared_marker(follower_db_path, operation_id)? else {
        return Ok(());
    };
    let store = match verified_store {
        Some(store) => store,
        None => closed_store_history(follower_db_path)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?,
    };
    let stage = closed_store_history(stage_path)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if store.lineage() != marker.lineage()
        || store.tail() != marker.cutover().predecessor()
        || stage.tail() != marker.cutover().position()
    {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    Ok(())
}

/// Reads the durable history roots of the closed store at `path` without
/// opening it as a store; `None` when there is no file.
fn closed_store_history(
    path: &Path,
) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
    use redb::ReadableDatabase as _;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => {}
        Ok(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let database = open_closed_read_only(path)?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    crate::changelog_v3_roots::read_checkpoint_roots(&read)?
        .map(Some)
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))
}

/// Opens a closed store read-only, letting the engine finish an interrupted
/// commit's repair first when it asks for one.
fn open_closed_read_only(path: &Path) -> Result<redb::ReadOnlyDatabase, StorageError> {
    match redb::ReadOnlyDatabase::open(path) {
        Ok(database) => Ok(database),
        Err(redb::DatabaseError::RepairAborted) => {
            drop(redb::Database::open(path).map_err(crate::error::database_error)?);
            redb::ReadOnlyDatabase::open(path).map_err(crate::error::database_error)
        }
        Err(error) => Err(crate::error::database_error(error)),
    }
}

fn read_prepared_marker(
    path: &Path,
) -> Result<Option<OnlineMigrationPreparedMarkerV1>, StorageError> {
    let Some(bytes) = read_bounded_regular_file(path, MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES)?
    else {
        return Ok(None);
    };
    OnlineMigrationPreparedMarkerV1::decode_canonical(&bytes)
        .map(Some)
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))
}

/// Reads a proposal sidecar written whole by [`write_file_durably`].
pub(crate) fn read_proposal_sidecar(
    path: &Path,
) -> Result<Option<OnlineMigrationProposalSidecarV1>, StorageError> {
    Ok(read_proposal_sidecar_recovering(path)?.map(|decoded| decoded.sidecar))
}

/// Reads a proposal sidecar as appends leave it, with the length of its
/// whole frames and whether a torn final append was dropped.
pub(crate) fn read_proposal_sidecar_recovering(
    path: &Path,
) -> Result<Option<DecodedProposalSidecarV1>, StorageError> {
    let Some(bytes) = read_bounded_regular_file(path, MAX_PROPOSAL_SIDECAR_BYTES)? else {
        return Ok(None);
    };
    OnlineMigrationProposalSidecarV1::decode_recovering(&bytes)
        .map(Some)
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))
}

/// An open proposal sidecar that write-ahead audit intents are appended to
/// (`ADR-0380` decision 6).
///
/// Opening it recovers the file: a torn final append, which was never
/// synced and so never answered, is cut off by truncating the file to the
/// length of its whole frames and syncing it, before any new frame is
/// written. Each append writes one frame and syncs it. A failed write poisons
/// the log, because the file may now end in a torn frame; the next open
/// recovers it again.
pub struct RedbProposalAuditLog {
    path: PathBuf,
    sidecar: OnlineMigrationProposalSidecarV1,
    length: u64,
    poisoned: bool,
}

impl RedbProposalAuditLog {
    /// Opens and recovers the sidecar at `path`.
    pub(crate) fn open(path: &Path) -> Result<Self, StorageError> {
        let decoded = read_proposal_sidecar_recovering(path)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let length = u64::try_from(decoded.valid_len)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let on_disk = file
            .metadata()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            .len();
        if on_disk < length {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        if decoded.torn_tail || on_disk != length {
            file.set_len(length)
                .and_then(|()| file.sync_all())
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
        Ok(Self {
            path: path.to_path_buf(),
            sidecar: decoded.sidecar,
            length,
            poisoned: false,
        })
    }

    /// Borrows the sidecar through its last whole intent.
    #[must_use]
    pub const fn sidecar(&self) -> &OnlineMigrationProposalSidecarV1 {
        &self.sidecar
    }

    /// Appends `intent` as one frame and syncs it, returning its 1-based
    /// position. A full log or a repeated identity is refused unchanged. The
    /// intent joins the in-memory sidecar in place, so an append costs its
    /// own frame and not a copy of the log; a failed write poisons the log,
    /// which then refuses every append and is recovered by the next open.
    pub fn append(
        &mut self,
        intent: riffdb_storage_api::ProposalAuditIntentV1,
    ) -> Result<std::num::NonZeroU64, StorageError> {
        use std::io::{Seek as _, SeekFrom};
        if self.poisoned {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let frame = self
            .sidecar
            .push_intent(intent)
            .map_err(|error| match error {
                riffdb_storage_api::StorageValueError::LimitExceeded
                | riffdb_storage_api::StorageValueError::SizeOverflow => {
                    storage_error(StorageErrorKind::LimitExceeded)
                }
                _ => storage_error(StorageErrorKind::InvariantViolation),
            })?;
        let Ok(frame_len) = u64::try_from(frame.len()) else {
            self.poisoned = true;
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        };
        // The intent is in the in-memory sidecar from here; only a synced
        // frame lets it stay there usefully.
        let written = (|| -> std::io::Result<()> {
            let mut file = std::fs::OpenOptions::new().write(true).open(&self.path)?;
            if file.metadata()?.len() != self.length {
                return Err(std::io::Error::other("sidecar length moved"));
            }
            let _ = file.seek(SeekFrom::Start(self.length))?;
            file.write_all(&frame)?;
            file.sync_data()
        })();
        if written.is_err() {
            self.poisoned = true;
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        self.length = self.length.saturating_add(frame_len);
        u64::try_from(self.sidecar.intents().len())
            .ok()
            .and_then(std::num::NonZeroU64::new)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }
}

/// Where a closed source stage stands relative to its proposal's `P` and
/// `C`, read without opening it as a stage (`ADR-0380` decision 16).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OnlineSourceStageStanding {
    /// No stage file: it has been renamed over the database.
    Absent,
    /// The stage is exactly at `P` and still holds its ready journal row.
    AtPredecessor,
    /// The stage holds `C` and no journal row.
    AtCutover,
}

/// Reads where the closed source stage at `stage_path` stands for the
/// composed `cutover` of `operation_id`. Anything other than `P` with the
/// journal row or `C` without it is refused as corrupt.
pub fn online_source_stage_standing(
    stage_path: &Path,
    operation_id: ContractMigrationOperationId,
    cutover: &ComposedCutoverV1,
) -> Result<OnlineSourceStageStanding, StorageError> {
    use redb::ReadableDatabase as _;
    match std::fs::symlink_metadata(stage_path) {
        Ok(metadata) if metadata.file_type().is_file() => {}
        Ok(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(OnlineSourceStageStanding::Absent);
        }
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let database = open_closed_read_only(stage_path)?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let tail = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?
        .tail();
    let has_row = match read.open_table(CONTRACT_MIGRATION_JOURNAL) {
        Ok(table) => {
            let key = encode_contract_migration_journal_v2_key(operation_id);
            table
                .get(key.as_slice())
                .map_err(crate::error::precommit_storage_error)?
                .is_some()
        }
        Err(redb::TableError::TableDoesNotExist(_)) => false,
        Err(error) => return Err(crate::error::table_error(error)),
    };
    match (tail, has_row) {
        (tail, true) if tail == cutover.predecessor() => {
            Ok(OnlineSourceStageStanding::AtPredecessor)
        }
        (tail, false) if tail == cutover.position() => Ok(OnlineSourceStageStanding::AtCutover),
        _ => Err(storage_error(StorageErrorKind::CorruptData)),
    }
}

/// Where a closed follower stage stands relative to its prepared marker's `P`
/// and `C`, read without opening a stage holding `C` as a stage (`ADR-0380`
/// decision 16).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OnlineFollowerStageStanding {
    /// No stage file: either never created or already renamed over the store.
    Absent,
    /// The stage is at `P` on the marker's lineage and still holds its journal row.
    AtPredecessor,
    /// The stage holds `C` on the marker's lineage and no journal row.
    AtCutover,
}

/// Reads where the closed follower stage for `marker` stands beside
/// `follower_db_path` without opening it as a stage (`ADR-0380` decision 16).
pub fn online_follower_stage_standing(
    follower_db_path: &Path,
    marker: &OnlineMigrationPreparedMarkerV1,
) -> Result<OnlineFollowerStageStanding, StorageError> {
    use redb::ReadableDatabase as _;
    let stage_path = super::delta_stage::follower_online_migration_stage_path(
        follower_db_path,
        marker.operation_id(),
    );
    match std::fs::symlink_metadata(&stage_path) {
        Ok(metadata) if metadata.file_type().is_file() => {}
        Ok(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(OnlineFollowerStageStanding::Absent);
        }
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let database = open_closed_read_only(&stage_path)?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if history.lineage() != marker.lineage() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let has_row = match read.open_table(CONTRACT_MIGRATION_JOURNAL) {
        Ok(table) => {
            let key = encode_contract_migration_journal_v2_key(marker.operation_id());
            table
                .get(key.as_slice())
                .map_err(crate::error::precommit_storage_error)?
                .is_some()
        }
        Err(redb::TableError::TableDoesNotExist(_)) => false,
        Err(error) => return Err(crate::error::table_error(error)),
    };
    match (history.tail(), has_row) {
        (tail, true) if tail == marker.cutover().predecessor() => {
            Ok(OnlineFollowerStageStanding::AtPredecessor)
        }
        (tail, false) if tail == marker.cutover().position() => {
            Ok(OnlineFollowerStageStanding::AtCutover)
        }
        _ => Err(storage_error(StorageErrorKind::CorruptData)),
    }
}

fn read_bounded_regular_file(path: &Path, max: usize) -> Result<Option<Vec<u8>>, StorageError> {
    use std::io::Read as _;
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    if !metadata.file_type().is_file() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let limit = u64::try_from(max).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    if metadata.len() > limit {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let file =
        std::fs::File::open(path).map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    if bytes.len() > max {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(Some(bytes))
}

/// Publishes `bytes` at `path` atomically and durably: a fresh temporary
/// file is written and synced, renamed over `path`, and the directory synced.
pub(crate) fn write_file_durably(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    match std::fs::remove_file(&temporary) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let written = (|| -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    crate::backup::sync_parent(path)
}

/// Removes `path` if present and syncs its directory.
pub(crate) fn remove_file_durably(path: &Path) -> Result<(), StorageError> {
    match std::fs::remove_file(path) {
        Ok(()) => crate::backup::sync_parent(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
    }
}
