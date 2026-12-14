//! Online catch-up contract migration snapshot, stage, pause/resume, and
//! crash-reconciliation controller (`ADR-0352`, `MIG-007`, `MIG-020`, `MIG-021`).

use riffdb_storage_api::{
    BackupBuildMetadataV1, CatalogRepository, ChangelogHistoryPointV3, ComposedCutoverV1,
    ContractMigrationReceiptFailureV1, MigrationCutover, OnlineContractMigrationReceiptV1,
    OnlineMigrationPhaseV1, OnlineMigrationProposalSidecarV1, OnlineMigrationWithdrawalReasonV1,
    ProposalAuditIntentV1, ServiceAuditAppendResult, StorageError, StorageErrorKind,
};
use riffdb_types::ContractMigrationOperationId;

use crate::error::storage_error;
use crate::maintenance::{DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES, RedbMaintenanceStorage};
use crate::migration_stage::RedbContractMigrationStage;
use crate::migration_stage::cutover_stage::{
    CutoverEdge, OnlineSourceStageStanding, RedbProposalAuditLog, cutover_edge,
    online_source_stage_standing, read_proposal_sidecar, remove_file_durably, write_file_durably,
};
use crate::shared_ports::RedbSharedPorts;
use crate::store::{RedbCommitProfile, RedbStore};

/// What start-up did with an `Activating` cutover before the predecessor
/// store could be opened (`ADR-0380` decision 16).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActivatingCutoverResolution {
    /// No active receipt is `Activating`.
    NotActivating,
    /// The successor is in place over the database; open it.
    Published,
    /// The stage is at `P` and this node may not commit `C` itself: it must
    /// not open the database as a source or serve until `C` arrives.
    AwaitingDesignee,
}

/// What settling an open contract cutover before a voter configuration
/// change found (`ADR-0387` annex 4.10).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipCutoverSettlement {
    /// No cutover attempt is open.
    Settled,
    /// A `Proposed` attempt was withdrawn with reason `MembershipChange`.
    Withdrawn,
    /// An `Activating` attempt is open: its cutover is on the primary's
    /// history and must be quorum-acknowledged before the change appends.
    Activating,
}

/// Storage-level coordinator driving online `Snapshotting`, crash-resumable
/// `Backfilling` / `Paused` custody, and fail-closed stage cleanup (`ADR-0352`).
pub struct RedbOnlineMigrationController;

impl RedbOnlineMigrationController {
    /// Accepts (or crash-resumes) an online contract migration in `Snapshotting`,
    /// pins `ReplicationSourceHoldIdV1` at `anchor_seq`, creates the immutable
    /// `pre-migration-<operation-id>` backup and sibling `.stage` with default
    /// `256 KiB` I/O pacing and `0ms` live `v1` drain, and transitions the
    /// durable receipt to `Backfilling` (`MIG-021`).
    pub fn accept_and_snapshot(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        initial_receipt: &OnlineContractMigrationReceiptV1,
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
        build: &BackupBuildMetadataV1,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        Self::accept_and_snapshot_with_pacing(
            maintenance,
            shared_ports,
            initial_receipt,
            candidate_bundle,
            migration_bundle,
            build,
            DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
            |_, _| Ok(()),
        )
    }

    /// Accepts (or crash-resumes) an online contract migration with an explicit
    /// stage-copy chunk size and deterministic per-chunk hook.
    #[expect(
        clippy::too_many_arguments,
        reason = "snapshot staging binds maintenance custody, live ports, artifacts, build metadata, and deterministic pacing hooks"
    )]
    pub fn accept_and_snapshot_with_pacing<F>(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        initial_receipt: &OnlineContractMigrationReceiptV1,
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
        build: &BackupBuildMetadataV1,
        chunk_bytes: usize,
        on_chunk: F,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError>
    where
        F: FnMut(u64, u64) -> Result<(), StorageError>,
    {
        if maintenance
            .read_online_contract_migration_receipt(initial_receipt.operation_id())?
            .is_none()
        {
            maintenance.accept_online_contract_migration(
                initial_receipt,
                candidate_bundle,
                migration_bundle,
            )?;
        }
        Self::finish_snapshotting_with_pacing(
            maintenance,
            shared_ports,
            initial_receipt.operation_id(),
            build,
            chunk_bytes,
            on_chunk,
        )
    }

    /// Finishes an in-progress `Snapshotting` receipt after acceptance or after
    /// a `SIGKILL` crash mid-snapshot (`MIG-021`).
    pub fn finish_snapshotting_with_pacing<F>(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
        build: &BackupBuildMetadataV1,
        chunk_bytes: usize,
        on_chunk: F,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError>
    where
        F: FnMut(u64, u64) -> Result<(), StorageError>,
    {
        let mut receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if receipt.current_phase() != OnlineMigrationPhaseV1::Snapshotting {
            return Ok(receipt);
        }
        let (candidate_bundle, migration_bundle) =
            maintenance.read_online_contract_migration_artifacts(operation_id)?;
        shared_ports.emit_online_migration_prepare_v3(
            receipt.database_id(),
            operation_id,
            receipt.input_hash(),
            receipt.artifacts(),
            &candidate_bundle,
            &migration_bundle,
        )?;
        let (backup_name, _, identity, history) = maintenance
            .snapshot_online_contract_migration_backup(shared_ports, operation_id, build)?;
        if receipt.backup_manifest().is_none() {
            let updated = receipt
                .clone()
                .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
                .and_then(|r| r.with_backup(backup_name, identity))
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            maintenance.replace_online_contract_migration_receipt(&updated, &receipt)?;
            receipt = updated;
        }
        let (_, stage_identity) = maintenance.materialize_online_contract_migration_stage_paced(
            operation_id,
            chunk_bytes,
            on_chunk,
        )?;
        let backfilling = receipt
            .clone()
            .begin_backfilling(stage_identity)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&backfilling, &receipt)?;
        Ok(backfilling)
    }

    /// Reconciles any active online contract migration after `v1` opens
    /// immediately on startup (`MIG-021`), restoring the pinned V3 source hold
    /// for `Backfilling` / `Paused` / `CatchingUp` or completing interrupted
    /// `Snapshotting` without draining `v1`.
    pub fn reconcile_after_reopen(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        build: &BackupBuildMetadataV1,
    ) -> Result<Option<OnlineContractMigrationReceiptV1>, StorageError> {
        // A database that refuses the write, such as a fenced primary, keeps
        // the row and still starts; the next start-up tries again.
        let _ = Self::abort_unowned_prepares(maintenance, shared_ports);
        let Some(receipt) = maintenance.active_online_contract_migration_receipt()? else {
            return Ok(None);
        };
        let operation_id = receipt.operation_id();
        match receipt.current_phase() {
            OnlineMigrationPhaseV1::Snapshotting => {
                match Self::finish_snapshotting_with_pacing(
                    maintenance,
                    shared_ports,
                    operation_id,
                    build,
                    DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
                    |_, _| Ok(()),
                ) {
                    Ok(resumed) => Ok(Some(resumed)),
                    Err(error) if error.kind() == StorageErrorKind::HistoryPruned => {
                        let failed = Self::fail_closed(
                            maintenance,
                            shared_ports,
                            operation_id,
                            ContractMigrationReceiptFailureV1::StageCorrupt,
                            Some("RDB_MIG_HISTORY_PRUNED"),
                        )?;
                        Ok(Some(failed))
                    }
                    Err(error) => Err(error),
                }
            }
            OnlineMigrationPhaseV1::Backfilling
            | OnlineMigrationPhaseV1::Paused
            | OnlineMigrationPhaseV1::CatchingUp => {
                // A withdrawal whose intents did not commit before the
                // process stopped, or before a refusal, left them in the
                // sidecar: they commit now, once each by identity. A store
                // that refuses the write keeps them, and the next proposal
                // refuses to start over them (`ADR-0380` decision 6).
                match Self::commit_proposal_audit_intents_on_store(
                    maintenance,
                    shared_ports,
                    operation_id,
                ) {
                    Ok(_) => {}
                    Err(error) if error.kind() == StorageErrorKind::Unavailable => {}
                    Err(error) => return Err(error),
                }
                if receipt.current_phase() == OnlineMigrationPhaseV1::Paused
                    && receipt.backup_name().is_none()
                {
                    return Ok(Some(receipt));
                }
                let Some(backup_name) = receipt.backup_name() else {
                    let failed = Self::fail_closed(
                        maintenance,
                        shared_ports,
                        operation_id,
                        ContractMigrationReceiptFailureV1::StageCorrupt,
                        None,
                    )?;
                    return Ok(Some(failed));
                };
                let Some(anchor_point) = receipt.anchor_v3_point() else {
                    let failed = Self::fail_closed(
                        maintenance,
                        shared_ports,
                        operation_id,
                        ContractMigrationReceiptFailureV1::StageCorrupt,
                        None,
                    )?;
                    return Ok(Some(failed));
                };
                let backup_dir = maintenance.named_backup_directory(backup_name);
                let history = crate::backup::read_backup_v3_history(&backup_dir)?;
                let app_frontier = receipt
                    .backup_manifest()
                    .and_then(|manifest| manifest.included_application_frontier());
                if let Err(cursor_err) = shared_ports.restore_online_migration_source_hold_v3(
                    receipt.source_hold_id(),
                    history.lineage(),
                    anchor_point,
                    app_frontier,
                ) {
                    if let riffdb_storage_api::ChangelogCursorErrorV3::Storage(inner) = cursor_err
                        && inner.kind() != StorageErrorKind::HistoryPruned
                    {
                        return Err(inner);
                    }
                    let failed = Self::fail_closed(
                        maintenance,
                        shared_ports,
                        operation_id,
                        ContractMigrationReceiptFailureV1::StageCorrupt,
                        Some("RDB_MIG_HISTORY_PRUNED"),
                    )?;
                    return Ok(Some(failed));
                }
                let (_, _) = maintenance.materialize_online_contract_migration_stage_paced(
                    operation_id,
                    DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
                    |_, _| Ok(()),
                )?;
                Ok(Some(receipt))
            }
            OnlineMigrationPhaseV1::CuttingOver => {
                let active_pointer = shared_ports.read_active_catalog()?;
                if active_pointer
                    .is_some_and(|active| active.bundle_hash() == receipt.artifacts().candidate())
                {
                    let edge = shared_ports
                        .read_contract_migration_edge(receipt.artifacts().parent())?
                        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                    let _ = shared_ports
                        .release_online_migration_source_hold_v3(&receipt.source_hold_id());
                    maintenance.discard_online_contract_migration_stage(operation_id)?;
                    let completed = receipt
                        .clone()
                        .mark_complete(edge.retirement().administration_sequence())
                        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                    maintenance.replace_online_contract_migration_receipt(&completed, &receipt)?;
                    Ok(Some(completed))
                } else {
                    let failed = Self::fail_closed(
                        maintenance,
                        shared_ports,
                        operation_id,
                        ContractMigrationReceiptFailureV1::PublicationUncertain,
                        None,
                    )?;
                    Ok(Some(failed))
                }
            }
            OnlineMigrationPhaseV1::Complete
            | OnlineMigrationPhaseV1::FailedClosed
            | OnlineMigrationPhaseV1::Aborted => Ok(Some(receipt)),
            // ADR-0380 decision 16: the predecessor opened as usual, and its
            // activation committed a transaction after P, which ended the
            // attempt. The withdrawal is committed now, with the stage kept;
            // a database that refuses the write keeps the receipt Proposed
            // and tries again at its next start.
            // The intents admitted during the attempt commit right after the
            // withdrawal, exactly once by identity.
            OnlineMigrationPhaseV1::Proposed => match Self::withdraw_cutover(
                maintenance,
                shared_ports,
                operation_id,
                OnlineMigrationWithdrawalReasonV1::Restart,
            ) {
                Ok(withdrawn) => {
                    let _ = Self::commit_proposal_audit_intents_on_store(
                        maintenance,
                        shared_ports,
                        operation_id,
                    )?;
                    Ok(Some(withdrawn))
                }
                Err(error) if error.kind() == StorageErrorKind::Unavailable => Ok(Some(receipt)),
                Err(error) => Err(error),
            },
            // Start-up resolved the cutover before the store opened
            // (`resolve_activating_cutover_before_source_open`), so the
            // database is the successor. Its intents commit before the
            // receipt completes; with none left it completes here.
            OnlineMigrationPhaseV1::Activating => {
                // A successor opened without its locator index (a promoted
                // primary's restored-source open builds it in the background)
                // cannot read its catalog yet; the receipt stays Activating
                // and the caller tries again once the index is built.
                let active = match shared_ports.read_active_catalog() {
                    Ok(active) => active,
                    Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                        return Ok(Some(receipt));
                    }
                    Err(error) => return Err(error),
                };
                if !active
                    .is_some_and(|active| active.bundle_hash() == receipt.artifacts().candidate())
                {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                // Intents commit on the successor before the receipt
                // completes. A database that refuses the write keeps the
                // receipt Activating, and its next start drains them.
                match Self::commit_proposal_audit_intents_on_store(
                    maintenance,
                    shared_ports,
                    operation_id,
                ) {
                    Ok(_) => {}
                    Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                        return Ok(Some(receipt));
                    }
                    Err(error) => return Err(error),
                }
                Self::complete_activated_cutover(maintenance, shared_ports, operation_id).map(Some)
            }
        }
    }

    /// Resolves an `Activating` cutover at start-up, before the predecessor
    /// store is opened as a source, which it must never be (`ADR-0380`
    /// decision 16).
    ///
    /// The source stage's standing decides: a stage at `P` with its journal
    /// row commits `C` from the sidecar and is renamed over the database,
    /// but only when `may_commit_held_cutover` (no control plane, or a vote
    /// read under the report lock that still maps to the proposing epoch);
    /// otherwise it stays at `P` and the node must not serve. A stage at `C`
    /// is renamed. No stage means the rename already happened.
    pub fn resolve_activating_cutover_before_source_open(
        maintenance: &RedbMaintenanceStorage,
        commit_profile: RedbCommitProfile,
        may_commit_held_cutover: bool,
    ) -> Result<ActivatingCutoverResolution, StorageError> {
        let Some(receipt) = maintenance.active_online_contract_migration_receipt()? else {
            return Ok(ActivatingCutoverResolution::NotActivating);
        };
        if receipt.current_phase() != OnlineMigrationPhaseV1::Activating {
            return Ok(ActivatingCutoverResolution::NotActivating);
        }
        let operation_id = receipt.operation_id();
        let sidecar = read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if Some(sidecar.attempt()) != receipt.proposal_attempt()
            || sidecar.operation_id() != operation_id
            || sidecar.database_id() != receipt.database_id()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let stage_path = maintenance.online_contract_migration_stage_path(operation_id)?;
        match online_source_stage_standing(&stage_path, operation_id, sidecar.cutover())? {
            OnlineSourceStageStanding::Absent => return Ok(ActivatingCutoverResolution::Published),
            OnlineSourceStageStanding::AtPredecessor => {
                if !may_commit_held_cutover {
                    return Ok(ActivatingCutoverResolution::AwaitingDesignee);
                }
                let stage = Self::open_stage(maintenance, operation_id, commit_profile)?;
                let required = stage
                    .durable_online_journal()?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?
                    .required_projections()
                    .to_vec();
                let _ =
                    Self::commit_activated_cutover(maintenance, &stage, operation_id, &required)?;
                drop(stage);
            }
            OnlineSourceStageStanding::AtCutover => {}
        }
        maintenance.publish_online_contract_migration_stage(operation_id)?;
        Ok(ActivatingCutoverResolution::Published)
    }

    /// Completes an `Activating` cutover once the successor is open and its
    /// audit intents have committed: the source hold is released, the stage
    /// files and the drained sidecar are gone, and only then is the receipt
    /// `Complete` (`ADR-0380` decision 10). A `Complete` receipt therefore
    /// never sits beside a sidecar; a crash before it leaves `Activating`
    /// with nothing left to drain, and the next start completes it.
    pub fn complete_activated_cutover(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if receipt.current_phase() != OnlineMigrationPhaseV1::Activating {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let active = shared_ports.read_active_catalog()?;
        if !active.is_some_and(|active| active.bundle_hash() == receipt.artifacts().candidate()) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let edge = shared_ports
            .read_contract_migration_edge(receipt.artifacts().parent())?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let _ = shared_ports.release_online_migration_source_hold_v3(&receipt.source_hold_id());
        maintenance.discard_online_contract_migration_stage(operation_id)?;
        remove_file_durably(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?;
        let completed = receipt
            .clone()
            .mark_complete(edge.retirement().administration_sequence())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&completed, &receipt)?;
        Ok(completed)
    }

    /// Opens the proposal sidecar of a `Proposed` or `Activating` receipt to
    /// append write-ahead audit intents (`ADR-0380` decision 6). Opening
    /// truncates a torn final append, so no new frame follows torn bytes.
    pub fn open_proposal_audit_log(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) -> Result<RedbProposalAuditLog, StorageError> {
        let receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Proposed | OnlineMigrationPhaseV1::Activating
        ) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let log = RedbProposalAuditLog::open(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?;
        if Some(log.sidecar().attempt()) != receipt.proposal_attempt()
            || log.sidecar().operation_id() != operation_id
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(log)
    }

    /// The audit intents the operation's sidecar holds, in commit order;
    /// empty when there is no sidecar.
    pub fn proposal_audit_intents(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Vec<ProposalAuditIntentV1>, StorageError> {
        Ok(read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?
        .map(|sidecar| sidecar.intents().to_vec())
        .unwrap_or_default())
    }

    /// Commits the sidecar's audit intents through `repository`, in order and
    /// exactly once by identity (`ADR-0380` decision 6): an intent whose
    /// request already holds that phase appends nothing. Then, once the
    /// receipt has left the proposal, the sidecar is removed. A `Proposed`
    /// receipt keeps its intents; they commit after its withdrawal.
    pub fn commit_proposal_audit_intents(
        maintenance: &RedbMaintenanceStorage,
        repository: &mut crate::RedbOperationalPorts,
        operation_id: ContractMigrationOperationId,
    ) -> Result<usize, StorageError> {
        let receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if receipt.current_phase() == OnlineMigrationPhaseV1::Proposed {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let intents = Self::proposal_audit_intents(maintenance, operation_id)?;
        let appended = commit_audit_intents_grouped(repository, &intents)?;
        if receipt.current_phase() != OnlineMigrationPhaseV1::Activating {
            remove_file_durably(
                &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
            )?;
        }
        Ok(appended)
    }

    /// Commits the sidecar's audit intents through `shared_ports`' own store
    /// (`commit_proposal_audit_intents`), outside the commit coordinator: they
    /// are the first transactions after the withdrawal or after `C`, before
    /// the coordinator admits anything (`ADR-0380` decision 6).
    pub fn commit_proposal_audit_intents_on_store(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
    ) -> Result<usize, StorageError> {
        let mut ports = shared_ports.operational();
        Self::commit_proposal_audit_intents(maintenance, &mut ports, operation_id)
    }

    /// Replaces every replicated `Prepare` that no local migration owns with
    /// an `Abort` on `Changelog V3`, and returns how many it replaced (`MIG-023`).
    ///
    /// A `Prepare` is owned while this database's receipt for its operation is
    /// in progress or complete. A database promoted from follower holds the
    /// previous primary's `Prepare` with no receipt, and a failed abort emission
    /// can leave one beside a terminal receipt. Nothing will ever finish such a
    /// row: it pins retention at its anchor and makes a later acceptance of the
    /// same operation keep the stale anchor. The `Abort` replicates like any
    /// other, so an attached follower discards its stage for the operation.
    pub fn abort_unowned_prepares(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
    ) -> Result<usize, StorageError> {
        let mut aborted = 0;
        for (database_id, operation_id) in prepare_sync_rows(shared_ports)? {
            let owned = maintenance
                .read_online_contract_migration_receipt(operation_id)?
                .is_some_and(|receipt| {
                    !matches!(
                        receipt.current_phase(),
                        OnlineMigrationPhaseV1::FailedClosed | OnlineMigrationPhaseV1::Aborted
                    )
                });
            if owned {
                continue;
            }
            // No local failure classifies an attempt this database never ran.
            shared_ports.emit_online_migration_abort_v3(database_id, operation_id, None)?;
            aborted += 1;
        }
        Ok(aborted)
    }

    /// Opens or resumes the sibling online `RedbContractMigrationStage` for an
    /// active `Backfilling`, `CatchingUp`, or `CuttingOver` receipt (`MIG-021`).
    pub fn open_stage(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
        commit_profile: RedbCommitProfile,
    ) -> Result<RedbContractMigrationStage, StorageError> {
        let receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Backfilling
                | OnlineMigrationPhaseV1::CatchingUp
                | OnlineMigrationPhaseV1::CuttingOver
                | OnlineMigrationPhaseV1::Proposed
                | OnlineMigrationPhaseV1::Activating
        ) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let stage_path = maintenance.online_contract_migration_stage_path(operation_id)?;
        let store = RedbStore::open_with_commit_profile(&stage_path, commit_profile)?;
        RedbContractMigrationStage::open_online(store, &receipt)
    }

    /// Proposes the next cutover attempt (`ADR-0380` decision 7): composes
    /// `C` on the ready source stage, which stays unchanged, durably writes
    /// the proposal sidecar with the attempt, `P` and `C`, and then makes the
    /// receipt `Proposed`. A sidecar left by an earlier attempt, or by this
    /// attempt when a crash came before its receipt was written, is replaced
    /// only when it holds no audit intent; intents must commit first.
    pub fn propose_cutover(
        maintenance: &RedbMaintenanceStorage,
        stage: &RedbContractMigrationStage,
        operation_id: ContractMigrationOperationId,
        cutover: &MigrationCutover,
    ) -> Result<(OnlineContractMigrationReceiptV1, ComposedCutoverV1), StorageError> {
        Self::propose_cutover_in_time(maintenance, stage, operation_id, cutover, || true)?
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// As [`Self::propose_cutover`], with `in_time` asked once `C` is
    /// composed and before the sidecar or the receipt is written: a refusal
    /// returns `None` with nothing written, so an attempt whose hold deadline
    /// passed during compose ends before `Proposed` (`ADR-0380` Amendment 3
    /// items 1 and 3).
    pub fn propose_cutover_in_time(
        maintenance: &RedbMaintenanceStorage,
        stage: &RedbContractMigrationStage,
        operation_id: ContractMigrationOperationId,
        cutover: &MigrationCutover,
        in_time: impl FnOnce() -> bool,
    ) -> Result<Option<(OnlineContractMigrationReceiptV1, ComposedCutoverV1)>, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        Self::require_receipt_stage(maintenance, stage, operation_id, &current)?;
        let proposed = current
            .clone()
            .propose()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let attempt = proposed
            .proposal_attempt()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let sidecar_path =
            maintenance.online_contract_migration_proposal_sidecar_path(operation_id);
        if let Some(previous) = read_proposal_sidecar(&sidecar_path)?
            && (previous.attempt() > attempt || !previous.intents().is_empty())
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let composed = stage
            .compose_cutover(cutover)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if !in_time() {
            return Ok(None);
        }
        let sidecar = OnlineMigrationProposalSidecarV1::new(
            current.database_id(),
            operation_id,
            attempt,
            composed.clone(),
        )
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let encoded = sidecar
            .encode_canonical()
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        write_file_durably(&sidecar_path, &encoded)?;
        cutover_edge(CutoverEdge::SidecarDurable);
        maintenance.replace_online_contract_migration_receipt(&proposed, &current)?;
        cutover_edge(CutoverEdge::ReceiptProposed);
        Ok(Some((proposed, composed)))
    }

    /// Durably moves a `Proposed` receipt to `Activating` once its caller
    /// knows `Held(C)` (`ADR-0380` decision 10). The sidecar must hold the
    /// same attempt.
    pub fn activate_cutover(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let sidecar = read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if Some(sidecar.attempt()) != current.proposal_attempt()
            || sidecar.operation_id() != operation_id
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let activating = current
            .clone()
            .activate()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&activating, &current)?;
        cutover_edge(CutoverEdge::ReceiptActivating);
        Ok(activating)
    }

    /// Commits the held `C` on the source stage (`ADR-0380` decision 10).
    /// The receipt must durably be `Activating`, and `C` is the one its
    /// sidecar holds for that attempt, so no caller can commit a composed
    /// cutover that was not held.
    pub fn commit_activated_cutover(
        maintenance: &RedbMaintenanceStorage,
        stage: &RedbContractMigrationStage,
        operation_id: ContractMigrationOperationId,
        required_projections: &[riffdb_types::ProjectionId],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if current.current_phase() != OnlineMigrationPhaseV1::Activating {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Self::require_receipt_stage(maintenance, stage, operation_id, &current)?;
        let sidecar = read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if Some(sidecar.attempt()) != current.proposal_attempt()
            || sidecar.operation_id() != operation_id
            || sidecar.database_id() != current.database_id()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        stage
            .commit_composed_source_cutover(required_projections, sidecar.cutover())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// Reads the active `Proposed` or `Activating` receipt alongside its
    /// validated proposal sidecar, if any (`ADR-0380` decisions 8, 9, and 14).
    pub fn read_proposed_or_activating_cutover(
        maintenance: &RedbMaintenanceStorage,
    ) -> Result<
        Option<(
            OnlineContractMigrationReceiptV1,
            OnlineMigrationProposalSidecarV1,
        )>,
        StorageError,
    > {
        let Some(receipt) = maintenance.active_online_contract_migration_receipt()? else {
            return Ok(None);
        };
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Proposed | OnlineMigrationPhaseV1::Activating
        ) {
            return Ok(None);
        }
        let operation_id = receipt.operation_id();
        let Some(sidecar) = read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(operation_id),
        )?
        else {
            return Ok(None);
        };
        if Some(sidecar.attempt()) != receipt.proposal_attempt()
            || sidecar.operation_id() != operation_id
            || sidecar.database_id() != receipt.database_id()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(Some((receipt, sidecar)))
    }

    /// Commits a `Proposed` or `Activating` cutover from its proposal sidecar
    /// onto the source stage during a `Continue` re-designation drain
    /// (`ADR-0380` decisions 13 and 14). Transitions `Proposed` -> `Activating`
    /// durably before committing `C` so a crash before rename resolves cleanly.
    pub fn commit_proposed_cutover_for_redesignation(
        maintenance: &RedbMaintenanceStorage,
        stage: &RedbContractMigrationStage,
        operation_id: ContractMigrationOperationId,
        required_projections: &[riffdb_types::ProjectionId],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if current.current_phase() == OnlineMigrationPhaseV1::Proposed {
            let _ = Self::activate_cutover(maintenance, operation_id)?;
        }
        Self::commit_activated_cutover(maintenance, stage, operation_id, required_projections)
    }

    /// Returns `(predecessor P, cutover C)` from the active `Proposed` or
    /// `Activating` proposal sidecar, if present (`ADR-0380` decision 16:
    /// lets a deposed primary whose crash restart wrote control-only frames at
    /// `P + 1` prove its suffix past `P` is source-only when a prepared
    /// follower forked at `C = P + 1`).
    pub fn active_proposal_cutover_points(
        maintenance: &RedbMaintenanceStorage,
    ) -> Result<Option<(ChangelogHistoryPointV3, ChangelogHistoryPointV3)>, StorageError> {
        let Some(receipt) = maintenance.active_online_contract_migration_receipt()? else {
            return Ok(None);
        };
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Proposed | OnlineMigrationPhaseV1::Activating
        ) {
            return Ok(None);
        }
        let Some(sidecar) = read_proposal_sidecar(
            &maintenance.online_contract_migration_proposal_sidecar_path(receipt.operation_id()),
        )?
        else {
            return Ok(None);
        };
        if Some(sidecar.attempt()) != receipt.proposal_attempt()
            || sidecar.operation_id() != receipt.operation_id()
            || sidecar.database_id() != receipt.database_id()
        {
            return Ok(None);
        }
        Ok(Some((
            sidecar.cutover().predecessor(),
            sidecar.cutover().position(),
        )))
    }

    /// Returns the primary's latest quorum-held cutover for
    /// `PrimaryFenceSourceEvidenceV2` (`ADR-0380` decision 15): either an
    /// `Activating` receipt's composed cutover or the most recent `Complete`
    /// online migration's committed `ContractMigrationCutover` point.
    pub fn read_latest_held_cutover(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
    ) -> Result<Option<riffdb_storage_api::HeldCutoverV1>, StorageError> {
        if let Some(receipt) = maintenance.active_online_contract_migration_receipt()?
            && receipt.current_phase() == OnlineMigrationPhaseV1::Activating
            && let Some(sidecar) = read_proposal_sidecar(
                &maintenance
                    .online_contract_migration_proposal_sidecar_path(receipt.operation_id()),
            )?
            && Some(sidecar.attempt()) == receipt.proposal_attempt()
            && sidecar.operation_id() == receipt.operation_id()
            && sidecar.database_id() == receipt.database_id()
        {
            return Ok(Some(riffdb_storage_api::HeldCutoverV1::new(
                receipt.database_id(),
                receipt.operation_id(),
                sidecar.attempt(),
                sidecar.cutover().position(),
            )));
        }
        let receipts = maintenance.online_contract_migration_receipts()?;
        let latest_complete = receipts
            .into_iter()
            .filter(|receipt| {
                receipt.current_phase() == OnlineMigrationPhaseV1::Complete
                    && receipt.cutover_administration_sequence().is_some()
            })
            .max_by_key(|receipt| {
                (
                    receipt.cutover_administration_sequence(),
                    receipt.operation_id(),
                )
            });
        let Some(receipt) = latest_complete else {
            return Ok(None);
        };
        let Some(admin_seq) = receipt.cutover_administration_sequence() else {
            return Ok(None);
        };
        let Some(point) = shared_ports.find_contract_migration_cutover_point(admin_seq)? else {
            return Ok(None);
        };
        let attempt = receipt
            .proposal_attempt()
            .unwrap_or(std::num::NonZeroU64::MIN);
        Ok(Some(riffdb_storage_api::HeldCutoverV1::new(
            receipt.database_id(),
            receipt.operation_id(),
            attempt,
            point,
        )))
    }

    /// Refuses a stage other than the source stage `operation_id`'s receipt
    /// staged at the operation's own stage path.
    fn require_receipt_stage(
        maintenance: &RedbMaintenanceStorage,
        stage: &RedbContractMigrationStage,
        operation_id: ContractMigrationOperationId,
        receipt: &OnlineContractMigrationReceiptV1,
    ) -> Result<(), StorageError> {
        let stage_path = maintenance.online_contract_migration_stage_path(operation_id)?;
        if receipt.operation_id() != operation_id
            || !stage.belongs_to_online_receipt(&stage_path, receipt)
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Ok(())
    }

    /// Withdraws a `Proposed` attempt (`ADR-0380` decision 12): the
    /// withdrawal sync row commits as the predecessor's next transaction,
    /// and only then does the receipt return to `CatchingUp` with the
    /// reason. The stage and the sidecar's intents are kept.
    pub fn withdraw_cutover(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
        reason: OnlineMigrationWithdrawalReasonV1,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let attempt = current
            .proposal_attempt()
            .filter(|_| current.current_phase() == OnlineMigrationPhaseV1::Proposed)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let withdrawn = current
            .clone()
            .withdraw(reason)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let _ = shared_ports.emit_online_migration_withdrawal_v3(operation_id, attempt)?;
        maintenance.replace_online_contract_migration_receipt(&withdrawn, &current)?;
        Ok(withdrawn)
    }

    /// Settles the open cutover attempt before a membership change appends a
    /// voter configuration (`ADR-0387` annex 4.10): withdraws a `Proposed`
    /// attempt with reason `MembershipChange`, exactly as
    /// [`Self::withdraw_cutover`] does, and reports an `Activating` one
    /// unchanged. The caller holds the online receipt lock.
    pub fn settle_for_membership_change(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
    ) -> Result<MembershipCutoverSettlement, StorageError> {
        let Some(active) = maintenance.active_online_contract_migration_receipt()? else {
            return Ok(MembershipCutoverSettlement::Settled);
        };
        match active.current_phase() {
            OnlineMigrationPhaseV1::Proposed => {
                let _ = Self::withdraw_cutover(
                    maintenance,
                    shared_ports,
                    active.operation_id(),
                    OnlineMigrationWithdrawalReasonV1::MembershipChange,
                )?;
                Ok(MembershipCutoverSettlement::Withdrawn)
            }
            OnlineMigrationPhaseV1::Activating => Ok(MembershipCutoverSettlement::Activating),
            _ => Ok(MembershipCutoverSettlement::Settled),
        }
    }

    /// Transitions an online migration receipt from `Backfilling` to
    /// `CatchingUp` or `CatchingUp` to `CuttingOver` (`ADR-0352`).
    pub fn transition_phase(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
        next_phase: OnlineMigrationPhaseV1,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let updated = current
            .clone()
            .transition_phase(next_phase)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&updated, &current)?;
        Ok(updated)
    }

    /// Pauses an active `Backfilling` or `CatchingUp` online migration while
    /// keeping the V3 source hold and sibling stage intact (`MIG-021`, `MIG-024`).
    pub fn pause(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        Self::transition_phase(maintenance, operation_id, OnlineMigrationPhaseV1::Paused)
    }

    /// Pauses a `CatchingUp` online migration after ten consecutive cutover
    /// attempts ended before activating, keeping the V3 source hold and the
    /// stage, with `reason` the last attempt's cause (`ADR-0380` Amendment 3
    /// item 6).
    pub fn pause_after_ended_attempts(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
        reason: OnlineMigrationWithdrawalReasonV1,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let paused = current
            .clone()
            .pause_after_ended_attempts(reason)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&paused, &current)?;
        Ok(paused)
    }

    /// Resumes a `Paused` online migration into `Backfilling` or `CatchingUp`
    /// based on the stage's durable `StoredContractMigrationJournalV2` (`MIG-021`, `MIG-024`).
    pub fn resume(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if current.current_phase() != OnlineMigrationPhaseV1::Paused {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let stage_path = maintenance.online_contract_migration_stage_path(operation_id)?;
        let target_phase = if current.backup_name().is_none()
            || current.stage_identity().is_none()
            || !stage_path.is_file()
        {
            OnlineMigrationPhaseV1::Snapshotting
        } else {
            let store =
                RedbStore::open_with_commit_profile(&stage_path, RedbCommitProfile::Standard)?;
            let stage = RedbContractMigrationStage::open_online(store, &current)?;
            match stage.durable_online_journal()? {
                Some(journal)
                    if journal.online_phase() == OnlineMigrationPhaseV1::CatchingUp
                        || journal.step()
                            == riffdb_storage_api::ContractMigrationJournalStepV1::ReadyForCutover =>
                {
                    OnlineMigrationPhaseV1::CatchingUp
                }
                _ => OnlineMigrationPhaseV1::Backfilling,
            }
        };
        let resumed = current
            .clone()
            .transition_phase(target_phase)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&resumed, &current)?;
        Ok(resumed)
    }

    /// Updates cumulative `checked_rows` and `changed_rows` telemetry on the
    /// external online migration receipt after a committed backfill batch (`MIG-024`).
    pub fn update_backfill_progress(
        maintenance: &RedbMaintenanceStorage,
        operation_id: ContractMigrationOperationId,
        checked_rows: u64,
        changed_rows: u64,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let updated = current
            .clone()
            .with_backfill_progress(checked_rows, changed_rows)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&updated, &current)?;
        Ok(updated)
    }

    /// Aborts an online migration at operator request, releasing the V3 hold
    /// and deleting the sibling stage while leaving `v1` untouched (`MIG-024`).
    ///
    /// The abort keeps the `pre-migration-<operation-id>` backup. When the
    /// operation published it but stopped before its receipt named it, the
    /// abort validates it and names it, so the aborted receipt never omits a
    /// backup the abort kept (ADR-0388 decision 4). A backup that fails
    /// validation refuses the abort before anything changes.
    pub fn abort(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let published = if current.backup_name().is_none() {
            maintenance.published_online_migration_backup(operation_id)?
        } else {
            None
        };
        let aborted = match published {
            Some((backup_name, identity)) => current
                .clone()
                .mark_aborted_keeping_published_backup(backup_name, identity),
            None => current.clone().mark_aborted(),
        }
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let _ =
            shared_ports.emit_online_migration_abort_v3(current.database_id(), operation_id, None);
        let _ = shared_ports.release_online_migration_source_hold_v3(&current.source_hold_id());
        maintenance.discard_online_contract_migration_stage(operation_id)?;
        maintenance.replace_online_contract_migration_receipt(&aborted, &current)?;
        Ok(aborted)
    }

    /// Transitions an online migration to `FailedClosed` on any base or delta
    /// constraint/transform violation, releasing the V3 hold and deleting the
    /// sibling stage with zero disruption to live `v1` (`MIG-020`, `MIG-022`).
    pub fn fail_closed(
        maintenance: &RedbMaintenanceStorage,
        shared_ports: &RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
        failure: ContractMigrationReceiptFailureV1,
        finding_code: Option<&str>,
    ) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
        let current = maintenance
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let _ = shared_ports.emit_online_migration_abort_v3(
            current.database_id(),
            operation_id,
            Some(failure),
        );
        let _ = shared_ports.release_online_migration_source_hold_v3(&current.source_hold_id());
        maintenance.discard_online_contract_migration_stage(operation_id)?;
        let failed = current
            .clone()
            .mark_failed_closed(failure, finding_code)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        maintenance.replace_online_contract_migration_receipt(&failed, &current)?;
        Ok(failed)
    }
}

/// Database and operation identity of every retained `Prepare` sync row.
fn prepare_sync_rows(
    shared_ports: &RedbSharedPorts,
) -> Result<Vec<(riffdb_types::DatabaseId, ContractMigrationOperationId)>, StorageError> {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    let read = shared_ports
        .shared_redb()
        .database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(error) => return Err(crate::error::table_error(error)),
    };
    let mut prepares = Vec::new();
    // One row per migration operation this database has ever staged.
    for entry in table
        .iter()
        .map_err(crate::error::precommit_storage_error)?
    {
        let (key, value) = entry.map_err(crate::error::precommit_storage_error)?;
        if !crate::keys::is_online_migration_sync_key(key.value()) {
            continue;
        }
        if let riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) =
            riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(value.value())
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
        {
            prepares.push((prepare.database_id(), prepare.operation_id()));
        }
    }
    Ok(prepares)
}

/// Reads the replicated lifecycle event a closed store retains for
/// `operation_id`, without opening the store as a source or a follower.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn read_online_migration_sync_event_fixture(
    database_path: &std::path::Path,
    operation_id: ContractMigrationOperationId,
) -> Result<Option<riffdb_storage_api::OnlineMigrationReplicationEventV1>, StorageError> {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    let database = redb::ReadOnlyDatabase::open(database_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(crate::error::table_error(error)),
    };
    let key = crate::keys::encode_online_migration_sync_key(operation_id);
    table
        .get(key.as_slice())
        .map_err(crate::error::precommit_storage_error)?
        .map(|row| {
            riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(row.value())
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))
        })
        .transpose()
}

/// Commits write-ahead audit intents in sidecar order, batched into
/// transactions of at most `MAX_GROUPED_WRITE_TRANSITIONS` (`ADR-0380`
/// decision 6). Within a batch each intent is judged against its request's
/// lifecycle as the intents before it leave it, so a stream's open and its
/// terminal may share a batch and the order is the sidecar's. One already
/// committed appends nothing. Returns how many were appended.
pub(crate) fn commit_audit_intents_grouped(
    ports: &mut crate::RedbOperationalPorts,
    intents: &[ProposalAuditIntentV1],
) -> Result<usize, StorageError> {
    let mut appended = 0;
    for batch in intents.chunks(riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS) {
        let batch = batch
            .iter()
            .map(|intent| intent.intent().clone())
            .collect::<Vec<_>>();
        appended += ports
            .append_service_audit_sequence(&batch)?
            .iter()
            .filter(|result| matches!(result, ServiceAuditAppendResult::Appended(_)))
            .count();
        cutover_edge(CutoverEdge::IntentBatchCommitted);
    }
    Ok(appended)
}

#[cfg(test)]
#[path = "online_migration_audit_drain_tests.rs"]
mod audit_drain_tests;
