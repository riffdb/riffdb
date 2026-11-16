//! Parallel online contract migration staging and atomic cutover swap on
//! attached V3 followers (`ADR-0352` Decision 2, `MIG-023`).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan, migration_finding_code};
use riffdb_commit::{
    MigrationBackfillStepOutcome, MigrationCoordinator, MigrationDeltaCatchUpApplier,
    MigrationDeltaCatchUpTracker,
};
use riffdb_contract_ir::MigrationBundleV1;
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogFrameBindingV3, ChangelogFrameV3, ChangelogHistoryPointV3,
    MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH, OnlineMigrationDeltaSliceV1,
    OnlineMigrationDeltaStagePort, OnlineMigrationPrepareV1, OnlineMigrationReplicationEventV1,
    StartupValidationInputs, StorageError, StorageErrorKind,
};
use riffdb_storage_redb::{
    RedbContractMigrationStage, RedbFollowerApplier, RedbFollowerStore, decode_delta_transaction,
    discard_follower_online_migration_stage, extract_online_migration_sync_events,
    publish_follower_online_migration_stage, snapshot_follower_for_online_migration,
};
use riffdb_types::ProjectionId;

use crate::projection_worker::MigrationProjectionBuilder;
use crate::startup::{RedbStartupError, open_redb_follower_startup_cancellable};

struct ActiveFollowerMigrationStage {
    prepare: OnlineMigrationPrepareV1,
    plan: ValidatedMigrationPlan,
    stage_path: PathBuf,
    anchor_point: ChangelogHistoryPointV3,
    required_projections: Vec<ProjectionId>,
}

/// Tracks at most one active parallel online contract migration stage on an
/// attached `FollowerReceiver` (`MIG-023`).
#[derive(Default)]
pub(crate) struct FollowerOnlineMigrationTracker {
    active: Option<ActiveFollowerMigrationStage>,
}

impl FollowerOnlineMigrationTracker {
    /// Applies one incoming `ChangelogFrameV3` to `applier`, staging, catching up,
    /// aborting, or atomically cutting over a parallel follower migration stage
    /// whenever `OnlineMigrationReplicationEventV1` records appear (`MIG-023`).
    ///
    /// Returns `(applier, covered_point, swapped_generation)`.
    pub(crate) fn apply_frame_with_parallel_migration(
        &mut self,
        mut applier: RedbFollowerApplier,
        bytes: &[u8],
        frame: &ChangelogFrameV3,
        startup_inputs: &StartupValidationInputs,
        cancellation: &Arc<AtomicBool>,
    ) -> Result<(RedbFollowerApplier, ChangelogHistoryPointV3, bool), StorageError> {
        let mut prepare_in_frame: Option<(usize, OnlineMigrationPrepareV1)> = None;
        let mut abort_in_frame: Option<(usize, riffdb_types::ContractMigrationOperationId)> = None;
        let mut cutover_in_frame: Option<(usize, riffdb_storage_api::ContractMigrationCutoverV1)> =
            None;

        for (idx, receipt) in frame.receipts().iter().enumerate() {
            for event in extract_online_migration_sync_events(receipt)? {
                match event {
                    OnlineMigrationReplicationEventV1::Prepare(prep) => {
                        prepare_in_frame = Some((idx, prep));
                    }
                    OnlineMigrationReplicationEventV1::Abort(abort) => {
                        abort_in_frame = Some((idx, abort.operation_id()));
                    }
                    OnlineMigrationReplicationEventV1::Cutover(cutover) => {
                        cutover_in_frame = Some((idx, cutover));
                    }
                }
            }
        }

        let Some((cutover_idx, cutover)) = cutover_in_frame else {
            let applied = applier.apply_frame(bytes)?;
            check_cancel(cancellation)?;

            if let Some((prep_idx, prepare)) = prepare_in_frame {
                let aborted_after_prepare = abort_in_frame.is_some_and(|(abort_idx, op_id)| {
                    abort_idx > prep_idx && op_id == prepare.operation_id()
                });
                if !aborted_after_prepare {
                    self.active =
                        stage_and_backfill_follower(&applier, prepare, applied, cancellation)?;
                }
                return Ok((applier, applied, false));
            }

            if let Some(active) = self.active.as_mut() {
                if abort_in_frame.is_some_and(|(_, op_id)| op_id == active.prepare.operation_id()) {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                    return Ok((applier, applied, false));
                }
                if !replay_receipts_onto_follower_stage(active, frame.receipts(), cancellation)? {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                }
            }

            return Ok((applier, applied, false));
        };

        // Frame contains `ContractMigrationCutoverV1` at `cutover_idx`!
        let follower_db_path = applier.database_path().to_path_buf();

        if self.active.is_none() {
            let prefix_applied = if cutover_idx > 0 {
                let prefix_receipts = frame.receipts()[..cutover_idx].to_vec();
                let prefix_frame = ChangelogFrameV3::new(frame.binding(), prefix_receipts)
                    .map_err(|_| corrupt())?;
                let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                applier.apply_frame(&prefix_bytes)?
            } else {
                applier.durable_position()?
            };
            let prepare = match prepare_in_frame {
                Some((prep_idx, prep)) => {
                    if prep_idx >= cutover_idx || prep.operation_id() != cutover.operation_id() {
                        return Err(corrupt());
                    }
                    prep
                }
                None => {
                    let recovered = applier
                        .read_online_migration_prepare_sync(cutover.operation_id())?
                        .ok_or_else(corrupt)?;
                    let _ = discard_follower_online_migration_stage(
                        &follower_db_path,
                        cutover.operation_id(),
                    );
                    recovered
                }
            };
            let active_stage =
                stage_and_backfill_follower(&applier, prepare, prefix_applied, cancellation)?
                    .ok_or_else(corrupt)?;
            self.active = Some(active_stage);
        } else if cutover_idx > 0 {
            let active = self.active.as_mut().ok_or_else(corrupt)?;
            if active.prepare.operation_id() != cutover.operation_id() {
                return Err(corrupt());
            }
            if !replay_receipts_onto_follower_stage(
                active,
                &frame.receipts()[..cutover_idx],
                cancellation,
            )? {
                let op_id = active.prepare.operation_id();
                self.active = None;
                let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                return Err(corrupt());
            }
        }

        let active = self.active.take().ok_or_else(corrupt)?;
        if active.prepare.operation_id() != cutover.operation_id() {
            let _ = discard_follower_online_migration_stage(
                &follower_db_path,
                active.prepare.operation_id(),
            );
            return Err(corrupt());
        }

        // Clear stage-local `0x67` V2 journal row and apply Primary's `ContractMigrationCutover`
        // receipt directly onto the stage so `CATALOG_ACTIVE` flips to `v2` BEFORE startup validation!
        let cutover_point = {
            let store = RedbFollowerStore::open(&active.stage_path)?;
            let stage = RedbContractMigrationStage::open_follower_online(
                store,
                &active.prepare,
                active.anchor_point,
            )?;
            let point = stage
                .apply_replicated_cutover_receipt_on_follower_stage(
                    &active.required_projections,
                    &frame.receipts()[cutover_idx],
                )
                .map_err(|_| corrupt())?;
            let _ = stage.into_ports();
            point
        };

        // Close v1 applier, atomically swap stage -> follower_db, and reopen validated v2 follower applier.
        applier.close()?;
        publish_follower_online_migration_stage(&follower_db_path, cutover.operation_id())?;

        let reopened = open_redb_follower_startup_cancellable(
            &follower_db_path,
            startup_inputs.clone(),
            Arc::clone(cancellation),
        )
        .map_err(map_startup_err)?;
        let mut new_applier = reopened.applier;
        let mut covered = new_applier.resume_stream()?;
        if covered != cutover_point {
            return Err(corrupt());
        }

        if cutover_idx + 1 < frame.receipts().len() {
            let tail_binding = ChangelogFrameBindingV3::new(
                frame.binding().database_id(),
                frame.binding().history_incarnation(),
                frame.binding().leadership_epoch(),
                frame.binding().catalog_digest(),
                cutover_point.history_hash(),
            )
            .map_err(|_| corrupt())?;
            let tail_frame =
                ChangelogFrameV3::new(tail_binding, frame.receipts()[cutover_idx + 1..].to_vec())
                    .map_err(|_| corrupt())?;
            let tail_bytes = tail_frame.encode().map_err(|_| corrupt())?;
            covered = new_applier.apply_frame(&tail_bytes)?;
        }
        if new_applier.acknowledge_durable_position()? != covered {
            return Err(corrupt());
        }
        Ok((new_applier, covered, true))
    }
}

fn stage_and_backfill_follower(
    applier: &RedbFollowerApplier,
    prepare: OnlineMigrationPrepareV1,
    anchor_point: ChangelogHistoryPointV3,
    cancellation: &Arc<AtomicBool>,
) -> Result<Option<ActiveFollowerMigrationStage>, StorageError> {
    let candidate =
        ValidatedContractBundle::decode(prepare.candidate_bundle()).map_err(|_| corrupt())?;
    let migration = MigrationBundleV1::decode(prepare.migration_bundle()).map_err(|_| corrupt())?;
    let plan =
        ValidatedMigrationPlan::from_current_catalog_artifacts(applier, candidate, migration)
            .map_err(|_| corrupt())?;

    let stage_path =
        snapshot_follower_for_online_migration(applier.database_path(), prepare.operation_id())?;
    let store = RedbFollowerStore::open(&stage_path)?;
    let mut stage =
        RedbContractMigrationStage::open_follower_online(store, &prepare, anchor_point)?;
    let projection_ports = stage.projection_ports();
    let mut projections = MigrationProjectionBuilder::new(&plan, projection_ports);
    let required_projections = loop {
        check_cancel(cancellation)?;
        match MigrationCoordinator::backfill_step_with_projection_builder(
            &plan,
            &mut stage,
            &mut projections,
        ) {
            Ok(MigrationBackfillStepOutcome::BatchApplied { .. }) => {}
            Ok(MigrationBackfillStepOutcome::ReadyForCatchUp { .. }) => {
                let req = stage
                    .durable_online_journal()?
                    .map_or_else(Vec::new, |j| j.required_projections().to_vec());
                break req;
            }
            Err(finding) => {
                drop(projections);
                drop(stage);
                let _ = discard_follower_online_migration_stage(
                    applier.database_path(),
                    prepare.operation_id(),
                );
                if finding.code() == migration_finding_code::INTEGRITY {
                    return Err(corrupt());
                }
                return Ok(None);
            }
        }
    };
    drop(projections);
    drop(stage);
    Ok(Some(ActiveFollowerMigrationStage {
        prepare,
        plan,
        stage_path,
        anchor_point,
        required_projections,
    }))
}

fn replay_receipts_onto_follower_stage(
    active: &mut ActiveFollowerMigrationStage,
    receipts: &[AuthoritativeTransactionV3],
    cancellation: &Arc<AtomicBool>,
) -> Result<bool, StorageError> {
    if receipts.is_empty() {
        return Ok(true);
    }
    let store = RedbFollowerStore::open(&active.stage_path)?;
    let mut stage = RedbContractMigrationStage::open_follower_online(
        store,
        &active.prepare,
        active.anchor_point,
    )?;
    let projection_ports = stage.projection_ports();
    let mut projections = MigrationProjectionBuilder::new(&active.plan, projection_ports);
    let mut tracker = MigrationDeltaCatchUpTracker::new();

    let live_point = ChangelogHistoryPointV3::from_receipt(receipts.last().ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;

    for chunk in receipts.chunks(MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH) {
        check_cancel(cancellation)?;
        let stage_before = stage.stage_delta_v3_point().map_err(|_| corrupt())?;
        let mut txns = Vec::with_capacity(chunk.len());
        for receipt in chunk {
            if receipt.binding().sequence <= stage_before.sequence() {
                continue;
            }
            txns.push(decode_delta_transaction(receipt.clone())?);
        }
        if txns.is_empty() {
            continue;
        }
        let slice = OnlineMigrationDeltaSliceV1::new(stage_before, live_point, txns)
            .map_err(|_| corrupt())?;
        let outcome = match MigrationDeltaCatchUpApplier::apply_slice_with_projection_builder(
            &active.plan,
            &mut stage,
            slice,
            &mut tracker,
            &mut projections,
        ) {
            Ok(outcome) => outcome,
            Err(finding) => {
                if finding.code() == migration_finding_code::INTEGRITY {
                    return Err(corrupt());
                }
                return Ok(false);
            }
        };
        if let riffdb_commit::MigrationDeltaStepOutcome::Converged {
            required_projections,
            ..
        } = outcome
        {
            active.required_projections = required_projections;
        }
    }
    Ok(true)
}

fn check_cancel(cancellation: &AtomicBool) -> Result<(), StorageError> {
    if cancellation.load(Ordering::Acquire) {
        return Err(StorageError::new(StorageErrorKind::Unavailable, None));
    }
    Ok(())
}

fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

fn map_startup_err(err: RedbStartupError) -> StorageError {
    match err {
        RedbStartupError::Storage(inner) => inner,
        _ => corrupt(),
    }
}
