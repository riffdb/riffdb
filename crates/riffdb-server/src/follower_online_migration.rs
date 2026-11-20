//! Parallel online contract migration staging and atomic cutover swap on
//! attached V3 followers (`ADR-0352` Decision 2, `MIG-023`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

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
    try_resume_follower_online_migration_stage,
};
use riffdb_types::ProjectionId;

use crate::projection_worker::MigrationProjectionBuilder;
use crate::startup::{RedbStartupError, open_redb_follower_startup_cancellable};

/// Maximum backfill batches executed inside one non-cutover follower step so
/// frame acknowledgements, lease renewals, and primary-activity checks keep
/// flowing during large online migrations (F-48).
const MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP: usize = 16;
const FOLLOWER_BACKFILL_STEP_TIME_BUDGET: Duration = Duration::from_secs(2);
/// Bounds for in-memory delta receipts buffered while a follower's parallel
/// online migration backfill spans multiple replicated frames.
const MAX_FOLLOWER_PENDING_DELTA_RECEIPTS: usize = 65_536;
const MAX_FOLLOWER_PENDING_DELTA_BYTES: usize = 64 * 1024 * 1024;

struct ActiveFollowerMigrationStage {
    prepare: OnlineMigrationPrepareV1,
    plan: ValidatedMigrationPlan,
    stage: RedbContractMigrationStage,
    required_projections: Vec<ProjectionId>,
    backfill_complete: bool,
    pending_delta_receipts: Vec<AuthoritativeTransactionV3>,
    pending_delta_bytes: usize,
}

impl ActiveFollowerMigrationStage {
    fn buffer_delta_receipts(
        &mut self,
        receipts: &[AuthoritativeTransactionV3],
    ) -> Result<(), StorageError> {
        let next_count = self
            .pending_delta_receipts
            .len()
            .checked_add(receipts.len())
            .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        if next_count > MAX_FOLLOWER_PENDING_DELTA_RECEIPTS {
            return Err(StorageError::new(StorageErrorKind::LimitExceeded, None));
        }
        let mut added_bytes = 0usize;
        for receipt in receipts {
            let receipt_bytes = receipt_estimated_bytes(receipt);
            added_bytes = added_bytes
                .checked_add(receipt_bytes)
                .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        }
        let next_bytes = self
            .pending_delta_bytes
            .checked_add(added_bytes)
            .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        if next_bytes > MAX_FOLLOWER_PENDING_DELTA_BYTES {
            return Err(StorageError::new(StorageErrorKind::LimitExceeded, None));
        }
        self.pending_delta_receipts.extend(receipts.iter().cloned());
        self.pending_delta_bytes = next_bytes;
        Ok(())
    }
}

fn receipt_estimated_bytes(receipt: &AuthoritativeTransactionV3) -> usize {
    let payload: usize = receipt
        .mutations()
        .iter()
        .map(|mutation| {
            mutation
                .key()
                .len()
                .saturating_add(mutation.value().map_or(0, <[u8]>::len))
        })
        .sum();
    payload.saturating_add(128)
}

enum BackfillAdvanceOutcome {
    InProgress,
    ReadyForCatchUp,
    NonIntegrityFailed(&'static str),
}

fn classify_follower_migration_finding(code: &'static str) -> StorageError {
    match code {
        migration_finding_code::RESOURCE_LIMIT => {
            StorageError::new(StorageErrorKind::LimitExceeded, None)
        }
        migration_finding_code::ROW_CHANGED => {
            StorageError::new(StorageErrorKind::Unavailable, None)
        }
        _ => corrupt(),
    }
}

fn is_transient_or_resource_finding(code: &'static str) -> bool {
    matches!(
        code,
        migration_finding_code::RESOURCE_LIMIT | migration_finding_code::ROW_CHANGED
    )
}

/// Tracks at most one active parallel online contract migration stage on an
/// attached `FollowerReceiver` (`MIG-023`).
#[derive(Default)]
pub(crate) struct FollowerOnlineMigrationTracker {
    active: Option<ActiveFollowerMigrationStage>,
}

impl FollowerOnlineMigrationTracker {
    /// Returns `true` when a prepared follower online migration stage still has
    /// remaining backfill batches to execute incrementally between frames (F-48).
    #[must_use]
    pub(crate) fn has_pending_backfill(&self) -> bool {
        self.active
            .as_ref()
            .is_some_and(|stage| !stage.backfill_complete)
    }

    /// Advances one bounded slice of pending follower migration backfill without
    /// blocking replication acknowledgements or losing durable progress (F-48).
    pub(crate) fn advance_pending_backfill_step(
        &mut self,
        applier: &RedbFollowerApplier,
        cancellation: &Arc<AtomicBool>,
        max_step_budget: Duration,
    ) -> Result<bool, StorageError> {
        let Some(active) = self.active.as_mut() else {
            return Ok(false);
        };
        if active.backfill_complete {
            return Ok(false);
        }
        let step_budget = FOLLOWER_BACKFILL_STEP_TIME_BUDGET
            .min(max_step_budget)
            .max(Duration::from_millis(25));
        match advance_follower_backfill(
            active,
            cancellation,
            Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, step_budget)),
        )? {
            BackfillAdvanceOutcome::InProgress => Ok(true),
            BackfillAdvanceOutcome::ReadyForCatchUp => {
                let target = applier.durable_position()?;
                if !drain_pending_delta_receipts(active, target, cancellation)? {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                }
                Ok(true)
            }
            BackfillAdvanceOutcome::NonIntegrityFailed(code) => {
                if is_transient_or_resource_finding(code) {
                    // Retain the stage and yield until the next tick instead of
                    // dropping the follower applier on a transient finding (F-48).
                    return Ok(false);
                }
                let op_id = active.prepare.operation_id();
                self.active = None;
                discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                Ok(true)
            }
        }
    }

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
            let pre_frame_point = applier.durable_position()?;
            let applied = applier.apply_frame(bytes)?;
            check_cancel(cancellation)?;

            if let Some((prep_idx, prepare)) = prepare_in_frame {
                let aborted_after_prepare = abort_in_frame.is_some_and(|(abort_idx, op_id)| {
                    abort_idx > prep_idx && op_id == prepare.operation_id()
                });
                if !aborted_after_prepare {
                    let (mut stage, _) =
                        open_or_create_follower_stage(&applier, prepare, pre_frame_point, applied)?;
                    match advance_follower_backfill(
                        &mut stage,
                        cancellation,
                        Some((
                            MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP,
                            FOLLOWER_BACKFILL_STEP_TIME_BUDGET,
                        )),
                    )? {
                        BackfillAdvanceOutcome::InProgress => {
                            self.active = Some(stage);
                        }
                        BackfillAdvanceOutcome::ReadyForCatchUp => {
                            if drain_pending_delta_receipts(&mut stage, applied, cancellation)? {
                                self.active = Some(stage);
                            } else {
                                let op_id = stage.prepare.operation_id();
                                drop(stage);
                                discard_follower_online_migration_stage(
                                    applier.database_path(),
                                    op_id,
                                )?;
                                self.active = None;
                            }
                        }
                        BackfillAdvanceOutcome::NonIntegrityFailed(code) => {
                            if is_transient_or_resource_finding(code) {
                                // Frame is already durably applied; retain stage
                                // so subsequent ticks retry bounded backfill (F-48).
                                self.active = Some(stage);
                                return Ok((applier, applied, false));
                            }
                            let op_id = stage.prepare.operation_id();
                            drop(stage);
                            discard_follower_online_migration_stage(
                                applier.database_path(),
                                op_id,
                            )?;
                            self.active = None;
                        }
                    }
                }
                return Ok((applier, applied, false));
            }

            let mut resumed_already_covers_frame = false;
            if self.active.is_none()
                && let Ok(active_prepares) = applier.read_active_online_migration_prepares_sync()
                && let Some(prepare) = active_prepares.into_iter().next()
                && !abort_in_frame.is_some_and(|(_, op_id)| op_id == prepare.operation_id())
                && let Ok((stage, already_covers_applied)) =
                    open_or_create_follower_stage(&applier, prepare, pre_frame_point, applied)
            {
                // Proactively resume bounded incremental backfill after a
                // follower restart instead of deferring all work to cutover (F-48).
                resumed_already_covers_frame = already_covers_applied;
                self.active = Some(stage);
            }

            if resumed_already_covers_frame {
                return Ok((applier, applied, false));
            }

            if let Some(active) = self.active.as_mut() {
                if abort_in_frame.is_some_and(|(_, op_id)| op_id == active.prepare.operation_id()) {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                    return Ok((applier, applied, false));
                }
                if !active.backfill_complete {
                    // Buffer replicated receipts in memory while backfill spans
                    // multiple frames so delta catch-up never queries the
                    // source-only HISTORY table on followers. If the in-memory
                    // delta buffer reaches its ceiling under heavy load, re-anchor
                    // a fresh bounded background stage at `applied` so incremental
                    // backfill continues instead of deferring everything to cutover.
                    if let Err(err) = active.buffer_delta_receipts(frame.receipts()) {
                        if err.kind() == StorageErrorKind::LimitExceeded {
                            let prepare = active.prepare.clone();
                            let op_id = prepare.operation_id();
                            self.active = None;
                            discard_follower_online_migration_stage(
                                applier.database_path(),
                                op_id,
                            )?;
                            if let Ok((reanchored, _)) =
                                open_or_create_follower_stage(&applier, prepare, applied, applied)
                            {
                                self.active = Some(reanchored);
                            }
                            return Ok((applier, applied, false));
                        }
                        return Err(err);
                    }
                    match advance_follower_backfill(
                        active,
                        cancellation,
                        Some((
                            MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP,
                            FOLLOWER_BACKFILL_STEP_TIME_BUDGET,
                        )),
                    )? {
                        BackfillAdvanceOutcome::InProgress => {}
                        BackfillAdvanceOutcome::ReadyForCatchUp => {
                            if !drain_pending_delta_receipts(active, applied, cancellation)? {
                                let op_id = active.prepare.operation_id();
                                self.active = None;
                                discard_follower_online_migration_stage(
                                    applier.database_path(),
                                    op_id,
                                )?;
                            }
                        }
                        BackfillAdvanceOutcome::NonIntegrityFailed(code) => {
                            if is_transient_or_resource_finding(code) {
                                // Frame is already durably applied; retain stage
                                // so subsequent ticks retry bounded backfill (F-48).
                                return Ok((applier, applied, false));
                            }
                            let op_id = active.prepare.operation_id();
                            self.active = None;
                            discard_follower_online_migration_stage(
                                applier.database_path(),
                                op_id,
                            )?;
                        }
                    }
                } else if !replay_receipts_onto_follower_stage(
                    active,
                    frame.receipts(),
                    cancellation,
                )? {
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
            let pre_cutover_point = applier.durable_position()?;
            let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
            let prefix_applied = if cutover_idx > 0 {
                let prefix_frame =
                    ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                        .map_err(|_| corrupt())?;
                let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                applier.apply_frame(&prefix_bytes)?
            } else {
                pre_cutover_point
            };
            let prepare = match prepare_in_frame {
                Some((prep_idx, prep)) => {
                    if prep_idx >= cutover_idx || prep.operation_id() != cutover.operation_id() {
                        return Err(corrupt());
                    }
                    prep
                }
                None => applier
                    .read_online_migration_prepare_sync(cutover.operation_id())?
                    .ok_or_else(corrupt)?,
            };
            // F-48: Resume any valid on-disk stage at either the pre-frame or
            // post-prefix durable point instead of discarding completed backfill.
            let (mut active_stage, already_covers_prefix) = open_or_create_follower_stage(
                &applier,
                prepare,
                pre_cutover_point,
                prefix_applied,
            )?;
            if !already_covers_prefix && !prefix_receipts_slice.is_empty() {
                if active_stage.backfill_complete {
                    if !replay_receipts_onto_follower_stage(
                        &mut active_stage,
                        prefix_receipts_slice,
                        cancellation,
                    )? {
                        let op_id = active_stage.prepare.operation_id();
                        drop(active_stage);
                        let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                        return Err(corrupt());
                    }
                } else {
                    active_stage.buffer_delta_receipts(prefix_receipts_slice)?;
                }
            }
            match advance_follower_backfill(&mut active_stage, cancellation, None)? {
                BackfillAdvanceOutcome::ReadyForCatchUp => {}
                BackfillAdvanceOutcome::InProgress => return Err(corrupt()),
                BackfillAdvanceOutcome::NonIntegrityFailed(code) => {
                    let op_id = active_stage.prepare.operation_id();
                    drop(active_stage);
                    if !is_transient_or_resource_finding(code) {
                        let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                    }
                    return Err(classify_follower_migration_finding(code));
                }
            }
            if !drain_pending_delta_receipts(&mut active_stage, prefix_applied, cancellation)? {
                let op_id = active_stage.prepare.operation_id();
                drop(active_stage);
                let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                return Err(corrupt());
            }
            self.active = Some(active_stage);
        } else {
            let active = self.active.as_mut().ok_or_else(corrupt)?;
            if active.prepare.operation_id() != cutover.operation_id() {
                return Err(corrupt());
            }
            if !active.backfill_complete {
                match advance_follower_backfill(active, cancellation, None)? {
                    BackfillAdvanceOutcome::ReadyForCatchUp => {}
                    BackfillAdvanceOutcome::InProgress => return Err(corrupt()),
                    BackfillAdvanceOutcome::NonIntegrityFailed(code) => {
                        if !is_transient_or_resource_finding(code) {
                            let op_id = active.prepare.operation_id();
                            self.active = None;
                            let _ =
                                discard_follower_online_migration_stage(&follower_db_path, op_id);
                        }
                        return Err(classify_follower_migration_finding(code));
                    }
                }
                let applier_point = applier.durable_position()?;
                if !drain_pending_delta_receipts(active, applier_point, cancellation)? {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                    return Err(corrupt());
                }
            }
            if cutover_idx > 0
                && !replay_receipts_onto_follower_stage(
                    active,
                    &frame.receipts()[..cutover_idx],
                    cancellation,
                )?
            {
                let op_id = active.prepare.operation_id();
                self.active = None;
                let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                return Err(corrupt());
            }
        }

        let active = self.active.take().ok_or_else(corrupt)?;
        if active.prepare.operation_id() != cutover.operation_id() {
            let op_id = active.prepare.operation_id();
            drop(active);
            let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
            return Err(corrupt());
        }

        // Clear stage-local `0x67` V2 journal row, apply Primary's
        // `ContractMigrationCutover` receipt directly onto the retained stage
        // so `CATALOG_ACTIVE` flips to `v2` before startup validation, and
        // persist `<stage>.locator.riffsnapshot` for O(1) reopen.
        let cutover_point = {
            let point = active
                .stage
                .apply_replicated_cutover_receipt_on_follower_stage(
                    &active.required_projections,
                    &frame.receipts()[cutover_idx],
                )
                .map_err(|_| corrupt())?;
            let _ = active.stage.persist_locator_snapshot()?;
            let _ = active.stage.into_ports();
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

fn open_or_create_follower_stage(
    applier: &RedbFollowerApplier,
    prepare: OnlineMigrationPrepareV1,
    pre_frame_point: ChangelogHistoryPointV3,
    applied_point: ChangelogHistoryPointV3,
) -> Result<(ActiveFollowerMigrationStage, bool), StorageError> {
    let candidate =
        ValidatedContractBundle::decode(prepare.candidate_bundle()).map_err(|_| corrupt())?;
    let migration = MigrationBundleV1::decode(prepare.migration_bundle()).map_err(|_| corrupt())?;
    let plan =
        ValidatedMigrationPlan::from_current_catalog_artifacts(applier, candidate, migration)
            .map_err(|_| corrupt())?;

    let mut stage = None;
    let mut already_covers_applied = true;
    let mut backfill_complete = false;
    let mut required_projections = Vec::new();
    if let Some((resumed_path, resolved_anchor)) =
        try_resume_follower_online_migration_stage(applier.database_path(), &prepare)?
    {
        let store = RedbFollowerStore::open(&resumed_path)?;
        let candidate_stage =
            RedbContractMigrationStage::open_follower_online(store, &prepare, resolved_anchor)?;
        let stage_seq = candidate_stage
            .stage_delta_v3_point()
            .map_err(|_| corrupt())?
            .sequence();
        // Followers do not retain the source-only HISTORY table, so an on-disk
        // stage resumed across a restart can be reused when its durable V3 point
        // matches either the pre-frame position (allowing the incoming frame's
        // receipts to be replayed/buffered onto the resumed stage) or the
        // already-applied position (F-48).
        if stage_seq == pre_frame_point.sequence() || stage_seq == applied_point.sequence() {
            already_covers_applied = stage_seq == applied_point.sequence();
            if let Some(journal) = candidate_stage.durable_online_journal()?
                && journal.step()
                    == riffdb_storage_api::ContractMigrationJournalStepV1::ReadyForCutover
            {
                backfill_complete = true;
                required_projections = journal.required_projections().to_vec();
            }
            stage = Some(candidate_stage);
        } else {
            let _ = candidate_stage.into_ports();
            discard_follower_online_migration_stage(
                applier.database_path(),
                prepare.operation_id(),
            )?;
        }
    }
    let stage = match stage {
        Some(resumed) => resumed,
        None => {
            already_covers_applied = true;
            let created = snapshot_follower_for_online_migration(
                applier.database_path(),
                prepare.operation_id(),
            )?;
            let store = RedbFollowerStore::open(&created)?;
            RedbContractMigrationStage::open_follower_online(store, &prepare, applied_point)?
        }
    };
    Ok((
        ActiveFollowerMigrationStage {
            prepare,
            plan,
            stage,
            required_projections,
            backfill_complete,
            pending_delta_receipts: Vec::new(),
            pending_delta_bytes: 0,
        },
        already_covers_applied,
    ))
}

fn advance_follower_backfill(
    active: &mut ActiveFollowerMigrationStage,
    cancellation: &Arc<AtomicBool>,
    step_budget: Option<(usize, Duration)>,
) -> Result<BackfillAdvanceOutcome, StorageError> {
    if active.backfill_complete {
        return Ok(BackfillAdvanceOutcome::ReadyForCatchUp);
    }
    let projection_ports = active.stage.projection_ports();
    let mut projections = MigrationProjectionBuilder::new(&active.plan, projection_ports);
    let started = Instant::now();
    let mut batches_applied = 0usize;
    loop {
        check_cancel(cancellation)?;
        match MigrationCoordinator::backfill_step_with_projection_builder(
            &active.plan,
            &mut active.stage,
            &mut projections,
        ) {
            Ok(MigrationBackfillStepOutcome::BatchApplied { .. }) => {
                batches_applied = batches_applied.saturating_add(1);
                if let Some((max_batches, max_duration)) = step_budget
                    && (batches_applied >= max_batches || started.elapsed() >= max_duration)
                {
                    return Ok(BackfillAdvanceOutcome::InProgress);
                }
            }
            Ok(MigrationBackfillStepOutcome::ReadyForCatchUp { .. }) => {
                active.required_projections = active
                    .stage
                    .durable_online_journal()?
                    .map_or_else(Vec::new, |j| j.required_projections().to_vec());
                active.backfill_complete = true;
                return Ok(BackfillAdvanceOutcome::ReadyForCatchUp);
            }
            Err(finding) => {
                drop(projections);
                if finding.code() == migration_finding_code::INTEGRITY {
                    return Err(corrupt());
                }
                return Ok(BackfillAdvanceOutcome::NonIntegrityFailed(finding.code()));
            }
        }
    }
}

fn drain_pending_delta_receipts(
    active: &mut ActiveFollowerMigrationStage,
    target_point: ChangelogHistoryPointV3,
    cancellation: &Arc<AtomicBool>,
) -> Result<bool, StorageError> {
    let buffered = std::mem::take(&mut active.pending_delta_receipts);
    active.pending_delta_bytes = 0;
    if !buffered.is_empty()
        && !replay_receipts_onto_follower_stage(active, &buffered, cancellation)?
    {
        return Ok(false);
    }
    let stage_point = active.stage.stage_delta_v3_point().map_err(|_| corrupt())?;
    if stage_point.sequence() < target_point.sequence() {
        return Err(corrupt());
    }
    Ok(true)
}

fn replay_receipts_onto_follower_stage(
    active: &mut ActiveFollowerMigrationStage,
    receipts: &[AuthoritativeTransactionV3],
    cancellation: &Arc<AtomicBool>,
) -> Result<bool, StorageError> {
    if receipts.is_empty() {
        return Ok(true);
    }
    let projection_ports = active.stage.projection_ports();
    let mut projections = MigrationProjectionBuilder::new(&active.plan, projection_ports);
    let mut tracker = MigrationDeltaCatchUpTracker::new();

    let live_point = ChangelogHistoryPointV3::from_receipt(receipts.last().ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;

    for chunk in receipts.chunks(MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH) {
        check_cancel(cancellation)?;
        let stage_before = active.stage.stage_delta_v3_point().map_err(|_| corrupt())?;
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
            &mut active.stage,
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
