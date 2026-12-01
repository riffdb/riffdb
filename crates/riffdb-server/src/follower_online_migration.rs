//! Parallel online contract migration staging and atomic cutover swap on
//! attached V3 followers (`ADR-0352` Decision 2, `MIG-023`).

use std::fs::OpenOptions;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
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
    discard_follower_online_migration_stage, discard_follower_prepared_marker,
    discard_stale_follower_prepared_marker, extract_online_migration_sync_events,
    follower_online_migration_delta_spill_path, publish_follower_online_migration_stage,
    snapshot_follower_for_online_migration, try_resume_follower_online_migration_stage,
};
use riffdb_types::ProjectionId;

use crate::projection_worker::MigrationProjectionBuilder;
use crate::startup::{RedbStartupError, open_redb_follower_startup_cancellable};

/// Maximum backfill batches executed inside one follower step (non-cutover or
/// pending-cutover) so frame acknowledgements, lease renewals, and
/// primary-activity checks keep flowing during large online migrations (F-48).
const MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP: usize = 16;
const FOLLOWER_BACKFILL_STEP_TIME_BUDGET: Duration = Duration::from_secs(2);
/// Bounds for in-memory delta receipts buffered while a follower's parallel
/// online migration backfill spans multiple replicated frames. Exceeding the
/// in-memory cap flushes to the bounded `<stage>.delta-spill` sidecar instead
/// of discarding backfill progress (F-48).
const MAX_FOLLOWER_PENDING_DELTA_RECEIPTS: usize = 65_536;
const MAX_FOLLOWER_PENDING_DELTA_BYTES: usize = 64 * 1024 * 1024;
/// Hard ceiling for the bounded `<stage>.delta-spill` sidecar file (256 MiB).
const MAX_FOLLOWER_SPILLED_DELTA_BYTES: u64 = 256 * 1024 * 1024;

/// Closed schedule points of the follower's parallel migration stage, observed
/// by fixture daemons only (`F-48`).
#[cfg(feature = "test-fixtures")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FollowerBackfillTestPoint {
    /// Before one bounded backfill slice of at most `budget`. A `true` answer
    /// holds the backfill: the slice applies nothing and reports that more
    /// remains. The observer may occupy the slice for its budget first, as
    /// real batches would.
    BackfillSlice {
        /// Time budget of the slice about to run.
        budget: Duration,
    },
    /// A cutover frame is held behind the unfinished local backfill.
    CutoverPendingBackfill,
}

#[cfg(feature = "test-fixtures")]
type FollowerBackfillProbe = dyn Fn(FollowerBackfillTestPoint) -> bool + Send + Sync;
#[cfg(feature = "test-fixtures")]
static FOLLOWER_BACKFILL_PROBE: std::sync::OnceLock<Box<FollowerBackfillProbe>> =
    std::sync::OnceLock::new();

/// Installs one process fixture observer before starting the daemon.
#[cfg(feature = "test-fixtures")]
pub fn install_follower_backfill_probe(
    probe: impl Fn(FollowerBackfillTestPoint) -> bool + Send + Sync + 'static,
) -> bool {
    FOLLOWER_BACKFILL_PROBE.set(Box::new(probe)).is_ok()
}

#[cfg(feature = "test-fixtures")]
fn observe_follower_backfill(point: FollowerBackfillTestPoint) -> bool {
    FOLLOWER_BACKFILL_PROBE
        .get()
        .is_some_and(|probe| probe(point))
}

pub(crate) enum FollowerMigrationApplyOutcome {
    Applied {
        applier: RedbFollowerApplier,
        covered: ChangelogHistoryPointV3,
        swapped_generation: bool,
    },
    CutoverPendingBackfill {
        applier: RedbFollowerApplier,
        prefix_applied: Option<ChangelogHistoryPointV3>,
        pending_cutover_bytes: Vec<u8>,
    },
}

struct ActiveFollowerMigrationStage {
    prepare: OnlineMigrationPrepareV1,
    plan: ValidatedMigrationPlan,
    stage: RedbContractMigrationStage,
    required_projections: Vec<ProjectionId>,
    backfill_complete: bool,
    pending_delta_receipts: Vec<AuthoritativeTransactionV3>,
    pending_delta_bytes: usize,
    spill_path: PathBuf,
    spilled_bytes: u64,
}

impl ActiveFollowerMigrationStage {
    fn flush_pending_to_spill(&mut self) -> Result<(), StorageError> {
        if self.pending_delta_receipts.is_empty() {
            return Ok(());
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.spill_path)
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        let mut writer = BufWriter::new(file);
        let mut written_bytes = self.spilled_bytes;
        for receipt in &self.pending_delta_receipts {
            let encoded = receipt.encode().map_err(|_| corrupt())?;
            let len = u32::try_from(encoded.len())
                .map_err(|_| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
            let record_bytes = 4_u64.saturating_add(u64::from(len));
            written_bytes = written_bytes
                .checked_add(record_bytes)
                .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
            if written_bytes > MAX_FOLLOWER_SPILLED_DELTA_BYTES {
                return Err(StorageError::new(StorageErrorKind::LimitExceeded, None));
            }
            writer
                .write_all(&len.to_le_bytes())
                .and_then(|()| writer.write_all(&encoded))
                .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        }
        writer
            .flush()
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        self.spilled_bytes = written_bytes;
        self.pending_delta_receipts.clear();
        self.pending_delta_bytes = 0;
        Ok(())
    }

    fn buffer_delta_receipts(
        &mut self,
        receipts: &[AuthoritativeTransactionV3],
    ) -> Result<(), StorageError> {
        let mut added_bytes = 0usize;
        for receipt in receipts {
            let receipt_bytes = receipt_estimated_bytes(receipt);
            added_bytes = added_bytes
                .checked_add(receipt_bytes)
                .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        }
        let next_count = self
            .pending_delta_receipts
            .len()
            .saturating_add(receipts.len());
        let next_bytes = self.pending_delta_bytes.saturating_add(added_bytes);
        if next_count > MAX_FOLLOWER_PENDING_DELTA_RECEIPTS
            || next_bytes > MAX_FOLLOWER_PENDING_DELTA_BYTES
        {
            self.flush_pending_to_spill()?;
        }
        if receipts.len() > MAX_FOLLOWER_PENDING_DELTA_RECEIPTS
            || added_bytes > MAX_FOLLOWER_PENDING_DELTA_BYTES
        {
            self.pending_delta_receipts.extend(receipts.iter().cloned());
            self.pending_delta_bytes = added_bytes;
            return self.flush_pending_to_spill();
        }
        self.pending_delta_receipts.extend(receipts.iter().cloned());
        self.pending_delta_bytes = self.pending_delta_bytes.saturating_add(added_bytes);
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

    /// Applies a run of ordinary frames already received, none carrying an
    /// online-migration event, in one durable transaction (ADR-0415), then
    /// feeds an active parallel stage their receipts in order. A run of one
    /// frame is applied as [`Self::apply_frame_with_parallel_migration`].
    pub(crate) fn apply_batch_with_parallel_migration(
        &mut self,
        mut applier: RedbFollowerApplier,
        bytes: &[&[u8]],
        frames: &[ChangelogFrameV3],
        startup_inputs: &StartupValidationInputs,
        cancellation: &Arc<AtomicBool>,
    ) -> Result<FollowerMigrationApplyOutcome, StorageError> {
        if let ([bytes], [frame]) = (bytes, frames) {
            return self.apply_frame_with_parallel_migration(
                applier,
                bytes,
                frame,
                startup_inputs,
                cancellation,
            );
        }
        if bytes.len() != frames.len() {
            return Err(corrupt());
        }
        for frame in frames {
            if carries_online_migration_event(frame)? {
                return Err(corrupt());
            }
        }
        let pre_frame_point = applier.durable_position()?;
        let applied = applier.apply_batch(bytes)?;
        check_cancel(cancellation)?;
        // The batch carries no cutover, so it ends the attempt a prepared
        // marker of the active stage records (`ADR-0380` decision 12).
        discard_stale_markers_after_frame(
            &applier,
            self.active
                .as_ref()
                .map(|active| active.prepare.operation_id())
                .into_iter(),
        )?;
        self.follow_applied_frames(
            applier,
            frames,
            None,
            pre_frame_point,
            applied,
            cancellation,
        )
    }

    /// Resumes or advances a parallel stage after `frames`, which carry no
    /// prepare or cutover, were made durable from `pre_frame_point` to
    /// `applied`; `abort_in_frame` names an operation they abort.
    fn follow_applied_frames(
        &mut self,
        applier: RedbFollowerApplier,
        frames: &[ChangelogFrameV3],
        abort_in_frame: Option<riffdb_types::ContractMigrationOperationId>,
        pre_frame_point: ChangelogHistoryPointV3,
        applied: ChangelogHistoryPointV3,
        cancellation: &Arc<AtomicBool>,
    ) -> Result<FollowerMigrationApplyOutcome, StorageError> {
        let slice_time_budget = FOLLOWER_BACKFILL_STEP_TIME_BUDGET;
        let mut resumed_already_covers_frame = false;
        if self.active.is_none()
            && let Ok(active_prepares) = applier.read_active_online_migration_prepares_sync()
            && let Some(prepare) = active_prepares.into_iter().next()
            && abort_in_frame != Some(prepare.operation_id())
            && let Ok((stage, already_covers_applied)) =
                open_or_create_follower_stage(&applier, prepare, pre_frame_point, applied)
        {
            // Proactively resume bounded incremental backfill after a
            // follower restart instead of deferring all work to cutover (F-48).
            resumed_already_covers_frame = already_covers_applied;
            self.active = Some(stage);
        }

        if resumed_already_covers_frame {
            return Ok(FollowerMigrationApplyOutcome::Applied {
                applier,
                covered: applied,
                swapped_generation: false,
            });
        }

        if let Some(active) = self.active.as_mut() {
            if abort_in_frame == Some(active.prepare.operation_id()) {
                let op_id = active.prepare.operation_id();
                self.active = None;
                discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                return Ok(FollowerMigrationApplyOutcome::Applied {
                    applier,
                    covered: applied,
                    swapped_generation: false,
                });
            }
            if !active.backfill_complete {
                // Buffer replicated receipts (spilling to bounded `<stage>.delta-spill`
                // on memory pressure) so delta catch-up preserves backfill progress
                // without querying the source-only HISTORY table on followers (F-48).
                for frame in frames {
                    let Err(err) = active.buffer_delta_receipts(frame.receipts()) else {
                        continue;
                    };
                    if err.kind() == StorageErrorKind::LimitExceeded {
                        let prepare = active.prepare.clone();
                        let op_id = prepare.operation_id();
                        self.active = None;
                        discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                        if let Ok((reanchored, _)) =
                            open_or_create_follower_stage(&applier, prepare, applied, applied)
                        {
                            self.active = Some(reanchored);
                        }
                        return Ok(FollowerMigrationApplyOutcome::Applied {
                            applier,
                            covered: applied,
                            swapped_generation: false,
                        });
                    }
                    return Err(err);
                }
                match advance_follower_backfill(
                    active,
                    cancellation,
                    Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, slice_time_budget)),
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
                            return Ok(FollowerMigrationApplyOutcome::Applied {
                                applier,
                                covered: applied,
                                swapped_generation: false,
                            });
                        }
                        let op_id = active.prepare.operation_id();
                        self.active = None;
                        discard_follower_online_migration_stage(applier.database_path(), op_id)?;
                    }
                }
            } else if !replay_frames_onto_follower_stage(active, frames, cancellation)? {
                let op_id = active.prepare.operation_id();
                self.active = None;
                discard_follower_online_migration_stage(applier.database_path(), op_id)?;
            }
        }

        Ok(FollowerMigrationApplyOutcome::Applied {
            applier,
            covered: applied,
            swapped_generation: false,
        })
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
    ) -> Result<FollowerMigrationApplyOutcome, StorageError> {
        let slice_time_budget = FOLLOWER_BACKFILL_STEP_TIME_BUDGET;
        let mut prepare_in_frame: Option<(usize, OnlineMigrationPrepareV1)> = None;
        let mut abort_in_frame: Option<(usize, riffdb_types::ContractMigrationOperationId)> = None;
        let mut cutover_in_frame: Option<(usize, riffdb_storage_api::ContractMigrationCutoverV1)> =
            None;

        for (idx, receipt) in frame.receipts().iter().enumerate() {
            for event in extract_online_migration_sync_events(receipt)? {
                match event {
                    // A withdrawn Prepare (sync event format 2) records that
                    // attempt n was withdrawn (`ADR-0380` decision 12). It is
                    // not a new migration: the stage is kept and replays the
                    // withdrawal transaction like any other receipt after P.
                    OnlineMigrationReplicationEventV1::Prepare(prep)
                        if prep.withdrawn_attempt().is_none() =>
                    {
                        prepare_in_frame = Some((idx, prep));
                    }
                    OnlineMigrationReplicationEventV1::Prepare(_) => {}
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
            // Any transaction after P other than C ends the attempt a prepared
            // marker records, whatever its kind (`ADR-0380` decision 12).
            discard_stale_markers_after_frame(
                &applier,
                self.active
                    .as_ref()
                    .map(|active| active.prepare.operation_id())
                    .into_iter()
                    .chain(
                        prepare_in_frame
                            .as_ref()
                            .map(|(_, prep)| prep.operation_id()),
                    )
                    .chain(abort_in_frame.map(|(_, operation)| operation)),
            )?;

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
                        Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, slice_time_budget)),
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
                                return Ok(FollowerMigrationApplyOutcome::Applied {
                                    applier,
                                    covered: applied,
                                    swapped_generation: false,
                                });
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
                return Ok(FollowerMigrationApplyOutcome::Applied {
                    applier,
                    covered: applied,
                    swapped_generation: false,
                });
            }

            return self.follow_applied_frames(
                applier,
                std::slice::from_ref(frame),
                abort_in_frame.map(|(_, op_id)| op_id),
                pre_frame_point,
                applied,
                cancellation,
            );
        };

        // Frame contains `ContractMigrationCutoverV1` at `cutover_idx`!
        let follower_db_path = applier.database_path().to_path_buf();
        let mut applied_prefix_point = None;
        let pending_cutover_frame_bytes =
            |prefix_point: ChangelogHistoryPointV3| -> Result<Vec<u8>, StorageError> {
                if cutover_idx == 0 {
                    return Ok(bytes.to_vec());
                }
                let cutover_binding = ChangelogFrameBindingV3::new(
                    frame.binding().database_id(),
                    frame.binding().history_incarnation(),
                    frame.binding().leadership_epoch(),
                    frame.binding().catalog_digest(),
                    prefix_point.history_hash(),
                )
                .map_err(|_| corrupt())?;
                let cutover_frame = ChangelogFrameV3::new(
                    cutover_binding,
                    frame.receipts()[cutover_idx..].to_vec(),
                )
                .map_err(|_| corrupt())?;
                cutover_frame.encode().map_err(|_| corrupt())
            };

        if self.active.is_none() {
            let pre_cutover_point = applier.durable_position()?;
            let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
            let prefix_applied = if cutover_idx > 0 {
                let prefix_frame =
                    ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                        .map_err(|_| corrupt())?;
                let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                let applied = applier.apply_frame(&prefix_bytes)?;
                applied_prefix_point = Some(applied);
                applied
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
            // F-48: Run one bounded backfill slice instead of unbounded backfill
            // inside a single receiver step so liveness/deadlines never starve.
            match advance_follower_backfill(
                &mut active_stage,
                cancellation,
                Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, slice_time_budget)),
            )? {
                BackfillAdvanceOutcome::ReadyForCatchUp => {}
                BackfillAdvanceOutcome::InProgress => {
                    self.active = Some(active_stage);
                    #[cfg(feature = "test-fixtures")]
                    observe_follower_backfill(FollowerBackfillTestPoint::CutoverPendingBackfill);
                    return Ok(FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                        applier,
                        prefix_applied: applied_prefix_point,
                        pending_cutover_bytes: pending_cutover_frame_bytes(prefix_applied)?,
                    });
                }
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
                let pre_cutover_point = applier.durable_position()?;
                let prefix_applied = if cutover_idx > 0 {
                    let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
                    let prefix_frame =
                        ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                            .map_err(|_| corrupt())?;
                    let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                    let applied = applier.apply_frame(&prefix_bytes)?;
                    active.buffer_delta_receipts(prefix_receipts_slice)?;
                    applied_prefix_point = Some(applied);
                    applied
                } else {
                    pre_cutover_point
                };
                match advance_follower_backfill(
                    active,
                    cancellation,
                    Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, slice_time_budget)),
                )? {
                    BackfillAdvanceOutcome::ReadyForCatchUp => {}
                    BackfillAdvanceOutcome::InProgress => {
                        #[cfg(feature = "test-fixtures")]
                        observe_follower_backfill(
                            FollowerBackfillTestPoint::CutoverPendingBackfill,
                        );
                        return Ok(FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                            applier,
                            prefix_applied: applied_prefix_point,
                            pending_cutover_bytes: pending_cutover_frame_bytes(prefix_applied)?,
                        });
                    }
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
                if !drain_pending_delta_receipts(active, prefix_applied, cancellation)? {
                    let op_id = active.prepare.operation_id();
                    self.active = None;
                    let _ = discard_follower_online_migration_stage(&follower_db_path, op_id);
                    return Err(corrupt());
                }
            } else if cutover_idx > 0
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

        // A marker from an earlier attempt no longer describes the store
        // (its P is behind the store's tail); the rename's recheck would
        // otherwise refuse a C that arrived as a frame (`ADR-0380` decision 12).
        discard_stale_markers_after_frame(&applier, std::iter::once(cutover.operation_id()))?;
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
        // The successor has reopened, so the marker has done its work.
        discard_follower_prepared_marker(&follower_db_path, cutover.operation_id())?;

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
        // ADR-0415 decision 3: the stage's cutover commit, or the tail
        // frame's apply, recorded the acknowledged point with the applied
        // one; the swap writes no further transaction.
        if new_applier.recorded_acknowledgement()? != Some(covered) {
            return Err(corrupt());
        }
        Ok(FollowerMigrationApplyOutcome::Applied {
            applier: new_applier,
            covered,
            swapped_generation: true,
        })
    }
}

/// Removes the prepared marker of each named operation that no longer
/// describes the follower store after a frame without the cutover.
fn discard_stale_markers_after_frame(
    applier: &RedbFollowerApplier,
    operations: impl Iterator<Item = riffdb_types::ContractMigrationOperationId>,
) -> Result<(), StorageError> {
    let history = applier.durable_history()?;
    for operation in operations {
        let _ =
            discard_stale_follower_prepared_marker(applier.database_path(), operation, &history)?;
    }
    Ok(())
}

/// Whether `frame` carries an online-migration prepare, abort or cutover
/// event: such a frame is applied alone (ADR-0415 decision 2).
pub(crate) fn carries_online_migration_event(
    frame: &ChangelogFrameV3,
) -> Result<bool, StorageError> {
    for receipt in frame.receipts() {
        if !extract_online_migration_sync_events(receipt)?.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn replay_frames_onto_follower_stage(
    active: &mut ActiveFollowerMigrationStage,
    frames: &[ChangelogFrameV3],
    cancellation: &Arc<AtomicBool>,
) -> Result<bool, StorageError> {
    for frame in frames {
        if !replay_receipts_onto_follower_stage(active, frame.receipts(), cancellation)? {
            return Ok(false);
        }
    }
    Ok(true)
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
    let spill_path =
        follower_online_migration_delta_spill_path(applier.database_path(), prepare.operation_id());
    let _ = std::fs::remove_file(&spill_path);
    Ok((
        ActiveFollowerMigrationStage {
            prepare,
            plan,
            stage,
            required_projections,
            backfill_complete,
            pending_delta_receipts: Vec::new(),
            pending_delta_bytes: 0,
            spill_path,
            spilled_bytes: 0,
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
    #[cfg(feature = "test-fixtures")]
    if observe_follower_backfill(FollowerBackfillTestPoint::BackfillSlice {
        budget: step_budget.map_or(FOLLOWER_BACKFILL_STEP_TIME_BUDGET, |(_, budget)| budget),
    }) {
        return Ok(BackfillAdvanceOutcome::InProgress);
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
    if active.spilled_bytes > 0 {
        let file = std::fs::File::open(&active.spill_path)
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        let mut reader = BufReader::new(file);
        let mut chunk = Vec::with_capacity(MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH);
        let mut len_buf = [0_u8; 4];
        loop {
            check_cancel(cancellation)?;
            match reader.read_exact(&mut len_buf) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(_) => return Err(StorageError::new(StorageErrorKind::Unavailable, None)),
            }
            let len = usize::try_from(u32::from_le_bytes(len_buf)).map_err(|_| corrupt())?;
            if len == 0 || len > riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES {
                return Err(corrupt());
            }
            let mut raw = vec![0_u8; len];
            reader
                .read_exact(&mut raw)
                .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
            let receipt = AuthoritativeTransactionV3::decode(&raw).map_err(|_| corrupt())?;
            chunk.push(receipt);
            if chunk.len() >= MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH {
                if !replay_receipts_onto_follower_stage(active, &chunk, cancellation)? {
                    let _ = std::fs::remove_file(&active.spill_path);
                    active.spilled_bytes = 0;
                    return Ok(false);
                }
                chunk.clear();
            }
        }
        if !chunk.is_empty() && !replay_receipts_onto_follower_stage(active, &chunk, cancellation)?
        {
            let _ = std::fs::remove_file(&active.spill_path);
            active.spilled_bytes = 0;
            return Ok(false);
        }
        drop(reader);
        let _ = std::fs::remove_file(&active.spill_path);
        active.spilled_bytes = 0;
    }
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
