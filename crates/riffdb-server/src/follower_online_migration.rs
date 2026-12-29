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
use riffdb_service::{CutoverAttemptV1, CutoverPrepareRefusalClassV1, CutoverPrepareRefusalV1};
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogFrameBindingV3, ChangelogFrameV3, ChangelogHistoryPointV3,
    ComposedCutoverV1, CutoverHeldNoticeV1, MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH,
    OnlineMigrationDeltaSliceV1, OnlineMigrationDeltaStagePort, OnlineMigrationPrepareV1,
    OnlineMigrationPreparedMarkerV1, OnlineMigrationReplicationEventV1, StartupValidationInputs,
    StorageError, StorageErrorKind,
};
use riffdb_storage_redb::{
    OnlineFollowerStageStanding, RedbContractMigrationStage, RedbFollowerApplier,
    RedbFollowerStore, decode_delta_transaction, discard_follower_online_migration_stage,
    discard_follower_prepared_marker, discard_stale_follower_prepared_marker,
    extract_online_migration_sync_events, follower_online_migration_delta_spill_path,
    online_follower_stage_standing, publish_follower_online_migration_stage,
    read_active_follower_prepared_marker, try_resume_follower_online_migration_stage,
};
use riffdb_types::{ContractMigrationOperationId, ProjectionId};

use crate::projection_worker::MigrationProjectionBuilder;
use crate::startup::{RedbStartupError, open_redb_follower_startup_with_profiles_cancellable};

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
    /// Before or inside materializing a fresh follower online migration stage
    /// snapshot (`F-48` / non-blocking follower snapshot).
    SnapshotMaterialize,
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

struct PendingFollowerMigrationSnapshot {
    prepare: OnlineMigrationPrepareV1,
    plan: Option<ValidatedMigrationPlan>,
    anchor_point: ChangelogHistoryPointV3,
    database_path: PathBuf,
    pending_delta_receipts: Vec<AuthoritativeTransactionV3>,
    pending_delta_bytes: usize,
    spill_path: PathBuf,
    spilled_bytes: u64,
    cancel: Arc<AtomicBool>,
    receiver: std::sync::mpsc::Receiver<Result<PathBuf, StorageError>>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl PendingFollowerMigrationSnapshot {
    fn buffer_delta_receipts(
        &mut self,
        receipts: &[AuthoritativeTransactionV3],
    ) -> Result<(), StorageError> {
        buffer_delta_receipts_into(
            &mut self.pending_delta_receipts,
            &mut self.pending_delta_bytes,
            &self.spill_path,
            &mut self.spilled_bytes,
            receipts,
        )
    }

    fn cancel_and_join(&mut self) {
        self.cancel.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        let _ = std::fs::remove_file(&self.spill_path);
        let _ = discard_follower_online_migration_stage(
            &self.database_path,
            self.prepare.operation_id(),
        );
    }
}

impl Drop for PendingFollowerMigrationSnapshot {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn flush_delta_receipts_to_spill(
    pending_delta_receipts: &mut Vec<AuthoritativeTransactionV3>,
    pending_delta_bytes: &mut usize,
    spill_path: &PathBuf,
    spilled_bytes: &mut u64,
) -> Result<(), StorageError> {
    if pending_delta_receipts.is_empty() {
        return Ok(());
    }
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(spill_path)
        .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
    let mut writer = BufWriter::new(file);
    let mut written_bytes = *spilled_bytes;
    for receipt in pending_delta_receipts.iter() {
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
    *spilled_bytes = written_bytes;
    pending_delta_receipts.clear();
    *pending_delta_bytes = 0;
    Ok(())
}

fn buffer_delta_receipts_into(
    pending_delta_receipts: &mut Vec<AuthoritativeTransactionV3>,
    pending_delta_bytes: &mut usize,
    spill_path: &PathBuf,
    spilled_bytes: &mut u64,
    receipts: &[AuthoritativeTransactionV3],
) -> Result<(), StorageError> {
    let mut added_bytes = 0usize;
    for receipt in receipts {
        let receipt_bytes = receipt_estimated_bytes(receipt);
        added_bytes = added_bytes
            .checked_add(receipt_bytes)
            .ok_or_else(|| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
    }
    let next_count = pending_delta_receipts.len().saturating_add(receipts.len());
    let next_bytes = pending_delta_bytes.saturating_add(added_bytes);
    if next_count > MAX_FOLLOWER_PENDING_DELTA_RECEIPTS
        || next_bytes > MAX_FOLLOWER_PENDING_DELTA_BYTES
    {
        flush_delta_receipts_to_spill(
            pending_delta_receipts,
            pending_delta_bytes,
            spill_path,
            spilled_bytes,
        )?;
    }
    if receipts.len() > MAX_FOLLOWER_PENDING_DELTA_RECEIPTS
        || added_bytes > MAX_FOLLOWER_PENDING_DELTA_BYTES
    {
        pending_delta_receipts.extend(receipts.iter().cloned());
        *pending_delta_bytes = added_bytes;
        return flush_delta_receipts_to_spill(
            pending_delta_receipts,
            pending_delta_bytes,
            spill_path,
            spilled_bytes,
        );
    }
    pending_delta_receipts.extend(receipts.iter().cloned());
    *pending_delta_bytes = pending_delta_bytes.saturating_add(added_bytes);
    Ok(())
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
    fn buffer_delta_receipts(
        &mut self,
        receipts: &[AuthoritativeTransactionV3],
    ) -> Result<(), StorageError> {
        buffer_delta_receipts_into(
            &mut self.pending_delta_receipts,
            &mut self.pending_delta_bytes,
            &self.spill_path,
            &mut self.spilled_bytes,
            receipts,
        )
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
    /// Background MVCC snapshot materialization currently building a fresh
    /// follower migration stage off the replication apply thread.
    pending_snapshot: Option<PendingFollowerMigrationSnapshot>,
    /// True once persisted migration-prepare records have been checked and
    /// none were active, avoiding a per-batch `CONTRACT_MIGRATION_JOURNAL`
    /// scan on steady-state frames when no migration event was observed.
    checked_persisted_prepares: bool,
    /// Operation whose proposed cutover failed trial apply (`ADR-0380`
    /// decision 8, `CQA-010`): the follower stays out of readiness for this
    /// operation (never silently re-staging into a repeated-withdrawal loop)
    /// until the operation is aborted or the follower restarts cleanly.
    refused_operation: Option<ContractMigrationOperationId>,
}

impl FollowerOnlineMigrationTracker {
    pub(crate) fn has_active_stage(&self) -> bool {
        self.active.is_some() || self.pending_snapshot.is_some()
    }

    fn abort_pending_snapshot(&mut self) {
        if let Some(mut pending) = self.pending_snapshot.take() {
            pending.cancel_and_join();
        }
    }

    fn poll_pending_snapshot(&mut self, cancellation: &AtomicBool) -> Result<bool, StorageError> {
        let Some(pending) = self.pending_snapshot.as_mut() else {
            return Ok(false);
        };
        if cancellation.load(Ordering::Acquire) {
            self.abort_pending_snapshot();
            return Err(StorageError::new(StorageErrorKind::Unavailable, None));
        }
        match pending.receiver.try_recv() {
            Err(std::sync::mpsc::TryRecvError::Empty) => Ok(false),
            Ok(Ok(created_path)) => {
                let mut pending = self.pending_snapshot.take().ok_or_else(corrupt)?;
                if let Some(worker) = pending.worker.take() {
                    let _ = worker.join();
                }
                let store = RedbFollowerStore::open_with_commit_profile(
                    &created_path,
                    riffdb_storage_redb::RedbCommitProfile::Hardened,
                )?;
                let mut stage = RedbContractMigrationStage::open_follower_online(
                    store,
                    &pending.prepare,
                    pending.anchor_point,
                )?;
                stage.set_backfill_checkpoint_interval(64);
                let plan = pending.plan.take().ok_or_else(corrupt)?;
                self.active = Some(ActiveFollowerMigrationStage {
                    prepare: pending.prepare.clone(),
                    plan,
                    stage,
                    required_projections: Vec::new(),
                    backfill_complete: false,
                    pending_delta_receipts: std::mem::take(&mut pending.pending_delta_receipts),
                    pending_delta_bytes: pending.pending_delta_bytes,
                    spill_path: pending.spill_path.clone(),
                    spilled_bytes: pending.spilled_bytes,
                });
                Ok(true)
            }
            Ok(Err(_)) | Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                self.abort_pending_snapshot();
                Ok(false)
            }
        }
    }
}

/// Outcome of preparing a proposed `C` frame on a caught-up follower
/// (`ADR-0380` decision 8).
pub(crate) enum FollowerPrepareOutcome {
    /// Trial apply succeeded and `RDBOMPV1` prepared marker is durably synced
    /// under the report lock; store stays at `P`.
    Prepared(Box<OnlineMigrationPreparedMarkerV1>),
    /// Prepare refused with a typed class; `trial_failed` degrades health and
    /// discarded the divergent stage.
    Refused {
        refusal: CutoverPrepareRefusalV1,
        trial_failed: bool,
    },
}

/// Outcome of handling a `CutoverHeld` notice on a follower (`ADR-0380`
/// decisions 8 and 10).
pub(crate) enum FollowerHeldApplyOutcome {
    /// Follower had no matching prepared marker for this notice; caller ends
    /// stream and catches up normally.
    NotPrepared(RedbFollowerApplier),
    /// Persisted vote moved above the marker's epoch (`ADR-0387` decision 6a);
    /// caller keeps store at `P` and waits for `C` as a frame from a later
    /// designee.
    VoteFenced(RedbFollowerApplier),
    /// `C` is committed and published on the reopened successor (or was
    /// already at `C` in silent mode); caller must replay projections on the
    /// successor, delete the marker, publish reads, and only then acknowledge
    /// `C`.
    Activated {
        applier: RedbFollowerApplier,
        covered: ChangelogHistoryPointV3,
        operation_id: ContractMigrationOperationId,
    },
}

/// Resolves a follower's prepared marker and sibling stage before opening the
/// follower store at start-up (`ADR-0380` decision 16): if the stage already
/// holds `C` (`AtCutover`), renames it over the follower store while retaining
/// the marker (so the follower starts silent-at-`C` per decision 14).
pub(crate) fn resolve_follower_prepared_cutover_at_startup(
    follower_db_path: &std::path::Path,
) -> Result<Option<OnlineMigrationPreparedMarkerV1>, StorageError> {
    let Some(marker) = read_active_follower_prepared_marker(follower_db_path)? else {
        return Ok(None);
    };
    match online_follower_stage_standing(follower_db_path, &marker)? {
        OnlineFollowerStageStanding::AtCutover => {
            publish_follower_online_migration_stage(follower_db_path, marker.operation_id())?;
        }
        OnlineFollowerStageStanding::AtPredecessor | OnlineFollowerStageStanding::Absent => {}
    }
    Ok(Some(marker))
}

/// Converts a durable prepared marker into the wire report carried on
/// `StreamChangelogRequest`.
#[must_use]
pub(crate) fn marker_to_attempt(
    marker: &OnlineMigrationPreparedMarkerV1,
) -> Option<CutoverAttemptV1> {
    Some(CutoverAttemptV1 {
        operation_id: marker.operation_id(),
        attempt: marker.attempt(),
        cutover_sequence: std::num::NonZeroU64::new(marker.cutover().position().sequence().get())?,
        cutover_history_hash: marker.cutover().position().history_hash(),
    })
}

/// Returns `true` when `frame` is a single-transaction frame carrying a
/// `ContractMigrationCutoverV1` event (the shape of a proposed `C` frame
/// shipped while the primary is `Proposed`, `ADR-0380` decision 8).
pub(crate) fn is_proposed_cutover_frame(frame: &ChangelogFrameV3) -> Result<bool, StorageError> {
    if frame.receipts().len() != 1 {
        return Ok(false);
    }
    for event in extract_online_migration_sync_events(&frame.receipts()[0])? {
        if matches!(event, OnlineMigrationReplicationEventV1::Cutover(_)) {
            return Ok(true);
        }
    }
    Ok(false)
}

impl FollowerOnlineMigrationTracker {
    /// Resumes any on-disk follower migration stage at `position` (for example
    /// after a follower restart while the primary is idle) so readiness can be
    /// reported on the very first stream open (`ADR-0380` decisions 2 and 16).
    pub(crate) fn ensure_resumed_stage_at_position(
        &mut self,
        applier: &RedbFollowerApplier,
        position: ChangelogHistoryPointV3,
    ) -> Result<(), StorageError> {
        let _ = self.poll_pending_snapshot(&AtomicBool::new(false));
        if self.active.is_some() || self.pending_snapshot.is_some() {
            return Ok(());
        }
        let Ok(active_prepares) = applier.read_active_online_migration_prepares_sync() else {
            return Ok(());
        };
        if let Some(prepare) = active_prepares.into_iter().next()
            && self.refused_operation != Some(prepare.operation_id())
        {
            match open_or_start_follower_stage(applier, prepare, position, position) {
                Ok(FollowerStageOpen::Active { stage, .. }) => {
                    self.active = Some(*stage);
                }
                Ok(FollowerStageOpen::Snapshotting(pending)) => {
                    self.pending_snapshot = Some(*pending);
                }
                Err(_) => {}
            }
        }
        Ok(())
    }

    /// Returns the operation ID for which this follower's stage has finished
    /// backfill and replayed every receipt through `durable_position`
    /// (`ADR-0380` decision 2).
    #[must_use]
    pub(crate) fn stage_ready_operation_id(
        &self,
        durable_position: ChangelogHistoryPointV3,
    ) -> Option<ContractMigrationOperationId> {
        let active = self.active.as_ref()?;
        if !active.backfill_complete
            || !active.pending_delta_receipts.is_empty()
            || active.spilled_bytes != 0
        {
            return None;
        }
        let stage_point = active.stage.stage_delta_v3_point().ok()?;
        (stage_point == durable_position).then_some(active.prepare.operation_id())
    }

    /// Trial-applies a proposed `C` frame on a caught-up follower stage at `P`
    /// and durably syncs the `RDBOMPV1` prepared marker under ADR-0387's
    /// report lock (`ADR-0380` decision 8). Never commits `C` to the stage or
    /// advances the follower store.
    pub(crate) fn prepare_proposed_cutover_frame(
        &mut self,
        applier: &mut RedbFollowerApplier,
        frame: &ChangelogFrameV3,
        stream_epoch: riffdb_types::LeadershipEpochV1,
        vote: Option<&riffdb_commit::ControlVoteCell>,
    ) -> Result<FollowerPrepareOutcome, StorageError> {
        let [receipt] = frame.receipts() else {
            return Err(corrupt());
        };
        let mut cutover_op = None;
        for event in extract_online_migration_sync_events(receipt)? {
            if let OnlineMigrationReplicationEventV1::Cutover(cutover) = event {
                cutover_op = Some(cutover.operation_id());
            }
        }
        let operation_id = cutover_op.ok_or_else(corrupt)?;
        let history = applier.drain_journal()?;
        let durable_pos = history.tail();
        let prepare = applier
            .read_online_migration_prepare_sync(operation_id)?
            .ok_or_else(corrupt)?;
        let attempt = match prepare.withdrawn_attempt() {
            None => std::num::NonZeroU64::MIN,
            Some(prev) => prev.checked_add(1).ok_or_else(corrupt)?,
        };
        let refuse = |class, trial_failed| {
            Ok(FollowerPrepareOutcome::Refused {
                refusal: CutoverPrepareRefusalV1 {
                    operation_id,
                    attempt,
                    class,
                },
                trial_failed,
            })
        };
        let Ok(composed) = ComposedCutoverV1::from_receipt(durable_pos, receipt.clone()) else {
            return refuse(CutoverPrepareRefusalClassV1::NotAtPredecessor, false);
        };
        self.ensure_resumed_stage_at_position(applier, durable_pos)?;
        if self.stage_ready_operation_id(durable_pos) != Some(operation_id) {
            return refuse(CutoverPrepareRefusalClassV1::NotAtPredecessor, false);
        }
        let marker = OnlineMigrationPreparedMarkerV1::new(
            operation_id,
            history.lineage(),
            stream_epoch,
            attempt,
            composed,
        )
        .map_err(|_| corrupt())?;

        let active = self.active.as_ref().ok_or_else(corrupt)?;
        let run_prepare = || -> Result<Result<(), ()>, StorageError> {
            match active.stage.prepare_follower_cutover(
                applier,
                &active.required_projections,
                &marker,
            ) {
                Ok(()) => Ok(Ok(())),
                Err(_) => Ok(Err(())),
            }
        };
        let locked_outcome = if let Some(vote) = vote {
            vote.under_report_lock(|voted| {
                let persisted = match voted {
                    Some(v) => crate::cutover_report_lock::PersistedVote::MapsTo(v),
                    None => crate::cutover_report_lock::PersistedVote::Unvoted,
                };
                if !persisted.admits_follower_epoch(stream_epoch) {
                    return Ok(None);
                }
                run_prepare().map(Some)
            })?
        } else {
            Some(run_prepare()?)
        };
        match locked_outcome {
            None => refuse(CutoverPrepareRefusalClassV1::VoteAboveStreamEpoch, false),
            Some(Ok(())) => Ok(FollowerPrepareOutcome::Prepared(Box::new(marker))),
            Some(Err(())) => {
                // Decision 8: on trial failure, leave readiness, discard the
                // divergent stage, and report `TrialFailed` (caller degrades
                // health). Remember the refused operation so subsequent frames
                // do not silently re-stage it into repeated withdrawals.
                self.active = None;
                self.refused_operation = Some(operation_id);
                let _ =
                    discard_follower_online_migration_stage(applier.database_path(), operation_id);
                refuse(CutoverPrepareRefusalClassV1::TrialFailed, true)
            }
        }
    }

    /// Acts on a `CutoverHeld` notice under ADR-0387's report lock (`ADR-0380`
    /// decisions 8 and 10): verifies the vote still admits the marker's epoch,
    /// commits `C` on the stage, renames, and reopens the successor. The
    /// caller replays projections on the successor, deletes the marker,
    /// publishes reads, and only then acknowledges `C`.
    pub(crate) fn apply_cutover_held_notice(
        &mut self,
        mut applier: RedbFollowerApplier,
        held: CutoverAttemptV1,
        vote: Option<&riffdb_commit::ControlVoteCell>,
        startup_inputs: &StartupValidationInputs,
        cancellation: &Arc<AtomicBool>,
    ) -> Result<FollowerHeldApplyOutcome, StorageError> {
        let follower_db_path = applier.database_path().to_path_buf();
        let Some(marker) = read_active_follower_prepared_marker(&follower_db_path)? else {
            return Ok(FollowerHeldApplyOutcome::NotPrepared(applier));
        };
        let pos = marker.cutover().position();
        if held.operation_id != marker.operation_id()
            || held.attempt != marker.attempt()
            || held.cutover_sequence.get() != pos.sequence().get()
            || held.cutover_history_hash != pos.history_hash()
        {
            return Ok(FollowerHeldApplyOutcome::NotPrepared(applier));
        }
        let notice = CutoverHeldNoticeV1::new(marker.operation_id(), marker.attempt(), pos);
        let durable_pos = applier.drain_journal()?.tail();
        // Silent-at-`C` follower learning `C` is held (`ADR-0380` decision 14):
        // check the vote under the report lock and let caller replay/delete
        // marker/publish reads.
        if durable_pos == marker.cutover().position() {
            let admitted = vote.is_none_or(|cell| {
                cell.under_report_lock(|voted| {
                    let persisted = match voted {
                        Some(v) => crate::cutover_report_lock::PersistedVote::MapsTo(v),
                        None => crate::cutover_report_lock::PersistedVote::Unvoted,
                    };
                    persisted.admits_follower_epoch(marker.epoch())
                })
            });
            if !admitted {
                return Ok(FollowerHeldApplyOutcome::VoteFenced(applier));
            }
            return Ok(FollowerHeldApplyOutcome::Activated {
                applier,
                covered: durable_pos,
                operation_id: marker.operation_id(),
            });
        }
        if durable_pos != marker.cutover().predecessor() {
            return Ok(FollowerHeldApplyOutcome::NotPrepared(applier));
        }
        self.ensure_resumed_stage_at_position(&applier, durable_pos)?;
        let Some(active) = self.active.as_ref() else {
            return Ok(FollowerHeldApplyOutcome::NotPrepared(applier));
        };
        if active.prepare.operation_id() != marker.operation_id() {
            return Ok(FollowerHeldApplyOutcome::NotPrepared(applier));
        }
        #[cfg(feature = "test-fixtures")]
        if std::env::var("RIFFDB_ONLINE_CUTOVER_EDGE").as_deref()
            == Ok("follower-held-before-commit")
        {
            std::process::exit(91);
        }
        let commit_res = if let Some(vote) = vote {
            vote.under_report_lock(|voted| {
                let persisted = match voted {
                    Some(v) => crate::cutover_report_lock::PersistedVote::MapsTo(v),
                    None => crate::cutover_report_lock::PersistedVote::Unvoted,
                };
                if !persisted.admits_follower_epoch(marker.epoch()) {
                    return Ok(None);
                }
                let point = active
                    .stage
                    .commit_prepared_follower_cutover(
                        &applier,
                        &active.required_projections,
                        &notice,
                    )
                    .map_err(|_| corrupt())?;
                active.stage.checkpoint_for_cutover()?;
                Ok(Some(point))
            })?
        } else {
            let point = active
                .stage
                .commit_prepared_follower_cutover(&applier, &active.required_projections, &notice)
                .map_err(|_| corrupt())?;
            active.stage.checkpoint_for_cutover()?;
            Some(point)
        };
        let Some(cutover_point) = commit_res else {
            return Ok(FollowerHeldApplyOutcome::VoteFenced(applier));
        };
        let active = self.active.take().ok_or_else(corrupt)?;
        let _ = active.stage.into_ports();
        let commit_profile = applier.commit_profile();
        let extent_profile = applier.extent_profile();
        let verified_store = applier.drain_journal()?;
        applier.close()?;
        riffdb_storage_redb::publish_follower_online_migration_stage_at_history(
            &follower_db_path,
            marker.operation_id(),
            verified_store,
        )?;
        #[cfg(feature = "test-fixtures")]
        if std::env::var("RIFFDB_ONLINE_CUTOVER_EDGE").as_deref() == Ok("follower-after-rename") {
            std::process::exit(91);
        }
        let reopened = open_redb_follower_startup_with_profiles_cancellable(
            &follower_db_path,
            startup_inputs.clone(),
            commit_profile,
            extent_profile,
            Arc::clone(cancellation),
        )
        .map_err(map_startup_err)?;
        let mut new_applier = reopened.applier;
        let covered = new_applier.resume_stream()?;
        if covered != cutover_point {
            return Err(corrupt());
        }
        Ok(FollowerHeldApplyOutcome::Activated {
            applier: new_applier,
            covered,
            operation_id: marker.operation_id(),
        })
    }

    /// Returns `true` when a prepared follower online migration stage still has
    /// remaining backfill batches to execute incrementally between frames (F-48).
    #[must_use]
    pub(crate) fn has_pending_backfill(&self) -> bool {
        self.pending_snapshot.is_some()
            || self
                .active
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
        let _ = self.poll_pending_snapshot(cancellation)?;
        if self.pending_snapshot.is_some() {
            return Ok(true);
        }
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
                let target = applier.journal_tail_position()?;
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
        let pre_frame_point = applier.journal_tail_position()?;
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
        let _ = self.poll_pending_snapshot(cancellation)?;
        if abort_in_frame.is_some() && abort_in_frame == self.refused_operation {
            self.refused_operation = None;
        }
        if let Some(pending) = self.pending_snapshot.as_mut() {
            if abort_in_frame == Some(pending.prepare.operation_id()) {
                self.abort_pending_snapshot();
                return Ok(FollowerMigrationApplyOutcome::Applied {
                    applier,
                    covered: applied,
                    swapped_generation: false,
                });
            }
            for frame in frames {
                let Err(err) = pending.buffer_delta_receipts(frame.receipts()) else {
                    continue;
                };
                if err.kind() == StorageErrorKind::LimitExceeded {
                    let prepare = pending.prepare.clone();
                    self.abort_pending_snapshot();
                    if let Ok(FollowerStageOpen::Snapshotting(restarted)) =
                        open_or_start_follower_stage(&applier, prepare, applied, applied)
                    {
                        self.pending_snapshot = Some(*restarted);
                    }
                    return Ok(FollowerMigrationApplyOutcome::Applied {
                        applier,
                        covered: applied,
                        swapped_generation: false,
                    });
                }
                return Err(err);
            }
            return Ok(FollowerMigrationApplyOutcome::Applied {
                applier,
                covered: applied,
                swapped_generation: false,
            });
        }
        if self.active.is_none()
            && !self.checked_persisted_prepares
            && let Ok(active_prepares) = applier.read_active_online_migration_prepares_sync()
        {
            if let Some(prepare) = active_prepares.into_iter().next() {
                if abort_in_frame != Some(prepare.operation_id())
                    && self.refused_operation != Some(prepare.operation_id())
                {
                    match open_or_start_follower_stage(&applier, prepare, pre_frame_point, applied)
                    {
                        Ok(FollowerStageOpen::Active {
                            stage,
                            already_covers_applied,
                        }) => {
                            // Proactively resume bounded incremental backfill after a
                            // follower restart instead of deferring all work to cutover (F-48).
                            resumed_already_covers_frame = already_covers_applied;
                            self.active = Some(*stage);
                        }
                        Ok(FollowerStageOpen::Snapshotting(pending)) => {
                            self.pending_snapshot = Some(*pending);
                            resumed_already_covers_frame = true;
                        }
                        Err(_) => {}
                    }
                }
            } else {
                self.checked_persisted_prepares = true;
            }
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
                        match open_or_start_follower_stage(&applier, prepare, applied, applied) {
                            Ok(FollowerStageOpen::Active { stage, .. }) => {
                                self.active = Some(*stage);
                            }
                            Ok(FollowerStageOpen::Snapshotting(pending)) => {
                                self.pending_snapshot = Some(*pending);
                            }
                            Err(_) => {}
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
                self.checked_persisted_prepares = false;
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
            let pre_frame_point = applier.journal_tail_position()?;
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
                    self.abort_pending_snapshot();
                    applier.drain_journal()?;
                    match open_or_start_follower_stage(&applier, prepare, pre_frame_point, applied)?
                    {
                        FollowerStageOpen::Snapshotting(pending) => {
                            self.pending_snapshot = Some(*pending);
                        }
                        FollowerStageOpen::Active { mut stage, .. } => {
                            match advance_follower_backfill(
                                &mut stage,
                                cancellation,
                                Some((MAX_FOLLOWER_BACKFILL_BATCHES_PER_STEP, slice_time_budget)),
                            )? {
                                BackfillAdvanceOutcome::InProgress => {
                                    self.active = Some(*stage);
                                }
                                BackfillAdvanceOutcome::ReadyForCatchUp => {
                                    if drain_pending_delta_receipts(
                                        &mut stage,
                                        applied,
                                        cancellation,
                                    )? {
                                        self.active = Some(*stage);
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
                                        self.active = Some(*stage);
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

        let _ = self.poll_pending_snapshot(cancellation)?;
        if let Some(pending) = self.pending_snapshot.as_mut() {
            if pending.prepare.operation_id() != cutover.operation_id() {
                return Err(corrupt());
            }
            let pre_cutover_point = applier.journal_tail_position()?;
            let prefix_applied = if cutover_idx > 0 {
                let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
                let prefix_frame =
                    ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                        .map_err(|_| corrupt())?;
                let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                let applied = applier.apply_frame(&prefix_bytes)?;
                let _ = applier.drain_journal()?;
                pending.buffer_delta_receipts(prefix_receipts_slice)?;
                applied_prefix_point = Some(applied);
                applied
            } else {
                pre_cutover_point
            };
            #[cfg(feature = "test-fixtures")]
            observe_follower_backfill(FollowerBackfillTestPoint::CutoverPendingBackfill);
            return Ok(FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                applier,
                prefix_applied: applied_prefix_point,
                pending_cutover_bytes: pending_cutover_frame_bytes(prefix_applied)?,
            });
        }

        if self.active.is_none() {
            let pre_cutover_point = applier.drain_journal()?.tail();
            let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
            let prefix_applied = if cutover_idx > 0 {
                let prefix_frame =
                    ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                        .map_err(|_| corrupt())?;
                let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                let applied = applier.apply_frame(&prefix_bytes)?;
                applier.drain_journal()?;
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
            let (mut active_stage, already_covers_prefix) = match open_or_start_follower_stage(
                &applier,
                prepare,
                pre_cutover_point,
                prefix_applied,
            )? {
                FollowerStageOpen::Snapshotting(pending) => {
                    self.pending_snapshot = Some(*pending);
                    #[cfg(feature = "test-fixtures")]
                    observe_follower_backfill(FollowerBackfillTestPoint::CutoverPendingBackfill);
                    return Ok(FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                        applier,
                        prefix_applied: applied_prefix_point,
                        pending_cutover_bytes: pending_cutover_frame_bytes(prefix_applied)?,
                    });
                }
                FollowerStageOpen::Active {
                    stage,
                    already_covers_applied,
                } => (*stage, already_covers_applied),
            };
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
                let pre_cutover_point = applier.journal_tail_position()?;
                let prefix_applied = if cutover_idx > 0 {
                    let prefix_receipts_slice = &frame.receipts()[..cutover_idx];
                    let prefix_frame =
                        ChangelogFrameV3::new(frame.binding(), prefix_receipts_slice.to_vec())
                            .map_err(|_| corrupt())?;
                    let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
                    let applied = applier.apply_frame(&prefix_bytes)?;
                    let _ = applier.drain_journal()?;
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
        // so `CATALOG_ACTIVE` flips to `v2` before startup validation.
        let cutover_point = {
            let point = active
                .stage
                .apply_replicated_cutover_receipt_on_follower_stage(
                    &active.required_projections,
                    &frame.receipts()[cutover_idx],
                )
                .map_err(|_| corrupt())?;
            active.stage.checkpoint_for_cutover()?;
            let _ = active.stage.into_ports();
            point
        };

        // A marker from an earlier attempt no longer describes the store
        // (its P is behind the store's tail); the rename's recheck would
        // otherwise refuse a C that arrived as a frame (`ADR-0380` decision 12).
        discard_stale_markers_after_frame(&applier, std::iter::once(cutover.operation_id()))?;
        // Close v1 applier, atomically swap stage -> follower_db, and reopen validated v2 follower applier.
        let commit_profile = applier.commit_profile();
        let extent_profile = applier.extent_profile();
        let verified_store = applier.drain_journal()?;
        applier.close()?;
        riffdb_storage_redb::publish_follower_online_migration_stage_at_history(
            &follower_db_path,
            cutover.operation_id(),
            verified_store,
        )?;

        let reopened = open_redb_follower_startup_with_profiles_cancellable(
            &follower_db_path,
            startup_inputs.clone(),
            commit_profile,
            extent_profile,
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
        // ADR-0415 decision 3 / ADR-0422 decision 4: the stage's cutover commit,
        // or the tail frame's journal sync, binds the durable tail to `covered`.
        if new_applier.journal_tail_position()? != covered {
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
    let history = applier.journal_tail_history()?;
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

enum FollowerStageOpen {
    Active {
        stage: Box<ActiveFollowerMigrationStage>,
        already_covers_applied: bool,
    },
    Snapshotting(Box<PendingFollowerMigrationSnapshot>),
}

fn open_or_start_follower_stage(
    applier: &RedbFollowerApplier,
    prepare: OnlineMigrationPrepareV1,
    pre_frame_point: ChangelogHistoryPointV3,
    applied_point: ChangelogHistoryPointV3,
) -> Result<FollowerStageOpen, StorageError> {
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
        let store = RedbFollowerStore::open_with_commit_profile(
            &resumed_path,
            riffdb_storage_redb::RedbCommitProfile::Hardened,
        )?;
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
    let spill_path =
        follower_online_migration_delta_spill_path(applier.database_path(), prepare.operation_id());
    let _ = std::fs::remove_file(&spill_path);
    if let Some(mut resumed) = stage {
        resumed.set_backfill_checkpoint_interval(64);
        return Ok(FollowerStageOpen::Active {
            stage: Box::new(ActiveFollowerMigrationStage {
                prepare,
                plan,
                stage: resumed,
                required_projections,
                backfill_complete,
                pending_delta_receipts: Vec::new(),
                pending_delta_bytes: 0,
                spill_path,
                spilled_bytes: 0,
            }),
            already_covers_applied,
        });
    }

    // Fresh snapshot: pin an MVCC read transaction synchronously (<1ms) and
    // materialize the stage on a background thread so multi-GB follower stores
    // never stall replication frame applies or quorum acknowledgements.
    let snapshot = applier.capture_online_migration_snapshot()?;
    let cancel = Arc::new(AtomicBool::new(false));
    let worker_cancel = Arc::clone(&cancel);
    let op_id = prepare.operation_id();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::Builder::new()
        .name("follower-mig-snap".into())
        .spawn(move || {
            #[cfg(feature = "test-fixtures")]
            let _ = observe_follower_backfill(FollowerBackfillTestPoint::SnapshotMaterialize);
            let res = snapshot.materialize_stage(op_id, &worker_cancel);
            let _ = tx.send(res);
        })
        .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
    Ok(FollowerStageOpen::Snapshotting(Box::new(
        PendingFollowerMigrationSnapshot {
            prepare,
            plan: Some(plan),
            anchor_point: applied_point,
            database_path: applier.database_path().to_path_buf(),
            pending_delta_receipts: Vec::new(),
            pending_delta_bytes: 0,
            spill_path,
            spilled_bytes: 0,
            cancel,
            receiver: rx,
            worker: Some(worker),
        },
    )))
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
