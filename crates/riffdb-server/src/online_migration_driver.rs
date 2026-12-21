//! Online catch-up contract migration background driver and `<500ms` cutover
//! coordinator (`ADR-0352`, `MIG-015`, `MIG-021`, `MIG-022`, `MIG-023`).

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use riffdb_catalog::{
    MigrationFinding, ValidatedContractBundle, ValidatedMigrationPlan, migration_finding_code,
};
use riffdb_commit::{
    MigrationBackfillStepOutcome, MigrationCoordinator, MigrationDeltaCatchUpApplier,
    MigrationDeltaCatchUpTracker, MigrationDeltaStepOutcome,
};
use riffdb_contract_ir::MigrationBundleV1;
use riffdb_storage_api::{
    BackupBuildMetadataV1, ChangelogHistoryPointV3, ContractMigrationReceiptFailureV1,
    OnlineMigrationDeltaStagePort, OnlineMigrationPhaseV1,
};
use riffdb_storage_redb::{
    RedbCommitProfile, RedbContractMigrationStage, RedbOnlineMigrationController, RedbSharedPorts,
};
use riffdb_types::{ContractMigrationOperationId, ContractMigrationValidationDigest, ProjectionId};

use crate::maintenance_adapter::SharedMaintenanceStorage;
use crate::projection_worker::MigrationProjectionBuilder;

/// After this many consecutive cutover attempts ended before activating, the
/// driver pauses the migration with the last cause in its status (`ADR-0380`
/// Amendment 3 item 6). A constant: nothing configures it.
pub(crate) const MAX_CONSECUTIVE_ENDED_CUTOVER_ATTEMPTS: u32 = 10;

/// Converged online stage state ready for `<500ms` final delta replay and swap
/// behind `CutoverHoldGate` (`ADR-0352` Decision 1.4).
pub(crate) struct PreparedOnlineMigrationCutover {
    pub(crate) operation_id: ContractMigrationOperationId,
    pub(crate) plan: ValidatedMigrationPlan,
    pub(crate) required_projections: Vec<ProjectionId>,
    pub(crate) validation_digest: ContractMigrationValidationDigest,
    /// Consecutive cutover attempts that ended before activating, counted in
    /// memory since the process started or the migration last resumed
    /// (`ADR-0380` Amendment 3 item 6).
    pub(crate) ended_attempts: u32,
    /// The worker's handle, holding the converged source stage it left open
    /// for the cutover (Amendment 3 item 2).
    pub(crate) handover: StageHandover,
}

/// The converged source stage a catch-up worker left open for the cutover
/// (`ADR-0380` Amendment 3 item 2). The cutover takes it; a stop request
/// before then closes it, and so does dropping this unused.
pub(crate) struct StageHandover(Arc<OnlineWorkerSyncHandle>);

impl StageHandover {
    /// The open stage, unless a stop request closed it first.
    pub(crate) fn take(&self) -> Option<Box<RedbContractMigrationStage>> {
        self.0.take_handed_stage()
    }
}

impl Drop for StageHandover {
    fn drop(&mut self) {
        drop(self.0.take_handed_stage());
    }
}

/// Outcome of the non-blocking background `Snapshotting -> Backfilling -> CatchingUp` worker.
pub(crate) enum OnlineMigrationBackgroundOutcome {
    /// Stage converged (`lag <= 32`) and is ready for `CuttingOver`.
    ReadyForCutover(Box<PreparedOnlineMigrationCutover>),
    /// Operator paused the migration; V3 hold and sibling stage remain intact.
    Paused,
    /// Migration aborted or failed closed cleanly without disrupting `v1`.
    TerminalWithoutCutover {
        operation_id: ContractMigrationOperationId,
    },
}

/// Outcome of the pre-swap final delta replay + `ContractMigrationCutover` commit
/// inside `CuttingOver` while `v1` is held quiescent behind `CutoverHoldGate`.
pub(crate) enum OnlineCutoverStageOutcome {
    /// Final delta frames replayed, `C` composed at `P` and the receipt
    /// durably `Proposed`; nothing is committed yet (`ADR-0380` decision 7).
    Proposed(Box<crate::online_cutover_proposal::ProposedOnlineCutover>),
    /// The attempt's hold deadline passed before `Proposed` (`ADR-0380`
    /// Amendment 3 item 3): nothing is durable, the receipt stays
    /// `CatchingUp`, and the parked callers proceed on `v1`.
    DeadlineBeforeProposal,
    /// Operator paused the online migration before `CuttingOver` began; keep `v1`
    /// running and keep migration exclusion held.
    PausedKeepV1,
    /// A final-delta transform/constraint/pending-admission check failed closed;
    /// stage and V3 hold were cleaned up and `v1` remains live and untouched.
    FailedClosedKeepV1,
    /// Control-plane admission ended or the persisted vote moved away from the
    /// primary's epoch before `Proposed` became durable (`ADR-0380` decision
    /// 13): nothing was proposed and backstops were released.
    AdmissionLost,
}

/// Drives `Snapshotting -> Backfilling -> CatchingUp` synchronously on a blocking
/// worker thread without draining or blocking live `v1` reads or writes (`MIG-021`, `MIG-022`).
#[expect(
    clippy::too_many_arguments,
    reason = "online catch-up worker binds maintenance storage, shared ports, operation identity, commit profile, build metadata, cancellation, sync handle, and the ended-attempt count"
)]
pub(crate) fn drive_online_migration_to_convergence(
    maintenance_storage: &SharedMaintenanceStorage,
    shared_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
    commit_profile: RedbCommitProfile,
    build: &BackupBuildMetadataV1,
    cancel: &AtomicBool,
    sync_handle: &Arc<OnlineWorkerSyncHandle>,
    ended_attempts: u32,
    cutover_quorum: Option<&crate::cutover_quorum::CutoverQuorum>,
) -> Result<OnlineMigrationBackgroundOutcome, ()> {
    let (mut receipt, candidate_bytes, migration_bytes) = {
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        let Some(receipt) = maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ())?
        else {
            return Err(());
        };
        if receipt.current_phase().is_terminal() {
            return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id });
        }
        if receipt.current_phase() == OnlineMigrationPhaseV1::Paused {
            return Ok(OnlineMigrationBackgroundOutcome::Paused);
        }
        let (cand, mig) = maintenance
            .read_online_contract_migration_artifacts(operation_id)
            .map_err(|_| ())?;
        (receipt, cand, mig)
    };

    let plan = match reconstruct_online_plan(shared_ports, &candidate_bytes, &migration_bytes) {
        Ok(plan)
            if plan.parent_bundle_hash() == receipt.artifacts().parent()
                && plan.candidate_bundle_hash() == receipt.artifacts().candidate()
                && plan.migration_bundle_hash() == receipt.artifacts().migration() =>
        {
            plan
        }
        _ => {
            fail_closed_locked(
                maintenance_storage,
                shared_ports,
                operation_id,
                ContractMigrationReceiptFailureV1::ArtifactMismatch,
                None,
            )?;
            return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id });
        }
    };

    if receipt.current_phase() == OnlineMigrationPhaseV1::Snapshotting {
        if cancel.load(Ordering::Acquire) {
            return Err(());
        }
        if let Some(reason) = sync_handle.stop_reason() {
            return Ok(honor_stop_request(
                maintenance_storage,
                shared_ports,
                operation_id,
                reason,
            ));
        }
        let snapshot_res = (|| -> Result<
            riffdb_storage_api::OnlineContractMigrationReceiptV1,
            riffdb_storage_api::StorageError,
        > {
            let (backup_name, identity, history, current) = {
                let slot = maintenance_storage.read().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let maintenance = slot.ordinary_ref().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let cur = maintenance
                    .read_online_contract_migration_receipt(operation_id)?
                    .ok_or_else(|| {
                        riffdb_storage_api::StorageError::new(
                            riffdb_storage_api::StorageErrorKind::CorruptData,
                            None,
                        )
                    })?;
                if cur.current_phase() != OnlineMigrationPhaseV1::Snapshotting {
                    return Ok(cur);
                }
                let (candidate_bundle, migration_bundle) =
                    maintenance.read_online_contract_migration_artifacts(operation_id)?;
                shared_ports.emit_online_migration_prepare_v3(
                    cur.database_id(),
                    operation_id,
                    cur.input_hash(),
                    cur.artifacts(),
                    &candidate_bundle,
                    &migration_bundle,
                )?;
                let (backup_name, _, identity, history) = maintenance
                    .snapshot_online_contract_migration_backup(shared_ports, operation_id, build)?;
                (backup_name, identity, history, cur)
            };
            #[cfg(feature = "test-fixtures")]
            crate::online_cutover_probe::observe(
                crate::online_cutover_probe::OnlineCutoverTestPoint::AfterSnapshotBackupPublished,
                None,
            );
            let after_backup = if current.backup_manifest().is_none() {
                let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let slot = maintenance_storage.read().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let maintenance = slot.ordinary_ref().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let updated = current
                    .clone()
                    .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
                    .and_then(|r| r.with_backup(backup_name, identity))
                    .map_err(|_| {
                        riffdb_storage_api::StorageError::new(
                            riffdb_storage_api::StorageErrorKind::InvariantViolation,
                            None,
                        )
                    })?;
                maintenance.replace_online_contract_migration_receipt(&updated, &current)?;
                updated
            } else {
                current
            };
            let (_, stage_identity) = {
                let slot = maintenance_storage.read().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                let maintenance = slot.ordinary_ref().map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::Unavailable,
                        None,
                    )
                })?;
                maintenance.materialize_online_contract_migration_stage_paced(
                    operation_id,
                    riffdb_storage_redb::DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
                    |_, _| {
                        #[cfg(feature = "test-fixtures")]
                        crate::online_cutover_probe::observe(
                            crate::online_cutover_probe::OnlineCutoverTestPoint::SnapshotStageCopy,
                            None,
                        );
                        if cancel.load(Ordering::Acquire) || sync_handle.stop_reason().is_some() {
                            Err(riffdb_storage_api::StorageError::new(
                                riffdb_storage_api::StorageErrorKind::Unavailable,
                                None,
                            ))
                        } else {
                            Ok(())
                        }
                    },
                )?
            };
            let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| {
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                )
            })?;
            let slot = maintenance_storage.read().map_err(|_| {
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                )
            })?;
            let maintenance = slot.ordinary_ref().map_err(|_| {
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                )
            })?;
            let backfilling = after_backup
                .clone()
                .begin_backfilling(stage_identity)
                .map_err(|_| {
                    riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::InvariantViolation,
                        None,
                    )
                })?;
            maintenance.replace_online_contract_migration_receipt(&backfilling, &after_backup)?;
            Ok(backfilling)
        })();
        match snapshot_res {
            Ok(updated) => receipt = updated,
            Err(_) if cancel.load(Ordering::Acquire) => return Err(()),
            Err(_) if sync_handle.stop_reason().is_some() => {
                let reason = sync_handle
                    .stop_reason()
                    .unwrap_or(OnlineWorkerStopReason::Pause);
                return Ok(honor_stop_request(
                    maintenance_storage,
                    shared_ports,
                    operation_id,
                    reason,
                ));
            }
            Err(_)
                if matches!(
                    inspect_phase_locked(maintenance_storage, operation_id),
                    Ok(OnlineMigrationPhaseV1::Paused)
                ) =>
            {
                return Ok(OnlineMigrationBackgroundOutcome::Paused);
            }
            Err(err) => {
                let failure = match err.kind() {
                    riffdb_storage_api::StorageErrorKind::LimitExceeded
                    | riffdb_storage_api::StorageErrorKind::SequenceExhausted
                    | riffdb_storage_api::StorageErrorKind::HistoryPruned => {
                        ContractMigrationReceiptFailureV1::CapacityExhausted
                    }
                    _ => ContractMigrationReceiptFailureV1::DiskUnavailable,
                };
                fail_closed_locked(
                    maintenance_storage,
                    shared_ports,
                    operation_id,
                    failure,
                    None,
                )?;
                return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                    operation_id,
                });
            }
        }
    }

    if receipt.current_phase() == OnlineMigrationPhaseV1::Backfilling {
        let mut stage = {
            match open_stage_or_fail_closed(
                maintenance_storage,
                shared_ports,
                operation_id,
                commit_profile,
            )? {
                StageOpen::Opened(stage) => *stage,
                StageOpen::Paused => return Ok(OnlineMigrationBackgroundOutcome::Paused),
                StageOpen::Terminal => {
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
            }
        };
        stage.set_backfill_checkpoint_interval(64);
        let projection_ports = stage.projection_ports();
        let mut projections = MigrationProjectionBuilder::new(&plan, projection_ports);
        let mut last_progress_persisted: Option<Instant> = None;
        let mut latest_progress: Option<(u64, u64)> = None;
        const PROGRESS_PERSIST_INTERVAL: Duration = Duration::from_secs(2);
        loop {
            if cancel.load(Ordering::Acquire) {
                let _ = stage.flush_backfill_checkpoint();
                return Err(());
            }
            if let Some(reason) = sync_handle.stop_reason() {
                let _ = stage.flush_backfill_checkpoint();
                if let Some((checked_rows, changed_rows)) = latest_progress {
                    let _ = update_backfill_progress_locked(
                        maintenance_storage,
                        operation_id,
                        checked_rows,
                        changed_rows,
                    );
                }
                // Close the stage before the receipt changes: an abort discards it.
                drop(projections);
                drop(stage);
                return Ok(honor_stop_request(
                    maintenance_storage,
                    shared_ports,
                    operation_id,
                    reason,
                ));
            }
            match inspect_phase_locked(maintenance_storage, operation_id)? {
                OnlineMigrationPhaseV1::Paused => {
                    let _ = stage.flush_backfill_checkpoint();
                    return Ok(OnlineMigrationBackgroundOutcome::Paused);
                }
                phase if phase.is_terminal() => {
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
                OnlineMigrationPhaseV1::Backfilling => {}
                OnlineMigrationPhaseV1::CatchingUp => break,
                _ => return Err(()),
            }
            match MigrationCoordinator::backfill_step_with_projection_builder(
                &plan,
                &mut stage,
                &mut projections,
            ) {
                Ok(MigrationBackfillStepOutcome::BatchApplied {
                    checked_rows,
                    changed_rows,
                    ..
                }) => {
                    latest_progress = Some((checked_rows, changed_rows));
                    if last_progress_persisted
                        .is_none_or(|at| at.elapsed() >= PROGRESS_PERSIST_INTERVAL)
                    {
                        update_backfill_progress_locked(
                            maintenance_storage,
                            operation_id,
                            checked_rows,
                            changed_rows,
                        )?;
                        last_progress_persisted = Some(Instant::now());
                    }
                }
                Ok(MigrationBackfillStepOutcome::ReadyForCatchUp {
                    checked_rows,
                    changed_rows,
                    ..
                }) => {
                    stage.flush_backfill_checkpoint().map_err(|_| ())?;
                    update_backfill_progress_locked(
                        maintenance_storage,
                        operation_id,
                        checked_rows,
                        changed_rows,
                    )?;
                    let _receipt_guard =
                        maintenance_storage.lock_online_receipt().map_err(|_| ())?;
                    let slot = maintenance_storage.read().map_err(|_| ())?;
                    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
                    if let Some(cur) = maintenance
                        .read_online_contract_migration_receipt(operation_id)
                        .map_err(|_| ())?
                        && cur.current_phase() == OnlineMigrationPhaseV1::Paused
                    {
                        return Ok(OnlineMigrationBackgroundOutcome::Paused);
                    }
                    receipt = RedbOnlineMigrationController::transition_phase(
                        maintenance,
                        operation_id,
                        OnlineMigrationPhaseV1::CatchingUp,
                    )
                    .map_err(|_| ())?;
                    break;
                }
                Err(finding) => {
                    drop(projections);
                    drop(stage);
                    fail_closed_locked(
                        maintenance_storage,
                        shared_ports,
                        operation_id,
                        classify_online_migration_finding(&finding),
                        Some(finding.code()),
                    )?;
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
            }
        }
    }

    if receipt.current_phase() == OnlineMigrationPhaseV1::CatchingUp {
        let mut stage = {
            match open_stage_or_fail_closed(
                maintenance_storage,
                shared_ports,
                operation_id,
                commit_profile,
            )? {
                StageOpen::Opened(stage) => *stage,
                StageOpen::Paused => return Ok(OnlineMigrationBackgroundOutcome::Paused),
                StageOpen::Terminal => {
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
            }
        };
        let lineage = stage
            .stage_v3_history()
            .map_err(|_| ())?
            .ok_or(())?
            .lineage();
        let projection_ports = stage.projection_ports();
        let mut projections = MigrationProjectionBuilder::new(&plan, projection_ports);
        let mut tracker = MigrationDeltaCatchUpTracker::new();
        let mut last_catch_up_persisted: Option<(u64, u64, bool, Instant)> = None;
        const CATCH_UP_PERSIST_INTERVAL: Duration = Duration::from_secs(2);

        loop {
            if cancel.load(Ordering::Acquire) {
                return Err(());
            }
            if let Some(reason) = sync_handle.stop_reason() {
                // Close the stage before the receipt changes: an abort discards it.
                drop(projections);
                drop(stage);
                return Ok(honor_stop_request(
                    maintenance_storage,
                    shared_ports,
                    operation_id,
                    reason,
                ));
            }
            match inspect_phase_locked(maintenance_storage, operation_id)? {
                OnlineMigrationPhaseV1::Paused => {
                    return Ok(OnlineMigrationBackgroundOutcome::Paused);
                }
                phase if phase.is_terminal() => {
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
                OnlineMigrationPhaseV1::CatchingUp => {}
                _ => return Err(()),
            }

            let stage_point = stage.stage_delta_v3_point().map_err(|_| ())?;
            let slice = match shared_ports.read_online_migration_delta_slice(lineage, stage_point) {
                Ok(slice) => slice,
                Err(err) if err.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned => {
                    drop(projections);
                    drop(stage);
                    fail_closed_locked(
                        maintenance_storage,
                        shared_ports,
                        operation_id,
                        ContractMigrationReceiptFailureV1::StageCorrupt,
                        Some("RDB_MIG_HISTORY_PRUNED"),
                    )?;
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
                Err(_) => return Err(()),
            };

            match MigrationDeltaCatchUpApplier::apply_slice_with_projection_builder(
                &plan,
                &mut stage,
                slice,
                &mut tracker,
                &mut projections,
            ) {
                Ok(MigrationDeltaStepOutcome::CatchingUp {
                    delta_commits_applied,
                    lag_commits,
                    catch_up_lagging,
                    ..
                }) => {
                    let should_persist = match last_catch_up_persisted {
                        None => true,
                        Some((d, l, flag, at)) => {
                            (d, l, flag) != (delta_commits_applied, lag_commits, catch_up_lagging)
                                && at.elapsed() >= CATCH_UP_PERSIST_INTERVAL
                        }
                    };
                    if should_persist {
                        update_catch_up_progress_locked(
                            maintenance_storage,
                            operation_id,
                            delta_commits_applied,
                            lag_commits,
                            catch_up_lagging,
                        )?;
                        last_catch_up_persisted = Some((
                            delta_commits_applied,
                            lag_commits,
                            catch_up_lagging,
                            Instant::now(),
                        ));
                    }
                }
                Ok(MigrationDeltaStepOutcome::Converged {
                    delta_commits_applied,
                    lag_commits,
                    required_projections,
                    validation_digest,
                    ..
                }) => {
                    let ready_to_propose = match cutover_quorum {
                        Some(quorum) => proposal_ready(quorum, shared_ports, operation_id),
                        None => true,
                    };
                    let changed = last_catch_up_persisted.is_none_or(|(d, l, flag, _)| {
                        (d, l, flag) != (delta_commits_applied, lag_commits, false)
                    });
                    if ready_to_propose || changed {
                        update_catch_up_progress_locked(
                            maintenance_storage,
                            operation_id,
                            delta_commits_applied,
                            lag_commits,
                            false,
                        )?;
                        last_catch_up_persisted =
                            Some((delta_commits_applied, lag_commits, false, Instant::now()));
                    }
                    // `ADR-0380` decision 2: under quorum acknowledgement the
                    // primary proposes only once enough followers are ready
                    // inside the lag bound; until then the stage keeps
                    // catching up, open.
                    if !ready_to_propose {
                        sync_handle
                            .wait_retry_delay(crate::cutover_quorum::READINESS_RECHECK, cancel);
                        continue;
                    }
                    #[cfg(feature = "test-fixtures")]
                    observe_readiness_lag(
                        shared_ports,
                        cutover_quorum.and_then(|quorum| quorum.acknowledged_points()),
                    );
                    drop(projections);
                    // `ADR-0380` Amendment 3 item 2: the converged stage is
                    // handed to the cutover open, and the journal suffix is
                    // checkpointed now, so the hold opens with neither left
                    // to do but the frames since. A pause or abort before the
                    // cutover takes the stage closes it.
                    shared_ports
                        .flush_journal_checkpoint_for_online_cutover()
                        .map_err(|_| ())?;
                    sync_handle.hand_over_stage(stage);
                    return Ok(OnlineMigrationBackgroundOutcome::ReadyForCutover(Box::new(
                        PreparedOnlineMigrationCutover {
                            operation_id,
                            plan,
                            required_projections,
                            validation_digest,
                            ended_attempts,
                            handover: StageHandover(Arc::clone(sync_handle)),
                        },
                    )));
                }
                Err(finding) => {
                    drop(projections);
                    drop(stage);
                    fail_closed_locked(
                        maintenance_storage,
                        shared_ports,
                        operation_id,
                        classify_online_migration_finding(&finding),
                        Some(finding.code()),
                    )?;
                    return Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    });
                }
            }
        }
    }

    Err(())
}

/// Closed millisecond sub-phase timings inside
/// [`propose_online_stage_under_cutover_hold`], emitted only when an attempt
/// ends before activating.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StageProposalTimings {
    pub(crate) in_phase: &'static str,
    pub(crate) flush_ms: u64,
    pub(crate) open_ms: u64,
    pub(crate) delta_ms: u64,
    pub(crate) converged_ms: u64,
    pub(crate) compose_ms: u64,
}

impl Default for StageProposalTimings {
    fn default() -> Self {
        Self {
            in_phase: "none",
            flush_ms: 0,
            open_ms: 0,
            delta_ms: 0,
            converged_ms: 0,
            compose_ms: 0,
        }
    }
}

fn elapsed_stage_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Replays the final `<= 32` delta frames `(stage_seq .. final_seq]` while `v1`
/// is held quiescent behind `CutoverHoldGate`, composes `ContractMigrationCutover`
/// at the final tail `P` and proposes it (`ADR-0380` decision 7, `MIG-022`).
/// Each step stops at the attempt's hold deadline, which ends the attempt
/// before `Proposed` with nothing durable (Amendment 3 items 1 and 3).
///
/// If any final delta row or pending-admission check fails, the sibling stage
/// fails closed before `v1` is closed, preserving `v1` availability with zero errors.
pub(crate) fn propose_online_stage_under_cutover_hold(
    maintenance_storage: &SharedMaintenanceStorage,
    v1_shared_ports: &RedbSharedPorts,
    prepared: PreparedOnlineMigrationCutover,
    commit_profile: RedbCommitProfile,
    deadline: crate::cutover_quorum::HoldDeadline,
    coordinator_seal: Option<&riffdb_commit::CoordinatorCutoverSealHandle>,
    timings: &mut StageProposalTimings,
) -> Result<OnlineCutoverStageOutcome, ()> {
    let operation_id = prepared.operation_id;
    let plan = prepared.plan;
    // Taken first, so every early return closes it.
    let handed_stage = prepared.handover.take();

    // Materialize any Group-durability journal suffix on quiescent v1 first:
    // P is read after it (decision 5).
    timings.in_phase = "stage_flush";
    let phase_started = Instant::now();
    v1_shared_ports
        .flush_journal_checkpoint_for_online_cutover()
        .map_err(|_| ())?;
    timings.flush_ms = elapsed_stage_ms(phase_started);
    if deadline.passed() {
        return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
    }

    timings.in_phase = "stage_open";
    let phase_started = Instant::now();
    if v1_shared_ports
        .has_pending_idempotency_admissions()
        .map_err(|_| ())?
    {
        fail_closed_locked(
            maintenance_storage,
            v1_shared_ports,
            operation_id,
            ContractMigrationReceiptFailureV1::PendingAdmission,
            Some(migration_finding_code::PENDING_ADMISSION),
        )?;
        return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1);
    }

    {
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        match maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ())?
        {
            Some(r) if r.current_phase() == OnlineMigrationPhaseV1::CatchingUp => {}
            Some(r) if r.current_phase() == OnlineMigrationPhaseV1::Paused => {
                return Ok(OnlineCutoverStageOutcome::PausedKeepV1);
            }
            Some(r) if r.current_phase().is_terminal() => {
                return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1);
            }
            _ => return Err(()),
        }
    }
    let mut stage = match handed_stage {
        Some(stage) => *stage,
        None => match open_stage_or_fail_closed(
            maintenance_storage,
            v1_shared_ports,
            operation_id,
            commit_profile,
        )? {
            StageOpen::Opened(stage) => *stage,
            StageOpen::Paused => return Ok(OnlineCutoverStageOutcome::PausedKeepV1),
            StageOpen::Terminal => return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1),
        },
    };
    timings.open_ms = elapsed_stage_ms(phase_started);

    timings.in_phase = "stage_delta";
    let delta_started = Instant::now();
    let lineage = stage
        .stage_v3_history()
        .map_err(|_| ())?
        .ok_or(())?
        .lineage();
    let projection_ports = stage.projection_ports();
    let mut projections = MigrationProjectionBuilder::new(&plan, projection_ports);
    let mut tracker = MigrationDeltaCatchUpTracker::new();

    let mut required_projections = prepared.required_projections;
    let mut validation_digest = prepared.validation_digest;
    let final_point: ChangelogHistoryPointV3;

    loop {
        let stage_point = stage.stage_delta_v3_point().map_err(|_| ())?;
        let slice = v1_shared_ports
            .read_online_migration_delta_slice(lineage, stage_point)
            .map_err(|_| ())?;
        let live_point = slice.live_point();
        if slice.transactions().is_empty() && stage_point == live_point {
            final_point = live_point;
            break;
        }
        // Amendment 3 item 1: no batch, the last one included, starts at or
        // after D, so the work past D is at most the one bounded batch
        // (<= 64 commits) already applying when it passes.
        if deadline.passed() {
            drop(projections);
            drop(stage);
            return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
        }
        match MigrationDeltaCatchUpApplier::apply_slice_with_projection_builder(
            &plan,
            &mut stage,
            slice,
            &mut tracker,
            &mut projections,
        ) {
            Ok(MigrationDeltaStepOutcome::CatchingUp {
                delta_commits_applied,
                lag_commits,
                catch_up_lagging,
                ..
            }) => {
                update_catch_up_progress_locked(
                    maintenance_storage,
                    operation_id,
                    delta_commits_applied,
                    lag_commits,
                    catch_up_lagging,
                )?;
                if deadline.passed() {
                    drop(projections);
                    drop(stage);
                    return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
                }
            }
            Ok(MigrationDeltaStepOutcome::Converged {
                stage_point: sp,
                live_point: lp,
                delta_commits_applied,
                lag_commits,
                required_projections: req_proj,
                validation_digest: digest,
            }) => {
                update_catch_up_progress_locked(
                    maintenance_storage,
                    operation_id,
                    delta_commits_applied,
                    lag_commits,
                    false,
                )?;
                required_projections = req_proj;
                validation_digest = digest;
                if sp == lp {
                    final_point = lp;
                    break;
                }
                if deadline.passed() {
                    drop(projections);
                    drop(stage);
                    return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
                }
            }
            Err(finding) => {
                drop(projections);
                drop(stage);
                fail_closed_locked(
                    maintenance_storage,
                    v1_shared_ports,
                    operation_id,
                    classify_online_migration_finding(&finding),
                    Some(finding.code()),
                )?;
                return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1);
            }
        }
    }

    drop(projections);
    timings.delta_ms = elapsed_stage_ms(delta_started);
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::AfterFinalTailCapture,
        None,
    );
    if deadline.passed() {
        drop(stage);
        return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
    }
    timings.in_phase = "stage_converged";
    let converged_started = Instant::now();
    let cutover = match MigrationDeltaCatchUpApplier::converged_cutover(
        &plan,
        &mut stage,
        final_point,
        required_projections.clone(),
        validation_digest,
    ) {
        Ok(cutover) => cutover,
        Err(finding) => {
            drop(stage);
            fail_closed_locked(
                maintenance_storage,
                v1_shared_ports,
                operation_id,
                classify_online_migration_finding(&finding),
                Some(finding.code()),
            )?;
            return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1);
        }
    };
    timings.converged_ms = elapsed_stage_ms(converged_started);
    if deadline.passed() {
        drop(stage);
        return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
    }

    // ADR-0380 decisions 7 and 13: compose C at P, verify under the report
    // lock that the primary's persisted vote still maps to its epoch, sync the
    // sidecar, then make the receipt Proposed. Nothing is committed on the
    // stage or the database.
    timings.in_phase = "stage_compose";
    let compose_started = Instant::now();
    let current_epoch = v1_shared_ports
        .observe_replication_source_progress_for_voters_v3(None)
        .map_err(|_| ())?
        .history()
        .lineage()
        .leadership_epoch();
    let (attempt, predecessor, cutover, composed) = {
        use crate::cutover_report_lock::{ControlReportLock as _, ProcessReportLock};
        let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        match maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ())?
        {
            Some(r) if r.current_phase() == OnlineMigrationPhaseV1::Paused => {
                return Ok(OnlineCutoverStageOutcome::PausedKeepV1);
            }
            Some(r) if r.current_phase().is_terminal() => {
                return Ok(OnlineCutoverStageOutcome::FailedClosedKeepV1);
            }
            _ => {}
        }
        if deadline.passed() {
            drop(stage);
            return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
        }
        // Decision 5: from the moment the receipt is `Proposed` the store
        // flag and the coordinator backstop refuse every authoritative write
        // but a primary fence and this attempt's withdrawal. They are set
        // first, so no unheld writer lands between `Proposed` and them; a
        // failed proposal leaves them set and the daemon fails closed.
        v1_shared_ports.seal_for_cutover_proposal();
        let coordinator_seal = coordinator_seal.ok_or(())?;
        coordinator_seal.seal_proposal();
        // Decision 13 (annex 4.2): write `Proposed` only under the report lock
        // while the persisted vote still maps to `current_epoch`.
        let vote_lost = std::sync::atomic::AtomicBool::new(false);
        let proposed_res = ProcessReportLock::current().with_vote(|vote| {
            if !vote.may_commit_primary_cutover_at(current_epoch) {
                vote_lost.store(true, Ordering::Release);
                return Ok(None);
            }
            // Amendment 3 items 1 and 3: D is checked again once C is
            // composed, before the sidecar and `Proposed` are written. Past it
            // nothing is durable and both backstops come off.
            RedbOnlineMigrationController::propose_cutover_in_time(
                maintenance,
                &stage,
                operation_id,
                &cutover,
                || {
                    #[cfg(feature = "test-fixtures")]
                    crate::online_cutover_probe::observe(
                        crate::online_cutover_probe::OnlineCutoverTestPoint::ComposedBeforeProposal,
                        None,
                    );
                    !deadline.passed()
                },
            )
            .map_err(|_| ())
        })?;
        if vote_lost.load(Ordering::Acquire) {
            v1_shared_ports.release_cutover_seal();
            coordinator_seal.unseal();
            drop(stage);
            return Ok(OnlineCutoverStageOutcome::AdmissionLost);
        }
        let Some((proposed, composed)) = proposed_res else {
            timings.compose_ms = elapsed_stage_ms(compose_started);
            v1_shared_ports.release_cutover_seal();
            coordinator_seal.unseal();
            drop(stage);
            return Ok(OnlineCutoverStageOutcome::DeadlineBeforeProposal);
        };
        timings.compose_ms = elapsed_stage_ms(compose_started);
        let predecessor = composed.predecessor();
        let position = composed.position();
        (
            proposed.proposal_attempt().ok_or(())?,
            predecessor,
            position,
            composed,
        )
    };
    Ok(OnlineCutoverStageOutcome::Proposed(Box::new(
        crate::online_cutover_proposal::ProposedOnlineCutover {
            operation_id,
            stage,
            required_projections,
            attempt,
            predecessor,
            cutover,
            composed,
            epoch: current_epoch,
        },
    )))
}

/// Whether enough followers are ready for `operation_id` against the
/// primary's published head and epoch (`ADR-0380` decision 2).
fn proposal_ready(
    quorum: &crate::cutover_quorum::CutoverQuorum,
    shared_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
) -> bool {
    // The snapshot is captured first, so the head read after it is at or
    // beyond its end; a member's frames are sized up to whichever is first.
    let Ok(snapshot) = shared_ports.published_changelog_snapshot_v3() else {
        return false;
    };
    shared_ports
        .observe_replication_source_progress_for_voters_v3(None)
        .is_ok_and(|progress| {
            let history = progress.history();
            let within_bytes = |after| {
                crate::cutover_quorum::lag_frame_bytes(
                    snapshot.as_ref(),
                    history.lineage(),
                    after,
                    history.tail(),
                    crate::cutover_quorum::READINESS_LAG_BOUND_SEQUENCES,
                    crate::cutover_quorum::READINESS_LAG_BOUND_BYTES,
                )
                .is_some()
            };
            quorum.ready(
                operation_id,
                history.tail(),
                history.lineage().leadership_epoch().get(),
                Instant::now(),
                &within_bytes,
            )
        })
}

/// Fixture-only: reports how far the slowest registered follower's
/// acknowledged position trails the head when the stage is ready to
/// propose, in sequences and frame bytes, for the readiness bound's
/// measurement (`CQA-009`). Nothing when no follower is registered. The
/// position is the health one: the in-memory point once the follower
/// acknowledged to this process, its persisted hold before (`ADR-0413`
/// Amendment 1 decision 5).
#[cfg(feature = "test-fixtures")]
fn observe_readiness_lag(
    shared_ports: &RedbSharedPorts,
    points: Option<&std::sync::Arc<crate::replication_source::AcknowledgedPoints>>,
) {
    let Ok(snapshot) = shared_ports.published_changelog_snapshot_v3() else {
        return;
    };
    let counted = points.map(|points| points.counted()).unwrap_or_default();
    let Ok(progress) = shared_ports.observe_replication_source_health_progress_v3(None, &counted)
    else {
        return;
    };
    let Some(oldest) = progress.oldest_acknowledged() else {
        return;
    };
    let history = progress.history();
    let sequences = history
        .tail()
        .sequence()
        .get()
        .saturating_sub(oldest.sequence().get());
    let bytes = crate::cutover_quorum::lag_frame_bytes(
        snapshot.as_ref(),
        history.lineage(),
        oldest,
        history.tail(),
        4_096,
        256 * 1024 * 1024,
    )
    .unwrap_or(u64::MAX);
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::ReadinessLag { sequences, bytes },
        None,
    );
}

pub(crate) fn reconstruct_online_plan(
    shared_ports: &RedbSharedPorts,
    candidate_bytes: &[u8],
    migration_bytes: &[u8],
) -> Result<ValidatedMigrationPlan, ()> {
    let candidate = ValidatedContractBundle::decode(candidate_bytes).map_err(|_| ())?;
    let migration = MigrationBundleV1::decode(migration_bytes).map_err(|_| ())?;
    ValidatedMigrationPlan::from_current_catalog_artifacts(shared_ports, candidate, migration)
        .map_err(|_| ())
}

pub(crate) fn classify_online_migration_finding(
    finding: &MigrationFinding,
) -> ContractMigrationReceiptFailureV1 {
    crate::maintenance_migration::classify_preflight_finding(*finding)
}

/// What became of a request to open the sibling stage.
enum StageOpen {
    Opened(Box<RedbContractMigrationStage>),
    /// The receipt is `Paused`; the stage and V3 hold stay as they are.
    Paused,
    /// The receipt is terminal, either already or because the open was refused.
    Terminal,
}

/// Opens the sibling stage, and fails the migration closed when storage
/// refuses the open (`MIG-020`).
///
/// A migration whose stage cannot be opened can never converge. Returning an
/// error here would end the worker and leave the receipt in a phase that
/// claims progress, with the V3 hold and the stage retained and every later
/// start-up resuming into the same refusal. The receipt becomes `FailedClosed`
/// instead, which releases both and leaves `v1` serving.
fn open_stage_or_fail_closed(
    maintenance_storage: &SharedMaintenanceStorage,
    shared_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
    commit_profile: RedbCommitProfile,
) -> Result<StageOpen, ()> {
    let refusal = {
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        match RedbOnlineMigrationController::open_stage(maintenance, operation_id, commit_profile) {
            Ok(stage) => return Ok(StageOpen::Opened(Box::new(stage))),
            Err(refusal) => refusal,
        }
    };
    // The receipt may have left the phases a stage is opened in.
    match inspect_phase_locked(maintenance_storage, operation_id)? {
        OnlineMigrationPhaseV1::Paused => return Ok(StageOpen::Paused),
        phase if phase.is_terminal() => return Ok(StageOpen::Terminal),
        _ => {}
    }
    let failure = match refusal.kind() {
        riffdb_storage_api::StorageErrorKind::CorruptData
        | riffdb_storage_api::StorageErrorKind::InvariantViolation
        | riffdb_storage_api::StorageErrorKind::IncompatibleFormat => {
            ContractMigrationReceiptFailureV1::StageCorrupt
        }
        _ => ContractMigrationReceiptFailureV1::DiskUnavailable,
    };
    fail_closed_locked(
        maintenance_storage,
        shared_ports,
        operation_id,
        failure,
        None,
    )?;
    Ok(StageOpen::Terminal)
}

fn inspect_phase_locked(
    maintenance_storage: &SharedMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
) -> Result<OnlineMigrationPhaseV1, ()> {
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    let receipt = maintenance
        .read_online_contract_migration_receipt(operation_id)
        .map_err(|_| ())?
        .ok_or(())?;
    Ok(receipt.current_phase())
}

fn update_backfill_progress_locked(
    maintenance_storage: &SharedMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
    checked_rows: u64,
    changed_rows: u64,
) -> Result<(), ()> {
    let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    let Some(current) = maintenance
        .read_online_contract_migration_receipt(operation_id)
        .map_err(|_| ())?
    else {
        return Err(());
    };
    if current.current_phase().is_terminal() {
        return Ok(());
    }
    RedbOnlineMigrationController::update_backfill_progress(
        maintenance,
        operation_id,
        checked_rows,
        changed_rows,
    )
    .map(|_| ())
    .map_err(|_| ())
}

fn update_catch_up_progress_locked(
    maintenance_storage: &SharedMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
    delta_commits_applied: u64,
    lag_commits: u64,
    catch_up_lagging: bool,
) -> Result<(), ()> {
    let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    let Some(current) = maintenance
        .read_online_contract_migration_receipt(operation_id)
        .map_err(|_| ())?
    else {
        return Err(());
    };
    if current.current_phase() != OnlineMigrationPhaseV1::CatchingUp {
        return Ok(());
    }
    let updated = current
        .clone()
        .with_catch_up_progress(delta_commits_applied, lag_commits, catch_up_lagging)
        .map_err(|_| ())?;
    maintenance
        .replace_online_contract_migration_receipt(&updated, &current)
        .map_err(|_| ())
}

fn fail_closed_locked(
    maintenance_storage: &SharedMaintenanceStorage,
    shared_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
    failure: ContractMigrationReceiptFailureV1,
    finding_code: Option<&str>,
) -> Result<(), ()> {
    let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    RedbOnlineMigrationController::fail_closed(
        maintenance,
        shared_ports,
        operation_id,
        failure,
        finding_code,
    )
    .map(|_| ())
    .map_err(|_| ())
}

/// Records an operator stop request the worker has observed, so the receipt
/// on disk matches the worker's exit whenever the worker stops (`F-143`).
///
/// The operator's control call may already have given up waiting; the request
/// is then honoured late rather than lost, and never leaves a non-`Paused`
/// receipt without a worker or a non-terminal receipt behind an abort. If the
/// receipt cannot be written the worker still stops with its previous outcome:
/// the receipt is unchanged, the migration claim stays held (it is released
/// only for a terminal receipt), and the operator's retry performs the write.
fn honor_stop_request(
    maintenance_storage: &SharedMaintenanceStorage,
    shared_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
    reason: OnlineWorkerStopReason,
) -> OnlineMigrationBackgroundOutcome {
    let unrecorded = match reason {
        OnlineWorkerStopReason::Pause => OnlineMigrationBackgroundOutcome::Paused,
        OnlineWorkerStopReason::Abort => {
            OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id }
        }
    };
    let recorded = (|| -> Result<OnlineMigrationPhaseV1, ()> {
        let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        let phase = maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ())?
            .ok_or(())?
            .current_phase();
        match (reason, phase) {
            (_, phase) if phase.is_terminal() => Ok(phase),
            (
                _,
                OnlineMigrationPhaseV1::CuttingOver
                | OnlineMigrationPhaseV1::Proposed
                | OnlineMigrationPhaseV1::Activating,
            ) => Err(()),
            (OnlineWorkerStopReason::Pause, OnlineMigrationPhaseV1::Paused) => Ok(phase),
            (OnlineWorkerStopReason::Pause, _) => {
                RedbOnlineMigrationController::pause(maintenance, operation_id)
                    .map(|receipt| receipt.current_phase())
                    .map_err(|_| ())
            }
            (OnlineWorkerStopReason::Abort, _) => {
                RedbOnlineMigrationController::abort(maintenance, shared_ports, operation_id)
                    .map(|receipt| receipt.current_phase())
                    .map_err(|_| ())
            }
        }
    })();
    match recorded {
        Ok(OnlineMigrationPhaseV1::Paused) => OnlineMigrationBackgroundOutcome::Paused,
        Ok(phase) if phase.is_terminal() => {
            OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id }
        }
        Ok(_) | Err(()) => unrecorded,
    }
}

/// Operator action requesting a clean stop of the background online worker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OnlineWorkerStopReason {
    Pause,
    Abort,
}

/// Synchronization handle allowing `PauseContractMigration` and
/// `AbortContractMigration` to stop the background stage worker deterministically
/// and wait until `<stage>.redb` is closed (`ADR-0352` Decision 3, `MIG-024`).
pub(crate) struct OnlineWorkerSyncHandle {
    operation_id: ContractMigrationOperationId,
    stop_reason: AtomicU8,
    finished: (Mutex<bool>, Condvar),
    wake: (Mutex<bool>, Condvar),
    /// The converged source stage the worker left open for the cutover
    /// (`ADR-0380` Amendment 3 item 2), until the cutover takes it or a stop
    /// request closes it.
    handed_stage: Mutex<Option<Box<RedbContractMigrationStage>>>,
}

impl OnlineWorkerSyncHandle {
    pub(crate) fn new(operation_id: ContractMigrationOperationId) -> Arc<Self> {
        Arc::new(Self {
            operation_id,
            stop_reason: AtomicU8::new(0),
            finished: (Mutex::new(false), Condvar::new()),
            wake: (Mutex::new(false), Condvar::new()),
            handed_stage: Mutex::new(None),
        })
    }

    /// Leaves the converged stage open for the cutover.
    fn hand_over_stage(&self, stage: RedbContractMigrationStage) {
        let mut slot = self
            .handed_stage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(Box::new(stage));
    }

    /// The stage the worker left open, if no stop request closed it.
    pub(crate) fn take_handed_stage(&self) -> Option<Box<RedbContractMigrationStage>> {
        self.handed_stage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Wakes a worker waiting out its retry delay.
    fn wake(&self) {
        if let Ok(mut woken) = self.wake.0.lock() {
            *woken = true;
            self.wake.1.notify_all();
        }
    }

    /// Waits out a proposal retry delay (`ADR-0380` decision 12), returning
    /// early on a stop request or cancellation.
    fn wait_retry_delay(&self, delay: Duration, cancel: &AtomicBool) {
        let deadline = Instant::now() + delay;
        let Ok(mut woken) = self.wake.0.lock() else {
            return;
        };
        while !*woken && self.stop_reason().is_none() && !cancel.load(Ordering::Acquire) {
            let now = Instant::now();
            if now >= deadline {
                return;
            }
            let Ok((guard, _)) = self.wake.1.wait_timeout(woken, deadline - now) else {
                return;
            };
            woken = guard;
        }
    }

    pub(crate) const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }

    pub(crate) fn stop_reason(&self) -> Option<OnlineWorkerStopReason> {
        match self.stop_reason.load(Ordering::Acquire) {
            1 => Some(OnlineWorkerStopReason::Pause),
            2 => Some(OnlineWorkerStopReason::Abort),
            _ => None,
        }
    }

    pub(crate) fn request_stop_and_wait(
        &self,
        reason: OnlineWorkerStopReason,
        timeout: Duration,
    ) -> bool {
        let code = match reason {
            OnlineWorkerStopReason::Pause => 1,
            OnlineWorkerStopReason::Abort => 2,
        };
        // Abort outranks Pause: a later Pause never downgrades a pending
        // Abort, and nothing withdraws a request once made.
        self.stop_reason.fetch_max(code, Ordering::AcqRel);
        self.wake();
        let deadline = Instant::now() + timeout;
        let Ok(mut done) = self.finished.0.lock() else {
            return false;
        };
        while !*done {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let Ok((guard, _)) = self.finished.1.wait_timeout(done, deadline - now) else {
                return false;
            };
            done = guard;
        }
        drop(done);
        // A worker that handed its stage over closes it here, as it closes
        // its stage before honouring the request itself.
        drop(self.take_handed_stage());
        true
    }

    /// Whether a stop request has been made that the worker has not yet
    /// honoured by stopping.
    pub(crate) fn has_unhonoured_stop_request(&self) -> bool {
        self.stop_reason().is_some() && !self.finished.0.lock().is_ok_and(|done| *done)
    }

    pub(crate) fn mark_finished(&self) {
        if let Ok(mut done) = self.finished.0.lock() {
            *done = true;
            self.finished.1.notify_all();
        }
    }
}

struct WorkerFinishedGuard {
    handle: Arc<OnlineWorkerSyncHandle>,
}

impl Drop for WorkerFinishedGuard {
    fn drop(&mut self) {
        self.handle.mark_finished();
    }
}

/// Handle to a running background online migration worker task.
pub(crate) struct RunningOnlineMigrationWorker {
    cancel: Arc<AtomicBool>,
    sync_handle: Arc<OnlineWorkerSyncHandle>,
    pub(crate) join: tokio::task::JoinHandle<Result<OnlineMigrationBackgroundOutcome, ()>>,
}

impl RunningOnlineMigrationWorker {
    /// Spawns the worker after `retry_delay`, the backoff after a withdrawn
    /// proposal (`ADR-0380` decision 12). A stop request or cancellation ends
    /// the wait early. Under quorum acknowledgement the converged stage waits
    /// for the followers' readiness in `cutover_quorum` (decision 2).
    #[expect(
        clippy::too_many_arguments,
        reason = "the worker binds maintenance storage, shared ports, operation identity, commit profile, build metadata, ended-attempt count, retry delay and the cutover quorum"
    )]
    pub(crate) fn spawn_after_delay(
        maintenance_storage: SharedMaintenanceStorage,
        shared_ports: RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
        commit_profile: RedbCommitProfile,
        build: BackupBuildMetadataV1,
        ended_attempts: u32,
        retry_delay: Duration,
        cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    ) -> Self {
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = Arc::clone(&cancel);
        let sync_handle = OnlineWorkerSyncHandle::new(operation_id);
        let worker_sync = Arc::clone(&sync_handle);
        let join = tokio::task::spawn_blocking(move || {
            let _guard = WorkerFinishedGuard {
                handle: Arc::clone(&worker_sync),
            };
            if !retry_delay.is_zero() {
                worker_sync.wait_retry_delay(retry_delay, &worker_cancel);
            }
            drive_online_migration_to_convergence(
                &maintenance_storage,
                &shared_ports,
                operation_id,
                commit_profile,
                &build,
                &worker_cancel,
                &worker_sync,
                ended_attempts,
                cutover_quorum.as_deref(),
            )
        });
        Self {
            cancel,
            sync_handle,
            join,
        }
    }

    pub(crate) fn sync_handle(&self) -> Arc<OnlineWorkerSyncHandle> {
        Arc::clone(&self.sync_handle)
    }

    pub(crate) async fn cancel_and_join(self) {
        self.cancel.store(true, Ordering::Release);
        self.sync_handle.wake();
        let _ = self.join.await;
    }
}
