//! Daemon integration for non-blocking online catch-up contract migrations and
//! `<500ms` in-place generation swaps behind `CutoverHoldGate` (`ADR-0352`).

use super::*;
use crate::cutover_hold_gate::CutoverHoldRoute;
use crate::cutover_quorum::HoldDeadline;
use crate::online_cutover_proposal::{
    ActivatingOnlineCutover, ActivationDecision, CutoverProposalSignal, CutoverWithdrawalCause,
    activate_held_cutover, commit_activated_cutover_on_stage, complete_on_successor,
    proposal_retry_delay, publish_activated_cutover, withdraw_proposed_cutover,
};
use crate::online_migration_driver::{
    MAX_CONSECUTIVE_ENDED_CUTOVER_ATTEMPTS, OnlineCutoverStageOutcome,
    OnlineMigrationBackgroundOutcome, PreparedOnlineMigrationCutover, RunningOnlineMigrationWorker,
    StageProposalTimings, propose_online_stage_under_cutover_hold,
};
use crate::startup::open_redb_startup_with_extent_profile;

/// How an attempt ended.
#[derive(Clone, Copy)]
enum CutoverSwap {
    /// `C` is committed on the stage under a durable `Activating` receipt:
    /// rename, open the successor, complete there.
    Activated,
    /// The attempt was withdrawn on the live predecessor.
    Withdrawn(CutoverWithdrawalCause),
    /// The final phase ended without an activation on the live predecessor.
    KeepV1(KeepV1Reason),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum KeepV1Reason {
    /// The hold deadline passed before `Proposed` (`ADR-0380` Amendment 3
    /// item 3): nothing was durable.
    DeadlineBeforeProposal,
    Paused,
    Terminal,
    /// The predecessor moved past `P` and refused the withdrawal: a fenced
    /// primary commits nothing after its fence but fence and hold receipts,
    /// so the receipt stays `Proposed` with the stage unpublished. Start-up
    /// resolution, or the promoted follower discarding its marker, ends it.
    Fenced,
    /// Control-plane admission ended or the persisted vote moved away from the
    /// proposing epoch while `Proposed` (`ADR-0380` decision 13): neither
    /// withdrawn nor activated; backstops cleared and parked callers released
    /// onto the service to receive admission loss.
    AdmissionLost,
}

impl CutoverSwap {
    const fn diagnostic_reason(self) -> &'static str {
        match self {
            Self::KeepV1(KeepV1Reason::DeadlineBeforeProposal) => "deadline_before_proposal",
            Self::Withdrawn(CutoverWithdrawalCause::Deadline) => "deadline",
            Self::Withdrawn(CutoverWithdrawalCause::Superseded) => "superseded",
            Self::Withdrawn(CutoverWithdrawalCause::PrepareRefused) => "prepare_refused",
            Self::Withdrawn(CutoverWithdrawalCause::MembershipChange) => "membership_change",
            Self::Withdrawn(CutoverWithdrawalCause::Pause) => "pause",
            Self::Withdrawn(CutoverWithdrawalCause::Abort) => "abort",
            Self::KeepV1(KeepV1Reason::Fenced) => "fenced",
            Self::KeepV1(KeepV1Reason::AdmissionLost) => "admission_lost",
            Self::KeepV1(KeepV1Reason::Paused) => "paused",
            Self::KeepV1(KeepV1Reason::Terminal) => "terminal",
            Self::Activated => "activated",
        }
    }
}

/// Closed millisecond timings for one cutover proposal attempt, emitted only
/// when the attempt ends before activating.
struct CutoverAttemptTimings {
    in_phase: &'static str,
    gate_drain_ms: u64,
    holds_ms: u64,
    audits_ms: u64,
    freeze_ms: u64,
    stage_ms: u64,
    stage: StageProposalTimings,
    settle_ms: u64,
}

impl Default for CutoverAttemptTimings {
    fn default() -> Self {
        Self {
            in_phase: "init",
            gate_drain_ms: 0,
            holds_ms: 0,
            audits_ms: 0,
            freeze_ms: 0,
            stage_ms: 0,
            stage: StageProposalTimings::default(),
            settle_ms: 0,
        }
    }
}

fn elapsed_ms(since: std::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn log_ended_cutover_attempt(
    swap: CutoverSwap,
    ended_before: u32,
    started: std::time::Instant,
    timings: &CutoverAttemptTimings,
) {
    let ended_attempts = ended_before.saturating_add(1);
    let total_ms = elapsed_ms(started);
    crate::operational_logging::diagnostics::emit(
        crate::operational_logging::diagnostics::Diagnostic::OnlineCutoverEnded {
            reason: swap.diagnostic_reason(),
            ended_attempts,
            in_phase: timings.in_phase,
            timings: [
                timings.gate_drain_ms,
                timings.holds_ms,
                timings.audits_ms,
                timings.freeze_ms,
                timings.stage_ms,
                timings.stage.flush_ms,
                timings.stage.open_ms,
                timings.stage.delta_ms,
                timings.stage.converged_ms,
                timings.stage.compose_ms,
                timings.settle_ms,
                total_ms,
            ],
        },
    );
}

/// What the proposal came to while the predecessor was still serving.
enum Settled {
    /// `Held(C)` and durably `Activating`, with the store and coordinator
    /// backstops set: the swap goes on.
    Activating(Box<ActivatingOnlineCutover>),
    /// The attempt ended on the live predecessor: no proposal was made, an
    /// operator's pause or abort withdrew it, or the predecessor moved past
    /// `P` (`ADR-0380` decisions 1, 12 and 16). Nothing closed, so nothing
    /// reopens.
    Ended(CutoverSwap),
}

/// Settles the proposal on the live predecessor. Under local
/// acknowledgement, or without replication, `Held(C)` is immediate (decision
/// 13). Under quorum acknowledgement the proposal waits, with writes parked,
/// for the followers' prepared reports until the hold deadline D, or the
/// quorum acknowledgement timeout from the wait's start if sooner (decisions
/// 1, 11 and 12, Amendment 3 item 1); a deadline or a refusal withdraws it.
/// A held attempt is then activated in the critical section of
/// [`activate_held_cutover`], unless an operator's pause or abort reached it
/// first, the predecessor committed past `P`, or D passed. Each of those is a
/// withdrawal committed on the predecessor, which keeps serving. Once
/// `Activating` is durable the gate is committed to the swap (Amendment 3
/// item 3).
#[expect(
    clippy::too_many_arguments,
    reason = "settling binds the maintenance controller, predecessor, signal, backstops, quorum, audits, gate, deadline and the stage outcome"
)]
async fn settle_on_live_predecessor(
    maintenance: &MaintenanceController,
    predecessor_ports: riffdb_storage_redb::RedbSharedPorts,
    signal: &Arc<CutoverProposalSignal>,
    coordinator_seal: Option<riffdb_commit::CoordinatorCutoverSealHandle>,
    cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    audits: &crate::proposal_audit::ProposalAuditDiversion,
    gate: &Arc<crate::cutover_hold_gate::CutoverHoldGate>,
    deadline: HoldDeadline,
    stage_outcome: OnlineCutoverStageOutcome,
) -> Result<Settled, ()> {
    let proposed = match stage_outcome {
        OnlineCutoverStageOutcome::Proposed(proposed) => proposed,
        OnlineCutoverStageOutcome::DeadlineBeforeProposal => {
            return Ok(Settled::Ended(CutoverSwap::KeepV1(
                KeepV1Reason::DeadlineBeforeProposal,
            )));
        }
        OnlineCutoverStageOutcome::PausedKeepV1 => {
            return Ok(Settled::Ended(CutoverSwap::KeepV1(KeepV1Reason::Paused)));
        }
        OnlineCutoverStageOutcome::FailedClosedKeepV1 => {
            return Ok(Settled::Ended(CutoverSwap::KeepV1(KeepV1Reason::Terminal)));
        }
        OnlineCutoverStageOutcome::AdmissionLost => {
            return Ok(Settled::Ended(CutoverSwap::KeepV1(
                KeepV1Reason::AdmissionLost,
            )));
        }
    };
    let operation_id = proposed.operation_id;
    let proposing_epoch = proposed.epoch;
    let coordinator_seal = coordinator_seal.ok_or(())?;
    let backstops = coordinator_seal.clone();
    let binding = match &cutover_quorum {
        Some(quorum) => {
            let (lineage, binding) = proposal_binding(&predecessor_ports, &proposed)?;
            if quorum.is_local_at_epoch(binding.epoch) {
                // ADR-0380 decision 13: local acknowledgement at this epoch
                // means `Held(C)` is immediate; ship nothing and do not wait.
                None
            } else {
                let frame_bytes = encode_proposed_cutover_frame(
                    lineage,
                    binding.predecessor,
                    &proposed.composed,
                )?;
                quorum.set_proposal(Some(binding));
                quorum.publish_proposed_frame(Some(crate::cutover_quorum::ProposedCutoverFrame {
                    binding,
                    frame_bytes,
                }));
                let wait_deadline = tokio::time::Instant::from_std(
                    deadline
                        .instant()
                        .min(std::time::Instant::now() + quorum.policy().quorum_ack_timeout),
                );
                let waited = if crate::control_plane_host::hosted() {
                    let wait_fut = quorum.wait_held(
                        &binding,
                        wait_deadline,
                        || {
                            signal.requested().is_some()
                                || signal.has_redesignation_drain()
                                || primary_admission_lost(proposing_epoch)
                        },
                        signal.notified(),
                    );
                    let mut wait_fut = std::pin::pin!(wait_fut);
                    let mut admission_tick =
                        tokio::time::interval(std::time::Duration::from_millis(25));
                    loop {
                        tokio::select! {
                            res = &mut wait_fut => break res,
                            _ = admission_tick.tick() => {
                                if signal.has_redesignation_drain()
                                    || primary_admission_lost(proposing_epoch)
                                {
                                    break crate::cutover_quorum::ProposalWait::Interrupted;
                                }
                            }
                        }
                    }
                } else {
                    quorum
                        .wait_held(
                            &binding,
                            wait_deadline,
                            || signal.requested().is_some() || signal.has_redesignation_drain(),
                            signal.notified(),
                        )
                        .await
                };
                #[cfg(feature = "test-fixtures")]
                crate::online_cutover_probe::observe(
                    crate::online_cutover_probe::OnlineCutoverTestPoint::ProposalWaitEnded,
                    None,
                );
                // ADR-0380 decisions 13 and 14: a `Continue` re-designation of
                // the proposing primary carries `C` forward through the
                // designee drain instead of withdrawing.
                if let Some(completion) = signal.take_redesignation_drain() {
                    quorum.set_proposal(None);
                    gate.commit_hold();
                    coordinator_seal.seal();
                    let activating = ActivatingOnlineCutover::for_redesignation_drain(
                        *proposed, lineage, completion,
                    )?;
                    return Ok(Settled::Activating(Box::new(activating)));
                }
                if primary_admission_lost(proposing_epoch) {
                    quorum.set_proposal(None);
                    end_proposal_admission_lost(&predecessor_ports, audits, &backstops);
                    return Ok(Settled::Ended(CutoverSwap::KeepV1(
                        KeepV1Reason::AdmissionLost,
                    )));
                }
                let cause = match waited {
                    crate::cutover_quorum::ProposalWait::Held
                    | crate::cutover_quorum::ProposalWait::Interrupted => None,
                    crate::cutover_quorum::ProposalWait::Deadline => {
                        Some(CutoverWithdrawalCause::Deadline)
                    }
                    crate::cutover_quorum::ProposalWait::Refused => {
                        Some(CutoverWithdrawalCause::PrepareRefused)
                    }
                };
                if let Some(cause) = cause {
                    quorum.set_proposal(None);
                    return withdraw_or_end_fenced(
                        maintenance,
                        predecessor_ports,
                        audits,
                        operation_id,
                        cause,
                        &backstops,
                    )
                    .await
                    .map(Settled::Ended);
                }
                Some(binding)
            }
        }
        None => None,
    };
    let storage = maintenance.storage();
    let ports = predecessor_ports.clone();
    let activation_signal = Arc::clone(signal);
    let activation_gate = Arc::clone(gate);
    let decision = tokio::task::spawn_blocking(move || {
        activate_held_cutover(
            &storage,
            &activation_signal,
            &ports,
            *proposed,
            &coordinator_seal,
            deadline,
            &activation_gate,
        )
    })
    .await
    .map_err(|_| ())??;
    if let Some(quorum) = &cutover_quorum
        && !matches!(decision, ActivationDecision::Activating(_))
    {
        quorum.set_proposal(None);
    }
    let cause = match decision {
        ActivationDecision::Activating(activating) => {
            // Decision 10: every open stream receives the held notice and
            // ships no further frame.
            if let (Some(quorum), Some(binding)) = (&cutover_quorum, binding) {
                quorum.announce_held(binding.attempt);
                // Every open stream sends the notice and ends before the
                // transport shuts for the swap, within a bounded share of
                // the swap budget.
                let _ = tokio::time::timeout(
                    crate::cutover_quorum::HELD_NOTICE_DELIVERY_BUDGET,
                    quorum.wait_held_delivered(),
                )
                .await;
            }
            return Ok(Settled::Activating(activating));
        }
        ActivationDecision::Withdraw(cause) => cause,
        ActivationDecision::Ended => CutoverWithdrawalCause::Superseded,
        ActivationDecision::AdmissionLost => {
            end_proposal_admission_lost(&predecessor_ports, audits, &backstops);
            return Ok(Settled::Ended(CutoverSwap::KeepV1(
                KeepV1Reason::AdmissionLost,
            )));
        }
    };
    withdraw_or_end_fenced(
        maintenance,
        predecessor_ports,
        audits,
        operation_id,
        cause,
        &backstops,
    )
    .await
    .map(Settled::Ended)
}

/// Withdraws the attempt, or, on a store a primary fence has stopped, ends it
/// where it stands: nothing activated, and nothing past the fence may commit,
/// so the receipt stays `Proposed` and the fenced predecessor answers the
/// parked callers. Either way the proposal's backstops come off (the
/// withdrawal clears the store flag as it commits). Any other refused
/// withdrawal is an error and leaves them set.
async fn withdraw_or_end_fenced(
    maintenance: &MaintenanceController,
    predecessor_ports: riffdb_storage_redb::RedbSharedPorts,
    audits: &crate::proposal_audit::ProposalAuditDiversion,
    operation_id: riffdb_types::ContractMigrationOperationId,
    cause: CutoverWithdrawalCause,
    coordinator_seal: &riffdb_commit::CoordinatorCutoverSealHandle,
) -> Result<CutoverSwap, ()> {
    let store = predecessor_ports.clone();
    let ended = match withdraw(maintenance, predecessor_ports, audits, operation_id, cause).await {
        Ok(()) => CutoverSwap::Withdrawn(cause),
        Err(()) if coordinator_seal.is_primary_fenced() => {
            store.release_cutover_seal();
            CutoverSwap::KeepV1(KeepV1Reason::Fenced)
        }
        Err(()) => return Err(()),
    };
    coordinator_seal.unseal();
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalBackstops {
            store: store.is_cutover_sealed(),
            coordinator: coordinator_seal.is_sealed(),
        },
        None,
    );
    Ok(ended)
}

/// Freezes the hold rows for a proposal and waits for the follower
/// acknowledgements admitted before the freeze, so none commits after `P`
/// (`ADR-0380` decisions 5 and 8). The freeze holds whenever the generation
/// serves a replication source, whatever its acknowledgement mode; only the
/// quorum's report table is a quorum primary's. Each acknowledgement is
/// bounded by its own deadline, and the caller bounds the wait by the drain
/// budget.
async fn freeze_hold_rows(
    graph: &crate::process_graph::RunningProductionGraph,
) -> Option<crate::cutover_quorum::CutoverFreeze> {
    let rows = graph.hold_rows()?;
    let freeze = crate::cutover_quorum::CutoverFreeze::begin(&rows, graph.cutover_quorum());
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::FreezeDrainingAcknowledgements,
        None,
    );
    rows.drain_acknowledgements().await;
    Some(freeze)
}

/// Whether control-plane admission has ended or the persisted vote moved away
/// from `epoch` (`ADR-0380` decision 13).
fn primary_admission_lost(epoch: riffdb_types::LeadershipEpochV1) -> bool {
    if !crate::control_plane_host::hosted() {
        return false;
    }
    use crate::cutover_report_lock::{ControlReportLock as _, ProcessReportLock};
    let vote_moved =
        ProcessReportLock::current().with_vote(|vote| !vote.may_commit_primary_cutover_at(epoch));
    if vote_moved {
        return true;
    }
    crate::control_plane_host::current_admission()
        .is_some_and(|admission| admission.admit().is_err())
}

/// Ends a `Proposed` attempt on control-plane admission loss without
/// withdrawing or activating (`ADR-0380` decision 13): closes the proposal
/// audit log and releases both backstops so parked requests observe admission
/// loss.
fn end_proposal_admission_lost(
    predecessor_ports: &riffdb_storage_redb::RedbSharedPorts,
    audits: &crate::proposal_audit::ProposalAuditDiversion,
    coordinator_seal: &riffdb_commit::CoordinatorCutoverSealHandle,
) {
    audits.close_log();
    predecessor_ports.release_cutover_seal();
    coordinator_seal.unseal();
}

/// Encodes composed `C` as a single-transaction V3 frame bound to `P` for
/// shipping to caught-up followers while `Proposed` (`ADR-0380` decision 8).
fn encode_proposed_cutover_frame(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    predecessor: riffdb_storage_api::ChangelogHistoryPointV3,
    composed: &riffdb_storage_api::ComposedCutoverV1,
) -> Result<Vec<u8>, ()> {
    let binding = riffdb_storage_api::ChangelogFrameBindingV3::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch().get(),
        lineage.catalog_digest(),
        predecessor.history_hash(),
    )
    .map_err(|_| ())?;
    riffdb_storage_api::ChangelogFrameV3::new(binding, vec![composed.receipt().clone()])
        .and_then(|frame| frame.encode())
        .map_err(|_| ())
}

/// The attempt the followers' reports must name: `C` at `P` under the
/// primary's current epoch.
fn proposal_binding(
    predecessor_ports: &riffdb_storage_redb::RedbSharedPorts,
    proposed: &crate::online_cutover_proposal::ProposedOnlineCutover,
) -> Result<
    (
        riffdb_storage_api::ChangelogLineageV3,
        crate::cutover_quorum::ProposalBinding,
    ),
    (),
> {
    let lineage = predecessor_ports
        .observe_replication_source_progress_for_voters_v3(None)
        .map_err(|_| ())?
        .history()
        .lineage();
    let epoch = lineage.leadership_epoch().get();
    Ok((
        lineage,
        crate::cutover_quorum::ProposalBinding {
            attempt: riffdb_service::CutoverAttemptV1 {
                operation_id: proposed.operation_id,
                attempt: proposed.attempt,
                cutover_sequence: std::num::NonZeroU64::new(proposed.cutover.sequence().get())
                    .ok_or(())?,
                cutover_history_hash: proposed.cutover.history_hash(),
            },
            predecessor: proposed.predecessor,
            epoch,
        },
    ))
}

/// Withdraws the attempt on the live predecessor. The audit log is closed
/// first, so the withdrawal's drain reads every intent and nothing is
/// appended after it (`ADR-0380` decision 6).
async fn withdraw(
    maintenance: &MaintenanceController,
    predecessor_ports: riffdb_storage_redb::RedbSharedPorts,
    audits: &crate::proposal_audit::ProposalAuditDiversion,
    operation_id: riffdb_types::ContractMigrationOperationId,
    cause: CutoverWithdrawalCause,
) -> Result<(), ()> {
    let storage = maintenance.storage();
    let audits = audits.clone();
    let _ = tokio::task::spawn_blocking(move || {
        audits.close_log();
        withdraw_proposed_cutover(&storage, &predecessor_ports, operation_id, cause)
    })
    .await
    .map_err(|_| ())??;
    Ok(())
}

/// What follows an attempt that ended on the live predecessor (`ADR-0380`
/// Amendment 3 item 6).
enum AfterEndedAttempt {
    /// Propose again after the backoff, with this many consecutive attempts
    /// ended.
    Retry {
        ended_attempts: u32,
        delay: std::time::Duration,
    },
    /// The migration was paused after ten consecutive ended attempts.
    Paused,
    /// Nothing to retry: an operator's pause or abort, a fenced predecessor
    /// or a terminal receipt.
    Done,
}

/// Counts an attempt that ended before activating. One ended at D, by a
/// prepare refusal or as superseded, before or after `Proposed`, retries
/// after the backoff (1 s doubling to 60 s); the tenth in a row pauses the
/// migration as an operator's pause does, keeping the stage, with the cause
/// in `last_withdrawal`. The count is the driver's, in memory.
async fn after_ended_attempt(
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
    swap: CutoverSwap,
    ended_before: u32,
) -> AfterEndedAttempt {
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::record_ended_attempt(match swap {
        CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal) => "deadline_before_proposal",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::Deadline) => "deadline",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::Superseded) => "superseded",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::PrepareRefused) => "prepare_refused",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::MembershipChange) => "membership_change",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::Pause) => "pause",
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::Abort) => "abort",
        CutoverSwap::KeepV1(KeepV1Reason::Fenced) => "fenced",
        CutoverSwap::KeepV1(KeepV1Reason::AdmissionLost) => "admission_lost",
        CutoverSwap::KeepV1(KeepV1Reason::Paused | KeepV1Reason::Terminal)
        | CutoverSwap::Activated => "none",
    });
    let cause = match swap {
        CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal) => {
            CutoverWithdrawalCause::Deadline
        }
        CutoverSwap::Withdrawn(cause) if cause.retries() => cause,
        CutoverSwap::Withdrawn(_) | CutoverSwap::KeepV1(_) | CutoverSwap::Activated => {
            return AfterEndedAttempt::Done;
        }
    };
    let ended_attempts = ended_before.saturating_add(1);
    if ended_attempts < MAX_CONSECUTIVE_ENDED_CUTOVER_ATTEMPTS {
        return AfterEndedAttempt::Retry {
            ended_attempts,
            delay: proposal_retry_delay(ended_attempts),
        };
    }
    let storage = maintenance.storage();
    let paused = tokio::task::spawn_blocking(move || -> Result<bool, ()> {
        let _receipt_guard = storage.lock_online_receipt().map_err(|_| ())?;
        let slot = storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        let phase = maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ())?
            .ok_or(())?
            .current_phase();
        // An operator's pause or abort that came first stands.
        if phase != riffdb_storage_api::OnlineMigrationPhaseV1::CatchingUp {
            return Ok(false);
        }
        riffdb_storage_redb::RedbOnlineMigrationController::pause_after_ended_attempts(
            maintenance,
            operation_id,
            cause.reason(),
        )
        .map_err(|_| ())?;
        Ok(true)
    })
    .await;
    match paused {
        Ok(Ok(_)) => AfterEndedAttempt::Paused,
        // Unrecorded: keep retrying at the longest backoff rather than stop.
        Ok(Err(())) | Err(_) => AfterEndedAttempt::Retry {
            ended_attempts,
            delay: proposal_retry_delay(ended_attempts),
        },
    }
}

/// After the target generation opened: on the successor, commit the
/// attempt's audit intents and complete the receipt (`ADR-0380` decision
/// 10); release the migration claim of a terminal receipt.
async fn finish_swap(
    maintenance: &MaintenanceController,
    next_ports: riffdb_storage_redb::RedbSharedPorts,
    operation_id: riffdb_types::ContractMigrationOperationId,
    swap: CutoverSwap,
) -> Result<(), DaemonError> {
    match swap {
        CutoverSwap::Activated => {
            let storage = maintenance.storage();
            tokio::task::spawn_blocking(move || {
                complete_on_successor(&storage, &next_ports, operation_id)
            })
            .await
            .map_err(|_| DaemonError::MaintenanceDriver)?
            .map_err(|()| DaemonError::MaintenanceDriver)?;
            maintenance.end_cutover_proposal(operation_id);
            let _ = maintenance.finish_migration(operation_id);
            crate::control_plane_host::note_cutover_swap_completed();
        }
        CutoverSwap::Withdrawn(CutoverWithdrawalCause::Abort)
        | CutoverSwap::KeepV1(KeepV1Reason::Terminal) => {
            let _ = maintenance.finish_migration(operation_id);
        }
        CutoverSwap::Withdrawn(_)
        | CutoverSwap::KeepV1(
            KeepV1Reason::DeadlineBeforeProposal
            | KeepV1Reason::Paused
            | KeepV1Reason::Fenced
            | KeepV1Reason::AdmissionLost,
        ) => {}
    }
    Ok(())
}

/// Reconciles any persisted `OnlineContractMigrationReceiptV1` after `v1` opens
/// on startup (`MIG-021`), re-pinning the V3 hold and spawning the background
/// catch-up worker if the receipt is in `Backfilling` or `CatchingUp`.
pub(crate) fn reconcile_and_spawn_online_migration_if_active(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
) -> Result<ReconciledOnlineMigration, DaemonError> {
    let build =
        contract_migration_backup_build_metadata().map_err(|_| DaemonError::MaintenanceDriver)?;
    let shared_ports = graph.shared_read_ports();
    let storage = maintenance.storage();
    let reconciled = maintenance
        .reconcile_online_migration_after_reopen(&shared_ports, &build)
        .map_err(DaemonError::MaintenanceStorage)?;
    let Some(receipt) = reconciled else {
        return Ok(ReconciledOnlineMigration::default());
    };
    match receipt.current_phase() {
        riffdb_storage_api::OnlineMigrationPhaseV1::Snapshotting
        | riffdb_storage_api::OnlineMigrationPhaseV1::Backfilling
        | riffdb_storage_api::OnlineMigrationPhaseV1::CatchingUp => {
            let _ = maintenance
                .claim_resumed_online_migration(receipt.database_id(), receipt.operation_id());
            let worker = RunningOnlineMigrationWorker::spawn_after_delay(
                storage,
                shared_ports,
                receipt.operation_id(),
                config.redb_commit_profile(),
                build,
                0,
                std::time::Duration::ZERO,
                graph.cutover_quorum(),
            );
            maintenance.register_online_worker(worker.sync_handle());
            Ok(ReconciledOnlineMigration {
                worker: Some(worker),
                activating_completion: None,
            })
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::Paused => {
            let _ = maintenance
                .claim_resumed_online_migration(receipt.database_id(), receipt.operation_id());
            Ok(ReconciledOnlineMigration::default())
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::Activating => {
            // The successor is open but could not complete the receipt yet
            // (its locator index is still being built, or it refused the
            // intents' write). Completion is retried until it settles, off
            // the start-up path, and cancelled at shutdown (`ADR-0380`
            // decision 10).
            Ok(ReconciledOnlineMigration {
                worker: None,
                activating_completion: Some(spawn_activating_completion(
                    maintenance.clone(),
                    shared_ports,
                    build,
                )),
            })
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::Proposed => {
            // The graph withdrew a `Proposed` receipt before any writer
            // started, or failed start-up (`ADR-0380` decisions 12 and 16),
            // so this generation never reaches here with one. Should it,
            // the withdrawal is retried off the start-up path, and catch-up
            // resumes once it commits.
            Ok(ReconciledOnlineMigration {
                worker: None,
                activating_completion: Some(spawn_proposed_withdrawal(
                    maintenance.clone(),
                    shared_ports,
                    build,
                )),
            })
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::CuttingOver
        | riffdb_storage_api::OnlineMigrationPhaseV1::Complete
        | riffdb_storage_api::OnlineMigrationPhaseV1::FailedClosed
        | riffdb_storage_api::OnlineMigrationPhaseV1::Aborted => {
            Ok(ReconciledOnlineMigration::default())
        }
    }
}

/// Spawns the start-up withdrawal of a `Proposed` receipt that start-up
/// could not withdraw yet. It retries the reconcile under the completion
/// backoff until the receipt leaves `Proposed`; a withdrawn receipt resumes
/// catch-up through the driver, and the caller cancels the task at shutdown.
pub(crate) fn spawn_proposed_withdrawal(
    maintenance: MaintenanceController,
    shared_ports: riffdb_storage_redb::RedbSharedPorts,
    build: riffdb_storage_api::BackupBuildMetadataV1,
) -> crate::activating_completion::ActivatingCompletionTask {
    crate::activating_completion::ActivatingCompletionTask::spawn(move || {
        let maintenance = maintenance.clone();
        let ports = shared_ports.clone();
        let build = build.clone();
        async move {
            if crate::control_plane_host::is_deposed() {
                return crate::activating_completion::ActivatingCompletionAttempt::Settled;
            }
            if crate::control_plane_host::hosted()
                && !crate::control_plane_host::current_admission()
                    .is_some_and(|admission| admission.admit().is_ok())
            {
                return crate::activating_completion::ActivatingCompletionAttempt::Pending;
            }
            let reconcile = maintenance.clone();
            let reconciled = tokio::task::spawn_blocking(move || {
                reconcile.reconcile_online_migration_after_reopen(&ports, &build)
            })
            .await;
            if crate::control_plane_host::is_deposed() {
                return crate::activating_completion::ActivatingCompletionAttempt::Settled;
            }
            if let Ok(Ok(Some(receipt))) = &reconciled
                && matches!(
                    receipt.current_phase(),
                    riffdb_storage_api::OnlineMigrationPhaseV1::Backfilling
                        | riffdb_storage_api::OnlineMigrationPhaseV1::CatchingUp
                )
            {
                let _ = maintenance.resume_withdrawn_online_migration(
                    receipt.database_id(),
                    receipt.operation_id(),
                );
            }
            crate::activating_completion::classify_reconcile(reconciled)
        }
    })
}

/// What the start-up reconcile left running: the catch-up worker, or the
/// completion of an `Activating` receipt.
#[derive(Default)]
pub(crate) struct ReconciledOnlineMigration {
    pub(crate) worker: Option<RunningOnlineMigrationWorker>,
    pub(crate) activating_completion:
        Option<crate::activating_completion::ActivatingCompletionTask>,
}

/// Spawns the start-up completion of an `Activating` receipt on the opened
/// successor. It retries until the receipt leaves `Activating`, with a capped
/// backoff, and the caller cancels it at shutdown
/// ([`crate::activating_completion`]).
pub(crate) fn spawn_activating_completion(
    maintenance: MaintenanceController,
    shared_ports: riffdb_storage_redb::RedbSharedPorts,
    build: riffdb_storage_api::BackupBuildMetadataV1,
) -> crate::activating_completion::ActivatingCompletionTask {
    crate::activating_completion::ActivatingCompletionTask::spawn(move || {
        let maintenance = maintenance.clone();
        let ports = shared_ports.clone();
        let build = build.clone();
        async move {
            if crate::control_plane_host::is_deposed() {
                return crate::activating_completion::ActivatingCompletionAttempt::Settled;
            }
            let attempt = crate::activating_completion::classify_reconcile(
                tokio::task::spawn_blocking(move || {
                    maintenance.reconcile_online_migration_after_reopen(&ports, &build)
                })
                .await,
            );
            if crate::control_plane_host::is_deposed() {
                return crate::activating_completion::ActivatingCompletionAttempt::Settled;
            }
            attempt
        }
    })
}

/// Spawns a background `RunningOnlineMigrationWorker` for a newly accepted
/// `OnlineContractMigrationApply` trigger.
pub(crate) fn spawn_online_migration_for_trigger(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
) -> Result<RunningOnlineMigrationWorker, DaemonError> {
    spawn_online_migration_with_attempts(config, graph, maintenance, operation_id, 0)
}

fn spawn_online_migration_with_attempts(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
    ended_attempts: u32,
) -> Result<RunningOnlineMigrationWorker, DaemonError> {
    spawn_online_migration_after_delay(
        config,
        graph,
        maintenance,
        operation_id,
        ended_attempts,
        std::time::Duration::ZERO,
    )
}

fn spawn_online_migration_after_delay(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
    ended_attempts: u32,
    retry_delay: std::time::Duration,
) -> Result<RunningOnlineMigrationWorker, DaemonError> {
    let build =
        contract_migration_backup_build_metadata().map_err(|_| DaemonError::MaintenanceDriver)?;
    let worker = RunningOnlineMigrationWorker::spawn_after_delay(
        maintenance.storage(),
        graph.shared_read_ports(),
        operation_id,
        config.redb_commit_profile(),
        build,
        ended_attempts,
        retry_delay,
        graph.cutover_quorum(),
    );
    maintenance.register_online_worker(worker.sync_handle());
    Ok(worker)
}

/// Executes `<500ms` single-DB online cutover behind `CutoverHoldGate` without
/// closing `HostedGrpc`, `HostedMcp`, or `HostedHttp` (`ADR-0352` Decision 1.4).
#[expect(
    clippy::too_many_arguments,
    reason = "in-place cutover coordinates active graph, routing, hold gate, maintenance, and server config"
)]
pub(crate) async fn execute_single_db_online_cutover(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    mut graph: RunningProductionGraph,
    routing: RuntimeRoutingState,
    cutover_route: &Arc<CutoverHoldRoute>,
    maintenance_lifecycle: &Arc<MaintenanceLifecycle>,
    maintenance: &MaintenanceController,
    demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    recovery: &MaintenanceRecoveryController,
    prepared: PreparedOnlineMigrationCutover,
) -> Result<
    (
        RunningProductionGraph,
        RuntimeRoutingState,
        Option<RunningOnlineMigrationWorker>,
    ),
    DaemonError,
> {
    let operation_id = prepared.operation_id;
    let ended_attempts = prepared.ended_attempts;
    let commit_profile = config.redb_commit_profile();

    // 1. Open the proposal (`ADR-0380` decisions 3 and 4): writes park, reads
    // and controls keep being answered by the live predecessor, and the
    // writers outside the gate are held once the admitted writes drained
    // by the hold deadline D (Amendment 3 item 1; ending the attempt
    // cleanly before `Proposed` otherwise).
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::BeforeHoldBegin,
        Some(cutover_route.gate()),
    );
    let attempt_started = std::time::Instant::now();
    let mut timings = CutoverAttemptTimings::default();
    cutover_route.gate().begin_proposal();
    let deadline = HoldDeadline::starting_now();
    let _ = graph.begin_cutover_idle_drain();
    let holds = graph.writer_holds();
    let audits = graph.proposal_audit();
    let mut audit_freeze = None;
    let mut hold_row_freeze = None;
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::HoldBegunBeforeDrain,
        Some(cutover_route.gate()),
    );
    // Decision 6: once the admitted writes (a consumer pull's terminal audit
    // among them) have drained, stream audits are written ahead, and those
    // already routed to the coordinator are answered before P is read.
    // Decisions 5 and 8: hold rows freeze, and acknowledgements admitted
    // before the freeze finish before P is read.
    if deadline
        .bound(async {
            timings.in_phase = "gate_drain";
            let phase = std::time::Instant::now();
            cutover_route.gate().wait_for_in_flight_drain().await;
            timings.gate_drain_ms = elapsed_ms(phase);
            timings.in_phase = "holds";
            let phase = std::time::Instant::now();
            holds.hold().await;
            timings.holds_ms = elapsed_ms(phase);
            timings.in_phase = "audits";
            let phase = std::time::Instant::now();
            audit_freeze = Some(audits.freeze());
            audits.drain_in_flight().await;
            timings.audits_ms = elapsed_ms(phase);
            timings.in_phase = "freeze";
            let phase = std::time::Instant::now();
            hold_row_freeze = freeze_hold_rows(&graph).await;
            timings.freeze_ms = elapsed_ms(phase);
        })
        .await
        .is_none()
    {
        drop(hold_row_freeze);
        drop(audit_freeze);
        // The handed stage closes off the async runtime (a redb close can
        // sync and wait on I/O).
        let _ = tokio::task::spawn_blocking(move || drop(prepared)).await;
        holds.resume();
        let _ = graph.end_cutover_idle_drain();
        cutover_route.gate().release_hold();
        let swap = CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal);
        log_ended_cutover_attempt(swap, ended_attempts, attempt_started, &timings);
        let worker = retry_after_ended_single_db(
            config,
            &graph,
            maintenance,
            cutover_route,
            operation_id,
            swap,
            ended_attempts,
        )
        .await?;
        return Ok((graph, routing, worker));
    }

    let v1_shared_ports = graph.shared_read_ports();
    let storage = maintenance.storage();

    // 2. Replay the final <= 32 delta commits, compose C at P and propose it
    // while the predecessor keeps serving reads.
    let signal = maintenance.begin_cutover_proposal(operation_id);
    cutover_route.set_proposal_signal(Some(&signal));
    let _freeze = hold_row_freeze;
    let opening_audits = audits.clone();
    let proposal_seal = graph.coordinator_cutover_seal();
    let stage_started = std::time::Instant::now();
    let (stage_outcome, stage_timings) = match tokio::task::spawn_blocking(move || {
        let mut stage_timings = StageProposalTimings::default();
        let outcome = propose_online_stage_under_cutover_hold(
            &storage,
            &v1_shared_ports,
            prepared,
            commit_profile,
            deadline,
            proposal_seal.as_ref(),
            &mut stage_timings,
        );
        if let Ok(OnlineCutoverStageOutcome::Proposed(proposed)) = &outcome {
            opening_audits.open_log(&storage, proposed.operation_id);
            #[cfg(feature = "test-fixtures")]
            crate::online_cutover_probe::observe(
                crate::online_cutover_probe::OnlineCutoverTestPoint::ProposalBackstops {
                    store: v1_shared_ports.is_cutover_sealed(),
                    coordinator: proposal_seal
                        .as_ref()
                        .is_some_and(riffdb_commit::CoordinatorCutoverSealHandle::is_sealed),
                },
                None,
            );
            #[cfg(feature = "test-fixtures")]
            crate::online_cutover_probe::observe(
                crate::online_cutover_probe::OnlineCutoverTestPoint::ProposalDurable,
                None,
            );
        }
        outcome.map(|outcome| (outcome, stage_timings))
    })
    .await
    {
        Ok(Ok(result)) => result,
        Ok(Err(())) | Err(_) => {
            holds.resume();
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::MaintenanceDriver);
        }
    };
    timings.stage_ms = elapsed_ms(stage_started);
    timings.stage = stage_timings;
    timings.in_phase = if matches!(stage_outcome, OnlineCutoverStageOutcome::Proposed(_)) {
        "settle"
    } else {
        stage_timings.in_phase
    };

    // 3. Settle on the live predecessor: an attempt that ends before the swap
    // (no proposal, a withdrawal, or a predecessor past P) resumes the
    // writers and releases the parked callers onto the predecessor, which
    // never closed. A held attempt is durably `Activating` with the store and
    // coordinator backstops set.
    let settle_started = std::time::Instant::now();
    let activating = match settle_on_live_predecessor(
        maintenance,
        graph.shared_read_ports(),
        &signal,
        graph.coordinator_cutover_seal(),
        graph.cutover_quorum(),
        &audits,
        cutover_route.gate(),
        deadline,
        stage_outcome,
    )
    .await
    {
        Ok(Settled::Activating(activating)) => activating,
        Ok(Settled::Ended(swap)) => {
            timings.settle_ms = elapsed_ms(settle_started);
            log_ended_cutover_attempt(swap, ended_attempts, attempt_started, &timings);
            maintenance.end_cutover_proposal(operation_id);
            finish_swap(maintenance, graph.shared_read_ports(), operation_id, swap).await?;
            // The withdrawal drained the intents: later audits go to the
            // coordinator, after them.
            drop(audit_freeze);
            holds.resume();
            let _ = graph.end_cutover_idle_drain();
            cutover_route.gate().release_hold();
            let worker = retry_after_ended_single_db(
                config,
                &graph,
                maintenance,
                cutover_route,
                operation_id,
                swap,
                ended_attempts,
            )
            .await?;
            return Ok((graph, routing, worker));
        }
        Err(()) => {
            // Neither withdrawn nor activated: the parked callers get a typed
            // retryable answer, and the held workers and the audit freeze stay
            // as they are, so nothing commits ahead of the withdrawal start-up
            // makes (`ADR-0380` decision 12).
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::MaintenanceDriver);
        }
    };

    // 4. `Activating` is durable and nothing more can commit on the
    // predecessor (decision 10): close reads for the swap, stop the graph and
    // commit C on the stage.
    let mut activating = activating;
    let redesignation_completion = activating.take_redesignation_completion();
    let redesignation_frontier = activating.redesignation_frontier();
    cutover_route.gate().begin_hold();
    cutover_route.gate().wait_for_in_flight_drain().await;
    let _ = cutover_route.clear_active_for_swap();
    let _ = graph.begin_transport_shutdown();
    if let Err(err) = graph.quiesce_authoritative_writers_for_cutover().await {
        cutover_route.stop();
        return Err(DaemonError::GraphShutdown(err));
    }
    if commit_on_stage(maintenance, activating).await.is_err() {
        cutover_route.stop();
        return Err(DaemonError::MaintenanceDriver);
    }

    // 5. Close the predecessor so its redb file lock is released. Its writers
    // have stopped; the store flag is cleared so the close can record its
    // clean close after P, which the rename discards.
    graph.shared_read_ports().release_cutover_seal();
    if let Err(err) = graph.shutdown_for_maintenance(recovery).await {
        cutover_route.stop();
        return Err(DaemonError::GraphShutdown(err));
    }

    // 6. Rename and open the successor.
    let gen_inputs = match GenerationInputs::load(config) {
        Ok(inputs) => inputs,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };
    let db_config = config.databases()[0].clone();
    let storage_for_pub = maintenance.storage();
    let startup_inputs = gen_inputs.startup_inputs.clone();
    let db_ids = gen_inputs.identifiers.database_ids();
    let open_res = tokio::task::spawn_blocking(move || {
        publish_activated_cutover(&storage_for_pub, operation_id)
            .map_err(|()| DaemonError::MaintenanceDriver)?;
        open_redb_startup_with_extent_profile(
            db_config.database_path(),
            startup_inputs,
            &db_ids,
            commit_profile,
            db_config.limits().extent_profile(),
        )
        .map_err(DaemonError::Startup)
    })
    .await
    .map_err(|_| {
        cutover_route.stop();
        DaemonError::MaintenanceDriver
    })?;

    let startup = match open_res {
        Ok(startup) => startup,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };

    let build = match build_info(&startup) {
        Ok(b) => b,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let next_routing = RuntimeRoutingState::new();
    let next_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        next_routing.clone(),
        Arc::clone(maintenance_lifecycle),
    ));
    let next_graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        gen_inputs.digest_keys,
        config,
        &config.databases()[0],
        started_at,
        build,
        gen_inputs.identifiers,
        gen_inputs.clocks,
        next_lifecycle,
        maintenance.clone(),
    )
    .with_demotion(demotion)
    .build()
    {
        Ok(g) => g,
        Err(err) => {
            cutover_route.stop();
            return Err(DaemonError::GraphBuild(err));
        }
    };

    // The predecessor is closed: the intents it wrote ahead commit on the
    // successor after C, and nothing more is appended.
    audits.close_log();
    if let Err(err) = finish_swap(
        maintenance,
        next_graph.shared_read_ports(),
        operation_id,
        CutoverSwap::Activated,
    )
    .await
    {
        cutover_route.stop();
        return Err(err);
    }
    drop(audit_freeze);

    // 7. Install the successor's routes and release the parked callers.
    cutover_route.install_and_release(next_graph.active_generation_routes());
    if let Some(completion) = redesignation_completion {
        let _ = completion.send(redesignation_frontier);
    }
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::SuccessorReleased,
        None,
    );
    Ok((next_graph, next_routing, None))
}

/// After an attempt ended on the live predecessor of a single database: the
/// next worker after the backoff, or none once the migration paused, an
/// operator ended it, or it is terminal (`ADR-0380` Amendment 3 item 6).
async fn retry_after_ended_single_db(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    cutover_route: &Arc<CutoverHoldRoute>,
    operation_id: riffdb_types::ContractMigrationOperationId,
    swap: CutoverSwap,
    ended_before: u32,
) -> Result<Option<RunningOnlineMigrationWorker>, DaemonError> {
    if matches!(
        swap,
        CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal)
    ) {
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
            Some(cutover_route.gate()),
        );
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = cutover_route;
    match after_ended_attempt(maintenance, operation_id, swap, ended_before).await {
        AfterEndedAttempt::Retry {
            ended_attempts,
            delay,
        } => spawn_online_migration_after_delay(
            config,
            graph,
            maintenance,
            operation_id,
            ended_attempts,
            delay,
        )
        .map(Some),
        AfterEndedAttempt::Paused | AfterEndedAttempt::Done => Ok(None),
    }
}

/// Commits `C` on the stage once the predecessor's graph has stopped.
async fn commit_on_stage(
    maintenance: &MaintenanceController,
    activating: Box<ActivatingOnlineCutover>,
) -> Result<(), ()> {
    let storage = maintenance.storage();
    tokio::task::spawn_blocking(move || commit_activated_cutover_on_stage(&storage, *activating))
        .await
        .map_err(|_| ())?
}

/// Spawns a non-blocking background online migration worker for one database in
/// multi-DB mode and forwards `ReadyForCutover` to `event_sender` (`ADR-0352`).
pub(crate) fn spawn_multi_db_online_migration(
    config: &ServerConfig,
    database_index: usize,
    generation: &mut MultiDatabaseGraph,
    event_sender: tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
    operation_id: riffdb_types::ContractMigrationOperationId,
) -> Result<tokio::task::JoinHandle<()>, DaemonError> {
    spawn_multi_db_online_migration_with_attempts(
        config,
        database_index,
        generation,
        event_sender,
        operation_id,
        0,
        std::time::Duration::ZERO,
    )
}

pub(crate) fn spawn_multi_db_online_migration_with_attempts(
    config: &ServerConfig,
    database_index: usize,
    generation: &mut MultiDatabaseGraph,
    event_sender: tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
    operation_id: riffdb_types::ContractMigrationOperationId,
    ended_attempts: u32,
    retry_delay: std::time::Duration,
) -> Result<tokio::task::JoinHandle<()>, DaemonError> {
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();
    let v1_graph = generation
        .graph
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?;
    let worker = spawn_online_migration_after_delay(
        config,
        v1_graph,
        &maintenance,
        operation_id,
        ended_attempts,
        retry_delay,
    )?;
    let expected_generation = generation.generation;
    Ok(tokio::spawn(async move {
        match worker.join.await {
            Ok(Ok(OnlineMigrationBackgroundOutcome::Paused)) => {}
            Ok(Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id })) => {
                let _ = maintenance.finish_migration(operation_id);
            }
            Ok(Ok(OnlineMigrationBackgroundOutcome::ReadyForCutover(prepared))) => {
                let _ = event_sender
                    .send(MultiDatabaseEvent::OnlineMigrationCutover {
                        database_index,
                        generation: expected_generation,
                        prepared,
                    })
                    .await;
            }
            Ok(Err(())) | Err(_) => {
                let _ = maintenance.finish_migration(operation_id);
            }
        }
    }))
}

/// Executes `<500ms` online cutover on one database in multi-DB mode behind its
/// persistent `CutoverHoldRoute` while all sibling databases continue serving
/// uninterrupted (`ADR-0352`).
#[expect(
    clippy::too_many_arguments,
    reason = "multi-database online cutover coordinates alias routes, MCP/HTTP slots, and generation state"
)]
pub(crate) async fn execute_multi_db_online_cutover(
    config: &ServerConfig,
    database: &DatabaseConfig,
    started_at: riffdb_types::Timestamp,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    recovery: &MaintenanceRecoveryController,
    prepared: PreparedOnlineMigrationCutover,
) -> Result<
    Option<(
        riffdb_types::ContractMigrationOperationId,
        u32,
        std::time::Duration,
    )>,
    DaemonError,
> {
    let operation_id = prepared.operation_id;
    let ended_attempts = prepared.ended_attempts;
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();

    let persistent_cutover = generation.cutover_route.clone();
    let cutover_route = match persistent_cutover.clone() {
        Some(existing) => existing,
        None => {
            let active_routes = generation
                .graph
                .as_ref()
                .ok_or(DaemonError::MaintenanceDriver)?
                .active_generation_routes();
            let transient = CutoverHoldRoute::new(active_routes);
            let dyn_route: Arc<dyn GrpcLifecycleRoute> = transient.clone();
            routes
                .replace(&generation.alias, dyn_route)
                .map_err(|_| DaemonError::GrpcConfiguration)?;
            if let Some(mcp) = hosted_mcp.as_ref() {
                let deps = generation
                    .graph
                    .as_ref()
                    .and_then(RunningProductionGraph::hosted_mcp_dependencies)
                    .ok_or(DaemonError::McpDependencies)?;
                mcp.replace(
                    &generation.alias,
                    transient.wrap_hosted_mcp_dependencies(deps),
                )
                .map_err(DaemonError::McpStart)?;
            }
            if let Some(http) = hosted_http.as_ref() {
                let deps = generation
                    .graph
                    .as_ref()
                    .ok_or(DaemonError::MaintenanceDriver)?
                    .hosted_http_dependencies();
                http.replace(
                    &generation.alias,
                    transient.wrap_hosted_http_dependencies(deps),
                )
                .map_err(DaemonError::HttpStart)?;
            }
            transient
        }
    };

    // The proposal runs on the live predecessor, as on a single database
    // (`ADR-0380` decisions 3 and 4).
    let live_graph = generation
        .graph
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?;
    let holds = live_graph.writer_holds();
    let predecessor_ports = live_graph.shared_read_ports();
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::BeforeHoldBegin,
        Some(cutover_route.gate()),
    );
    let attempt_started = std::time::Instant::now();
    let mut timings = CutoverAttemptTimings::default();
    cutover_route.gate().begin_proposal();
    let deadline = HoldDeadline::starting_now();
    let _ = live_graph.begin_cutover_idle_drain();
    let audits = live_graph.proposal_audit();
    let mut audit_freeze = None;
    let mut hold_row_freeze = None;
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::HoldBegunBeforeDrain,
        Some(cutover_route.gate()),
    );
    let drained = deadline
        .bound(async {
            timings.in_phase = "gate_drain";
            let phase = std::time::Instant::now();
            cutover_route.gate().wait_for_in_flight_drain().await;
            timings.gate_drain_ms = elapsed_ms(phase);
            timings.in_phase = "holds";
            let phase = std::time::Instant::now();
            holds.hold().await;
            timings.holds_ms = elapsed_ms(phase);
            timings.in_phase = "audits";
            let phase = std::time::Instant::now();
            audit_freeze = Some(audits.freeze());
            audits.drain_in_flight().await;
            timings.audits_ms = elapsed_ms(phase);
            timings.in_phase = "freeze";
            let phase = std::time::Instant::now();
            hold_row_freeze = freeze_hold_rows(live_graph).await;
            timings.freeze_ms = elapsed_ms(phase);
        })
        .await
        .is_some();
    let settled = if drained {
        let v1_shared_ports = predecessor_ports.clone();
        let storage = maintenance.storage();
        let commit_profile = config.redb_commit_profile();
        let signal = maintenance.begin_cutover_proposal(operation_id);
        cutover_route.set_proposal_signal(Some(&signal));
        let _freeze = hold_row_freeze;
        let opening_audits = audits.clone();
        let proposal_seal = live_graph.coordinator_cutover_seal();
        let stage_started = std::time::Instant::now();
        let (stage_outcome, stage_timings) = match tokio::task::spawn_blocking(move || {
            let mut stage_timings = StageProposalTimings::default();
            let outcome = propose_online_stage_under_cutover_hold(
                &storage,
                &v1_shared_ports,
                prepared,
                commit_profile,
                deadline,
                proposal_seal.as_ref(),
                &mut stage_timings,
            );
            if let Ok(OnlineCutoverStageOutcome::Proposed(proposed)) = &outcome {
                opening_audits.open_log(&storage, proposed.operation_id);
                #[cfg(feature = "test-fixtures")]
                crate::online_cutover_probe::observe(
                    crate::online_cutover_probe::OnlineCutoverTestPoint::ProposalBackstops {
                        store: v1_shared_ports.is_cutover_sealed(),
                        coordinator: proposal_seal
                            .as_ref()
                            .is_some_and(riffdb_commit::CoordinatorCutoverSealHandle::is_sealed),
                    },
                    None,
                );
                #[cfg(feature = "test-fixtures")]
                crate::online_cutover_probe::observe(
                    crate::online_cutover_probe::OnlineCutoverTestPoint::ProposalDurable,
                    None,
                );
            }
            outcome.map(|outcome| (outcome, stage_timings))
        })
        .await
        {
            Ok(Ok(result)) => result,
            Ok(Err(())) | Err(_) => {
                holds.resume();
                cutover_route
                    .gate()
                    .fail_hold(riffdb_errors::PublicError::storage_unavailable());
                return Err(DaemonError::MaintenanceDriver);
            }
        };
        timings.stage_ms = elapsed_ms(stage_started);
        timings.stage = stage_timings;
        timings.in_phase = if matches!(stage_outcome, OnlineCutoverStageOutcome::Proposed(_)) {
            "settle"
        } else {
            stage_timings.in_phase
        };
        let settle_started = std::time::Instant::now();
        match settle_on_live_predecessor(
            &maintenance,
            predecessor_ports.clone(),
            &signal,
            live_graph.coordinator_cutover_seal(),
            live_graph.cutover_quorum(),
            &audits,
            cutover_route.gate(),
            deadline,
            stage_outcome,
        )
        .await
        {
            Ok(Settled::Activating(activating)) => Ok(activating),
            Ok(Settled::Ended(swap)) => {
                timings.settle_ms = elapsed_ms(settle_started);
                maintenance.end_cutover_proposal(operation_id);
                finish_swap(&maintenance, predecessor_ports.clone(), operation_id, swap).await?;
                Err(swap)
            }
            Err(()) => {
                // Neither withdrawn nor activated: the parked callers get a typed
                // retryable answer, and the held workers and the audit freeze stay
                // as they are, so nothing commits ahead of the withdrawal start-up
                // makes (`ADR-0380` decision 12).
                cutover_route
                    .gate()
                    .fail_hold(riffdb_errors::PublicError::storage_unavailable());
                return Err(DaemonError::MaintenanceDriver);
            }
        }
    } else {
        drop(hold_row_freeze);
        // The handed stage closes off the async runtime.
        let _ = tokio::task::spawn_blocking(move || drop(prepared)).await;
        Err(CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal))
    };
    let activating = match settled {
        Ok(activating) => activating,
        // The attempt ended before the swap: the predecessor never closed, so
        // the writers resume and the parked callers go on to it.
        Err(swap) => {
            log_ended_cutover_attempt(swap, ended_attempts, attempt_started, &timings);
            drop(audit_freeze);
            holds.resume();
            let _ = live_graph.end_cutover_idle_drain();
            cutover_route.gate().release_hold();
            if persistent_cutover.is_none() {
                restore_multi_db_routes(generation, routes, hosted_mcp, hosted_http)?;
            }
            #[cfg(feature = "test-fixtures")]
            if matches!(
                swap,
                CutoverSwap::KeepV1(KeepV1Reason::DeadlineBeforeProposal)
            ) {
                crate::online_cutover_probe::observe(
                    crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
                    Some(cutover_route.gate()),
                );
            }
            return Ok(
                match after_ended_attempt(&maintenance, operation_id, swap, ended_attempts).await {
                    AfterEndedAttempt::Retry {
                        ended_attempts,
                        delay,
                    } => Some((operation_id, ended_attempts, delay)),
                    AfterEndedAttempt::Paused | AfterEndedAttempt::Done => None,
                },
            );
        }
    };

    // `Held(C)` and durably `Activating`, with nothing more able to commit on
    // the predecessor (decision 10): close reads for the swap, stop the
    // predecessor's graph and commit C on the stage.
    let mut activating = activating;
    let redesignation_completion = activating.take_redesignation_completion();
    let redesignation_frontier = activating.redesignation_frontier();
    cutover_route.gate().begin_hold();
    cutover_route.gate().wait_for_in_flight_drain().await;
    crate::hibernation::prepare_for_offline_or_shutdown(generation);
    generation.generation = generation.generation.checked_add(1).ok_or_else(|| {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        DaemonError::MaintenanceDriver
    })?;
    let _ = cutover_route.clear_active_for_swap();
    generation.lifecycle.stop();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let next_routing = RuntimeRoutingState::new();
    let next_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        next_routing.clone(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    // Drop `generation.lifecycle` before shutting down `old_graph` and building `next_graph`
    // so the predecessor generation's `ReplicationService` releases `inventory.lock`.
    generation.lifecycle = Arc::clone(&next_lifecycle);
    generation.routing = next_routing;
    let mut old_graph = generation.graph.take().ok_or_else(|| {
        cutover_route.stop();
        DaemonError::MaintenanceDriver
    })?;
    let _ = old_graph.begin_transport_shutdown();
    if let Err(err) = old_graph.quiesce_authoritative_writers_for_cutover().await {
        cutover_route.stop();
        return Err(DaemonError::GraphShutdown(err));
    }
    let commit_profile = config.redb_commit_profile();
    if commit_on_stage(&maintenance, activating).await.is_err() {
        cutover_route.stop();
        return Err(DaemonError::MaintenanceDriver);
    }
    // The predecessor's writers have stopped: clear the store flag so its
    // close can record the clean close the rename discards.
    old_graph.shared_read_ports().release_cutover_seal();
    if let Err(err) = old_graph.shutdown_for_maintenance(recovery).await {
        cutover_route.stop();
        return Err(DaemonError::GraphShutdown(err));
    }
    let gen_inputs = match GenerationInputs::load(config) {
        Ok(inputs) => inputs,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };
    let db_config = database.clone();
    let storage_for_pub = maintenance.storage();
    let startup_inputs = gen_inputs.startup_inputs.clone();
    let db_ids = gen_inputs.identifiers.database_ids();
    let open_res = tokio::task::spawn_blocking(move || {
        publish_activated_cutover(&storage_for_pub, operation_id)
            .map_err(|()| DaemonError::MaintenanceDriver)?;
        open_redb_startup_with_extent_profile(
            db_config.database_path(),
            startup_inputs,
            &db_ids,
            commit_profile,
            db_config.limits().extent_profile(),
        )
        .map_err(DaemonError::Startup)
    })
    .await
    .map_err(|_| {
        cutover_route.stop();
        DaemonError::MaintenanceDriver
    })?;
    let startup = match open_res {
        Ok(startup) => startup,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };

    let build = match build_info(&startup) {
        Ok(build) => build,
        Err(err) => {
            cutover_route.stop();
            return Err(err);
        }
    };
    let next_graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        gen_inputs.digest_keys,
        config,
        database,
        started_at,
        build,
        gen_inputs.identifiers,
        gen_inputs.clocks,
        next_lifecycle,
        maintenance.clone(),
    )
    .with_demotion(generation._demotion.clone())
    .build()
    {
        Ok(graph) => graph,
        Err(err) => {
            cutover_route.stop();
            return Err(DaemonError::GraphBuild(err));
        }
    };

    audits.close_log();
    if let Err(err) = finish_swap(
        &maintenance,
        next_graph.shared_read_ports(),
        operation_id,
        CutoverSwap::Activated,
    )
    .await
    {
        cutover_route.stop();
        return Err(err);
    }
    drop(audit_freeze);
    let next_active = next_graph.active_generation_routes();
    if let Some(hibernatable) = generation.hibernatable.as_ref() {
        hibernatable.install_active(next_active.clone());
    }
    cutover_route.install_and_release(next_active);
    if let Some(completion) = redesignation_completion {
        let _ = completion.send(redesignation_frontier);
    }

    generation.graph = Some(next_graph);
    if persistent_cutover.is_none() {
        restore_multi_db_routes(generation, routes, hosted_mcp, hosted_http)?;
    }

    Ok(None)
}

fn restore_multi_db_routes(
    generation: &MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
) -> Result<(), DaemonError> {
    if generation.graph.is_none() {
        return Ok(());
    }
    if let Some(hosted_mcp) = hosted_mcp.as_ref() {
        let dependencies = generation
            .hosted_mcp_dependencies()
            .ok_or(DaemonError::McpDependencies)?;
        hosted_mcp
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::McpStart)?;
    }
    if let Some(hosted_http) = hosted_http.as_ref() {
        let dependencies = generation
            .hosted_http_dependencies()
            .ok_or(DaemonError::MaintenanceDriver)?;
        hosted_http
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::HttpStart)?;
    }
    routes
        .replace(&generation.alias, generation.grpc_route())
        .map_err(|_| DaemonError::GrpcConfiguration)
}

/// Resolves an `Activating` cutover at start-up, after the control store
/// opened and before the database is opened as a source (`ADR-0380`
/// decision 16). The node commits `C` from its sidecar only when the vote
/// read under the report lock allows it; otherwise it must not serve until
/// `C` arrives from the designee, and start-up refuses.
pub(crate) fn resolve_activating_cutover_at_startup(
    maintenance: &riffdb_storage_redb::RedbMaintenanceStorage,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
) -> Result<(), DaemonError> {
    use crate::cutover_report_lock::{ControlReportLock as _, ProcessReportLock};
    let closed_epoch =
        riffdb_storage_redb::read_closed_store_history(maintenance.configured_database_file())
            .ok()
            .flatten()
            .map(|history| history.lineage().leadership_epoch())
            .or_else(|| {
                maintenance
                    .active_online_contract_migration_receipt()
                    .ok()
                    .flatten()
                    .and_then(|receipt| receipt.anchor_lineage())
                    .map(|lineage| lineage.leadership_epoch())
            });
    let resolution = ProcessReportLock::current().with_vote(|vote| {
        let may_commit = closed_epoch
            .is_some_and(|epoch| vote.may_commit_primary_cutover_at(epoch));
        riffdb_storage_redb::RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
            maintenance,
            commit_profile,
            may_commit,
        )
    });
    match resolution.map_err(DaemonError::MaintenanceStorage)? {
        riffdb_storage_redb::ActivatingCutoverResolution::NotActivating
        | riffdb_storage_redb::ActivatingCutoverResolution::Published => Ok(()),
        riffdb_storage_redb::ActivatingCutoverResolution::AwaitingDesignee => {
            Err(DaemonError::UnheldCutoverAwaitingDesignee)
        }
    }
}

/// Refuses start-up when an `Activating` cutover stands beside a promotion
/// that is still to be reconciled by opening the store it promoted
/// (`ADR-0380` decision 16).
pub(crate) fn refuse_activating_cutover_beside_unretired_promotion(
    maintenance: &riffdb_storage_redb::RedbMaintenanceStorage,
) -> Result<(), DaemonError> {
    let activating = maintenance
        .active_online_contract_migration_receipt()
        .map_err(DaemonError::MaintenanceStorage)?
        .is_some_and(|receipt| {
            receipt.current_phase() == riffdb_storage_api::OnlineMigrationPhaseV1::Activating
        });
    if activating {
        return Err(DaemonError::ActivatingCutoverBesideUnretiredPromotion);
    }
    Ok(())
}
