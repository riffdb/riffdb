//! The primary's contract cutover proposal (`ADR-0380` decisions 7, 10, 12
//! and 16): after the final delta the driver composes `C` at `P` and makes the
//! receipt `Proposed`, then either activates it once it is held, commits `C`
//! on the stage, renames and completes on the successor, or withdraws it with
//! the stage kept and proposes again later.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_storage_api::{
    ChangelogHistoryPointV3, OnlineMigrationPhaseV1, OnlineMigrationWithdrawalReasonV1,
};
use riffdb_storage_redb::{
    CutoverSealOutcome, RedbContractMigrationStage, RedbOnlineMigrationController, RedbSharedPorts,
};
use riffdb_types::{ContractMigrationOperationId, ProjectionId};

use crate::maintenance_adapter::SharedMaintenanceStorage;

/// The first retry delay after a withdrawal (`ADR-0380` decision 12).
pub(crate) const PROPOSAL_RETRY_INITIAL: Duration = Duration::from_secs(1);
/// The longest retry delay after repeated withdrawals.
pub(crate) const PROPOSAL_RETRY_MAX: Duration = Duration::from_secs(60);

/// The retry delay before proposing again after `consecutive` withdrawals in
/// a row: 1 s, doubling, at most 60 s, and unbounded in count.
#[must_use]
pub(crate) fn proposal_retry_delay(consecutive: u32) -> Duration {
    let doublings = consecutive.saturating_sub(1).min(6);
    PROPOSAL_RETRY_INITIAL
        .saturating_mul(1_u32 << doublings)
        .min(PROPOSAL_RETRY_MAX)
}

/// A composed and durably `Proposed` cutover, with the source stage still at
/// `P` and open.
pub(crate) struct ProposedOnlineCutover {
    pub(crate) operation_id: ContractMigrationOperationId,
    pub(crate) stage: RedbContractMigrationStage,
    pub(crate) required_projections: Vec<ProjectionId>,
    pub(crate) attempt: NonZeroU64,
    /// `P`, the predecessor tail `C` is bound to.
    pub(crate) predecessor: ChangelogHistoryPointV3,
    /// `C`'s position and history hash.
    pub(crate) cutover: ChangelogHistoryPointV3,
    /// Composed `C` receipt bytes bound to `P`, shipped once after `P` on
    /// caught-up follower streams while `Proposed` (`ADR-0380` decision 8).
    pub(crate) composed: riffdb_storage_api::ComposedCutoverV1,
    /// The primary's leadership epoch when `Proposed` was written.
    pub(crate) epoch: riffdb_types::LeadershipEpochV1,
}

/// Why the driver withdraws a `Proposed` attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CutoverWithdrawalCause {
    /// An operator paused the migration; the driver pauses it after the
    /// withdrawal.
    Pause,
    /// An operator aborted the migration; the driver aborts it after the
    /// withdrawal, which discards the stage as abort does.
    Abort,
    /// The predecessor committed past `P`, so `C` no longer extends its
    /// tail. A primary fence also refuses the withdrawal, so that attempt
    /// ends fenced instead. Recorded as superseded, never as a membership
    /// change; the driver proposes again after the retry delay.
    Superseded,
    /// The proposal was not held by its deadline (`ADR-0380` decisions 11
    /// and 12); the driver proposes again after the retry delay.
    Deadline,
    /// A counting follower refused to prepare the attempt (`ADR-0380`
    /// decisions 8 and 12); the driver proposes again once enough followers
    /// are ready.
    PrepareRefused,
    /// A voter-membership change withdrew this `Proposed` attempt before
    /// starting its barrier or appending a configuration (`ADR-0380` decision
    /// 13). The driver proposes again once the membership change settles.
    MembershipChange,
}

impl CutoverWithdrawalCause {
    pub(crate) const fn reason(self) -> OnlineMigrationWithdrawalReasonV1 {
        match self {
            Self::Pause => OnlineMigrationWithdrawalReasonV1::Paused,
            Self::Abort => OnlineMigrationWithdrawalReasonV1::Aborted,
            Self::Superseded => OnlineMigrationWithdrawalReasonV1::Superseded,
            Self::Deadline => OnlineMigrationWithdrawalReasonV1::Deadline,
            Self::PrepareRefused => OnlineMigrationWithdrawalReasonV1::PrepareRefused,
            Self::MembershipChange => OnlineMigrationWithdrawalReasonV1::MembershipChange,
        }
    }

    const fn rank(self) -> u8 {
        match self {
            Self::Superseded | Self::Deadline | Self::PrepareRefused => 0,
            Self::MembershipChange => 1,
            Self::Pause => 2,
            Self::Abort => 3,
        }
    }

    /// Whether the driver proposes again after this withdrawal: an
    /// operator's pause or abort ends the attempts.
    pub(crate) const fn retries(self) -> bool {
        match self {
            Self::Pause | Self::Abort => false,
            Self::Superseded | Self::Deadline | Self::PrepareRefused | Self::MembershipChange => {
                true
            }
        }
    }
}

/// The operator's request to withdraw the attempt in flight, or the control
/// plane's `Continue` re-designation drain request (`ADR-0380` decision 13),
/// read by the driver under the online receipt lock immediately before it
/// activates.
#[derive(Debug)]
pub(crate) struct CutoverProposalSignal {
    operation_id: ContractMigrationOperationId,
    requested: Mutex<Option<CutoverWithdrawalCause>>,
    /// When a `Continue` re-designation drains this proposing primary while
    /// `Proposed`, carries the oneshot completed with the successor's frontier
    /// at `C` once the swap finishes (`ADR-0380` decisions 13 and 14).
    redesignation_drain: Mutex<
        Option<tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>>,
    >,
    /// Wakes a proposal waiting for `Held(C)` when a request arrives.
    notify: tokio::sync::Notify,
}

impl CutoverProposalSignal {
    pub(crate) fn new(operation_id: ContractMigrationOperationId) -> Arc<Self> {
        Arc::new(Self {
            operation_id,
            requested: Mutex::new(None),
            redesignation_drain: Mutex::new(None),
            notify: tokio::sync::Notify::new(),
        })
    }

    /// Requests that the live `Proposed` attempt carry `C` forward for a
    /// `Continue` re-designation instead of withdrawing (`ADR-0380` decision
    /// 13). Returns `None` if a drain is already pending.
    pub(crate) fn request_redesignation_drain(
        &self,
    ) -> Option<tokio::sync::oneshot::Receiver<Option<riffdb_replication::ControlFrontierPosition>>>
    {
        let mut slot = self
            .redesignation_drain
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_some() {
            return None;
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        *slot = Some(tx);
        drop(slot);
        self.notify.notify_one();
        Some(rx)
    }

    pub(crate) fn has_redesignation_drain(&self) -> bool {
        self.redesignation_drain
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    pub(crate) fn take_redesignation_drain(
        &self,
    ) -> Option<tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>>
    {
        self.redesignation_drain
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    pub(crate) const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }

    /// Requests a withdrawal. Abort outranks pause, and nothing takes a
    /// request back once made.
    pub(crate) fn request(&self, cause: CutoverWithdrawalCause) {
        let mut slot = self
            .requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_none_or(|current| current.rank() < cause.rank()) {
            *slot = Some(cause);
        }
        drop(slot);
        // A stored permit: a waiter that registers after this still wakes.
        self.notify.notify_one();
    }

    /// The wake-up a proposal waiting for `Held(C)` listens on.
    pub(crate) const fn notified(&self) -> &tokio::sync::Notify {
        &self.notify
    }

    pub(crate) fn requested(&self) -> Option<CutoverWithdrawalCause> {
        *self
            .requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the activation critical section found for a held attempt.
pub(crate) enum ActivationDecision {
    /// The receipt is durably `Activating` and the store and coordinator
    /// backstops are set; `C` is still to be committed on the stage.
    Activating(Box<ActivatingOnlineCutover>),
    /// An operator asked for a withdrawal before activation.
    Withdraw(CutoverWithdrawalCause),
    /// The predecessor committed a transaction after `P`, which ended the
    /// attempt (`ADR-0380` decision 1); the receipt stays `Proposed` and
    /// nothing was set.
    Ended,
    /// Control-plane admission ended or the persisted vote moved away from the
    /// proposing epoch (`ADR-0380` decision 13): neither withdraw nor activate,
    /// clear backstops, and release parked callers as admission loss.
    AdmissionLost,
}

/// A durably `Activating` attempt whose `C` has not been committed on the
/// stage yet.
pub(crate) struct ActivatingOnlineCutover {
    pub(crate) operation_id: ContractMigrationOperationId,
    stage: RedbContractMigrationStage,
    required_projections: Vec<ProjectionId>,
    /// Present when this activation was triggered by a `Continue`
    /// re-designation drain (`ADR-0380` decisions 13 and 14): the commit runs
    /// through `commit_proposed_cutover_for_redesignation` and writes an
    /// `RDBOMPV1` marker beside the successor so the new-epoch hold arms.
    redesignation_drain:
        Option<tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>>,
    redesignation_marker: Option<riffdb_storage_api::OnlineMigrationPreparedMarkerV1>,
}

impl ActivatingOnlineCutover {
    /// Builds an activating cutover for a `Continue` re-designation drain
    /// (`ADR-0380` decisions 13 and 14): commits `C` from the proposal
    /// sidecar without requiring `Held(C)` under the old epoch, writes an
    /// `RDBOMPV1` marker so the successor arms the new-epoch hold, and
    /// delivers the drained frontier at `C` on `completion` after the swap.
    pub(crate) fn for_redesignation_drain(
        proposed: ProposedOnlineCutover,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        completion: tokio::sync::oneshot::Sender<
            Option<riffdb_replication::ControlFrontierPosition>,
        >,
    ) -> Result<Self, ()> {
        let marker = riffdb_storage_api::OnlineMigrationPreparedMarkerV1::new(
            proposed.operation_id,
            lineage,
            proposed.epoch,
            proposed.attempt,
            proposed.composed,
        )
        .map_err(|_| ())?;
        Ok(Self {
            operation_id: proposed.operation_id,
            stage: proposed.stage,
            required_projections: proposed.required_projections,
            redesignation_drain: Some(completion),
            redesignation_marker: Some(marker),
        })
    }

    pub(crate) fn take_redesignation_completion(
        &mut self,
    ) -> Option<tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>>
    {
        self.redesignation_drain.take()
    }

    pub(crate) fn redesignation_frontier(
        &self,
    ) -> Option<riffdb_replication::ControlFrontierPosition> {
        let marker = self.redesignation_marker.as_ref()?;
        let lineage = marker.lineage();
        let pos = marker.cutover().position();
        Some(riffdb_replication::ControlFrontierPosition {
            leadership_epoch: lineage.leadership_epoch().get(),
            transaction_sequence: pos.sequence().get(),
            history_incarnation: lineage.history_incarnation(),
            history_hash: pos.history_hash(),
            prepared_cutover: None,
            handed_off: false,
        })
    }
}

/// Writes `Activating` for a held attempt on the live predecessor
/// (`ADR-0380` decisions 1, 5 and 10), unless an operator's withdrawal
/// request came first, the predecessor moved past `P`, or the attempt's hold
/// deadline D has passed (Amendment 3 item 3).
///
/// The choice is made under the online receipt lock, the lock pause and
/// abort take to read the phase, so an operator either sees `Proposed` and
/// has the request honoured here, or sees `Activating` and the swap
/// completes. Inside it, the predecessor's sole-writer lease is the critical
/// section: the tail must equal `P` under that lease, and before the lease is
/// released the store flag is set, `seal_coordinator` sets the coordinator's
/// rejection, and `Activating` is written. No authoritative commit can land
/// between the check and the phase, or after it. A fence committed before the lease leaves the tail past `P`, so
/// nothing is activated; one that reaches the coordinator after it is refused
/// retryably and completes on the successor.
///
/// D is checked twice (Amendment 3 items 3 and 4), each time after the tail:
/// before the lease against the published tail, so an attempt already past
/// it publishes and checkpoints nothing, and under the
/// lease once the tail is found at `P`, before the store flag or the
/// coordinator backstop is raised to the activation's level. Past D nothing
/// is raised, so a fence is never refused for an attempt that then
/// withdraws, and the attempt is withdrawn with reason `Deadline`. In time,
/// the gate is committed to the swap immediately before the `Activating`
/// write, so no parked writer can reach the park ceiling between the durable
/// phase and the commitment; a failed write fails the hold. A crash leaves
/// either `Proposed` or `Activating`.
pub(crate) fn activate_held_cutover(
    maintenance_storage: &SharedMaintenanceStorage,
    signal: &CutoverProposalSignal,
    predecessor_ports: &RedbSharedPorts,
    proposed: ProposedOnlineCutover,
    coordinator: &riffdb_commit::CoordinatorCutoverSealHandle,
    deadline: crate::cutover_quorum::HoldDeadline,
    gate: &crate::cutover_hold_gate::CutoverHoldGate,
) -> Result<ActivationDecision, ()> {
    let ProposedOnlineCutover {
        operation_id,
        stage,
        required_projections,
        attempt,
        predecessor,
        cutover: _,
        composed: _,
        epoch,
    } = proposed;
    let vote_lost = std::sync::atomic::AtomicBool::new(false);
    let sealed = {
        let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
        if let Some(cause) = signal.requested() {
            return Ok(ActivationDecision::Withdraw(cause));
        }
        if deadline.passed() {
            // The tail is checked before D, as under the lease: an attempt
            // that a commit after `P` already ended is superseded, whatever
            // the clock says. This reads the published tail only, so nothing
            // is published or checkpointed for an attempt past D. The read
            // only classifies the ending: past D the attempt is withdrawn
            // either way, so a tail that cannot be read leaves it a
            // `Deadline` withdrawal rather than failing the hold.
            if predecessor_ports
                .changelog_history_tail_v3()
                .is_ok_and(|tail| tail != predecessor)
            {
                return Ok(ActivationDecision::Ended);
            }
            return Ok(ActivationDecision::Withdraw(
                CutoverWithdrawalCause::Deadline,
            ));
        }
        predecessor_ports
            .seal_for_held_cutover_in_time(
                predecessor,
                || {
                    #[cfg(feature = "test-fixtures")]
                    crate::online_cutover_probe::observe(
                        crate::online_cutover_probe::OnlineCutoverTestPoint::ActivationDeadlineCheck,
                        None,
                    );
                    !deadline.passed()
                },
                || -> Result<(), ()> {
                    use crate::cutover_report_lock::{ControlReportLock as _, ProcessReportLock};
                    let slot = maintenance_storage.read().map_err(|_| ())?;
                    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
                    let current = maintenance
                        .read_online_contract_migration_receipt(operation_id)
                        .map_err(|_| ())?
                        .ok_or(())?;
                    if current.current_phase() != OnlineMigrationPhaseV1::Proposed
                        || current.proposal_attempt() != Some(attempt)
                    {
                        return Err(());
                    }
                    // ADR-0380 decision 13 (annex 4.2): write `Activating`
                    // only under the report lock while the persisted vote
                    // still maps to the primary's epoch.
                    let written = ProcessReportLock::current().with_vote(|vote| -> Result<bool, ()> {
                        if !vote.may_commit_primary_cutover_at(epoch) {
                            vote_lost.store(true, std::sync::atomic::Ordering::Release);
                            return Ok(false);
                        }
                        coordinator.seal();
                        #[cfg(feature = "test-fixtures")]
                        crate::online_cutover_probe::observe(
                            crate::online_cutover_probe::OnlineCutoverTestPoint::SealedBeforeActivating,
                            None,
                        );
                        // Amendment 3 item 3: the swap is committed from the
                        // `Activating` write on, so parked callers wait for
                        // the release, not the park ceiling.
                        gate.commit_hold();
                        let _ = RedbOnlineMigrationController::activate_cutover(
                            maintenance,
                            operation_id,
                        )
                        .map_err(|_| ())?;
                        Ok(true)
                    })?;
                    if !written {
                        return Err(());
                    }
                    Ok(())
                },
            )
            .map_err(|_| ())?
    };
    if vote_lost.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(ActivationDecision::AdmissionLost);
    }
    match sealed {
        CutoverSealOutcome::TailMoved => Ok(ActivationDecision::Ended),
        CutoverSealOutcome::Late => Ok(ActivationDecision::Withdraw(
            CutoverWithdrawalCause::Deadline,
        )),
        CutoverSealOutcome::Sealed(Err(())) => Err(()),
        CutoverSealOutcome::Sealed(Ok(())) => {
            #[cfg(feature = "test-fixtures")]
            crate::online_cutover_probe::observe(
                crate::online_cutover_probe::OnlineCutoverTestPoint::ActivatingDurable,
                None,
            );
            Ok(ActivationDecision::Activating(Box::new(
                ActivatingOnlineCutover {
                    operation_id,
                    stage,
                    required_projections,
                    redesignation_drain: None,
                    redesignation_marker: None,
                },
            )))
        }
    }
}

/// Commits `C` on the stage of an `Activating` attempt (`ADR-0380` decision
/// 10), once the predecessor's graph has stopped.
///
/// The stage is not gracefully closed after `C`. Its clean close commits a
/// `CleanClose` transaction after `C` on the stage, so a process killed
/// before the rename restarts with a stage at neither `P` nor `C`, which
/// `online_source_stage_standing` refuses and start-up cannot resolve. The
/// successor's start-up activation records its own lifecycle after `C`.
pub(crate) fn commit_activated_cutover_on_stage(
    maintenance_storage: &SharedMaintenanceStorage,
    activating: ActivatingOnlineCutover,
) -> Result<(), ()> {
    let ActivatingOnlineCutover {
        operation_id,
        stage,
        required_projections,
        redesignation_drain: _,
        redesignation_marker,
    } = activating;
    {
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        if let Some(marker) = redesignation_marker {
            let _ = RedbOnlineMigrationController::commit_proposed_cutover_for_redesignation(
                maintenance,
                &stage,
                operation_id,
                &required_projections,
            )
            .map_err(|_| ())?;
            // Persist the `RDBOMPV1` prepared marker beside the database file
            // so the reopened successor arms the new-epoch activation hold
            // until `min(K, |S|)` hold `C` (`ADR-0380` decision 14).
            riffdb_storage_redb::write_follower_prepared_marker_durably(
                maintenance.configured_database_file(),
                &marker,
            )
            .map_err(|_| ())?;
        } else {
            let _ = RedbOnlineMigrationController::commit_activated_cutover(
                maintenance,
                &stage,
                operation_id,
                &required_projections,
            )
            .map_err(|_| ())?;
        }
    }
    stage.checkpoint_for_cutover().map_err(|_| ())?;
    drop(stage);
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::CutoverCommittedBeforeRename,
        None,
    );
    Ok(())
}

/// Renames the stage holding `C` over the database while the receipt is
/// `Activating`; the predecessor is closed.
pub(crate) fn publish_activated_cutover(
    maintenance_storage: &SharedMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
) -> Result<(), ()> {
    let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    let receipt = maintenance
        .read_online_contract_migration_receipt(operation_id)
        .map_err(|_| ())?
        .ok_or(())?;
    if receipt.current_phase() != OnlineMigrationPhaseV1::Activating {
        return Err(());
    }
    maintenance
        .publish_online_contract_migration_stage(operation_id)
        .map_err(|_| ())?;
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::RenamedBeforeSuccessorOpen,
        None,
    );
    Ok(())
}

/// On the opened successor: commits the attempt's audit intents and then
/// marks the receipt `Complete` (`ADR-0380` decisions 6 and 10).
pub(crate) fn complete_on_successor(
    maintenance_storage: &SharedMaintenanceStorage,
    successor_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
) -> Result<(), ()> {
    let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
    let slot = maintenance_storage.read().map_err(|_| ())?;
    let maintenance = slot.ordinary_ref().map_err(|_| ())?;
    let _ = RedbOnlineMigrationController::commit_proposal_audit_intents_on_store(
        maintenance,
        successor_ports,
        operation_id,
    )
    .map_err(|_| ())?;
    let _ = RedbOnlineMigrationController::complete_activated_cutover(
        maintenance,
        successor_ports,
        operation_id,
    )
    .map_err(|_| ())?;
    Ok(())
}

/// Withdraws a `Proposed` attempt on the still-open predecessor (`ADR-0380`
/// decision 12): the withdrawal row commits first, then the receipt leaves
/// `Proposed` (and is paused or aborted when an operator asked), then the
/// attempt's audit intents commit. The stage is kept unless the cause is an
/// abort. Returns the receipt's phase afterwards.
pub(crate) fn withdraw_proposed_cutover(
    maintenance_storage: &SharedMaintenanceStorage,
    predecessor_ports: &RedbSharedPorts,
    operation_id: ContractMigrationOperationId,
    cause: CutoverWithdrawalCause,
) -> Result<OnlineMigrationPhaseV1, ()> {
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalCommitting,
        None,
    );
    let phase = {
        let _receipt_guard = maintenance_storage.lock_online_receipt().map_err(|_| ())?;
        let slot = maintenance_storage.read().map_err(|_| ())?;
        let maintenance = slot.ordinary_ref().map_err(|_| ())?;
        let _ = RedbOnlineMigrationController::withdraw_cutover(
            maintenance,
            predecessor_ports,
            operation_id,
            cause.reason(),
        )
        .map_err(|_| ())?;
        let after = match cause {
            CutoverWithdrawalCause::Superseded
            | CutoverWithdrawalCause::Deadline
            | CutoverWithdrawalCause::PrepareRefused
            | CutoverWithdrawalCause::MembershipChange => maintenance
                .read_online_contract_migration_receipt(operation_id)
                .map_err(|_| ())?
                .ok_or(())?,
            CutoverWithdrawalCause::Pause => {
                RedbOnlineMigrationController::pause(maintenance, operation_id).map_err(|_| ())?
            }
            CutoverWithdrawalCause::Abort => {
                RedbOnlineMigrationController::abort(maintenance, predecessor_ports, operation_id)
                    .map_err(|_| ())?
            }
        };
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalBeforeIntents,
            None,
        );
        let _ = RedbOnlineMigrationController::commit_proposal_audit_intents_on_store(
            maintenance,
            predecessor_ports,
            operation_id,
        )
        .map_err(|_| ())?;
        after.current_phase()
    };
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalCommitted,
        None,
    );
    Ok(phase)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_retry_delay_doubles_from_one_second_to_sixty() {
        let delays: Vec<u64> = (1..=9).map(|n| proposal_retry_delay(n).as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
        assert_eq!(proposal_retry_delay(0), PROPOSAL_RETRY_INITIAL);
        assert_eq!(proposal_retry_delay(u32::MAX), PROPOSAL_RETRY_MAX);
    }

    #[test]
    fn abort_outranks_pause_and_no_request_is_taken_back() {
        let signal = CutoverProposalSignal::new(
            ContractMigrationOperationId::from_unix_milliseconds_and_random(
                1_785_000_000_000,
                [7; 10],
            )
            .unwrap(),
        );
        assert_eq!(signal.requested(), None);
        signal.request(CutoverWithdrawalCause::Pause);
        assert_eq!(signal.requested(), Some(CutoverWithdrawalCause::Pause));
        signal.request(CutoverWithdrawalCause::Abort);
        signal.request(CutoverWithdrawalCause::Pause);
        assert_eq!(signal.requested(), Some(CutoverWithdrawalCause::Abort));
    }

    // A superseded attempt is never reported as a membership change.
    #[test]
    fn each_withdrawal_cause_records_its_own_reason() {
        use OnlineMigrationWithdrawalReasonV1 as Reason;
        assert_eq!(
            CutoverWithdrawalCause::Superseded.reason(),
            Reason::Superseded
        );
        assert_eq!(CutoverWithdrawalCause::Deadline.reason(), Reason::Deadline);
        assert_eq!(
            CutoverWithdrawalCause::PrepareRefused.reason(),
            Reason::PrepareRefused
        );
        assert_eq!(CutoverWithdrawalCause::Pause.reason(), Reason::Paused);
        assert_eq!(CutoverWithdrawalCause::Abort.reason(), Reason::Aborted);
    }
}
