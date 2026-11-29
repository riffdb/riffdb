//! Explicit fixture-only schedule observations for online contract migration cutover;
//! normal builds contain no probe or hook.

use std::sync::{Arc, OnceLock};

use crate::cutover_hold_gate::CutoverHoldGate;

/// Closed deterministic schedule points for online cutover proofs (`ADR-0352`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OnlineCutoverTestPoint {
    /// Immediately before `CutoverHoldGate::begin_hold()` activates.
    BeforeHoldBegin,
    /// Immediately after `CutoverHoldGate::begin_hold()`, before `wait_for_in_flight_drain()`.
    HoldBegunBeforeDrain,
    /// Immediately after `propose_online_stage_under_cutover_hold` captures `final_point`.
    AfterFinalTailCapture,
    /// After the receipt is durably `Proposed` (sidecar synced) and its
    /// write-ahead audit log is open, before the driver decides between
    /// activation and withdrawal. No gate.
    ProposalDurable,
    /// A quorum proposal's wait for `Held(C)` ended (held, deadline, refusal
    /// or an operator's request), before it withdraws or activates. No gate.
    ProposalWaitEnded,
    /// Inside the `Activating` critical section: the tail equals `P`, the
    /// store flag and the coordinator backstop are set, and `Activating` is
    /// not written yet; the gate still admits controls. No gate.
    SealedBeforeActivating,
    /// After the receipt is durably `Activating`, before `C` commits on the
    /// stage. No gate.
    ActivatingDurable,
    /// After `C` committed on the stage, before the rename. No gate.
    CutoverCommittedBeforeRename,
    /// After the rename, before the successor opens. No gate.
    RenamedBeforeSuccessorOpen,
    /// A pause or abort found the receipt `Proposed` and asked the driver
    /// to withdraw. No gate.
    WithdrawalRequested,
    /// After the withdrawal committed and the receipt left `Proposed`,
    /// before the attempt's written-ahead audit intents commit. No gate.
    WithdrawalBeforeIntents,
    /// After the withdrawal committed and the receipt left `Proposed`,
    /// before the gate releases. No gate.
    WithdrawalCommitted,
    /// Immediately after `CuttingOver` defers back to `CatchingUp` when hold budget is exceeded.
    DeferredBackToCatchingUp,
    /// After each bounded slice of the `Snapshotting` stage copy, on the
    /// background worker, before it checks for a stop request. No gate.
    SnapshotStageCopy,
    /// After the `Snapshotting` worker publishes the `pre-migration-<id>`
    /// backup and before its receipt names it. No gate.
    AfterSnapshotBackupPublished,
    /// Before start-up reconciles a persisted online receipt, outside the
    /// online receipt lock. No gate.
    BeforeStartupReconcile,
    /// A registered follower's stream open was admitted to advance its hold
    /// row (no proposal freeze was open), before the acknowledgement commits.
    /// No gate.
    AcknowledgementAdmitted,
    /// A quorum proposal froze the hold rows and is waiting for the
    /// acknowledgements admitted before the freeze, before `P` is read. No
    /// gate.
    FreezeDrainingAcknowledgements,
}

type Probe = dyn Fn(OnlineCutoverTestPoint, Option<&Arc<CutoverHoldGate>>) + Send + Sync;
static PROBE: OnceLock<Box<Probe>> = OnceLock::new();

/// Installs one process fixture observer before starting the daemon.
pub fn install_online_cutover_probe(
    probe: impl Fn(OnlineCutoverTestPoint, Option<&Arc<CutoverHoldGate>>) + Send + Sync + 'static,
) -> bool {
    PROBE.set(Box::new(probe)).is_ok()
}

pub(crate) fn observe(point: OnlineCutoverTestPoint, gate: Option<&Arc<CutoverHoldGate>>) {
    if let Some(probe) = PROBE.get() {
        probe(point, gate);
    }
}
