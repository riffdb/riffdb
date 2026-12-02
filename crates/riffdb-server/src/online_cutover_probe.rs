//! Explicit fixture-only schedule observations for online contract migration cutover;
//! normal builds contain no probe or hook.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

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
    /// `C` is composed on the stage and the hold deadline D is about to be
    /// checked, before the sidecar and `Proposed` are written (`ADR-0380`
    /// Amendment 3 items 1 and 3). No gate.
    ComposedBeforeProposal,
    /// After the receipt is durably `Proposed` (sidecar synced) and its
    /// write-ahead audit log is open, before the driver decides between
    /// activation and withdrawal. No gate.
    ProposalDurable,
    /// A quorum proposal's wait for `Held(C)` ended (held, deadline, refusal
    /// or an operator's request), before it withdraws or activates. No gate.
    ProposalWaitEnded,
    /// Inside the `Activating` critical section, under the predecessor's
    /// writer lease: the tail equals `P` and the hold deadline D is about to
    /// be checked; nothing is raised to the activation's level yet
    /// (`ADR-0380` Amendment 3 item 3). No gate.
    ActivationDeadlineCheck,
    /// Inside the `Activating` critical section: the tail equals `P`, D has
    /// not passed, the store flag and the coordinator backstop are set, and
    /// `Activating` is not written yet; the gate still admits controls. No
    /// gate.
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
    /// The driver is about to commit the withdrawal of a `Proposed`
    /// attempt, before it takes the online receipt lock. No gate.
    WithdrawalCommitting,
    /// After the withdrawal committed and the receipt left `Proposed`,
    /// before the attempt's written-ahead audit intents commit. No gate.
    WithdrawalBeforeIntents,
    /// After the withdrawal committed and the receipt left `Proposed`,
    /// before the gate releases. No gate.
    WithdrawalCommitted,
    /// The receipt is `Proposed`: whether the store flag and the
    /// coordinator backstop are set (`ADR-0380` decision 5). No gate.
    ProposalBackstops {
        /// The predecessor's store flag.
        store: bool,
        /// The coordinator's backstop.
        coordinator: bool,
    },
    /// The attempt ended on the live predecessor (withdrawn, or fenced):
    /// whether the store flag and the coordinator backstop are still set.
    /// No gate.
    WithdrawalBackstops {
        /// The predecessor's store flag.
        store: bool,
        /// The coordinator's backstop.
        coordinator: bool,
    },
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
    /// The stage converged and is ready to propose: how far the slowest
    /// registered follower's acknowledged position trails the head, in
    /// changelog sequences and in the bytes of the frames between them
    /// (`u64::MAX` beyond 4,096 frames or 256 MiB). Reported only with a
    /// registered follower. No gate.
    ReadinessLag {
        /// Changelog sequences from the acknowledged position to the head.
        sequences: u64,
        /// Bytes of the frames between them.
        bytes: u64,
    },
    /// The successor's routes are installed and the parked callers released:
    /// the end of the swap. No gate.
    SuccessorReleased,
}

type Probe = dyn Fn(OnlineCutoverTestPoint, Option<&Arc<CutoverHoldGate>>) + Send + Sync;
static PROBE: OnceLock<Box<Probe>> = OnceLock::new();

/// Installs one process fixture observer before starting the daemon.
pub fn install_online_cutover_probe(
    probe: impl Fn(OnlineCutoverTestPoint, Option<&Arc<CutoverHoldGate>>) + Send + Sync + 'static,
) -> bool {
    PROBE.set(Box::new(probe)).is_ok()
}

static CREDITED_PARK_MICROS: AtomicU64 = AtomicU64::new(0);

/// Credits `parked`, the time a test held the cutover driver at a barrier,
/// so that time is not counted against the attempt's hold deadline
/// (`ADR-0380` Amendment 3). A fixture's induced slowness is never credited.
pub fn credit_cutover_park(parked: Duration) {
    let micros = u64::try_from(parked.as_micros()).unwrap_or(u64::MAX);
    CREDITED_PARK_MICROS.fetch_add(micros, Ordering::AcqRel);
}

/// The barrier time credited so far.
pub(crate) fn credited_parks() -> Duration {
    Duration::from_micros(CREDITED_PARK_MICROS.load(Ordering::Acquire))
}

/// Records how a cutover attempt ended before activating (`ADR-0380`
/// Amendment 3 item 6), one line per attempt, when
/// `RIFFDB_TEST_CUTOVER_ENDINGS=<file>` names a file: `deadline_before_proposal`,
/// or the withdrawal's cause (`deadline`, `superseded`, `prepare_refused`,
/// `pause`, `abort`), or `fenced`. A daemon test reads it to tell the causes
/// apart, which status, holding only the last, cannot. Absent from default
/// builds.
pub(crate) fn record_ended_attempt(ending: &str) {
    use std::io::Write as _;
    let Some(path) = std::env::var_os("RIFFDB_TEST_CUTOVER_ENDINGS") else {
        return;
    };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = file.write_all(format!("{ending}\n").as_bytes());
    }
}

pub(crate) fn observe(point: OnlineCutoverTestPoint, gate: Option<&Arc<CutoverHoldGate>>) {
    if let Some(probe) = PROBE.get() {
        probe(point, gate);
    }
}
