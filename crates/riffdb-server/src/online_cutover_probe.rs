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
    /// Immediately after `finalize_online_stage_under_cutover_hold` captures `final_point`.
    AfterFinalTailCapture,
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
