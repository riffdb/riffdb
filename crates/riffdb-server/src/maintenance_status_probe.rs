//! Explicit fixture-only schedule points inside long maintenance work, used to
//! prove that status reads answer while it runs (ADR-0389); normal builds
//! contain no probe or hook.

use std::sync::OnceLock;

/// Closed schedule points inside work that holds the maintenance slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaintenanceStatusTestPoint {
    /// An online backup holds the slot and its receipt is `Offline`,
    /// immediately before it builds the backup artifact.
    OnlineBackupArtifactBuild,
    /// A promotion holds the slot inside its cutover, after the cutover is
    /// applied and before the promoted startup reconciles.
    PromotionCutover,
    /// An online backup holds the slot after renaming its terminal receipt
    /// into place, before its lifecycle transition and release.
    OnlineBackupTerminalReceipt,
    /// An online scrub holds the slot after renaming its terminal receipt
    /// into place, before its lifecycle transition and release.
    OnlineScrubTerminalReceipt,
    /// A start found the slot held by a task whose receipt is terminal and
    /// begins waiting for its release (ADR-0389 Amendment 2). Observed on the
    /// waiting blocking task; an observer must not block it.
    StartAwaitingTerminalRelease,
}

type Probe = dyn Fn(MaintenanceStatusTestPoint) + Send + Sync;
static PROBE: OnceLock<Box<Probe>> = OnceLock::new();

/// Installs one process fixture observer before starting the daemon. The
/// observer runs on the thread doing the work and may block it.
pub fn install_maintenance_status_probe(
    probe: impl Fn(MaintenanceStatusTestPoint) + Send + Sync + 'static,
) -> bool {
    PROBE.set(Box::new(probe)).is_ok()
}

pub(crate) fn observe(point: MaintenanceStatusTestPoint) {
    if let Some(probe) = PROBE.get() {
        probe(point);
    }
}
