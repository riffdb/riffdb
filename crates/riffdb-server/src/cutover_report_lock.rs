//! The boundary through which a node decides, under ADR-0387's report lock,
//! whether it may commit a held contract cutover itself (`ADR-0380`
//! decisions 8, 10 and 16; ADR-0387 annex 4.2).
//!
//! A node commits `C` from its marker (a follower) or its proposal sidecar
//! (the proposing primary, restarted while `Activating`) only while its
//! persisted vote still maps to the epoch the cutover was held under.
//! Without a control plane there is no vote and the node may commit. The
//! control-plane implementation, which reads the vote under the lock the
//! frontier reports are read under, belongs to WP-983; until it exists a
//! node under a control plane never commits a held cutover itself and waits
//! for `C` to arrive from the designee.

/// The persisted vote as read under the report lock.
///
/// WP-983 adds the variant for a readable vote, `MapsTo(epoch)`, which may
/// commit exactly when `epoch` is the epoch of the marker (a follower) or of
/// the proposing primary's receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistedVote {
    /// No ADR-0387 control plane is configured: the node is governed by
    /// registered followers and direct-fence promotion, and has no vote.
    NoControlPlane,
    /// A control plane is configured and its vote cannot be read under the
    /// report lock yet.
    Unavailable,
}

impl PersistedVote {
    /// Whether a node holding this vote may commit a held cutover itself.
    #[must_use]
    pub(crate) const fn may_commit_held_cutover(self) -> bool {
        match self {
            Self::NoControlPlane => true,
            Self::Unavailable => false,
        }
    }
}

/// Runs a decision under the report lock with the persisted vote. The
/// decision must finish under the lock: the vote can move as soon as the
/// lock is released (ADR-0387 decision 6a).
pub(crate) trait ControlReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R;
}

/// The report lock of a node without a control plane: no lock, no vote.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NoControlPlaneReportLock;

impl ControlReportLock for NoControlPlaneReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        under_lock(PersistedVote::NoControlPlane)
    }
}

/// The report lock of a node under a control plane until WP-983 provides
/// the real one: the vote is never available, so the node never commits a
/// held cutover itself.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PendingControlPlaneReportLock;

impl ControlReportLock for PendingControlPlaneReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        under_lock(PersistedVote::Unavailable)
    }
}

/// This process's report lock.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ProcessReportLock {
    NoControlPlane(NoControlPlaneReportLock),
    ControlPlane(PendingControlPlaneReportLock),
}

impl ProcessReportLock {
    /// The lock for this process's configuration.
    #[must_use]
    pub(crate) fn current() -> Self {
        if crate::control_plane_host::configured() {
            Self::ControlPlane(PendingControlPlaneReportLock)
        } else {
            Self::NoControlPlane(NoControlPlaneReportLock)
        }
    }
}

impl ControlReportLock for ProcessReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        match self {
            Self::NoControlPlane(lock) => lock.with_vote(under_lock),
            Self::ControlPlane(lock) => lock.with_vote(under_lock),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_node_without_a_control_plane_commits_a_held_cutover_for_now() {
        assert!(NoControlPlaneReportLock.with_vote(PersistedVote::may_commit_held_cutover));
        assert!(!PendingControlPlaneReportLock.with_vote(PersistedVote::may_commit_held_cutover));
    }
}
