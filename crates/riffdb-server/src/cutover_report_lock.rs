//! The boundary through which a node decides, under ADR-0387's report lock,
//! whether it may propose, prepare, or commit a held contract cutover itself
//! (`ADR-0380` decisions 8, 10, 13 and 16; ADR-0387 annex 4.2).
//!
//! A primary writes `Proposed` or `Activating`, or commits `C` from its
//! proposal sidecar on restart while `Activating`, only while its persisted
//! vote still maps to its leadership epoch. A follower prepares `C` or acts
//! on a `cutover_held` notice only while its persisted vote does not map
//! above the stream or marker epoch. Without a control plane there is no vote
//! and the node may proceed.

use std::sync::Arc;

use riffdb_commit::ControlVoteCell;
use riffdb_types::LeadershipEpochV1;

/// The persisted vote as read under the report lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistedVote {
    /// No ADR-0387 control plane is configured: the node is governed by
    /// registered followers and direct-fence promotion, and has no vote.
    NoControlPlane,
    /// A control plane is configured and the node has not yet persisted any
    /// vote.
    Unvoted,
    /// A control plane is configured and the persisted vote maps to this
    /// leadership epoch.
    MapsTo(LeadershipEpochV1),
    /// A control plane is configured and its vote cannot be read under the
    /// report lock yet.
    Unavailable,
}

impl PersistedVote {
    /// Whether a primary holding this vote may write `Proposed` or
    /// `Activating`, or commit a held cutover from its own sidecar at `epoch`
    /// (`ADR-0380` decisions 13 and 16).
    #[must_use]
    pub(crate) const fn may_commit_primary_cutover_at(self, epoch: LeadershipEpochV1) -> bool {
        match self {
            Self::NoControlPlane => true,
            Self::MapsTo(voted) => voted.get() == epoch.get(),
            Self::Unvoted | Self::Unavailable => false,
        }
    }

    /// Whether a follower holding this vote may prepare a proposed cutover or
    /// act on a `cutover_held` notice for `epoch` (`ADR-0380` decisions 8 and
    /// 10, ADR-0387 decision 6a): no persisted vote maps above `epoch`.
    #[must_use]
    pub(crate) const fn admits_follower_epoch(self, epoch: LeadershipEpochV1) -> bool {
        match self {
            Self::NoControlPlane | Self::Unvoted => true,
            Self::MapsTo(voted) => voted.get() <= epoch.get(),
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

/// The report lock of a node under a control plane when the vote cell is not
/// initialized yet: fail closed.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnavailableControlPlaneReportLock;

impl ControlReportLock for UnavailableControlPlaneReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        under_lock(PersistedVote::Unavailable)
    }
}

/// The report lock backed by ADR-0387's `ControlVoteCell`.
#[derive(Clone, Debug)]
pub(crate) struct ControlPlaneVoteReportLock(Arc<ControlVoteCell>);

impl ControlPlaneVoteReportLock {
    pub(crate) fn new(vote: Arc<ControlVoteCell>) -> Self {
        Self(vote)
    }
}

impl ControlReportLock for ControlPlaneVoteReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        self.0.under_report_lock(|voted| {
            let vote = match voted {
                Some(epoch) => PersistedVote::MapsTo(epoch),
                None => PersistedVote::Unvoted,
            };
            under_lock(vote)
        })
    }
}

/// This process's report lock.
#[derive(Clone, Debug)]
pub(crate) enum ProcessReportLock {
    NoControlPlane(NoControlPlaneReportLock),
    ControlPlane(ControlPlaneVoteReportLock),
    Unavailable(UnavailableControlPlaneReportLock),
}

impl ProcessReportLock {
    /// The lock for this process's configuration.
    #[must_use]
    pub(crate) fn current() -> Self {
        if !crate::control_plane_host::hosted() {
            Self::NoControlPlane(NoControlPlaneReportLock)
        } else if let Some(vote) = crate::control_plane_host::vote_cell() {
            Self::ControlPlane(ControlPlaneVoteReportLock::new(vote))
        } else {
            Self::Unavailable(UnavailableControlPlaneReportLock)
        }
    }
}

impl ControlReportLock for ProcessReportLock {
    fn with_vote<R>(&self, under_lock: impl FnOnce(PersistedVote) -> R) -> R {
        match self {
            Self::NoControlPlane(lock) => lock.with_vote(under_lock),
            Self::ControlPlane(lock) => lock.with_vote(under_lock),
            Self::Unavailable(lock) => lock.with_vote(under_lock),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_lock_enforces_primary_and_follower_vote_rules() {
        let e1 = LeadershipEpochV1::new(1).unwrap();
        let e2 = LeadershipEpochV1::new(2).unwrap();
        let e3 = LeadershipEpochV1::new(3).unwrap();

        assert!(NoControlPlaneReportLock.with_vote(|v| v.may_commit_primary_cutover_at(e2)));
        assert!(NoControlPlaneReportLock.with_vote(|v| v.admits_follower_epoch(e2)));
        assert!(
            !UnavailableControlPlaneReportLock.with_vote(|v| v.may_commit_primary_cutover_at(e2))
        );
        assert!(!UnavailableControlPlaneReportLock.with_vote(|v| v.admits_follower_epoch(e2)));

        let cell = Arc::new(ControlVoteCell::new());
        let lock = ControlPlaneVoteReportLock::new(Arc::clone(&cell));
        // Unvoted: follower may prepare/apply under epoch 2, primary may not.
        assert!(!lock.with_vote(|v| v.may_commit_primary_cutover_at(e2)));
        assert!(lock.with_vote(|v| v.admits_follower_epoch(e2)));

        cell.publish(e2);
        assert!(lock.with_vote(|v| v.may_commit_primary_cutover_at(e2)));
        assert!(!lock.with_vote(|v| v.may_commit_primary_cutover_at(e1)));
        assert!(lock.with_vote(|v| v.admits_follower_epoch(e2)));
        assert!(lock.with_vote(|v| v.admits_follower_epoch(e3)));
        assert!(!lock.with_vote(|v| v.admits_follower_epoch(e1)));

        cell.publish(e3);
        assert!(!lock.with_vote(|v| v.may_commit_primary_cutover_at(e2)));
        assert!(!lock.with_vote(|v| v.admits_follower_epoch(e2)));
    }
}
