//! The persisted-vote fence on every history receipt a node writes itself
//! (ADR-0408 decision 7, annex 4.2: voter frontiers are frozen once they
//! vote).
//!
//! A configured control plane governs exactly one database per process, so
//! the source is process-wide and installed once, after the persisted vote
//! is published and before the store opens. Without it nothing is fenced.

use riffdb_storage_api::{ChangelogAttributionV3, StorageError, StorageErrorKind};
use riffdb_types::LeadershipEpochV1;

use crate::error::storage_error;

/// Reads the epoch this node's persisted vote maps to, if any.
pub(crate) type VoteEpochSource =
    std::sync::Arc<dyn Fn() -> Option<LeadershipEpochV1> + Send + Sync>;

static VOTE_EPOCH: std::sync::OnceLock<VoteEpochSource> = std::sync::OnceLock::new();

#[cfg(feature = "test-fixtures")]
thread_local! {
    static SCOPED_VOTE_EPOCH: std::cell::RefCell<Option<VoteEpochSource>> =
        const { std::cell::RefCell::new(None) };
}

/// RAII guard restoring the previous thread-local simulated vote-epoch source.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub struct VoteEpochGuard {
    previous: Option<VoteEpochSource>,
}

#[cfg(feature = "test-fixtures")]
impl Drop for VoteEpochGuard {
    fn drop(&mut self) {
        SCOPED_VOTE_EPOCH.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// Installs a per-node vote-epoch source for the current thread until dropped.
#[cfg(feature = "test-fixtures")]
pub(crate) fn enter(source: VoteEpochSource) -> VoteEpochGuard {
    let previous = SCOPED_VOTE_EPOCH.with(|slot| slot.borrow_mut().replace(source));
    VoteEpochGuard { previous }
}

/// Installs the vote source; only the first call takes effect.
pub(crate) fn install(source: VoteEpochSource) -> bool {
    VOTE_EPOCH.set(source).is_ok()
}

/// Whether this node may write a receipt of its own on a history whose
/// lineage epoch is `epoch`: not once its vote maps above it.
pub(crate) fn permits(epoch: LeadershipEpochV1) -> bool {
    #[cfg(feature = "test-fixtures")]
    {
        let scoped = SCOPED_VOTE_EPOCH.with(|slot| slot.borrow().clone());
        if let Some(source) = scoped {
            return source().is_none_or(|vote| vote <= epoch);
        }
    }
    VOTE_EPOCH
        .get()
        .and_then(|source| source())
        .is_none_or(|vote| vote <= epoch)
}

/// The fence at the physical receipt owner every primary-side receipt
/// passes, distinguishing already-durable journal-frame drains
/// (`drained_journal = true`, ADR-0387 decision 6(a)) from direct primary
/// writes (`drained_journal = false`, ADR-0408 decision 7). Every journaled
/// frame kind was admitted against the vote before becoming durable in the
/// journal and must remain drainable into redb once a later vote moves: the
/// journal is this node's durable record of them, so a report that excluded
/// them would understate what it holds. A follower's received frames, an
/// epoch step, a promotion and a restore anchor are written by their own
/// owners and never reach this check; the step and the anchors move the
/// lineage to the designated epoch in their own transaction.
pub(crate) fn require_permitted_for_origin(
    attribution: ChangelogAttributionV3,
    epoch: LeadershipEpochV1,
    drained_journal: bool,
) -> Result<(), StorageError> {
    let drained = matches!(
        attribution,
        ChangelogAttributionV3::JournaledApplicationGroup
            | ChangelogAttributionV3::JournaledServiceAudit
    ) || (drained_journal
        && matches!(
            attribution,
            ChangelogAttributionV3::RetentionPrune
                | ChangelogAttributionV3::HistoryReclamation
                | ChangelogAttributionV3::ApplicationInstallationCampaign
                | ChangelogAttributionV3::OutboxTransition
                | ChangelogAttributionV3::EventConsumerTransition
        ));
    if drained || permits(epoch) {
        return Ok(());
    }
    Err(storage_error(StorageErrorKind::Unavailable))
}

#[cfg(all(test, feature = "test-fixtures"))]
mod tests {
    use super::*;

    // req: REP-005, REC-003
    #[test]
    fn drained_journal_maintenance_frames_bypass_vote_fence_while_direct_writes_remain_fenced() {
        let e2 = LeadershipEpochV1::new(2).unwrap();
        let e3 = LeadershipEpochV1::new(3).unwrap();
        let _guard = enter(std::sync::Arc::new(move || Some(e3)));

        // Direct writes at epoch 2 remain strictly vote-fenced once vote moves to 3.
        assert_eq!(
            require_permitted_for_origin(ChangelogAttributionV3::RetentionPrune, e2, false)
                .unwrap_err()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(
            require_permitted_for_origin(ChangelogAttributionV3::HistoryReclamation, e2, false)
                .unwrap_err()
                .kind(),
            StorageErrorKind::Unavailable
        );
        // Already-durable journaled maintenance frames remain drainable into redb.
        for attr in [
            ChangelogAttributionV3::RetentionPrune,
            ChangelogAttributionV3::HistoryReclamation,
            ChangelogAttributionV3::ApplicationInstallationCampaign,
            ChangelogAttributionV3::OutboxTransition,
            ChangelogAttributionV3::EventConsumerTransition,
        ] {
            assert!(
                require_permitted_for_origin(attr, e2, true).is_ok(),
                "{attr:?} must remain drainable when drained_journal=true"
            );
        }
        // Non-journaled direct attributions remain vote-fenced even if drained_journal=true.
        assert_eq!(
            require_permitted_for_origin(
                ChangelogAttributionV3::ProjectionSourceMaintenance,
                e2,
                true
            )
            .unwrap_err()
            .kind(),
            StorageErrorKind::Unavailable
        );
    }
}
