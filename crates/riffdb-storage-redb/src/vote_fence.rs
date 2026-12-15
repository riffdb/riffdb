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
/// passes. Only the drain of journaled commands is exempt: the coordinator
/// admitted each against the vote before it became durable in the journal,
/// and its outcome is released only after a release check at the admitted
/// epoch. The drain does move the history head that frontier reports read,
/// as ADR-0387 decision 6(a) lets already durable frames drain after a vote
/// moves: the journal is this node's durable record of them, so a report
/// that excluded them would understate what it holds. A follower's received frames, an
/// epoch step, a promotion and a restore anchor are written by their own
/// owners and never reach this check; the step and the anchors move the
/// lineage to the designated epoch in their own transaction.
pub(crate) fn require_permitted(
    attribution: ChangelogAttributionV3,
    epoch: LeadershipEpochV1,
) -> Result<(), StorageError> {
    let drained = matches!(
        attribution,
        ChangelogAttributionV3::JournaledApplicationGroup
            | ChangelogAttributionV3::JournaledServiceAudit
    );
    if drained || permits(epoch) {
        return Ok(());
    }
    Err(storage_error(StorageErrorKind::Unavailable))
}
