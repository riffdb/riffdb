//! The persisted-vote fence on every history receipt a node writes itself
//! (ADR-0408 decision 7, annex 4.2: voter frontiers are frozen once they
//! vote).
//!
//! Each configured control plane registers a vote source keyed by its
//! [`DatabaseId`] (`ADR-0444`) before opening its store so sibling databases
//! sharing a process never fence one another. Without a registered source
//! nothing is fenced.

use std::collections::BTreeMap;
use std::sync::{LazyLock, PoisonError, RwLock};

use riffdb_storage_api::{ChangelogAttributionV3, StorageError, StorageErrorKind};
use riffdb_types::{DatabaseId, LeadershipEpochV1};

use crate::error::storage_error;

/// Reads the epoch this node's persisted vote maps to, if any.
pub(crate) type VoteEpochSource =
    std::sync::Arc<dyn Fn() -> Option<LeadershipEpochV1> + Send + Sync>;

static VOTE_EPOCH: std::sync::OnceLock<VoteEpochSource> = std::sync::OnceLock::new();
static VOTE_EPOCHS_BY_DATABASE: LazyLock<RwLock<BTreeMap<DatabaseId, VoteEpochSource>>> =
    LazyLock::new(|| RwLock::new(BTreeMap::new()));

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

/// Installs (or refreshes) the per-database persisted-vote fence (`ADR-0444`).
pub(crate) fn install_for_database(database_id: DatabaseId, source: VoteEpochSource) {
    VOTE_EPOCHS_BY_DATABASE
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(database_id, source);
}

/// Whether this node may write a receipt of its own on a history whose
/// lineage epoch is `epoch`: not once its vote maps above it.
#[cfg(test)]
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

/// Per-database persisted-vote fence (`ADR-0444`): checks the thread-local
/// simulator override, then `database_id`'s dedicated vote source, and falls
/// back to the legacy single-database source only if none is registered for
/// `database_id`.
pub(crate) fn permits_for_database(database_id: DatabaseId, epoch: LeadershipEpochV1) -> bool {
    #[cfg(feature = "test-fixtures")]
    {
        let scoped = SCOPED_VOTE_EPOCH.with(|slot| slot.borrow().clone());
        if let Some(source) = scoped {
            return source().is_none_or(|vote| vote <= epoch);
        }
    }
    if let Some(source) = VOTE_EPOCHS_BY_DATABASE
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&database_id)
        .cloned()
    {
        return source().is_none_or(|vote| vote <= epoch);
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
#[cfg(test)]
pub(crate) fn require_permitted_for_origin(
    attribution: ChangelogAttributionV3,
    epoch: LeadershipEpochV1,
    drained_journal: bool,
) -> Result<(), StorageError> {
    require_permitted_with(attribution, drained_journal, || permits(epoch))
}

/// Per-database physical receipt fence (`ADR-0444`).
pub(crate) fn require_permitted_for_origin_and_database(
    database_id: DatabaseId,
    attribution: ChangelogAttributionV3,
    epoch: LeadershipEpochV1,
    drained_journal: bool,
) -> Result<(), StorageError> {
    require_permitted_with(attribution, drained_journal, || {
        permits_for_database(database_id, epoch)
    })
}

fn require_permitted_with(
    attribution: ChangelogAttributionV3,
    drained_journal: bool,
    permitted: impl FnOnce() -> bool,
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
    if drained || permitted() {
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

    #[test]
    fn vote_fence_isolates_distinct_databases() {
        let db_a = DatabaseId::from_bytes([
            0x01, 0x90, 0x00, 0x00, 0x00, 0x01, 0x70, 0x00, 0x80, 0x00, 0, 0, 0, 0, 0, 0x01,
        ])
        .unwrap();
        let db_b = DatabaseId::from_bytes([
            0x01, 0x90, 0x00, 0x00, 0x00, 0x02, 0x70, 0x00, 0x80, 0x00, 0, 0, 0, 0, 0, 0x02,
        ])
        .unwrap();
        let e2 = LeadershipEpochV1::new(2).unwrap();
        let e5 = LeadershipEpochV1::new(5).unwrap();

        install_for_database(db_a, std::sync::Arc::new(move || Some(e5)));
        install_for_database(db_b, std::sync::Arc::new(move || Some(e2)));

        assert!(!permits_for_database(db_a, e2));
        assert!(permits_for_database(db_a, e5));
        assert!(permits_for_database(db_b, e2));
        assert_eq!(
            require_permitted_for_origin_and_database(
                db_a,
                ChangelogAttributionV3::RetentionPrune,
                e2,
                false,
            )
            .unwrap_err()
            .kind(),
            StorageErrorKind::Unavailable
        );
        assert!(
            require_permitted_for_origin_and_database(
                db_b,
                ChangelogAttributionV3::RetentionPrune,
                e2,
                false,
            )
            .is_ok()
        );
    }
}
