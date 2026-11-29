//! Non-recursive receipt preflight for the existing lifecycle transaction owners.
//! No transaction, commit, publication or lifecycle decision is owned here.

use super::*;
use crate::changelog_v3_write::{PreparedHistoryAdvance, value_error};
use riffdb_storage_api::{
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
};

pub(super) enum LifecycleSource {
    Clean,
    Dirty,
}

/// Reads the epoch this node's persisted vote maps to, if any.
pub(crate) type VoteEpochSource =
    std::sync::Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync>;

/// The persisted-vote source of the control plane governing this process's
/// database, once one is configured (ADR-0387 annex 4.1).
static VOTE_EPOCH: std::sync::OnceLock<VoteEpochSource> = std::sync::OnceLock::new();

/// Installs the vote source; only the first call takes effect.
pub(crate) fn install_vote_epoch(source: VoteEpochSource) -> bool {
    VOTE_EPOCH.set(source).is_ok()
}

/// Whether a lifecycle receipt may be written on a history at `epoch`: not
/// once this node's vote maps above it. A node writes no history receipt at
/// an epoch below its vote's, so its frozen frontier stays frozen and a
/// restarted `Continue` designee's first receipt is its epoch step
/// (ADR-0408 decision 7). The lifecycle state itself still advances.
fn lifecycle_receipt_permitted(epoch: riffdb_types::LeadershipEpochV1) -> bool {
    VOTE_EPOCH
        .get()
        .and_then(|source| source())
        .is_none_or(|vote| vote <= epoch)
}

#[cfg(test)]
pub(super) fn crash_edge(edge: &str) {
    if std::env::var("RIFFDB_V3_LIFECYCLE_EDGE").ok().as_deref() == Some(edge) {
        std::process::exit(93);
    }
}

pub(super) fn prepare(
    transaction: &WriteTransaction,
    source: LifecycleSource,
    database_id: DatabaseId,
    history_incarnation: u64,
) -> Result<Option<PreparedHistoryAdvance>, StorageError> {
    // Transitional routing until the complete production activation gate lands.
    // Any surviving V3 control requires strict roots; no partial state is healed.
    if !crate::changelog_v3_journal::has_write_recovery_roots(transaction)? {
        return Ok(None);
    }
    let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(transaction)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if history.lineage().database_id() != database_id
        || history.lineage().history_incarnation() != history_incarnation
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    if !lifecycle_receipt_permitted(history.lineage().leadership_epoch()) {
        return Ok(None);
    }
    let sequence = history
        .expected_allocator()
        .allocate_one()
        .map_err(value_error)?
        .0;
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id,
            history_incarnation,
            predecessor: Some(history.tail().sequence()),
            sequence,
            predecessor_frontier: history.tail().frontier(),
            covered_frontier: history.tail().frontier(),
            prior_history_hash: history.tail().history_hash(),
        },
        match source {
            LifecycleSource::Clean => ChangelogAttributionV3::CleanClose,
            LifecycleSource::Dirty => ChangelogAttributionV3::DirtyActivation,
        },
        Vec::new(),
        history.lineage().catalog_digest(),
    )
    .map_err(value_error)?;
    PreparedHistoryAdvance::prepare(transaction, &receipt).map(Some)
}
