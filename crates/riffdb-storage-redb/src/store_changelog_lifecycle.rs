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
    // The lifecycle receipt is deferred, not refused, once the vote maps
    // above the lineage epoch, so activation and close still advance the
    // lifecycle state (ADR-0408 decision 7).
    if !crate::vote_fence::permits_for_database(
        history.lineage().database_id(),
        history.lineage().leadership_epoch(),
    ) {
        return Ok(None);
    }
    // Likewise once this lineage is handed off: a former primary writes no
    // frame at its epoch past `S_handoff` (ADR-0387 Amendment 2 item 1), so
    // its activation and close leave the history ending at the hand-off.
    {
        #[cfg(feature = "test-fixtures")]
        let skip_handoff_defer = crate::seam_storage_neg_controls::write_past_handoff();
        #[cfg(not(feature = "test-fixtures"))]
        let skip_handoff_defer = false;
        let meta = transaction.open_table(META).map_err(table_error)?;
        if !skip_handoff_defer
            && crate::primary_admission_roots::read(&meta)?.is_some_and(|admission| {
                admission
                    .handoff()
                    .is_some_and(|handoff| handoff.lineage() == history.lineage())
            })
        {
            return Ok(None);
        }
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
