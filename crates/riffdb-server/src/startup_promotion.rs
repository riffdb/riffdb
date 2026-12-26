//! Join an exactly reconciled cutover to the ordinary server startup proof.
use super::*;
use riffdb_storage_api::{ChangelogPublicationPort, StoredPromotionAdministrationV1};
#[cfg(test)]
use riffdb_storage_redb::RedbMaintenanceStorage;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Discards the follower-side stages of contract migrations that a promotion
/// abandoned, and reports them.
///
/// A follower stages an online contract migration beside its store and swaps
/// the stage in when the primary's cutover arrives. A follower promoted before
/// that swap becomes a primary on the previous contract: the cutover belongs
/// to the lineage it left, no frame will ever complete the stage, and follower
/// startup, which is the only sweep of these files, never runs again. The
/// caller must hold the store exclusively with no receiver running, and must
/// not be on an async executor thread: this reads and removes files. A failed
/// discard is reported in the event and retried by the next promoted startup,
/// which finds the files again.
pub(crate) fn discard_abandoned_follower_migration_stages(database: &std::path::Path) {
    discard_abandoned_follower_migration_stages_with_dropped(database, None);
}

pub(crate) fn discard_abandoned_follower_migration_stages_with_dropped(
    database: &std::path::Path,
    dropped_cutover: Option<(
        riffdb_types::ContractMigrationOperationId,
        Option<riffdb_types::ContractBundleHash>,
    )>,
) {
    // Discard any stale `.derived` sidecar written by a follower migration
    // stage so the newly promoted primary never opens frozen derived tables
    // (`ADR-0380` consequences: follower live projection rows).
    let mut derived = database.as_os_str().to_os_string();
    derived.push(".derived");
    let _ = std::fs::remove_file(std::path::Path::new(&derived));

    let operations: std::collections::BTreeSet<String> = database
        .parent()
        .zip(database.file_name().and_then(|name| name.to_str()))
        .and_then(|(parent, file_name)| {
            let prefix = format!(".{file_name}.follower-migration-");
            let entries = std::fs::read_dir(parent).ok()?;
            Some(
                entries
                    .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                    .filter_map(|name| {
                        let (operation, _) = name.strip_prefix(&prefix)?.split_once(".stage")?;
                        Some(operation.to_owned())
                    })
                    .collect(),
            )
        })
        .unwrap_or_default();
    if operations.is_empty() && dropped_cutover.is_none() {
        return;
    }
    let stages_discarded = if operations.is_empty() {
        true
    } else {
        riffdb_storage_redb::sweep_orphaned_follower_online_migration_stages(database, &[]).is_ok()
    };
    let (dropped_cutover_operation_id, dropped_cutover_candidate_bundle_hash) =
        match dropped_cutover {
            Some((op_id, candidate_hash)) => (
                Some(op_id.to_string()),
                candidate_hash
                    .map(|hash| crate::replication_role_state::format_hex(hash.as_bytes())),
            ),
            None => (None, None),
        };
    crate::operational_logging::emit(
        crate::operational_logging::OperationalEvent::PromotionAbandonedMigration {
            operations: operations.len().max(usize::from(dropped_cutover.is_some())),
            stages_discarded,
            dropped_cutover_operation_id,
            dropped_cutover_candidate_bundle_hash,
        },
    );
}

/// Resumes committed authority only. The owner remains exclusively held and no
/// peer, clock, fresh identifier, or new cutover is selected by this path.
pub(crate) fn reconcile_promoted_redb_startup(
    owner: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    record: &StoredPromotionAdministrationV1,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
    profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let store = timed(StartupStage::StoreOpen, || {
        owner.reconcile_committed_promotion(
            record,
            inputs.clone(),
            Arc::clone(&cancellation),
            profile,
            publication.clone(),
        )
    })?;
    let mut checked =
        complete_promoted_redb_startup(store, inputs, cancellation, publication, reader)?;
    if let Some(selection) = record.attempt().selection() {
        retire_pre_promotion_bootstrap_scratch(
            owner.ordinary_ref().configured_database_file(),
            selection.source_history(),
        );
    }
    checked.promotion = Some(record.clone());
    Ok(checked)
}

/// Retires any pending follower bootstrap attachment scratch beside `database`
/// once a promotion has reconciled. A follower promoted before a tail stream
/// with `claim_pending` retired `<db>.riffreceiver/transfer/` would otherwise
/// retain an older-incarnation transfer manifest; if later deposed and rebuilt
/// via `DeposedStart::Rebuild`, `connect_managed` would recover that obsolete
/// manifest and fail with `ForeignLineage`.
fn retire_pre_promotion_bootstrap_scratch(
    database: &std::path::Path,
    source_history: riffdb_storage_api::ChangelogHistoryStateV3,
) {
    let mut receiver_root = database.as_os_str().to_os_string();
    receiver_root.push(".riffreceiver");
    let receiver_root = std::path::PathBuf::from(receiver_root);
    if !receiver_root.exists() {
        return;
    }
    if let Ok(repository) =
        riffdb_storage_redb::RedbBootstrapReceiverRepository::open(&receiver_root)
        && matches!(repository.attachment_manifest(), Ok(Some(_)))
    {
        let _ = repository.retire_before_fork_crossing(database, source_history);
    }
}

/// Starts a primary whose current promotion is retired (`ADR-0379`). The
/// exclusive owner has already taken the retired ledger join; the store opens
/// through the ordinary source open on the owner's pinned file and the
/// ordinary start-up validation, with no promotion validation walk.
pub(crate) fn open_retired_promoted_redb_startup(
    owner: &impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    record: &StoredPromotionAdministrationV1,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
    profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let store = timed(StartupStage::StoreOpen, || {
        owner.open_retired_promotion_source(profile, publication.clone())
    })?;
    let mut checked =
        complete_promoted_redb_startup(store, inputs, cancellation, publication, reader)?;
    if let Some(selection) = record.attempt().selection() {
        retire_pre_promotion_bootstrap_scratch(
            owner.ordinary_ref().configured_database_file(),
            selection.source_history(),
        );
    }
    checked.promotion = Some(record.clone());
    Ok(checked)
}

fn complete_promoted_redb_startup(
    store: RedbStore,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
    publication: Arc<crate::replication_publication::ReplicationPublication>,
    reader: crate::replication_publication::ReplicationPublishedSnapshots,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    check_cancellation(&cancellation)?;
    let initialized = match DatabaseInitializationExecutor::new(store).probe()? {
        DatabaseInitializationDecision::Existing(initialized) => initialized,
        DatabaseInitializationDecision::NeedsInitialization(_) => {
            return Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::InitializationIdentityMismatch,
            ));
        }
    };
    let mut checked = complete_initialized_redb_startup(initialized, inputs)?;
    check_cancellation(&cancellation)?;
    publication.observe_published_snapshot_v3(
        checked
            .operational_ports
            .published_changelog_snapshot_v3()?,
    );
    checked.replication_publisher = Some(publication);
    checked.replication_publications = Some(reader);
    Ok(checked)
}

/// A checked restore supersedes the old promotion anchor while its original
/// external audit remains retained. Storage rejoins that history before the
/// ordinary catalog proof and publication channel become operational.
pub(crate) fn reconcile_restored_redb_startup(
    owner: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    attempt: &riffdb_storage_api::ReplicationPromotionReceiptV1,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
    profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let store = timed(StartupStage::StoreOpen, || {
        owner.reconcile_restored_promotion(
            attempt,
            inputs.clone(),
            Arc::clone(&cancellation),
            profile,
            publication.clone(),
        )
    })?;
    complete_promoted_redb_startup(store, inputs, cancellation, publication, reader)
}

fn check_cancellation(cancellation: &AtomicBool) -> Result<(), RedbStartupError> {
    if cancellation.load(Ordering::Acquire) {
        Err(RedbStartupError::Storage(StorageError::new(
            riffdb_storage_api::StorageErrorKind::Unavailable,
            None,
        )))
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "startup_promotion_tests.rs"]
pub(crate) mod tests;
