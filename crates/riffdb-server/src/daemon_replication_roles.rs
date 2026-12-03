//! Local role recovery precedes any connection to a configured former source.
use super::*;
use crate::config::FollowerSourceConfig;
use crate::startup::CheckedRedbStartup;
use riffdb_storage_redb::RedbCommitProfile;

#[path = "daemon_replication_roles_designation.rs"]
mod designation;

pub(crate) struct PreparedMaintenanceStartup {
    pub(crate) owner: RedbMaintenanceStorage,
    pub(crate) reconciliation: RedbMaintenanceReconciliation,
    pub(crate) promoted: Option<CheckedRedbStartup>,
}

pub(super) enum PreparedReplicationRole {
    Ready(Box<PreparedMaintenanceStartup>),
    Retry(Box<PendingPromotionStartup>),
}

pub(super) struct PendingPromotionStartup {
    pub(super) owner: RedbMaintenanceStorage,
    pub(super) request: riffdb_storage_api::ReplicationPromotionRequestV1,
}

pub(crate) fn prepare(
    path: &Path,
    alias: &DatabaseAlias,
    backup_root: &Path,
    source: Option<&FollowerSourceConfig>,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
) -> Result<PreparedMaintenanceStartup, DaemonError> {
    match prepare_role(
        path,
        alias,
        backup_root,
        source,
        inputs,
        profile,
        extent_profile,
    )? {
        PreparedReplicationRole::Ready(prepared) => Ok(*prepared),
        PreparedReplicationRole::Retry(_) => Err(DaemonError::MaintenanceDriver),
    }
}

pub(super) fn prepare_role(
    path: &Path,
    alias: &DatabaseAlias,
    backup_root: &Path,
    source: Option<&FollowerSourceConfig>,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
) -> Result<PreparedReplicationRole, DaemonError> {
    // The read-only format gate runs first on the configured store, before
    // the maintenance owner creates its backup-root layout or lock, so a
    // refused start changes nothing in the data directory or backup root
    // (AFC-015). It runs again under the owner below.
    crate::startup::refuse_foreign_format_before_role_recovery(path)
        .map_err(DaemonError::Startup)?;
    let mut owner = RedbMaintenanceStorage::acquire_for_startup_recovery(path, backup_root)
        .map_err(|source| {
            DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::BackupRootDirectory)
        })?;
    // A store this owner opens as a promoted source, at start-up or by a
    // later live promotion, keeps the configured journal extent profile.
    owner.set_journal_extent_profile(extent_profile);
    // The format is decided first, under the exclusive owner, on every role
    // path: a follower refuses another release's store with the same
    // RDB-FORMAT-0101 line and event as a primary (AFC-002, ADR-0401).
    crate::startup::refuse_foreign_format_before_role_recovery(owner.configured_database_file())
        .map_err(DaemonError::Startup)?;
    owner
        .reconcile_promotion_temporaries_for_startup()
        .map_err(|source| {
            DaemonError::maintenance_startup(
                source,
                MaintenanceStartupOrigin::ReceiptReconciliation,
            )
        })?;
    let promotions = owner.promotion_receipts().map_err(|source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    })?;
    let needs_reconciliation = promotions.receipts().iter().any(|receipt| {
        !receipt.is_terminal()
            || receipt.phase() == riffdb_storage_api::ReplicationPromotionPhaseV1::Succeeded
            || receipt.selection().is_some()
    });
    // Ordinary source startup keeps its existing format/clean-start path when
    // there is no promotion to reconcile. A configured follower must inspect an
    // existing local file even when its external ledger has been lost.
    let inspect_local = if source.is_some() {
        match fs::symlink_metadata(owner.configured_database_file()) {
            Ok(metadata) if metadata.is_file() => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => needs_reconciliation,
            _ => {
                return Err(DaemonError::maintenance_startup(
                    StorageError::new(StorageErrorKind::InvariantViolation, None),
                    MaintenanceStartupOrigin::TargetRecoveryInspection,
                ));
            }
        }
    } else {
        needs_reconciliation
    };
    // When the ledger needs reconciliation, one discovery decides the path:
    // a retired promotion (ADR-0379) takes the retired ledger join and the
    // ordinary source open with no validation walk; an unretired one is
    // reconciled as before. With nothing to reconcile, the ordinary path runs
    // unchanged and only the lost-receipt finding is looked for, after the
    // maintenance reconciliation (see `observe_retired_without_ledger`).
    let discovery = if inspect_local {
        owner.discover_promotion().map_err(|source| {
            DaemonError::maintenance_startup(
                source,
                MaintenanceStartupOrigin::ReceiptReconciliation,
            )
        })?
    } else {
        riffdb_storage_redb::PromotionDiscoveryV1::None
    };
    let (joined, record) = match discovery {
        riffdb_storage_redb::PromotionDiscoveryV1::Retired(retired) => (
            Some(owner.join_retired(*retired).map_err(|source| {
                DaemonError::maintenance_startup(
                    source,
                    MaintenanceStartupOrigin::ReceiptReconciliation,
                )
            })?),
            None,
        ),
        riffdb_storage_redb::PromotionDiscoveryV1::Unretired(record) => (None, Some(*record)),
        riffdb_storage_redb::PromotionDiscoveryV1::None => (None, None),
    };
    if let Some(joined) = joined {
        let record = joined.promotion().control();
        let designated = designation::classify(record.attempt(), Some(record.ingress()))?;
        let selection = record
            .attempt()
            .selection()
            .ok_or(DaemonError::MaintenanceDriver)?;
        if source.is_some_and(|source| {
            !designation::names_source(
                source,
                selection.source_history().lineage(),
                record.attempt().request().target().hold_id(),
                designated,
            )
        }) {
            return Err(DaemonError::MaintenanceDriver);
        }
        crate::promotion_receipt_finding::observe(joined.receipt());
        // `ADR-0380` decision 16: an `Activating` cutover is resolved before
        // the predecessor is opened as a source. The promoted open below
        // keeps the store open past the ordinary resolution, so it is
        // resolved here, once the retired ledger is joined and before the
        // open, which then opens the successor.
        super::online_migration::resolve_activating_cutover_at_startup(&owner, profile)?;
        let started = crate::startup::promotion::open_retired_promoted_redb_startup(
            &owner,
            record,
            inputs,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            profile,
        )
        .map_err(DaemonError::Startup)?;
        crate::startup::promotion::discard_abandoned_follower_migration_stages(
            owner.configured_database_file(),
        );
        let reconciliation = owner.reconcile_for_startup().map_err(|source| {
            DaemonError::maintenance_startup(
                source,
                MaintenanceStartupOrigin::ReceiptReconciliation,
            )
        })?;
        return Ok(PreparedReplicationRole::Ready(Box::new(
            PreparedMaintenanceStartup {
                owner,
                reconciliation,
                promoted: Some(started),
            },
        )));
    }
    // An unretired promotion is reconciled by opening the store it promoted.
    // A primary that proposed a cutover retired its promotion before it
    // served (`ADR-0379`), so an `Activating` cutover beside an unretired
    // one is contradictory, and start-up refuses before any open.
    if needs_reconciliation {
        super::online_migration::refuse_activating_cutover_beside_unretired_promotion(&owner)?;
    }
    let promoted = match record {
        Some(record) => {
            let designated = designation::classify(record.attempt(), Some(record.ingress()))?;
            let selection = record
                .attempt()
                .selection()
                .ok_or(DaemonError::MaintenanceDriver)?;
            if source.is_some_and(|source| {
                !designation::names_source(
                    source,
                    selection.source_history().lineage(),
                    record.attempt().request().target().hold_id(),
                    designated,
                )
            }) {
                return Err(DaemonError::MaintenanceDriver);
            }
            let store_instance = read_store_instance(&owner)?;
            let reconciled = crate::startup::promotion::reconcile_promoted_redb_startup(
                &mut owner,
                &record,
                inputs,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                profile,
            )
            .map_err(DaemonError::Startup)?;
            // A designation promotion records its Primary role, as the
            // live designation cutover does, in case a crash fell between
            // the cutover and that write. Offline and operator promotions
            // record none, so a later restore of their store is not bound
            // to this store instance.
            if designated
                && crate::replication_role_state::load_verified_role_state(path, alias)
                    .map_err(|_| DaemonError::MaintenanceDriver)?
                    .is_none()
            {
                persist_primary_role(path, alias, store_instance, selection.published_lineage())?;
            }
            // Finishes a discard that a crash cut short after the cutover. This
            // point is reached only by a node starting as the primary this
            // record promoted: its configured source is absent or is exactly
            // the source it was promoted away from (checked above). A node
            // that follows anyone else, including one demoted later, never
            // gets here, so no stage of a running follower is swept.
            crate::startup::promotion::discard_abandoned_follower_migration_stages(
                owner.configured_database_file(),
            );
            Some(reconciled)
        }
        None if needs_reconciliation => {
            if !promotions
                .receipts()
                .iter()
                .any(|r| r.phase() == riffdb_storage_api::ReplicationPromotionPhaseV1::Succeeded)
            {
                let source = source.ok_or(DaemonError::MaintenanceDriver)?;
                let request = owner
                    .pending_promotion_request()
                    .map_err(|source| {
                        DaemonError::maintenance_startup(
                            source,
                            MaintenanceStartupOrigin::ReceiptReconciliation,
                        )
                    })?
                    .ok_or(DaemonError::MaintenanceDriver)?;
                let control = designation::is_control_plane(&promotions, request)?;
                if !designation::targets_source(source, request, control) {
                    return Err(DaemonError::MaintenanceDriver);
                }
                if !control {
                    return Ok(PreparedReplicationRole::Retry(Box::new(
                        PendingPromotionStartup { owner, request },
                    )));
                }
                designation::recover(&mut owner, request, inputs, profile, path, alias)?
            } else {
                let attempt = promotions
                    .receipts()
                    .iter()
                    .find(|r| {
                        r.phase() == riffdb_storage_api::ReplicationPromotionPhaseV1::Succeeded
                    })
                    .ok_or(DaemonError::MaintenanceDriver)?;
                let designated = designation::classify(attempt, None)?;
                let selection = attempt.selection().ok_or(DaemonError::MaintenanceDriver)?;
                if source.is_some_and(|source| {
                    !designation::names_source(
                        source,
                        selection.source_history().lineage(),
                        attempt.request().target().hold_id(),
                        designated,
                    )
                }) {
                    return Err(DaemonError::MaintenanceDriver);
                }
                Some(
                    crate::startup::promotion::reconcile_restored_redb_startup(
                        &mut owner,
                        attempt,
                        inputs,
                        Arc::new(std::sync::atomic::AtomicBool::new(false)),
                        profile,
                    )
                    .map_err(DaemonError::Startup)?,
                )
            }
        }
        None => None,
    };
    // None is never permission to ignore a pending or unmatched success receipt.
    // The same exclusive owner validates all ordinary and migration inventory.
    let reconciliation = owner.reconcile_for_startup().map_err(|source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    })?;
    if !inspect_local {
        observe_retired_without_ledger(&mut owner)?;
    }
    Ok(PreparedReplicationRole::Ready(Box::new(
        PreparedMaintenanceStartup {
            owner,
            reconciliation,
            promoted,
        },
    )))
}

fn read_store_instance(
    owner: &RedbMaintenanceStorage,
) -> Result<riffdb_types::StoreInstanceId, DaemonError> {
    owner.read_store_instance_id().map_err(|source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    })
}

/// A promotion completed at restart records the node's Primary role state,
/// exactly as the live cutover does (`daemon_promotion`), so every later
/// start opens the store as the primary without its former source.
fn persist_primary_role(
    path: &Path,
    alias: &DatabaseAlias,
    store_instance: riffdb_types::StoreInstanceId,
    lineage: riffdb_storage_api::ChangelogLineageV3,
) -> Result<(), DaemonError> {
    crate::replication_role_state::persist_role_state(
        path,
        alias,
        store_instance,
        &crate::replication_role_state::PersistedReplicationRoleV1::Primary {
            database_id: crate::replication_role_state::format_uuid_hyphenated(
                lineage.database_id().as_bytes(),
            ),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
        },
    )
    .map_err(|_| DaemonError::MaintenanceDriver)
}

/// With nothing in the ledger to reconcile, the ordinary start-up path opens
/// the store unchanged; a retired promotion then only owes its lost-receipt
/// finding (ADR-0379 decision 11). This runs after the maintenance
/// reconciliation and before the ordinary open. A store whose discovery fails
/// (a corrupt or replaced target) is not proven retired and is left to the
/// ordinary path, which validates it in full, refuses it, or routes it to
/// staged recovery; a store discovered as retired takes the strict ledger
/// join, whose refusal stops the start.
fn observe_retired_without_ledger(owner: &mut RedbMaintenanceStorage) -> Result<(), DaemonError> {
    if !matches!(
        riffdb_storage_redb::preflight_durable_format_path(owner.configured_database_file()),
        Ok(riffdb_storage_redb::RedbDurableFormatPreflight::OpenCurrent)
    ) {
        return Ok(());
    }
    let Ok(riffdb_storage_redb::PromotionDiscoveryV1::Retired(retired)) =
        owner.discover_promotion()
    else {
        return Ok(());
    };
    let joined = owner.join_retired(*retired).map_err(|source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    })?;
    crate::promotion_receipt_finding::observe(joined.receipt());
    Ok(())
}

#[cfg(test)]
#[path = "daemon_replication_roles_tests.rs"]
mod tests;
