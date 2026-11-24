//! Local role recovery precedes any connection to a configured former source.
use super::*;
use crate::config::FollowerSourceConfig;
use crate::startup::CheckedRedbStartup;
use riffdb_storage_redb::RedbCommitProfile;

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
    backup_root: &Path,
    source: Option<&FollowerSourceConfig>,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
) -> Result<PreparedMaintenanceStartup, DaemonError> {
    match prepare_role(path, backup_root, source, inputs, profile)? {
        PreparedReplicationRole::Ready(prepared) => Ok(*prepared),
        PreparedReplicationRole::Retry(_) => Err(DaemonError::MaintenanceDriver),
    }
}

pub(super) fn prepare_role(
    path: &Path,
    backup_root: &Path,
    source: Option<&FollowerSourceConfig>,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
) -> Result<PreparedReplicationRole, DaemonError> {
    let mut owner = RedbMaintenanceStorage::acquire_for_startup_recovery(path, backup_root)
        .map_err(|source| {
            DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::BackupRootDirectory)
        })?;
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
    // A retired promotion (ADR-0379) takes the retired ledger join and the
    // ordinary start-up path with no validation walk, also when its external
    // ledger was lost, which the standing finding then reports. Only a store
    // the ordinary open would accept is probed when nothing else needs it.
    //
    // When nothing in the ledger needs reconciliation, a store whose
    // discovery fails (a corrupt or replaced target) is not proven retired
    // and takes today's ordinary path unchanged: that path validates it in
    // full, refuses it, or routes it to staged recovery. A store discovered
    // as retired always takes the strict ledger join, whose refusal stops
    // the start; the probe never admits a store on its own failure.
    let probe_retired = inspect_local
        || (matches!(
            riffdb_storage_redb::preflight_durable_format_path(owner.configured_database_file()),
            Ok(riffdb_storage_redb::RedbDurableFormatPreflight::OpenCurrent)
        ) && matches!(
            owner.discover_promotion(),
            Ok(riffdb_storage_redb::PromotionDiscoveryV1::Retired(_))
        ));
    let joined = if probe_retired {
        owner.join_retired_promotion().map_err(|source| {
            DaemonError::maintenance_startup(
                source,
                MaintenanceStartupOrigin::ReceiptReconciliation,
            )
        })?
    } else {
        None
    };
    if let Some(joined) = joined {
        let record = joined.promotion().control();
        let selection = record
            .attempt()
            .selection()
            .ok_or(DaemonError::MaintenanceDriver)?;
        if source.is_some_and(|source| {
            source.lineage != selection.evidence().fence().lineage()
                || source.hold != record.attempt().request().target().hold_id()
        }) {
            return Err(DaemonError::MaintenanceDriver);
        }
        crate::promotion_receipt_finding::observe(joined.receipt());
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
    let record = if inspect_local {
        owner.discover_committed_promotion().map_err(|source| {
            DaemonError::maintenance_startup(
                source,
                MaintenanceStartupOrigin::ReceiptReconciliation,
            )
        })?
    } else {
        None
    };
    let promoted = match record {
        Some(record) => {
            let selection = record
                .attempt()
                .selection()
                .ok_or(DaemonError::MaintenanceDriver)?;
            if source.is_some_and(|source| {
                source.lineage != selection.evidence().fence().lineage()
                    || source.hold != record.attempt().request().target().hold_id()
            }) {
                return Err(DaemonError::MaintenanceDriver);
            }
            let reconciled = crate::startup::promotion::reconcile_promoted_redb_startup(
                &mut owner,
                &record,
                inputs,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                profile,
            )
            .map_err(DaemonError::Startup)?;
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
                let target = request.target();
                if target.database_id() != source.lineage.database_id()
                    || target.history_incarnation() != source.lineage.history_incarnation()
                    || target.leadership_epoch() != source.lineage.leadership_epoch()
                    || target.hold_id() != source.hold
                {
                    return Err(DaemonError::MaintenanceDriver);
                }
                return Ok(PreparedReplicationRole::Retry(Box::new(
                    PendingPromotionStartup { owner, request },
                )));
            }
            let attempt = promotions
                .receipts()
                .iter()
                .find(|r| r.phase() == riffdb_storage_api::ReplicationPromotionPhaseV1::Succeeded)
                .ok_or(DaemonError::MaintenanceDriver)?;
            let selection = attempt.selection().ok_or(DaemonError::MaintenanceDriver)?;
            if source.is_some_and(|source| {
                source.lineage != selection.evidence().fence().lineage()
                    || source.hold != attempt.request().target().hold_id()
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
        None => None,
    };
    // None is never permission to ignore a pending or unmatched success receipt.
    // The same exclusive owner validates all ordinary and migration inventory.
    let reconciliation = owner.reconcile_for_startup().map_err(|source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    })?;
    Ok(PreparedReplicationRole::Ready(Box::new(
        PreparedMaintenanceStartup {
            owner,
            reconciliation,
            promoted,
        },
    )))
}

#[cfg(test)]
#[path = "daemon_replication_roles_tests.rs"]
mod tests;
