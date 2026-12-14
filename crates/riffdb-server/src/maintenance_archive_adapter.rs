//! V3 admission through the existing policy proof, receipt owner and trigger queue.
use super::*;
use riffdb_service::{
    ArchiveBackupFrontier, ArchiveRestoreObservation, RestoreArchivedBackupRequest,
};
use riffdb_storage_api::{
    OfflineArchiveReceiptPersistencePort, OfflineMaintenanceReceiptCreateResultV3,
    OfflineMaintenanceReceiptV3,
};

pub(super) fn admit(
    controller: &MaintenanceController,
    start: AuthorizedOfflineMaintenanceStart,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let AuthorizedOfflineMaintenanceStart::RestoreArchivedBackup {
        request,
        authorization,
        credential,
    } = start
    else {
        return Err(OfflineMaintenanceStartPortError::Integrity);
    };
    ensure_exact_proof(
        &authorization,
        &OfflineMaintenanceAuthorizationRequest::restore_backup(
            request.operation_id(),
            request.input_hash(),
        ),
    )?;
    let receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        request.operation_id(),
        request.backup_name().clone(),
        request.archive_name().clone(),
        request.stop(),
        request.input_hash(),
        request.confirmation(),
        admission_from_proof(&authorization),
        Some(authorization.database_id()),
    )
    .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
    admit_candidate(controller, request, receipt, credential)
}

fn admit_candidate(
    controller: &MaintenanceController,
    request: RestoreArchivedBackupRequest,
    candidate: OfflineMaintenanceReceiptV3,
    credential: riffdb_auth::RetainedOpaqueCredential,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let id = request.operation_id();
    // ADR-0389 Amendment 2: a repeat is answered from its published receipt
    // before the slot is consulted, once the receipt directory sync has made
    // the published receipt durable.
    {
        use riffdb_storage_redb::OfflineMaintenanceReceiptReadV1 as Found;
        match terminal_release::published_for_repeat(controller, id) {
            // Decision 7: reusing an identity for another kind is the stable mismatch.
            Some(Found::Maintenance(_) | Found::Retire(_) | Found::Scrub(_)) => {
                return Err(OfflineMaintenanceStartPortError::InputMismatch);
            }
            Some(Found::Archive(receipt)) => {
                check_repeat(&request, &candidate, &receipt)?;
                if receipt.current_phase().is_terminal() {
                    drop(credential);
                    return start_result(OfflineMaintenanceStartDisposition::Terminal, &receipt);
                }
                if controller.lifecycle.is_active_operation(id) {
                    drop(credential);
                    return start_result(
                        OfflineMaintenanceStartDisposition::AlreadyAccepted,
                        &receipt,
                    );
                }
            }
            None => {}
        }
    }
    let is_online = controller.lifecycle.online_execution_enabled();
    let holder = if is_online {
        riffdb_service::MaintenanceBusyV1::online_restore(id)
    } else {
        riffdb_service::MaintenanceBusyV1::offline_maintenance(id)
    };
    let (custody_guard, mut storage_slot) = lock_start_storage(controller, id, holder, is_online)?;
    let mut storage = storage_slot
        .ordinary_mut()
        .map_err(|_| OfflineMaintenanceStartPortError::Unavailable)?;
    if storage
        .read_receipt(id)
        .map_err(|e| {
            map_start_read_error(
                controller,
                id,
                riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                e,
            )
        })?
        .is_some()
        || storage
            .read_retire_receipt(id)
            .map_err(|e| {
                map_start_read_error(
                    controller,
                    id,
                    riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                    e,
                )
            })?
            .is_some()
        || storage
            .read_scrub_receipt(id)
            .map_err(|e| {
                map_start_read_error(
                    controller,
                    id,
                    riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                    e,
                )
            })?
            .is_some()
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    let existing = storage.read_archive_receipt(id).map_err(|e| {
        map_start_read_error(
            controller,
            id,
            riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
            e,
        )
    })?;
    let was_existing = existing.is_some();
    let mut receipt = match existing {
        Some(receipt) => {
            // A previous replacement may have returned uncertainty after rename.
            // Reading those bytes alone does not establish parent-directory durability.
            storage.replace_archive_receipt(&receipt).map_err(|e| {
                map_receipt_create_error(
                    controller,
                    id,
                    riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                    e,
                )
            })?;
            receipt
        }
        None => {
            if !controller.lifecycle.maintenance_start_available() {
                return Err(controller
                    .lifecycle
                    .active_holder()
                    .or_else(|| {
                        controller.migration_exclusion.current_owner().map(|owner| {
                            riffdb_service::MaintenanceBusyV1::contract_migration(
                                owner.operation_id,
                            )
                        })
                    })
                    .map_or(
                        OfflineMaintenanceStartPortError::Unavailable,
                        OfflineMaintenanceStartPortError::Busy,
                    ));
            }
            // ADR-0050 amendment decision 3: a backup name with no published
            // backup, or a retired one, is refused before any receipt or
            // drain, exactly as for an ordinary restore.
            if let Some(refusal) = storage
                .ordinary_ref()
                .backup_name_refusal(
                    riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                    candidate.backup_name(),
                )
                .map_err(|e| {
                    map_start_read_error(
                        controller,
                        id,
                        riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                        e,
                    )
                })?
            {
                return Err(backup_name_refused(refusal));
            }
            // ADR-0050 archive-name amendment, decisions 6 and 7: after the
            // backup name, an archive name configured for no archive of this
            // database is refused before any receipt or drain. The driver's
            // own lookup stays as the fail-closed check.
            if !controller.archive_configured(candidate.archive_name()) {
                return Err(OfflineMaintenanceStartPortError::ArchiveNameNotConfigured);
            }
            match storage
                .create_or_read_archive_receipt(&candidate)
                .map_err(|e| {
                    map_receipt_create_error(
                        controller,
                        id,
                        riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
                        e,
                    )
                })? {
                OfflineMaintenanceReceiptCreateResultV3::Created => candidate.clone(),
                OfflineMaintenanceReceiptCreateResultV3::Existing(receipt) => *receipt,
            }
        }
    };
    check_repeat(&request, &candidate, &receipt)?;
    if receipt.current_phase().is_terminal() {
        drop(credential);
        return start_result(OfflineMaintenanceStartDisposition::Terminal, &receipt);
    }
    let disposition = match controller.lifecycle.claim_nonterminal_receipt(id) {
        Ok(MaintenanceReceiptClaim::AlreadyActive) => {
            drop(credential);
            return start_result(
                OfflineMaintenanceStartDisposition::AlreadyAccepted,
                &receipt,
            );
        }
        Ok(MaintenanceReceiptClaim::Reacquired) => {
            if was_existing {
                OfflineMaintenanceStartDisposition::AlreadyAccepted
            } else {
                OfflineMaintenanceStartDisposition::Accepted
            }
        }
        Err(_) => return Err(OfflineMaintenanceStartPortError::Integrity),
    };
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Accepted {
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                OfflineMaintenanceReceiptPhaseV1::Draining,
            ))
            .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
        // Replacing an already-current V3 also synchronizes its parent. A mere
        // reread is insufficient to resolve an uncertain rename or directory sync.
        if storage.replace_archive_receipt(&receipt).is_err()
            && storage.replace_archive_receipt(&receipt).is_err()
        {
            controller.lifecycle.fail_closed(id);
            return Err(OfflineMaintenanceStartPortError::OutcomeUnknown);
        }
    }
    let (start_ready, ready) = oneshot::channel();
    let mut custody_guard = Some(custody_guard);
    let trigger = MaintenanceTrigger::RestoreArchivedBackup {
        request,
        credential,
        start_ready: ready,
        custody: custody_guard.take(),
    };
    if let Err(error) = controller.triggers.try_send(trigger) {
        custody_guard = error.into_inner().take_custody();
        controller.lifecycle.fail_closed(id);
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::failed(
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ))
            .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
        storage
            .replace_archive_receipt(&receipt)
            .map_err(|_| OfflineMaintenanceStartPortError::OutcomeUnknown)?;
        let result = start_result(OfflineMaintenanceStartDisposition::Terminal, &receipt);
        drop(storage);
        drop(storage_slot);
        drop(custody_guard);
        return result;
    }
    let result = start_result(disposition, &receipt);
    drop(storage);
    drop(storage_slot);
    drop(custody_guard);
    let _ = start_ready.send(());
    result
}

/// Whether an existing V3 receipt answers this exact archive restore: the
/// same operation and input, and the database the current proof names.
fn check_repeat(
    request: &RestoreArchivedBackupRequest,
    candidate: &OfflineMaintenanceReceiptV3,
    receipt: &OfflineMaintenanceReceiptV3,
) -> Result<(), OfflineMaintenanceStartPortError> {
    if receipt.operation_id() != request.operation_id()
        || receipt.backup_name() != request.backup_name()
        || receipt.archive_name() != request.archive_name()
        || receipt.stop() != request.stop()
        || receipt.input_hash() != request.input_hash()
        || receipt.replacement_confirmation() != request.confirmation()
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    // The current global policy proof is rechecked on every call. After success
    // the restored database may differ from the former target's database id.
    let current = candidate.source_database_id();
    if receipt.source_database_id() != current
        && !(receipt.current_phase().is_terminal() && receipt.staged_database_id() == current)
    {
        return Err(OfflineMaintenanceStartPortError::Integrity);
    }
    Ok(())
}

pub(crate) fn start_result(
    disposition: OfflineMaintenanceStartDisposition,
    receipt: &OfflineMaintenanceReceiptV3,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    OfflineMaintenanceStartResult::new(
        disposition,
        observation(receipt).map_err(|_| OfflineMaintenanceStartPortError::Integrity)?,
    )
    .map_err(|_| OfflineMaintenanceStartPortError::Integrity)
}

pub(super) fn observation(
    receipt: &OfflineMaintenanceReceiptV3,
) -> Result<OfflineMaintenanceOperationObservation, OfflineMaintenanceObservationPortError> {
    let transition = receipt
        .transitions()
        .last()
        .ok_or(OfflineMaintenanceObservationPortError::Integrity)?;
    let detail = ArchiveRestoreObservation::new(
        receipt.archive_name().clone(),
        receipt.stop(),
        receipt.selection().map(|selected| {
            ArchiveBackupFrontier::new(selected.backup().included_application_frontier())
        }),
        receipt.restored_frontier(),
    )
    .map_err(|_| OfflineMaintenanceObservationPortError::Integrity)?;
    OfflineMaintenanceOperationObservation::new(
        receipt.operation_id(),
        receipt.operation_kind(),
        receipt.backup_name().clone(),
        receipt.input_hash(),
        map_phase(transition.receipt_phase()),
        transition.failure().map(map_failure).transpose()?,
    )
    .and_then(|observation| observation.with_archive_restore(detail))
    .map_err(|_| OfflineMaintenanceObservationPortError::Integrity)
}

/// Inventory decoding keeps version collisions distinct from malformed receipts.
pub(super) fn refuse_archive_collision(
    controller: &MaintenanceController,
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    id: OfflineMaintenanceOperationId,
) -> Result<(), OfflineMaintenanceStartPortError> {
    let inventory = storage.validate_archive_receipt_inventory().map_err(|e| {
        map_start_read_error(
            controller,
            id,
            riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup,
            e,
        )
    })?;
    if inventory
        .receipts()
        .iter()
        .any(|receipt| receipt.operation_id() == id)
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    Ok(())
}

#[cfg(test)]
#[path = "maintenance_archive_adapter_tests.rs"]
mod tests;
