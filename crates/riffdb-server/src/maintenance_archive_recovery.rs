//! Recovery admission authenticates a fully validated private archive candidate.
use super::*;
use riffdb_service::RestoreArchivedBackupRequest;
use riffdb_storage_api::OfflineMaintenanceReceiptCreateResultV3;

pub(in crate::maintenance_driver) fn matches_request(
    receipt: &OfflineMaintenanceReceiptV3,
    request: &RestoreArchivedBackupRequest,
) -> bool {
    receipt.operation_id() == request.operation_id()
        && receipt.input_hash() == request.input_hash()
        && receipt.backup_name() == request.backup_name()
        && receipt.archive_name() == request.archive_name()
        && receipt.stop() == request.stop()
        && receipt.replacement_confirmation() == request.confirmation()
}

pub(in crate::maintenance_driver) fn run_recovery(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    request: RestoreArchivedBackupRequest,
    credential: Option<RetainedOpaqueCredential>,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let id = request.operation_id();
    let mut receipt = storage.read_archive_receipt(id).map_err(|_| {
        lifecycle.fail_closed(id);
        MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
        )
    })?;
    if receipt
        .as_ref()
        .is_some_and(|r| !matches_request(r, &request))
    {
        return Err(MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    if receipt.as_ref().is_some_and(|r| {
        r.source_database_id().is_none() && r.selection().is_none() && !is_format_refusal(r)
    }) {
        lifecycle.fail_closed(id);
        return Err(MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    if let Some(terminal) = receipt.as_ref().filter(|r| is_format_refusal(r)) {
        // `ADR-0404` Amendment 2 decision 1: a retry of an authorized refusal
        // is authorized again and answers the same receipt; recovery stays
        // open.
        let authorized = credential.as_ref().is_some_and(|credential| {
            authorize_published_recovery_retry(
                storage.ordinary_ref(),
                request.backup_name(),
                credential,
                id,
                request.input_hash(),
                dependencies,
                false,
            )
            .is_ok()
        });
        if !authorized {
            return Err(MaintenanceDriverFailure::without_receipt(
                id,
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed,
            ));
        }
        return Err(MaintenanceDriverFailure {
            operation_id: id,
            failure: terminal
                .transitions()
                .last()
                .and_then(|t| t.failure())
                .unwrap_or(OfflineMaintenanceReceiptFailureV1::InternalFailure),
            terminal_receipt: None,
            archive_terminal_receipt: Some(Box::new(terminal.clone())),
        });
    }
    if receipt.is_none() {
        // `ADR-0404` Amendment 2: authorized before the backup's markers are
        // read; a request no authority can authorize is denied uniformly.
        match super::authorize_recovery_format(
            storage.ordinary_ref(),
            request.backup_name(),
            credential.as_ref(),
            id,
            request.input_hash(),
            dependencies,
        ) {
            Ok(super::RecoveryFormatGate::Readable) => {}
            Ok(super::RecoveryFormatGate::Refused { admission, failure }) => {
                return Err(record_format_refusal(storage, &request, admission, failure));
            }
            Err(failure) => return Err(MaintenanceDriverFailure::without_receipt(id, failure)),
        }
    }
    if let Some(terminal) = receipt.as_ref().filter(|r| r.current_phase().is_terminal()) {
        if let Some(credential) = credential
            && let Err(failure) = authorize_published_recovery_retry(
                storage.ordinary_ref(),
                request.backup_name(),
                &credential,
                id,
                request.input_hash(),
                dependencies,
                true,
            )
        {
            return Err(MaintenanceDriverFailure::without_receipt(id, failure));
        }
        // Return the retained outcome without performing another restore. Resolve
        // parent synchronization before claiming those terminal bytes are durable.
        storage.replace_archive_receipt(terminal).map_err(|_| {
            lifecycle.fail_closed(id);
            MaintenanceDriverFailure::without_receipt(
                id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        lifecycle.fail_closed(id);
        return Err(MaintenanceDriverFailure {
            operation_id: id,
            failure: terminal
                .transitions()
                .last()
                .and_then(|t| t.failure())
                .unwrap_or(OfflineMaintenanceReceiptFailureV1::InternalFailure),
            terminal_receipt: None,
            archive_terminal_receipt: Some(Box::new(terminal.clone())),
        });
    }
    let receipt_was_absent = receipt.is_none();
    let result = (|| {
        if lifecycle.stage() != MaintenanceLifecycleStage::Offline
            || lifecycle.claim_nonterminal_receipt(id) != Ok(MaintenanceReceiptClaim::AlreadyActive)
        {
            return Err(DriverFault::Lifecycle);
        }
        use OfflineMaintenanceReceiptPhaseV1::*;
        let published = if let Some(receipt) = &receipt {
            matches!(receipt.current_phase(), ArtifactPublished | Validating)
                || (receipt.current_phase() == Offline
                    && storage
                        .archive_restore_target_matches(id)
                        .map_err(DriverFault::ArtifactStorage)?)
        } else {
            false
        };
        if !published {
            let credential = credential.ok_or(DriverFault::StagedAuthorization)?;
            let live_authorized = super::preauthorize_live_target_if_present(
                storage.ordinary_ref(),
                &credential,
                id,
                request.input_hash(),
                dependencies,
            )
            .map_err(|failure| match failure {
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed => {
                    DriverFault::StagedAuthorization
                }
                OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable => {
                    DriverFault::ArtifactUnavailable
                }
                _ => DriverFault::Validation,
            })?;
            // Without a live authority only the staged backup can authorize a
            // new request, so every failure before that authorization is the
            // uniform denial a missing backup name receives (F-42, `ADR-0404`
            // Amendment 2 decision 2).
            let archive_configured = dependencies.archives.iter().any(|(database, archive)| {
                database == storage.ordinary_ref().configured_database_file()
                    && archive.name() == request.archive_name()
            });
            let unproven = |fault: DriverFault| {
                if receipt_was_absent && !live_authorized {
                    super::log_masked_archive_fault(
                        request.backup_name(),
                        request.archive_name(),
                        archive_configured,
                        fault.receipt_failure(),
                    );
                    DriverFault::StagedAuthorization
                } else {
                    fault
                }
            };
            let configured = dependencies
                .archives
                .iter()
                .find(|(database, archive)| {
                    database == storage.ordinary_ref().configured_database_file()
                        && archive.name() == request.archive_name()
                })
                .map(|(_, archive)| archive)
                .ok_or(DriverFault::ArtifactUnavailable)
                .map_err(unproven)?;
            let repository = storage
                .ordinary_ref()
                .open_recovery_archive_repository(
                    request.backup_name(),
                    configured.path(),
                    configured.encryption(),
                )
                .map_err(DriverFault::ArtifactStorage)
                .map_err(unproven)?;
            let candidate = storage
                .ordinary_ref()
                .stage_owned_archive_recovery_restore_candidate(
                    id,
                    request.backup_name(),
                    dependencies.startup_inputs.clone(),
                )
                .map_err(DriverFault::ArtifactStorage)
                .map_err(unproven)?;
            let cancellation = Arc::new(AtomicBool::new(false));
            let candidate = match receipt.as_ref().and_then(|r| r.selection()) {
                Some(selection) => candidate.begin_selected_archive_replay(
                    repository,
                    selection.clone(),
                    &cancellation,
                ),
                None => candidate.begin_archive_replay(repository, &cancellation),
            }
            .map_err(DriverFault::ArtifactStorage)
            .map_err(unproven)?;
            let selection = candidate.selection().clone();
            if let Some(receipt) = receipt.as_mut() {
                // A previously admitted current-source restore freezes selection
                // before replay, even when its current target is now unavailable.
                if receipt.current_phase() == Accepted && receipt.source_database_id().is_some() {
                    advance(storage, receipt, Draining)?;
                }
                if matches!(receipt.current_phase(), Accepted | Draining) {
                    advance(storage, receipt, Offline)?;
                }
                let mut selected = receipt.clone();
                selected
                    .record_selection(selection.clone())
                    .map_err(|_| DriverFault::ReceiptValue)?;
                update(storage, receipt, selected)?;
            }
            let mut prepared = candidate
                .prepare_restore_with_projection_rebuild(
                    request.stop(),
                    dependencies.startup_inputs.clone(),
                    cancellation,
                    &ArchiveProjectionRebuild,
                )
                .map_err(DriverFault::ArtifactStorage)
                .map_err(unproven)?;
            let database = selection.lineage().database_id();
            let frontier = prepared.restored_frontier();
            let joined = crate::startup::complete_owned_staged_authorization_join(
                prepared
                    .take_owned_authorization_evidence()
                    .map_err(DriverFault::ArtifactStorage)
                    .map_err(unproven)?,
                &dependencies.startup_inputs,
            )
            .map_err(|_| unproven(DriverFault::Validation))?;
            let (checked_database, snapshot) = joined.into_reader();
            if checked_database != database {
                return Err(unproven(DriverFault::ValidationIdentity));
            }
            prepared.record_prebuilt_locator_snapshot(&snapshot);
            let admission = authorize_staged_restore(
                snapshot,
                database,
                credential,
                id,
                request.input_hash(),
                dependencies,
            )
            .map_err(|_| DriverFault::StagedAuthorization)?;
            let sealed = prepared
                .seal_after_authorization(database)
                .map_err(DriverFault::ArtifactStorage)?;
            dependencies
                .recovery
                .reached(MaintenanceRecoveryBoundary::StagedAuthorizationComplete);
            if receipt.is_none() {
                let mut admitted = OfflineMaintenanceReceiptV3::accepted_archive_restore(
                    id,
                    request.backup_name().clone(),
                    request.archive_name().clone(),
                    request.stop(),
                    request.input_hash(),
                    request.confirmation(),
                    admission,
                    None,
                )
                .map_err(|_| DriverFault::ReceiptValue)?;
                admitted
                    .record_selection(selection.clone())
                    .map_err(|_| DriverFault::ReceiptValue)?;
                // Retain the candidate before the uncertain durable call. Any
                // error from this point must stop, never reopen new admission.
                receipt = Some(admitted.clone());
                match storage
                    .create_or_read_archive_receipt(&admitted)
                    .map_err(|_| DriverFault::ReceiptStorage)?
                {
                    OfflineMaintenanceReceiptCreateResultV3::Created => {}
                    OfflineMaintenanceReceiptCreateResultV3::Existing(existing)
                        if *existing == admitted => {}
                    _ => return Err(DriverFault::ReceiptIntegrity),
                }
            }
            let receipt = receipt.as_mut().ok_or(DriverFault::ReceiptIntegrity)?;
            if matches!(receipt.current_phase(), Accepted | Draining) {
                advance(storage, receipt, Offline)?;
            }
            publish_prepared(
                storage,
                receipt,
                sealed,
                database,
                frontier,
                selection.lineage().history_incarnation(),
                dependencies,
            )?;
        } else if let Some(credential) = credential {
            authorize_published_recovery_retry(
                storage.ordinary_ref(),
                request.backup_name(),
                &credential,
                id,
                request.input_hash(),
                dependencies,
                false,
            )
            .map_err(|_| DriverFault::StagedAuthorization)?;
        }
        let receipt = receipt.as_mut().ok_or(DriverFault::ReceiptIntegrity)?;
        restore(storage, lifecycle, dependencies, receipt, None)
    })();
    match result {
        Ok(startup) => Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V3(receipt.ok_or_else(|| {
                MaintenanceDriverFailure::without_receipt(
                    id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                )
            })?),
            startup,
        }),
        Err(fault) => match receipt {
            Some(receipt) => Err(fail(storage, lifecycle, receipt, fault)),
            None => {
                if storage
                    .ordinary_ref()
                    .discard_pre_receipt_recovery_stage(id)
                    .is_err()
                {
                    lifecycle.fail_closed(id);
                    return Err(MaintenanceDriverFailure::without_receipt(
                        id,
                        OfflineMaintenanceReceiptFailureV1::InternalFailure,
                    ));
                }
                Err(MaintenanceDriverFailure::without_receipt(
                    id,
                    fault.receipt_failure(),
                ))
            }
        },
    }
}

/// A terminal archive receipt recording an authorized format refusal.
fn is_format_refusal(receipt: &OfflineMaintenanceReceiptV3) -> bool {
    receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed
        && matches!(
            receipt.transitions().last().and_then(|t| t.failure()),
            Some(OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. })
        )
}

/// `ADR-0404` Amendment 2 decision 1: records an authorized recovery archive
/// restore's format refusal as a terminal receipt carrying its real
/// admission, before the archive is opened or anything is staged.
fn record_format_refusal(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    request: &RestoreArchivedBackupRequest,
    admission: OfflineMaintenanceAdmissionV1,
    failure: OfflineMaintenanceReceiptFailureV1,
) -> MaintenanceDriverFailure {
    let id = request.operation_id();
    let Ok(mut receipt) = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        id,
        request.backup_name().clone(),
        request.archive_name().clone(),
        request.stop(),
        request.input_hash(),
        request.confirmation(),
        admission,
        None,
    ) else {
        return MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        );
    };
    match storage.create_or_read_archive_receipt(&receipt) {
        Ok(OfflineMaintenanceReceiptCreateResultV3::Created) => {}
        Ok(OfflineMaintenanceReceiptCreateResultV3::Existing(existing)) if *existing == receipt => {
        }
        Ok(_) => {
            return MaintenanceDriverFailure::without_receipt(
                id,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            );
        }
        Err(_) => {
            return MaintenanceDriverFailure::without_receipt(
                id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            );
        }
    }
    if receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
        .is_err()
    {
        return MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        );
    }
    // Failure reporting never claims durability when replacement is uncertain.
    if storage.replace_archive_receipt(&receipt).is_err() {
        return MaintenanceDriverFailure::without_receipt(
            id,
            OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
        );
    }
    MaintenanceDriverFailure {
        operation_id: id,
        failure,
        terminal_receipt: None,
        archive_terminal_receipt: Some(Box::new(receipt)),
    }
}
