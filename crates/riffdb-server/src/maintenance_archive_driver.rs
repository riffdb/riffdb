//! Receipt V3 execution inside the existing exclusive offline lifecycle.
use super::*;
use riffdb_storage_api::OfflineArchiveReceiptPersistencePort as _;
use riffdb_storage_api::{OfflineArchiveRestorePublicationV3, OfflineMaintenanceReceiptV3};
use std::sync::atomic::AtomicBool;

pub(super) fn read(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    id: OfflineMaintenanceOperationId,
) -> Result<Option<OfflineMaintenanceReceiptV3>, MaintenanceDriverFailure> {
    storage
        .validate_archive_receipt_inventory()
        .map(|inventory| {
            inventory
                .receipts()
                .iter()
                .find(|receipt| receipt.operation_id() == id)
                .cloned()
        })
        .map_err(|_| {
            lifecycle.fail_closed(id);
            MaintenanceDriverFailure::without_receipt(
                id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })
}

fn update(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV3,
    candidate: OfflineMaintenanceReceiptV3,
) -> Result<(), DriverFault> {
    storage
        .replace_archive_receipt(&candidate)
        .map_err(|_| DriverFault::ReceiptStorage)?;
    *receipt = candidate;
    Ok(())
}
fn advance(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV3,
    phase: OfflineMaintenanceReceiptPhaseV1,
) -> Result<(), DriverFault> {
    if receipt.current_phase() == phase {
        return Ok(());
    }
    let mut candidate = receipt.clone();
    candidate
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
        .map_err(|_| DriverFault::ReceiptValue)?;
    update(storage, receipt, candidate)
}
fn fail(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    mut receipt: OfflineMaintenanceReceiptV3,
    fault: DriverFault,
) -> MaintenanceDriverFailure {
    lifecycle.fail_closed(receipt.operation_id());
    let failure = fault.receipt_failure();
    if !receipt.current_phase().is_terminal()
        && receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
            .is_ok()
    {
        // Failure reporting never claims durability when replacement is uncertain.
        if storage.replace_archive_receipt(&receipt).is_ok() {
            return MaintenanceDriverFailure {
                operation_id: receipt.operation_id(),
                failure,
                terminal_receipt: None,
                archive_terminal_receipt: Some(Box::new(receipt)),
            };
        }
    }
    MaintenanceDriverFailure::without_receipt(receipt.operation_id(), failure)
}

pub(super) fn mark_phase(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    mut receipt: OfflineMaintenanceReceiptV3,
    phase: OfflineMaintenanceReceiptPhaseV1,
) -> Result<(), MaintenanceDriverFailure> {
    let result = (|| {
        if receipt.source_database_id().is_none() {
            return Err(DriverFault::ReceiptIntegrity);
        }
        use OfflineMaintenanceReceiptPhaseV1::*;
        match (phase, receipt.current_phase()) {
            (Draining, Accepted) | (Offline, Draining) => advance(storage, &mut receipt, phase)?,
            (Draining, Draining | Offline | ArtifactPublished | Validating)
            | (Offline, Offline | ArtifactPublished | Validating) => {}
            _ => return Err(DriverFault::ReceiptIntegrity),
        }
        if phase == Offline {
            lifecycle
                .mark_offline(receipt.operation_id())
                .map_err(|_| DriverFault::Lifecycle)?;
        }
        Ok(())
    })();
    result.map_err(|fault| fail(storage, lifecycle, receipt, fault))
}

pub(super) fn run(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    mut receipt: OfflineMaintenanceReceiptV3,
    request: MaintenanceDriverRequest,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let result = (|| {
        if request.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
            || receipt.source_database_id().is_none()
        {
            return Err(DriverFault::ReceiptIntegrity);
        }
        let credential = match request {
            MaintenanceDriverRequest::RestoreBackup { credential, .. } => Some(credential),
            MaintenanceDriverRequest::ResumePublishedRestore { .. } => None,
            _ => return Err(DriverFault::ReceiptIntegrity),
        };
        restore(storage, lifecycle, dependencies, &mut receipt, credential)
    })();
    match result {
        Ok(startup) => Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V3(receipt),
            startup,
        }),
        Err(fault) => Err(fail(storage, lifecycle, receipt, fault)),
    }
}

pub(super) struct PreparedArchiveRestoreStage {
    pub(super) sealed: riffdb_storage_redb::RedbSealedArchiveRestore,
    pub(super) database_id: riffdb_types::DatabaseId,
    pub(super) frontier: riffdb_types::DualFrontier,
    pub(super) staged_incarnation: u64,
}

pub(super) fn prepare_online(
    shared_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    artifact_handle: riffdb_storage_redb::MaintenanceArtifactHandle,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    mut receipt: OfflineMaintenanceReceiptV3,
    credential: RetainedOpaqueCredential,
) -> Result<OnlineRestorePreparation, MaintenanceDriverFailure> {
    let operation_id = receipt.operation_id();
    let result = (|| {
        if receipt.source_database_id().is_none()
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
        {
            return Err(DriverFault::ReceiptIntegrity);
        }
        prepare_stage_and_authorize_online(
            shared_storage,
            &artifact_handle,
            dependencies,
            &mut receipt,
            credential,
        )
    })();
    match result {
        Ok(stage) => {
            let _ = lifecycle.close_online_admission_for_cutover(operation_id);
            Ok(OnlineRestorePreparation::ReadyForCutover(Box::new(
                PreparedOnlineRestore::new(PreparedOnlineRestoreKind::Archived { receipt, stage }),
            )))
        }
        Err(fault) => {
            let failure = fault.receipt_failure();
            let persisted = (|| {
                let mut slot = shared_storage.write().ok()?;
                let mut storage = slot.ordinary_mut().ok()?;
                if !receipt.current_phase().is_terminal()
                    && receipt
                        .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
                        .is_ok()
                    && storage.replace_archive_receipt(&receipt).is_ok()
                {
                    Some(())
                } else {
                    None
                }
            })()
            .is_some();
            if persisted {
                if lifecycle.finish_online_failed_ready(operation_id).is_ok() {
                    return Ok(OnlineRestorePreparation::FailedReady);
                }
                lifecycle.fail_closed(operation_id);
                return Err(MaintenanceDriverFailure {
                    operation_id,
                    failure,
                    terminal_receipt: None,
                    archive_terminal_receipt: Some(Box::new(receipt)),
                });
            }
            lifecycle.fail_closed(operation_id);
            Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                failure,
            ))
        }
    }
}

fn prepare_stage_and_authorize_online(
    shared_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    artifact_handle: &riffdb_storage_redb::MaintenanceArtifactHandle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV3,
    credential: RetainedOpaqueCredential,
) -> Result<PreparedArchiveRestoreStage, DriverFault> {
    let configured = dependencies
        .archives
        .iter()
        .find(|(database, archive)| {
            database == artifact_handle.database_file() && archive.name() == receipt.archive_name()
        })
        .map(|(_, archive)| archive)
        .ok_or(DriverFault::ArtifactUnavailable)?;
    // Stage & begin archive replay without holding the maintenance slot
    // (`ADR-0389` decision 7).
    let repository = artifact_handle
        .open_archive_restore_repository(receipt, configured.path(), configured.encryption())
        .map_err(DriverFault::ArtifactStorage)?;
    let stage = artifact_handle
        .stage_archive_restore(receipt, dependencies.startup_inputs.clone())
        .map_err(DriverFault::ArtifactStorage)?;
    let cancellation = Arc::new(AtomicBool::new(false));
    let stage = match receipt.selection() {
        Some(selection) => {
            stage.begin_selected_archive_replay(repository, selection.clone(), &cancellation)
        }
        None => stage.begin_archive_replay(repository, &cancellation),
    }
    .map_err(DriverFault::ArtifactStorage)?;
    let mut selected = receipt.clone();
    selected
        .record_selection(stage.selection().clone())
        .map_err(|_| DriverFault::ReceiptValue)?;
    // Short slot hold solely to persist the selected archive prefix onto the receipt.
    {
        let mut slot = shared_storage
            .write()
            .map_err(|_| DriverFault::ReceiptStorage)?;
        let mut storage = slot
            .ordinary_mut()
            .map_err(|_| DriverFault::ReceiptStorage)?;
        update(&mut storage, receipt, selected)?;
    }
    // Continue replay, projection rebuild, validation, and staged authorization
    // with no slot guard held.
    let mut prepared = stage
        .prepare_restore_with_projection_rebuild(
            receipt.stop(),
            dependencies.startup_inputs.clone(),
            cancellation,
            &ArchiveProjectionRebuild,
        )
        .map_err(DriverFault::ArtifactStorage)?;
    let database_id = prepared.selection().lineage().database_id();
    let staged_incarnation = prepared.selection().lineage().history_incarnation();
    let frontier = prepared.restored_frontier();
    let joined = crate::startup::complete_owned_staged_authorization_join(
        prepared
            .take_owned_authorization_evidence()
            .map_err(DriverFault::ArtifactStorage)?,
        &dependencies.startup_inputs,
    )
    .map_err(|_| DriverFault::Validation)?;
    let (checked_database, snapshot) = joined.into_reader();
    if checked_database != database_id {
        return Err(DriverFault::ValidationIdentity);
    }
    authorize_staged_restore(
        snapshot,
        database_id,
        credential,
        receipt.operation_id(),
        receipt.input_hash(),
        dependencies,
    )
    .map_err(|_| DriverFault::StagedAuthorization)?;
    let sealed = prepared
        .seal_after_authorization(database_id)
        .map_err(DriverFault::ArtifactStorage)?;
    dependencies
        .recovery
        .reached(MaintenanceRecoveryBoundary::StagedAuthorizationComplete);
    Ok(PreparedArchiveRestoreStage {
        sealed,
        database_id,
        frontier,
        staged_incarnation,
    })
}

pub(super) fn complete_online(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    mut receipt: OfflineMaintenanceReceiptV3,
    stage: PreparedArchiveRestoreStage,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let result = (|| {
        if receipt.source_database_id().is_none()
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
        {
            return Err(DriverFault::ReceiptIntegrity);
        }
        publish_prepared(
            storage,
            &mut receipt,
            stage.sealed,
            stage.database_id,
            stage.frontier,
            stage.staged_incarnation,
            dependencies,
        )?;
        complete_post_publication_validation(storage, lifecycle, dependencies, &mut receipt)
    })();
    match result {
        Ok(startup) => Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V3(receipt),
            startup,
        }),
        Err(fault) => Err(fail(storage, lifecycle, receipt, fault)),
    }
}

fn prepare_stage_and_authorize(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV3,
    credential: RetainedOpaqueCredential,
) -> Result<PreparedArchiveRestoreStage, DriverFault> {
    let configured = dependencies
        .archives
        .iter()
        .find(|(database, archive)| {
            database == storage.ordinary_ref().configured_database_file()
                && archive.name() == receipt.archive_name()
        })
        .map(|(_, archive)| archive)
        .ok_or(DriverFault::ArtifactUnavailable)?;
    let repository = storage
        .open_archive_restore_repository(
            receipt.operation_id(),
            configured.path(),
            configured.encryption(),
        )
        .map_err(DriverFault::ArtifactStorage)?;
    let stage = storage
        .stage_archive_restore(receipt.operation_id(), dependencies.startup_inputs.clone())
        .map_err(DriverFault::ArtifactStorage)?;
    let cancellation = Arc::new(AtomicBool::new(false));
    let stage = match receipt.selection() {
        Some(selection) => {
            stage.begin_selected_archive_replay(repository, selection.clone(), &cancellation)
        }
        None => stage.begin_archive_replay(repository, &cancellation),
    }
    .map_err(DriverFault::ArtifactStorage)?;
    let mut selected = receipt.clone();
    selected
        .record_selection(stage.selection().clone())
        .map_err(|_| DriverFault::ReceiptValue)?;
    update(storage, receipt, selected)?;
    let mut prepared = stage
        .prepare_restore_with_projection_rebuild(
            receipt.stop(),
            dependencies.startup_inputs.clone(),
            cancellation,
            &ArchiveProjectionRebuild,
        )
        .map_err(DriverFault::ArtifactStorage)?;
    let database_id = prepared.selection().lineage().database_id();
    let staged_incarnation = prepared.selection().lineage().history_incarnation();
    let frontier = prepared.restored_frontier();
    let joined = crate::startup::complete_owned_staged_authorization_join(
        prepared
            .take_owned_authorization_evidence()
            .map_err(DriverFault::ArtifactStorage)?,
        &dependencies.startup_inputs,
    )
    .map_err(|_| DriverFault::Validation)?;
    let (checked_database, snapshot) = joined.into_reader();
    if checked_database != database_id {
        return Err(DriverFault::ValidationIdentity);
    }
    authorize_staged_restore(
        snapshot,
        database_id,
        credential,
        receipt.operation_id(),
        receipt.input_hash(),
        dependencies,
    )
    .map_err(|_| DriverFault::StagedAuthorization)?;
    let sealed = prepared
        .seal_after_authorization(database_id)
        .map_err(DriverFault::ArtifactStorage)?;
    dependencies
        .recovery
        .reached(MaintenanceRecoveryBoundary::StagedAuthorizationComplete);
    Ok(PreparedArchiveRestoreStage {
        sealed,
        database_id,
        frontier,
        staged_incarnation,
    })
}

fn restore(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV3,
    credential: Option<RetainedOpaqueCredential>,
) -> Result<CheckedRedbStartup, DriverFault> {
    use OfflineMaintenanceReceiptPhaseV1::*;
    let published = receipt.current_phase() == Offline
        && storage
            .archive_restore_target_matches(receipt.operation_id())
            .map_err(DriverFault::ArtifactStorage)?;
    match receipt.current_phase() {
        Offline if published => {
            drop(credential);
            advance(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            )?;
        }
        Offline => {
            let credential = credential.ok_or(DriverFault::StagedAuthorization)?;
            let prepared = prepare_stage_and_authorize(storage, dependencies, receipt, credential)?;
            publish_prepared(
                storage,
                receipt,
                prepared.sealed,
                prepared.database_id,
                prepared.frontier,
                prepared.staged_incarnation,
                dependencies,
            )?;
        }
        ArtifactPublished | Validating => {
            drop(credential);
        }
        _ => return Err(DriverFault::ReceiptIntegrity),
    }
    complete_post_publication_validation(storage, lifecycle, dependencies, receipt)
}

fn complete_post_publication_validation(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV3,
) -> Result<CheckedRedbStartup, DriverFault> {
    use OfflineMaintenanceReceiptPhaseV1::*;
    advance(storage, receipt, Validating)?;
    mark_lifecycle_validating(lifecycle, receipt.operation_id())?;
    let evidence = storage
        .archive_restore_validation_evidence(receipt.operation_id())
        .map_err(DriverFault::ArtifactStorage)?;
    let startup = open_redb_startup_with_extent_profile(
        storage.ordinary_ref().configured_database_file(),
        dependencies.startup_inputs.clone(),
        &dependencies.database_ids,
        dependencies.application_commit_profile,
        storage.ordinary_ref().journal_extent_profile(),
    )
    .map_err(|_| DriverFault::Validation)?;
    let metadata = startup.retained_metadata();
    // The published allocators follow the restore anchor, which on catalog V3
    // also covers its inheritance fact (ADR-0326 decision 14).
    let frontier = riffdb_storage_api::restore_anchor_frontier_v1(
        receipt
            .selection()
            .ok_or(DriverFault::ReceiptIntegrity)?
            .lineage()
            .catalog_digest(),
        receipt
            .restored_frontier()
            .ok_or(DriverFault::ReceiptIntegrity)?,
    )
    .map_err(|_| DriverFault::ReceiptIntegrity)?;
    use riffdb_storage_api::{
        AdministrationSequenceAllocator as Admin, ApplicationSequenceAllocator as App,
    };
    let application = frontier.application().map_or_else(App::initial, |s| {
        s.checked_next().map_or(App::Exhausted, App::Next)
    });
    let administration = frontier.administration().map_or_else(Admin::initial, |s| {
        s.checked_next().map_or(Admin::Exhausted, Admin::Next)
    });
    if Some(startup.database_id()) != receipt.staged_database_id()
        || Some(metadata.history_incarnation()) != receipt.published_history_incarnation()
        || metadata.application_sequence() != application
        || metadata.administration_sequence() != administration
    {
        return Err(DriverFault::ValidationIdentity);
    }
    if !startup
        .matches_archive_restore_evidence(evidence)
        .map_err(|_| DriverFault::Validation)?
    {
        return Err(DriverFault::ValidationIdentity);
    }
    dependencies
        .recovery
        .reached(MaintenanceRecoveryBoundary::FreshValidationComplete);
    advance(storage, receipt, Succeeded)?;
    Ok(startup)
}

#[allow(clippy::too_many_arguments)]
fn publish_prepared(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV3,
    sealed: riffdb_storage_redb::RedbSealedArchiveRestore,
    database_id: riffdb_types::DatabaseId,
    frontier: riffdb_types::DualFrontier,
    staged_incarnation: u64,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<(), DriverFault> {
    let incarnation = match receipt.published_history_incarnation() {
        Some(recorded) => recorded,
        None => target_history_incarnation_for_bump(
            storage.ordinary_ref().configured_database_file(),
            dependencies.retained_target_history_incarnation,
            staged_incarnation,
            dependencies.metrics.as_ref(),
        )
        .max(staged_incarnation)
        .checked_add(1)
        .ok_or(DriverFault::ArtifactInvalid)?,
    };
    let mut validated = receipt.clone();
    validated
        .record_validated_restore(database_id, frontier)
        .map_err(|_| DriverFault::ReceiptValue)?;
    validated
        .record_published_incarnation(incarnation)
        .map_err(|_| DriverFault::ReceiptValue)?;
    update(storage, receipt, validated)?;
    // A restored store is a new store (ADR-0398 decision 3).
    let store_instance = dependencies
        .database_ids
        .next_store_instance_id()
        .map_err(|_| DriverFault::ArtifactUnavailable)?;
    match storage.publish_sealed_archive_restore(sealed, store_instance) {
        Ok(OfflineArchiveRestorePublicationV3::Published {
            restored_frontier,
            published_history_incarnation,
            ..
        }) if restored_frontier == frontier && published_history_incarnation == incarnation => {}
        Err(error) if error.kind() == StorageErrorKind::CommitStatusUnknown => {
            if !storage
                .archive_restore_target_matches(receipt.operation_id())
                .map_err(DriverFault::ArtifactStorage)?
            {
                return Err(DriverFault::PublicationUncertain);
            }
        }
        Err(error) => return Err(DriverFault::ArtifactStorage(error)),
        _ => return Err(DriverFault::ArtifactUnavailable),
    }
    advance(
        storage,
        receipt,
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
    )?;
    Ok(())
}

#[path = "maintenance_archive_recovery.rs"]
mod recovery;
pub(super) use recovery::{matches_request, run_recovery};
