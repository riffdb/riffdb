//! Maintenance and migration status reads (ADR-0389 decisions 1 to 5).
//!
//! Every function here reads published receipts through the lock-free
//! [`MaintenanceReceiptReader`] alone. None takes the maintenance slot, the
//! online receipt lock or any lock a maintenance writer holds, and there is no
//! observation cache: a status read reports the receipt last renamed into
//! place when it opened it. Their lifecycle gates are unchanged.
//!
//! `StorageUnavailable` from these reads means a real I/O failure; a receipt
//! or artifact that fails its checks is an integrity failure.

use std::fmt;

use riffdb_contract_ir::MigrationBundleV1;
use riffdb_policy::{
    ContractMigrationAuthorizationRequest, OfflineMaintenanceAuthorizationRequest,
};
use riffdb_service::{
    AuthorizedContractMigrationObservation, AuthorizedOfflineMaintenanceObservation,
    ContractMigrationObservationPortError, ContractMigrationOperationObservation,
    OfflineMaintenanceObservationPortError, OfflineMaintenanceOperationObservation,
};
use riffdb_storage_api::{
    CatalogRepository, ContractMigrationReceiptV1, OnlineContractMigrationReceiptV1, StorageError,
    StorageErrorKind,
};
use riffdb_storage_redb::{MaintenanceMigrationReceiptV1, MaintenanceReceiptReader};
use riffdb_types::ContractMigrationOperationId;

use super::MaintenanceController;
use crate::storage::SharedRedbOperationalPorts;

/// Read-only exact migration-receipt capability for installation reconciliation.
#[derive(Clone)]
pub(crate) struct InstallationMigrationReceiptReader {
    receipts: MaintenanceReceiptReader,
}

impl InstallationMigrationReceiptReader {
    pub(super) const fn new(receipts: MaintenanceReceiptReader) -> Self {
        Self { receipts }
    }

    pub(crate) fn read(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<ContractMigrationReceiptV1>, StorageError> {
        match self
            .receipts
            .read_contract_migration_receipt(operation_id)?
        {
            None => Ok(None),
            Some(MaintenanceMigrationReceiptV1::Offline(receipt)) => Ok(Some(receipt)),
            Some(MaintenanceMigrationReceiptV1::Online(online)) => {
                super::online_receipt_to_compat_v1(&online)
                    .map(Some)
                    .map_err(|_| StorageError::new(StorageErrorKind::CorruptData, None))
            }
        }
    }
}

impl fmt::Debug for InstallationMigrationReceiptReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InstallationMigrationReceiptReader([READ_ONLY_RECEIPTS])")
    }
}

/// One migration as its published receipt and migration bundle describe it.
pub(super) struct MigrationStatus {
    pub(super) receipt: ContractMigrationReceiptV1,
    pub(super) online: Option<OnlineContractMigrationReceiptV1>,
    pub(super) lineage: riffdb_types::ContractLineage,
}

/// Reads one migration's receipt and artifacts in one lock-free read.
fn migration_status(
    receipts: &MaintenanceReceiptReader,
    operation_id: ContractMigrationOperationId,
) -> Result<Option<MigrationStatus>, ContractMigrationObservationPortError> {
    let Some(read) = receipts
        .read_contract_migration(operation_id)
        .map_err(migration_read_error)?
    else {
        return Ok(None);
    };
    let (receipt, migration_bundle) = read.into_parts();
    let (receipt, online) = match receipt {
        MaintenanceMigrationReceiptV1::Offline(receipt) => (receipt, None),
        MaintenanceMigrationReceiptV1::Online(online) => (
            super::online_receipt_to_compat_v1(&online)
                .map_err(|_| ContractMigrationObservationPortError::Integrity)?,
            Some(online),
        ),
    };
    let lineage = bundle_lineage(&receipt, &migration_bundle)?;
    Ok(Some(MigrationStatus {
        receipt,
        online,
        lineage,
    }))
}

/// The lineage of the migration bundle a receipt names, after its hashes
/// match the receipt.
pub(super) fn bundle_lineage(
    receipt: &ContractMigrationReceiptV1,
    migration_bundle: &[u8],
) -> Result<riffdb_types::ContractLineage, ContractMigrationObservationPortError> {
    let migration = MigrationBundleV1::decode(migration_bundle)
        .map_err(|_| ContractMigrationObservationPortError::Integrity)?;
    if migration.parent_bundle_hash() != receipt.artifacts().parent()
        || migration.candidate_bundle_hash() != receipt.artifacts().candidate()
        || migration.bundle_hash() != receipt.artifacts().migration()
    {
        return Err(ContractMigrationObservationPortError::Integrity);
    }
    Ok(migration.lineage().clone())
}

/// Only a real I/O failure is `Unavailable`; a receipt or artifact that fails
/// its checks is an integrity failure (ADR-0389 decision 5).
fn migration_read_error(error: StorageError) -> ContractMigrationObservationPortError {
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown => {
            ContractMigrationObservationPortError::Unavailable
        }
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::LimitExceeded
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => ContractMigrationObservationPortError::Integrity,
    }
}

/// Resolves the operation and lineage a migration status or control call
/// targets: the exact operation, else the active or latest one, else the
/// active catalog's lineage.
pub(super) fn resolve_contract_migration_lineage(
    controller: &MaintenanceController,
    storage: &SharedRedbOperationalPorts,
    operation_id: Option<ContractMigrationOperationId>,
) -> Result<
    Option<(
        Option<ContractMigrationOperationId>,
        riffdb_types::ContractLineage,
    )>,
    ContractMigrationObservationPortError,
> {
    let receipts = controller.storage.receipts();
    let target = match operation_id {
        Some(exact) => Some(exact),
        None => receipts
            .latest_contract_migration_operation_id()
            .map_err(migration_read_error)?,
    };
    if let Some(target) = target {
        return Ok(migration_status(receipts, target)?.map(|status| (Some(target), status.lineage)));
    }
    let active_lineage = CatalogRepository::read_active_catalog(storage)
        .map_err(|_| ContractMigrationObservationPortError::Unavailable)?
        .map(|active| active.lineage().clone());
    Ok(active_lineage.map(|lineage| (None, lineage)))
}

/// `GetContractMigrationOperation`.
pub(super) fn observe_contract_migration(
    controller: &MaintenanceController,
    observation: AuthorizedContractMigrationObservation,
) -> Result<Option<ContractMigrationOperationObservation>, ContractMigrationObservationPortError> {
    let (operation_id, authorization) = observation.into_parts();
    let Some((lineage, observed)) = contract_migration_status(controller, operation_id)? else {
        return Ok(None);
    };
    let expected = ContractMigrationAuthorizationRequest::control(
        Some(operation_id),
        riffdb_policy::ContractMigrationPolicyOperation::GetOperation,
        lineage,
    );
    if authorization.request() != &expected {
        return Err(ContractMigrationObservationPortError::Integrity);
    }
    Ok(Some(observed))
}

/// The observation of one migration and the lineage it is authorized under,
/// from one lock-free read.
pub(super) fn contract_migration_status(
    controller: &MaintenanceController,
    operation_id: ContractMigrationOperationId,
) -> Result<
    Option<(
        riffdb_types::ContractLineage,
        ContractMigrationOperationObservation,
    )>,
    ContractMigrationObservationPortError,
> {
    let Some(status) = migration_status(controller.storage.receipts(), operation_id)? else {
        return Ok(None);
    };
    let counts = controller.cutover_quorum_counts(operation_id);
    let observed = super::observation_from_status(&status, counts)?;
    Ok(Some((status.lineage, observed)))
}

/// `GetOfflineMaintenanceOperation`.
pub(super) fn observe_receipt(
    controller: &MaintenanceController,
    observation: AuthorizedOfflineMaintenanceObservation,
) -> Result<Option<OfflineMaintenanceOperationObservation>, OfflineMaintenanceObservationPortError>
{
    let (request, authorization) = observation.into_parts();
    let operation_id = request.operation_id();
    if authorization.request()
        != &OfflineMaintenanceAuthorizationRequest::get_operation(operation_id)
    {
        return Err(OfflineMaintenanceObservationPortError::Integrity);
    }
    offline_maintenance_status(controller, operation_id)
}

/// The observation of one offline maintenance operation from its published
/// receipt, behind the unchanged lifecycle gate.
pub(super) fn offline_maintenance_status(
    controller: &MaintenanceController,
    operation_id: riffdb_types::OfflineMaintenanceOperationId,
) -> Result<Option<OfflineMaintenanceOperationObservation>, OfflineMaintenanceObservationPortError>
{
    if !controller.lifecycle.ordinary_admission_available() {
        return Err(OfflineMaintenanceObservationPortError::Unavailable);
    }
    use riffdb_storage_redb::OfflineMaintenanceReceiptReadV1 as Found;
    // A lock-free read never fails the lifecycle closed (ADR-0389 decision 5).
    match controller
        .storage
        .receipts()
        .read_offline_maintenance_receipt(operation_id)
        .map_err(super::map_observation_error)?
    {
        None => Ok(None),
        Some(Found::Maintenance(receipt)) => super::receipt_observation(&receipt).map(Some),
        Some(Found::Retire(receipt)) => super::retire_receipt_observation(&receipt).map(Some),
        Some(Found::Scrub(receipt)) => super::scrub::observation(&receipt).map(Some),
        Some(Found::Archive(receipt)) => super::archive::observation(&receipt).map(Some),
    }
}
