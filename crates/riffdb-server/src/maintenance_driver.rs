#![expect(
    clippy::expect_used,
    reason = "an admitted maintenance operation retains its validated operation-specific input"
)]

//! Blocking, transport-free execution of one exclusive offline maintenance operation.
//!
//! The daemon calls this module only at explicit lifecycle boundaries. No type
//! here is public API or durable format ownership; receipts remain owned by
//! `riffdb-storage-api` and their encoding remains owned by
//! `riffdb-storage-redb`.

#[path = "maintenance_archive_driver.rs"]
mod archive;
#[path = "maintenance_scrub_driver.rs"]
mod scrub;
pub(crate) use scrub::run_online as run_online_storage_scrub;

use std::fmt;
use std::sync::Arc;

use riffdb_auth::{
    AuthenticationTelemetry, CapabilityDigestKeyProvider, CredentialAuthenticator,
    RetainedOpaqueCredential,
};
use riffdb_contract_ir::EXECUTABLE_IR_VERSION_V1;
use riffdb_policy::{
    AuthorizationTelemetry, AuthorizedOfflineMaintenance, OfflineMaintenanceAuthorizationRequest,
    OfflineMaintenanceDecision, OutputClassification, TrustedAudienceCatalog,
};
use riffdb_service::{CurrentPolicyPort, RestoreOfflineBackupRequest};
use riffdb_storage_api::OfflineMaintenanceReceiptPersistencePort;
use riffdb_storage_api::{
    BackupBuildMetadataV1, OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptCreateResultV1,
    OfflineMaintenanceReceiptFailureV1, OfflineMaintenanceReceiptPhaseV1,
    OfflineMaintenanceReceiptTransitionV1, OfflineMaintenanceReceiptV1,
    OfflineMaintenanceReceiptV2, OfflineRestoreOverwritePolicyV1, OfflineRestoreResultV1,
    StartupValidationInputs, StorageError, StorageErrorKind, StorageValueError,
};
#[cfg(test)]
use riffdb_storage_redb::RedbMaintenanceStorage;
use riffdb_storage_redb::{
    RedbCommitProfile, RedbMaintenanceOperationEvidence, RedbSealedStagedRestore,
    RedbStagedRestore, read_history_incarnation,
};
use riffdb_types::{
    Audience, Environment, OfflineMaintenanceOperationId, OfflineMaintenanceOperationKind,
    OfflineMaintenanceReplacementConfirmation, TenantScope,
};

use crate::auth_adapters::{ServerCredentialAuthenticator, ServerCurrentPolicyPort};
use crate::clocks::ProductionWallClocks;
use crate::identifiers::DatabaseIdCandidateSource;
use crate::maintenance_lifecycle::{
    MaintenanceLifecycle, MaintenanceLifecycleStage, MaintenanceReceiptClaim,
};
use crate::maintenance_recovery_controller::{
    MaintenanceRecoveryBoundary, MaintenanceRecoveryController,
};
#[cfg(test)]
use crate::startup::open_redb_startup_with_commit_profile;
use crate::startup::{CheckedRedbStartup, open_redb_startup_with_extent_profile};

/// Production dependencies needed only while a private staged database is open.
pub(crate) struct MaintenanceDriverDependencies<'a> {
    archives: Vec<(std::path::PathBuf, crate::config::ConfiguredArchive)>,
    startup_inputs: StartupValidationInputs,
    database_ids: DatabaseIdCandidateSource,
    application_commit_profile: RedbCommitProfile,
    capability_keys: Arc<CapabilityDigestKeyProvider>,
    environment: Environment,
    grpc_audience: Audience,
    trusted_audiences: TrustedAudienceCatalog,
    clocks: &'a ProductionWallClocks,
    authentication_telemetry: Arc<dyn AuthenticationTelemetry>,
    authorization_telemetry: Arc<dyn AuthorizationTelemetry>,
    recovery: &'a MaintenanceRecoveryController,
    /// History incarnation retained from a successful open of this process's
    /// configured target. `None` in recovery when startup never read the target.
    retained_target_history_incarnation: Option<u64>,
    /// Optional process metrics for operator-visible unproven-bump counts.
    metrics: Option<riffdb_observability::MetricRegistry>,
}

impl<'a> MaintenanceDriverDependencies<'a> {
    pub(crate) fn with_archives(
        mut self,
        archives: Vec<(std::path::PathBuf, crate::config::ConfiguredArchive)>,
    ) -> Self {
        self.archives = archives;
        self
    }

    /// Captures value-only validation facts and the existing production auth adapters.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        startup_inputs: StartupValidationInputs,
        database_ids: DatabaseIdCandidateSource,
        application_commit_profile: RedbCommitProfile,
        capability_keys: Arc<CapabilityDigestKeyProvider>,
        environment: Environment,
        grpc_audience: Audience,
        trusted_audiences: TrustedAudienceCatalog,
        clocks: &'a ProductionWallClocks,
        authentication_telemetry: Arc<dyn AuthenticationTelemetry>,
        authorization_telemetry: Arc<dyn AuthorizationTelemetry>,
        recovery: &'a MaintenanceRecoveryController,
        retained_target_history_incarnation: Option<u64>,
        metrics: Option<riffdb_observability::MetricRegistry>,
    ) -> Self {
        Self {
            archives: Vec::new(),
            startup_inputs,
            database_ids,
            application_commit_profile,
            capability_keys,
            environment,
            grpc_audience,
            trusted_audiences,
            clocks,
            authentication_telemetry,
            authorization_telemetry,
            recovery,
            retained_target_history_incarnation,
            metrics,
        }
    }
}

impl fmt::Debug for MaintenanceDriverDependencies<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MaintenanceDriverDependencies([REDACTED])")
    }
}

/// One normal, already-authorized operation selected by its durable receipt.
pub(crate) enum MaintenanceDriverRequest {
    CreateBackup {
        operation_id: OfflineMaintenanceOperationId,
    },
    RestoreBackup {
        operation_id: OfflineMaintenanceOperationId,
        credential: RetainedOpaqueCredential,
    },
    RetireBackup {
        operation_id: OfflineMaintenanceOperationId,
    },
    StorageScrub {
        operation_id: OfflineMaintenanceOperationId,
    },
    ResumePublishedRestore {
        operation_id: OfflineMaintenanceOperationId,
    },
}

impl MaintenanceDriverRequest {
    #[must_use]
    pub(crate) const fn create_backup(operation_id: OfflineMaintenanceOperationId) -> Self {
        Self::CreateBackup { operation_id }
    }

    #[must_use]
    pub(crate) const fn restore_backup(
        operation_id: OfflineMaintenanceOperationId,
        credential: RetainedOpaqueCredential,
    ) -> Self {
        Self::RestoreBackup {
            operation_id,
            credential,
        }
    }

    #[must_use]
    pub(crate) const fn retire_backup(operation_id: OfflineMaintenanceOperationId) -> Self {
        Self::RetireBackup { operation_id }
    }

    #[must_use]
    pub(crate) const fn storage_scrub(operation_id: OfflineMaintenanceOperationId) -> Self {
        Self::StorageScrub { operation_id }
    }

    /// Resumes only when exact reconciliation proves publication already occurred.
    #[must_use]
    pub(crate) const fn resume_published_restore(
        operation_id: OfflineMaintenanceOperationId,
    ) -> Self {
        Self::ResumePublishedRestore { operation_id }
    }

    pub(crate) const fn operation_id(&self) -> OfflineMaintenanceOperationId {
        match self {
            Self::CreateBackup { operation_id }
            | Self::RestoreBackup { operation_id, .. }
            | Self::RetireBackup { operation_id }
            | Self::StorageScrub { operation_id }
            | Self::ResumePublishedRestore { operation_id } => *operation_id,
        }
    }

    const fn operation_kind(&self) -> OfflineMaintenanceOperationKind {
        match self {
            Self::CreateBackup { .. } => OfflineMaintenanceOperationKind::CreateBackup,
            Self::RestoreBackup { .. } | Self::ResumePublishedRestore { .. } => {
                OfflineMaintenanceOperationKind::RestoreBackup
            }
            Self::RetireBackup { .. } => OfflineMaintenanceOperationKind::RetireBackup,
            Self::StorageScrub { .. } => OfflineMaintenanceOperationKind::StorageScrub,
        }
    }
}

impl fmt::Debug for MaintenanceDriverRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::CreateBackup { .. } => "MaintenanceDriverRequest::CreateBackup([REDACTED])",
            Self::RestoreBackup { .. } => "MaintenanceDriverRequest::RestoreBackup([REDACTED])",
            Self::RetireBackup { .. } => "MaintenanceDriverRequest::RetireBackup([REDACTED])",
            Self::StorageScrub { .. } => "MaintenanceDriverRequest::StorageScrub([REDACTED])",
            Self::ResumePublishedRestore { .. } => {
                "MaintenanceDriverRequest::ResumePublishedRestore([REDACTED])"
            }
        })
    }
}

/// Staged-only restore request accepted while ordinary readiness is unavailable.
pub(crate) struct RecoveryMaintenanceDriverRequest {
    request: riffdb_service::OfflineRestoreRequest,
    credential: Option<RetainedOpaqueCredential>,
}

impl RecoveryMaintenanceDriverRequest {
    #[must_use]
    pub(crate) const fn new(
        request: riffdb_service::OfflineRestoreRequest,
        credential: RetainedOpaqueCredential,
    ) -> Self {
        Self {
            request,
            credential: Some(credential),
        }
    }

    /// Resumes only a reconciliation-proven already-published source-less restore.
    #[must_use]
    pub(crate) const fn resume_published(request: riffdb_service::OfflineRestoreRequest) -> Self {
        Self {
            request,
            credential: None,
        }
    }
}

impl fmt::Debug for RecoveryMaintenanceDriverRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveryMaintenanceDriverRequest([REDACTED])")
    }
}

/// Checked successful handoff to the daemon's fresh graph builder.
pub(crate) struct MaintenanceDriverSuccess {
    receipt: MaintenanceTerminalReceipt,
    startup: CheckedRedbStartup,
}

impl MaintenanceDriverSuccess {
    /// Separates the durable terminal receipt from the newly activated storage ports.
    #[must_use]
    pub(crate) fn into_parts(self) -> (MaintenanceTerminalReceipt, CheckedRedbStartup) {
        (self.receipt, self.startup)
    }
}

/// Exact terminal receipt version produced by one maintenance driver.
pub(crate) enum MaintenanceTerminalReceipt {
    V1(OfflineMaintenanceReceiptV1),
    V2(OfflineMaintenanceReceiptV2),
    V3(riffdb_storage_api::OfflineMaintenanceReceiptV3),
    V4(riffdb_storage_api::OfflineMaintenanceReceiptV4),
}

impl MaintenanceTerminalReceipt {
    const fn operation_id(&self) -> OfflineMaintenanceOperationId {
        match self {
            Self::V1(receipt) => receipt.operation_id(),
            Self::V2(receipt) => receipt.operation_id(),
            Self::V3(receipt) => receipt.operation_id(),
            Self::V4(receipt) => receipt.operation_id(),
        }
    }
}

impl fmt::Debug for MaintenanceDriverSuccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaintenanceDriverSuccess")
            .field("operation_id", &self.receipt.operation_id())
            .field("receipt", &"[CHECKED_SUCCEEDED]")
            .field("startup", &"[CHECKED]")
            .finish()
    }
}

/// Fail-closed result without a lower error source, path, or credential.
pub(crate) struct MaintenanceDriverFailure {
    operation_id: OfflineMaintenanceOperationId,
    failure: OfflineMaintenanceReceiptFailureV1,
    terminal_receipt: Option<Box<OfflineMaintenanceReceiptV1>>,
    archive_terminal_receipt: Option<Box<riffdb_storage_api::OfflineMaintenanceReceiptV3>>,
}

impl MaintenanceDriverFailure {
    #[must_use]
    pub(crate) const fn operation_id(&self) -> OfflineMaintenanceOperationId {
        self.operation_id
    }

    #[must_use]
    pub(crate) const fn failure(&self) -> OfflineMaintenanceReceiptFailureV1 {
        self.failure
    }

    /// Returns a failed-closed receipt only when its replacement completed durably.
    #[must_use]
    pub(crate) fn terminal_receipt(&self) -> Option<&OfflineMaintenanceReceiptV1> {
        self.terminal_receipt.as_deref()
    }

    pub(crate) fn archive_terminal_receipt(
        &self,
    ) -> Option<&riffdb_storage_api::OfflineMaintenanceReceiptV3> {
        self.archive_terminal_receipt.as_deref()
    }

    fn without_receipt(
        operation_id: OfflineMaintenanceOperationId,
        failure: OfflineMaintenanceReceiptFailureV1,
    ) -> Self {
        Self {
            operation_id,
            failure,
            terminal_receipt: None,
            archive_terminal_receipt: None,
        }
    }
}

impl fmt::Debug for MaintenanceDriverFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaintenanceDriverFailure")
            .field("operation_id", &self.operation_id)
            .field("failure", &self.failure)
            .field(
                "terminal_receipt",
                &self.terminal_receipt.as_ref().map(|_| "[DURABLE]"),
            )
            .finish()
    }
}

/// Durably records entry into the drain interval.
///
/// The lifecycle must already have been claimed by `MaintenanceLifecycle::begin`
/// or exact receipt reacquisition. This function performs no drain itself.
pub(crate) fn mark_draining(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), MaintenanceDriverFailure> {
    if !matches!(
        lifecycle.claim_nonterminal_receipt(operation_id),
        Ok(MaintenanceReceiptClaim::Reacquired | MaintenanceReceiptClaim::AlreadyActive)
    ) || lifecycle.stage() != MaintenanceLifecycleStage::Draining
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    let receipt = storage.read_receipt(operation_id).map_err(|_| {
        lifecycle.fail_closed(operation_id);
        MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
        )
    })?;
    let Some(mut receipt) = receipt else {
        if let Some(receipt) = archive::read(storage, lifecycle, operation_id)? {
            return archive::mark_phase(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Draining,
            );
        }
        if let Some(receipt) = scrub::read(storage, lifecycle, operation_id)? {
            return scrub::mark_phase(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Draining,
            );
        }
        let retirement = storage
            .read_retire_receipt(operation_id)
            .map_err(|_| {
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                )
            })?
            .ok_or_else(|| {
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                )
            })?;
        match retirement.current_phase() {
            OfflineMaintenanceReceiptPhaseV1::Accepted => {
                let mut retirement = retirement;
                if let Err(fault) = advance_retire_receipt(
                    storage,
                    &mut retirement,
                    OfflineMaintenanceReceiptPhaseV1::Draining,
                ) {
                    lifecycle.fail_closed(operation_id);
                    return Err(fail_retire_receipt(
                        storage,
                        lifecycle,
                        retirement,
                        fault.failure(),
                    ));
                }
            }
            OfflineMaintenanceReceiptPhaseV1::Draining
            | OfflineMaintenanceReceiptPhaseV1::Offline
            | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
            | OfflineMaintenanceReceiptPhaseV1::Validating => {}
            OfflineMaintenanceReceiptPhaseV1::Succeeded
            | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
                return Err(MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                ));
            }
        }
        return Ok(());
    };
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Accepted => {
            if let Err(fault) = advance_receipt(
                storage,
                &mut receipt,
                OfflineMaintenanceReceiptPhaseV1::Draining,
            ) {
                lifecycle.fail_closed(operation_id);
                return Err(fail_receipt(storage, receipt, fault.receipt_failure()));
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Draining
        | OfflineMaintenanceReceiptPhaseV1::Offline
        | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
        | OfflineMaintenanceReceiptPhaseV1::Validating => {}
        OfflineMaintenanceReceiptPhaseV1::Succeeded
        | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            lifecycle.fail_closed(operation_id);
            return Err(failure_from_terminal_or_conflict(receipt));
        }
    }
    Ok(())
}

/// Durably records that every transport, worker, port, and redb handle is closed.
///
/// The lifecycle moves to `Offline` only after the corresponding receipt state
/// is durable. Later receipt phases are accepted for crash-resume, but never
/// regressed.
pub(crate) fn mark_offline(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), MaintenanceDriverFailure> {
    if lifecycle.claim_nonterminal_receipt(operation_id)
        != Ok(MaintenanceReceiptClaim::AlreadyActive)
        || lifecycle.stage() != MaintenanceLifecycleStage::Draining
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }

    let receipt = storage.read_receipt(operation_id).map_err(|_| {
        lifecycle.fail_closed(operation_id);
        MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
        )
    })?;
    let Some(mut receipt) = receipt else {
        if let Some(receipt) = archive::read(storage, lifecycle, operation_id)? {
            return archive::mark_phase(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Offline,
            );
        }
        if let Some(receipt) = scrub::read(storage, lifecycle, operation_id)? {
            return scrub::mark_phase(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Offline,
            );
        }
        return mark_retirement_offline(storage, lifecycle, operation_id);
    };
    if receipt.source_database_id().is_none() {
        lifecycle.fail_closed(operation_id);
        return Err(fail_receipt(
            storage,
            receipt,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Draining => {
            if let Err(fault) = advance_receipt(
                storage,
                &mut receipt,
                OfflineMaintenanceReceiptPhaseV1::Offline,
            ) {
                lifecycle.fail_closed(operation_id);
                return Err(fail_receipt(storage, receipt, fault.receipt_failure()));
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Offline
        | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
        | OfflineMaintenanceReceiptPhaseV1::Validating => {}
        OfflineMaintenanceReceiptPhaseV1::Accepted
        | OfflineMaintenanceReceiptPhaseV1::Succeeded
        | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            lifecycle.fail_closed(operation_id);
            return Err(failure_from_terminal_or_conflict(receipt));
        }
    }
    if lifecycle.mark_offline(operation_id).is_err() {
        lifecycle.fail_closed(operation_id);
        return Err(fail_receipt(
            storage,
            receipt,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    Ok(())
}

fn mark_retirement_offline(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), MaintenanceDriverFailure> {
    let mut receipt = storage
        .read_retire_receipt(operation_id)
        .map_err(|_| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?
        .ok_or_else(|| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            )
        })?;
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Draining {
        let mut offline = receipt.clone();
        offline
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                OfflineMaintenanceReceiptPhaseV1::Offline,
            ))
            .map_err(|_| {
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                )
            })?;
        storage.replace_retire_receipt(&offline).map_err(|_| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        receipt = offline;
    }
    if !matches!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Offline
            | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
            | OfflineMaintenanceReceiptPhaseV1::Validating
    ) || lifecycle.mark_offline(operation_id).is_err()
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    Ok(())
}

/// Executes or resumes one healthy-current operation after complete quiescence.
pub(crate) fn run_offline_maintenance(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    request: MaintenanceDriverRequest,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let operation_id = request.operation_id();
    if lifecycle.claim_nonterminal_receipt(operation_id)
        != Ok(MaintenanceReceiptClaim::AlreadyActive)
        || lifecycle.stage() != MaintenanceLifecycleStage::Offline
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }

    if let Some(receipt) = archive::read(storage, lifecycle, operation_id)? {
        return archive::run(storage, lifecycle, dependencies, receipt, request);
    }
    if matches!(request, MaintenanceDriverRequest::RetireBackup { .. }) {
        return run_retirement(storage, lifecycle, dependencies, operation_id);
    }
    if let Some(receipt) = scrub::read(storage, lifecycle, operation_id)? {
        return scrub::run(storage, lifecycle, dependencies, receipt, request);
    }

    let mut receipt = match read_required_receipt(storage, operation_id) {
        Ok(receipt) => receipt,
        Err(fault) => {
            lifecycle.fail_closed(operation_id);
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                fault.receipt_failure(),
            ));
        }
    };
    if receipt.operation_kind() != request.operation_kind()
        || receipt.source_database_id().is_none()
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }

    let operation = match request {
        MaintenanceDriverRequest::CreateBackup { .. } => {
            run_create(storage, lifecycle, dependencies, &mut receipt)
        }
        MaintenanceDriverRequest::RestoreBackup { credential, .. } => run_restore(
            storage,
            lifecycle,
            dependencies,
            &mut receipt,
            Some(credential),
            None,
        ),
        MaintenanceDriverRequest::ResumePublishedRestore { .. } => {
            run_restore(storage, lifecycle, dependencies, &mut receipt, None, None)
        }
        MaintenanceDriverRequest::RetireBackup { .. }
        | MaintenanceDriverRequest::StorageScrub { .. } => Err(DriverFault::ReceiptIntegrity),
    };
    match operation {
        Ok(startup) => Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V1(receipt),
            startup,
        }),
        Err(fault) => {
            lifecycle.fail_closed(operation_id);
            Err(fail_receipt(storage, receipt, fault.receipt_failure()))
        }
    }
}

fn run_retirement(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let mut receipt = storage
        .read_retire_receipt(operation_id)
        .map_err(|_| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?
        .ok_or_else(|| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            )
        })?;
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Offline {
        if storage.publish_backup_retirement(operation_id).is_err() {
            return Err(fail_retire_receipt(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
            ));
        }
        advance_retire_receipt(
            storage,
            &mut receipt,
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
        )?;
    }
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::ArtifactPublished {
        advance_retire_receipt(
            storage,
            &mut receipt,
            OfflineMaintenanceReceiptPhaseV1::Validating,
        )?;
    }
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Validating {
        if storage
            .delete_published_backup_retirement(operation_id)
            .is_err()
        {
            return Err(fail_retire_receipt(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
            ));
        }
        if mark_lifecycle_validating(lifecycle, operation_id).is_err() {
            return Err(fail_retire_receipt(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ));
        }
        let startup = match reopen_current_source(storage, dependencies) {
            Ok(startup) => startup,
            Err(_) => {
                return Err(fail_retire_receipt(
                    storage,
                    lifecycle,
                    receipt,
                    OfflineMaintenanceReceiptFailureV1::ValidationFailed,
                ));
            }
        };
        if startup.database_id() != receipt.retirement().manifest_identity().database_id() {
            return Err(fail_retire_receipt(
                storage,
                lifecycle,
                receipt,
                OfflineMaintenanceReceiptFailureV1::ValidationFailed,
            ));
        }
        advance_retire_receipt(
            storage,
            &mut receipt,
            OfflineMaintenanceReceiptPhaseV1::Succeeded,
        )?;
        return Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V2(receipt),
            startup,
        });
    }
    Err(fail_retire_receipt(
        storage,
        lifecycle,
        receipt,
        OfflineMaintenanceReceiptFailureV1::InternalFailure,
    ))
}

fn fail_retire_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    receipt: OfflineMaintenanceReceiptV2,
    failure: OfflineMaintenanceReceiptFailureV1,
) -> MaintenanceDriverFailure {
    let operation_id = receipt.operation_id();
    lifecycle.fail_closed(operation_id);
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed
        || receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded
    {
        return MaintenanceDriverFailure::without_receipt(operation_id, failure);
    }
    let mut candidate = receipt;
    if candidate
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
        .is_ok()
    {
        let _ = storage.replace_retire_receipt(&candidate);
    }
    MaintenanceDriverFailure::without_receipt(operation_id, failure)
}

fn advance_retire_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV2,
    phase: OfflineMaintenanceReceiptPhaseV1,
) -> Result<(), MaintenanceDriverFailure> {
    let operation_id = receipt.operation_id();
    let mut candidate = receipt.clone();
    candidate
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
        .map_err(|_| {
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            )
        })?;
    storage.replace_retire_receipt(&candidate).map_err(|_| {
        MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
        )
    })?;
    *receipt = candidate;
    Ok(())
}

/// Executes or resumes the sole staged-only recovery operation.
///
/// Refuses a frozen request or receipt-domain mismatch before staging.
pub(crate) fn recovery_request_matches(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    request: &riffdb_service::OfflineRestoreRequest,
) -> Result<bool, StorageError> {
    let id = request.operation_id();
    if storage
        .validate_retire_receipt_inventory()?
        .receipts()
        .iter()
        .any(|r| r.operation_id() == id)
    {
        return Ok(false);
    }
    match request {
        riffdb_service::OfflineRestoreRequest::Ordinary(request) => {
            if storage
                .validate_archive_receipt_inventory()?
                .receipts()
                .iter()
                .any(|r| r.operation_id() == id)
            {
                return Ok(false);
            }
            Ok(storage.read_receipt(id)?.is_none_or(|receipt| {
                receipt_matches_restore_request(&receipt, request)
                    && receipt.source_database_id().is_none()
            }))
        }
        riffdb_service::OfflineRestoreRequest::Archived(request) => {
            if storage
                .validate_receipt_inventory()?
                .receipts()
                .iter()
                .any(|r| r.operation_id() == id)
            {
                return Ok(false);
            }
            Ok(storage
                .read_archive_receipt(id)?
                .is_none_or(|receipt| archive::matches_request(&receipt, request)))
        }
    }
}

/// A new receipt is not admitted until the immutable backup has passed full
/// startup validation and the retained bearer has independently passed staged
/// authentication and authorization. Ordinary V1
/// source-bearing receipts remain excluded; admitted V3 restores retain their
/// exact original selection and independently reauthorize the staged state.
pub(crate) fn run_recovery_restore(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    invocation: RecoveryMaintenanceDriverRequest,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let RecoveryMaintenanceDriverRequest {
        request,
        credential,
    } = invocation;
    let request = match request {
        riffdb_service::OfflineRestoreRequest::Ordinary(request) => request,
        riffdb_service::OfflineRestoreRequest::Archived(request) => {
            return archive::run_recovery(storage, lifecycle, dependencies, request, credential);
        }
    };
    let operation_id = request.operation_id();

    let existing = match storage.read_receipt(operation_id) {
        Ok(existing) => existing,
        Err(_) => {
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            ));
        }
    };
    let pre_receipt_attempt = existing.is_none();
    if let Some(receipt) = existing.as_ref()
        && (!receipt_matches_restore_request(receipt, &request)
            || receipt.source_database_id().is_some())
    {
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }

    // `ADR-0404` Amendment 2 decision 1: a retry of an authorized refusal is
    // authorized again and answers the same durable receipt, leaving recovery
    // open.
    if let Some(receipt) = existing
        .as_ref()
        .filter(|receipt| is_format_refusal(receipt))
    {
        let authorized = credential.as_ref().is_some_and(|credential| {
            authorize_published_recovery_retry(
                storage.ordinary_ref(),
                request.backup_name(),
                credential,
                operation_id,
                request.input_hash(),
                dependencies,
                false,
            )
            .is_ok()
        });
        if !authorized {
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed,
            ));
        }
        return Err(failure_from_terminal_or_conflict(receipt.clone()));
    }

    let configured_target_matches = if existing.is_some() {
        match reconcile_operation(storage, operation_id) {
            Ok(evidence) => published_restore_target_candidate(evidence),
            Err(fault) => {
                return Err(MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    fault.receipt_failure(),
                ));
            }
        }
    } else {
        false
    };
    let needs_staged_safe_point = existing.as_ref().is_none_or(|receipt| {
        matches!(
            receipt.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::Accepted
                | OfflineMaintenanceReceiptPhaseV1::Draining
                | OfflineMaintenanceReceiptPhaseV1::Offline
        ) && !configured_target_matches
    });
    let prepared = if needs_staged_safe_point {
        match authorize_recovery_format(
            storage.ordinary_ref(),
            request.backup_name(),
            credential.as_ref(),
            operation_id,
            request.input_hash(),
            dependencies,
        ) {
            Ok(RecoveryFormatGate::Readable) => {}
            Ok(RecoveryFormatGate::Refused { admission, failure }) => {
                return Err(record_recovery_format_refusal(
                    storage, existing, &request, admission, failure,
                ));
            }
            Err(failure) => {
                return Err(MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    failure,
                ));
            }
        }
        let Some(credential) = credential else {
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed,
            ));
        };
        if let Err(failure) = preauthorize_recovery_restore(
            storage.ordinary_ref(),
            request.backup_name(),
            &credential,
            operation_id,
            request.input_hash(),
            dependencies,
        ) {
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                failure,
            ));
        }
        let stage = match storage
            .ordinary_ref()
            .stage_owned_recovery_restore_candidate(
                operation_id,
                request.backup_name(),
                dependencies.startup_inputs.clone(),
            ) {
            Ok(stage) => stage,
            Err(error) => {
                return Err(MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    artifact_storage_failure(&error),
                ));
            }
        };
        match validate_and_authorize_stage(
            stage,
            credential,
            operation_id,
            request.input_hash(),
            dependencies,
        ) {
            Ok(prepared) => Some(prepared),
            Err(fault) => {
                if pre_receipt_attempt
                    && storage
                        .ordinary_ref()
                        .discard_pre_receipt_recovery_stage(operation_id)
                        .is_err()
                {
                    return Err(MaintenanceDriverFailure::without_receipt(
                        operation_id,
                        OfflineMaintenanceReceiptFailureV1::InternalFailure,
                    ));
                }
                return Err(MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    fault.receipt_failure(),
                ));
            }
        }
    } else if let Some(credential) = credential {
        if let Err(failure) = authorize_published_recovery_retry(
            storage.ordinary_ref(),
            request.backup_name(),
            &credential,
            operation_id,
            request.input_hash(),
            dependencies,
            false,
        ) {
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                failure,
            ));
        }
        None
    } else {
        None
    };

    let lifecycle_claimed = if lifecycle.stage() == MaintenanceLifecycleStage::FailedClosed {
        lifecycle.begin_recovery_restore(operation_id)
    } else if lifecycle.stage() == MaintenanceLifecycleStage::Offline
        && lifecycle.claim_nonterminal_receipt(operation_id)
            == Ok(MaintenanceReceiptClaim::AlreadyActive)
    {
        Ok(())
    } else {
        Err(crate::maintenance_lifecycle::MaintenanceLifecycleError)
    };
    if lifecycle_claimed.is_err() {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }

    let mut receipt = match existing {
        Some(receipt) => receipt,
        None => {
            let admission = prepared
                .as_ref()
                .map(|stage| stage.admission.clone())
                .expect("the new recovery receipt has a fresh staged admission");
            let candidate = match OfflineMaintenanceReceiptV1::accepted(
                operation_id,
                OfflineMaintenanceOperationKind::RestoreBackup,
                request.backup_name().clone(),
                request.input_hash(),
                request.confirmation(),
                admission,
            ) {
                Ok(candidate) => candidate,
                Err(_) => {
                    lifecycle.fail_closed(operation_id);
                    return Err(MaintenanceDriverFailure::without_receipt(
                        operation_id,
                        OfflineMaintenanceReceiptFailureV1::InternalFailure,
                    ));
                }
            };
            match storage.create_or_read_receipt(&candidate) {
                Ok(OfflineMaintenanceReceiptCreateResultV1::Created) => candidate,
                Ok(OfflineMaintenanceReceiptCreateResultV1::Existing(existing))
                    if receipt_matches_restore_request(&existing, &request)
                        && existing.source_database_id().is_none() =>
                {
                    *existing
                }
                Ok(OfflineMaintenanceReceiptCreateResultV1::Existing(_)) => {
                    lifecycle.fail_closed(operation_id);
                    return Err(MaintenanceDriverFailure::without_receipt(
                        operation_id,
                        OfflineMaintenanceReceiptFailureV1::InternalFailure,
                    ));
                }
                Err(_) => {
                    lifecycle.fail_closed(operation_id);
                    return Err(resolve_uncertain_receipt_creation(
                        storage,
                        candidate,
                        OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                    ));
                }
            }
        }
    };

    if matches!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Accepted | OfflineMaintenanceReceiptPhaseV1::Draining
    ) && let Err(fault) = advance_receipt(
        storage,
        &mut receipt,
        OfflineMaintenanceReceiptPhaseV1::Offline,
    ) {
        lifecycle.fail_closed(operation_id);
        return Err(fail_receipt(storage, receipt, fault.receipt_failure()));
    }

    let operation = run_restore(
        storage,
        lifecycle,
        dependencies,
        &mut receipt,
        None,
        prepared,
    );
    match operation {
        Ok(startup) => Ok(MaintenanceDriverSuccess {
            receipt: MaintenanceTerminalReceipt::V1(receipt),
            startup,
        }),
        Err(fault) => {
            lifecycle.fail_closed(operation_id);
            Err(fail_receipt(storage, receipt, fault.receipt_failure()))
        }
    }
}

fn run_create(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV1,
) -> Result<CheckedRedbStartup, DriverFault> {
    let evidence = reconcile_operation(storage, receipt.operation_id())?;
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Offline => {
            let build = production_backup_build_metadata()?;
            let (manifest, identity) = storage
                .ordinary_ref()
                .create_named_backup(receipt.operation_id(), receipt.backup_name(), &build)
                .map_err(DriverFault::ArtifactStorage)?;
            if manifest.database_id() != identity.database_id()
                || manifest.last_commit_sequence() != identity.included_application_frontier()
                || receipt.source_database_id() != Some(identity.database_id())
            {
                return Err(DriverFault::ArtifactInvalid);
            }
            update_receipt(storage, receipt, |candidate| {
                candidate.record_manifest_identity(identity)
            })?;
            advance_receipt(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
        | OfflineMaintenanceReceiptPhaseV1::Validating
        | OfflineMaintenanceReceiptPhaseV1::Succeeded => {
            if !evidence.named_backup_matches() {
                return Err(DriverFault::ArtifactInvalid);
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Accepted
        | OfflineMaintenanceReceiptPhaseV1::Draining
        | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            return Err(DriverFault::ReceiptIntegrity);
        }
    }
    complete_post_publication_validation(storage, lifecycle, dependencies, receipt)
}

pub(crate) fn run_online_create_backup(
    shared_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    shared_ports: &riffdb_storage_redb::RedbSharedPorts,
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), MaintenanceDriverFailure> {
    // Phase 1 (short slot hold): transition to Offline, validate receipt,
    // reconcile, and acquire a path-guarded MaintenanceArtifactHandle.
    let (mut receipt, evidence, artifact_handle) = {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        mark_offline(&mut storage, lifecycle, operation_id)?;
        let receipt = storage
            .read_receipt(operation_id)
            .map_err(|_| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                )
            })?
            .ok_or_else(|| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                )
            })?;
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::CreateBackup
            || receipt.source_database_id().is_none()
        {
            lifecycle.fail_closed(operation_id);
            return Err(fail_receipt(
                &mut storage,
                receipt,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ));
        }
        let evidence = match reconcile_operation(&mut storage, operation_id) {
            Ok(evidence) => evidence,
            Err(fault) => {
                let failure = fail_receipt(&mut storage, receipt, fault.receipt_failure());
                if failure.terminal_receipt().is_some()
                    && lifecycle.finish_online_failed_ready(operation_id).is_ok()
                {
                    return Ok(());
                }
                lifecycle.fail_closed(operation_id);
                return Err(failure);
            }
        };
        let handle = match storage.ordinary_ref().artifact_handle() {
            Ok(handle) => handle,
            Err(error) => {
                let fault = DriverFault::ArtifactStorage(error);
                let failure = fail_receipt(&mut storage, receipt, fault.receipt_failure());
                if failure.terminal_receipt().is_some()
                    && lifecycle.finish_online_failed_ready(operation_id).is_ok()
                {
                    return Ok(());
                }
                lifecycle.fail_closed(operation_id);
                return Err(failure);
            }
        };
        (receipt, evidence, handle)
    };

    // Phase 2 (no slot guard held — runs under MaintenanceCustody via
    // MaintenanceArtifactHandle, ADR-0389 decision 7): build the MVCC
    // snapshot backup artifact.
    let published_identity =
        (|| -> Result<Option<riffdb_storage_api::OfflineBackupManifestIdentityV1>, DriverFault> {
            match receipt.current_phase() {
                OfflineMaintenanceReceiptPhaseV1::Offline => {
                    let build = production_backup_build_metadata()?;
                    #[cfg(feature = "test-fixtures")]
                crate::maintenance_status_probe::observe(
                    crate::maintenance_status_probe::MaintenanceStatusTestPoint::OnlineBackupArtifactBuild,
                );
                    let (manifest, identity) = artifact_handle
                        .create_online_named_backup(shared_ports, &receipt, &build)
                        .map_err(DriverFault::ArtifactStorage)?;
                    if manifest.database_id() != identity.database_id()
                        || manifest.last_commit_sequence()
                            != identity.included_application_frontier()
                        || receipt.source_database_id() != Some(identity.database_id())
                    {
                        return Err(DriverFault::ArtifactInvalid);
                    }
                    Ok(Some(identity))
                }
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
                | OfflineMaintenanceReceiptPhaseV1::Validating
                | OfflineMaintenanceReceiptPhaseV1::Succeeded => {
                    if !evidence.named_backup_matches() {
                        return Err(DriverFault::ArtifactInvalid);
                    }
                    Ok(None)
                }
                OfflineMaintenanceReceiptPhaseV1::Accepted
                | OfflineMaintenanceReceiptPhaseV1::Draining
                | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
                    Err(DriverFault::ReceiptIntegrity)
                }
            }
        })();

    // Phase 3 (short slot hold): publish ArtifactPublished -> Validating ->
    // Succeeded (or FailedClosed on fault) and release the slot before
    // terminal-receipt probes and lifecycle completion.
    let final_result: Result<(), DriverFault> = {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let transition_result = published_identity.and_then(|identity| {
            if let Some(identity) = identity {
                update_receipt(&mut storage, &mut receipt, |candidate| {
                    candidate.record_manifest_identity(identity)
                })?;
                advance_receipt(
                    &mut storage,
                    &mut receipt,
                    OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
                )?;
            }
            if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::ArtifactPublished {
                advance_receipt(
                    &mut storage,
                    &mut receipt,
                    OfflineMaintenanceReceiptPhaseV1::Validating,
                )?;
            }
            mark_lifecycle_validating(lifecycle, operation_id)?;
            if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Validating {
                advance_receipt(
                    &mut storage,
                    &mut receipt,
                    OfflineMaintenanceReceiptPhaseV1::Succeeded,
                )?;
            }
            Ok(())
        });
        if let Err(fault) = transition_result {
            let failure = fail_receipt(&mut storage, receipt, fault.receipt_failure());
            drop(storage);
            drop(slot);
            if failure.terminal_receipt().is_some()
                && lifecycle.finish_online_failed_ready(operation_id).is_ok()
            {
                return Ok(());
            }
            lifecycle.fail_closed(operation_id);
            return Err(failure);
        }
        Ok(())
    };
    if final_result.is_ok() {
        #[cfg(feature = "test-fixtures")]
        crate::maintenance_status_probe::observe(
            crate::maintenance_status_probe::MaintenanceStatusTestPoint::OnlineBackupTerminalReceipt,
        );
        if lifecycle.finish_ready(operation_id).is_err() {
            lifecycle.fail_closed(operation_id);
            return Err(MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ));
        }
        #[cfg(feature = "test-fixtures")]
        crate::maintenance_status_probe::observe(
            crate::maintenance_status_probe::MaintenanceStatusTestPoint::OnlineTaskReady,
        );
    }
    Ok(())
}

/// Retires one named immutable backup online without draining or reopening the
/// live database generation (`ADR-0389` decision 7).
pub(crate) fn run_online_retire_backup(
    shared_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    shared_ports: &riffdb_storage_redb::RedbSharedPorts,
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), MaintenanceDriverFailure> {
    let fail_online_retire = |receipt: OfflineMaintenanceReceiptV2,
                              failure: OfflineMaintenanceReceiptFailureV1|
     -> Result<(), MaintenanceDriverFailure> {
        let mut persisted_terminal = false;
        if let Ok(mut slot) = shared_storage.write()
            && let Ok(mut storage) = slot.ordinary_mut()
        {
            if !receipt.current_phase().is_terminal() {
                let mut candidate = receipt;
                if candidate
                    .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
                    .is_ok()
                    && storage.replace_retire_receipt(&candidate).is_ok()
                {
                    persisted_terminal = true;
                }
            } else {
                persisted_terminal = true;
            }
        }
        if persisted_terminal && lifecycle.finish_online_failed_ready(operation_id).is_ok() {
            return Ok(());
        }
        lifecycle.fail_closed(operation_id);
        Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            failure,
        ))
    };

    // Phase 1 (short slot hold): transition Draining -> Offline, validate the
    // live database identity against the retirement manifest, and acquire a
    // path-guarded MaintenanceArtifactHandle.
    let (mut receipt, artifact_handle) = {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        mark_offline(&mut storage, lifecycle, operation_id)?;
        let receipt = storage
            .read_retire_receipt(operation_id)
            .map_err(|_| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                )
            })?
            .ok_or_else(|| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                )
            })?;
        let live_database_id = match shared_ports.read_current_history_state_v3() {
            Ok(history) => history.lineage().database_id(),
            Err(_) => {
                drop(storage);
                drop(slot);
                return fail_online_retire(
                    receipt,
                    OfflineMaintenanceReceiptFailureV1::ValidationFailed,
                );
            }
        };
        if live_database_id != receipt.retirement().manifest_identity().database_id() {
            drop(storage);
            drop(slot);
            return fail_online_retire(
                receipt,
                OfflineMaintenanceReceiptFailureV1::ValidationFailed,
            );
        }
        let handle = match storage.ordinary_ref().artifact_handle() {
            Ok(handle) => handle,
            Err(_) => {
                drop(storage);
                drop(slot);
                return fail_online_retire(
                    receipt,
                    OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
                );
            }
        };
        (receipt, handle)
    };

    // Phase 2 (no slot guard held): verify the immutable backup checksums and
    // atomically rename it into the retired stage directory.
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Offline
        && artifact_handle.publish_backup_retirement(&receipt).is_err()
    {
        return fail_online_retire(
            receipt,
            OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
        );
    }

    // Phase 3 (short slot hold): advance Offline -> ArtifactPublished -> Validating.
    {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Offline {
            advance_retire_receipt(
                &mut storage,
                &mut receipt,
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            )?;
        }
        if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::ArtifactPublished {
            advance_retire_receipt(
                &mut storage,
                &mut receipt,
                OfflineMaintenanceReceiptPhaseV1::Validating,
            )?;
        }
        if mark_lifecycle_validating(lifecycle, operation_id).is_err() {
            drop(storage);
            drop(slot);
            return fail_online_retire(
                receipt,
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            );
        }
    }

    // Phase 4 (no slot guard held): remove the retired backup artifacts and stage dir.
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Validating
        && artifact_handle
            .delete_published_backup_retirement(&receipt)
            .is_err()
    {
        return fail_online_retire(
            receipt,
            OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
        );
    }

    // Phase 5 (short slot hold): persist terminal Succeeded receipt and release
    // the slot before marking the lifecycle ready.
    {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Validating {
            advance_retire_receipt(
                &mut storage,
                &mut receipt,
                OfflineMaintenanceReceiptPhaseV1::Succeeded,
            )?;
        }
    }

    if lifecycle.finish_ready(operation_id).is_err() {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    Ok(())
}

/// Verified, authorized, and sealed staged restore ready for atomic cutover.
pub(crate) struct PreparedOnlineRestore {
    kind: PreparedOnlineRestoreKind,
    custody: Option<crate::maintenance_custody::MaintenanceCustodyGuard>,
}

#[allow(clippy::large_enum_variant)]
enum PreparedOnlineRestoreKind {
    Ordinary {
        receipt: OfflineMaintenanceReceiptV1,
        prepared: PreparedStagedRestore,
    },
    Archived {
        receipt: riffdb_storage_api::OfflineMaintenanceReceiptV3,
        stage: archive::PreparedArchiveRestoreStage,
    },
}

impl PreparedOnlineRestore {
    const fn new(kind: PreparedOnlineRestoreKind) -> Self {
        Self {
            kind,
            custody: None,
        }
    }

    pub(crate) fn attach_custody(
        &mut self,
        guard: crate::maintenance_custody::MaintenanceCustodyGuard,
    ) {
        self.custody = Some(guard);
    }

    pub(crate) fn take_custody(
        &mut self,
    ) -> Option<crate::maintenance_custody::MaintenanceCustodyGuard> {
        self.custody.take()
    }

    pub(crate) fn take_custody_with(
        prepared: Option<&mut Self>,
        trigger: Option<&mut crate::maintenance_adapter::MaintenanceTrigger>,
    ) -> Option<crate::maintenance_custody::MaintenanceCustodyGuard> {
        trigger
            .and_then(crate::maintenance_adapter::MaintenanceTrigger::take_custody)
            .or_else(|| prepared.and_then(Self::take_custody))
    }

    #[must_use]
    pub(crate) const fn operation_id(&self) -> OfflineMaintenanceOperationId {
        match &self.kind {
            PreparedOnlineRestoreKind::Ordinary { receipt, .. } => receipt.operation_id(),
            PreparedOnlineRestoreKind::Archived { receipt, .. } => receipt.operation_id(),
        }
    }
}

/// Outcome of pre-cutover online restore staging, archive replay, and verification.
pub(crate) enum OnlineRestorePreparation {
    ReadyForCutover(Box<PreparedOnlineRestore>),
    FailedReady,
}

impl OnlineRestorePreparation {
    pub(crate) fn with_custody(
        self,
        custody: Option<crate::maintenance_custody::MaintenanceCustodyGuard>,
    ) -> Self {
        match self {
            Self::ReadyForCutover(mut prepared) => {
                if let Some(guard) = custody {
                    prepared.attach_custody(guard);
                }
                Self::ReadyForCutover(prepared)
            }
            Self::FailedReady => {
                drop(custody);
                Self::FailedReady
            }
        }
    }
}

/// Stages, replays archives, verifies scrub integrity, pre-builds the locator
/// snapshot, and authorizes the restore bearer while live admission remains open.
///
/// Holds the maintenance slot write only for short receipt transitions; the
/// staging, replay, scrub, and authorization work runs lock-free under
/// `MaintenanceCustody` via [`riffdb_storage_redb::MaintenanceArtifactHandle`]
/// (`ADR-0389` decision 7).
pub(crate) fn prepare_online_restore_stage(
    shared_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    operation_id: OfflineMaintenanceOperationId,
    credential: RetainedOpaqueCredential,
) -> Result<OnlineRestorePreparation, MaintenanceDriverFailure> {
    enum RestoreTarget {
        Archived(
            riffdb_storage_api::OfflineMaintenanceReceiptV3,
            riffdb_storage_redb::MaintenanceArtifactHandle,
        ),
        Ordinary(
            OfflineMaintenanceReceiptV1,
            riffdb_storage_redb::MaintenanceArtifactHandle,
        ),
    }

    // Phase 1 (short slot hold): mark Offline, read V3 or V1 receipt, and
    // retain a path-guarded MaintenanceArtifactHandle.
    let target = {
        let mut slot = shared_storage.write().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        let mut storage = slot.ordinary_mut().map_err(|_| {
            lifecycle.fail_closed(operation_id);
            MaintenanceDriverFailure::without_receipt(
                operation_id,
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            )
        })?;
        mark_offline(&mut storage, lifecycle, operation_id)?;
        if let Some(receipt) = archive::read(&mut storage, lifecycle, operation_id)? {
            let handle = storage.ordinary_ref().artifact_handle().map_err(|_| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
                )
            })?;
            RestoreTarget::Archived(receipt, handle)
        } else {
            let receipt = match read_required_receipt(&mut storage, operation_id) {
                Ok(receipt) => receipt,
                Err(fault) => {
                    lifecycle.fail_closed(operation_id);
                    return Err(MaintenanceDriverFailure::without_receipt(
                        operation_id,
                        fault.receipt_failure(),
                    ));
                }
            };
            if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
                || receipt.source_database_id().is_none()
                || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
            {
                lifecycle.fail_closed(operation_id);
                return Err(fail_receipt(
                    &mut storage,
                    receipt,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                ));
            }
            let handle = match storage.ordinary_ref().artifact_handle() {
                Ok(handle) => handle,
                Err(error) => {
                    let fault = DriverFault::ArtifactStorage(error);
                    let failure = fail_receipt(&mut storage, receipt, fault.receipt_failure());
                    drop(storage);
                    drop(slot);
                    if failure.terminal_receipt.is_some()
                        && lifecycle.finish_online_failed_ready(operation_id).is_ok()
                    {
                        return Ok(OnlineRestorePreparation::FailedReady);
                    }
                    lifecycle.fail_closed(operation_id);
                    return Err(failure);
                }
            };
            RestoreTarget::Ordinary(receipt, handle)
        }
    };

    let (receipt, artifact_handle) = match target {
        RestoreTarget::Archived(receipt, handle) => {
            return archive::prepare_online(
                shared_storage,
                handle,
                lifecycle,
                dependencies,
                receipt,
                credential,
            );
        }
        RestoreTarget::Ordinary(receipt, handle) => (receipt, handle),
    };

    // Phase 2 (no slot guard held): materialize, validate, and authorize the
    // staged restore through MaintenanceArtifactHandle.
    let result = (|| -> Result<PreparedStagedRestore, DriverFault> {
        let stage = artifact_handle
            .stage_restore_for_receipt_stamp(&receipt, dependencies.startup_inputs.clone())
            .map_err(DriverFault::ArtifactStorage)?;
        let prepared = validate_and_authorize_stage(
            stage,
            credential,
            receipt.operation_id(),
            receipt.input_hash(),
            dependencies,
        )?;
        let staged_incarnation = prepared.sealed.staged_history_incarnation();
        if let Some(manifest_incarnation) = prepared.sealed.manifest().history_incarnation()
            && manifest_incarnation > staged_incarnation
        {
            return Err(DriverFault::ArtifactInvalid);
        }
        Ok(prepared)
    })();
    match result {
        Ok(prepared) => {
            let _ = lifecycle.close_online_admission_for_cutover(operation_id);
            Ok(OnlineRestorePreparation::ReadyForCutover(Box::new(
                PreparedOnlineRestore::new(PreparedOnlineRestoreKind::Ordinary {
                    receipt,
                    prepared,
                }),
            )))
        }
        Err(fault) => {
            // Phase 3 on failure (short slot hold): persist FailedClosed receipt.
            let mut slot = shared_storage.write().map_err(|_| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                )
            })?;
            let mut storage = slot.ordinary_mut().map_err(|_| {
                lifecycle.fail_closed(operation_id);
                MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                )
            })?;
            let failure = fail_receipt(&mut storage, receipt, fault.receipt_failure());
            drop(storage);
            drop(slot);
            if failure.terminal_receipt.is_some()
                && lifecycle.finish_online_failed_ready(operation_id).is_ok()
            {
                return Ok(OnlineRestorePreparation::FailedReady);
            }
            lifecycle.fail_closed(operation_id);
            Err(failure)
        }
    }
}

/// Performs the bounded atomic cutover swap and reopen after live admission has drained.
pub(crate) fn complete_prepared_online_restore(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    prepared: PreparedOnlineRestore,
) -> Result<MaintenanceDriverSuccess, MaintenanceDriverFailure> {
    let operation_id = prepared.operation_id();
    if lifecycle.claim_nonterminal_receipt(operation_id)
        != Ok(MaintenanceReceiptClaim::AlreadyActive)
        || lifecycle.stage() != MaintenanceLifecycleStage::Offline
        || lifecycle.ordinary_admission_available()
    {
        lifecycle.fail_closed(operation_id);
        return Err(MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ));
    }
    match prepared.kind {
        PreparedOnlineRestoreKind::Ordinary {
            mut receipt,
            prepared,
        } => {
            match run_restore(
                storage,
                lifecycle,
                dependencies,
                &mut receipt,
                None,
                Some(prepared),
            ) {
                Ok(startup) => Ok(MaintenanceDriverSuccess {
                    receipt: MaintenanceTerminalReceipt::V1(receipt),
                    startup,
                }),
                Err(fault) => {
                    lifecycle.fail_closed(operation_id);
                    Err(fail_receipt(storage, receipt, fault.receipt_failure()))
                }
            }
        }
        PreparedOnlineRestoreKind::Archived { receipt, stage } => {
            archive::complete_online(storage, lifecycle, dependencies, receipt, stage)
        }
    }
}

/// Ownership only selects the actual target; fresh startup still gates success.
fn published_restore_target_candidate(evidence: RedbMaintenanceOperationEvidence) -> bool {
    evidence.configured_target_matches() || evidence.native_publication_target_owned()
}

fn run_restore(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV1,
    credential: Option<RetainedOpaqueCredential>,
    prepared: Option<PreparedStagedRestore>,
) -> Result<CheckedRedbStartup, DriverFault> {
    // A freshly prepared stage is already sealed after complete validation.
    // Reopening it here could change backend-private bytes and invalidate that
    // exact publication seal. Other paths still require fresh evidence.
    let evidence = if prepared.is_some()
        && receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Offline
    {
        None
    } else {
        Some(reconcile_operation(storage, receipt.operation_id())?)
    };
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Offline
            if evidence.is_some_and(published_restore_target_candidate) =>
        {
            drop(credential);
            drop(prepared);
            if receipt.manifest_identity().is_none() || receipt.staged_database_id().is_none() {
                return Err(DriverFault::ReceiptIntegrity);
            }
            // Pre-fence receipt resume: recompute published incarnation when the
            // receipt field is absent (upgrade mid-restore). Target already matches
            // the staged seal; staged material is gone after prior publish attempts
            // so only retained process evidence is available as a floor.
            ensure_published_incarnation_on_receipt(
                storage,
                receipt,
                None,
                dependencies.retained_target_history_incarnation,
                dependencies.metrics.as_ref(),
            )?;
            advance_receipt(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::Offline => {
            let mut prepared = match prepared {
                Some(prepared) => {
                    drop(credential);
                    prepared
                }
                None => {
                    let credential = credential.ok_or(DriverFault::StagedAuthorization)?;
                    let stage = storage
                        .ordinary_ref()
                        .stage_restore_for_receipt_stamp(
                            receipt.operation_id(),
                            receipt.backup_name(),
                            dependencies.startup_inputs.clone(),
                        )
                        .map_err(DriverFault::ArtifactStorage)?;
                    validate_and_authorize_stage(
                        stage,
                        credential,
                        receipt.operation_id(),
                        receipt.input_hash(),
                        dependencies,
                    )?
                }
            };
            let staged_incarnation = prepared.sealed.staged_history_incarnation();
            if let Some(manifest_incarnation) = prepared.sealed.manifest().history_incarnation()
                && manifest_incarnation > staged_incarnation
            {
                return Err(DriverFault::ArtifactInvalid);
            }
            // Prefer a receipt-recorded bump (exactly-once across crash-before-rename
            // resume where staged may already hold the stamped value). Otherwise
            // compute max(target, staged)+1 with corrupt-target fallback (N1).
            let published_incarnation = match receipt.published_history_incarnation() {
                Some(recorded) => recorded,
                None => {
                    // This arm is entered only when the receipt records no
                    // published incarnation, so retained and staged evidence are
                    // the only floors that can apply.
                    let target_incarnation = target_history_incarnation_for_bump(
                        storage.ordinary_ref().configured_database_file(),
                        dependencies.retained_target_history_incarnation,
                        staged_incarnation,
                        dependencies.metrics.as_ref(),
                    );
                    target_incarnation.max(staged_incarnation) + 1
                }
            };
            // Persist receipt authority before the staged stamp so a crash between
            // stamp and receipt update cannot lose the bump and double-advance.
            let manifest_identity = prepared.sealed.manifest_identity().clone();
            update_receipt(storage, receipt, |candidate| {
                candidate.record_staged_database_id(manifest_identity.database_id())?;
                candidate.record_manifest_identity(manifest_identity.clone())?;
                candidate.record_published_incarnation(published_incarnation)
            })?;
            // Stamp staged before rename so publication stays byte-identical and
            // crash-resume reconcile (checksum seal) remains valid.
            // A restored store is a new store (ADR-0398 decision 3).
            let store_instance = dependencies
                .database_ids
                .next_store_instance_id()
                .map_err(|_| DriverFault::ArtifactUnavailable)?;
            prepared
                .sealed
                .apply_published_history_incarnation(published_incarnation, store_instance)
                .map_err(DriverFault::ArtifactStorage)?;
            let overwrite_policy = overwrite_policy(receipt.replacement_confirmation());
            // Pure file swap — no writes between re-seal and rename.
            let publication = storage
                .ordinary_ref()
                .publish_sealed_restore(prepared.sealed, overwrite_policy);
            let manifest = match publication {
                Ok(OfflineRestoreResultV1::Restored { manifest }) => *manifest,
                Ok(OfflineRestoreResultV1::TargetNotEmpty) => {
                    return Err(DriverFault::ArtifactUnavailable);
                }
                Err(error) if error.kind() == StorageErrorKind::CommitStatusUnknown => {
                    let recovered = reconcile_operation(storage, receipt.operation_id())?;
                    if !published_restore_target_candidate(recovered) {
                        return Err(DriverFault::PublicationUncertain);
                    }
                    advance_receipt(
                        storage,
                        receipt,
                        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
                    )?;
                    return complete_post_publication_validation(
                        storage,
                        lifecycle,
                        dependencies,
                        receipt,
                    );
                }
                Err(error) => return Err(DriverFault::ArtifactStorage(error)),
            };
            let expected = receipt
                .manifest_identity()
                .ok_or(DriverFault::ReceiptIntegrity)?;
            if manifest.database_id() != expected.database_id()
                || manifest.last_commit_sequence() != expected.included_application_frontier()
            {
                return Err(DriverFault::ArtifactInvalid);
            }
            advance_receipt(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
        | OfflineMaintenanceReceiptPhaseV1::Validating
        | OfflineMaintenanceReceiptPhaseV1::Succeeded => {
            drop(credential);
            drop(prepared);
            if !evidence.is_some_and(published_restore_target_candidate)
                || receipt.manifest_identity().is_none()
                || receipt.staged_database_id().is_none()
            {
                return Err(DriverFault::ArtifactInvalid);
            }
            ensure_published_incarnation_on_receipt(
                storage,
                receipt,
                None,
                dependencies.retained_target_history_incarnation,
                dependencies.metrics.as_ref(),
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::Accepted
        | OfflineMaintenanceReceiptPhaseV1::Draining
        | OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            drop(credential);
            drop(prepared);
            return Err(DriverFault::ReceiptIntegrity);
        }
    }
    complete_post_publication_validation(storage, lifecycle, dependencies, receipt)
}

/// Maintenance retains exclusive custody while readers and the writer are
/// closed. A current promotion still requires the exact external receipt and
/// complete source validation on reopen; the ordinary source open cannot grant
/// that authority merely because maintenance previously ran on this database.
fn reopen_current_source(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<CheckedRedbStartup, crate::startup::RedbStartupError> {
    // One discovery decides the reopen. A retired promotion re-takes its
    // ledger join and reopens through the ordinary source open with no
    // validation walk (ADR-0379 decision 8); otherwise this owner's existing
    // join (a committed or restored promotion's) is kept as it was.
    match storage.ordinary_ref().discover_promotion()? {
        riffdb_storage_redb::PromotionDiscoveryV1::Retired(retired) => {
            let joined = storage.join_retired(*retired)?;
            crate::promotion_receipt_finding::observe(joined.receipt());
            crate::startup::promotion::open_retired_promoted_redb_startup(
                storage,
                joined.promotion().control(),
                dependencies.startup_inputs.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                dependencies.application_commit_profile,
            )
        }
        riffdb_storage_redb::PromotionDiscoveryV1::Unretired(record) => {
            crate::startup::promotion::reconcile_promoted_redb_startup(
                storage,
                &record,
                dependencies.startup_inputs.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                dependencies.application_commit_profile,
            )
        }
        riffdb_storage_redb::PromotionDiscoveryV1::None => open_redb_startup_with_extent_profile(
            storage.ordinary_ref().configured_database_file(),
            dependencies.startup_inputs.clone(),
            &dependencies.database_ids,
            dependencies.application_commit_profile,
            storage.ordinary_ref().journal_extent_profile(),
        ),
    }
}

fn complete_post_publication_validation(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    lifecycle: &MaintenanceLifecycle,
    dependencies: &MaintenanceDriverDependencies<'_>,
    receipt: &mut OfflineMaintenanceReceiptV1,
) -> Result<CheckedRedbStartup, DriverFault> {
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished => {
            // Stamp already applied to staged bytes before rename (C2 option b).
            ensure_published_incarnation_on_receipt(
                storage,
                receipt,
                None,
                dependencies.retained_target_history_incarnation,
                dependencies.metrics.as_ref(),
            )?;
            advance_receipt(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Validating,
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::Validating
        | OfflineMaintenanceReceiptPhaseV1::Succeeded => {
            ensure_published_incarnation_on_receipt(
                storage,
                receipt,
                None,
                dependencies.retained_target_history_incarnation,
                dependencies.metrics.as_ref(),
            )?;
        }
        _ => return Err(DriverFault::ReceiptIntegrity),
    }
    mark_lifecycle_validating(lifecycle, receipt.operation_id())?;

    let startup = if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
        && receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Succeeded
        && storage
            .ordinary_ref()
            .discover_committed_promotion()
            .map_err(|_| DriverFault::Validation)?
            .is_none()
    {
        crate::startup::open_published_restore_startup(
            storage.ordinary_ref(),
            receipt.operation_id(),
            dependencies.startup_inputs.clone(),
            dependencies.application_commit_profile,
        )
    } else {
        reopen_current_source(storage, dependencies)
    }
    .map_err(|_| DriverFault::Validation)?;
    if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup {
        let expected = receipt
            .published_history_incarnation()
            .ok_or(DriverFault::ReceiptIntegrity)?;
        let observed = startup.retained_metadata().history_incarnation();
        if observed != expected {
            return Err(DriverFault::Validation);
        }
    }
    let expected_database_id = match receipt.operation_kind() {
        OfflineMaintenanceOperationKind::CreateBackup => receipt.source_database_id(),
        OfflineMaintenanceOperationKind::RestoreBackup => receipt.staged_database_id(),
        OfflineMaintenanceOperationKind::RetireBackup
        | OfflineMaintenanceOperationKind::StorageScrub => None,
    }
    .ok_or(DriverFault::ReceiptIntegrity)?;
    if startup.database_id() != expected_database_id
        || receipt
            .manifest_identity()
            .is_none_or(|manifest| manifest.database_id() != startup.database_id())
    {
        return Err(DriverFault::ValidationIdentity);
    }
    dependencies
        .recovery
        .reached(MaintenanceRecoveryBoundary::FreshValidationComplete);

    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Validating => {
            advance_receipt(
                storage,
                receipt,
                OfflineMaintenanceReceiptPhaseV1::Succeeded,
            )?;
        }
        OfflineMaintenanceReceiptPhaseV1::Succeeded => {}
        _ => return Err(DriverFault::ReceiptIntegrity),
    }
    if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup {
        storage
            .ordinary_ref()
            .complete_published_restore_publication_cleanup(receipt.operation_id())
            .map_err(DriverFault::ArtifactStorage)?;
    }
    Ok(startup)
}

fn validate_and_authorize_stage(
    mut stage: RedbStagedRestore,
    credential: RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<PreparedStagedRestore, DriverFault> {
    let evidence = stage
        .take_owned_authorization_evidence()
        .map_err(DriverFault::ArtifactStorage)?;
    let joined = crate::startup::complete_owned_staged_authorization_join(
        evidence,
        &dependencies.startup_inputs,
    )
    .map_err(|_| DriverFault::Validation)?;
    let (staged_database_id, snapshot) = joined.into_reader();
    if staged_database_id != stage.manifest_identity().database_id() {
        return Err(DriverFault::ValidationIdentity);
    }
    let admission = authorize_staged_restore(
        snapshot,
        staged_database_id,
        credential,
        operation_id,
        input_hash,
        dependencies,
    )
    .map_err(|_| DriverFault::StagedAuthorization)?;
    // The existing helper consumes every reader, bearer and authorization
    // value. The native owner observes their release before receipt-authorized
    // stamping and the one engine close.
    dependencies
        .recovery
        .reached(MaintenanceRecoveryBoundary::StagedAuthorizationComplete);
    let sealed = stage
        .prepare_receipt_authorized_stamp(staged_database_id)
        .map_err(DriverFault::ArtifactStorage)?;
    Ok(PreparedStagedRestore { sealed, admission })
}

/// Checks live-store and read-only backup credentials before staging any files.
///
/// When the configured live store is readable, its current capability table
/// governs first so a credential revoked after a historic backup cannot be
/// resurrected (D-04). When the live store is absent or unreadable (disaster
/// recovery), authorization falls back to the immutable backup snapshot and
/// maps missing/unreadable backups to `StagedAuthorizationFailed` so backup
/// names remain indistinguishable without authority (F-42). Returns whether
/// the live store's capability table authorized the request.
pub(crate) fn preauthorize_live_target_if_present(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    credential: &RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<bool, OfflineMaintenanceReceiptFailureV1> {
    if let Ok(Some((live_database_id, live_snapshot))) =
        storage.open_configured_target_authorization_snapshot()
    {
        authorize_staged_restore_borrowed(
            live_snapshot,
            live_database_id,
            credential,
            operation_id,
            input_hash,
            dependencies,
        )?;
        return Ok(true);
    }
    Ok(false)
}

/// The backup's own decoded release identity, when another release wrote it.
/// Any other preflight error is left to the full path, which decides it as
/// before, so a missing backup name stays indistinguishable from a denied one.
fn recovery_backup_format_refusal(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    backup_name: &riffdb_types::BackupNameV1,
) -> Option<StorageError> {
    match storage.preflight_backup_format(backup_name) {
        Err(error) if error.format_refusal().is_some() => Some(error),
        Ok(()) | Err(_) => None,
    }
}

/// The outcome of authorizing a recovery restore before its backup's format
/// is decided (`ADR-0404` Amendment 2).
pub(crate) enum RecoveryFormatGate {
    /// The backup is this release's, or unreadable for another reason: the
    /// full recovery path authorizes and decides the rest as before.
    Readable,
    /// An authorized request whose backup another release wrote: refused with
    /// a terminal receipt carrying this admission.
    Refused {
        admission: OfflineMaintenanceAdmissionV1,
        failure: OfflineMaintenanceReceiptFailureV1,
    },
}

/// `ADR-0404` Amendment 2: a recovery restore or archive restore is
/// authorized by the same authority as any recovery restore before the
/// backup's markers are read. The live store's capability table, when
/// readable, is that authority; otherwise only the backup is, and a backup
/// this release cannot read authorizes nobody. A request no authority can
/// authorize receives the uniform `StagedAuthorizationFailed` a missing
/// backup name receives, and a foreign backup behind it is logged once.
pub(crate) fn authorize_recovery_format(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    backup_name: &riffdb_types::BackupNameV1,
    credential: Option<&RetainedOpaqueCredential>,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<RecoveryFormatGate, OfflineMaintenanceReceiptFailureV1> {
    let live = match credential {
        None => Err(OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed),
        Some(credential) => match storage.open_configured_target_authorization_snapshot() {
            Ok(Some((live_database_id, live_snapshot))) => authorize_staged_restore_borrowed(
                live_snapshot,
                live_database_id,
                credential,
                operation_id,
                input_hash,
                dependencies,
            )
            .map(Some),
            Ok(None) | Err(_) => Ok(None),
        },
    };
    let Some(refusal) = recovery_backup_format_refusal(storage, backup_name) else {
        return live.map(|_| RecoveryFormatGate::Readable);
    };
    match live {
        Ok(Some(admission)) => Ok(RecoveryFormatGate::Refused {
            admission,
            failure: artifact_storage_failure(&refusal),
        }),
        Ok(None) | Err(_) => {
            if let Some(refusal) = refusal.format_refusal() {
                log_unauthorized_format_refusal(backup_name, refusal);
            }
            Err(OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed)
        }
    }
}

/// Distinct backup name and identity pairs whose unauthorized refusal this
/// process may log; once full, further pairs are not logged.
const MAX_LOGGED_FORMAT_REFUSALS: usize = 256;

type LoggedFormatRefusal = (String, [u32; 4]);

/// `ADR-0404` Amendment 2 decision 2: one `RDB-LOG-0004` record per backup
/// name and identity pair per process, in a bounded set.
fn log_unauthorized_format_refusal(
    backup_name: &riffdb_types::BackupNameV1,
    refusal: riffdb_storage_api::DurableFormatPreflightError,
) {
    static LOGGED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeSet<LoggedFormatRefusal>>,
    > = std::sync::OnceLock::new();
    let key = (
        backup_name.as_str().to_owned(),
        [
            refusal.current().epoch().get(),
            refusal.current().writer().get(),
            refusal.binary().epoch().get(),
            refusal.binary().writer().get(),
        ],
    );
    let first = first_logged(
        &mut LOGGED
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        key,
    );
    if !first {
        return;
    }
    crate::operational_logging::emit(
        crate::operational_logging::OperationalEvent::RecoveryFormatRefused {
            backup: backup_name,
            refusal,
        },
    );
}

/// Records `key` and reports whether it is new, while the set holds fewer than
/// `MAX_LOGGED_FORMAT_REFUSALS` keys; a full set admits nothing more.
fn first_logged<K: Ord>(logged: &mut std::collections::BTreeSet<K>, key: K) -> bool {
    logged.len() < MAX_LOGGED_FORMAT_REFUSALS && logged.insert(key)
}

/// A configured archive name, or `None` for the single bucket of every name
/// no binding configures, and the fault class. The key never takes a name
/// only the caller chose, so callers cannot exhaust the set: it is bounded by
/// configuration.
type LoggedMaskedFault = (Option<String>, &'static str);

/// The closed class of a fault that archive recovery answered with the
/// uniform denial because no live authority had authorized the request.
fn masked_fault_class(failure: OfflineMaintenanceReceiptFailureV1) -> &'static str {
    match failure {
        OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable => "artifact_unavailable",
        OfflineMaintenanceReceiptFailureV1::ArtifactInvalid => "artifact_invalid",
        OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. } => "unsupported_format",
        OfflineMaintenanceReceiptFailureV1::StorageUnavailable => "storage_unavailable",
        OfflineMaintenanceReceiptFailureV1::ValidationFailed => "validation_failed",
        OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed => {
            "staged_authorization_failed"
        }
        OfflineMaintenanceReceiptFailureV1::QuiescenceFailed
        | OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable
        | OfflineMaintenanceReceiptFailureV1::InternalFailure => "internal_failure",
    }
}

/// `ADR-0404` Amendment 2 decision 2 for archive recovery: a fault answered
/// with the uniform denial leaves one `RDB-LOG-0308` record per configured
/// archive (or the one unconfigured bucket) and fault class per process, so an
/// authorized operator facing an unreadable archive has a local trace. The
/// record names the backup and archive the first such request named.
pub(crate) fn log_masked_archive_fault(
    backup_name: &riffdb_types::BackupNameV1,
    archive_name: &riffdb_types::ArchiveNameV1,
    configured: bool,
    failure: OfflineMaintenanceReceiptFailureV1,
) {
    static LOGGED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeSet<LoggedMaskedFault>>,
    > = std::sync::OnceLock::new();
    let fault = masked_fault_class(failure);
    let first = first_logged(
        &mut LOGGED
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        (configured.then(|| archive_name.as_str().to_owned()), fault),
    );
    if first {
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::RecoveryArchiveFaultMasked {
                backup: backup_name,
                archive: archive_name,
                configured,
                fault,
            },
        );
    }
}

/// A terminal receipt recording an authorized format refusal.
fn is_format_refusal(receipt: &OfflineMaintenanceReceiptV1) -> bool {
    receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed
        && matches!(
            receipt.transitions().last().and_then(|t| t.failure()),
            Some(OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. })
        )
}

/// `ADR-0404` Amendment 2 decision 1: records an authorized recovery
/// restore's format refusal as a terminal receipt carrying its real
/// admission, before anything is staged or replaced.
fn record_recovery_format_refusal(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    existing: Option<OfflineMaintenanceReceiptV1>,
    request: &RestoreOfflineBackupRequest,
    admission: OfflineMaintenanceAdmissionV1,
    failure: OfflineMaintenanceReceiptFailureV1,
) -> MaintenanceDriverFailure {
    let operation_id = request.operation_id();
    let receipt = match existing {
        Some(receipt) => receipt,
        None => {
            let Ok(candidate) = OfflineMaintenanceReceiptV1::accepted(
                operation_id,
                OfflineMaintenanceOperationKind::RestoreBackup,
                request.backup_name().clone(),
                request.input_hash(),
                request.confirmation(),
                admission,
            ) else {
                return MaintenanceDriverFailure::without_receipt(
                    operation_id,
                    OfflineMaintenanceReceiptFailureV1::InternalFailure,
                );
            };
            match storage.create_or_read_receipt(&candidate) {
                Ok(OfflineMaintenanceReceiptCreateResultV1::Created) => candidate,
                Ok(OfflineMaintenanceReceiptCreateResultV1::Existing(existing))
                    if receipt_matches_restore_request(&existing, request)
                        && existing.source_database_id().is_none() =>
                {
                    *existing
                }
                Ok(OfflineMaintenanceReceiptCreateResultV1::Existing(_)) => {
                    return MaintenanceDriverFailure::without_receipt(
                        operation_id,
                        OfflineMaintenanceReceiptFailureV1::InternalFailure,
                    );
                }
                Err(_) => return resolve_uncertain_receipt_creation(storage, candidate, failure),
            }
        }
    };
    fail_receipt(storage, receipt, failure)
}

pub(crate) fn preauthorize_recovery_restore(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    backup_name: &riffdb_types::BackupNameV1,
    credential: &RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<(), OfflineMaintenanceReceiptFailureV1> {
    let live_authorized = match storage.open_configured_target_authorization_snapshot() {
        Ok(Some((live_database_id, live_snapshot))) => {
            authorize_staged_restore_borrowed(
                live_snapshot,
                live_database_id,
                credential,
                operation_id,
                input_hash,
                dependencies,
            )?;
            true
        }
        Ok(None) | Err(_) => false,
    };
    let (backup_database_id, backup_snapshot) =
        match storage.open_backup_authorization_snapshot(backup_name) {
            Ok(opened) => opened,
            Err(error) => {
                return Err(if live_authorized {
                    artifact_storage_failure(&error)
                } else {
                    OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed
                });
            }
        };
    authorize_staged_restore_borrowed(
        backup_snapshot,
        backup_database_id,
        credential,
        operation_id,
        input_hash,
        dependencies,
    )?;
    Ok(())
}

/// Authorizes an external RPC retry against an already-published or terminal
/// recovery receipt (F-44).
pub(crate) fn authorize_published_recovery_retry(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    backup_name: &riffdb_types::BackupNameV1,
    credential: &RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
    allow_backup_fallback: bool,
) -> Result<(), OfflineMaintenanceReceiptFailureV1> {
    if let Ok(Some((target_database_id, target_snapshot))) =
        storage.open_configured_target_authorization_snapshot()
    {
        authorize_staged_restore_borrowed(
            target_snapshot,
            target_database_id,
            credential,
            operation_id,
            input_hash,
            dependencies,
        )?;
        return Ok(());
    }
    if allow_backup_fallback
        && let Ok((backup_database_id, backup_snapshot)) =
            storage.open_backup_authorization_snapshot(backup_name)
    {
        authorize_staged_restore_borrowed(
            backup_snapshot,
            backup_database_id,
            credential,
            operation_id,
            input_hash,
            dependencies,
        )?;
        return Ok(());
    }
    Err(OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed)
}

/// Reauthenticates and authorizes one immutable restored-state pin. This owns
/// only semantic readers and cannot originate authoritative follower writes.
/// The caller must validate the candidate and its exact history before pinning,
/// then close every remaining engine handle before sealing or publication.
pub(crate) fn authorize_staged_restore(
    storage: riffdb_storage_redb::RedbOwnedSnapshot,
    staged_database_id: riffdb_types::DatabaseId,
    credential: RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptFailureV1> {
    authorize_staged_restore_borrowed(
        storage,
        staged_database_id,
        &credential,
        operation_id,
        input_hash,
        dependencies,
    )
}

pub(crate) fn authorize_staged_restore_borrowed(
    storage: riffdb_storage_redb::RedbOwnedSnapshot,
    staged_database_id: riffdb_types::DatabaseId,
    credential: &RetainedOpaqueCredential,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: riffdb_types::OfflineMaintenanceInputHash,
    dependencies: &MaintenanceDriverDependencies<'_>,
) -> Result<OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptFailureV1> {
    let authenticator = ServerCredentialAuthenticator::new(
        storage.clone(),
        Arc::clone(&dependencies.capability_keys),
        dependencies.clocks.authentication(),
        Arc::clone(&dependencies.authentication_telemetry),
    );
    let authentication = riffdb_auth::AuthenticationContext::new(
        staged_database_id,
        dependencies.environment.clone(),
        dependencies.grpc_audience.clone(),
    );
    let principal = authenticator
        .authenticate(credential.borrow(), &authentication)
        .map_err(|_| OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed)?;
    let policy_request =
        OfflineMaintenanceAuthorizationRequest::restore_backup(operation_id, input_hash);
    let policy = ServerCurrentPolicyPort::new(
        storage.clone(),
        dependencies.clocks.authorization(),
        staged_database_id,
        dependencies.environment.clone(),
        dependencies.trusted_audiences.clone(),
        Arc::clone(&dependencies.authorization_telemetry),
    );
    let proof = match policy
        .authorize_offline_maintenance(&principal, policy_request.clone())
        .map_err(|_| OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed)?
    {
        OfflineMaintenanceDecision::Allow(proof) => proof,
        OfflineMaintenanceDecision::Deny(_) => {
            return Err(OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed);
        }
    };
    if !valid_staged_authorization(
        &proof,
        &principal,
        staged_database_id,
        &dependencies.environment,
        &policy_request,
    ) {
        return Err(OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed);
    }
    let admission = OfflineMaintenanceAdmissionV1::new(
        proof.principal_id().clone(),
        proof.actor_kind(),
        proof.authorizing_capability_id(),
        proof.obligations().validated_approval().cloned(),
    );

    // These explicit drops make the publication boundary auditable: neither a
    // bearer, proof, principal, adapter, nor owned snapshot survives it.
    drop(proof);
    drop(principal);
    drop(policy);
    drop(authenticator);
    drop(storage);
    Ok(admission)
}

fn valid_staged_authorization(
    proof: &AuthorizedOfflineMaintenance,
    principal: &riffdb_auth::AuthenticatedPrincipal,
    database_id: riffdb_types::DatabaseId,
    environment: &Environment,
    request: &OfflineMaintenanceAuthorizationRequest,
) -> bool {
    let obligations = proof.obligations();
    proof.database_id() == database_id
        && proof.environment() == environment
        && proof.request() == request
        && proof.authorizing_capability_id() == principal.capability_id()
        && proof.authorizing_capability_revision() == principal.capability_revision()
        && proof.principal_id() == principal.principal_id()
        && proof.actor_kind() == principal.actor_kind()
        && obligations.effective_tenant_scope() == &TenantScope::Global
        && obligations.partition_constraint().is_none()
        && obligations.field_mask().is_none()
        && obligations.row_limit().is_none()
        && obligations.audit_class().is_none()
        && obligations.output_classification() == OutputClassification::AdministrativeRedactedData
}

fn reconcile_operation(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<RedbMaintenanceOperationEvidence, DriverFault> {
    let reconciliation = storage.reconcile().map_err(DriverFault::ArtifactStorage)?;
    reconciliation
        .operations()
        .iter()
        .copied()
        .find(|evidence| evidence.operation_id() == operation_id)
        .ok_or(DriverFault::ReceiptIntegrity)
}

fn read_required_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<OfflineMaintenanceReceiptV1, DriverFault> {
    storage
        .read_receipt(operation_id)
        .map_err(|_| DriverFault::ReceiptStorage)?
        .ok_or(DriverFault::ReceiptIntegrity)
}

fn update_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV1,
    update: impl FnOnce(&mut OfflineMaintenanceReceiptV1) -> Result<(), StorageValueError>,
) -> Result<(), DriverFault> {
    let mut candidate = receipt.clone();
    update(&mut candidate).map_err(|_| DriverFault::ReceiptValue)?;
    storage
        .replace_receipt(&candidate)
        .map_err(|_| DriverFault::ReceiptStorage)?;
    *receipt = candidate;
    Ok(())
}

fn advance_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV1,
    phase: OfflineMaintenanceReceiptPhaseV1,
) -> Result<(), DriverFault> {
    if receipt.current_phase() == phase {
        return Ok(());
    }
    update_receipt(storage, receipt, |candidate| {
        candidate.advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
    })
}

fn mark_lifecycle_validating(
    lifecycle: &MaintenanceLifecycle,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), DriverFault> {
    if lifecycle.claim_nonterminal_receipt(operation_id)
        != Ok(MaintenanceReceiptClaim::AlreadyActive)
    {
        return Err(DriverFault::Lifecycle);
    }
    match lifecycle.stage() {
        MaintenanceLifecycleStage::Offline => lifecycle
            .mark_validating(operation_id)
            .map_err(|_| DriverFault::Lifecycle),
        MaintenanceLifecycleStage::Validating => Ok(()),
        _ => Err(DriverFault::Lifecycle),
    }
}

fn fail_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: OfflineMaintenanceReceiptV1,
    failure: OfflineMaintenanceReceiptFailureV1,
) -> MaintenanceDriverFailure {
    let operation_id = receipt.operation_id();
    let failure = if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup {
        failure
    } else {
        outside_restore(failure)
    };
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed {
        return failure_from_terminal_or_conflict(receipt);
    }
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded {
        return MaintenanceDriverFailure::without_receipt(operation_id, failure);
    }

    let mut candidate = receipt;
    if candidate
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(failure))
        .is_err()
    {
        return MaintenanceDriverFailure::without_receipt(operation_id, failure);
    }
    match storage.replace_receipt(&candidate) {
        Ok(_) => MaintenanceDriverFailure {
            operation_id,
            failure,
            terminal_receipt: Some(Box::new(candidate)),
            archive_terminal_receipt: None,
        },
        Err(_) => MaintenanceDriverFailure::without_receipt(operation_id, failure),
    }
}

fn failure_from_terminal_or_conflict(
    receipt: OfflineMaintenanceReceiptV1,
) -> MaintenanceDriverFailure {
    let operation_id = receipt.operation_id();
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed {
        let failure = receipt
            .transitions()
            .last()
            .and_then(|transition| transition.failure())
            .unwrap_or(OfflineMaintenanceReceiptFailureV1::InternalFailure);
        MaintenanceDriverFailure {
            operation_id,
            failure,
            terminal_receipt: Some(Box::new(receipt)),
            archive_terminal_receipt: None,
        }
    } else {
        MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        )
    }
}

fn resolve_uncertain_receipt_creation(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    candidate: OfflineMaintenanceReceiptV1,
    failure: OfflineMaintenanceReceiptFailureV1,
) -> MaintenanceDriverFailure {
    match storage.read_receipt(candidate.operation_id()) {
        Ok(Some(existing)) if existing == candidate => fail_receipt(storage, existing, failure),
        _ => MaintenanceDriverFailure::without_receipt(candidate.operation_id(), failure),
    }
}

pub(crate) fn receipt_matches_restore_request(
    receipt: &OfflineMaintenanceReceiptV1,
    request: &RestoreOfflineBackupRequest,
) -> bool {
    receipt.operation_id() == request.operation_id()
        && receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
        && receipt.backup_name() == request.backup_name()
        && receipt.input_hash() == request.input_hash()
        && receipt.replacement_confirmation() == request.confirmation()
}

fn overwrite_policy(
    confirmation: OfflineMaintenanceReplacementConfirmation,
) -> OfflineRestoreOverwritePolicyV1 {
    match confirmation {
        OfflineMaintenanceReplacementConfirmation::NotProvided => {
            OfflineRestoreOverwritePolicyV1::RefuseNonEmpty
        }
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget => {
            OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive
        }
    }
}

fn production_backup_build_metadata() -> Result<BackupBuildMetadataV1, DriverFault> {
    contract_migration_backup_build_metadata().map_err(|_| DriverFault::ReceiptValue)
}

pub(crate) fn contract_migration_backup_build_metadata()
-> Result<BackupBuildMetadataV1, StorageValueError> {
    BackupBuildMetadataV1::new(
        env!("CARGO_PKG_VERSION"),
        option_env!("RIFFDB_GIT_REVISION").unwrap_or("development-unversioned"),
        "rustc-1.97.0",
        EXECUTABLE_IR_VERSION_V1,
        Vec::new(),
    )
}

/// Floor for the restore bump rule `max(target, staged) + 1`.
///
/// - Absent file or pre-fence key → 0.
/// - Readable value → that value.
/// - Present-but-unreadable (corrupt target, the common recovery case): never
///   abort. Fall back to (1) retained metadata from this process when provided,
///   then (2) the staged incarnation as the floor so restore still completes.
///   Case (2) cannot prove monotonicity against a destroyed high-water fence;
///   that is recorded for operators.
///
/// A receipt-recorded published incarnation is deliberately not a tier here.
/// Every caller inspects the receipt first and returns that value directly, so
/// this helper is only ever reached once the receipt is known to carry none.
fn target_history_incarnation_for_bump(
    path: &std::path::Path,
    retained_target_incarnation: Option<u64>,
    staged_incarnation: u64,
    metrics: Option<&riffdb_observability::MetricRegistry>,
) -> u64 {
    if !path.exists() {
        return 0;
    }
    match read_history_incarnation(path) {
        Ok(None) => 0,
        Ok(Some(incarnation)) => incarnation,
        Err(_) => {
            if let Some(retained) = retained_target_incarnation {
                return retained;
            }
            // Fresh non-resume restore over a corrupt target: use staged as floor.
            // max(staged, staged)+1 is applied by the caller.
            note_unproven_corrupt_target_bump(metrics);
            staged_incarnation
        }
    }
}

/// Process-local count of recovery bumps that could not prove monotonicity
/// against a corrupt target.
///
/// Operators can scrape this without a debugger; production also increments
/// [`riffdb_observability::MetricKey::UnprovenCorruptTargetHistoryBump`] when a
/// metrics registry is wired through the driver dependencies.
static UNPROVEN_CORRUPT_TARGET_BUMPS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn note_unproven_corrupt_target_bump(metrics: Option<&riffdb_observability::MetricRegistry>) {
    UNPROVEN_CORRUPT_TARGET_BUMPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if let Some(metrics) = metrics {
        metrics.increment(riffdb_observability::MetricKey::UnprovenCorruptTargetHistoryBump);
    }
}

/// Process-local count of unproven corrupt-target history bumps.
///
/// Production-visible operator signal: increments whenever a restore cannot
/// prove monotonicity against a present-but-unreadable target and falls back
/// to the staged floor alone. Host diagnostics and tests scrape this without a
/// debugger; the observability metric is the parallel scrape surface when a
/// registry is wired through driver dependencies.
#[cfg(test)]
#[must_use]
pub(crate) fn unproven_corrupt_target_bump_count() -> u64 {
    UNPROVEN_CORRUPT_TARGET_BUMPS.load(std::sync::atomic::Ordering::Relaxed)
}

/// The pre-fence repair stamp, recording a newly minted store instance
/// identity as every restore does (ADR-0398 decision 3). Its outcome is not
/// trusted: the caller re-reads the published incarnation as authority.
fn stamp_pre_fence(target_path: &std::path::Path, published: u64) {
    if let Ok(store_instance) = crate::identifiers::ProductionIdentifierSources::new()
        .database_ids()
        .next_store_instance_id()
    {
        let _ = riffdb_storage_redb::stamp_pre_fence_history_incarnation(
            target_path,
            published,
            store_instance,
        );
    }
}

/// Ensures the receipt carries `published_history_incarnation`.
///
/// Pre-fence receipts recompute with the same max(target, staged)+1 rule and
/// fallback order as the offline bump path. After C2 option (b) a stamped
/// target already holds the published value; re-read it as authority.
///
/// A receipt that already records a published incarnation returns immediately,
/// so the recomputation below never has a receipt value to prefer.
fn ensure_published_incarnation_on_receipt(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: &mut OfflineMaintenanceReceiptV1,
    staged_incarnation_hint: Option<u64>,
    retained_target_incarnation: Option<u64>,
    metrics: Option<&riffdb_observability::MetricRegistry>,
) -> Result<(), DriverFault> {
    if receipt.published_history_incarnation().is_some() {
        return Ok(());
    }
    if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup {
        return Ok(());
    }
    let target_path = storage.ordinary_ref().configured_database_file();
    if !target_path.exists() {
        return Err(DriverFault::ReceiptIntegrity);
    }
    let staged_floor = staged_incarnation_hint.unwrap_or(0);
    // A pre-fence receipt names no selection, so a catalog V3 target refuses the
    // repair stamp before any write rather than bind none (ADR-0326 decision 11).
    // The stamp result stays advisory: a refused or failed stamp leaves the
    // target below the recorded incarnation, and post-publication validation
    // then fails closed.
    let published = match read_history_incarnation(target_path) {
        // Option-(b) stamped target: receipt authority is the value already on disk.
        Ok(Some(incarnation)) => incarnation,
        Ok(None) => {
            // Pre-fence / unstamped publish: recompute max(target=0, staged)+1.
            let published = target_history_incarnation_for_bump(
                target_path,
                retained_target_incarnation,
                staged_floor,
                metrics,
            )
            .max(staged_floor)
            .saturating_add(1)
            .max(1);
            stamp_pre_fence(target_path, published);
            published
        }
        Err(_) => {
            // Unreadable after publish: prefer the retained floor, then staged.
            let target_floor = target_history_incarnation_for_bump(
                target_path,
                retained_target_incarnation,
                staged_floor,
                metrics,
            );
            let published = target_floor.max(staged_floor).saturating_add(1).max(1);
            stamp_pre_fence(target_path, published);
            published
        }
    };
    update_receipt(storage, receipt, |candidate| {
        candidate.record_published_incarnation(published)
    })
}

/// ADR-0404: only a restore, archive replay or archive extension records an
/// unsupported-format refusal. Any other operation that meets one keeps the
/// class such a refusal always had.
pub(crate) const fn outside_restore(
    failure: OfflineMaintenanceReceiptFailureV1,
) -> OfflineMaintenanceReceiptFailureV1 {
    match failure {
        OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. } => {
            OfflineMaintenanceReceiptFailureV1::ArtifactInvalid
        }
        failure => failure,
    }
}

fn artifact_storage_failure(error: &StorageError) -> OfflineMaintenanceReceiptFailureV1 {
    // ADR-0404: a backup or archive refused from its decoded identity of
    // another release records that refusal, both identities and its remedy;
    // a refusal without a decoded identity keeps its existing class.
    if let Some(refusal) = error.format_refusal() {
        return OfflineMaintenanceReceiptFailureV1::unsupported_format(refusal);
    }
    match error.kind() {
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::LimitExceeded => OfflineMaintenanceReceiptFailureV1::ArtifactInvalid,
        StorageErrorKind::Unavailable => OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
        StorageErrorKind::CommitStatusUnknown => {
            OfflineMaintenanceReceiptFailureV1::StorageUnavailable
        }
        StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => OfflineMaintenanceReceiptFailureV1::InternalFailure,
    }
}

struct PreparedStagedRestore {
    sealed: RedbSealedStagedRestore,
    admission: OfflineMaintenanceAdmissionV1,
}

impl fmt::Debug for PreparedStagedRestore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PreparedStagedRestore([REDACTED])")
    }
}

enum DriverFault {
    ArtifactUnavailable,
    ArtifactInvalid,
    ArtifactStorage(StorageError),
    PublicationUncertain,
    StagedAuthorization,
    Validation,
    ValidationIdentity,
    ReceiptStorage,
    ReceiptValue,
    ReceiptIntegrity,
    Lifecycle,
    ScrubUnavailable,
}

impl DriverFault {
    fn receipt_failure(&self) -> OfflineMaintenanceReceiptFailureV1 {
        match self {
            Self::ArtifactUnavailable => OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
            Self::ArtifactInvalid => OfflineMaintenanceReceiptFailureV1::ArtifactInvalid,
            Self::ArtifactStorage(error) => artifact_storage_failure(error),
            Self::PublicationUncertain | Self::ScrubUnavailable => {
                OfflineMaintenanceReceiptFailureV1::StorageUnavailable
            }
            Self::StagedAuthorization => {
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed
            }
            Self::Validation | Self::ValidationIdentity => {
                OfflineMaintenanceReceiptFailureV1::ValidationFailed
            }
            Self::ReceiptStorage => OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
            Self::ReceiptValue | Self::ReceiptIntegrity | Self::Lifecycle => {
                OfflineMaintenanceReceiptFailureV1::InternalFailure
            }
        }
    }
}

impl fmt::Debug for DriverFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ArtifactUnavailable => "DriverFault::ArtifactUnavailable",
            Self::ArtifactInvalid => "DriverFault::ArtifactInvalid",
            Self::ArtifactStorage(_) => "DriverFault::ArtifactStorage([REDACTED])",
            Self::PublicationUncertain => "DriverFault::PublicationUncertain",
            Self::StagedAuthorization => "DriverFault::StagedAuthorization",
            Self::Validation => "DriverFault::Validation([REDACTED])",
            Self::ValidationIdentity => "DriverFault::ValidationIdentity",
            Self::ReceiptStorage => "DriverFault::ReceiptStorage([REDACTED])",
            Self::ReceiptValue => "DriverFault::ReceiptValue([REDACTED])",
            Self::ReceiptIntegrity => "DriverFault::ReceiptIntegrity",
            Self::Lifecycle => "DriverFault::Lifecycle",
            Self::ScrubUnavailable => "DriverFault::ScrubUnavailable",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: AFC-016
    #[test]
    fn an_unauthorized_format_refusal_is_logged_once_per_pair_in_a_bounded_set() {
        let mut logged = std::collections::BTreeSet::new();
        let key = |name: &str, writer: u32| (name.to_owned(), [3, 1, 2, writer]);
        assert!(first_logged(&mut logged, key("newer", 4)));
        assert!(!first_logged(&mut logged, key("newer", 4)));
        // Another identity pair for the same name is its own record.
        assert!(first_logged(&mut logged, key("newer", 5)));
        for index in logged.len()..MAX_LOGGED_FORMAT_REFUSALS {
            assert!(first_logged(&mut logged, key(&format!("b{index}"), 4)));
        }
        assert_eq!(logged.len(), MAX_LOGGED_FORMAT_REFUSALS);
        assert!(!first_logged(&mut logged, key("another", 4)));
        assert_eq!(logged.len(), MAX_LOGGED_FORMAT_REFUSALS);
    }

    // req: AFC-016
    #[test]
    fn a_masked_archive_recovery_fault_is_logged_once_per_class_in_a_bounded_set() {
        use OfflineMaintenanceReceiptFailureV1 as F;
        assert_eq!(
            masked_fault_class(F::ArtifactUnavailable),
            "artifact_unavailable"
        );
        assert_eq!(masked_fault_class(F::ArtifactInvalid), "artifact_invalid");
        assert_eq!(
            masked_fault_class(F::StorageUnavailable),
            "storage_unavailable"
        );
        assert_eq!(masked_fault_class(F::ValidationFailed), "validation_failed");
        assert_eq!(masked_fault_class(F::InternalFailure), "internal_failure");
        let mut logged = std::collections::BTreeSet::<LoggedMaskedFault>::new();
        let daily = |fault| (Some("daily".to_owned()), fault);
        // Any number of names no binding configures share one bucket.
        assert!(first_logged(&mut logged, (None, "artifact_unavailable")));
        for _ in 0..(2 * MAX_LOGGED_FORMAT_REFUSALS) {
            assert!(!first_logged(&mut logged, (None, "artifact_unavailable")));
        }
        assert_eq!(logged.len(), 1);
        // A configured archive's fault is still its own record.
        assert!(first_logged(&mut logged, daily("artifact_invalid")));
        assert!(!first_logged(&mut logged, daily("artifact_invalid")));
        assert!(first_logged(&mut logged, daily("artifact_unavailable")));
    }

    #[test]
    fn replacement_confirmation_maps_only_to_the_two_backend_policies() {
        assert_eq!(
            overwrite_policy(OfflineMaintenanceReplacementConfirmation::NotProvided),
            OfflineRestoreOverwritePolicyV1::RefuseNonEmpty
        );
        assert_eq!(
            overwrite_policy(OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget),
            OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive
        );
    }

    #[test]
    fn production_backup_metadata_matches_the_release_build_identity() {
        let metadata = production_backup_build_metadata().expect("checked production metadata");
        assert_eq!(metadata.semantic_version(), env!("CARGO_PKG_VERSION"));
        assert_eq!(
            metadata.git_revision(),
            option_env!("RIFFDB_GIT_REVISION").unwrap_or("development-unversioned")
        );
        assert_eq!(metadata.rust_version(), "rustc-1.97.0");
        assert_eq!(metadata.executable_ir_version(), EXECUTABLE_IR_VERSION_V1);
        assert!(metadata.enabled_features().is_empty());
    }

    #[test]
    fn private_debug_shapes_never_expose_credentials_or_paths() {
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [7; 10])
                .expect("valid operation ID");
        let failure = MaintenanceDriverFailure::without_receipt(
            operation_id,
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        );
        let credential =
            RetainedOpaqueCredential::new(b"secret-presentation").expect("bounded credential");
        let request = MaintenanceDriverRequest::restore_backup(operation_id, credential);

        assert!(!format!("{failure:?}").contains("secret"));
        assert_eq!(
            format!("{request:?}"),
            "MaintenanceDriverRequest::RestoreBackup([REDACTED])"
        );
    }

    #[test]
    fn target_bump_absent_readable_and_unreadable_fallback_order() {
        let scope = tempfile::TempDir::with_prefix("riffdb-driver-bump-").expect("root");
        let root = scope.path();
        let absent = root.join("missing.redb");
        assert_eq!(
            target_history_incarnation_for_bump(&absent, None, 7, None),
            0
        );

        let readable = root.join("readable.redb");
        let mut store = riffdb_storage_redb::RedbStore::open(&readable).expect("open");
        let database_id =
            riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [0xab; 10]).expect("id");
        store.initialize_database(database_id).expect("initialize");
        drop(store);
        riffdb_storage_redb::stamp_history_incarnation(
            &readable,
            4,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .expect("stamp");
        assert_eq!(
            target_history_incarnation_for_bump(&readable, None, 1, None),
            4
        );

        let corrupt = root.join("corrupt.redb");
        std::fs::write(&corrupt, b"not-a-redb").expect("corrupt");
        // Retained metadata wins over the staged floor.
        assert_eq!(
            target_history_incarnation_for_bump(&corrupt, Some(50), 7, None),
            50
        );
        // Staged floor last; does not abort. Production-visible counter advances.
        let before = unproven_corrupt_target_bump_count();
        let metrics = riffdb_observability::MetricRegistry::new();
        assert_eq!(
            target_history_incarnation_for_bump(&corrupt, None, 7, Some(&metrics)),
            7
        );
        assert!(unproven_corrupt_target_bump_count() > before);
        assert!(
            metrics.value(riffdb_observability::MetricKey::UnprovenCorruptTargetHistoryBump) >= 1
        );
    }

    #[test]
    fn ensure_published_no_op_when_receipt_already_records_incarnation() {
        use riffdb_storage_api::{
            OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptPersistencePort,
            OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptTransitionV1,
            OfflineMaintenanceReceiptV1,
        };
        use riffdb_types::{
            ActorId, ActorKind, ApprovalId, BackupNameV1, CapabilityId, DatabaseId,
            OfflineMaintenanceOperationId, OfflineMaintenanceOperationKind,
            OfflineMaintenanceReplacementConfirmation, offline_maintenance_input_hash,
        };

        let scope = tempfile::TempDir::with_prefix("riffdb-ensure-noop-").expect("root");
        let database = scope.path().join("database.redb");
        let backup_root = scope.path().join("backups");
        let mut store = riffdb_storage_redb::RedbStore::open(&database).expect("open");
        let database_id = DatabaseId::from_unix_milliseconds_and_random(2, [0x22; 10]).expect("id");
        store.initialize_database(database_id).expect("init");
        drop(store);
        riffdb_storage_redb::stamp_history_incarnation(
            &database,
            5,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .expect("stamp");

        let (mut storage, _) =
            riffdb_storage_redb::RedbMaintenanceStorage::open(&database, &backup_root)
                .expect("maintenance");
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [0x61; 10])
                .expect("op");
        let backup_name = BackupNameV1::new("ensure-noop").expect("name");
        let confirmation = OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget;
        let admission = OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").expect("actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(3, [0x33; 10]).expect("cap"),
            Some(ApprovalId::new("approval").expect("approval")),
        );
        let mut receipt = OfflineMaintenanceReceiptV1::accepted(
            operation_id,
            OfflineMaintenanceOperationKind::RestoreBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::RestoreBackup,
                &backup_name,
                confirmation,
            ),
            confirmation,
            admission,
        )
        .expect("receipt");
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
        ] {
            // ArtifactPublished requires staged + manifest evidence; use Offline only.
            if phase == OfflineMaintenanceReceiptPhaseV1::ArtifactPublished {
                break;
            }
            receipt
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .expect("advance");
        }
        receipt
            .record_published_incarnation(6)
            .expect("record published");
        storage.create_or_read_receipt(&receipt).expect("persist");
        // Resume with receipt present: ensure is a pure no-op.
        ensure_published_incarnation_on_receipt(&mut storage, &mut receipt, None, Some(50), None)
            .expect("ensure");
        assert_eq!(receipt.published_history_incarnation(), Some(6));
    }

    #[test]
    fn ensure_pre_fence_receipt_recomputation_uses_staged_and_retained_floors() {
        use riffdb_storage_api::{
            OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptPersistencePort,
            OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptTransitionV1,
            OfflineMaintenanceReceiptV1,
        };
        use riffdb_types::{
            ActorId, ActorKind, ApprovalId, BackupNameV1, CapabilityId, DatabaseId,
            OfflineMaintenanceOperationId, OfflineMaintenanceOperationKind,
            OfflineMaintenanceReplacementConfirmation, offline_maintenance_input_hash,
        };

        let scope = tempfile::TempDir::with_prefix("riffdb-ensure-recompute-").expect("root");
        let database = scope.path().join("database.redb");
        let backup_root = scope.path().join("backups");
        let mut store = riffdb_storage_redb::RedbStore::open(&database).expect("open");
        let database_id = DatabaseId::from_unix_milliseconds_and_random(2, [0x23; 10]).expect("id");
        store.initialize_database(database_id).expect("init");
        drop(store);
        // Pre-fence-shaped target: key absent so ensure recomputes.
        assert_eq!(
            riffdb_storage_redb::read_history_incarnation(&database).expect("read"),
            Some(1),
            "fresh DB has initial incarnation from migrate; stamp-clear via rewrite not needed"
        );
        // Overwrite META to simulate pre-fence absence is not public; instead
        // corrupt target so floor path uses staged+retained.
        std::fs::write(&database, b"not-a-redb").expect("corrupt");

        let (mut storage, _) =
            riffdb_storage_redb::RedbMaintenanceStorage::open(&database, &backup_root)
                .expect("maintenance");
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [0x62; 10])
                .expect("op");
        let backup_name = BackupNameV1::new("ensure-recompute").expect("name");
        let confirmation = OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget;
        let admission = OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").expect("actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(3, [0x34; 10]).expect("cap"),
            Some(ApprovalId::new("approval").expect("approval")),
        );
        let mut receipt = OfflineMaintenanceReceiptV1::accepted(
            operation_id,
            OfflineMaintenanceOperationKind::RestoreBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::RestoreBackup,
                &backup_name,
                confirmation,
            ),
            confirmation,
            admission,
        )
        .expect("receipt");
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            receipt
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .expect("advance");
        }
        storage
            .create_or_read_receipt(&receipt)
            .expect("persist pre-fence receipt without published field");
        assert!(receipt.published_history_incarnation().is_none());

        // staged_hint=7, retained=None → max(7,7)+1 = 8 (not 1).
        ensure_published_incarnation_on_receipt(&mut storage, &mut receipt, Some(7), None, None)
            .expect("ensure recompute");
        assert_eq!(
            receipt.published_history_incarnation(),
            Some(8),
            "pre-fence receipt + staged-7 must recompute 8, not 1"
        );
    }

    /// One real, sealed, pre-fence restore ready for the driver.
    ///
    /// Everything the bump rule reads is produced by production code: the named
    /// backup and its stage are copied by `RedbMaintenanceStorage`, the staged
    /// incarnation is whatever the source database carried, and the restore
    /// receipt is persisted without `published_history_incarnation` (the
    /// pre-fence shape). Only staged authentication and authorization are
    /// skipped, because they own no part of the incarnation decision.
    struct StagedRestoreFixture {
        /// Whole-directory scope owning every fixture artifact; removed on
        /// drop — pass, fail, or panic.
        root: tempfile::TempDir,
        database: std::path::PathBuf,
        storage: RedbMaintenanceStorage,
        lifecycle: MaintenanceLifecycle,
        receipt: OfflineMaintenanceReceiptV1,
        prepared: PreparedStagedRestore,
    }

    pub(super) fn fixture_admission(seed: u8) -> OfflineMaintenanceAdmissionV1 {
        use riffdb_types::{ActorId, ActorKind, ApprovalId, CapabilityId};

        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator-1").expect("actor ID"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(3, [seed; 10]).expect("capability ID"),
            Some(ApprovalId::new("approval-1").expect("approval ID")),
        )
    }

    pub(super) fn fixture_startup_inputs() -> StartupValidationInputs {
        use riffdb_storage_api::{
            ReadableCapabilityDigestInventory, ReadableDigestKey,
            ReadableIdempotencyDigestInventory,
        };
        use riffdb_types::{DigestKeyId, Timestamp};

        let digest = ReadableDigestKey::v1(DigestKeyId::new(7).expect("digest key ID"));
        StartupValidationInputs::new(
            Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
            ReadableCapabilityDigestInventory::new(vec![digest]).expect("capability inventory"),
            ReadableIdempotencyDigestInventory::new(vec![digest]).expect("idempotency inventory"),
        )
    }

    pub(super) fn fixture_dependencies<'a>(
        clocks: &'a ProductionWallClocks,
        recovery: &'a MaintenanceRecoveryController,
        retained_target_history_incarnation: Option<u64>,
    ) -> MaintenanceDriverDependencies<'a> {
        let audience = Audience::new("maintenance-driver-test").expect("audience");
        let capability_keys = CapabilityDigestKeyProvider::parse_document(
            b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
        )
        .expect("capability digest keys");
        MaintenanceDriverDependencies::new(
            fixture_startup_inputs(),
            crate::identifiers::ProductionIdentifierSources::new().database_ids(),
            RedbCommitProfile::Standard,
            Arc::new(capability_keys),
            Environment::new("maintenance-driver-test").expect("environment"),
            audience.clone(),
            TrustedAudienceCatalog::new(vec![audience]).expect("trusted audiences"),
            clocks,
            Arc::new(riffdb_auth::NoopAuthenticationTelemetry),
            Arc::new(riffdb_policy::NoopAuthorizationTelemetry),
            recovery,
            retained_target_history_incarnation,
            None,
        )
    }

    #[cfg(unix)]
    mod native_driver_tests {
        include!("maintenance_native_driver_tests.rs");
    }

    fn staged_restore_fixture(
        label: &str,
        seed: u8,
        source_incarnation: u64,
    ) -> StagedRestoreFixture {
        staged_restore_fixture_with_mode(label, seed, source_incarnation, false, None)
    }

    fn staged_restore_fixture_with_mode(
        label: &str,
        seed: u8,
        source_incarnation: u64,
        empty_recovery: bool,
        controller: Option<riffdb_storage_redb::RedbMaintenanceTestController>,
    ) -> StagedRestoreFixture {
        use riffdb_types::{BackupNameV1, DatabaseId, offline_maintenance_input_hash};

        let root = tempfile::Builder::new()
            .prefix(&format!("riffdb-driver-restore-{label}-"))
            .tempdir()
            .expect("root");
        let database = root.path().join("database.redb");
        let backup_root = root.path().join("backups");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(2, [seed; 10]).expect("database ID");
        let mut store = riffdb_storage_redb::RedbStore::open(&database).expect("open source");
        store
            .initialize_database(database_id)
            .expect("initialize source");
        drop(store);
        // The source is already several destructive restores deep; the backup and
        // its stage inherit that fence through the production copy paths.
        riffdb_storage_redb::stamp_history_incarnation(
            &database,
            source_incarnation,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .expect("stamp source incarnation");

        let (mut storage, _) = match controller {
            Some(controller) => RedbMaintenanceStorage::open_with_test_controller(
                &database,
                &backup_root,
                controller,
            ),
            None => RedbMaintenanceStorage::open(&database, &backup_root),
        }
        .expect("open maintenance storage");
        let backup_name = BackupNameV1::new("driver-restore-fixture").expect("backup name");

        let create_confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
        let mut create = OfflineMaintenanceReceiptV1::accepted(
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [seed; 10])
                .expect("create operation ID"),
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::CreateBackup,
                &backup_name,
                create_confirmation,
            ),
            create_confirmation,
            fixture_admission(seed),
        )
        .expect("create receipt");
        create
            .record_source_database_id(database_id)
            .expect("create source identity");
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            create
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .expect("advance create");
        }
        storage
            .create_or_read_receipt(&create)
            .expect("persist create receipt");
        let (_manifest, manifest_identity) = storage
            .create_named_backup(
                create.operation_id(),
                create.backup_name(),
                &production_backup_build_metadata().expect("build metadata"),
            )
            .expect("create named backup");
        create
            .record_manifest_identity(manifest_identity)
            .expect("create manifest identity");
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            OfflineMaintenanceReceiptPhaseV1::Validating,
            OfflineMaintenanceReceiptPhaseV1::Succeeded,
        ] {
            create
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .expect("advance create");
        }
        storage
            .replace_receipt(&create)
            .expect("persist create completion");

        let restore_confirmation = if empty_recovery {
            OfflineMaintenanceReplacementConfirmation::NotProvided
        } else {
            OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
        };
        let mut receipt = OfflineMaintenanceReceiptV1::accepted(
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(
                2,
                [seed.wrapping_add(1); 10],
            )
            .expect("restore operation ID"),
            OfflineMaintenanceOperationKind::RestoreBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::RestoreBackup,
                &backup_name,
                restore_confirmation,
            ),
            restore_confirmation,
            fixture_admission(seed),
        )
        .expect("restore receipt");
        if !empty_recovery {
            receipt
                .record_source_database_id(database_id)
                .expect("restore source identity");
        }
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            receipt
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .expect("advance restore");
        }
        storage
            .create_or_read_receipt(&receipt)
            .expect("persist pre-fence restore receipt");
        assert!(
            receipt.published_history_incarnation().is_none(),
            "fixture must present the pre-fence receipt shape"
        );

        let stage = storage
            .stage_restore(
                receipt.operation_id(),
                receipt.backup_name(),
                fixture_startup_inputs(),
            )
            .expect("stage restore");
        let staged_database_id = stage.manifest_identity().database_id();
        let sealed = stage
            .seal_after_validation(staged_database_id)
            .expect("seal staged restore");
        assert_eq!(sealed.staged_history_incarnation(), source_incarnation);

        let lifecycle = MaintenanceLifecycle::ready();
        lifecycle
            .begin(receipt.operation_id())
            .expect("claim receipt");
        lifecycle
            .mark_offline(receipt.operation_id())
            .expect("quiesce offline");

        StagedRestoreFixture {
            root,
            database,
            storage,
            lifecycle,
            receipt,
            prepared: PreparedStagedRestore {
                sealed,
                admission: fixture_admission(seed),
            },
        }
    }

    #[test]
    fn run_restore_over_an_absent_target_publishes_staged_seven_as_eight() {
        let StagedRestoreFixture {
            root: _root,
            database,
            mut storage,
            lifecycle,
            mut receipt,
            prepared,
        } = staged_restore_fixture("absent-target", 0x71, 7);
        assert_eq!(prepared.sealed.staged_history_incarnation(), 7);
        // The configured target is gone, so no fence can be read from it.
        std::fs::remove_file(&database).expect("remove target");

        let clocks = ProductionWallClocks::new();
        let recovery = MaintenanceRecoveryController::disabled();
        let dependencies = fixture_dependencies(&clocks, &recovery, None);
        let startup = run_restore(
            &mut storage,
            &lifecycle,
            &dependencies,
            &mut receipt,
            None,
            Some(prepared),
        )
        .expect("restore completes over an absent target");

        assert_eq!(startup.retained_metadata().history_incarnation(), 8);
        drop(startup);
        assert_eq!(
            riffdb_storage_redb::read_history_incarnation(&database).expect("read published META"),
            Some(8),
            "pre-fence receipt + staged-7 over an absent target must publish 8, not 1"
        );
        assert_eq!(receipt.published_history_incarnation(), Some(8));
        assert_eq!(
            receipt.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::Succeeded
        );
    }

    #[test]
    fn run_restore_over_an_unreadable_target_prefers_retained_metadata_evidence() {
        let StagedRestoreFixture {
            root: _root,
            database,
            mut storage,
            lifecycle,
            mut receipt,
            prepared,
        } = staged_restore_fixture("retained-evidence", 0x81, 7);
        assert_eq!(prepared.sealed.staged_history_incarnation(), 7);
        // Present but unreadable: the only surviving fence is the value this
        // process retained from its own successful open of the target.
        std::fs::write(&database, b"not-a-redb").expect("corrupt target");

        let clocks = ProductionWallClocks::new();
        let recovery = MaintenanceRecoveryController::disabled();
        let dependencies = fixture_dependencies(&clocks, &recovery, Some(12));
        let startup = run_restore(
            &mut storage,
            &lifecycle,
            &dependencies,
            &mut receipt,
            None,
            Some(prepared),
        )
        .expect("restore completes over an unreadable target");

        assert_eq!(startup.retained_metadata().history_incarnation(), 13);
        drop(startup);
        assert_eq!(
            riffdb_storage_redb::read_history_incarnation(&database).expect("read published META"),
            Some(13),
            "retained-metadata evidence 12 must outrank the staged floor 7"
        );
        assert_eq!(receipt.published_history_incarnation(), Some(13));
        assert_eq!(
            receipt.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::Succeeded
        );
    }

    // req: REC-001, REC-006, END-001
    // req: REC-001, REC-006, END-001
    #[test]
    fn owned_staged_authorization_join_refuses_different_validation_inputs() {
        let StagedRestoreFixture {
            root,
            database,
            storage,
            receipt,
            prepared,
            lifecycle: _lifecycle,
        } = staged_restore_fixture("owned-input-join", 0xcb, 1);
        drop(prepared);
        let backup_primary = root
            .path()
            .join("backups")
            .join("driver-restore-fixture")
            .join("database.redb");
        let backup_before = std::fs::read(&backup_primary).unwrap();
        let target_before = std::fs::read(&database).unwrap();
        let inputs = fixture_startup_inputs();
        let mut stage = storage
            .stage_restore(
                receipt.operation_id(),
                receipt.backup_name(),
                inputs.clone(),
            )
            .unwrap();
        let evidence = stage.take_owned_authorization_evidence().unwrap();
        let different = riffdb_storage_api::StartupValidationInputs::new(
            riffdb_types::Timestamp::new(
                inputs
                    .authorization_time()
                    .seconds()
                    .checked_add(1)
                    .unwrap(),
                0,
            )
            .unwrap(),
            inputs.capability_digests().clone(),
            inputs.idempotency_digests().clone(),
        );
        let joined = crate::startup::complete_owned_staged_authorization_join(evidence, &different);
        assert!(matches!(
            joined,
            Err(crate::startup::RedbStartupError::Integrity(
                crate::startup::StartupIntegrityFailure::PrivateRestoreInputMismatch
            ))
        ));
        stage.discard().unwrap();
        assert_eq!(std::fs::read(&backup_primary).unwrap(), backup_before);
        assert_eq!(std::fs::read(&database).unwrap(), target_before);
    }

    // req: REC-001, REC-006, END-001
    #[test]
    fn legacy_staged_startup_refuses_engine_repair_before_bearer_authentication() {
        let StagedRestoreFixture {
            root,
            database,
            storage,
            receipt,
            prepared,
            lifecycle: _lifecycle,
        } = staged_restore_fixture("legacy-auth-repair-control", 0xc3, 1);
        drop(prepared);
        let backup_primary = root
            .path()
            .join("backups")
            .join("driver-restore-fixture")
            .join("database.redb");
        let backup_before = std::fs::read(&backup_primary).unwrap();
        let target_before = std::fs::read(&database).unwrap();
        let stage = storage
            .stage_recovery_restore_candidate(
                receipt.operation_id(),
                receipt.backup_name(),
                fixture_startup_inputs(),
            )
            .unwrap();
        let mut primary = std::fs::read(stage.staged_database_file()).unwrap();
        assert!(primary.len() <= 64 * 1024 * 1024);
        assert_eq!(
            &primary[..9],
            &[b'r', b'e', b'd', b'b', 26, 10, 169, 13, 10]
        );
        assert_eq!(
            primary[9] & 2,
            0,
            "original closed-stage repair control must start clean"
        );
        primary[9] = (primary[9] | 2) & !4;
        std::fs::write(stage.staged_database_file(), &primary).unwrap();
        let clocks = ProductionWallClocks::new();
        let recovery = MaintenanceRecoveryController::disabled();
        let dependencies = fixture_dependencies(&clocks, &recovery, None);
        let result = crate::startup::open_staged_redb_startup_with_commit_profile(
            &stage,
            dependencies.startup_inputs.clone(),
            &dependencies.database_ids,
            dependencies.application_commit_profile,
        );
        assert!(
            matches!(result, Err(crate::startup::RedbStartupError::Storage(ref error))
            if error.kind() == StorageErrorKind::CorruptData),
            "the original closed-stage startup must still refuse native repair before any bearer check"
        );
        assert_eq!(
            std::fs::read(stage.staged_database_file()).unwrap(),
            primary
        );
        assert_eq!(std::fs::read(&backup_primary).unwrap(), backup_before);
        assert_eq!(std::fs::read(&database).unwrap(), target_before);
    }

    // req: REC-001, REC-006, END-001
    #[test]
    fn staged_driver_refuses_changed_validated_bytes_before_bearer_authentication() {
        for (changed, seed) in [(false, 0xc1), (true, 0xc2)] {
            let StagedRestoreFixture {
                root,
                database,
                storage,
                receipt,
                prepared,
                lifecycle: _lifecycle,
            } = staged_restore_fixture("auth-repair-boundary", seed, 1);
            drop(prepared);
            let backup_primary = root
                .path()
                .join("backups")
                .join("driver-restore-fixture")
                .join("database.redb");
            let backup_before = std::fs::read(&backup_primary).expect("backup primary");
            let target_before = std::fs::read(&database).expect("configured target");
            assert!(backup_before.len() <= 64 * 1024 * 1024);
            assert!(target_before.len() <= 64 * 1024 * 1024);
            let stage = storage
                .stage_restore(
                    receipt.operation_id(),
                    receipt.backup_name(),
                    fixture_startup_inputs(),
                )
                .expect("completely validated private stage");
            if changed {
                let path = stage.staged_database_file();
                let mut primary = std::fs::read(path).expect("staged primary");
                assert_eq!(
                    &primary[..9],
                    &[b'r', b'e', b'd', b'b', 26, 10, 169, 13, 10]
                );
                // The validated engine stays open. Change its retained inode
                // without assuming its live header represents a closed file.
                primary[0] ^= 1;
                std::fs::write(path, primary).expect("change already validated private bytes");
            }
            let clocks = ProductionWallClocks::new();
            let recovery = MaintenanceRecoveryController::disabled();
            let dependencies = fixture_dependencies(&clocks, &recovery, None);
            let result = validate_and_authorize_stage(
                stage,
                RetainedOpaqueCredential::new(b"deliberately-invalid-staged-credential")
                    .expect("bounded invalid credential"),
                receipt.operation_id(),
                receipt.input_hash(),
                &dependencies,
            );
            assert_eq!(
                std::fs::read(&backup_primary).expect("unchanged backup"),
                backup_before
            );
            assert_eq!(
                std::fs::read(&database).expect("unchanged target"),
                target_before
            );
            eprintln!("staged_driver_owned_proof_boundary changed={changed} result={result:?}");
            if changed {
                assert!(
                    matches!(result, Err(DriverFault::Validation))
                        || matches!(result, Err(DriverFault::ArtifactStorage(ref e))
                            if e.kind() == StorageErrorKind::CorruptData),
                    "changed validated bytes must be refused before bearer authentication",
                );
            } else {
                assert!(
                    matches!(result, Err(DriverFault::StagedAuthorization)),
                    "healthy stage must reach the fresh invalid-bearer check"
                );
            }
        }
    }

    // req: REC-004, REC-008, REP-007, STO-032
    #[test]
    fn online_snapshot_backup_creates_verifiable_artifact_under_live_writes() {
        use riffdb_storage_api::OfflineMaintenanceReceiptPersistencePort;
        use riffdb_types::{BackupNameV1, DatabaseId, offline_maintenance_input_hash};

        let root = tempfile::Builder::new()
            .prefix("riffdb-online-snapshot-backup-")
            .tempdir()
            .expect("tempdir");
        let database = root.path().join("database.redb");
        let backup_root = root.path().join("backups");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(2, [0x91; 10]).expect("database ID");
        let mut store = riffdb_storage_redb::RedbStore::open(&database).expect("open live store");
        store
            .initialize_database(database_id)
            .expect("initialize live store");
        drop(store);
        let clocks = ProductionWallClocks::new();
        let recovery = MaintenanceRecoveryController::disabled();
        let dependencies = fixture_dependencies(&clocks, &recovery, None);
        let startup = crate::startup::open_redb_startup(
            &database,
            dependencies.startup_inputs.clone(),
            &dependencies.database_ids,
        )
        .expect("open live startup");
        let (.., operational_ports) = startup.into_parts();
        let shared_ports = operational_ports.shared_ports();

        let (storage, _) = RedbMaintenanceStorage::open(&database, &backup_root)
            .expect("open maintenance storage");
        let shared_storage =
            crate::maintenance_adapter::SharedMaintenanceStorage::from_storage(storage);
        let backup_name = BackupNameV1::new("online-snapshot-fixture").expect("backup name");
        let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [0x92; 10])
                .expect("operation ID");
        let mut receipt = OfflineMaintenanceReceiptV1::accepted(
            operation_id,
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::CreateBackup,
                &backup_name,
                confirmation,
            ),
            confirmation,
            fixture_admission(0x92),
        )
        .expect("accepted receipt");
        receipt
            .record_source_database_id(database_id)
            .expect("record source database ID");
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                OfflineMaintenanceReceiptPhaseV1::Draining,
            ))
            .expect("advance to draining");
        shared_storage
            .write()
            .expect("write slot")
            .ordinary_mut()
            .expect("ordinary mut")
            .create_or_read_receipt(&receipt)
            .expect("persist draining receipt");

        let lifecycle = MaintenanceLifecycle::ready();
        lifecycle.set_online_execution_enabled(true);
        lifecycle.begin(operation_id).expect("begin online backup");
        assert!(
            lifecycle.ordinary_admission_available(),
            "online backup creation must keep ordinary read/write admission open"
        );
        assert!(
            !lifecycle.maintenance_start_available(),
            "concurrent maintenance operations must remain excluded while online backup runs"
        );

        run_online_create_backup(&shared_storage, &shared_ports, &lifecycle, operation_id)
            .expect("online snapshot backup succeeds while live store remains open");
        assert!(
            lifecycle.ordinary_admission_available(),
            "ordinary admission remains open after online backup completes"
        );
        assert!(
            lifecycle.maintenance_start_available(),
            "maintenance start gate reopens after online backup completes"
        );

        let mut slot = shared_storage.write().expect("write slot");
        let mut access = slot.ordinary_mut().expect("ordinary mut");
        let completed = access
            .read_receipt(operation_id)
            .expect("read receipt")
            .expect("completed receipt");
        assert_eq!(
            completed.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::Succeeded
        );
        assert!(completed.manifest_identity().is_some());

        let restore_operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(2, [0x93; 10])
                .expect("restore operation ID");
        let stage = access
            .ordinary_ref()
            .stage_recovery_restore_candidate(
                restore_operation_id,
                &backup_name,
                fixture_startup_inputs(),
            )
            .expect("stage and verify online snapshot backup artifact");
        assert_eq!(stage.manifest_identity().database_id(), database_id);
        stage.discard().expect("discard verified stage");
        drop(operational_ports);
    }

    // req: REC-004, REC-007, REC-008
    #[test]
    fn online_storage_scrub_completes_under_concurrent_writes_without_mutating_live_files() {
        use riffdb_storage_api::OfflineMaintenanceReceiptV4;
        use riffdb_types::DatabaseId;

        let root = tempfile::Builder::new()
            .prefix("riffdb-online-storage-scrub-")
            .tempdir()
            .expect("tempdir");
        let database = root.path().join("database.redb");
        let backup_root = root.path().join("backups");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(2, [0x94; 10]).expect("database ID");
        let mut store = riffdb_storage_redb::RedbStore::open(&database).expect("open live store");
        store
            .initialize_database(database_id)
            .expect("initialize live store");
        drop(store);

        let clocks = ProductionWallClocks::new();
        let recovery = MaintenanceRecoveryController::disabled();
        let dependencies = fixture_dependencies(&clocks, &recovery, None);
        let startup = crate::startup::open_redb_startup(
            &database,
            dependencies.startup_inputs.clone(),
            &dependencies.database_ids,
        )
        .expect("open live startup");
        let (.., operational_ports) = startup.into_parts();
        let shared_ports = operational_ports.shared_ports();

        let (storage, _) = RedbMaintenanceStorage::open(&database, &backup_root)
            .expect("open maintenance storage");
        let shared_storage =
            crate::maintenance_adapter::SharedMaintenanceStorage::from_storage(storage);
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [0x95; 10])
                .expect("operation ID");
        let mut receipt = OfflineMaintenanceReceiptV4::accepted_storage_scrub(
            operation_id,
            fixture_admission(0x95),
        )
        .expect("accepted scrub receipt");
        {
            let mut slot = shared_storage.write().expect("write slot");
            let mut access = slot.ordinary_mut().expect("ordinary mut");
            access
                .create_or_read_scrub_receipt(&receipt)
                .expect("persist accepted scrub receipt");
            receipt
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                    OfflineMaintenanceReceiptPhaseV1::Draining,
                ))
                .expect("advance to draining");
            access
                .replace_scrub_receipt(&receipt)
                .expect("persist draining scrub receipt");
        }

        let lifecycle = MaintenanceLifecycle::ready();
        lifecycle.set_online_execution_enabled(true);
        lifecycle.begin(operation_id).expect("begin online scrub");
        assert!(
            lifecycle.ordinary_admission_available(),
            "online scrub must keep ordinary read/write admission open"
        );

        let scrub_clean = run_online_storage_scrub(
            &shared_storage,
            &shared_ports,
            &lifecycle,
            fixture_startup_inputs(),
            operation_id,
        )
        .expect("online storage scrub completes while live store remains open");
        assert!(scrub_clean);
        assert!(lifecycle.ordinary_admission_available());
        let completed = shared_storage
            .write()
            .expect("write slot")
            .ordinary_mut()
            .expect("ordinary mut")
            .read_scrub_receipt(operation_id)
            .expect("read scrub receipt")
            .expect("completed scrub receipt");
        assert_eq!(
            completed.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::Succeeded
        );
        drop(shared_ports);
        drop(operational_ports);

        // Now plant a malformed row and verify online scrub records FailedClosed,
        // does not mutate the live file, and degrades storage health with an incident.
        riffdb_storage_redb::plant_malformed_population_row_fixture(&database)
            .expect("plant malformed population row");
        let corrupt_startup = crate::startup::open_redb_startup(
            &database,
            dependencies.startup_inputs.clone(),
            &dependencies.database_ids,
        )
        .expect("bounded startup over planted row");
        let (.., corrupt_ports) = corrupt_startup.into_parts();
        let corrupt_shared = corrupt_ports.shared_ports();

        let corrupt_op_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(2, [0x96; 10])
                .expect("corrupt scrub operation ID");
        let mut corrupt_receipt = OfflineMaintenanceReceiptV4::accepted_storage_scrub(
            corrupt_op_id,
            fixture_admission(0x96),
        )
        .expect("accepted corrupt scrub receipt");
        {
            let mut slot = shared_storage.write().expect("write slot");
            let mut access = slot.ordinary_mut().expect("ordinary mut");
            access
                .create_or_read_scrub_receipt(&corrupt_receipt)
                .expect("persist accepted corrupt scrub receipt");
            corrupt_receipt
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                    OfflineMaintenanceReceiptPhaseV1::Draining,
                ))
                .expect("advance to draining");
            access
                .replace_scrub_receipt(&corrupt_receipt)
                .expect("persist draining corrupt scrub receipt");
        }
        lifecycle
            .begin(corrupt_op_id)
            .expect("begin corrupt online scrub");
        let scrub_clean = run_online_storage_scrub(
            &shared_storage,
            &corrupt_shared,
            &lifecycle,
            fixture_startup_inputs(),
            corrupt_op_id,
        )
        .expect("online scrub over corruption records terminal failed receipt");
        assert!(!scrub_clean);
        assert!(
            lifecycle.ordinary_admission_available(),
            "failed online scrub keeps ordinary admission open while degrading storage health"
        );
        let failed_receipt = shared_storage
            .write()
            .expect("write slot")
            .ordinary_mut()
            .expect("ordinary mut")
            .read_scrub_receipt(corrupt_op_id)
            .expect("read failed scrub receipt")
            .expect("failed scrub receipt");
        assert_eq!(
            failed_receipt.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::FailedClosed
        );
        let scrub_status = crate::scrub_worker::BackgroundScrubStatus::new();
        scrub_status.record_online_scrub_failure();
        let health = scrub_status.health().expect("failed scrub health");
        assert_eq!(
            health.state(),
            riffdb_service::StorageScrubHealthState::Failed
        );
        assert!(health.incident_id().is_some());
        drop(corrupt_shared);
        drop(corrupt_ports);
        assert_eq!(
            riffdb_storage_redb::read_malformed_population_row_fixture(&database)
                .expect("read planted row"),
            Some(
                riffdb_storage_redb::MALFORMED_POPULATION_ROW_FIXTURE
                    .1
                    .to_vec()
            ),
            "online scrub must never repair or mutate the live database file"
        );
    }
}

#[cfg(test)]
#[path = "maintenance_archive_driver_tests.rs"]
mod archive_tests;

/// Uses the same restricted, catalog-validated replay as follower startup.
struct ArchiveProjectionRebuild;
impl riffdb_storage_redb::RedbArchiveProjectionRebuild for ArchiveProjectionRebuild {
    fn rebuild(
        &self,
        session: riffdb_storage_redb::RedbFollowerRecoveryCatalogSession,
        cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<riffdb_storage_redb::RedbFollowerProjectionRecovery, StorageError> {
        crate::replication_bootstrap::rebuild_follower_projection_session(session, cancellation)
    }
}
