#![expect(
    clippy::expect_used,
    reason = "accepted maintenance admission retains the sole driver receipt until completion"
)]

//! Receipt-backed admission for the private offline-maintenance driver.

use std::fmt;
use std::sync::mpsc as sync_mpsc;
use std::sync::{Arc, Condvar, Mutex, RwLock, TryLockError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan};
use riffdb_commit::MigrationCoordinator;
use riffdb_contract_ir::MigrationBundleV1;
use riffdb_policy::{
    AuthorizedOfflineMaintenance, ContractMigrationAuthorizationRequest,
    OfflineMaintenanceAuthorizationRequest,
};
use riffdb_service::{
    AuthorizedContractMigrationControl, AuthorizedContractMigrationObservation,
    AuthorizedContractMigrationStart, AuthorizedOfflineMaintenanceObservation,
    AuthorizedOfflineMaintenanceStart, AuthorizedRestoreRetryStart, ContractMigrationControlAction,
    ContractMigrationControlPermit, ContractMigrationControlPortError,
    ContractMigrationCoordinatorPort, ContractMigrationObservationFailure,
    ContractMigrationObservationPermit, ContractMigrationObservationPhase,
    ContractMigrationObservationPortError, ContractMigrationOperationObservation,
    ContractMigrationStartDisposition, ContractMigrationStartPermit,
    ContractMigrationStartPortError, ContractMigrationStartResult, CreateOfflineBackupRequest,
    OfflineMaintenanceCoordinatorPort, OfflineMaintenanceObservationFailure,
    OfflineMaintenanceObservationPermit, OfflineMaintenanceObservationPhase,
    OfflineMaintenanceObservationPortError, OfflineMaintenanceOperationObservation,
    OfflineMaintenanceStartDisposition, OfflineMaintenanceStartPermit,
    OfflineMaintenanceStartPortError, OfflineMaintenanceStartResult,
    OnlineContractMigrationObservationPhase, OnlineContractMigrationProgress, PortAdmissionError,
    PortFuture, RecoveryOfflineMaintenanceCoordinatorPort, RecoveryOfflineMaintenancePortError,
    RecoveryOfflineMaintenanceRestore, RecoveryOfflineMaintenanceRestorePermit, RequestControl,
    RestoreOfflineBackupRequest, RestoreRetryOfflineMaintenanceCoordinatorPort,
    RestoreRetryOfflineMaintenancePermit, RetireOfflineBackupRequest,
};
use riffdb_storage_api::{
    AuditPrincipalV1, CatalogRepository, ContractMigrationAdmissionV1,
    ContractMigrationArtifactsV1, ContractMigrationOperationKindV1,
    ContractMigrationReceiptFailureV1, ContractMigrationReceiptPhaseV1,
    ContractMigrationReceiptTransitionV1, ContractMigrationReceiptV1,
    OfflineBackupRetirementEvidenceV2, OfflineMaintenanceAdmissionV1,
    OfflineMaintenanceReceiptCreateResultV1, OfflineMaintenanceReceiptCreateResultV2,
    OfflineMaintenanceReceiptFailureV1, OfflineMaintenanceReceiptPersistencePort,
    OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptTransitionV1,
    OfflineMaintenanceReceiptV1, OfflineMaintenanceReceiptV2, StorageError, StorageErrorKind,
};
use riffdb_storage_redb::{
    MaintenanceReceiptReader, RedbMaintenanceStorage, SourceMaintenanceAccessV1,
    SourceOfflineStorageSlotV1,
};
use riffdb_types::{
    ContractMigrationInputHash, ContractMigrationOperationId, ContractMigrationOperationKind,
    DatabaseId, OfflineMaintenanceInputHash, OfflineMaintenanceOperationId,
    OfflineMaintenanceOperationKind, OfflineMaintenanceReplacementConfirmation, Timestamp,
};
use tokio::sync::{mpsc, oneshot};

use crate::maintenance_custody::{MaintenanceCustody, MaintenanceCustodyGuard};
use crate::maintenance_lifecycle::{MaintenanceLifecycle, MaintenanceReceiptClaim};
use crate::maintenance_migration::classify_preflight_finding;
use crate::online_cutover_proposal::{CutoverProposalSignal, CutoverWithdrawalCause};
use crate::online_migration_driver::{OnlineWorkerStopReason, OnlineWorkerSyncHandle};
use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};
use crate::storage::SharedRedbOperationalPorts;

/// The single slot between receipt admission and the exclusive process driver.
///
/// Lifecycle exclusion permits only one nonterminal operation, so additional
/// queue capacity would retain no useful work and would obscure admission
/// defects.
pub(crate) const MAINTENANCE_TRIGGER_BUFFER: usize = 1;

/// Process-wide ownership of the external receipt and artifact adapter.
///
/// Shared read locks permit concurrent online migration observation and worker
/// progress while exclusive write locks serialize offline maintenance, loans,
/// and online backup/scrub custody without pinning `BlockingPortDriver` workers.
/// Online migration receipt read-compare-write-rename updates additionally
/// serialize on `online_receipt_lock` (`F-143`) so concurrent worker progress
/// and Pause/Resume/Abort/Start control operations never overwrite each other
/// while keeping read-only `GetContractMigrationOperation` observations lock-free.
#[derive(Clone)]
pub(crate) struct SharedMaintenanceStorage {
    slot: Arc<RwLock<SourceOfflineStorageSlotV1>>,
    online_receipt_lock: Arc<Mutex<()>>,
    receipts: MaintenanceReceiptReader,
    custody: Arc<MaintenanceCustody>,
}

impl SharedMaintenanceStorage {
    /// The lock-free reader every status read goes through (ADR-0389
    /// decision 2). It takes neither custody, the slot nor the online receipt lock.
    pub(crate) const fn receipts(&self) -> &MaintenanceReceiptReader {
        &self.receipts
    }

    /// The exclusive per-database maintenance custody claim (`ADR-0389`
    /// decision 6). Lock order: `custody` -> `online_receipt_lock` -> `slot`.
    pub(crate) const fn custody(&self) -> &Arc<MaintenanceCustody> {
        &self.custody
    }

    /// Waits for and acquires maintenance custody on a blocking thread
    /// (`ADR-0389` decision 6). Never call from a `BlockingPortDriver` worker.
    pub(crate) fn acquire_custody_blocking(
        &self,
        holder: riffdb_service::MaintenanceBusyV1,
    ) -> MaintenanceCustodyGuard {
        self.custody.acquire_blocking(holder)
    }

    /// Acquires `StartupOrRecovery` maintenance custody off the async runtime
    /// via `spawn_blocking` (`ADR-0389` decision 6).
    pub(crate) async fn acquire_startup_custody_async(
        &self,
    ) -> Result<MaintenanceCustodyGuard, crate::daemon::DaemonError> {
        self.acquire_custody_async(riffdb_service::MaintenanceBusyV1::startup_or_recovery())
            .await
            .map_err(|()| crate::daemon::DaemonError::MaintenanceDriver)
    }

    /// Takes an admitted trigger's custody guard or acquires `StartupOrRecovery`
    /// custody off the async runtime (`ADR-0389` decision 6).
    pub(crate) async fn take_or_acquire_startup_custody(
        &self,
        trigger: &mut MaintenanceTrigger,
    ) -> Result<MaintenanceCustodyGuard, crate::daemon::DaemonError> {
        match trigger.take_custody() {
            Some(guard) => Ok(guard),
            None => self.acquire_startup_custody_async().await,
        }
    }

    /// Waits for and acquires maintenance custody off the async runtime via
    /// `spawn_blocking` (`ADR-0389` decision 6).
    pub(crate) async fn acquire_custody_async(
        &self,
        holder: riffdb_service::MaintenanceBusyV1,
    ) -> Result<MaintenanceCustodyGuard, ()> {
        self.custody.acquire_async(holder).await
    }

    pub(crate) fn read(
        &self,
    ) -> Result<
        std::sync::RwLockReadGuard<'_, SourceOfflineStorageSlotV1>,
        std::sync::PoisonError<std::sync::RwLockReadGuard<'_, SourceOfflineStorageSlotV1>>,
    > {
        self.slot.read()
    }

    pub(crate) fn try_read(
        &self,
    ) -> Result<
        std::sync::RwLockReadGuard<'_, SourceOfflineStorageSlotV1>,
        TryLockError<std::sync::RwLockReadGuard<'_, SourceOfflineStorageSlotV1>>,
    > {
        self.slot.try_read()
    }

    pub(crate) fn write(
        &self,
    ) -> Result<
        std::sync::RwLockWriteGuard<'_, SourceOfflineStorageSlotV1>,
        std::sync::PoisonError<std::sync::RwLockWriteGuard<'_, SourceOfflineStorageSlotV1>>,
    > {
        self.slot.write()
    }

    pub(crate) fn try_write(
        &self,
    ) -> Result<
        std::sync::RwLockWriteGuard<'_, SourceOfflineStorageSlotV1>,
        TryLockError<std::sync::RwLockWriteGuard<'_, SourceOfflineStorageSlotV1>>,
    > {
        self.slot.try_write()
    }

    /// Serializes read-compare-write-rename updates to online migration
    /// receipts (`F-143`) without blocking concurrent read-only observers.
    /// Always acquire AFTER `custody` and BEFORE `read()` / `try_read()`.
    pub(crate) fn lock_online_receipt(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, ()>, std::sync::PoisonError<std::sync::MutexGuard<'_, ()>>>
    {
        self.online_receipt_lock.lock()
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn from_storage(storage: RedbMaintenanceStorage) -> Self {
        let receipts = storage.receipt_reader();
        Self {
            slot: Arc::new(RwLock::new(SourceOfflineStorageSlotV1::new(storage))),
            online_receipt_lock: Arc::new(Mutex::new(())),
            receipts,
            custody: MaintenanceCustody::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn try_lock_online_receipt(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, ()>, TryLockError<std::sync::MutexGuard<'_, ()>>> {
        self.online_receipt_lock.try_lock()
    }
}

#[path = "maintenance_status.rs"]
mod status;
#[path = "maintenance_terminal_release.rs"]
mod terminal_release;
pub(crate) use status::InstallationMigrationReceiptReader;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct MigrationProcessOwner {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
}

/// Exact process-wide exclusion shared by every hosted database controller.
pub(crate) struct MigrationProcessExclusion {
    owner: Mutex<Option<MigrationProcessOwner>>,
}

impl MigrationProcessExclusion {
    /// Creates an unclaimed process migration gate.
    pub(crate) const fn new() -> Self {
        Self {
            owner: Mutex::new(None),
        }
    }

    fn current_owner(&self) -> Option<MigrationProcessOwner> {
        self.owner.lock().ok().and_then(|guard| *guard)
    }

    fn claim(
        self: &Arc<Self>,
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
    ) -> Result<MigrationProcessLease, Option<MigrationProcessOwner>> {
        let owner = MigrationProcessOwner {
            database_id,
            operation_id,
        };
        let mut current = self.owner.lock().map_err(|_| None)?;
        if let Some(active) = *current {
            return Err(Some(active));
        }
        *current = Some(owner);
        Ok(MigrationProcessLease {
            exclusion: Arc::clone(self),
            owner,
            retained: false,
        })
    }

    fn release(&self, owner: MigrationProcessOwner) -> Result<(), MigrationProcessExclusionError> {
        let mut current = self
            .owner
            .lock()
            .map_err(|_| MigrationProcessExclusionError)?;
        if *current != Some(owner) {
            return Err(MigrationProcessExclusionError);
        }
        *current = None;
        Ok(())
    }
}

impl fmt::Debug for MigrationProcessExclusion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MigrationProcessExclusion([PRIVATE_OWNER])")
    }
}

struct MigrationProcessLease {
    exclusion: Arc<MigrationProcessExclusion>,
    owner: MigrationProcessOwner,
    retained: bool,
}

impl MigrationProcessLease {
    fn retain(mut self) {
        self.retained = true;
    }
}

impl Drop for MigrationProcessLease {
    fn drop(&mut self) {
        if !self.retained {
            let _ = self.exclusion.release(self.owner);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct MigrationProcessExclusionError;

/// Creates the exact bounded handoff retained outside production graph generations.
pub(crate) fn maintenance_trigger_channel() -> (
    mpsc::Sender<MaintenanceTrigger>,
    mpsc::Receiver<MaintenanceTrigger>,
) {
    mpsc::channel(MAINTENANCE_TRIGGER_BUFFER)
}

/// Wraps the one concrete maintenance adapter for process-wide sharing.
pub(crate) fn shared_maintenance_storage(
    storage: RedbMaintenanceStorage,
) -> SharedMaintenanceStorage {
    let receipts = storage.receipt_reader();
    SharedMaintenanceStorage {
        slot: Arc::new(RwLock::new(SourceOfflineStorageSlotV1::new(storage))),
        online_receipt_lock: Arc::new(Mutex::new(())),
        receipts,
        custody: MaintenanceCustody::new(),
    }
}

/// Move-only work owned by the daemon after durable receipt admission.
pub(crate) enum MaintenanceTrigger {
    CreateBackup {
        request: CreateOfflineBackupRequest,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    RestoreBackup {
        request: RestoreOfflineBackupRequest,
        credential: riffdb_auth::RetainedOpaqueCredential,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    RestoreArchivedBackup {
        request: riffdb_service::RestoreArchivedBackupRequest,
        credential: riffdb_auth::RetainedOpaqueCredential,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    RetireBackup {
        request: RetireOfflineBackupRequest,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    StorageScrub {
        request: riffdb_service::StartOfflineStorageScrubRequest,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    RecoveryRestore {
        restore: RecoveryOfflineMaintenanceRestore,
        completion: RecoveryMaintenanceCompletion,
    },
    ContractMigrationApply {
        operation_id: riffdb_types::ContractMigrationOperationId,
        start_ready: oneshot::Receiver<()>,
        custody: Option<MaintenanceCustodyGuard>,
    },
    OnlineContractMigrationApply {
        operation_id: riffdb_types::ContractMigrationOperationId,
        start_ready: oneshot::Receiver<()>,
    },
}

impl MaintenanceTrigger {
    /// Attaches the custody guard acquired at start admission so custody stays
    /// held continuously until the daemon driver task finishes (`ADR-0389`
    /// decision 6).
    pub(crate) fn attach_custody(&mut self, guard: MaintenanceCustodyGuard) {
        match self {
            Self::CreateBackup { custody, .. }
            | Self::RestoreBackup { custody, .. }
            | Self::RestoreArchivedBackup { custody, .. }
            | Self::RetireBackup { custody, .. }
            | Self::StorageScrub { custody, .. }
            | Self::ContractMigrationApply { custody, .. } => *custody = Some(guard),
            Self::RecoveryRestore { .. } | Self::OnlineContractMigrationApply { .. } => {}
        }
    }

    /// Transfers the custody guard from this trigger into its executing task.
    pub(crate) fn take_custody(&mut self) -> Option<MaintenanceCustodyGuard> {
        match self {
            Self::CreateBackup { custody, .. }
            | Self::RestoreBackup { custody, .. }
            | Self::RestoreArchivedBackup { custody, .. }
            | Self::RetireBackup { custody, .. }
            | Self::StorageScrub { custody, .. }
            | Self::ContractMigrationApply { custody, .. } => custody.take(),
            Self::RecoveryRestore { .. } | Self::OnlineContractMigrationApply { .. } => None,
        }
    }
    /// Returns the caller-stable operation identity.
    pub(crate) const fn offline_operation_id(&self) -> Option<OfflineMaintenanceOperationId> {
        match self {
            Self::CreateBackup { request, .. } => Some(request.operation_id()),
            Self::RestoreBackup { request, .. } => Some(request.operation_id()),
            Self::RestoreArchivedBackup { request, .. } => Some(request.operation_id()),
            Self::RetireBackup { request, .. } => Some(request.operation_id()),
            Self::StorageScrub { request, .. } => Some(request.operation_id()),
            Self::RecoveryRestore { restore, .. } => Some(restore.request().operation_id()),
            Self::ContractMigrationApply { .. } | Self::OnlineContractMigrationApply { .. } => None,
        }
    }

    /// Returns the migration operation identity only for an offline apply trigger.
    pub(crate) const fn migration_operation_id(
        &self,
    ) -> Option<riffdb_types::ContractMigrationOperationId> {
        match self {
            Self::ContractMigrationApply { operation_id, .. } => Some(*operation_id),
            _ => None,
        }
    }

    /// Returns the migration operation identity for an online apply trigger (`ADR-0352`).
    pub(crate) const fn online_migration_operation_id(
        &self,
    ) -> Option<riffdb_types::ContractMigrationOperationId> {
        match self {
            Self::OnlineContractMigrationApply { operation_id, .. } => Some(*operation_id),
            _ => None,
        }
    }

    /// Waits until the durable start adapter has released its receipt lock and
    /// returned the start result to the service job.
    pub(crate) async fn wait_for_start_ready(&mut self) -> Result<(), ()> {
        match self {
            Self::CreateBackup { start_ready, .. }
            | Self::RestoreBackup { start_ready, .. }
            | Self::RestoreArchivedBackup { start_ready, .. }
            | Self::RetireBackup { start_ready, .. }
            | Self::StorageScrub { start_ready, .. } => start_ready.await.map_err(|_| ()),
            Self::ContractMigrationApply { start_ready, .. }
            | Self::OnlineContractMigrationApply { start_ready, .. } => {
                start_ready.await.map_err(|_| ())
            }
            Self::RecoveryRestore { .. } => Ok(()),
        }
    }
}

impl fmt::Debug for MaintenanceTrigger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::CreateBackup { .. } => "MaintenanceTrigger::CreateBackup([REDACTED])",
            Self::RestoreBackup { .. } => "MaintenanceTrigger::RestoreBackup([REDACTED])",
            Self::RestoreArchivedBackup { .. } => {
                "MaintenanceTrigger::RestoreArchivedBackup([REDACTED])"
            }
            Self::RetireBackup { .. } => "MaintenanceTrigger::RetireBackup([REDACTED])",
            Self::StorageScrub { .. } => "MaintenanceTrigger::StorageScrub([REDACTED])",
            Self::RecoveryRestore { .. } => "MaintenanceTrigger::RecoveryRestore([REDACTED])",
            Self::ContractMigrationApply { .. } => {
                "MaintenanceTrigger::ContractMigrationApply([REDACTED])"
            }
            Self::OnlineContractMigrationApply { .. } => {
                "MaintenanceTrigger::OnlineContractMigrationApply([REDACTED])"
            }
        })
    }
}

type RecoveryMaintenanceResult =
    Result<OfflineMaintenanceStartResult, RecoveryOfflineMaintenancePortError>;

/// Move-only result capability returned to the recovery coordinator worker.
pub(crate) struct RecoveryMaintenanceCompletion {
    sender: sync_mpsc::SyncSender<RecoveryMaintenanceResult>,
}

impl RecoveryMaintenanceCompletion {
    /// Publishes the receipt-derived result or exact pre-receipt driver failure.
    pub(crate) fn complete(
        self,
        result: RecoveryMaintenanceResult,
    ) -> Result<(), RecoveryMaintenanceCompletionError> {
        self.sender
            .send(result)
            .map_err(|_| RecoveryMaintenanceCompletionError)
    }
}

impl fmt::Debug for RecoveryMaintenanceCompletion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveryMaintenanceCompletion([MOVE_ONLY])")
    }
}

/// The recovery coordinator stopped before accepting its driver result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecoveryMaintenanceCompletionError;

/// Process-wide maintenance authority reused across fresh graph generations.
#[derive(Clone)]
pub(crate) struct MaintenanceController {
    storage: SharedMaintenanceStorage,
    lifecycle: Arc<MaintenanceLifecycle>,
    triggers: mpsc::Sender<MaintenanceTrigger>,
    recovery_admission: Arc<Mutex<()>>,
    migration_exclusion: Arc<MigrationProcessExclusion>,
    active_online_worker: Arc<Mutex<Option<Arc<OnlineWorkerSyncHandle>>>>,
    active_proposal: Arc<Mutex<Option<Arc<CutoverProposalSignal>>>>,
    cutover_finished: Arc<(Mutex<u64>, Condvar)>,
    /// The serving generation's follower quorum, for the status counts.
    cutover_quorum: Arc<Mutex<Option<PublishedCutoverQuorum>>>,
    /// The archive names configured for this database. An archive restore
    /// naming none of them is refused at admission, before any receipt or
    /// drain (ADR-0050 archive-name amendment, decision 6).
    configured_archives: Arc<[riffdb_types::ArchiveNameV1]>,
}

/// A generation's follower quorum and the ports its head is read from.
#[derive(Clone)]
pub(crate) struct PublishedCutoverQuorum {
    quorum: Arc<crate::cutover_quorum::CutoverQuorum>,
    ports: riffdb_storage_redb::RedbSharedPorts,
}

/// One generation's published follower quorum, withdrawn when the
/// generation drops it unless a later generation published its own.
pub(crate) struct CutoverQuorumPublication {
    slot: std::sync::Weak<Mutex<Option<PublishedCutoverQuorum>>>,
    own: Option<std::sync::Weak<crate::cutover_quorum::CutoverQuorum>>,
}

impl Drop for CutoverQuorumPublication {
    fn drop(&mut self) {
        let (Some(slot), Some(own)) = (self.slot.upgrade(), self.own.take()) else {
            return;
        };
        let mut published = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published
            .as_ref()
            .is_some_and(|current| std::ptr::eq(Arc::as_ptr(&current.quorum), own.as_ptr()))
        {
            *published = None;
        }
    }
}

impl std::fmt::Debug for CutoverQuorumPublication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CutoverQuorumPublication")
            .finish_non_exhaustive()
    }
}

impl MaintenanceController {
    pub(crate) fn new(
        storage: SharedMaintenanceStorage,
        lifecycle: Arc<MaintenanceLifecycle>,
        triggers: mpsc::Sender<MaintenanceTrigger>,
        configured_archives: Vec<riffdb_types::ArchiveNameV1>,
    ) -> Self {
        Self::new_with_migration_exclusion(
            storage,
            lifecycle,
            triggers,
            Arc::new(MigrationProcessExclusion::new()),
            configured_archives,
        )
    }

    /// Creates a controller sharing migration exclusion with sibling databases.
    pub(crate) fn new_with_migration_exclusion(
        storage: SharedMaintenanceStorage,
        lifecycle: Arc<MaintenanceLifecycle>,
        triggers: mpsc::Sender<MaintenanceTrigger>,
        migration_exclusion: Arc<MigrationProcessExclusion>,
        configured_archives: Vec<riffdb_types::ArchiveNameV1>,
    ) -> Self {
        Self {
            storage,
            lifecycle,
            triggers,
            recovery_admission: Arc::new(Mutex::new(())),
            migration_exclusion,
            active_online_worker: Arc::new(Mutex::new(None)),
            active_proposal: Arc::new(Mutex::new(None)),
            cutover_finished: Arc::new((Mutex::new(0), Condvar::new())),
            cutover_quorum: Arc::new(Mutex::new(None)),
            configured_archives: configured_archives.into(),
        }
    }

    /// Whether `name` is an archive configured for this database.
    pub(crate) fn archive_configured(&self, name: &riffdb_types::ArchiveNameV1) -> bool {
        self.configured_archives
            .iter()
            .any(|configured| configured == name)
    }

    /// Publishes the serving generation's follower quorum (`None` without
    /// one), which the status read counts against (`ADR-0380` decision 17).
    /// The generation holds the returned publication: when it stops, the
    /// publication is withdrawn, so the controller, which outlives every
    /// generation, keeps no handle on a stopped graph's store and a later
    /// owner can open it (`ADR-0410` Amendment 9 decision 6).
    #[must_use = "dropping the publication withdraws it"]
    pub(crate) fn publish_cutover_quorum(
        &self,
        quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
        ports: riffdb_storage_redb::RedbSharedPorts,
    ) -> CutoverQuorumPublication {
        let own = quorum.as_ref().map(Arc::downgrade);
        let published = quorum.map(|quorum| PublishedCutoverQuorum { quorum, ports });
        *self
            .cutover_quorum
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = published;
        CutoverQuorumPublication {
            slot: Arc::downgrade(&self.cutover_quorum),
            own,
        }
    }

    /// The ready, prepared and required follower counts for `operation`, read
    /// against the published head; zero without a quorum.
    pub(crate) fn cutover_quorum_counts(
        &self,
        operation: ContractMigrationOperationId,
    ) -> crate::cutover_quorum::CutoverQuorumCounts {
        let published = self
            .cutover_quorum
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        published.map_or_else(Default::default, |published| {
            let progress = published
                .ports
                .observe_replication_source_progress_for_voters_v3(None)
                .ok();
            let head = progress.as_ref().map(|progress| progress.history().tail());
            let epoch = progress
                .as_ref()
                .map(|progress| progress.history().lineage().leadership_epoch().get());
            published
                .quorum
                .counts(operation, head, epoch, std::time::Instant::now())
        })
    }

    /// Registers the withdrawal signal of the cutover attempt the driver is
    /// about to propose, before its receipt can be `Proposed`.
    pub(crate) fn begin_cutover_proposal(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Arc<CutoverProposalSignal> {
        let signal = CutoverProposalSignal::new(operation_id);
        if let Ok(mut slot) = self.active_proposal.lock() {
            *slot = Some(Arc::clone(&signal));
        }
        signal
    }

    /// Requests the live `Proposed` attempt (if any) to commit `C` and swap
    /// for a `Continue` re-designation drain (`ADR-0380` decisions 13 and 14).
    pub(crate) fn request_primary_prepared_drain(
        &self,
    ) -> Option<tokio::sync::oneshot::Receiver<Option<riffdb_replication::ControlFrontierPosition>>>
    {
        let signal = self.active_proposal.lock().ok()?.clone()?;
        signal.request_redesignation_drain()
    }

    /// Ends the driver's attempt: the receipt has left `Proposed` and
    /// `Activating`. Wakes every control call waiting on it.
    pub(crate) fn end_cutover_proposal(&self, operation_id: ContractMigrationOperationId) {
        if let Ok(mut slot) = self.active_proposal.lock()
            && slot
                .as_ref()
                .is_some_and(|signal| signal.operation_id() == operation_id)
        {
            *slot = None;
        }
        if let Ok(mut epoch) = self.cutover_finished.0.lock() {
            *epoch = epoch.wrapping_add(1);
            self.cutover_finished.1.notify_all();
        }
    }

    /// The shared maintenance storage, for tests that stage receipts beside
    /// a running generation.
    #[cfg(test)]
    pub(crate) fn storage_for_test(&self) -> &SharedMaintenanceStorage {
        &self.storage
    }

    /// Whether the database may hibernate as far as online contract
    /// migration is concerned: only when its maintenance storage is readable
    /// now and holds no active online migration. A busy, poisoned or
    /// unreadable slot keeps the database awake (`ADR-0380` decision 4).
    pub(crate) fn no_active_online_contract_migration(&self) -> bool {
        let Ok(slot) = self.storage.try_read() else {
            return false;
        };
        let Ok(maintenance) = slot.ordinary_ref() else {
            return false;
        };
        matches!(
            maintenance.has_active_online_contract_migration(),
            Ok(false)
        )
    }

    /// Returns the open cutover proposal's migration operation ID when present.
    /// Maintenance that bypasses admission answers the typed busy refusal
    /// meanwhile (`ADR-0380` decision 4, `ADR-0389` decision 8). A poisoned
    /// slot returns `Err(())`, so the refusal fails closed.
    fn active_cutover_proposal_id(&self) -> Result<Option<ContractMigrationOperationId>, ()> {
        let slot = self.active_proposal.lock().map_err(|_| ())?;
        Ok(slot.as_ref().map(|signal| signal.operation_id()))
    }

    /// Names the conflicting lifecycle or active migration holder when a new
    /// start cannot be admitted (`ADR-0389` decision 8 & 9).
    pub(super) fn busy_for_unavailable_start(&self) -> Option<riffdb_service::MaintenanceBusyV1> {
        self.lifecycle.active_holder().or_else(|| {
            self.migration_exclusion.current_owner().map(|owner| {
                riffdb_service::MaintenanceBusyV1::contract_migration(owner.operation_id)
            })
        })
    }

    /// Asks the driver to withdraw the attempt in flight (`ADR-0380`
    /// decision 12). Refuses busy when no attempt is registered (`ADR-0389`).
    fn request_cutover_withdrawal(
        &self,
        operation_id: ContractMigrationOperationId,
        cause: CutoverWithdrawalCause,
    ) -> Result<(), ContractMigrationControlPortError> {
        let signal = self
            .active_proposal
            .lock()
            .map_err(|_| ContractMigrationControlPortError::Integrity)?
            .as_ref()
            .filter(|signal| signal.operation_id() == operation_id)
            .cloned()
            .ok_or_else(|| {
                ContractMigrationControlPortError::Busy(
                    riffdb_service::MaintenanceBusyV1::contract_migration(operation_id),
                )
            })?;
        signal.request(cause);
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalRequested,
            None,
        );
        Ok(())
    }

    /// Registers the synchronization handle for the currently running background online migration worker.
    pub(crate) fn register_online_worker(&self, handle: Arc<OnlineWorkerSyncHandle>) {
        if let Ok(mut slot) = self.active_online_worker.lock() {
            *slot = Some(handle);
        }
    }

    fn has_unhonoured_online_stop_request(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> bool {
        self.active_online_worker.lock().is_ok_and(|slot| {
            slot.as_ref().is_some_and(|handle| {
                handle.operation_id() == operation_id && handle.has_unhonoured_stop_request()
            })
        })
    }

    /// Stops any running background online migration worker and waits for it
    /// to drop its store handles before the database is reopened in another
    /// role (for example a deposed primary restarting as a follower).
    pub(crate) fn stop_any_online_worker(&self, timeout: Duration) -> bool {
        let handle = self
            .active_online_worker
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        match handle {
            Some(handle) => handle.request_stop_and_wait(OnlineWorkerStopReason::Pause, timeout),
            None => true,
        }
    }

    fn stop_online_worker_if_matching(
        &self,
        operation_id: ContractMigrationOperationId,
        reason: OnlineWorkerStopReason,
    ) -> Result<(), ContractMigrationControlPortError> {
        self.stop_online_worker_if_matching_with_timeout(
            operation_id,
            reason,
            Duration::from_secs(10),
        )
    }

    fn stop_online_worker_if_matching_with_timeout(
        &self,
        operation_id: ContractMigrationOperationId,
        reason: OnlineWorkerStopReason,
        timeout: Duration,
    ) -> Result<(), ContractMigrationControlPortError> {
        let handle = self.active_online_worker.lock().ok().and_then(|slot| {
            slot.as_ref()
                .filter(|h| h.operation_id() == operation_id)
                .cloned()
        });
        if let Some(handle) = handle
            && !handle.request_stop_and_wait(reason, timeout)
        {
            return Err(ContractMigrationControlPortError::Busy(
                riffdb_service::MaintenanceBusyV1::contract_migration(operation_id),
            ));
        }
        Ok(())
    }

    fn wait_until_not_cutting_over(
        &self,
        operation_id: ContractMigrationOperationId,
        timeout: Duration,
    ) -> Result<riffdb_storage_api::OnlineMigrationPhaseV1, ContractMigrationControlPortError> {
        let deadline = Instant::now() + timeout;
        loop {
            let seen_epoch = self
                .cutover_finished
                .0
                .lock()
                .map(|g| *g)
                .map_err(|_| ContractMigrationControlPortError::Integrity)?;
            {
                let maintenance_slot = read_slot_for_control(self)?;
                let maintenance = maintenance_slot
                    .ordinary_ref()
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
                let online = maintenance
                    .read_online_contract_migration_receipt(operation_id)
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?
                    .ok_or(ContractMigrationControlPortError::InvalidState)?;
                if !matches!(
                    online.current_phase(),
                    riffdb_storage_api::OnlineMigrationPhaseV1::CuttingOver
                        | riffdb_storage_api::OnlineMigrationPhaseV1::Proposed
                        | riffdb_storage_api::OnlineMigrationPhaseV1::Activating
                ) {
                    return Ok(online.current_phase());
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(ContractMigrationControlPortError::Busy(
                    riffdb_service::MaintenanceBusyV1::contract_migration(operation_id),
                ));
            }
            let guard = self
                .cutover_finished
                .0
                .lock()
                .map_err(|_| ContractMigrationControlPortError::Integrity)?;
            if *guard == seen_epoch {
                let _ = self.cutover_finished.1.wait_timeout(guard, deadline - now);
            }
        }
    }

    /// Creates a normal service port on one graph generation's blocking driver.
    pub(crate) fn coordinator(
        &self,
        driver: &BlockingPortDriver,
    ) -> Arc<dyn OfflineMaintenanceCoordinatorPort> {
        Arc::new(ServerOfflineMaintenanceCoordinator::new(
            self.clone(),
            driver,
        ))
    }

    /// The standing promotion-receipt finding of the installed owner
    /// (`ADR-0379` decision 11), shared with authenticated health. `None` only
    /// while no owner is installed.
    pub(crate) fn promotion_receipt_finding(
        &self,
    ) -> Option<riffdb_storage_redb::PromotionReceiptFindingV1> {
        let slot = self.storage.read().ok()?;
        slot.ordinary_ref()
            .ok()
            .map(RedbMaintenanceStorage::promotion_receipt_finding)
    }

    /// Settles an open contract cutover before a membership change appends a
    /// voter configuration (`ADR-0387` annex 4.10, `ADR-0380` decision 13):
    /// signals a live `Proposed` attempt to withdraw (or withdraws a leftover
    /// `Proposed` receipt), waits for withdrawal completion, and reports an
    /// `Activating` attempt along with its cutover sequence so the membership
    /// change waits for the swap and quorum acknowledgement of `C`.
    pub(crate) fn membership_cutover_settler(
        &self,
        storage: SharedRedbOperationalPorts,
    ) -> crate::cluster_administration::CutoverSettler {
        let controller = self.clone();
        let alias = crate::seam_node_state::active_database_alias();
        Arc::new(move |mode| {
            let _scope = alias.clone().map(crate::seam_node_state::enter_database);
            controller.settle_membership_cutover(&storage, mode)
        })
    }

    /// Runs `cluster init` on this node's exclusive maintenance owner over
    /// the durable history `storage` reports (ADR-0387 decision 12). `None`
    /// when the owner or the history cannot be read, or the store could not
    /// be created or seeded.
    pub(crate) fn control_store_initialiser(
        &self,
        storage: SharedRedbOperationalPorts,
    ) -> crate::cluster_administration::ControlInitialiser {
        let controller = self.clone();
        let alias = crate::seam_node_state::active_database_alias();
        Arc::new(move |policy| {
            let _scope = alias.clone().map(crate::seam_node_state::enter_database);
            let history = storage
                .shared_read_ports()
                .observe_replication_source_progress_v3()
                .ok()?
                .history();
            let slot = controller.storage.try_read().ok()?;
            let owner = slot.ordinary_ref().ok()?;
            crate::control_plane_host::initialise(owner, history, policy).ok()
        })
    }

    fn settle_membership_cutover(
        &self,
        storage: &SharedRedbOperationalPorts,
        mode: crate::cluster_administration::CutoverSettleMode,
    ) -> Option<crate::cluster_administration::CutoverSettlement> {
        use crate::cluster_administration::{CutoverSettleMode, CutoverSettlement};
        use riffdb_storage_api::OnlineMigrationPhaseV1 as Phase;
        use riffdb_storage_redb::MembershipCutoverSettlement as Found;

        let active_receipt = {
            let slot = self.storage.try_read().ok()?;
            let maintenance = slot.ordinary_ref().ok()?;
            maintenance
                .active_online_contract_migration_receipt()
                .ok()?
        };
        let Some(receipt) = active_receipt else {
            return Some(CutoverSettlement::Settled);
        };
        let operation_id = receipt.operation_id();

        if matches!(mode, CutoverSettleMode::SwitchoverInspect) {
            return match receipt.current_phase() {
                Phase::Proposed => Some(CutoverSettlement::Proposed),
                Phase::Activating => {
                    let cutover_seq = self.read_activating_cutover_sequence(operation_id);
                    Some(CutoverSettlement::Activating {
                        operation_id,
                        cutover_sequence: cutover_seq,
                    })
                }
                _ => Some(CutoverSettlement::Settled),
            };
        }

        if matches!(mode, CutoverSettleMode::WaitForSwapComplete) {
            let timeout =
                crate::cutover_quorum::PROPOSAL_SWAP_BUDGET.saturating_add(Duration::from_secs(5));
            let phase = self
                .wait_until_not_cutting_over(operation_id, timeout)
                .ok()?;
            return match phase {
                Phase::Activating | Phase::Proposed | Phase::CuttingOver => None,
                _ => Some(CutoverSettlement::Settled),
            };
        }

        // `CutoverSettleMode::SettleForMembership`: if a live proposal driver
        // holds `active_proposal`, request `MembershipChange` withdrawal and
        // wait for the driver to cleanly close the audit log, commit the
        // withdrawal, clear backstops, and release parked writers.
        let live_signal = self
            .active_proposal
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .filter(|signal| signal.operation_id() == operation_id);
        if let Some(signal) = live_signal {
            signal.request(CutoverWithdrawalCause::MembershipChange);
            #[cfg(feature = "test-fixtures")]
            crate::online_cutover_probe::observe(
                crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalRequested,
                None,
            );
            let timeout =
                crate::cutover_quorum::PROPOSAL_SWAP_BUDGET.saturating_add(Duration::from_secs(5));
            let after = self
                .wait_until_not_cutting_over(operation_id, timeout)
                .ok()?;
            return match after {
                Phase::Complete => {
                    // The driver won the `Activating` race and completed the
                    // swap; report the cutover sequence so the barrier waits
                    // for `C` to be quorum-acknowledged.
                    let cutover_seq = self.read_completed_cutover_sequence(operation_id);
                    Some(CutoverSettlement::Activating {
                        operation_id,
                        cutover_sequence: cutover_seq,
                    })
                }
                Phase::Activating => {
                    let cutover_seq = self.read_activating_cutover_sequence(operation_id);
                    Some(CutoverSettlement::Activating {
                        operation_id,
                        cutover_sequence: cutover_seq,
                    })
                }
                Phase::Proposed => None,
                _ => Some(CutoverSettlement::Withdrawn),
            };
        }

        // No live driver: settle any leftover durable `Proposed` or
        // `Activating` receipt directly.
        let shared_ports = storage.shared_read_ports();
        let _receipt_guard = self.storage.lock_online_receipt().ok()?;
        let slot = self.storage.try_read().ok()?;
        let maintenance = slot.ordinary_ref().ok()?;
        match riffdb_storage_redb::RedbOnlineMigrationController::settle_for_membership_change(
            maintenance,
            &shared_ports,
        )
        .ok()?
        {
            Found::Settled => Some(CutoverSettlement::Settled),
            Found::Withdrawn => Some(CutoverSettlement::Withdrawn),
            Found::Activating => {
                let cutover_seq = riffdb_storage_redb::RedbOnlineMigrationController::read_proposed_or_activating_cutover(maintenance)
                    .ok()
                    .flatten()
                    .map(|(_, sidecar)| sidecar.cutover().position().sequence().get());
                Some(CutoverSettlement::Activating {
                    operation_id,
                    cutover_sequence: cutover_seq,
                })
            }
        }
    }

    fn read_activating_cutover_sequence(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Option<u64> {
        let slot = self.storage.try_read().ok()?;
        let maintenance = slot.ordinary_ref().ok()?;
        let (_, sidecar) =
            riffdb_storage_redb::RedbOnlineMigrationController::read_proposed_or_activating_cutover(
                maintenance,
            )
            .ok()
            .flatten()?;
        (sidecar.operation_id() == operation_id)
            .then(|| sidecar.cutover().position().sequence().get())
    }

    fn read_completed_cutover_sequence(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Option<u64> {
        let slot = self.storage.try_read().ok()?;
        let maintenance = slot.ordinary_ref().ok()?;
        let receipt = maintenance
            .read_online_contract_migration_receipt(operation_id)
            .ok()
            .flatten()?;
        let admin_seq = receipt.cutover_administration_sequence()?;
        let progress = crate::control_plane_host::current_primary_progress()?;
        progress
            .storage
            .shared_read_ports()
            .find_contract_migration_cutover_point(admin_seq)
            .ok()
            .flatten()
            .map(|point| point.sequence().get())
    }

    /// Creates the lost promotion-receipt acknowledgement port on one blocking
    /// driver (`ADR-0379` decision 11). It writes through the maintenance
    /// slot, so it waits for a finished online task's release as a start does
    /// (`ADR-0389` Amendment 3).
    pub(crate) fn promotion_receipt_loss_acknowledgement(
        &self,
        driver: &BlockingPortDriver,
    ) -> Arc<dyn riffdb_service::PromotionReceiptLossAcknowledgementPort> {
        let controller = self.clone();
        let storage = self.storage.clone();
        Arc::new(ServerPromotionReceiptLossAcknowledgement {
            acknowledge: driver.executor(move |attempt| {
                terminal_release::attempt_slot_writer(&controller.storage, attempt, |mode| {
                    acknowledge_promotion_receipt_loss(&controller, mode)
                })
            }),
            storage,
        })
    }

    /// Creates one graph-generation migration port over current read authority.
    pub(crate) fn migration_coordinator(
        &self,
        driver: &BlockingPortDriver,
        storage: SharedRedbOperationalPorts,
    ) -> Arc<dyn ContractMigrationCoordinatorPort> {
        Arc::new(ServerContractMigrationCoordinator::new(
            self.clone(),
            driver,
            storage,
        ))
    }

    /// Creates the staged-only recovery capability on one blocking driver.
    pub(crate) fn recovery_coordinator(
        &self,
        driver: &BlockingPortDriver,
    ) -> Arc<dyn RecoveryOfflineMaintenanceCoordinatorPort> {
        Arc::new(ServerRecoveryOfflineMaintenanceCoordinator::new(
            self.clone(),
            driver,
        ))
    }

    /// Creates one exact current-database restore retry capability.
    pub(crate) fn restore_retry_coordinator(
        &self,
        driver: &BlockingPortDriver,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Arc<dyn RestoreRetryOfflineMaintenanceCoordinatorPort> {
        Arc::new(ServerRestoreRetryOfflineMaintenanceCoordinator::new(
            self.clone(),
            driver,
            operation_id,
            input_hash,
        ))
    }

    /// Withdraws a `Proposed` attempt left by a crash, and commits its
    /// written-ahead audit intents, on the freshly opened store before any
    /// writer of the graph exists: the withdrawal must be the first
    /// transaction after the store's own activation, ahead of every lane and
    /// every write the restarted primary serves (`ADR-0380` decisions 6, 12
    /// and 16). Intents a withdrawal left in the sidecar of a receipt that is
    /// no longer `Proposed` commit here too. Any other receipt is left to the
    /// ready process's reconcile.
    ///
    /// Any refusal is returned, and the caller fails start-up retryably: a
    /// store that refused the withdrawal installs no writer, so nothing can
    /// commit ahead of it on a later attempt. Command locators are redb rows
    /// complete at readiness (ADR-0420), so nothing is awaited before it
    /// writes.
    pub(crate) fn withdraw_proposed_before_serving(
        &self,
        shared_ports: &riffdb_storage_redb::RedbSharedPorts,
    ) -> Result<(), StorageError> {
        use riffdb_storage_api::OnlineMigrationPhaseV1 as Phase;
        let unavailable = || StorageError::new(StorageErrorKind::Unavailable, None);
        let receipt = {
            let Ok(slot) = self.storage.read() else {
                return Err(unavailable());
            };
            // No ordinary store (an offline operation owns it): no online
            // receipt can be in flight.
            let Ok(storage) = slot.ordinary_ref() else {
                return Ok(());
            };
            storage.active_online_contract_migration_receipt()?
        };
        let Some(receipt) = receipt else {
            return Ok(());
        };
        match receipt.current_phase() {
            Phase::Proposed => {
                #[cfg(feature = "test-fixtures")]
                if std::env::var_os("RIFFDB_TEST_REFUSE_STARTUP_WITHDRAWAL").is_some() {
                    return Err(unavailable());
                }
                // ADR-0380 decisions 13 & 16: under a control plane, admission
                // is closed at startup until Raft designates this node. Defer
                // withdrawal to `spawn_proposed_withdrawal` so a deposed
                // primary does not fork its store past `P` before learning a
                // prepared follower took over at `C`.
                if crate::control_plane_host::hosted()
                    && !crate::control_plane_host::current_admission()
                        .is_some_and(|admission| admission.admit().is_ok())
                {
                    return Ok(());
                }
                let build = crate::maintenance_driver::contract_migration_backup_build_metadata()
                    .map_err(|_| unavailable())?;
                match self.reconcile_online_migration_after_reopen(shared_ports, &build)? {
                    // The reconcile keeps a refused withdrawal `Proposed`.
                    Some(still) if still.current_phase() == Phase::Proposed => Err(unavailable()),
                    _ => Ok(()),
                }
            }
            Phase::Backfilling | Phase::Paused | Phase::CatchingUp => {
                let _receipt_guard = self
                    .storage
                    .lock_online_receipt()
                    .map_err(|_| unavailable())?;
                let slot = self.storage.read().map_err(|_| unavailable())?;
                let maintenance = slot.ordinary_ref().map_err(|_| unavailable())?;
                let operation_id = receipt.operation_id();
                if riffdb_storage_redb::RedbOnlineMigrationController::proposal_audit_intents(
                    maintenance,
                    operation_id,
                )?
                .is_empty()
                {
                    return Ok(());
                }
                riffdb_storage_redb::RedbOnlineMigrationController::commit_proposal_audit_intents_on_store(
                    maintenance,
                    shared_ports,
                    operation_id,
                )
                .map(|_| ())
            }
            _ => Ok(()),
        }
    }

    /// Reconciles a persisted online migration receipt after `v1` reopens.
    ///
    /// Reconciliation rewrites the receipt, so it holds the online receipt
    /// lock like every other mutator (`F-143`).
    pub(crate) fn reconcile_online_migration_after_reopen(
        &self,
        shared_ports: &riffdb_storage_redb::RedbSharedPorts,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<Option<riffdb_storage_api::OnlineContractMigrationReceiptV1>, StorageError> {
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::BeforeStartupReconcile,
            None,
        );
        let unavailable = || StorageError::new(StorageErrorKind::Unavailable, None);
        let _receipt_guard = self
            .storage
            .lock_online_receipt()
            .map_err(|_| unavailable())?;
        let slot = self.storage.read().map_err(|_| unavailable())?;
        let maintenance = slot.ordinary_ref().map_err(|_| unavailable())?;
        // ADR-0380 decisions 13 & 16: under a control plane, a primary
        // restarting with a `Proposed` receipt must not write a withdrawal row
        // at `P + 1` before control-plane admission confirms it is still the
        // designated primary; otherwise a deposed primary would fork its own
        // history past `P` before learning a prepared follower took over at `C`.
        if crate::control_plane_host::hosted()
            && !crate::control_plane_host::current_admission()
                .is_some_and(|admission| admission.admit().is_ok())
            && let Some(receipt) = maintenance.active_online_contract_migration_receipt()?
            && receipt.current_phase() == riffdb_storage_api::OnlineMigrationPhaseV1::Proposed
        {
            return Ok(Some(receipt));
        }
        riffdb_storage_redb::RedbOnlineMigrationController::reconcile_after_reopen(
            maintenance,
            shared_ports,
            build,
        )
    }

    /// Aborts the replicated online-migration `Prepare` rows that a promotion
    /// left without a local owner (`MIG-023`).
    ///
    /// Primary startup does this inside its reconciliation; a live promotion
    /// calls it once the promoted store serves as a primary.
    pub(crate) fn abort_unowned_online_migration_prepares(
        &self,
        shared_ports: &riffdb_storage_redb::RedbSharedPorts,
    ) -> Result<usize, StorageError> {
        let unavailable = || StorageError::new(StorageErrorKind::Unavailable, None);
        let _receipt_guard = self
            .storage
            .lock_online_receipt()
            .map_err(|_| unavailable())?;
        let slot = self.storage.read().map_err(|_| unavailable())?;
        let maintenance = slot.ordinary_ref().map_err(|_| unavailable())?;
        riffdb_storage_redb::RedbOnlineMigrationController::abort_unowned_prepares(
            maintenance,
            shared_ports,
        )
    }

    /// Clones the external maintenance-storage authority for the daemon driver.
    pub(crate) fn storage(&self) -> SharedMaintenanceStorage {
        self.storage.clone()
    }

    /// Narrows maintenance authority to exact migration-receipt observation.
    pub(crate) fn installation_migration_receipts(&self) -> InstallationMigrationReceiptReader {
        InstallationMigrationReceiptReader::new(self.storage.receipts().clone())
    }

    /// Releases the exact retained process lease after the database is ready.
    pub(crate) fn finish_migration(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), ()> {
        let maintenance_slot = self.storage.read().map_err(|_| ())?;
        let maintenance = maintenance_slot.ordinary_ref().map_err(|_| ())?;
        let receipt = read_any_contract_migration_receipt(maintenance, operation_id)
            .map_err(|_| ())?
            .ok_or(())?;
        if !receipt.current_phase().is_terminal() {
            return Err(());
        }
        let res = self
            .migration_exclusion
            .release(MigrationProcessOwner {
                database_id: receipt.database_id(),
                operation_id,
            })
            .map_err(|_| ());
        if let Ok(mut epoch) = self.cutover_finished.0.lock() {
            *epoch = epoch.wrapping_add(1);
            self.cutover_finished.1.notify_all();
        }
        res
    }

    /// Re-claims process migration exclusion on startup when resuming an
    /// active online contract migration (`ADR-0352`, `MIG-021`).
    pub(crate) fn claim_resumed_online_migration(
        &self,
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), ()> {
        let lease = self
            .migration_exclusion
            .claim(database_id, operation_id)
            .map_err(|_| ())?;
        lease.retain();
        Ok(())
    }

    /// Resumes catch-up for a migration whose proposal start-up withdrew
    /// after the process was already serving: claims it and asks the driver
    /// to start its worker, as an accepted online apply does.
    pub(crate) fn resume_withdrawn_online_migration(
        &self,
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), ()> {
        self.claim_resumed_online_migration(database_id, operation_id)?;
        let (ready, start_ready) = tokio::sync::oneshot::channel();
        let _ = ready.send(());
        self.triggers
            .try_send(MaintenanceTrigger::OnlineContractMigrationApply {
                operation_id,
                start_ready,
            })
            .map_err(|_| ())
    }
}

impl fmt::Debug for MaintenanceController {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MaintenanceController([PRIVATE_AUTHORITY])")
    }
}

struct ServerOfflineMaintenanceCoordinator {
    start: terminal_release::OfflineStartExecutor,
    storage: SharedMaintenanceStorage,
    observation: BlockingPortExecutor<
        AuthorizedOfflineMaintenanceObservation,
        Option<OfflineMaintenanceOperationObservation>,
        OfflineMaintenanceObservationPortError,
    >,
}

type ContractMigrationLineageResolution = Option<(
    Option<ContractMigrationOperationId>,
    riffdb_types::ContractLineage,
)>;

struct ServerPromotionReceiptLossAcknowledgement {
    acknowledge: terminal_release::AcknowledgementExecutor,
    storage: SharedMaintenanceStorage,
}

impl riffdb_service::PromotionReceiptLossAcknowledgementPort
    for ServerPromotionReceiptLossAcknowledgement
{
    fn reserve_acknowledgement(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, riffdb_service::PromotionReceiptLossAcknowledgementPermit, PortAdmissionError>
    {
        let reservation = self.acknowledge.reserve(control).map(|first| {
            terminal_release::TerminalReleaseStartPermit {
                first,
                executor: self.acknowledge.clone(),
                storage: self.storage.clone(),
            }
            .boxed()
        });
        Box::pin(async move { reservation })
    }
}

impl fmt::Debug for ServerPromotionReceiptLossAcknowledgement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerPromotionReceiptLossAcknowledgement([EXCLUSIVE_OWNER])")
    }
}

/// Runs the acknowledgement on the installed owner under its exclusive slot
/// lock. A slot held by a finished online task was already waited for by
/// [`terminal_release::attempt_slot_writer`]; any other holder is not waited
/// for. The owner re-takes its retired ledger join first: a busy owner or
/// unavailable storage is retryable with nothing written; a ledger that
/// cannot be joined (a contradictory or unresolved receipt, or failed
/// custody) is the typed refusal, with nothing written and readiness and the
/// finding unchanged; and a failure after the record was renamed into place
/// is an unknown outcome. A replay never writes.
fn acknowledge_promotion_receipt_loss(
    controller: &MaintenanceController,
    mode: riffdb_service::PromotionReceiptLossAcknowledgementMode,
) -> Result<
    riffdb_service::AcknowledgePromotionReceiptLossResult,
    riffdb_service::PromotionReceiptLossAcknowledgementPortError,
> {
    use riffdb_service::{
        AcknowledgePromotionReceiptLossResult as Outcome,
        PromotionReceiptLossAcknowledgementMode as Mode,
        PromotionReceiptLossAcknowledgementPortError as PortError,
    };
    use riffdb_storage_redb::{
        PromotionReceiptLossAcknowledgementFailureV1 as Failure,
        PromotionReceiptLossAcknowledgementModeV1 as StoredMode,
        PromotionReceiptLossAcknowledgementV1 as Stored,
    };
    let _custody = controller
        .storage
        .custody()
        .try_acquire(riffdb_service::MaintenanceBusyV1::startup_or_recovery())
        .map_err(|_| PortError::Unavailable)?;
    let mut slot = controller
        .storage
        .try_write()
        .map_err(|_| PortError::Unavailable)?;
    let mut owner = slot.ordinary_mut().map_err(|_| PortError::Unavailable)?;
    let mode = match mode {
        Mode::Acknowledge => StoredMode::Acknowledge,
        Mode::Replay => StoredMode::Replay,
    };
    match owner.acknowledge_joined_promotion_receipt_loss(mode) {
        Ok(Stored::Acknowledged) => Ok(Outcome::Acknowledged),
        Ok(Stored::AlreadyAcknowledged) => Ok(Outcome::AlreadyAcknowledged),
        Ok(Stored::ReceiptPresent) => Ok(Outcome::ReceiptPresent),
        Ok(Stored::NoRetiredPromotion) => Ok(Outcome::NoRetiredPromotion),
        Ok(Stored::NotRecorded) => Err(PortError::NotRecorded),
        Err(Failure::Unavailable) => Err(PortError::Unavailable),
        Err(Failure::LedgerConflict) => Ok(Outcome::RefusedLedgerConflict),
        Err(Failure::OutcomeUnknown) => Err(PortError::OutcomeUnknown),
    }
}

struct ServerContractMigrationCoordinator {
    lineage: BlockingPortExecutor<
        Option<ContractMigrationOperationId>,
        ContractMigrationLineageResolution,
        ContractMigrationObservationPortError,
    >,
    start: terminal_release::MigrationStartExecutor,
    maintenance: SharedMaintenanceStorage,
    observation: BlockingPortExecutor<
        AuthorizedContractMigrationObservation,
        Option<ContractMigrationOperationObservation>,
        ContractMigrationObservationPortError,
    >,
    control: BlockingPortExecutor<
        AuthorizedContractMigrationControl,
        Option<ContractMigrationOperationObservation>,
        ContractMigrationControlPortError,
    >,
}

struct ServerRecoveryOfflineMaintenanceCoordinator {
    restore: BlockingPortExecutor<
        RecoveryOfflineMaintenanceRestore,
        OfflineMaintenanceStartResult,
        RecoveryOfflineMaintenancePortError,
    >,
}

struct ServerRestoreRetryOfflineMaintenanceCoordinator {
    restore: BlockingPortExecutor<
        AuthorizedRestoreRetryStart,
        OfflineMaintenanceStartResult,
        OfflineMaintenanceStartPortError,
    >,
}

impl ServerRestoreRetryOfflineMaintenanceCoordinator {
    fn new(
        controller: MaintenanceController,
        driver: &BlockingPortDriver,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Self {
        let restore = driver.executor(move |request| {
            admit_restore_retry(&controller, operation_id, input_hash, request)
        });
        Self { restore }
    }
}

impl RestoreRetryOfflineMaintenanceCoordinatorPort
    for ServerRestoreRetryOfflineMaintenanceCoordinator
{
    fn reserve_restore(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, RestoreRetryOfflineMaintenancePermit, PortAdmissionError> {
        let reservation = self.restore.reserve(control);
        Box::pin(async move { reservation })
    }
}

impl fmt::Debug for ServerRestoreRetryOfflineMaintenanceCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerRestoreRetryOfflineMaintenanceCoordinator([EXACT_RESTORE])")
    }
}

impl ServerRecoveryOfflineMaintenanceCoordinator {
    fn new(controller: MaintenanceController, driver: &BlockingPortDriver) -> Self {
        let restore = driver.executor(move |request| admit_recovery_restore(&controller, request));
        Self { restore }
    }
}

impl RecoveryOfflineMaintenanceCoordinatorPort for ServerRecoveryOfflineMaintenanceCoordinator {
    fn reserve_restore(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, RecoveryOfflineMaintenanceRestorePermit, PortAdmissionError> {
        let reservation = self.restore.reserve(control);
        Box::pin(async move { reservation })
    }
}

impl fmt::Debug for ServerRecoveryOfflineMaintenanceCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerRecoveryOfflineMaintenanceCoordinator([STAGED_ONLY])")
    }
}

impl ServerOfflineMaintenanceCoordinator {
    fn new(controller: MaintenanceController, driver: &BlockingPortDriver) -> Self {
        let observation_controller = controller.clone();
        let storage = controller.storage.clone();
        let start =
            driver.executor(move |attempt| terminal_release::attempt_start(&controller, attempt));
        let observation = driver
            .executor(move |request| status::observe_receipt(&observation_controller, request));
        Self {
            start,
            storage,
            observation,
        }
    }
}

impl OfflineMaintenanceCoordinatorPort for ServerOfflineMaintenanceCoordinator {
    fn reserve_start(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, OfflineMaintenanceStartPermit, PortAdmissionError> {
        let reservation = self.start.reserve(control).map(|first| {
            terminal_release::TerminalReleaseStartPermit {
                first,
                executor: self.start.clone(),
                storage: self.storage.clone(),
            }
            .boxed()
        });
        Box::pin(async move { reservation })
    }

    fn reserve_observation(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, OfflineMaintenanceObservationPermit, PortAdmissionError> {
        let reservation = self.observation.reserve(control);
        Box::pin(async move { reservation })
    }
}

impl fmt::Debug for ServerOfflineMaintenanceCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerOfflineMaintenanceCoordinator([RECEIPT_BACKED])")
    }
}

impl ServerContractMigrationCoordinator {
    fn new(
        controller: MaintenanceController,
        driver: &BlockingPortDriver,
        storage: SharedRedbOperationalPorts,
    ) -> Self {
        let lineage_controller = controller.clone();
        let lineage_storage = storage.clone();
        let observation_controller = controller.clone();
        let control_controller = controller.clone();
        let control_storage = storage.clone();
        let maintenance = controller.storage.clone();
        let start = driver.executor(move |attempt| {
            terminal_release::attempt_migration_start(&controller, &storage, attempt)
        });
        let lineage = driver.executor(move |operation_id| {
            status::resolve_contract_migration_lineage(
                &lineage_controller,
                &lineage_storage,
                operation_id,
            )
        });
        let observation = driver.executor(move |request| {
            status::observe_contract_migration(&observation_controller, request)
        });
        let control = driver.executor(move |request| {
            control_contract_migration(&control_controller, &control_storage, request)
        });
        Self {
            lineage,
            start,
            maintenance,
            observation,
            control,
        }
    }
}

impl ContractMigrationCoordinatorPort for ServerContractMigrationCoordinator {
    fn resolve_operation_lineage(
        &self,
        operation_id: Option<ContractMigrationOperationId>,
        control: &RequestControl,
    ) -> PortFuture<
        '_,
        Option<(
            Option<ContractMigrationOperationId>,
            riffdb_types::ContractLineage,
        )>,
        ContractMigrationObservationPortError,
    > {
        let permit = self.lineage.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| ContractMigrationObservationPortError::Unavailable)?;
            let receipt = permit
                .submit(operation_id)
                .map_err(|_| ContractMigrationObservationPortError::Unavailable)?;
            receipt
                .completion()
                .await
                .map_err(|_| ContractMigrationObservationPortError::Unavailable)?
        })
    }

    fn reserve_start(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, ContractMigrationStartPermit, PortAdmissionError> {
        let reservation = self.start.reserve(control).map(|first| {
            terminal_release::TerminalReleaseStartPermit {
                first,
                executor: self.start.clone(),
                storage: self.maintenance.clone(),
            }
            .boxed()
        });
        Box::pin(async move { reservation })
    }

    fn reserve_observation(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, ContractMigrationObservationPermit, PortAdmissionError> {
        let reservation = self.observation.reserve(control);
        Box::pin(async move { reservation })
    }

    fn reserve_control(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, ContractMigrationControlPermit, PortAdmissionError> {
        let reservation = self.control.reserve(control);
        Box::pin(async move { reservation })
    }
}

impl fmt::Debug for ServerContractMigrationCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerContractMigrationCoordinator([RECEIPT_BACKED])")
    }
}

fn admit_contract_migration_start(
    controller: &MaintenanceController,
    storage: &SharedRedbOperationalPorts,
    start: AuthorizedContractMigrationStart,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let (
        kind,
        request_id,
        ingress,
        operation_id,
        input_hash,
        artifacts,
        apply_offline,
        authorization,
    ) = match start {
        AuthorizedContractMigrationStart::Check {
            request_id,
            ingress,
            request,
            authorization,
        } => (
            ContractMigrationOperationKind::Check,
            request_id,
            ingress,
            request.operation_id(),
            request.input_hash(),
            request.artifacts().clone(),
            false,
            authorization,
        ),
        AuthorizedContractMigrationStart::Apply {
            request_id,
            ingress,
            request,
            authorization,
        } => (
            ContractMigrationOperationKind::Apply,
            request_id,
            ingress,
            request.operation_id(),
            request.input_hash(),
            request.artifacts().clone(),
            request.offline(),
            authorization,
        ),
    };
    let expected_policy = ContractMigrationAuthorizationRequest::start(
        operation_id,
        match kind {
            ContractMigrationOperationKind::Check => {
                riffdb_policy::ContractMigrationPolicyOperation::Check
            }
            ContractMigrationOperationKind::Apply => {
                riffdb_policy::ContractMigrationPolicyOperation::Apply
            }
        },
        artifacts.lineage().clone(),
        input_hash,
    );
    if authorization.request() != &expected_policy {
        return Err(ContractMigrationStartPortError::Integrity);
    }
    // ADR-0389 Amendment 2: a repeat is answered from its published receipt
    // and artifacts before the slot is consulted.
    if let Some(answer) = answer_contract_migration_repeat(
        controller,
        kind,
        operation_id,
        input_hash,
        &artifacts,
        apply_offline,
    ) {
        return answer;
    }

    // ADR-0389 decision 6 & 8: acquire custody BEFORE online_receipt_lock and
    // slot (fixed lock order). Any active custody holder refuses the start as
    // Busy naming that holder without waiting.
    let mut custody_guard = Some(
        controller
            .storage
            .custody()
            .try_acquire(riffdb_service::MaintenanceBusyV1::contract_migration(
                operation_id,
            ))
            .map_err(ContractMigrationStartPortError::Busy)?,
    );
    let _receipt_guard = controller
        .storage
        .lock_online_receipt()
        .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    let maintenance_slot = match controller.storage.try_read() {
        Ok(slot) => slot,
        Err(std::sync::TryLockError::WouldBlock) => {
            // Custody is already held exclusively, so any concurrent slot
            // writer holds it only for a single bounded record (vote,
            // acknowledgement, or offline activation).
            controller
                .storage
                .read()
                .map_err(|_| ContractMigrationStartPortError::Integrity)?
        }
        Err(std::sync::TryLockError::Poisoned(_)) => {
            return Err(ContractMigrationStartPortError::Integrity);
        }
    };
    let maintenance = maintenance_slot
        .ordinary_ref()
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
    if let Some(existing) = read_any_contract_migration_receipt(maintenance, operation_id)
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?
    {
        if kind == ContractMigrationOperationKind::Apply
            && controller.lifecycle.online_execution_enabled()
        {
            let existing_is_online = maintenance
                .read_online_contract_migration_receipt(operation_id)
                .map_err(|_| ContractMigrationStartPortError::Unavailable)?
                .is_some();
            if existing_is_online == apply_offline {
                return Err(ContractMigrationStartPortError::InputMismatch);
            }
        }
        return resolve_existing_contract_migration(
            maintenance,
            kind,
            input_hash,
            &artifacts,
            existing,
        );
    }
    let active_hash = CatalogRepository::read_active_catalog(storage)
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?
        .map(|active| active.bundle_hash())
        .ok_or(ContractMigrationStartPortError::Integrity)?;
    let operation_artifacts = RedbMaintenanceStorage::contract_migration_operation_artifacts(
        artifacts.candidate_bundle(),
        artifacts.migration_bundle(),
    )
    .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    if active_hash == artifacts.candidate_hash() {
        if kind != ContractMigrationOperationKind::Apply {
            return Err(ContractMigrationStartPortError::AlreadyAppliedMismatch);
        }
        return resolve_already_applied_contract_migration(
            maintenance,
            storage,
            authorization.database_id(),
            input_hash,
            &artifacts,
            operation_artifacts,
        );
    }
    if active_hash != artifacts.parent_hash() {
        return Err(ContractMigrationStartPortError::AlreadyAppliedMismatch);
    }
    if !controller.lifecycle.maintenance_start_available() {
        return Err(controller.busy_for_unavailable_start().map_or(
            ContractMigrationStartPortError::Unavailable,
            ContractMigrationStartPortError::Busy,
        ));
    }

    let migration_lease = controller
        .migration_exclusion
        .claim(authorization.database_id(), operation_id)
        .map_err(|active| {
            active.map_or(ContractMigrationStartPortError::Unavailable, |owner| {
                ContractMigrationStartPortError::Busy(
                    riffdb_service::MaintenanceBusyV1::contract_migration(owner.operation_id),
                )
            })
        })?;

    let durable_artifacts = ContractMigrationArtifactsV1::new(
        artifacts.parent_hash(),
        artifacts.candidate_hash(),
        artifacts.migration_hash(),
    );
    let principal = AuditPrincipalV1::new(
        authorization.principal_id().clone(),
        authorization.actor_kind(),
        authorization.authorizing_capability_id(),
        authorization.authorizing_capability_revision(),
    );
    let admission = ContractMigrationAdmissionV1::new(
        principal,
        authorization.obligations().validated_approval().cloned(),
        request_id,
        current_timestamp().ok_or(ContractMigrationStartPortError::Unavailable)?,
        ingress,
    );
    if kind == ContractMigrationOperationKind::Apply
        && !apply_offline
        && controller.lifecycle.online_execution_enabled()
    {
        let online_receipt = riffdb_storage_api::OnlineContractMigrationReceiptV1::accept(
            authorization.database_id(),
            operation_id,
            input_hash,
            durable_artifacts,
            operation_artifacts,
            admission,
        );
        maintenance
            .accept_online_contract_migration(
                &online_receipt,
                artifacts.candidate_bundle(),
                artifacts.migration_bundle(),
            )
            .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
        let compat = online_receipt_to_compat_v1(&online_receipt)
            .map_err(|_| ContractMigrationStartPortError::Integrity)?;
        let (start_ready, ready) = oneshot::channel();
        let trigger = MaintenanceTrigger::OnlineContractMigrationApply {
            operation_id,
            start_ready: ready,
        };
        if let Err(error) = controller.triggers.try_send(trigger) {
            drop(error.into_inner());
            return Err(ContractMigrationStartPortError::OutcomeUnknown);
        }
        let result = contract_migration_start_result(
            ContractMigrationStartDisposition::Accepted,
            maintenance,
            &compat,
        );
        drop(maintenance_slot);
        drop(_receipt_guard);
        drop(custody_guard);
        let _ = start_ready.send(());
        migration_lease.retain();
        return result;
    }

    let receipt = ContractMigrationReceiptV1::from_canonical_parts_for_operation(
        match kind {
            ContractMigrationOperationKind::Check => ContractMigrationOperationKindV1::Check,
            ContractMigrationOperationKind::Apply => ContractMigrationOperationKindV1::Apply,
        },
        authorization.database_id(),
        operation_id,
        input_hash,
        durable_artifacts,
        operation_artifacts,
        admission,
        None,
        None,
        None,
        vec![ContractMigrationReceiptTransitionV1::phase(
            ContractMigrationReceiptPhaseV1::Accepted,
        )],
    )
    .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    maintenance
        .accept_contract_migration(
            &receipt,
            artifacts.candidate_bundle(),
            artifacts.migration_bundle(),
        )
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?;

    match kind {
        ContractMigrationOperationKind::Check => {
            run_contract_migration_check(maintenance, storage, artifacts, receipt)
        }
        ContractMigrationOperationKind::Apply => {
            if controller.lifecycle.begin_migration(operation_id).is_err() {
                controller.lifecycle.fail_migration_closed(operation_id);
                return Err(ContractMigrationStartPortError::OutcomeUnknown);
            }
            let (start_ready, ready) = oneshot::channel();
            let trigger = MaintenanceTrigger::ContractMigrationApply {
                operation_id,
                start_ready: ready,
                custody: custody_guard.take(),
            };
            if let Err(error) = controller.triggers.try_send(trigger) {
                custody_guard = error.into_inner().take_custody();
                controller.lifecycle.fail_migration_closed(operation_id);
                drop(maintenance_slot);
                drop(_receipt_guard);
                drop(custody_guard);
                return Err(ContractMigrationStartPortError::OutcomeUnknown);
            }
            let result = contract_migration_start_result(
                ContractMigrationStartDisposition::Accepted,
                maintenance,
                &receipt,
            );
            drop(maintenance_slot);
            drop(_receipt_guard);
            let _ = start_ready.send(());
            migration_lease.retain();
            result
        }
    }
}

/// Answers a repeated migration start from the receipt and artifacts already
/// published for its operation, made durable first, as the slot path would
/// answer it. `None` sends the start down the slot path: nothing is
/// published yet, or the read or the directory sync failed.
fn answer_contract_migration_repeat(
    controller: &MaintenanceController,
    kind: ContractMigrationOperationKind,
    operation_id: ContractMigrationOperationId,
    input_hash: ContractMigrationInputHash,
    artifacts: &riffdb_service::ContractMigrationArtifacts,
    apply_offline: bool,
) -> Option<Result<ContractMigrationStartResult, ContractMigrationStartPortError>> {
    let receipts = controller.storage.receipts();
    let read = receipts
        .read_contract_migration(operation_id)
        .ok()
        .flatten()?;
    // The rename a status read can report may still await its directory sync;
    // an answer to a start reports only a durable receipt.
    receipts.sync_published_migration(read.receipt()).ok()?;
    Some(resolve_published_contract_migration(
        controller,
        kind,
        input_hash,
        artifacts,
        apply_offline,
        read,
    ))
}

/// [`resolve_existing_contract_migration`] over a lock-free read. The reader
/// has checked both artifact files against the receipt's recorded length and
/// SHA-256, so comparing the request's artifacts with those records compares
/// the bytes.
fn resolve_published_contract_migration(
    controller: &MaintenanceController,
    kind: ContractMigrationOperationKind,
    input_hash: ContractMigrationInputHash,
    artifacts: &riffdb_service::ContractMigrationArtifacts,
    apply_offline: bool,
    read: riffdb_storage_redb::MaintenanceMigrationReadV1,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let (receipt, migration_bundle) = read.into_parts();
    let (receipt, online) = match receipt {
        riffdb_storage_redb::MaintenanceMigrationReceiptV1::Offline(receipt) => (receipt, None),
        riffdb_storage_redb::MaintenanceMigrationReceiptV1::Online(online) => (
            online_receipt_to_compat_v1(&online)
                .map_err(|_| ContractMigrationStartPortError::Integrity)?,
            Some(online),
        ),
    };
    if kind == ContractMigrationOperationKind::Apply
        && controller.lifecycle.online_execution_enabled()
        && online.is_some() == apply_offline
    {
        return Err(ContractMigrationStartPortError::InputMismatch);
    }
    let expected_kind = match kind {
        ContractMigrationOperationKind::Check => ContractMigrationOperationKindV1::Check,
        ContractMigrationOperationKind::Apply => ContractMigrationOperationKindV1::Apply,
    };
    let expected_artifacts = ContractMigrationArtifactsV1::new(
        artifacts.parent_hash(),
        artifacts.candidate_hash(),
        artifacts.migration_hash(),
    );
    let requested = RedbMaintenanceStorage::contract_migration_operation_artifacts(
        artifacts.candidate_bundle(),
        artifacts.migration_bundle(),
    )
    .map_err(|_| ContractMigrationStartPortError::InputMismatch)?;
    if receipt.operation_kind() != expected_kind
        || receipt.input_hash() != input_hash
        || receipt.artifacts() != expected_artifacts
        || receipt.operation_artifacts() != requested
    {
        return Err(ContractMigrationStartPortError::InputMismatch);
    }
    let disposition = if receipt.current_phase().is_terminal() {
        ContractMigrationStartDisposition::Terminal
    } else {
        ContractMigrationStartDisposition::AlreadyAccepted
    };
    let lineage = status::bundle_lineage(&receipt, &migration_bundle)
        .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    let observation = observation_from_status(
        &status::MigrationStatus {
            receipt,
            online,
            lineage,
        },
        Default::default(),
    )
    .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    ContractMigrationStartResult::new(disposition, observation)
        .map_err(|_| ContractMigrationStartPortError::Integrity)
}

fn resolve_already_applied_contract_migration(
    maintenance: &RedbMaintenanceStorage,
    storage: &SharedRedbOperationalPorts,
    database_id: DatabaseId,
    input_hash: ContractMigrationInputHash,
    artifacts: &riffdb_service::ContractMigrationArtifacts,
    operation_artifacts: riffdb_storage_api::ContractMigrationOperationArtifactsV1,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let expected_artifacts = ContractMigrationArtifactsV1::new(
        artifacts.parent_hash(),
        artifacts.candidate_hash(),
        artifacts.migration_hash(),
    );
    let edge = storage
        .contract_migration_edge(artifacts.parent_hash())
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?
        .ok_or(ContractMigrationStartPortError::AlreadyAppliedMismatch)?;
    let record = edge.migration();
    if record.database_id() != database_id
        || record.input_hash() != input_hash
        || record.artifacts() != expected_artifacts
        || record.operation_artifacts() != operation_artifacts
    {
        return Err(ContractMigrationStartPortError::AlreadyAppliedMismatch);
    }
    let receipt = read_any_contract_migration_receipt(maintenance, record.operation_id())
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?
        .ok_or(ContractMigrationStartPortError::Integrity)?;
    let is_online_receipt = maintenance
        .read_online_contract_migration_receipt(record.operation_id())
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?
        .is_some();
    let backup_manifest_matches = receipt.backup_manifest().is_some_and(|manifest| {
        manifest.manifest_checksum() == record.source_backup_manifest()
            && manifest.database_id() == record.database_id()
            && if is_online_receipt {
                manifest.included_application_frontier() <= record.predecessor_frontier()
            } else {
                manifest.included_application_frontier() == record.predecessor_frontier()
            }
    });
    if receipt.database_id() != database_id
        || receipt.operation_kind() != ContractMigrationOperationKindV1::Apply
        || receipt.input_hash() != input_hash
        || receipt.artifacts() != expected_artifacts
        || receipt.operation_artifacts() != operation_artifacts
        || receipt.current_phase() != ContractMigrationReceiptPhaseV1::Succeeded
        || receipt.backup_name() != Some(record.source_backup_name())
        || !backup_manifest_matches
    {
        return Err(ContractMigrationStartPortError::Integrity);
    }
    contract_migration_start_result(
        ContractMigrationStartDisposition::AlreadyApplied,
        maintenance,
        &receipt,
    )
}

fn run_contract_migration_check(
    maintenance: &RedbMaintenanceStorage,
    storage: &SharedRedbOperationalPorts,
    artifacts: riffdb_service::ContractMigrationArtifacts,
    receipt: ContractMigrationReceiptV1,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let preflight_receipt = receipt
        .advance(ContractMigrationReceiptPhaseV1::Preflight)
        .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    maintenance
        .replace_contract_migration_receipt(&receipt, &preflight_receipt)
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
    let plan = ValidatedContractBundle::decode(artifacts.candidate_bundle())
        .ok()
        .and_then(|candidate| {
            MigrationBundleV1::decode(artifacts.migration_bundle())
                .ok()
                .and_then(|migration| {
                    ValidatedMigrationPlan::from_current_catalog_artifacts(
                        storage, candidate, migration,
                    )
                    .ok()
                })
        });
    let terminal = if let Some(plan) = plan {
        let active = plan.parent_bundle_hash();
        let preflight = storage
            .migration_preflight(active)
            .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
        match MigrationCoordinator::check(&plan, &preflight) {
            Ok(_) => preflight_receipt
                .advance(ContractMigrationReceiptPhaseV1::Succeeded)
                .map_err(|_| ContractMigrationStartPortError::Integrity)?,
            Err(finding) => preflight_receipt
                .fail(
                    ContractMigrationReceiptPhaseV1::FailedClosed,
                    classify_preflight_finding(finding),
                )
                .map_err(|_| ContractMigrationStartPortError::Integrity)?,
        }
    } else {
        preflight_receipt
            .fail(
                ContractMigrationReceiptPhaseV1::FailedClosed,
                ContractMigrationReceiptFailureV1::ArtifactMismatch,
            )
            .map_err(|_| ContractMigrationStartPortError::Integrity)?
    };
    maintenance
        .replace_contract_migration_receipt(&preflight_receipt, &terminal)
        .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
    contract_migration_start_result(
        ContractMigrationStartDisposition::Terminal,
        maintenance,
        &terminal,
    )
}

fn resolve_existing_contract_migration(
    maintenance: &RedbMaintenanceStorage,
    kind: ContractMigrationOperationKind,
    input_hash: ContractMigrationInputHash,
    artifacts: &riffdb_service::ContractMigrationArtifacts,
    receipt: ContractMigrationReceiptV1,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let expected_kind = match kind {
        ContractMigrationOperationKind::Check => ContractMigrationOperationKindV1::Check,
        ContractMigrationOperationKind::Apply => ContractMigrationOperationKindV1::Apply,
    };
    let expected_artifacts = ContractMigrationArtifactsV1::new(
        artifacts.parent_hash(),
        artifacts.candidate_hash(),
        artifacts.migration_hash(),
    );
    if receipt.operation_kind() != expected_kind
        || receipt.input_hash() != input_hash
        || receipt.artifacts() != expected_artifacts
    {
        return Err(ContractMigrationStartPortError::InputMismatch);
    }
    let (candidate, migration) =
        read_any_contract_migration_artifacts(maintenance, receipt.operation_id())
            .map_err(|_| ContractMigrationStartPortError::Unavailable)?;
    if candidate != artifacts.candidate_bundle() || migration != artifacts.migration_bundle() {
        return Err(ContractMigrationStartPortError::InputMismatch);
    }
    let disposition = if receipt.current_phase().is_terminal() {
        ContractMigrationStartDisposition::Terminal
    } else {
        ContractMigrationStartDisposition::AlreadyAccepted
    };
    contract_migration_start_result(disposition, maintenance, &receipt)
}

fn control_contract_migration(
    controller: &MaintenanceController,
    storage: &SharedRedbOperationalPorts,
    control: AuthorizedContractMigrationControl,
) -> Result<Option<ContractMigrationOperationObservation>, ContractMigrationControlPortError> {
    use riffdb_storage_api::OnlineMigrationPhaseV1 as O;
    use riffdb_storage_redb::RedbOnlineMigrationController;

    let (action, operation_id, authorization) = control.into_parts();
    let expected_policy_op = match action {
        ContractMigrationControlAction::Pause => {
            riffdb_policy::ContractMigrationPolicyOperation::Pause
        }
        ContractMigrationControlAction::Resume => {
            riffdb_policy::ContractMigrationPolicyOperation::Resume
        }
        ContractMigrationControlAction::Abort => {
            riffdb_policy::ContractMigrationPolicyOperation::Abort
        }
    };

    // ADR-0389 decision 8: Pause, Resume, and Abort conflict only with a role
    // change, startup/recovery, or an offline loan holding custody. Under an
    // online backup, scrub, or restore task's custody they proceed normally.
    check_control_custody(controller)?;

    // First inspect lineage and current online phase under maintenance lock.
    let mut current_phase = {
        let maintenance_slot = read_slot_for_control(controller)?;
        let maintenance = maintenance_slot
            .ordinary_ref()
            .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
        let Some(compat) = read_any_contract_migration_receipt(maintenance, operation_id)
            .map_err(|_| ContractMigrationControlPortError::Unavailable)?
        else {
            return Ok(None);
        };
        let lineage = receipt_lineage(maintenance, &compat)
            .map_err(|_| ContractMigrationControlPortError::Integrity)?;
        let expected = ContractMigrationAuthorizationRequest::control(
            Some(operation_id),
            expected_policy_op,
            lineage,
        );
        if authorization.request() != &expected {
            return Err(ContractMigrationControlPortError::Integrity);
        }
        let Some(online) = maintenance
            .read_online_contract_migration_receipt(operation_id)
            .map_err(|_| ContractMigrationControlPortError::Unavailable)?
        else {
            return Err(ContractMigrationControlPortError::InvalidState);
        };
        online.current_phase()
    };

    // ADR-0380 decision 12: pause and abort of a Proposed attempt are a
    // withdrawal the driver commits, then the pause or abort; the call
    // reports once the receipt has left the proposal. An attempt already
    // Activating completes its swap first.
    if current_phase == O::Proposed {
        match action {
            ContractMigrationControlAction::Pause => controller
                .request_cutover_withdrawal(operation_id, CutoverWithdrawalCause::Pause)?,
            ContractMigrationControlAction::Abort => controller
                .request_cutover_withdrawal(operation_id, CutoverWithdrawalCause::Abort)?,
            ContractMigrationControlAction::Resume => {}
        }
    }
    if matches!(current_phase, O::CuttingOver | O::Proposed | O::Activating) {
        current_phase =
            controller.wait_until_not_cutting_over(operation_id, Duration::from_secs(5))?;
    }

    match (action, current_phase) {
        (
            ContractMigrationControlAction::Pause,
            O::Snapshotting | O::Backfilling | O::CatchingUp,
        ) => {
            controller
                .stop_online_worker_if_matching(operation_id, OnlineWorkerStopReason::Pause)?;
            let saw_cutting_over = {
                check_control_custody(controller)?;
                let _receipt_guard = controller
                    .storage
                    .lock_online_receipt()
                    .map_err(|_| ContractMigrationControlPortError::Integrity)?;
                let maintenance_slot = read_slot_for_control(controller)?;
                let maintenance = maintenance_slot
                    .ordinary_ref()
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
                match maintenance
                    .read_online_contract_migration_receipt(operation_id)
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?
                {
                    Some(online)
                        if matches!(
                            online.current_phase(),
                            O::Snapshotting | O::Backfilling | O::CatchingUp
                        ) =>
                    {
                        RedbOnlineMigrationController::pause(maintenance, operation_id)
                            .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
                        false
                    }
                    Some(online) if online.current_phase() == O::CuttingOver => true,
                    _ => false,
                }
            };
            if saw_cutting_over {
                let _ =
                    controller.wait_until_not_cutting_over(operation_id, Duration::from_secs(5))?;
            }
        }
        (
            ContractMigrationControlAction::Pause,
            O::Paused
            | O::Complete
            | O::FailedClosed
            | O::Aborted
            | O::CuttingOver
            | O::Proposed
            | O::Activating,
        ) => {}
        (ContractMigrationControlAction::Resume, O::Paused) => {
            controller
                .stop_online_worker_if_matching(operation_id, OnlineWorkerStopReason::Pause)?;
            check_control_custody(controller)?;
            let _receipt_guard = controller
                .storage
                .lock_online_receipt()
                .map_err(|_| ContractMigrationControlPortError::Integrity)?;
            let maintenance_slot = read_slot_for_control(controller)?;
            let maintenance = maintenance_slot
                .ordinary_ref()
                .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
            let _ = RedbOnlineMigrationController::resume(maintenance, operation_id)
                .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
            let compat = read_any_contract_migration_receipt(maintenance, operation_id)
                .map_err(|_| ContractMigrationControlPortError::Unavailable)?
                .ok_or(ContractMigrationControlPortError::Integrity)?;
            let obs = contract_migration_observation(maintenance, &compat)
                .map_err(|_| ContractMigrationControlPortError::Integrity)?;
            let (start_ready, ready) = oneshot::channel();
            let trigger = MaintenanceTrigger::OnlineContractMigrationApply {
                operation_id,
                start_ready: ready,
            };
            if let Err(err) = controller.triggers.try_send(trigger) {
                drop(err.into_inner());
                return Err(ContractMigrationControlPortError::Unavailable);
            }
            drop(maintenance_slot);
            let _ = start_ready.send(());
            return Ok(Some(obs));
        }
        (
            ContractMigrationControlAction::Resume,
            O::Snapshotting | O::Backfilling | O::CatchingUp,
        ) => {
            // A Pause or Abort that gave up waiting is still pending and the
            // worker will honour it. Reporting this Resume as a successful
            // no-op would be contradicted moments later, and a Resume never
            // withdraws an Abort: return busy naming this migration (ADR-0389).
            if controller.has_unhonoured_online_stop_request(operation_id) {
                return Err(ContractMigrationControlPortError::Busy(
                    riffdb_service::MaintenanceBusyV1::contract_migration(operation_id),
                ));
            }
        }
        (
            ContractMigrationControlAction::Resume,
            O::CuttingOver | O::Proposed | O::Activating | O::Complete,
        ) => {}
        (ContractMigrationControlAction::Resume, O::FailedClosed | O::Aborted) => {
            return Err(ContractMigrationControlPortError::InvalidState);
        }
        (
            ContractMigrationControlAction::Abort,
            O::Snapshotting | O::Backfilling | O::Paused | O::CatchingUp,
        ) => {
            controller
                .stop_online_worker_if_matching(operation_id, OnlineWorkerStopReason::Abort)?;
            let shared_ports = storage.shared_read_ports();
            let mut aborted_now = false;
            let mut saw_cutting_over = false;
            {
                check_control_custody(controller)?;
                let _receipt_guard = controller
                    .storage
                    .lock_online_receipt()
                    .map_err(|_| ContractMigrationControlPortError::Integrity)?;
                let maintenance_slot = read_slot_for_control(controller)?;
                let maintenance = maintenance_slot
                    .ordinary_ref()
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
                if let Some(online) = maintenance
                    .read_online_contract_migration_receipt(operation_id)
                    .map_err(|_| ContractMigrationControlPortError::Unavailable)?
                {
                    if !online.current_phase().is_terminal()
                        && online.current_phase() != O::CuttingOver
                    {
                        RedbOnlineMigrationController::abort(
                            maintenance,
                            &shared_ports,
                            operation_id,
                        )
                        .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
                        aborted_now = true;
                    } else if online.current_phase() == O::CuttingOver {
                        saw_cutting_over = true;
                    } else if online.current_phase() == O::Aborted {
                        // The stopped worker recorded the abort itself (`F-143`).
                        aborted_now = true;
                    }
                }
            }
            if aborted_now {
                let _ = controller.finish_migration(operation_id);
            } else if saw_cutting_over {
                let _ =
                    controller.wait_until_not_cutting_over(operation_id, Duration::from_secs(5))?;
            }
        }
        (
            ContractMigrationControlAction::Abort,
            O::Aborted
            | O::Complete
            | O::FailedClosed
            | O::CuttingOver
            | O::Proposed
            | O::Activating,
        ) => {}
    }

    let maintenance_slot = read_slot_for_control(controller)?;
    let maintenance = maintenance_slot
        .ordinary_ref()
        .map_err(|_| ContractMigrationControlPortError::Unavailable)?;
    let Some(compat) = read_any_contract_migration_receipt(maintenance, operation_id)
        .map_err(|_| ContractMigrationControlPortError::Unavailable)?
    else {
        return Ok(None);
    };
    contract_migration_observation(maintenance, &compat)
        .map(Some)
        .map_err(|_| ContractMigrationControlPortError::Integrity)
}

fn check_control_custody(
    controller: &MaintenanceController,
) -> Result<(), ContractMigrationControlPortError> {
    if let Some(holder) = controller.storage.custody().current()
        && MaintenanceCustody::holder_conflicts_with_control(holder)
    {
        return Err(ContractMigrationControlPortError::Busy(holder));
    }
    Ok(())
}

fn read_slot_for_control(
    controller: &MaintenanceController,
) -> Result<
    std::sync::RwLockReadGuard<'_, SourceOfflineStorageSlotV1>,
    ContractMigrationControlPortError,
> {
    check_control_custody(controller)?;
    match controller.storage.try_read() {
        Ok(slot) => Ok(slot),
        Err(std::sync::TryLockError::WouldBlock) => {
            check_control_custody(controller)?;
            // Any remaining writer that does not hold conflicting custody
            // holds the slot only for a single bounded receipt write or vote.
            controller
                .storage
                .read()
                .map_err(|_| ContractMigrationControlPortError::Integrity)
        }
        Err(std::sync::TryLockError::Poisoned(_)) => {
            Err(ContractMigrationControlPortError::Integrity)
        }
    }
}

fn receipt_lineage(
    maintenance: &RedbMaintenanceStorage,
    receipt: &ContractMigrationReceiptV1,
) -> Result<riffdb_types::ContractLineage, ContractMigrationObservationPortError> {
    let (_, migration) = read_any_contract_migration_artifacts(maintenance, receipt.operation_id())
        .map_err(|_| ContractMigrationObservationPortError::Unavailable)?;
    status::bundle_lineage(receipt, &migration)
}

fn read_any_contract_migration_receipt(
    maintenance: &RedbMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
) -> Result<Option<ContractMigrationReceiptV1>, StorageError> {
    if let Some(offline) = maintenance.read_contract_migration_receipt(operation_id)? {
        return Ok(Some(offline));
    }
    let Some(online) = maintenance.read_online_contract_migration_receipt(operation_id)? else {
        return Ok(None);
    };
    online_receipt_to_compat_v1(&online)
        .map(Some)
        .map_err(|_| StorageError::new(StorageErrorKind::CorruptData, None))
}

fn read_any_contract_migration_artifacts(
    maintenance: &RedbMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
) -> Result<(Vec<u8>, Vec<u8>), StorageError> {
    if maintenance
        .read_online_contract_migration_receipt(operation_id)?
        .is_some()
    {
        return maintenance.read_online_contract_migration_artifacts(operation_id);
    }
    maintenance.read_contract_migration_artifacts(operation_id)
}

pub(crate) fn online_receipt_to_compat_v1(
    online: &riffdb_storage_api::OnlineContractMigrationReceiptV1,
) -> Result<ContractMigrationReceiptV1, riffdb_storage_api::StorageValueError> {
    use riffdb_storage_api::ContractMigrationReceiptPhaseV1 as P;
    use riffdb_storage_api::ContractMigrationReceiptTransitionV1 as T;
    use riffdb_storage_api::OnlineMigrationPhaseV1 as O;

    let transitions = match online.current_phase() {
        O::Snapshotting => {
            if online.backup_name().is_some() {
                vec![
                    T::phase(P::Accepted),
                    T::phase(P::Draining),
                    T::phase(P::Preflight),
                    T::phase(P::BackupPublished),
                    T::phase(P::Staging),
                ]
            } else {
                vec![T::phase(P::Accepted)]
            }
        }
        O::Paused => {
            if online.backup_name().is_some() {
                vec![
                    T::phase(P::Accepted),
                    T::phase(P::Draining),
                    T::phase(P::Preflight),
                    T::phase(P::BackupPublished),
                    T::phase(P::Staging),
                    T::phase(P::Transforming),
                ]
            } else {
                vec![T::phase(P::Accepted)]
            }
        }
        O::Backfilling => vec![
            T::phase(P::Accepted),
            T::phase(P::Draining),
            T::phase(P::Preflight),
            T::phase(P::BackupPublished),
            T::phase(P::Staging),
            T::phase(P::Transforming),
        ],
        O::CatchingUp => vec![
            T::phase(P::Accepted),
            T::phase(P::Draining),
            T::phase(P::Preflight),
            T::phase(P::BackupPublished),
            T::phase(P::Staging),
            T::phase(P::Transforming),
            T::phase(P::RebuildingProjections),
            T::phase(P::ValidatingStage),
        ],
        // The proposal phases report as the final phase until status names
        // them (ADR-0380 decision 17).
        O::CuttingOver | O::Proposed | O::Activating => vec![
            T::phase(P::Accepted),
            T::phase(P::Draining),
            T::phase(P::Preflight),
            T::phase(P::BackupPublished),
            T::phase(P::Staging),
            T::phase(P::Transforming),
            T::phase(P::RebuildingProjections),
            T::phase(P::ValidatingStage),
            T::phase(P::Publishing),
        ],
        O::Complete => vec![
            T::phase(P::Accepted),
            T::phase(P::Draining),
            T::phase(P::Preflight),
            T::phase(P::BackupPublished),
            T::phase(P::Staging),
            T::phase(P::Transforming),
            T::phase(P::RebuildingProjections),
            T::phase(P::ValidatingStage),
            T::phase(P::Publishing),
            T::phase(P::ValidatingPublished),
            T::phase(P::Succeeded),
        ],
        O::FailedClosed => {
            let failure = online
                .failure()
                .unwrap_or(ContractMigrationReceiptFailureV1::InvalidPredecessor);
            vec![T::phase(P::Accepted), T::failed(P::FailedClosed, failure)]
        }
        // Only an operator abort records `Aborted`, and it stores no class
        // (ADR-0388 decisions 2 and 3). A stored class beside it is outside
        // the closed shape and fails closed.
        O::Aborted => {
            if online.failure().is_some() {
                return Err(riffdb_storage_api::StorageValueError::InvalidShape);
            }
            vec![
                T::phase(P::Accepted),
                T::failed(
                    P::FailedClosed,
                    ContractMigrationReceiptFailureV1::OperatorAborted,
                ),
            ]
        }
    };
    // A fail-closed receipt reports no backup. An aborted one names the
    // retained `pre-migration-<operation-id>` backup when the operation
    // published it, but no stage, because abort deletes the stage (decision 4).
    let (backup_name, backup_manifest, stage_identity) = match online.current_phase() {
        O::FailedClosed => (None, None, None),
        O::Aborted => (
            online.backup_name().cloned(),
            online.backup_manifest().cloned(),
            None,
        ),
        _ => (
            online.backup_name().cloned(),
            online.backup_manifest().cloned(),
            online.stage_identity(),
        ),
    };
    ContractMigrationReceiptV1::from_canonical_parts_for_operation(
        ContractMigrationOperationKindV1::Apply,
        online.database_id(),
        online.operation_id(),
        online.input_hash(),
        online.artifacts(),
        online.operation_artifacts(),
        online.admission().clone(),
        backup_name,
        backup_manifest,
        stage_identity,
        transitions,
    )
}

/// Reports one stored online receipt through the exact read path of
/// `GetContractMigrationOperation`, with the lineage its migration bundle
/// would supply. Fixture builds only (ADR-0388 decision 5).
#[cfg(feature = "test-fixtures")]
pub(crate) fn report_online_receipt_fixture(
    online: &riffdb_storage_api::OnlineContractMigrationReceiptV1,
    lineage: riffdb_types::ContractLineage,
) -> Option<ContractMigrationOperationObservation> {
    let status = status::MigrationStatus {
        receipt: online_receipt_to_compat_v1(online).ok()?,
        online: Some(online.clone()),
        lineage,
    };
    observation_from_status(&status, Default::default()).ok()
}

fn contract_migration_start_result(
    disposition: ContractMigrationStartDisposition,
    maintenance: &RedbMaintenanceStorage,
    receipt: &ContractMigrationReceiptV1,
) -> Result<ContractMigrationStartResult, ContractMigrationStartPortError> {
    let observation = contract_migration_observation(maintenance, receipt)
        .map_err(|_| ContractMigrationStartPortError::Integrity)?;
    ContractMigrationStartResult::new(disposition, observation)
        .map_err(|_| ContractMigrationStartPortError::Integrity)
}

fn contract_migration_observation(
    maintenance: &RedbMaintenanceStorage,
    receipt: &ContractMigrationReceiptV1,
) -> Result<ContractMigrationOperationObservation, ContractMigrationObservationPortError> {
    let status = status::MigrationStatus {
        receipt: receipt.clone(),
        online: maintenance
            .read_online_contract_migration_receipt(receipt.operation_id())
            .map_err(|_| ContractMigrationObservationPortError::Unavailable)?,
        lineage: receipt_lineage(maintenance, receipt)?,
    };
    observation_from_status(&status, Default::default())
}

/// Builds one observation from a single read of a migration's receipts and
/// the follower counts of its proposal.
fn observation_from_status(
    status: &status::MigrationStatus,
    counts: crate::cutover_quorum::CutoverQuorumCounts,
) -> Result<ContractMigrationOperationObservation, ContractMigrationObservationPortError> {
    let receipt = &status.receipt;
    let kind = match receipt.operation_kind() {
        ContractMigrationOperationKindV1::Check => ContractMigrationOperationKind::Check,
        ContractMigrationOperationKindV1::Apply => ContractMigrationOperationKind::Apply,
    };
    let phase = migration_observation_phase(receipt.current_phase());
    let failure = receipt
        .transitions()
        .last()
        .and_then(|transition| transition.failure())
        .map(migration_observation_failure);
    let backup_manifest_hash = receipt
        .backup_manifest()
        .map(|manifest| {
            manifest
                .manifest_checksum()
                .as_bytes()
                .try_into()
                .map_err(|_| ContractMigrationObservationPortError::Integrity)
        })
        .transpose()?;
    let mut obs = ContractMigrationOperationObservation::new(
        receipt.operation_id(),
        kind,
        status.lineage.clone(),
        receipt.input_hash(),
        receipt.artifacts().parent(),
        receipt.artifacts().candidate(),
        receipt.artifacts().migration(),
        phase,
        failure,
        receipt.backup_name().cloned(),
        backup_manifest_hash,
    )
    .map_err(|_| ContractMigrationObservationPortError::Integrity)?;
    if let Some(online) = &status.online {
        use riffdb_storage_api::OnlineMigrationPhaseV1 as O;
        let online_phase = match online.current_phase() {
            O::Snapshotting => OnlineContractMigrationObservationPhase::Snapshotting,
            O::Backfilling => OnlineContractMigrationObservationPhase::Backfilling,
            O::Paused => OnlineContractMigrationObservationPhase::Paused,
            O::CatchingUp => OnlineContractMigrationObservationPhase::CatchingUp,
            O::CuttingOver => OnlineContractMigrationObservationPhase::CuttingOver,
            O::Proposed => OnlineContractMigrationObservationPhase::Proposed,
            O::Activating => OnlineContractMigrationObservationPhase::Activating,
            O::Complete => OnlineContractMigrationObservationPhase::Complete,
            O::FailedClosed => OnlineContractMigrationObservationPhase::FailedClosed,
            O::Aborted => OnlineContractMigrationObservationPhase::Aborted,
        };
        obs = obs
            .with_online_progress(OnlineContractMigrationProgress {
                online_phase,
                checked_rows: online.checked_rows(),
                changed_rows: online.changed_rows(),
                delta_commits_applied: online.delta_commits_applied(),
                lag_commits: online.lag_commits(),
                catch_up_lagging: online.catch_up_lagging(),
                followers_stage_ready: counts.stage_ready,
                followers_prepared: counts.prepared,
                followers_required: counts.required,
                proposal_attempts: online.proposal_attempts(),
                last_withdrawal: online.last_withdrawal().map(online_withdrawal),
            })
            .map_err(|_| ContractMigrationObservationPortError::Integrity)?;
    }
    Ok(obs)
}

const fn online_withdrawal(
    reason: riffdb_storage_api::OnlineMigrationWithdrawalReasonV1,
) -> riffdb_service::OnlineContractMigrationWithdrawal {
    use riffdb_service::OnlineContractMigrationWithdrawal as Public;
    use riffdb_storage_api::OnlineMigrationWithdrawalReasonV1 as Stored;
    match reason {
        Stored::Deadline => Public::Deadline,
        Stored::PrepareRefused => Public::PrepareRefused,
        Stored::Paused => Public::Paused,
        Stored::Aborted => Public::Aborted,
        Stored::MembershipChange => Public::MembershipChange,
        Stored::Restart => Public::Restart,
        Stored::Superseded => Public::Superseded,
    }
}

const fn migration_observation_phase(
    phase: ContractMigrationReceiptPhaseV1,
) -> ContractMigrationObservationPhase {
    match phase {
        ContractMigrationReceiptPhaseV1::Accepted => ContractMigrationObservationPhase::Accepted,
        ContractMigrationReceiptPhaseV1::Draining => ContractMigrationObservationPhase::Draining,
        ContractMigrationReceiptPhaseV1::Preflight => ContractMigrationObservationPhase::Preflight,
        ContractMigrationReceiptPhaseV1::BackupPublished => {
            ContractMigrationObservationPhase::BackupPublished
        }
        ContractMigrationReceiptPhaseV1::Staging => ContractMigrationObservationPhase::Staging,
        ContractMigrationReceiptPhaseV1::Transforming => {
            ContractMigrationObservationPhase::Transforming
        }
        ContractMigrationReceiptPhaseV1::RebuildingProjections => {
            ContractMigrationObservationPhase::RebuildingProjections
        }
        ContractMigrationReceiptPhaseV1::ValidatingStage => {
            ContractMigrationObservationPhase::ValidatingStage
        }
        ContractMigrationReceiptPhaseV1::Publishing => {
            ContractMigrationObservationPhase::Publishing
        }
        ContractMigrationReceiptPhaseV1::ValidatingPublished => {
            ContractMigrationObservationPhase::ValidatingPublished
        }
        ContractMigrationReceiptPhaseV1::RollingBack => {
            ContractMigrationObservationPhase::RollingBack
        }
        ContractMigrationReceiptPhaseV1::Succeeded => ContractMigrationObservationPhase::Succeeded,
        ContractMigrationReceiptPhaseV1::FailedClosed => {
            ContractMigrationObservationPhase::FailedClosed
        }
        ContractMigrationReceiptPhaseV1::FailedRolledBack => {
            ContractMigrationObservationPhase::FailedRolledBack
        }
    }
}

const fn migration_observation_failure(
    failure: ContractMigrationReceiptFailureV1,
) -> ContractMigrationObservationFailure {
    match failure {
        ContractMigrationReceiptFailureV1::ArtifactMismatch => {
            ContractMigrationObservationFailure::ArtifactMismatch
        }
        ContractMigrationReceiptFailureV1::InvalidPredecessor => {
            ContractMigrationObservationFailure::InvalidPredecessor
        }
        ContractMigrationReceiptFailureV1::PendingAdmission => {
            ContractMigrationObservationFailure::PendingAdmission
        }
        ContractMigrationReceiptFailureV1::CapacityExhausted => {
            ContractMigrationObservationFailure::CapacityExhausted
        }
        ContractMigrationReceiptFailureV1::DiskUnavailable => {
            ContractMigrationObservationFailure::DiskUnavailable
        }
        ContractMigrationReceiptFailureV1::StageCorrupt => {
            ContractMigrationObservationFailure::StageCorrupt
        }
        ContractMigrationReceiptFailureV1::PublicationUncertain => {
            ContractMigrationObservationFailure::PublicationUncertain
        }
        ContractMigrationReceiptFailureV1::PublishedValidationFailed => {
            ContractMigrationObservationFailure::PublishedValidationFailed
        }
        ContractMigrationReceiptFailureV1::RollbackFailed => {
            ContractMigrationObservationFailure::RollbackFailed
        }
        ContractMigrationReceiptFailureV1::OperatorAborted => {
            ContractMigrationObservationFailure::OperatorAborted
        }
    }
}

fn current_timestamp() -> Option<Timestamp> {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let seconds = i64::try_from(duration.as_secs()).ok()?;
    Timestamp::new(seconds, duration.subsec_nanos()).ok()
}

struct PreparedStart {
    receipt: OfflineMaintenanceReceiptV1,
    trigger: MaintenanceTrigger,
    start_ready: Option<oneshot::Sender<()>>,
}

fn admit_restore_retry(
    controller: &MaintenanceController,
    operation_id: OfflineMaintenanceOperationId,
    input_hash: OfflineMaintenanceInputHash,
    retry: AuthorizedRestoreRetryStart,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    match controller.active_cutover_proposal_id() {
        Ok(Some(proposal_op)) => {
            return Err(OfflineMaintenanceStartPortError::Busy(
                riffdb_service::MaintenanceBusyV1::contract_migration(proposal_op),
            ));
        }
        Err(()) => return Err(OfflineMaintenanceStartPortError::Unavailable),
        Ok(None) => {}
    }
    if retry.request().operation_id() != operation_id || retry.request().input_hash() != input_hash
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    if !controller
        .lifecycle
        .credential_retry_restore_matches(operation_id, input_hash)
    {
        return Err(OfflineMaintenanceStartPortError::Unavailable);
    }
    let (request, authorization, credential) = retry.into_parts();
    let start = match request {
        riffdb_service::OfflineRestoreRequest::Ordinary(request) => {
            AuthorizedOfflineMaintenanceStart::RestoreBackup {
                request,
                authorization,
                credential,
            }
        }
        riffdb_service::OfflineRestoreRequest::Archived(request) => {
            AuthorizedOfflineMaintenanceStart::RestoreArchivedBackup {
                request,
                authorization,
                credential,
            }
        }
    };
    admit_start(controller, start)
}

fn admit_recovery_restore(
    controller: &MaintenanceController,
    restore: RecoveryOfflineMaintenanceRestore,
) -> RecoveryMaintenanceResult {
    let operation_id = restore.request().operation_id();
    claim_recovery_lifecycle(controller, operation_id)?;
    let (sender, receiver) = sync_mpsc::sync_channel(1);
    let trigger = MaintenanceTrigger::RecoveryRestore {
        restore,
        completion: RecoveryMaintenanceCompletion { sender },
    };
    if let Err(error) = controller.triggers.try_send(trigger) {
        drop(error.into_inner());
        controller.lifecycle.fail_closed(operation_id);
        return Err(RecoveryOfflineMaintenancePortError::Unavailable);
    }
    receiver
        .recv()
        .unwrap_or(Err(RecoveryOfflineMaintenancePortError::OutcomeUnknown))
}

fn claim_recovery_lifecycle(
    controller: &MaintenanceController,
    operation_id: OfflineMaintenanceOperationId,
) -> Result<(), RecoveryOfflineMaintenancePortError> {
    let admission = match controller.recovery_admission.lock() {
        Ok(admission) => admission,
        Err(poisoned) => {
            drop(poisoned.into_inner());
            controller.lifecycle.fail_closed(operation_id);
            return Err(RecoveryOfflineMaintenancePortError::Integrity);
        }
    };
    if !controller.lifecycle.recovery_restore_available() {
        return Err(RecoveryOfflineMaintenancePortError::Unavailable);
    }
    let result = controller
        .lifecycle
        .begin_recovery_restore(operation_id)
        .map_err(|_| RecoveryOfflineMaintenancePortError::Integrity);
    drop(admission);
    result
}

#[path = "maintenance_archive_adapter.rs"]
mod archive;
pub(crate) use archive::start_result as archive_start_result;
#[path = "maintenance_scrub_adapter.rs"]
mod scrub;

fn admit_start(
    controller: &MaintenanceController,
    request: AuthorizedOfflineMaintenanceStart,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    // `ADR-0380` decision 4 & `ADR-0389` decision 8: offline maintenance
    // bypasses the cutover gate, so while a proposal is open it is refused
    // busy naming the migration before anything is read or staged.
    match controller.active_cutover_proposal_id() {
        Ok(Some(proposal_op)) => {
            return Err(OfflineMaintenanceStartPortError::Busy(
                riffdb_service::MaintenanceBusyV1::contract_migration(proposal_op),
            ));
        }
        Err(()) => return Err(OfflineMaintenanceStartPortError::Unavailable),
        Ok(None) => {}
    }
    let request = match request {
        archive @ AuthorizedOfflineMaintenanceStart::RestoreArchivedBackup { .. } => {
            return archive::admit(controller, archive);
        }
        retire @ AuthorizedOfflineMaintenanceStart::RetireBackup { .. } => {
            return admit_retire_start(controller, retire);
        }
        scrub @ AuthorizedOfflineMaintenanceStart::StorageScrub { .. } => {
            return scrub::admit(controller, scrub);
        }
        other => other,
    };
    let mut prepared = prepare_start(request)?;
    let operation_id = prepared.receipt.operation_id();
    let kind = prepared.receipt.operation_kind();
    // ADR-0389 Amendment 2: a repeat is answered from its published receipt
    // before custody or the slot is consulted. A receipt of another kind is
    // the stable mismatch (decision 7); a V1 receipt of the other kind is
    // refused by check_repeat_matches.
    match terminal_release::published_for_repeat(controller, operation_id) {
        Some(riffdb_storage_redb::OfflineMaintenanceReceiptReadV1::Maintenance(existing)) => {
            if let Some(answer) = answer_repeat(controller, &prepared.receipt, &existing) {
                return answer;
            }
        }
        Some(_) => return Err(OfflineMaintenanceStartPortError::InputMismatch),
        None => {}
    }
    let is_online = controller.lifecycle.online_execution_enabled();
    let holder = match (kind, is_online) {
        (OfflineMaintenanceOperationKind::CreateBackup, true) => {
            riffdb_service::MaintenanceBusyV1::online_backup(operation_id)
        }
        (OfflineMaintenanceOperationKind::RestoreBackup, true) => {
            riffdb_service::MaintenanceBusyV1::online_restore(operation_id)
        }
        _ => riffdb_service::MaintenanceBusyV1::offline_maintenance(operation_id),
    };
    let (custody_guard, mut storage_slot) =
        lock_start_storage(controller, operation_id, holder, is_online)?;
    let mut custody_guard = Some(custody_guard);
    let mut storage = storage_slot
        .ordinary_mut()
        .map_err(|_| OfflineMaintenanceStartPortError::Unavailable)?;

    let existing = storage
        .read_receipt(operation_id)
        .map_err(|error| map_start_read_error(controller, operation_id, kind, error))?;
    let start_ready = prepared
        .start_ready
        .take()
        .expect("a prepared maintenance start owns one readiness sender");
    let result = if let Some(existing) = existing {
        resolve_existing(
            controller,
            &mut storage,
            prepared,
            existing,
            &mut custody_guard,
        )
    } else {
        archive::refuse_archive_collision(controller, &mut storage, operation_id)?;
        scrub::refuse_scrub_collision(controller, &mut storage, operation_id)?;
        // A previously admitted operation may have closed routing after this
        // request reserved its blocking permit. Only exact duplicates above may
        // resolve while ordinary admission is frozen.
        if !controller.lifecycle.maintenance_start_available() {
            return Err(controller.busy_for_unavailable_start().map_or(
                OfflineMaintenanceStartPortError::Unavailable,
                OfflineMaintenanceStartPortError::Busy,
            ));
        }
        // A name this start can never use is refused before any receipt is
        // written, so the refusal leaves nothing durable behind.
        if matches!(
            kind,
            OfflineMaintenanceOperationKind::CreateBackup
                | OfflineMaintenanceOperationKind::RestoreBackup
        ) && let Some(refusal) = storage
            .ordinary_ref()
            .backup_name_refusal(kind, prepared.receipt.backup_name())
            .map_err(|error| map_start_read_error(controller, operation_id, kind, error))?
        {
            return Err(backup_name_refused(refusal));
        }

        match storage
            .create_or_read_receipt(&prepared.receipt)
            .map_err(|error| map_receipt_create_error(controller, operation_id, kind, error))?
        {
            OfflineMaintenanceReceiptCreateResultV1::Existing(existing) => resolve_existing(
                controller,
                &mut storage,
                prepared,
                *existing,
                &mut custody_guard,
            ),
            OfflineMaintenanceReceiptCreateResultV1::Created => {
                admit_created(controller, &mut storage, prepared, &mut custody_guard)
            }
        }
    };
    drop(storage);
    drop(storage_slot);
    drop(custody_guard);
    let _ = start_ready.send(());
    result
}

fn admit_retire_start(
    controller: &MaintenanceController,
    request: AuthorizedOfflineMaintenanceStart,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let AuthorizedOfflineMaintenanceStart::RetireBackup {
        request,
        authorization,
    } = request
    else {
        return Err(OfflineMaintenanceStartPortError::Integrity);
    };
    let policy_request = OfflineMaintenanceAuthorizationRequest::retire_backup(
        request.operation_id(),
        request.input_hash(),
    );
    ensure_exact_proof(&authorization, &policy_request)?;
    let operation_id = request.operation_id();
    // ADR-0389 Amendment 2: a repeat is answered from its published receipt
    // before the slot is consulted.
    match terminal_release::published_for_repeat(controller, operation_id) {
        // Decision 7: reusing an identity for another kind is the stable mismatch.
        Some(
            riffdb_storage_redb::OfflineMaintenanceReceiptReadV1::Maintenance(_)
            | riffdb_storage_redb::OfflineMaintenanceReceiptReadV1::Scrub(_)
            | riffdb_storage_redb::OfflineMaintenanceReceiptReadV1::Archive(_),
        ) => {
            return Err(OfflineMaintenanceStartPortError::InputMismatch);
        }
        Some(riffdb_storage_redb::OfflineMaintenanceReceiptReadV1::Retire(existing)) => {
            if existing.backup_name() != request.backup_name()
                || existing.input_hash() != request.input_hash()
            {
                return Err(OfflineMaintenanceStartPortError::InputMismatch);
            }
            if existing.current_phase().is_terminal() {
                return retire_start_result(
                    OfflineMaintenanceStartDisposition::Terminal,
                    &existing,
                );
            }
            if controller.lifecycle.is_active_operation(operation_id) {
                return retire_start_result(
                    OfflineMaintenanceStartDisposition::AlreadyAccepted,
                    &existing,
                );
            }
        }
        _ => {}
    }
    let is_online = controller.lifecycle.online_execution_enabled();
    let holder = if is_online {
        riffdb_service::MaintenanceBusyV1::online_backup(operation_id)
    } else {
        riffdb_service::MaintenanceBusyV1::offline_maintenance(operation_id)
    };
    let (custody_guard, mut storage_slot) =
        lock_start_storage(controller, operation_id, holder, is_online)?;
    let mut storage = storage_slot
        .ordinary_mut()
        .map_err(|_| OfflineMaintenanceStartPortError::Unavailable)?;
    if storage
        .read_receipt(operation_id)
        .map_err(|error| {
            map_start_read_error(
                controller,
                operation_id,
                riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
                error,
            )
        })?
        .is_some()
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    let (start_ready, ready) = oneshot::channel();
    let existing = storage.read_retire_receipt(operation_id).map_err(|error| {
        map_start_read_error(
            controller,
            operation_id,
            riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
            error,
        )
    })?;
    let was_existing = existing.is_some();
    let mut receipt = if let Some(existing) = existing {
        if existing.backup_name() != request.backup_name()
            || existing.input_hash() != request.input_hash()
        {
            return Err(OfflineMaintenanceStartPortError::InputMismatch);
        }
        existing
    } else {
        if !controller.lifecycle.maintenance_start_available() {
            return Err(controller.busy_for_unavailable_start().map_or(
                OfflineMaintenanceStartPortError::Unavailable,
                OfflineMaintenanceStartPortError::Busy,
            ));
        }
        archive::refuse_archive_collision(controller, &mut storage, operation_id)?;
        scrub::refuse_scrub_collision(controller, &mut storage, operation_id)?;
        // A name with no succeeded create receipt, or one already retired,
        // is refused before any receipt is written; it is never an integrity
        // failure of the lifecycle.
        if let Some(refusal) = storage
            .ordinary_ref()
            .backup_name_refusal(
                riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
                request.backup_name(),
            )
            .map_err(|error| {
                map_start_read_error(
                    controller,
                    operation_id,
                    riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
                    error,
                )
            })?
        {
            return Err(backup_name_refused(refusal));
        }
        let (create_operation, manifest) = storage
            .prepare_backup_retirement(request.backup_name())
            .map_err(|error| {
                map_receipt_create_error(
                    controller,
                    operation_id,
                    riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
                    error,
                )
            })?;
        let candidate = OfflineMaintenanceReceiptV2::accepted_retirement(
            operation_id,
            request.backup_name().clone(),
            request.input_hash(),
            admission_from_proof(&authorization),
            OfflineBackupRetirementEvidenceV2::new(create_operation, manifest),
        )
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
        match storage
            .create_or_read_retire_receipt(&candidate)
            .map_err(|error| {
                map_receipt_create_error(
                    controller,
                    operation_id,
                    riffdb_types::OfflineMaintenanceOperationKind::RetireBackup,
                    error,
                )
            })? {
            OfflineMaintenanceReceiptCreateResultV2::Created => candidate,
            OfflineMaintenanceReceiptCreateResultV2::Existing(existing) => {
                if existing.backup_name() != candidate.backup_name()
                    || existing.input_hash() != candidate.input_hash()
                    || existing.retirement() != candidate.retirement()
                {
                    return Err(OfflineMaintenanceStartPortError::InputMismatch);
                }
                *existing
            }
        }
    };

    if receipt.current_phase().is_terminal() {
        return retire_start_result(OfflineMaintenanceStartDisposition::Terminal, &receipt);
    }
    let disposition = match controller.lifecycle.claim_nonterminal_receipt(operation_id) {
        Ok(MaintenanceReceiptClaim::AlreadyActive) => {
            return retire_start_result(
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
    if !is_online {
        let _ = controller
            .lifecycle
            .close_online_admission_for_cutover(operation_id);
    }
    if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Accepted {
        let mut draining = receipt.clone();
        draining
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                OfflineMaintenanceReceiptPhaseV1::Draining,
            ))
            .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
        storage
            .replace_retire_receipt(&draining)
            .map_err(|_| OfflineMaintenanceStartPortError::OutcomeUnknown)?;
        receipt = draining;
    }
    let mut custody_guard = Some(custody_guard);
    let trigger = MaintenanceTrigger::RetireBackup {
        request,
        start_ready: ready,
        custody: custody_guard.take(),
    };
    if let Err(error) = controller.triggers.try_send(trigger) {
        custody_guard = error.into_inner().take_custody();
        controller.lifecycle.fail_closed(operation_id);
        drop(storage);
        drop(storage_slot);
        drop(custody_guard);
        return Err(OfflineMaintenanceStartPortError::OutcomeUnknown);
    }
    let result = retire_start_result(disposition, &receipt);
    drop(storage);
    drop(storage_slot);
    drop(custody_guard);
    let _ = start_ready.send(());
    result
}

fn prepare_start(
    request: AuthorizedOfflineMaintenanceStart,
) -> Result<PreparedStart, OfflineMaintenanceStartPortError> {
    match request {
        AuthorizedOfflineMaintenanceStart::CreateBackup {
            request,
            authorization,
        } => {
            let (start_ready, ready) = oneshot::channel();
            let policy_request = OfflineMaintenanceAuthorizationRequest::create_backup(
                request.operation_id(),
                request.input_hash(),
            );
            ensure_exact_proof(&authorization, &policy_request)?;
            let admission = admission_from_proof(&authorization);
            let mut receipt = OfflineMaintenanceReceiptV1::accepted(
                request.operation_id(),
                OfflineMaintenanceOperationKind::CreateBackup,
                request.backup_name().clone(),
                request.input_hash(),
                OfflineMaintenanceReplacementConfirmation::NotProvided,
                admission,
            )
            .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
            receipt
                .record_source_database_id(authorization.database_id())
                .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
            Ok(PreparedStart {
                receipt,
                trigger: MaintenanceTrigger::CreateBackup {
                    request,
                    start_ready: ready,
                    custody: None,
                },
                start_ready: Some(start_ready),
            })
        }
        AuthorizedOfflineMaintenanceStart::RestoreBackup {
            request,
            authorization,
            credential,
        } => {
            let (start_ready, ready) = oneshot::channel();
            let policy_request = OfflineMaintenanceAuthorizationRequest::restore_backup(
                request.operation_id(),
                request.input_hash(),
            );
            ensure_exact_proof(&authorization, &policy_request)?;
            let admission = admission_from_proof(&authorization);
            let mut receipt = OfflineMaintenanceReceiptV1::accepted(
                request.operation_id(),
                OfflineMaintenanceOperationKind::RestoreBackup,
                request.backup_name().clone(),
                request.input_hash(),
                request.confirmation(),
                admission,
            )
            .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
            receipt
                .record_source_database_id(authorization.database_id())
                .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
            Ok(PreparedStart {
                receipt,
                trigger: MaintenanceTrigger::RestoreBackup {
                    request,
                    credential,
                    start_ready: ready,
                    custody: None,
                },
                start_ready: Some(start_ready),
            })
        }
        AuthorizedOfflineMaintenanceStart::RetireBackup { .. }
        | AuthorizedOfflineMaintenanceStart::RestoreArchivedBackup { .. }
        | AuthorizedOfflineMaintenanceStart::StorageScrub { .. } => {
            Err(OfflineMaintenanceStartPortError::Integrity)
        }
    }
}

fn ensure_exact_proof(
    authorization: &AuthorizedOfflineMaintenance,
    expected: &OfflineMaintenanceAuthorizationRequest,
) -> Result<(), OfflineMaintenanceStartPortError> {
    if authorization.request() == expected {
        Ok(())
    } else {
        Err(OfflineMaintenanceStartPortError::Integrity)
    }
}

fn admission_from_proof(
    authorization: &AuthorizedOfflineMaintenance,
) -> OfflineMaintenanceAdmissionV1 {
    OfflineMaintenanceAdmissionV1::new(
        authorization.principal_id().clone(),
        authorization.actor_kind(),
        authorization.authorizing_capability_id(),
        authorization.obligations().validated_approval().cloned(),
    )
}

fn admit_created(
    controller: &MaintenanceController,
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    prepared: PreparedStart,
    custody_guard: &mut Option<MaintenanceCustodyGuard>,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let PreparedStart {
        receipt, trigger, ..
    } = prepared;
    let operation_id = receipt.operation_id();
    if controller.lifecycle.begin(operation_id).is_err() {
        // A restore bearer must be gone before a terminal receipt is persisted.
        drop(trigger);
        return fail_without_driver(storage, receipt);
    }

    enqueue_claimed(
        controller,
        storage,
        receipt,
        trigger,
        custody_guard,
        OfflineMaintenanceStartDisposition::Accepted,
    )
}

fn enqueue_claimed(
    controller: &MaintenanceController,
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: OfflineMaintenanceReceiptV1,
    mut trigger: MaintenanceTrigger,
    custody_guard: &mut Option<MaintenanceCustodyGuard>,
    disposition: OfflineMaintenanceStartDisposition,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let operation_id = receipt.operation_id();
    let receipt = if receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Accepted {
        match persist_draining(storage, receipt) {
            Ok(DrainingPersistence::Durable(receipt)) => receipt,
            Ok(DrainingPersistence::NotAdvanced(receipt)) => {
                drop(trigger);
                controller.lifecycle.fail_closed(operation_id);
                return fail_without_driver(storage, receipt);
            }
            Err(error) => {
                drop(trigger);
                controller.lifecycle.fail_closed(operation_id);
                return Err(error);
            }
        }
    } else {
        receipt
    };

    if let Some(guard) = custody_guard.take() {
        trigger.attach_custody(guard);
    }
    match controller.triggers.try_send(trigger) {
        Ok(()) => start_result(disposition, &receipt),
        Err(error) => {
            *custody_guard = error.into_inner().take_custody();
            controller.lifecycle.fail_closed(operation_id);
            fail_without_driver(storage, receipt)
        }
    }
}

enum DrainingPersistence {
    Durable(OfflineMaintenanceReceiptV1),
    NotAdvanced(OfflineMaintenanceReceiptV1),
}

fn persist_draining(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    receipt: OfflineMaintenanceReceiptV1,
) -> Result<DrainingPersistence, OfflineMaintenanceStartPortError> {
    let mut draining = receipt.clone();
    draining
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Draining,
        ))
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
    if storage.replace_receipt(&draining).is_ok() {
        return Ok(DrainingPersistence::Durable(draining));
    }

    // A failed replace can include an uncertain parent-directory sync. Resolve
    // only from a complete checksum-validated reread of this exact receipt.
    match storage.read_receipt(receipt.operation_id()) {
        Ok(Some(observed)) if observed == draining => Ok(DrainingPersistence::Durable(observed)),
        Ok(Some(observed)) if observed == receipt => Ok(DrainingPersistence::NotAdvanced(observed)),
        Ok(Some(_)) => Err(OfflineMaintenanceStartPortError::Integrity),
        Ok(None) | Err(_) => Err(OfflineMaintenanceStartPortError::OutcomeUnknown),
    }
}

fn fail_without_driver(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    mut receipt: OfflineMaintenanceReceiptV1,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(
            OfflineMaintenanceReceiptFailureV1::InternalFailure,
        ))
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
    storage
        .replace_receipt(&receipt)
        .map_err(|_| OfflineMaintenanceStartPortError::OutcomeUnknown)?;
    start_result(OfflineMaintenanceStartDisposition::Terminal, &receipt)
}

fn resolve_existing(
    controller: &MaintenanceController,
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    prepared: PreparedStart,
    existing: OfflineMaintenanceReceiptV1,
    custody_guard: &mut Option<MaintenanceCustodyGuard>,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let PreparedStart {
        receipt, trigger, ..
    } = prepared;
    check_repeat_matches(&receipt, &existing)?;
    if existing.current_phase().is_terminal() {
        drop(trigger);
        return start_result(OfflineMaintenanceStartDisposition::Terminal, &existing);
    }

    match controller
        .lifecycle
        .claim_nonterminal_receipt(existing.operation_id())
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?
    {
        MaintenanceReceiptClaim::AlreadyActive => {
            drop(trigger);
            start_result(
                OfflineMaintenanceStartDisposition::AlreadyAccepted,
                &existing,
            )
        }
        MaintenanceReceiptClaim::Reacquired => enqueue_claimed(
            controller,
            storage,
            existing,
            trigger,
            custody_guard,
            OfflineMaintenanceStartDisposition::AlreadyAccepted,
        ),
    }
}

/// Whether an existing V1 receipt answers this exact start: the same operation,
/// kind, backup, input and source database.
fn check_repeat_matches(
    receipt: &OfflineMaintenanceReceiptV1,
    existing: &OfflineMaintenanceReceiptV1,
) -> Result<(), OfflineMaintenanceStartPortError> {
    if existing.operation_id() != receipt.operation_id() {
        return Err(OfflineMaintenanceStartPortError::Integrity);
    }
    if existing.operation_kind() != receipt.operation_kind()
        || existing.backup_name() != receipt.backup_name()
        || existing.input_hash() != receipt.input_hash()
        || existing.replacement_confirmation() != receipt.replacement_confirmation()
    {
        return Err(OfflineMaintenanceStartPortError::InputMismatch);
    }
    match (
        existing.operation_kind(),
        existing.source_database_id(),
        receipt.source_database_id(),
    ) {
        (
            OfflineMaintenanceOperationKind::CreateBackup,
            Some(existing_source),
            Some(current_source),
        )
        | (
            OfflineMaintenanceOperationKind::RestoreBackup,
            Some(existing_source),
            Some(current_source),
        ) if existing_source == current_source => {}
        // Recovery-mode restore has no trustworthy current database. Once it
        // has restored readiness, an exact normal retry must still resolve its
        // receipt rather than invent a source identity.
        (OfflineMaintenanceOperationKind::RestoreBackup, None, Some(_)) => {}
        _ => return Err(OfflineMaintenanceStartPortError::Integrity),
    }
    Ok(())
}

/// Answers a repeated create or restore from its published receipt, without
/// the slot (ADR-0389 Amendment 2): a terminal receipt as `TERMINAL`, the
/// operation this process is driving as `ALREADY_ACCEPTED`. `None` leaves a
/// nonterminal receipt that must be reclaimed to the slot path.
fn answer_repeat(
    controller: &MaintenanceController,
    receipt: &OfflineMaintenanceReceiptV1,
    existing: &OfflineMaintenanceReceiptV1,
) -> Option<Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError>> {
    if let Err(failure) = check_repeat_matches(receipt, existing) {
        return Some(Err(failure));
    }
    if existing.current_phase().is_terminal() {
        return Some(start_result(
            OfflineMaintenanceStartDisposition::Terminal,
            existing,
        ));
    }
    controller
        .lifecycle
        .is_active_operation(existing.operation_id())
        .then(|| {
            start_result(
                OfflineMaintenanceStartDisposition::AlreadyAccepted,
                existing,
            )
        })
}

pub(crate) fn start_result(
    disposition: OfflineMaintenanceStartDisposition,
    receipt: &OfflineMaintenanceReceiptV1,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let observation =
        receipt_observation(receipt).map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
    OfflineMaintenanceStartResult::new(disposition, observation)
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)
}

fn retire_start_result(
    disposition: OfflineMaintenanceStartDisposition,
    receipt: &OfflineMaintenanceReceiptV2,
) -> Result<OfflineMaintenanceStartResult, OfflineMaintenanceStartPortError> {
    let observation = retire_receipt_observation(receipt)
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)?;
    OfflineMaintenanceStartResult::new(disposition, observation)
        .map_err(|_| OfflineMaintenanceStartPortError::Integrity)
}

fn receipt_observation(
    receipt: &OfflineMaintenanceReceiptV1,
) -> Result<OfflineMaintenanceOperationObservation, OfflineMaintenanceObservationPortError> {
    let transition = receipt
        .transitions()
        .last()
        .copied()
        .ok_or(OfflineMaintenanceObservationPortError::Integrity)?;
    OfflineMaintenanceOperationObservation::new(
        receipt.operation_id(),
        receipt.operation_kind(),
        receipt.backup_name().clone(),
        receipt.input_hash(),
        map_phase(transition.receipt_phase()),
        transition.failure().map(map_failure).transpose()?,
    )
    .map_err(|_| OfflineMaintenanceObservationPortError::Integrity)
}

fn retire_receipt_observation(
    receipt: &OfflineMaintenanceReceiptV2,
) -> Result<OfflineMaintenanceOperationObservation, OfflineMaintenanceObservationPortError> {
    let transition = receipt
        .transitions()
        .last()
        .copied()
        .ok_or(OfflineMaintenanceObservationPortError::Integrity)?;
    OfflineMaintenanceOperationObservation::new(
        receipt.operation_id(),
        OfflineMaintenanceOperationKind::RetireBackup,
        receipt.backup_name().clone(),
        receipt.input_hash(),
        map_phase(transition.receipt_phase()),
        transition.failure().map(map_failure).transpose()?,
    )
    .map_err(|_| OfflineMaintenanceObservationPortError::Integrity)
}

const fn map_phase(phase: OfflineMaintenanceReceiptPhaseV1) -> OfflineMaintenanceObservationPhase {
    match phase {
        OfflineMaintenanceReceiptPhaseV1::Accepted => OfflineMaintenanceObservationPhase::Accepted,
        OfflineMaintenanceReceiptPhaseV1::Draining => OfflineMaintenanceObservationPhase::Draining,
        OfflineMaintenanceReceiptPhaseV1::Offline => OfflineMaintenanceObservationPhase::Offline,
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished => {
            OfflineMaintenanceObservationPhase::ArtifactPublished
        }
        OfflineMaintenanceReceiptPhaseV1::Validating => {
            OfflineMaintenanceObservationPhase::Validating
        }
        OfflineMaintenanceReceiptPhaseV1::Succeeded => {
            OfflineMaintenanceObservationPhase::Succeeded
        }
        OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            OfflineMaintenanceObservationPhase::FailedClosed
        }
    }
}

fn map_failure(
    failure: OfflineMaintenanceReceiptFailureV1,
) -> Result<OfflineMaintenanceObservationFailure, OfflineMaintenanceObservationPortError> {
    Ok(match failure {
        OfflineMaintenanceReceiptFailureV1::QuiescenceFailed => {
            OfflineMaintenanceObservationFailure::QuiescenceFailed
        }
        OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable => {
            OfflineMaintenanceObservationFailure::ArtifactUnavailable
        }
        OfflineMaintenanceReceiptFailureV1::ArtifactInvalid => {
            OfflineMaintenanceObservationFailure::ArtifactInvalid
        }
        OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed => {
            OfflineMaintenanceObservationFailure::StagedAuthorizationFailed
        }
        OfflineMaintenanceReceiptFailureV1::StorageUnavailable => {
            OfflineMaintenanceObservationFailure::StorageUnavailable
        }
        OfflineMaintenanceReceiptFailureV1::ValidationFailed => {
            OfflineMaintenanceObservationFailure::ValidationFailed
        }
        OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable => {
            OfflineMaintenanceObservationFailure::ReceiptUnavailable
        }
        OfflineMaintenanceReceiptFailureV1::InternalFailure => {
            OfflineMaintenanceObservationFailure::InternalFailure
        }
        OfflineMaintenanceReceiptFailureV1::UnsupportedFormat {
            retained,
            binary,
            action,
        } => OfflineMaintenanceObservationFailure::UnsupportedFormat(format_refusal(
            retained, binary, action,
        )?),
    })
}

/// The API-neutral view of a recorded unsupported-format refusal (ADR-0404):
/// both identities and the remedy, checked again on the way out.
pub(crate) fn format_refusal(
    retained: riffdb_storage_api::DurableFormatIdentity,
    binary: riffdb_storage_api::DurableFormatIdentity,
    action: riffdb_storage_api::FormatRemedy,
) -> Result<riffdb_service::OfflineMaintenanceFormatRefusal, OfflineMaintenanceObservationPortError>
{
    let identity = |identity: riffdb_storage_api::DurableFormatIdentity| {
        std::num::NonZeroU32::new(identity.epoch().get())
            .map(|epoch| {
                riffdb_service::OfflineMaintenanceFormatIdentity::new(
                    epoch,
                    identity.writer().get(),
                )
            })
            .ok_or(OfflineMaintenanceObservationPortError::Integrity)
    };
    riffdb_service::OfflineMaintenanceFormatRefusal::new(
        identity(retained)?,
        identity(binary)?,
        match action {
            riffdb_storage_api::FormatRemedy::CreateNewDatabase => {
                riffdb_service::OfflineMaintenanceFormatAction::CreateNewDatabase
            }
            riffdb_storage_api::FormatRemedy::UseNewerRelease => {
                riffdb_service::OfflineMaintenanceFormatAction::UseNewerRelease
            }
        },
    )
    .map_err(|_| OfflineMaintenanceObservationPortError::Integrity)
}

fn lock_start_storage(
    controller: &MaintenanceController,
    operation_id: OfflineMaintenanceOperationId,
    holder: riffdb_service::MaintenanceBusyV1,
    is_online_task: bool,
) -> Result<
    (
        MaintenanceCustodyGuard,
        std::sync::RwLockWriteGuard<'_, SourceOfflineStorageSlotV1>,
    ),
    OfflineMaintenanceStartPortError,
> {
    let custody = if is_online_task {
        controller.storage.custody().try_acquire_online_task(holder)
    } else {
        controller.storage.custody().try_acquire(holder)
    }
    .map_err(OfflineMaintenanceStartPortError::Busy)?;
    let slot = match controller.storage.try_write() {
        Ok(storage) => storage,
        Err(std::sync::TryLockError::WouldBlock) => {
            // Custody is already held exclusively; any transient slot holder
            // is a bounded read or single-record follower vote.
            controller.storage.write().map_err(|poisoned| {
                drop(poisoned.into_inner());
                controller.lifecycle.fail_closed(operation_id);
                OfflineMaintenanceStartPortError::Integrity
            })?
        }
        Err(std::sync::TryLockError::Poisoned(poisoned)) => {
            drop(poisoned.into_inner());
            controller.lifecycle.fail_closed(operation_id);
            return Err(OfflineMaintenanceStartPortError::Integrity);
        }
    };
    Ok((custody, slot))
}

/// ADR-0404: a restore's storage refusal that decided from a decoded identity
/// of another release is the typed unsupported-format refusal, never an
/// integrity failure, and leaves the lifecycle as it was. Every other
/// operation, retirement among them, keeps its integrity mapping and fails
/// closed as before.
fn start_format_refusal(
    kind: riffdb_types::OfflineMaintenanceOperationKind,
    error: &StorageError,
) -> Option<OfflineMaintenanceStartPortError> {
    if kind != riffdb_types::OfflineMaintenanceOperationKind::RestoreBackup {
        return None;
    }
    let refusal = error.format_refusal()?;
    Some(
        format_refusal(refusal.current(), refusal.binary(), refusal.remedy()).map_or(
            OfflineMaintenanceStartPortError::Integrity,
            OfflineMaintenanceStartPortError::UnsupportedFormat,
        ),
    )
}

fn backup_name_refused(
    refusal: riffdb_storage_redb::OfflineBackupNameRefusalV1,
) -> OfflineMaintenanceStartPortError {
    use riffdb_service::OfflineMaintenanceBackupNameRefusal as Refusal;
    use riffdb_storage_redb::OfflineBackupNameRefusalV1 as Storage;
    OfflineMaintenanceStartPortError::BackupNameRefused(match refusal {
        Storage::AlreadyUsed => Refusal::AlreadyUsed,
        Storage::NotFound => Refusal::NotFound,
        Storage::Retired => Refusal::Retired,
    })
}

fn map_start_read_error(
    controller: &MaintenanceController,
    operation_id: OfflineMaintenanceOperationId,
    kind: riffdb_types::OfflineMaintenanceOperationKind,
    error: StorageError,
) -> OfflineMaintenanceStartPortError {
    if let Some(refusal) = start_format_refusal(kind, &error) {
        return refusal;
    }
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown => {
            OfflineMaintenanceStartPortError::Unavailable
        }
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::LimitExceeded
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => {
            controller.lifecycle.fail_closed(operation_id);
            OfflineMaintenanceStartPortError::Integrity
        }
    }
}

fn map_receipt_create_error(
    controller: &MaintenanceController,
    operation_id: OfflineMaintenanceOperationId,
    kind: riffdb_types::OfflineMaintenanceOperationKind,
    error: StorageError,
) -> OfflineMaintenanceStartPortError {
    if let Some(refusal) = start_format_refusal(kind, &error) {
        return refusal;
    }
    match error.kind() {
        StorageErrorKind::Unavailable => OfflineMaintenanceStartPortError::Unavailable,
        StorageErrorKind::CommitStatusUnknown => {
            controller.lifecycle.fail_closed(operation_id);
            OfflineMaintenanceStartPortError::OutcomeUnknown
        }
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::LimitExceeded
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => {
            controller.lifecycle.fail_closed(operation_id);
            OfflineMaintenanceStartPortError::Integrity
        }
    }
}

/// Maps a status read failure. A status read only reports: it never fails
/// the lifecycle closed, and a receipt that stays inconsistent after its one
/// re-read is reported as an integrity failure (ADR-0389 decision 5).
fn map_observation_error(error: StorageError) -> OfflineMaintenanceObservationPortError {
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown => {
            OfflineMaintenanceObservationPortError::Unavailable
        }
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::LimitExceeded
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => OfflineMaintenanceObservationPortError::Integrity,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use riffdb_storage_api::OfflineMaintenanceReceiptV1;
    use riffdb_types::{ActorId, BackupNameV1, CapabilityId, DatabaseId};

    use super::*;

    /// Whole-directory scope: `.0` is the directory path inside a
    /// [`tempfile::TempDir`] removed on drop — pass, fail, or panic.
    struct TestDirectory(
        PathBuf,
        #[expect(
            dead_code,
            reason = "RAII guard keeps temporary maintenance directory alive until Drop"
        )]
        tempfile::TempDir,
    );

    impl TestDirectory {
        fn new() -> Self {
            let scope = tempfile::TempDir::with_prefix("riffdb-maintenance-adapter-")
                .expect("create test directory");
            Self(scope.path().to_path_buf(), scope)
        }
    }

    fn operation_id(seed: u8) -> OfflineMaintenanceOperationId {
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [seed; 10])
            .expect("operation ID")
    }

    fn database_id(seed: u8) -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(2, [seed; 10]).expect("database ID")
    }

    fn migration_operation_id(seed: u8) -> ContractMigrationOperationId {
        ContractMigrationOperationId::from_unix_milliseconds_and_random(4, [seed; 10])
            .expect("migration operation ID")
    }

    fn prepared_create(seed: u8) -> PreparedStart {
        let operation_id = operation_id(seed);
        let backup_name = BackupNameV1::new("snapshot").expect("backup name");
        let request =
            CreateOfflineBackupRequest::new(operation_id, backup_name.clone()).expect("request");
        let admission = OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").expect("actor ID"),
            riffdb_types::ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(3, [seed; 10]).expect("capability ID"),
            None,
        );
        let mut receipt = OfflineMaintenanceReceiptV1::accepted(
            operation_id,
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name,
            request.input_hash(),
            OfflineMaintenanceReplacementConfirmation::NotProvided,
            admission,
        )
        .expect("accepted receipt");
        receipt
            .record_source_database_id(database_id(seed))
            .expect("source database");
        let (start_ready, ready) = oneshot::channel();
        PreparedStart {
            receipt,
            trigger: MaintenanceTrigger::CreateBackup {
                request,
                start_ready: ready,
                custody: None,
            },
            start_ready: Some(start_ready),
        }
    }

    fn controller(
        lifecycle: Arc<MaintenanceLifecycle>,
    ) -> (
        TestDirectory,
        MaintenanceController,
        mpsc::Receiver<MaintenanceTrigger>,
    ) {
        let directory = TestDirectory::new();
        let database = directory.0.join("riffdb.redb");
        let backup_root = directory.0.join("backups");
        let (storage, _) =
            RedbMaintenanceStorage::open(database, backup_root).expect("maintenance storage");
        let storage = shared_maintenance_storage(storage);
        let (sender, receiver) = maintenance_trigger_channel();
        (
            directory,
            MaintenanceController::new(storage, lifecycle, sender, Vec::new()),
            receiver,
        )
    }

    #[test]
    fn durable_phase_mapping_is_exhaustive() {
        let cases = [
            (
                OfflineMaintenanceReceiptPhaseV1::Accepted,
                OfflineMaintenanceObservationPhase::Accepted,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::Draining,
                OfflineMaintenanceObservationPhase::Draining,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::Offline,
                OfflineMaintenanceObservationPhase::Offline,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
                OfflineMaintenanceObservationPhase::ArtifactPublished,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::Validating,
                OfflineMaintenanceObservationPhase::Validating,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::Succeeded,
                OfflineMaintenanceObservationPhase::Succeeded,
            ),
            (
                OfflineMaintenanceReceiptPhaseV1::FailedClosed,
                OfflineMaintenanceObservationPhase::FailedClosed,
            ),
        ];
        for (durable, public) in cases {
            assert_eq!(map_phase(durable), public);
        }
    }

    #[test]
    fn durable_failure_mapping_is_exhaustive() {
        let cases = [
            (
                OfflineMaintenanceReceiptFailureV1::QuiescenceFailed,
                OfflineMaintenanceObservationFailure::QuiescenceFailed,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable,
                OfflineMaintenanceObservationFailure::ArtifactUnavailable,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::ArtifactInvalid,
                OfflineMaintenanceObservationFailure::ArtifactInvalid,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed,
                OfflineMaintenanceObservationFailure::StagedAuthorizationFailed,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::StorageUnavailable,
                OfflineMaintenanceObservationFailure::StorageUnavailable,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::ValidationFailed,
                OfflineMaintenanceObservationFailure::ValidationFailed,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable,
                OfflineMaintenanceObservationFailure::ReceiptUnavailable,
            ),
            (
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
                OfflineMaintenanceObservationFailure::InternalFailure,
            ),
        ];
        for (durable, public) in cases {
            assert_eq!(map_failure(durable), Ok(public));
        }
        // ADR-0404: the refusal keeps both identities and its remedy.
        let identity = |epoch, writer| {
            riffdb_storage_api::DurableFormatIdentity::new(
                riffdb_storage_api::AlphaFormatEpoch::new(epoch).expect("epoch"),
                riffdb_storage_api::DurableFormatWriter::new(writer),
            )
        };
        let public = |epoch| {
            riffdb_service::OfflineMaintenanceFormatIdentity::new(
                std::num::NonZeroU32::new(epoch).expect("epoch"),
                if epoch == 3 { 1 } else { 4 },
            )
        };
        assert_eq!(
            map_failure(OfflineMaintenanceReceiptFailureV1::UnsupportedFormat {
                retained: identity(3, 1),
                binary: identity(2, 4),
                action: riffdb_storage_api::FormatRemedy::UseNewerRelease,
            }),
            Ok(OfflineMaintenanceObservationFailure::UnsupportedFormat(
                riffdb_service::OfflineMaintenanceFormatRefusal::new(
                    public(3),
                    public(2),
                    riffdb_service::OfflineMaintenanceFormatAction::UseNewerRelease,
                )
                .expect("consistent refusal")
            ))
        );
        // Only a restore records the refusal; any other operation keeps the
        // class it always had.
        assert_eq!(
            crate::maintenance_driver::outside_restore(
                OfflineMaintenanceReceiptFailureV1::UnsupportedFormat {
                    retained: identity(3, 1),
                    binary: identity(2, 4),
                    action: riffdb_storage_api::FormatRemedy::UseNewerRelease,
                }
            ),
            OfflineMaintenanceReceiptFailureV1::ArtifactInvalid
        );
    }

    #[test]
    fn orphaned_exact_receipt_is_reacquired_and_enqueued_once() {
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, mut receiver) = controller(Arc::clone(&lifecycle));
        let prepared = prepared_create(7);
        let existing = prepared.receipt.clone();
        let operation_id = existing.operation_id();
        let storage = controller.storage();
        let mut storage_slot = storage.write().expect("storage lock");
        let mut storage = storage_slot.ordinary_mut().expect("installed storage");
        assert_eq!(
            storage
                .create_or_read_receipt(&existing)
                .expect("persist accepted receipt"),
            OfflineMaintenanceReceiptCreateResultV1::Created
        );
        let result = resolve_existing(&controller, &mut storage, prepared, existing, &mut None)
            .expect("resolve existing");

        assert_eq!(
            result.disposition(),
            OfflineMaintenanceStartDisposition::AlreadyAccepted
        );
        assert_eq!(
            result.operation().expect("operation").phase(),
            OfflineMaintenanceObservationPhase::Draining
        );
        assert_eq!(
            lifecycle.stage(),
            crate::maintenance_lifecycle::MaintenanceLifecycleStage::Draining
        );
        assert_eq!(
            receiver
                .try_recv()
                .expect("reacquired trigger")
                .offline_operation_id(),
            Some(operation_id)
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn live_exact_duplicate_does_not_enqueue_or_poison() {
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let prepared = prepared_create(8);
        let existing = prepared.receipt.clone();
        let operation_id = existing.operation_id();
        lifecycle.begin(operation_id).expect("live operation");
        let (_directory, controller, mut receiver) = controller(Arc::clone(&lifecycle));
        let storage = controller.storage();
        let result = resolve_existing(
            &controller,
            &mut storage
                .write()
                .expect("storage lock")
                .ordinary_mut()
                .expect("installed storage"),
            prepared,
            existing,
            &mut None,
        )
        .expect("resolve duplicate");

        assert_eq!(
            result.disposition(),
            OfflineMaintenanceStartDisposition::AlreadyAccepted
        );
        assert_eq!(
            lifecycle.stage(),
            crate::maintenance_lifecycle::MaintenanceLifecycleStage::Draining
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn recovery_claim_is_exclusive_without_poisoning_a_second_request() {
        let lifecycle = Arc::new(MaintenanceLifecycle::failed_closed());
        let (_directory, controller, _receiver) = controller(Arc::clone(&lifecycle));
        let operation = operation_id(9);

        assert_eq!(claim_recovery_lifecycle(&controller, operation), Ok(()));
        assert_eq!(
            lifecycle.stage(),
            crate::maintenance_lifecycle::MaintenanceLifecycleStage::Offline
        );
        assert_eq!(
            claim_recovery_lifecycle(&controller, operation_id(10)),
            Err(RecoveryOfflineMaintenancePortError::Unavailable)
        );
        assert_eq!(
            lifecycle.stage(),
            crate::maintenance_lifecycle::MaintenanceLifecycleStage::Offline
        );
    }

    #[test]
    fn recovery_completion_is_move_only_and_exact() {
        let (sender, receiver) = sync_mpsc::sync_channel(1);
        RecoveryMaintenanceCompletion { sender }
            .complete(Err(
                RecoveryOfflineMaintenancePortError::AuthorizationDenied,
            ))
            .expect("completion receiver");
        assert_eq!(
            receiver.recv().expect("driver result"),
            Err(RecoveryOfflineMaintenancePortError::AuthorizationDenied)
        );
    }

    #[test]
    fn migration_process_exclusion_is_shared_across_sibling_databases() {
        let exclusion = Arc::new(MigrationProcessExclusion::new());
        let first_database = database_id(1);
        let first_operation = migration_operation_id(1);
        let first = exclusion
            .claim(first_database, first_operation)
            .expect("first migration owns process gate");

        assert!(
            exclusion
                .claim(database_id(2), migration_operation_id(2))
                .is_err(),
            "a sibling database cannot start a concurrent migration"
        );
        drop(first);
        assert!(
            exclusion
                .claim(database_id(2), migration_operation_id(2))
                .is_ok(),
            "failed or completed admission releases the process gate"
        );
    }

    #[test]
    fn retained_migration_process_lease_requires_exact_terminal_release() {
        let exclusion = Arc::new(MigrationProcessExclusion::new());
        let database = database_id(3);
        let operation = migration_operation_id(3);
        exclusion
            .claim(database, operation)
            .expect("claim migration gate")
            .retain();

        assert!(
            exclusion
                .release(MigrationProcessOwner {
                    database_id: database,
                    operation_id: migration_operation_id(4),
                })
                .is_err()
        );
        assert!(
            exclusion
                .claim(database_id(4), migration_operation_id(4))
                .is_err()
        );
        exclusion
            .release(MigrationProcessOwner {
                database_id: database,
                operation_id: operation,
            })
            .expect("exact migration owner releases gate");
        assert!(
            exclusion
                .claim(database_id(4), migration_operation_id(4))
                .is_ok()
        );
    }

    #[test]
    fn f143_online_worker_stop_timeout_fails_closed_until_the_worker_finishes() {
        let directory = TestDirectory::new();
        let database = directory.0.join("primary.redb");
        let backups = directory.0.join("backups");
        let storage = RedbMaintenanceStorage::open_for_promotion_recovery(&database, &backups)
            .expect("maintenance storage");
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (triggers, _rx) = maintenance_trigger_channel();
        let controller = MaintenanceController::new(
            shared_maintenance_storage(storage),
            lifecycle,
            triggers,
            Vec::new(),
        );

        let op_id = migration_operation_id(77);
        let worker_handle = Arc::new(OnlineWorkerSyncHandle::new(op_id));
        controller.register_online_worker(Arc::clone(&worker_handle));

        // While the worker has not exited, Pause/Abort MUST fail closed with
        // typed MaintenanceBusy naming the contract migration rather than
        // overwriting the receipt concurrently with the live worker
        // (F-143, ADR-0389 decision 4, MIG-024).
        let err = controller
            .stop_online_worker_if_matching_with_timeout(
                op_id,
                OnlineWorkerStopReason::Pause,
                Duration::from_millis(20),
            )
            .expect_err("unstopped worker must fail closed");
        assert_eq!(
            err,
            ContractMigrationControlPortError::Busy(
                riffdb_service::MaintenanceBusyV1::contract_migration(op_id),
            )
        );
        // The request is not withdrawn: the worker still sees it and records
        // it in the receipt when it stops.
        assert_eq!(
            worker_handle.stop_reason(),
            Some(OnlineWorkerStopReason::Pause)
        );

        assert!(controller.has_unhonoured_online_stop_request(op_id));
        // An Abort outranks the pending Pause; a later Pause does not
        // downgrade it.
        for reason in [OnlineWorkerStopReason::Abort, OnlineWorkerStopReason::Pause] {
            let _ = controller.stop_online_worker_if_matching_with_timeout(
                op_id,
                reason,
                Duration::from_millis(1),
            );
            assert_eq!(
                worker_handle.stop_reason(),
                Some(OnlineWorkerStopReason::Abort)
            );
        }

        // Once the worker signals completion, stop succeeds immediately.
        worker_handle.mark_finished();
        assert!(!controller.has_unhonoured_online_stop_request(op_id));
        controller
            .stop_online_worker_if_matching_with_timeout(
                op_id,
                OnlineWorkerStopReason::Pause,
                Duration::from_millis(20),
            )
            .expect("finished worker allows control transition");
    }

    #[test]
    fn f143_reconcile_after_reopen_takes_the_online_receipt_lock() {
        let directory = TestDirectory::new();
        let database = directory.0.join("primary.redb");
        let backups = directory.0.join("backups");
        let storage = RedbMaintenanceStorage::open_for_promotion_recovery(&database, &backups)
            .expect("maintenance storage");
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (triggers, _rx) = maintenance_trigger_channel();
        let controller = MaintenanceController::new(
            shared_maintenance_storage(storage),
            lifecycle,
            triggers,
            Vec::new(),
        );
        let real = crate::real_storage_support::RealStorage::open("f143-reconcile-lock");
        let shared_ports = real.storage.shared_read_ports();
        let build = crate::maintenance_driver::contract_migration_backup_build_metadata()
            .expect("build metadata");

        // With the lock free and no receipt on disk there is nothing to reconcile.
        assert!(
            controller
                .reconcile_online_migration_after_reopen(&shared_ports, &build)
                .expect("reconcile with a free lock")
                .is_none()
        );

        // The lock serializes mutators without blocking read-only observers
        // (GetContractMigrationOperation) or being confused with the offline
        // write lock.
        {
            let receipt_guard = controller
                .storage
                .try_lock_online_receipt()
                .expect("first online receipt mutator acquires lock");
            assert!(
                matches!(
                    controller.storage.try_lock_online_receipt(),
                    Err(std::sync::TryLockError::WouldBlock)
                ),
                "second concurrent receipt mutator must serialize on online_receipt_lock"
            );
            let r1 = controller
                .storage
                .try_read()
                .expect("read-only observer must not be blocked by online receipt lock");
            let r2 = controller.storage.try_read().expect("second reader");
            assert!(
                matches!(
                    controller.storage.try_write(),
                    Err(std::sync::TryLockError::WouldBlock)
                ),
                "offline write lock must block while readers hold maintenance storage"
            );
            drop((r1, r2, receipt_guard));
            let _w = controller
                .storage
                .try_write()
                .expect("offline write lock succeeds once readers drop");
        }

        // A mutator that died holding the lock poisons it. Reconciliation can
        // only observe that if it acquires the lock itself: a reconcile that
        // skipped the lock would report `Ok(None)` here.
        let poisoner = controller.storage.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.lock_online_receipt().expect("lock before panic");
            panic!("poison the online receipt lock");
        })
        .join();
        let error = controller
            .reconcile_online_migration_after_reopen(&shared_ports, &build)
            .expect_err("reconcile must take the online receipt lock");
        assert_eq!(error.kind(), StorageErrorKind::Unavailable);
    }

    // A start waits only for an online task whose own receipt is already
    // terminal, and only until that task releases the slot; the slot is free
    // when the waiter wakes. While the receipt is not terminal, no start waits
    // (ADR-0389 Amendment 2).
    #[test]
    fn only_a_finished_online_task_is_waited_for_and_its_release_frees_the_slot() {
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, _receiver) = controller(lifecycle);
        let mut receipt = prepared_create(31).receipt;
        let operation = receipt.operation_id();
        let holder = riffdb_service::MaintenanceBusyV1::online_backup(operation);
        let storage = controller.storage.clone();
        let held_custody = storage
            .custody()
            .try_acquire_online_task(holder)
            .expect("online task custody");
        {
            let mut slot = storage.write().expect("slot write");
            let mut owner = slot.ordinary_mut().expect("installed owner");
            assert_eq!(
                owner
                    .create_or_read_receipt(&receipt)
                    .expect("persist accepted receipt"),
                OfflineMaintenanceReceiptCreateResultV1::Created
            );
        }
        assert_eq!(
            controller.storage.finished_online_task(),
            None,
            "a holder whose receipt is not terminal is never waited for"
        );
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::failed(
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ))
            .expect("fail the receipt");
        {
            let mut slot = storage.write().expect("slot write");
            slot.ordinary_mut()
                .expect("installed owner")
                .replace_receipt(&receipt)
                .expect("publish the terminal receipt");
        }
        assert_eq!(controller.storage.finished_online_task(), Some(holder));
        assert!(
            !controller
                .storage
                .custody()
                .await_release(holder, Duration::from_millis(1)),
            "the wait is bounded while the task still holds custody"
        );

        let waiting = controller.storage.clone();
        let (started, started_signal) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            started.send(()).expect("signal waiting");
            let released = waiting
                .custody()
                .await_release(holder, terminal_release::TERMINAL_RELEASE_WAIT);
            (released, waiting.custody().current().is_none())
        });
        started_signal.recv().expect("waiter started");
        drop(held_custody);
        let (released, custody_free) = waiter.join().expect("waiter");
        assert!(released, "the release wakes the waiting start");
        assert!(custody_free, "custody is free when the waiting start wakes");
        assert_eq!(controller.storage.finished_online_task(), None);
    }

    // At most MAX_TERMINAL_RELEASE_WAITERS starts wait for a finished task's
    // release at once, each holding its waiter permit for the whole wait. A
    // start that finds every permit taken is refused at once with the busy
    // response naming the holder: it never takes a blocking thread, so the
    // waiting starts are still waiting, not timed out, when the task releases.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiting_starts_are_bounded_and_a_start_past_the_bound_is_refused_at_once() {
        use riffdb_service::PortCapacityPermit;
        use terminal_release::{
            MAX_TERMINAL_RELEASE_WAITERS, StartAttempt, StartAttemptOutcome,
            TerminalReleaseStartPermit,
        };

        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, _receiver) = controller(lifecycle);
        let operation = operation_id(41);
        let holder = riffdb_service::MaintenanceBusyV1::online_backup(operation);
        let storage = controller.storage.clone();
        let held = storage
            .custody()
            .try_acquire_online_task(holder)
            .expect("online task custody");
        let driver = BlockingPortDriver::with_limits(
            crate::runtime_support::RuntimeRoutingState::new(),
            2,
            64,
        )
        .expect("test driver");
        // Every first attempt meets the finished holder; the retry after the
        // release answers with the start's own value.
        let executor = driver.executor(move |attempt: StartAttempt<usize>| {
            Ok::<_, OfflineMaintenanceStartPortError>(if attempt.may_wait {
                StartAttemptOutcome::AwaitRelease {
                    holder,
                    start: attempt.start,
                }
            } else {
                StartAttemptOutcome::Answered(attempt.start)
            })
        });
        let control = RequestControl::new(std::time::Instant::now() + Duration::from_secs(60)).0;
        let submit = |value: usize| {
            let first = executor.reserve(&control).expect("start permit");
            Box::new(TerminalReleaseStartPermit {
                first,
                executor: executor.clone(),
                storage: storage.clone(),
            })
            .submit(value)
            .expect("start submitted")
        };

        let waiting: Vec<_> = (0..MAX_TERMINAL_RELEASE_WAITERS).map(submit).collect();
        tokio::time::timeout(
            terminal_release::TERMINAL_RELEASE_WAIT,
            storage.custody().waiters_full(),
        )
        .await
        .expect("the bounded starts are all waiting");
        for extra in 0..4 {
            assert!(
                matches!(
                    submit(MAX_TERMINAL_RELEASE_WAITERS + extra).await,
                    Ok(Err(OfflineMaintenanceStartPortError::Busy(found))) if found == holder
                ),
                "a start past the bound is refused busy naming the holder"
            );
            assert_eq!(storage.custody().free_waiters(), 0);
        }
        drop(held);
        for (value, receipt) in waiting.into_iter().enumerate() {
            assert!(
                matches!(receipt.await, Ok(Ok(answered)) if answered == value),
                "a waiting start is admitted after the release"
            );
        }
        assert_eq!(
            storage.custody().free_waiters(),
            MAX_TERMINAL_RELEASE_WAITERS,
            "every waiter permit is returned"
        );
        tokio::task::spawn_blocking(move || driver.shutdown_and_drain())
            .await
            .expect("drain task")
            .expect("clean shutdown");
    }

    // ADR-0389 Amendment 3: the promotion receipt-loss acknowledgement, a slot
    // writer that is not a start, is refused at once while an online task
    // whose receipt is not terminal holds the slot, taking no waiter place.
    // Once that task's receipt is terminal, the acknowledgement waits on a
    // waiter place for its release and is then answered.
    // req: PRT-005
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acknowledgement_waits_only_for_a_finished_online_task() {
        use riffdb_service::{
            AcknowledgePromotionReceiptLossResult as Outcome,
            PromotionReceiptLossAcknowledgementMode as Mode,
            PromotionReceiptLossAcknowledgementPortError as PortError,
        };
        use terminal_release::MAX_TERMINAL_RELEASE_WAITERS;

        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, _receiver) = controller(lifecycle);
        let mut receipt = prepared_create(43).receipt;
        let operation = receipt.operation_id();
        let holder = riffdb_service::MaintenanceBusyV1::online_backup(operation);
        let storage = controller.storage.clone();
        let driver = BlockingPortDriver::with_limits(
            crate::runtime_support::RuntimeRoutingState::new(),
            2,
            64,
        )
        .expect("test driver");
        let port = controller.promotion_receipt_loss_acknowledgement(&driver);
        let control = RequestControl::new(std::time::Instant::now() + Duration::from_secs(60)).0;

        let held_custody = storage
            .custody()
            .try_acquire_online_task(holder)
            .expect("online task custody");
        {
            let mut slot = storage.write().expect("online task slot");
            slot.ordinary_mut()
                .expect("installed owner")
                .create_or_read_receipt(&receipt)
                .expect("persist accepted receipt");
        }
        let running = port
            .reserve_acknowledgement(&control)
            .await
            .expect("acknowledgement permit")
            .submit(Mode::Acknowledge)
            .expect("acknowledgement submitted")
            .await;
        assert!(
            matches!(running, Ok(Err(PortError::Unavailable))),
            "a running holder is not waited for: {running:?}"
        );
        assert_eq!(
            storage.custody().free_waiters(),
            MAX_TERMINAL_RELEASE_WAITERS,
            "a refused writer took no waiter place"
        );

        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::failed(
                OfflineMaintenanceReceiptFailureV1::InternalFailure,
            ))
            .expect("fail the receipt");
        {
            let mut slot = storage.write().expect("online task slot");
            slot.ordinary_mut()
                .expect("installed owner")
                .replace_receipt(&receipt)
                .expect("publish the terminal receipt");
        }
        let waiting = port
            .reserve_acknowledgement(&control)
            .await
            .expect("acknowledgement permit")
            .submit(Mode::Acknowledge)
            .expect("acknowledgement submitted");
        tokio::time::timeout(
            terminal_release::TERMINAL_RELEASE_WAIT,
            storage.custody().a_waiter_claimed(),
        )
        .await
        .expect("the acknowledgement waits for the finished task");
        drop(held_custody);
        let answered = waiting.await;
        assert!(
            matches!(answered, Ok(Ok(Outcome::NoRetiredPromotion))),
            "the acknowledgement is answered after the release: {answered:?}"
        );
        assert_eq!(
            storage.custody().free_waiters(),
            MAX_TERMINAL_RELEASE_WAITERS
        );
        drop(port);
        tokio::task::spawn_blocking(move || driver.shutdown_and_drain())
            .await
            .expect("drain task")
            .expect("clean shutdown");
    }

    // A status read of an operation ID that a start publishes while the read
    // runs reports either nothing or the published receipt. It never treats
    // the receipt that appeared between its steps as corruption, and it
    // never fails the lifecycle closed: admission stays open.
    // req: MSC-004
    #[test]
    fn a_status_read_racing_the_first_create_reports_absent_or_the_published_receipt() {
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, _receiver) = controller(Arc::clone(&lifecycle));
        let receipt = prepared_create(23).receipt;
        let operation = receipt.operation_id();
        let creator = controller.storage.clone();
        riffdb_storage_redb::MaintenanceReceiptReader::on_next_offline_receipt_step_for_test(
            move || {
                let mut slot = creator.write().expect("slot");
                let mut owner = slot.ordinary_mut().expect("installed owner");
                assert_eq!(
                    owner
                        .create_or_read_receipt(&receipt)
                        .expect("publish the receipt mid-read"),
                    OfflineMaintenanceReceiptCreateResultV1::Created
                );
            },
        );
        let observed = status::offline_maintenance_status(&controller, operation)
            .expect("a receipt published mid-read is not corruption");
        if let Some(observed) = observed {
            assert_eq!(observed.operation_id(), operation);
            assert_eq!(
                observed.phase(),
                OfflineMaintenanceObservationPhase::Accepted
            );
        }
        assert!(
            lifecycle.ordinary_admission_available(),
            "a status read must never fail the lifecycle closed"
        );
        let after = status::offline_maintenance_status(&controller, operation)
            .expect("a later read")
            .expect("the published receipt");
        assert_eq!(after.phase(), OfflineMaintenanceObservationPhase::Accepted);
    }

    // With the slot write lock held by one writer and a second writer queued
    // behind it, every status read still answers from published receipts: a
    // `std` RwLock favours the waiting writer, so a status read that touched
    // the slot at all would park here until both writers finished.
    // req: MSC-003
    #[test]
    fn maintenance_status_reads_answer_while_the_slot_is_held_and_awaited() {
        let lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let (_directory, controller, _receiver) = controller(lifecycle);
        let receipt = prepared_create(21).receipt;
        let operation = receipt.operation_id();
        {
            let mut slot = controller.storage.write().expect("slot");
            let mut owner = slot.ordinary_mut().expect("installed owner");
            assert_eq!(
                owner
                    .create_or_read_receipt(&receipt)
                    .expect("persist accepted receipt"),
                OfflineMaintenanceReceiptCreateResultV1::Created
            );
        }

        let (held, held_signal) = std::sync::mpsc::channel();
        let (release, release_signal) = std::sync::mpsc::channel::<()>();
        let holder_storage = controller.storage.clone();
        let holder = std::thread::spawn(move || {
            let _slot = holder_storage.write().expect("first writer");
            held.send(()).expect("signal held");
            release_signal.recv().expect("release");
        });
        held_signal.recv().expect("slot held");
        let (queued, queued_signal) = std::sync::mpsc::channel();
        let waiter_storage = controller.storage.clone();
        let waiter = std::thread::spawn(move || {
            queued.send(()).expect("signal queued");
            let _slot = waiter_storage.write().expect("second writer");
        });
        queued_signal.recv().expect("second writer started");
        assert!(
            matches!(
                controller.storage.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ),
            "the slot is held for the whole check"
        );

        let observed = status::offline_maintenance_status(&controller, operation)
            .expect("GetOfflineMaintenanceOperation answers while the slot is held")
            .expect("the published receipt");
        assert_eq!(observed.operation_id(), operation);
        assert_eq!(
            observed.phase(),
            OfflineMaintenanceObservationPhase::Accepted
        );
        assert!(
            status::contract_migration_status(&controller, migration_operation_id(21))
                .expect("GetContractMigrationOperation answers while the slot is held")
                .is_none()
        );
        assert!(
            controller
                .installation_migration_receipts()
                .read(migration_operation_id(21))
                .expect("installation reads answer while the slot is held")
                .is_none()
        );
        assert!(
            controller
                .storage
                .receipts()
                .latest_contract_migration_operation_id()
                .expect("latest selection answers while the slot is held")
                .is_none()
        );

        release.send(()).expect("release the first writer");
        holder.join().expect("first writer");
        waiter.join().expect("second writer");
    }
}

#[cfg(test)]
#[path = "maintenance_adapter_cutover_quorum_tests.rs"]
mod cutover_quorum_publication_tests;
