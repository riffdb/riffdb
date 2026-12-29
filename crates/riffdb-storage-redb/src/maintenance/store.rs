use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

use riffdb_storage_api::{
    ContractMigrationReceiptV1, MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1,
    OfflineArchiveReceiptPersistencePort, OfflineBackupManifestIdentityV1, OfflineBackupManifestV1,
    OfflineBackupPersistencePort, OfflineMaintenanceReceiptCreateResultV1,
    OfflineMaintenanceReceiptCreateResultV2, OfflineMaintenanceReceiptCreateResultV4,
    OfflineMaintenanceReceiptInventoryV1, OfflineMaintenanceReceiptInventoryV2,
    OfflineMaintenanceReceiptInventoryV3, OfflineMaintenanceReceiptInventoryV4,
    OfflineMaintenanceReceiptPersistencePort, OfflineMaintenanceReceiptPhaseV1,
    OfflineMaintenanceReceiptReplaceResultV1, OfflineMaintenanceReceiptReplaceResultV2,
    OfflineMaintenanceReceiptReplaceResultV4, OfflineMaintenanceReceiptV1,
    OfflineMaintenanceReceiptV2, OfflineMaintenanceReceiptV3, OfflineMaintenanceReceiptV4,
    OfflineRestoreOverwritePolicyV1, OfflineRestoreResultV1, StartupValidationInputs, StorageError,
    StorageErrorKind, StorageValueError,
};
use riffdb_types::{
    BackupNameV1, ContractMigrationOperationId, OfflineMaintenanceOperationId,
    OfflineMaintenanceOperationKind, OfflineMaintenanceReplacementConfirmation,
};

use super::codec::{
    ARCHIVE_RECEIPT_FILE_SUFFIX, ARCHIVE_RECEIPT_TEMP_SUFFIX, MAX_MIGRATION_RECEIPT_BYTES,
    MAX_RECEIPT_BYTES, RECEIPT_FILE_SUFFIX, RECEIPT_TEMP_SUFFIX, RETIRE_RECEIPT_FILE_SUFFIX,
    RETIRE_RECEIPT_TEMP_SUFFIX, SCRUB_RECEIPT_FILE_SUFFIX, SCRUB_RECEIPT_TEMP_SUFFIX,
    decode_archive_receipt, decode_migration_receipt, decode_receipt, decode_retire_receipt,
    decode_scrub_receipt, encode_migration_receipt, encode_receipt, encode_retire_receipt,
    encode_scrub_receipt,
};
use super::failpoint::{RedbMaintenanceFailpoint, RedbMaintenanceTestController};
use super::path_guard::{PinnedDirectory, verify_regular_file_path};
use super::staged::{RedbSealedStagedRestore, RedbStagedRestore};
use crate::backup::{
    RedbOfflineBackup, lock_existing_target, validate_database_semantics, validate_immutable_backup,
};
use crate::error::storage_error;
use crate::native_file_custody::LegacyFileCustody;

#[path = "archive_reconciliation.rs"]
mod archive_reconciliation;

#[path = "archive_receipt_store.rs"]
mod archive_receipts;
use archive_receipts::{archive_receipt_file_name, read_archive_receipt_file};

#[path = "inspection_engine.rs"]
mod inspection_engine;
use inspection_engine::InspectionEngine;
#[path = "demotion_cutover_store.rs"]
mod demotion_cutover;
pub use demotion_cutover::PrimarySuffixV1;
#[path = "promotion_cutover_store.rs"]
mod promotion_cutover;
#[path = "promotion_reconciliation.rs"]
mod promotion_reconciliation;
pub(crate) use promotion_reconciliation::PromotionValidationBinding;
pub use promotion_reconciliation::{
    PromotionDiscoveryV1, PromotionReceiptFindingV1, PromotionReceiptLossAcknowledgementFailureV1,
    PromotionReceiptLossAcknowledgementModeV1, PromotionReceiptLossAcknowledgementV1,
    RetiredPromotionJoinV1, RetiredPromotionReceiptV1, RetiredPromotionV1,
};
#[path = "promotion_retirement_store.rs"]
mod promotion_retirement;
pub use promotion_retirement::{PromotionRetirementOutcomeV1, ValidatedPromotionSourceV1};
#[path = "promotion_receipt_store.rs"]
mod promotion_receipts;
use promotion_receipts::AcknowledgementWriteFailure;
#[cfg(feature = "test-fixtures")]
pub(crate) use promotion_receipts::rebind_receipt_loss_acknowledgement;
#[path = "restored_readiness.rs"]
mod restored_readiness;
// Qualify the intent owner and inventory before native transfer activation.
#[path = "publication_intent_store.rs"]
mod native_publication;
#[path = "publication_recovery.rs"]
mod native_recovery;
pub(super) use native_recovery::{NativePublicationStartup, NativeStartupOwner};
#[path = "online_migration_store.rs"]
pub(crate) mod online_migration_store;
pub use online_migration_store::DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES;
use online_migration_store::ONLINE_MIGRATIONS_DIRECTORY_NAME;
#[path = "artifact_handle.rs"]
mod artifact_handle;
pub use artifact_handle::MaintenanceArtifactHandle;
#[path = "receipt_reader.rs"]
mod receipt_reader;
pub use receipt_reader::{
    MaintenanceMigrationReadV1, MaintenanceMigrationReceiptV1, MaintenanceReceiptReader,
    OfflineMaintenanceReceiptReadV1,
};

const MAINTENANCE_DIRECTORY_NAME: &str = ".maintenance";
/// The join marker beside the maintenance receipts (ADR-0387 annex 4.5).
const CONTROL_JOIN_MARKER_FILE_NAME: &str = "control-join.v1";
const CONTROL_JOIN_MARKER_TEMP_FILE_NAME: &str = "control-join.v1.tmp";
const CONTROL_JOIN_MARKER_MAGIC: &[u8] = b"RDBJOIN1";
/// Magic, node id, cluster id and CRC-32C.
const CONTROL_JOIN_MARKER_BYTES: usize = 8 + 8 + 16 + 4;
/// Same-disk external monotonic rollback counter beside maintenance receipts
/// (ADR-0387 Amendment 10 item 1).
const CONTROL_ROLLBACK_MARKER_FILE_NAME: &str = "control-rollback.v1";
const CONTROL_ROLLBACK_MARKER_TEMP_FILE_NAME: &str = "control-rollback.v1.tmp";
const CONTROL_ROLLBACK_MARKER_MAGIC: &[u8] = b"RDBCRB01";
/// Magic (8), node id (8), cluster id (16), counter (8), max_acked_epoch (8),
/// max_acked_sequence (8), CRC-32C (4).
const CONTROL_ROLLBACK_MARKER_BYTES: usize = 8 + 8 + 16 + 8 + 8 + 8 + 4;
/// Durable rollback quarantine marker written on rollback detection
/// (ADR-0387 Amendment 10 items 1 and 2).
const CONTROL_ROLLBACK_QUARANTINE_FILE_NAME: &str = "control-rollback-quarantine.v1";
const CONTROL_ROLLBACK_QUARANTINE_TEMP_FILE_NAME: &str = "control-rollback-quarantine.v1.tmp";
const CONTROL_ROLLBACK_QUARANTINE_MAGIC: &[u8] = b"RDBCRQ01";
/// Magic (8), node id (8), cluster id (16), observed_counter (8),
/// observed_voted_term (8), observed_acked_epoch (8), observed_acked_sequence
/// (8), CRC-32C (4).
const CONTROL_ROLLBACK_QUARANTINE_BYTES: usize = 8 + 8 + 16 + 8 + 8 + 8 + 8 + 4;
const OWNERSHIP_LOCK_FILE_NAME: &str = "owner.lock";
const RECEIPTS_DIRECTORY_NAME: &str = "receipts";
const STAGED_DIRECTORY_NAME: &str = "staged";
const RETIRED_DIRECTORY_NAME: &str = "retired";
const MIGRATIONS_DIRECTORY_NAME: &str = "migrations";
const PROMOTIONS_DIRECTORY_NAME: &str = "replication_promotion";
const MIGRATION_CANDIDATE_FILE_NAME: &str = "candidate.bundle";
const MIGRATION_BUNDLE_FILE_NAME: &str = "migration.bundle";
const MIGRATION_RECEIPT_FILE_NAME: &str = "receipt-v1";
const MIGRATION_RECEIPT_TEMP_FILE_NAME: &str = ".receipt-v1.tmp";
const MIGRATION_RESERVATION_CHUNK_BYTES: usize = 64 * 1024;
const MAX_UNPUBLISHED_RECEIPT_TEMPS: usize = 256;

/// Move-only conservative disk reservation retained through backup and stage creation.
#[must_use = "dropping the reservation releases its conservative disk allocation"]
pub struct RedbMigrationDiskReservation {
    operation_id: ContractMigrationOperationId,
    target: Option<ReservedDiskFile>,
    backup: Option<ReservedDiskFile>,
}

impl RedbMigrationDiskReservation {
    /// Returns the exact accepted operation bound to this reservation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }

    /// Releases both allocations after their real artifacts are durable.
    pub fn release(mut self) -> Result<(), StorageError> {
        release_reserved_file(&mut self.target)?;
        release_reserved_file(&mut self.backup)
    }
}

impl std::fmt::Debug for RedbMigrationDiskReservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RedbMigrationDiskReservation([ALLOCATED])")
    }
}

struct ReservedDiskFile {
    path: PathBuf,
    file: File,
}

impl Drop for RedbMigrationDiskReservation {
    fn drop(&mut self) {
        let _ = release_reserved_file(&mut self.target);
        let _ = release_reserved_file(&mut self.backup);
    }
}

/// Why a create, restore or retire start names a backup it can never use.
///
/// Each refusal is decided from receipts and the backup root before any
/// receipt is written, so the refused request leaves nothing durable. It
/// carries no path or stored value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OfflineBackupNameRefusalV1 {
    /// A create receipt, a retirement or a published backup directory already
    /// holds the name. A backup name is never reused, so no retry of this
    /// create can succeed.
    AlreadyUsed,
    /// No backup with this name can be restored or retired: a restore names
    /// no published backup directory, and a retirement names no succeeded
    /// create receipt.
    NotFound,
    /// The name was retired. A retired name stays consumed (ADR-0050).
    Retired,
}

/// Filesystem evidence for one checked external maintenance receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RedbMaintenanceOperationEvidence {
    operation_id: OfflineMaintenanceOperationId,
    named_backup_matches: bool,
    staged_restore_matches: bool,
    configured_target_matches: bool,
    native_publication_target_owned: bool,
}

impl RedbMaintenanceOperationEvidence {
    /// Returns the receipt operation identity.
    #[must_use]
    pub const fn operation_id(self) -> OfflineMaintenanceOperationId {
        self.operation_id
    }

    /// Returns whether the complete immutable named backup matches the receipt.
    #[must_use]
    pub const fn named_backup_matches(self) -> bool {
        self.named_backup_matches
    }

    /// Returns whether a private stage retains the named backup's semantic identity.
    ///
    /// Exact bytes may differ after an accepted startup migration.
    #[must_use]
    pub const fn staged_restore_matches(self) -> bool {
        self.staged_restore_matches
    }

    /// Returns whether an incomplete restore's published target matches its backup.
    #[must_use]
    pub const fn configured_target_matches(self) -> bool {
        self.configured_target_matches
    }

    /// Returns ownership of the actual native publication candidate only.
    /// This grants no structural, catalog, startup or application-readiness proof.
    #[doc(hidden)]
    #[must_use]
    pub const fn native_publication_target_owned(self) -> bool {
        self.native_publication_target_owned
    }
}

/// Bounded startup reconciliation evidence for the reserved subtree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RedbMaintenanceReconciliation {
    receipts: OfflineMaintenanceReceiptInventoryV1,
    retire_receipts: OfflineMaintenanceReceiptInventoryV2,
    archive_receipts: OfflineMaintenanceReceiptInventoryV3,
    scrub_receipts: OfflineMaintenanceReceiptInventoryV4,
    migration_receipts: Vec<ContractMigrationReceiptV1>,
    operations: Vec<RedbMaintenanceOperationEvidence>,
    removed_unpublished_receipt_temps: usize,
    removed_unpublished_target_temps: usize,
    removed_incomplete_stages: usize,
    removed_terminal_stages: usize,
}

impl RedbMaintenanceReconciliation {
    fn with_migration_receipts(
        mut self,
        migration_receipts: Vec<ContractMigrationReceiptV1>,
    ) -> Result<Self, StorageError> {
        let ordinary_incomplete = self
            .receipts
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let retire_incomplete = self
            .retire_receipts
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let migration_incomplete = migration_receipts
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let archive_incomplete = self
            .archive_receipts
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let scrub_incomplete = self
            .scrub_receipts
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        if ordinary_incomplete
            .checked_add(retire_incomplete)
            .ok_or_else(limit_exceeded)?
            .checked_add(migration_incomplete)
            .ok_or_else(limit_exceeded)?
            .checked_add(archive_incomplete)
            .ok_or_else(limit_exceeded)?
            .checked_add(scrub_incomplete)
            .ok_or_else(limit_exceeded)?
            > 1
        {
            return Err(invariant());
        }
        self.migration_receipts = migration_receipts;
        Ok(self)
    }

    /// Borrows every checksum-validated receipt in canonical operation order.
    #[must_use]
    pub const fn receipts(&self) -> &OfflineMaintenanceReceiptInventoryV1 {
        &self.receipts
    }

    /// Borrows every checksum-validated retire-only V2 receipt.
    #[must_use]
    pub const fn retire_receipts(&self) -> &OfflineMaintenanceReceiptInventoryV2 {
        &self.retire_receipts
    }

    /// Borrows the exact archive selections and recovery states in canonical order.
    /// These receipts alone grant no staged validation or serving readiness.
    #[must_use]
    pub const fn archive_receipts(&self) -> &OfflineMaintenanceReceiptInventoryV3 {
        &self.archive_receipts
    }

    /// Borrows every checksum-validated scrub-only V4 receipt (ADR-0203).
    #[must_use]
    pub const fn scrub_receipts(&self) -> &OfflineMaintenanceReceiptInventoryV4 {
        &self.scrub_receipts
    }

    /// Borrows every checksum-validated migration receipt in operation order.
    #[must_use]
    pub fn migration_receipts(&self) -> &[ContractMigrationReceiptV1] {
        &self.migration_receipts
    }

    /// Borrows exact artifact evidence in the same canonical operation order.
    #[must_use]
    pub fn operations(&self) -> &[RedbMaintenanceOperationEvidence] {
        &self.operations
    }

    /// Returns incomplete temp files discarded because rename never published them.
    #[must_use]
    pub const fn removed_unpublished_receipt_temps(&self) -> usize {
        self.removed_unpublished_receipt_temps
    }

    /// Returns exact operation-bound target temps removed before their rename.
    #[must_use]
    pub const fn removed_unpublished_target_temps(&self) -> usize {
        self.removed_unpublished_target_temps
    }

    /// Returns incomplete private stages discarded before publication.
    #[must_use]
    pub const fn removed_incomplete_stages(&self) -> usize {
        self.removed_incomplete_stages
    }

    /// Returns no-longer-needed stages removed for terminal receipts.
    #[must_use]
    pub const fn removed_terminal_stages(&self) -> usize {
        self.removed_terminal_stages
    }
}

/// Handle bound to `<backup_root>/.maintenance/control-rollback*.v1` for
/// advancing the external acknowledged tail (at `FrontierReport` and clean
/// shutdown) or writing the durable quarantine marker at runtime
/// (ADR-0387 Amendment 10).
#[derive(Clone, Debug)]
pub struct ControlRollbackWriter {
    marker_path: PathBuf,
    quarantine_path: PathBuf,
    live: std::sync::Arc<std::sync::RwLock<bool>>,
    rollback_marker: std::sync::Arc<std::sync::Mutex<()>>,
    last_acked_tail: std::sync::Arc<std::sync::Mutex<(u64, u64)>>,
}

impl ControlRollbackWriter {
    /// Monotonically advances the marker's `(max_acked_epoch, max_acked_sequence)`
    /// when `(acked_epoch, acked_sequence)` strictly exceeds the last tail this
    /// handle persisted.
    pub fn advance_acked_tail(
        &self,
        identity: riffdb_storage_api::control_store::ControlStoreIdentityV1,
        acked_epoch: u64,
        acked_sequence: u64,
    ) -> Result<(), StorageError> {
        let live = self
            .live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*live {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let mut last = self
            .last_acked_tail
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if (acked_epoch, acked_sequence) <= *last {
            return Ok(());
        }
        let _marker = self
            .rollback_marker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        advance_control_rollback_marker_at(
            &self.marker_path,
            identity,
            0,
            acked_epoch,
            acked_sequence,
        )?;
        *last = (acked_epoch, acked_sequence);
        Ok(())
    }

    /// Writes `control-rollback-quarantine.v1` atomically and fsynced.
    pub fn write_quarantine(
        &self,
        quarantine: riffdb_storage_api::control_store::ControlRollbackQuarantineV1,
    ) -> Result<(), StorageError> {
        let live = self
            .live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*live {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let _marker = self
            .rollback_marker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::migration_stage::cutover_stage::write_file_durably(
            &self.quarantine_path,
            &encode_control_rollback_quarantine(quarantine),
        )
    }
}

/// Concrete owner of one configured database file and external backup root.
///
/// This adapter is intentionally neither `Clone` nor an ordinary operational
/// storage port. It owns only offline artifact and receipt mechanics.
pub struct RedbMaintenanceStorage {
    // Declared first so it drops before the ownership lock: a control store
    // never outlives the exclusive owner (ADR-0387 decision 11, premise U7).
    control_custody: crate::control_store::ControlStoreCustody,
    database_file: PathBuf,
    backup_root: PathBuf,
    receipts_directory: PathBuf,
    staged_directory: PathBuf,
    retired_directory: PathBuf,
    migrations_directory: PathBuf,
    database_parent_guard: PinnedDirectory,
    backup_root_guard: PinnedDirectory,
    maintenance_directory_guard: PinnedDirectory,
    receipts_directory_guard: PinnedDirectory,
    staged_directory_guard: PinnedDirectory,
    retired_directory_guard: PinnedDirectory,
    migrations_directory_guard: PinnedDirectory,
    promotion_directory_guard: Option<PinnedDirectory>,
    reconciled_promotion: Option<promotion_reconciliation::ReconciledPromotionReceipt>,
    promotion_receipt_finding: promotion_reconciliation::PromotionReceiptFindingV1,
    ownership_lock_path: PathBuf,
    ownership_lock: crate::source_execution_domain::ConfiguredMaintenanceLockV1,
    source_execution: Option<crate::source_execution_domain::ConfiguredSourceExecutionDomainV1>,
    test_controller: Option<RedbMaintenanceTestController>,
    retained_publication: super::retained_publication::RetainedPublicationSlot,
    receipt_reader: MaintenanceReceiptReader,
    /// The journal extent profile the configured database runs with; every
    /// source this owner opens for a promotion uses it.
    journal_extent_profile: crate::journal::JournalExtentProfile,
}

impl std::fmt::Debug for RedbMaintenanceStorage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedbMaintenanceStorage")
            .field("paths", &"[REDACTED]")
            .finish()
    }
}

impl RedbMaintenanceStorage {
    pub(in crate::maintenance) fn retain_verified_publication(
        &self,
        owner: super::retained_publication::RetainedPublication,
    ) -> Result<(), StorageError> {
        self.retained_publication.install(owner)
    }

    /// Opens, validates, and reconciles the complete reserved maintenance subtree.
    pub fn open(
        database_file: impl AsRef<Path>,
        backup_root: impl AsRef<Path>,
    ) -> Result<(Self, RedbMaintenanceReconciliation), StorageError> {
        Self::open_inner(database_file.as_ref(), backup_root.as_ref(), None)
    }

    /// Opens with one closed process-test failpoint controller.
    #[doc(hidden)]
    pub fn open_with_test_controller(
        database_file: impl AsRef<Path>,
        backup_root: impl AsRef<Path>,
        controller: RedbMaintenanceTestController,
    ) -> Result<(Self, RedbMaintenanceReconciliation), StorageError> {
        Self::open_inner(
            database_file.as_ref(),
            backup_root.as_ref(),
            Some(controller),
        )
    }

    /// Proves that the configured target is absent, empty, or backend-corrupt.
    ///
    /// `false` means only that the backend file opens; complete authoritative
    /// RiffDB startup validation remains mandatory before ordinary readiness.
    /// Environmental or uncertain open failures are returned rather than
    /// being treated as permission to replace the target.
    pub fn configured_target_requires_recovery(&self) -> Result<bool, StorageError> {
        self.verify_path_ownership()?;
        let requires_recovery = match fs::symlink_metadata(&self.database_file) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
            Err(error) => Err(io_unavailable(error)),
            Ok(metadata) if !metadata.file_type().is_file() => Err(corrupt()),
            Ok(metadata) if metadata.len() == 0 => Ok(true),
            Ok(_) => {
                let v2_marker = crate::durable_format_marker_path(&self.database_file);
                let v1_marker = PathBuf::from({
                    let mut raw = self.database_file.as_os_str().to_os_string();
                    raw.push(".riffdb-format-v1");
                    raw
                });
                let has_marker = v2_marker.try_exists().map_err(io_unavailable)?
                    || v1_marker.try_exists().map_err(io_unavailable)?;
                if has_marker
                    && !matches!(
                        crate::format_preflight::preflight_durable_format_path(&self.database_file),
                        Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
                    )
                {
                    // Never open or mutate `self.database_file` via `lock_existing_target`
                    // when a durable-format marker refuses or requires a format upgrade;
                    // startup format preflight owns fail-closed reporting.
                    Ok(false)
                } else {
                    // Opening the engine for writing rewrites its header, so a
                    // store this build refuses is refused before that open.
                    crate::store_identity_probe::refuse_undecodable_follower_record(
                        &self.database_file,
                    )?;
                    match lock_existing_target(&self.database_file)? {
                        Some(database) => {
                            drop(database);
                            Ok(false)
                        }
                        None => Ok(true),
                    }
                }
            }
        }?;
        self.verify_path_ownership()?;
        Ok(requires_recovery)
    }

    fn open_inner(
        database_file: &Path,
        backup_root: &Path,
        test_controller: Option<RedbMaintenanceTestController>,
    ) -> Result<(Self, RedbMaintenanceReconciliation), StorageError> {
        let mut storage = Self::acquire_owner(database_file, backup_root, test_controller)?;
        let reconciliation = storage.reconcile_for_startup()?;
        Ok((storage, reconciliation))
    }

    /// Completes the same whole-owner reconciliation as ordinary open without
    /// releasing its lock. Promotion recovery must first establish its exact
    /// successful join; this method cannot waive unresolved promotion evidence.
    pub fn reconcile_for_startup(&mut self) -> Result<RedbMaintenanceReconciliation, StorageError> {
        self.verify_path_ownership()?;
        // Complete any online contract migration whose atomic `stage -> database_file`
        // rename succeeded before a crash interrupted post-rename sidecar publication
        // and predecessor journal/sealed-extent cleanup (F-130/F-131).
        self.complete_interrupted_online_migration_cutover_if_needed()?;
        // Validate migration evidence without releasing reservations before
        // the whole maintenance owner (including native publication) is checked.
        let migration_receipts = self.validate_migration_inventory_mode(false)?;
        let online_receipts = self.online_contract_migration_receipts()?;
        self.remove_orphaned_migration_stage_fences(
            migration_receipts
                .iter()
                .map(ContractMigrationReceiptV1::operation_id)
                .chain(
                    online_receipts
                        .iter()
                        .map(riffdb_storage_api::OnlineContractMigrationReceiptV1::operation_id),
                ),
        )?;
        let reconciliation = self
            .reconcile()?
            .with_migration_receipts(migration_receipts)?;
        self.release_migration_reservations(reconciliation.migration_receipts())?;
        Ok(reconciliation)
    }

    fn acquire_owner(
        database_file: &Path,
        backup_root: &Path,
        test_controller: Option<RedbMaintenanceTestController>,
    ) -> Result<Self, StorageError> {
        let database_file = resolve_database_file(database_file)?;
        validate_configured_paths(&database_file, backup_root)?;
        ensure_checked_backup_root_directory(backup_root)?;
        let database_parent = database_file.parent().ok_or_else(invariant)?;
        let database_parent_guard = PinnedDirectory::open(database_parent)?;
        let backup_root_guard = PinnedDirectory::open(backup_root)?;
        database_parent_guard.verify()?;
        backup_root_guard.verify()?;

        let maintenance_directory = backup_root.join(MAINTENANCE_DIRECTORY_NAME);
        create_checked_directory(&maintenance_directory)?;
        backup_root_guard.verify()?;
        let maintenance_directory_guard = PinnedDirectory::open(&maintenance_directory)?;
        let ownership_lock_path = maintenance_directory.join(OWNERSHIP_LOCK_FILE_NAME);
        let ownership_lock = acquire_exclusive_ownership_lock(&ownership_lock_path)?;

        let receipts_directory = maintenance_directory.join(RECEIPTS_DIRECTORY_NAME);
        let staged_directory = maintenance_directory.join(STAGED_DIRECTORY_NAME);
        let retired_directory = maintenance_directory.join(RETIRED_DIRECTORY_NAME);
        let migrations_directory = maintenance_directory.join(MIGRATIONS_DIRECTORY_NAME);
        create_checked_directory(&receipts_directory)?;
        create_checked_directory(&staged_directory)?;
        create_checked_directory(&retired_directory)?;
        create_checked_directory(&migrations_directory)?;
        maintenance_directory_guard.verify()?;
        let receipts_directory_guard = PinnedDirectory::open(&receipts_directory)?;
        let staged_directory_guard = PinnedDirectory::open(&staged_directory)?;
        let retired_directory_guard = PinnedDirectory::open(&retired_directory)?;
        let migrations_directory_guard = PinnedDirectory::open(&migrations_directory)?;
        let promotion_directory_guard =
            maintenance_directory_guard.child_directory(OsStr::new(PROMOTIONS_DIRECTORY_NAME))?;
        maintenance_directory_guard.remove_file_if_present(OsStr::new(
            promotion_receipts::RECEIPT_LOSS_ACKNOWLEDGEMENT_TEMP,
        ))?;
        validate_reserved_inventory(&maintenance_directory)?;
        let receipt_reader = MaintenanceReceiptReader::retain(
            &backup_root_guard,
            &maintenance_directory_guard,
            &receipts_directory_guard,
            &migrations_directory_guard,
        )?;

        let storage = Self {
            control_custody: crate::control_store::ControlStoreCustody::new(),
            database_file,
            backup_root: backup_root.to_path_buf(),
            receipts_directory,
            staged_directory,
            retired_directory,
            migrations_directory,
            database_parent_guard,
            backup_root_guard,
            maintenance_directory_guard,
            receipts_directory_guard,
            staged_directory_guard,
            retired_directory_guard,
            migrations_directory_guard,
            promotion_directory_guard,
            reconciled_promotion: None,
            promotion_receipt_finding: promotion_reconciliation::PromotionReceiptFindingV1::default(
            ),
            ownership_lock_path,
            ownership_lock: crate::source_execution_domain::ConfiguredMaintenanceLockV1::original(
                ownership_lock,
            ),
            source_execution: None,
            test_controller,
            retained_publication: super::retained_publication::RetainedPublicationSlot::default(),
            receipt_reader,
            journal_extent_profile: crate::journal::JournalExtentProfile::Standard,
        };
        storage.verify_path_custody()?;
        Ok(storage)
    }

    fn verify_path_ownership(&self) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        self.require_no_unreconciled_promotion()
    }

    fn verify_path_custody(&self) -> Result<(), StorageError> {
        self.database_parent_guard.verify()?;
        self.backup_root_guard.verify()?;
        self.maintenance_directory_guard.verify()?;
        self.receipts_directory_guard.verify()?;
        self.staged_directory_guard.verify()?;
        self.retired_directory_guard.verify()?;
        self.migrations_directory_guard.verify()?;
        match &self.promotion_directory_guard {
            Some(directory) => directory.verify_private()?,
            None if self
                .maintenance_directory_guard
                .child_directory(OsStr::new(PROMOTIONS_DIRECTORY_NAME))?
                .is_some() =>
            {
                return Err(corrupt());
            }
            None => {}
        }
        verify_regular_file_path(self.ownership_lock.file()?, &self.ownership_lock_path)
    }

    /// Creates this database's control store under the exclusive owner, with
    /// the node id `node_entropy` denotes (ADR-0387 decision 11). The caller
    /// samples the entropy; all-zero entropy and an existing store are
    /// refused. Creations and opens through one owner are serialized, so
    /// concurrent callers cannot interleave their file steps.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn create_control_store(
        &self,
        node_entropy: riffdb_storage_api::control_store::ControlNodeEntropyV1,
        cluster_id: riffdb_storage_api::control_store::ControlClusterIdV1,
    ) -> Result<crate::RedbControlStore, StorageError> {
        self.verify_path_ownership()?;
        let _files = self.control_custody.lock_files();
        crate::RedbControlStore::create(
            &crate::control_store_path(&self.database_file),
            node_entropy,
            cluster_id,
            None,
            &self.control_custody,
            Some(self.control_rollback_marker_path()),
        )
    }

    /// Creates this database's control store with `genesis` written in its
    /// first transaction (ADR-0414 decisions 4(c) and 5): the store becomes
    /// visible only with its identity and its seed or initial membership.
    pub fn create_control_store_with_genesis(
        &self,
        node_entropy: riffdb_storage_api::control_store::ControlNodeEntropyV1,
        cluster_id: riffdb_storage_api::control_store::ControlClusterIdV1,
        genesis: &riffdb_storage_api::control_store::ControlStoreGenesisV1,
    ) -> Result<crate::RedbControlStore, StorageError> {
        self.verify_path_ownership()?;
        let _files = self.control_custody.lock_files();
        crate::RedbControlStore::create(
            &crate::control_store_path(&self.database_file),
            node_entropy,
            cluster_id,
            Some(genesis),
            &self.control_custody,
            Some(self.control_rollback_marker_path()),
        )
    }

    /// The join marker's path, `<backup_root>/.maintenance/control-join.v1`
    /// (ADR-0387 annex 4.5).
    fn control_join_marker_path(&self) -> PathBuf {
        self.backup_root
            .join(MAINTENANCE_DIRECTORY_NAME)
            .join(CONTROL_JOIN_MARKER_FILE_NAME)
    }

    /// The external monotonic rollback counter's path,
    /// `<backup_root>/.maintenance/control-rollback.v1` (ADR-0387 Amendment 10).
    fn control_rollback_marker_path(&self) -> PathBuf {
        self.backup_root
            .join(MAINTENANCE_DIRECTORY_NAME)
            .join(CONTROL_ROLLBACK_MARKER_FILE_NAME)
    }

    /// The durable rollback quarantine marker's path,
    /// `<backup_root>/.maintenance/control-rollback-quarantine.v1` (ADR-0387
    /// Amendment 10).
    fn control_rollback_quarantine_path(&self) -> PathBuf {
        self.backup_root
            .join(MAINTENANCE_DIRECTORY_NAME)
            .join(CONTROL_ROLLBACK_QUARANTINE_FILE_NAME)
    }

    /// Reads the external same-disk rollback counter marker, or `None` when
    /// absent. A damaged marker is corrupt.
    pub fn read_control_rollback_marker(
        &self,
    ) -> Result<Option<riffdb_storage_api::control_store::ControlRollbackMarkerV1>, StorageError>
    {
        self.verify_path_ownership()?;
        let _marker = self.control_custody.lock_rollback_marker();
        read_control_rollback_marker_at(&self.control_rollback_marker_path())
    }

    /// Monotonically advances the external same-disk rollback marker for
    /// `identity` to at least `(counter, acked_epoch, acked_sequence)`,
    /// fsynced. Refuses `RequestConflict` if an existing marker names another
    /// identity.
    pub fn advance_control_rollback_marker(
        &self,
        identity: riffdb_storage_api::control_store::ControlStoreIdentityV1,
        counter: u64,
        acked_epoch: u64,
        acked_sequence: u64,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let _marker = self.control_custody.lock_rollback_marker();
        advance_control_rollback_marker_at(
            &self.control_rollback_marker_path(),
            identity,
            counter,
            acked_epoch,
            acked_sequence,
        )
    }

    /// Reads the durable rollback quarantine marker, or `None` when absent.
    pub fn read_control_rollback_quarantine(
        &self,
    ) -> Result<Option<riffdb_storage_api::control_store::ControlRollbackQuarantineV1>, StorageError>
    {
        self.verify_path_ownership()?;
        let _marker = self.control_custody.lock_rollback_marker();
        read_control_rollback_quarantine_at(&self.control_rollback_quarantine_path())
    }

    /// Writes the durable rollback quarantine marker, fsynced.
    pub fn write_control_rollback_quarantine(
        &self,
        quarantine: riffdb_storage_api::control_store::ControlRollbackQuarantineV1,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let _marker = self.control_custody.lock_rollback_marker();
        crate::migration_stage::cutover_stage::write_file_durably(
            &self.control_rollback_quarantine_path(),
            &encode_control_rollback_quarantine(quarantine),
        )
    }

    /// Returns a lightweight handle that advances the external same-disk
    /// rollback marker's acknowledged tail or writes the quarantine marker
    /// under this owner's control-file custody lock (ADR-0387 Amendment 10).
    #[must_use]
    pub fn control_rollback_writer(&self) -> ControlRollbackWriter {
        ControlRollbackWriter {
            marker_path: self.control_rollback_marker_path(),
            quarantine_path: self.control_rollback_quarantine_path(),
            live: self.control_custody.share(),
            rollback_marker: self.control_custody.share_rollback_marker(),
            last_acked_tail: std::sync::Arc::new(std::sync::Mutex::new((0, 0))),
        }
    }

    /// Writes the join marker naming `identity`, fsynced, once the control
    /// store is durable (ADR-0414 decision 4(d)). A marker already naming
    /// `identity` is left as it is; one naming another is refused as a
    /// conflict and kept.
    pub fn write_control_join_marker(
        &self,
        identity: riffdb_storage_api::control_store::ControlStoreIdentityV1,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let _files = self.control_custody.lock_files();
        match self.read_control_join_marker_unlocked()? {
            Some(existing) if existing == identity => return Ok(()),
            Some(_) => return Err(storage_error(StorageErrorKind::RequestConflict)),
            None => {}
        }
        crate::migration_stage::cutover_stage::write_file_durably(
            &self.control_join_marker_path(),
            &encode_control_join_marker(identity),
        )
    }

    /// The identity the join marker names, or `None` without a marker. A
    /// marker that fails its check is corrupt.
    pub fn read_control_join_marker(
        &self,
    ) -> Result<Option<riffdb_storage_api::control_store::ControlStoreIdentityV1>, StorageError>
    {
        self.verify_path_ownership()?;
        let _files = self.control_custody.lock_files();
        self.read_control_join_marker_unlocked()
    }

    fn read_control_join_marker_unlocked(
        &self,
    ) -> Result<Option<riffdb_storage_api::control_store::ControlStoreIdentityV1>, StorageError>
    {
        let path = self.control_join_marker_path();
        let mut bytes = Vec::new();
        match std::fs::File::open(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
            Ok(file) => {
                use std::io::Read as _;
                file.take(CONTROL_JOIN_MARKER_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            }
        }
        decode_control_join_marker(&bytes).map(Some)
    }

    /// Opens this database's existing control store under the exclusive
    /// owner. Every operation on it is refused once this owner is released.
    pub fn open_control_store(&self) -> Result<crate::RedbControlStore, StorageError> {
        self.verify_path_ownership()?;
        let _files = self.control_custody.lock_files();
        crate::RedbControlStore::open(
            &crate::control_store_path(&self.database_file),
            &self.control_custody,
            Some(self.control_rollback_marker_path()),
        )
    }

    /// Returns a path-guarded [`MaintenanceArtifactHandle`] so long online
    /// backup, scrub, and restore staging phases run under `MaintenanceCustody`
    /// with no slot guard (`ADR-0389` decision 7).
    pub fn artifact_handle(&self) -> Result<MaintenanceArtifactHandle, StorageError> {
        self.verify_path_ownership()?;
        MaintenanceArtifactHandle::retain(
            self.database_file.clone(),
            self.backup_root.clone(),
            self.staged_directory.clone(),
            self.retired_directory.clone(),
            &self.database_parent_guard,
            &self.backup_root_guard,
            &self.maintenance_directory_guard,
            &self.staged_directory_guard,
            &self.retired_directory_guard,
            self.test_controller.clone(),
        )
    }

    /// The lock-free reader of this owner's published receipts (ADR-0389
    /// decision 1). It stays valid while the owner is loaned out.
    #[must_use]
    pub fn receipt_reader(&self) -> MaintenanceReceiptReader {
        self.receipt_reader.clone()
    }

    /// Returns the exact configured database file for server-private validation.
    #[must_use]
    pub fn configured_database_file(&self) -> &Path {
        &self.database_file
    }

    /// Selects the journal extent profile the configured database runs
    /// with, so a store this owner opens for a promotion keeps the profile
    /// an ordinary open of the same configuration selects. The default is
    /// [`crate::journal::JournalExtentProfile::Standard`].
    pub fn set_journal_extent_profile(&mut self, profile: crate::journal::JournalExtentProfile) {
        self.journal_extent_profile = profile;
    }

    /// The journal extent profile this owner opens promoted sources with.
    #[must_use]
    pub const fn journal_extent_profile(&self) -> crate::journal::JournalExtentProfile {
        self.journal_extent_profile
    }

    /// Returns whether an offline failpoint test controller is bound to this storage owner.
    #[doc(hidden)]
    #[must_use]
    pub const fn has_test_controller(&self) -> bool {
        self.test_controller.is_some()
    }

    /// Durably accepts immutable canonical artifacts before database drain.
    pub fn accept_contract_migration(
        &self,
        receipt: &ContractMigrationReceiptV1,
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != riffdb_storage_api::ContractMigrationReceiptPhaseV1::Accepted
            || !artifact_matches(receipt.operation_artifacts().candidate(), candidate_bundle)
            || !artifact_matches(receipt.operation_artifacts().migration(), migration_bundle)
        {
            return Err(invariant());
        }
        let directory = self.migration_operation_directory(receipt.operation_id());
        match fs::symlink_metadata(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (v1, v2, v3, v4, _) = self.read_complete_inventory(false)?;
                if v1
                    .receipts()
                    .iter()
                    .any(|r| !r.current_phase().is_terminal())
                    || v2
                        .receipts()
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || v3
                        .receipts()
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || v4
                        .receipts()
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || self
                        .validate_migration_inventory()?
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || self.has_active_online_contract_migration()?
                {
                    return Err(invariant());
                }
                create_checked_directory(&directory)?;
                write_new_synced(
                    &directory.join(MIGRATION_CANDIDATE_FILE_NAME),
                    candidate_bundle,
                )?;
                write_new_synced(
                    &directory.join(MIGRATION_BUNDLE_FILE_NAME),
                    migration_bundle,
                )?;
                // Published by rename, so a lock-free reader never sees a
                // partly written first receipt (ADR-0389 decision 4).
                publish_first_receipt(
                    &directory.join(MIGRATION_RECEIPT_TEMP_FILE_NAME),
                    &directory.join(MIGRATION_RECEIPT_FILE_NAME),
                    &encode_migration_receipt(receipt)?,
                )?;
                crate::backup::sync_directory(&directory)?;
                crate::backup::sync_directory(&self.migrations_directory)?;
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                let existing =
                    read_migration_receipt_file(&directory.join(MIGRATION_RECEIPT_FILE_NAME))?;
                let candidate = read_bounded_file(
                    &directory.join(MIGRATION_CANDIDATE_FILE_NAME),
                    receipt.operation_artifacts().candidate().length(),
                )?;
                let migration = read_bounded_file(
                    &directory.join(MIGRATION_BUNDLE_FILE_NAME),
                    receipt.operation_artifacts().migration().length(),
                )?;
                if existing != *receipt
                    || candidate != candidate_bundle
                    || migration != migration_bundle
                {
                    return Err(corrupt());
                }
            }
            Ok(_) => return Err(corrupt()),
        }
        self.verify_path_ownership()
    }

    /// Computes the exact concrete SHA-256 identities used by protected artifacts.
    pub fn contract_migration_operation_artifacts(
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
    ) -> Result<riffdb_storage_api::ContractMigrationOperationArtifactsV1, StorageError> {
        use riffdb_storage_api::{
            ContractMigrationArtifactFileV1, ContractMigrationOperationArtifactsV1,
        };
        let candidate_length = u64::try_from(candidate_bundle.len()).map_err(|_| invariant())?;
        let migration_length = u64::try_from(migration_bundle.len()).map_err(|_| invariant())?;
        let candidate = ContractMigrationArtifactFileV1::new(
            candidate_length,
            <[u8; 32]>::from(Sha256::digest(candidate_bundle)),
        )
        .map_err(|_| invariant())?;
        let migration = ContractMigrationArtifactFileV1::new(
            migration_length,
            <[u8; 32]>::from(Sha256::digest(migration_bundle)),
        )
        .map_err(|_| invariant())?;
        Ok(ContractMigrationOperationArtifactsV1::new(
            candidate, migration,
        ))
    }

    /// Reads one checksummed protected migration receipt.
    pub fn read_contract_migration_receipt(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<ContractMigrationReceiptV1>, StorageError> {
        self.verify_path_ownership()?;
        let path = self
            .migration_operation_directory(operation_id)
            .join(MIGRATION_RECEIPT_FILE_NAME);
        let result = match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                read_migration_receipt_file(&path).map(Some)
            }
            Ok(_) => Err(corrupt()),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    /// Atomically advances a receipt from an exact current prefix.
    pub fn replace_contract_migration_receipt(
        &self,
        expected: &ContractMigrationReceiptV1,
        replacement: &ContractMigrationReceiptV1,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if !migration_receipt_extends(replacement, expected) {
            return Err(invariant());
        }
        let directory = self.migration_operation_directory(expected.operation_id());
        let destination = directory.join(MIGRATION_RECEIPT_FILE_NAME);
        if read_migration_receipt_file(&destination)? != *expected {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let temporary = directory.join(MIGRATION_RECEIPT_TEMP_FILE_NAME);
        let mut temporary_file = TemporaryReceiptFile::create(&temporary)?;
        temporary_file.write_all(&encode_migration_receipt(replacement)?)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptFileSync, false)?;
        temporary_file.sync_all()?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptFileSync, false)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptRename, false)?;
        fs::rename(&temporary, &destination).map_err(io_unavailable)?;
        temporary_file.published = true;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptRename, true)?;
        crate::backup::sync_directory(&directory)?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptParentSync, true)?;
        self.verify_path_ownership()
    }

    /// Reads and rechecks the canonical artifact pair used by restart recovery.
    pub fn read_contract_migration_artifacts(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(Vec<u8>, Vec<u8>), StorageError> {
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        let directory = self.migration_operation_directory(operation_id);
        let candidate = read_bounded_file(
            &directory.join(MIGRATION_CANDIDATE_FILE_NAME),
            receipt.operation_artifacts().candidate().length(),
        )?;
        let migration = read_bounded_file(
            &directory.join(MIGRATION_BUNDLE_FILE_NAME),
            receipt.operation_artifacts().migration().length(),
        )?;
        if !artifact_matches(receipt.operation_artifacts().candidate(), &candidate)
            || !artifact_matches(receipt.operation_artifacts().migration(), &migration)
        {
            return Err(corrupt());
        }
        Ok((candidate, migration))
    }

    /// Conservatively allocates backup, stage-growth, and scratch capacity.
    pub fn reserve_contract_migration_disk(
        &self,
        operation_id: ContractMigrationOperationId,
        semantic_write_bytes: u64,
    ) -> Result<RedbMigrationDiskReservation, StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase() != riffdb_storage_api::ContractMigrationReceiptPhaseV1::Preflight
        {
            return Err(invariant());
        }
        let database = fs::symlink_metadata(&self.database_file).map_err(io_unavailable)?;
        if !database.file_type().is_file() || database.file_type().is_symlink() {
            return Err(corrupt());
        }
        let artifact_bytes = receipt
            .operation_artifacts()
            .candidate()
            .length()
            .checked_add(receipt.operation_artifacts().migration().length())
            .ok_or_else(limit_exceeded)?;
        let duplicated_semantic_bytes = semantic_write_bytes
            .checked_mul(2)
            .ok_or_else(limit_exceeded)?;
        let target_bytes = database
            .len()
            .checked_add(duplicated_semantic_bytes)
            .and_then(|bytes| bytes.checked_add(artifact_bytes))
            .ok_or_else(limit_exceeded)?;
        let target_path = self.contract_migration_reservation_path(operation_id)?;
        let backup_path = self
            .migrations_directory
            .join(format!(".{operation_id}.backup-reservation"));
        let target = reserve_disk_file(&target_path, target_bytes)?;
        let backup = match reserve_disk_file(&backup_path, database.len()) {
            Ok(file) => file,
            Err(error) => {
                let mut target = Some(target);
                let _ = release_reserved_file(&mut target);
                return Err(error);
            }
        };
        self.verify_path_ownership()?;
        Ok(RedbMigrationDiskReservation {
            operation_id,
            target: Some(target),
            backup: Some(backup),
        })
    }

    /// Creates or revalidates the deterministic immutable pre-migration backup.
    pub fn create_contract_migration_backup(
        &self,
        operation_id: ContractMigrationOperationId,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<
        (
            BackupNameV1,
            OfflineBackupManifestV1,
            OfflineBackupManifestIdentityV1,
        ),
        StorageError,
    > {
        self.verify_path_ownership()?;
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase() != riffdb_storage_api::ContractMigrationReceiptPhaseV1::Preflight
        {
            return Err(invariant());
        }
        let name =
            BackupNameV1::new(format!("pre-migration-{operation_id}")).map_err(|_| invariant())?;
        let directory = self.named_backup_directory(&name);
        let (manifest, published_now) = match fs::symlink_metadata(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (
                RedbOfflineBackup::bind(&self.database_file, &directory)
                    .create_offline_backup(build)?,
                true,
            ),
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                (validate_immutable_backup(&directory)?.0, false)
            }
            Ok(_) => return Err(corrupt()),
        };
        let (validated, identity) = validate_immutable_backup(&directory)?;
        if manifest != validated || identity.database_id() != receipt.database_id() {
            return Err(corrupt());
        }
        if published_now {
            self.hit(RedbMaintenanceFailpoint::AfterNamedBackupPublication, true)?;
        }
        self.verify_path_ownership()?;
        Ok((name, manifest, identity))
    }

    /// Materializes the immutable operation backup into a protected sibling stage.
    pub fn materialize_contract_migration_stage(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(PathBuf, [u8; 32]), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if !matches!(
            receipt.current_phase(),
            riffdb_storage_api::ContractMigrationReceiptPhaseV1::Staging
                | riffdb_storage_api::ContractMigrationReceiptPhaseV1::Transforming
                | riffdb_storage_api::ContractMigrationReceiptPhaseV1::RebuildingProjections
                | riffdb_storage_api::ContractMigrationReceiptPhaseV1::ValidatingStage
                | riffdb_storage_api::ContractMigrationReceiptPhaseV1::Publishing
        ) {
            return Err(invariant());
        }
        let backup_name = receipt.backup_name().ok_or_else(corrupt)?;
        let expected_manifest = receipt.backup_manifest().ok_or_else(corrupt)?;
        let (manifest, identity) =
            validate_immutable_backup(&self.named_backup_directory(backup_name))?;
        if &identity != expected_manifest {
            return Err(corrupt());
        }
        let source = self
            .named_backup_directory(backup_name)
            .join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
        let source_format_marker = self
            .named_backup_directory(backup_name)
            .join(crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME);
        let stage = self.contract_migration_stage_path(operation_id)?;
        let stage_format_marker = crate::durable_format_marker_path(&stage);
        let stage_tmp = stage.with_extension("stage.tmp");
        let stage_format_marker_tmp = stage_format_marker.with_extension("stage.tmp");
        let materialized_now = match fs::symlink_metadata(&stage) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Remove any partial temp files left by an interrupted copy so
                // stage materialization is crash-idempotent (F-90).
                remove_regular_file_if_present(&stage_tmp)?;
                remove_regular_file_if_present(&stage_format_marker_tmp)?;
                remove_regular_file_if_present(&stage_format_marker)?;
                crate::store::discard_replaced_derived_sidecar(&stage)?;
                copy_new_synced(&source, &stage_tmp)?;
                // CVT-013: the stage, opened as a store, carries this
                // release's fence before its v2 marker.
                crate::format_preflight::ensure_current_fence(&stage)
                    .map_err(crate::store::format_preflight_storage_error)?;
                copy_new_synced(&source_format_marker, &stage_format_marker_tmp)?;
                self.database_parent_guard.sync()?;
                fs::rename(&stage_format_marker_tmp, &stage_format_marker)
                    .map_err(io_unavailable)?;
                fs::rename(&stage_tmp, &stage).map_err(io_unavailable)?;
                self.database_parent_guard.sync()?;
                true
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                remove_regular_file_if_present(&stage_tmp)?;
                remove_regular_file_if_present(&stage_format_marker_tmp)?;
                false
            }
            Ok(_) => return Err(corrupt()),
        };
        if !materialized_now && !stage_format_marker.try_exists().map_err(io_unavailable)? {
            crate::format_preflight::ensure_current_fence(&stage)
                .map_err(crate::store::format_preflight_storage_error)?;
            copy_new_synced(&source_format_marker, &stage_format_marker)?;
            self.database_parent_guard.sync()?;
        }
        if crate::format_preflight::preflight_staged_durable_format_path(&stage)
            != Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
        {
            return Err(corrupt());
        }
        // The stage copies only the backup's database, so its history stubs
        // become full rows, resolved from the backup's own artifacts (ADR-0263
        // Amendment 1). Rerunning after a crash finds nothing left to rewrite.
        {
            let _history = crate::history_stub::HistoryResolver::register_backup(
                manifest.database_id(),
                &self.named_backup_directory(backup_name),
            );
            let database = redb::Database::open(&stage).map_err(crate::error::database_error)?;
            crate::history_stub::hydrate_history_stubs(&database)?;
        }
        let stage_identity = migration_stage_identity(operation_id, expected_manifest)?;
        if receipt
            .stage_identity()
            .is_some_and(|expected| expected != stage_identity)
        {
            return Err(corrupt());
        }
        drop(manifest);
        if materialized_now {
            self.hit(RedbMaintenanceFailpoint::AfterStagedMaterialization, false)?;
        }
        self.verify_path_ownership()?;
        Ok((stage, stage_identity))
    }

    /// Atomically publishes a closed, fully validated sibling stage.
    pub fn publish_contract_migration_stage(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase()
            != riffdb_storage_api::ContractMigrationReceiptPhaseV1::Publishing
            || receipt.stage_identity().is_none()
        {
            return Err(invariant());
        }
        let stage = self.contract_migration_stage_path(operation_id)?;
        let metadata = fs::symlink_metadata(&stage).map_err(io_unavailable)?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(corrupt());
        }
        let stage_format_marker = crate::durable_format_marker_path(&stage);
        if crate::format_preflight::preflight_staged_durable_format_path(&stage)
            != Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
        {
            return Err(corrupt());
        }
        let target_format_marker = crate::durable_format_marker_path(&self.database_file);
        self.hit(RedbMaintenanceFailpoint::BeforeTargetPublication, false)?;
        remove_regular_file_if_present(&target_format_marker)?;
        // Discard any replaced derived sidecar before publishing the new
        // database and format marker so a crash after marker publication can
        // never expose stale derived state paired with the new database (F-65).
        crate::store::discard_replaced_derived_sidecar(&self.database_file)?;
        self.database_parent_guard.sync()?;
        fs::rename(&stage, &self.database_file).map_err(io_unavailable)?;
        let stage_derived = crate::store::derived_store_path(&stage);
        if stage_derived.try_exists().map_err(io_unavailable)? {
            let target_derived = crate::store::derived_store_path(&self.database_file);
            fs::rename(&stage_derived, &target_derived).map_err(io_unavailable)?;
        }
        // CVT-013: this release's fence precedes the published v2 marker.
        crate::format_preflight::ensure_current_fence(&self.database_file)
            .map_err(crate::store::format_preflight_storage_error)?;
        fs::rename(&stage_format_marker, &target_format_marker).map_err(io_unavailable)?;
        self.hit(RedbMaintenanceFailpoint::AfterStageMarkerPublication, true)?;
        remove_regular_file_if_present(
            &crate::format_preflight::durable_format_fence_marker_path(&stage),
        )?;
        self.hit(RedbMaintenanceFailpoint::AfterTargetPublication, true)?;
        self.database_parent_guard.sync()?;
        self.hit(RedbMaintenanceFailpoint::AfterTargetParentSync, true)?;
        self.verify_path_ownership()
    }

    /// Restores the exact operation backup and advances restore-rewind incarnation.
    ///
    /// The rollback is not a new store: this operation took the backup from
    /// this same store, so the rolled-back store keeps the instance identity
    /// the backup records, which is the store's own (ADR-0398 decision 3). A
    /// role state bound to the store before the rollback stays bound after it.
    pub fn rollback_contract_migration(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase()
            != riffdb_storage_api::ContractMigrationReceiptPhaseV1::RollingBack
        {
            return Err(invariant());
        }
        let backup_name = receipt.backup_name().ok_or_else(corrupt)?;
        let expected_manifest = receipt.backup_manifest().ok_or_else(corrupt)?;
        let (manifest, identity) =
            validate_immutable_backup(&self.named_backup_directory(backup_name))?;
        if &identity != expected_manifest {
            return Err(corrupt());
        }
        let new_history_incarnation = manifest
            .history_incarnation()
            .unwrap_or(1)
            .checked_add(1)
            .ok_or_else(limit_exceeded)?;
        let source = self
            .named_backup_directory(backup_name)
            .join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
        let source_format_marker = self
            .named_backup_directory(backup_name)
            .join(crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME);
        let source_journal = self
            .named_backup_directory(backup_name)
            .join(crate::backup::JOURNAL_ARTIFACT_FILE_NAME);
        let rollback = self.contract_migration_rollback_path(operation_id)?;
        let rollback_format_marker = crate::durable_format_marker_path(&rollback);
        let rollback_journal = crate::journal::journal_path(&rollback);
        remove_regular_file_if_present(&rollback)?;
        remove_regular_file_if_present(&rollback_format_marker)?;
        remove_regular_file_if_present(&rollback_journal)?;
        copy_new_synced(&source, &rollback)?;
        copy_new_synced(&source_format_marker, &rollback_format_marker)?;
        let has_backup_journal = source_journal.try_exists().map_err(io_unavailable)?;
        if has_backup_journal {
            copy_new_synced(&source_journal, &rollback_journal)?;
        }
        let store_instance = {
            let _history = crate::history_stub::HistoryResolver::register_backup(
                manifest.database_id(),
                &self.named_backup_directory(backup_name),
            );
            let database = redb::Database::open(&rollback).map_err(crate::error::database_error)?;
            crate::history_stub::hydrate_history_stubs(&database)?;
            let read = redb::ReadableDatabase::begin_read(&database)
                .map_err(crate::error::transaction_error)?;
            crate::follower_lifecycle::required_store_instance(&read)?
        };
        // The rollback restores the backup the receipt named, validated above,
        // so its anchor binds that selection (ADR-0326 decision 11).
        crate::backup::stamp_history_incarnation_for_selection(
            &rollback,
            new_history_incarnation,
            crate::backup::RestoreSelectionIdentityV1::backup(&identity)?,
            store_instance,
        )?;
        let target_format_marker = crate::durable_format_marker_path(&self.database_file);
        let target_journal = crate::journal::journal_path(&self.database_file);
        let target_checkpoint_journal =
            crate::journal::checkpoint_journal_path(&self.database_file);
        let target_spare_journal = crate::journal::spare_journal_path(&self.database_file);
        remove_regular_file_if_present(&target_format_marker)?;
        remove_regular_file_if_present(&target_checkpoint_journal)?;
        remove_regular_file_if_present(&target_spare_journal)?;
        // F-65: discard the replaced derived sidecar BEFORE syncing and
        // publishing the rolled-back authoritative files so a crash after
        // database/marker rename cannot leave a stale derived sidecar behind.
        crate::store::discard_replaced_derived_sidecar(&self.database_file)?;
        self.database_parent_guard.sync()?;
        // Restore/rebase the journal to the backup's frontier before replacing
        // the database file so a post-publish open that advanced the journal
        // anchor to `(F, A+1)` cannot leave an unopenable rolled-back store (F-89).
        if has_backup_journal {
            fs::rename(&rollback_journal, &target_journal).map_err(io_unavailable)?;
        } else {
            remove_regular_file_if_present(&target_journal)?;
        }
        fs::rename(&rollback, &self.database_file).map_err(io_unavailable)?;
        // CVT-013: this release's fence precedes the published v2 marker.
        crate::format_preflight::ensure_current_fence(&self.database_file)
            .map_err(crate::store::format_preflight_storage_error)?;
        fs::rename(&rollback_format_marker, &target_format_marker).map_err(io_unavailable)?;
        self.database_parent_guard.sync()?;
        self.verify_path_ownership()
    }

    /// Creates one immutable named WP-070 backup of the configured database file.
    pub fn create_named_backup(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<(OfflineBackupManifestV1, OfflineBackupManifestIdentityV1), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self.require_offline_operation(
            operation_id,
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name,
        )?;
        let backup_directory = self.named_backup_directory(backup_name);
        let (manifest, published_now) = match fs::symlink_metadata(&backup_directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (
                RedbOfflineBackup::bind(&self.database_file, &backup_directory)
                    .create_offline_backup(build)?,
                true,
            ),
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                (validate_immutable_backup(&backup_directory)?.0, false)
            }
            Ok(_) => return Err(corrupt()),
        };
        let (validated, identity) = validate_immutable_backup(&backup_directory)?;
        if validated != manifest
            || manifest.build() != build
            || receipt.source_database_id() != Some(manifest.database_id())
            || receipt
                .manifest_identity()
                .is_some_and(|expected| expected != &identity)
        {
            return Err(corrupt());
        }
        if published_now {
            self.hit(RedbMaintenanceFailpoint::AfterNamedBackupPublication, true)?;
        } else {
            let source = validate_database_semantics(&self.database_file, &manifest)?;
            drop(source);
        }
        self.verify_path_ownership()?;
        Ok((manifest, identity))
    }

    /// Creates one immutable named snapshot backup online over a live `RedbSharedPorts` (ADR-0336).
    pub fn create_online_named_backup(
        &self,
        shared_ports: &crate::RedbSharedPorts,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<(OfflineBackupManifestV1, OfflineBackupManifestIdentityV1), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self.require_offline_operation(
            operation_id,
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name,
        )?;
        let backup_directory = self.named_backup_directory(backup_name);
        let (manifest, published_now) = match fs::symlink_metadata(&backup_directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (
                shared_ports.create_online_snapshot_backup(&backup_directory, build)?,
                true,
            ),
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                (validate_immutable_backup(&backup_directory)?.0, false)
            }
            Ok(_) => return Err(corrupt()),
        };
        let (validated, identity) = validate_immutable_backup(&backup_directory)?;
        if validated != manifest
            || manifest.build() != build
            || receipt.source_database_id() != Some(manifest.database_id())
            || receipt
                .manifest_identity()
                .is_some_and(|expected| expected != &identity)
        {
            return Err(corrupt());
        }
        if published_now {
            self.hit(RedbMaintenanceFailpoint::AfterNamedBackupPublication, true)?;
        }
        self.verify_path_ownership()?;
        Ok((manifest, identity))
    }

    /// Decides, before any receipt is written, whether a new start of `kind`
    /// names a backup it can never use (see [`OfflineBackupNameRefusalV1`]).
    /// `None` admits the name to the existing receipt checks; a storage
    /// failure is returned unchanged.
    pub fn backup_name_refusal(
        &self,
        kind: OfflineMaintenanceOperationKind,
        backup_name: &BackupNameV1,
    ) -> Result<Option<OfflineBackupNameRefusalV1>, StorageError> {
        self.verify_path_ownership()?;
        let (v1, v2, _, _, _) = self.read_complete_inventory(false)?;
        let retired = self.name_consumed_by_retirement(&v2, backup_name)?;
        let refusal = match kind {
            OfflineMaintenanceOperationKind::CreateBackup => {
                let created = v1.receipts().iter().any(|receipt| {
                    receipt.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup
                        && receipt.backup_name() == backup_name
                });
                (retired || created || self.named_backup_entry_exists(backup_name)?)
                    .then_some(OfflineBackupNameRefusalV1::AlreadyUsed)
            }
            OfflineMaintenanceOperationKind::RestoreBackup => {
                if retired {
                    Some(OfflineBackupNameRefusalV1::Retired)
                } else if self.named_backup_entry_exists(backup_name)? {
                    None
                } else {
                    Some(OfflineBackupNameRefusalV1::NotFound)
                }
            }
            OfflineMaintenanceOperationKind::RetireBackup => {
                if retired {
                    Some(OfflineBackupNameRefusalV1::Retired)
                } else if v1.receipts().iter().any(|receipt| {
                    receipt.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup
                        && receipt.backup_name() == backup_name
                        && receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded
                }) || self.succeeded_migration_origin(backup_name)?.is_some()
                {
                    None
                } else {
                    Some(OfflineBackupNameRefusalV1::NotFound)
                }
            }
            OfflineMaintenanceOperationKind::StorageScrub => None,
        };
        self.verify_path_ownership()?;
        Ok(refusal)
    }

    /// Whether a retire receipt for `backup_name` consumes the name. Only a
    /// retirement that moved the backup does (ADR-0050 amendment, backup name
    /// refusals and failed retirement, decision 1).
    fn name_consumed_by_retirement(
        &self,
        retirements: &OfflineMaintenanceReceiptInventoryV2,
        backup_name: &BackupNameV1,
    ) -> Result<bool, StorageError> {
        for receipt in retirements.receipts() {
            if receipt.backup_name() == backup_name
                && retirement_consumes_name(
                    &self
                        .retired_directory
                        .join(receipt.operation_id().to_string()),
                    receipt,
                )?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn named_backup_entry_exists(&self, backup_name: &BackupNameV1) -> Result<bool, StorageError> {
        match fs::symlink_metadata(self.named_backup_directory(backup_name)) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_unavailable(error)),
        }
    }

    /// Resolves the one origin (a succeeded create, or the succeeded migration
    /// of a `pre-migration-<operation-id>` backup) and the exact immutable
    /// manifest eligible for retire.
    pub fn prepare_backup_retirement(
        &mut self,
        backup_name: &BackupNameV1,
    ) -> Result<
        (
            OfflineMaintenanceOperationId,
            OfflineBackupManifestIdentityV1,
        ),
        StorageError,
    > {
        self.verify_path_ownership()?;
        let (v1, v2, _, _, _) = self.read_complete_inventory(false)?;
        if self.name_consumed_by_retirement(&v2, backup_name)? {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let mut candidates = v1.receipts().iter().filter(|receipt| {
            receipt.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup
                && receipt.backup_name() == backup_name
                && receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded
        });
        let create = candidates.next();
        if candidates.next().is_some() {
            return Err(corrupt());
        }
        let create = match create {
            Some(create) => Some((
                create.operation_id(),
                create.manifest_identity().ok_or_else(corrupt)?.clone(),
            )),
            None => None,
        };
        let (origin, expected) = match (create, self.succeeded_migration_origin(backup_name)?) {
            (Some(origin), None) | (None, Some(origin)) => origin,
            (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
        };
        let (_, actual) = validate_immutable_backup(&self.named_backup_directory(backup_name))?;
        if actual != expected {
            return Err(corrupt());
        }
        self.verify_path_ownership()?;
        Ok((origin, actual))
    }

    /// Atomically moves one checked named backup into its operation-private retire stage.
    pub fn publish_backup_retirement(
        &mut self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_retire_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline {
            return Err(invariant());
        }
        let named = self.named_backup_directory(receipt.backup_name());
        let stage = self.retired_directory.join(operation_id.to_string());
        match (fs::symlink_metadata(&named), fs::symlink_metadata(&stage)) {
            (Ok(named_metadata), Err(stage_error))
                if named_metadata.file_type().is_dir()
                    && !named_metadata.file_type().is_symlink()
                    && stage_error.kind() == std::io::ErrorKind::NotFound =>
            {
                let (_, identity) = validate_immutable_backup(&named)?;
                if &identity != receipt.retirement().manifest_identity() {
                    return Err(corrupt());
                }
                self.hit(RedbMaintenanceFailpoint::BeforeRetirementPublication, false)?;
                fs::rename(&named, &stage).map_err(io_unavailable)?;
                self.hit(RedbMaintenanceFailpoint::AfterRetirementPublication, true)?;
                self.backup_root_guard.sync()?;
                self.hit(
                    RedbMaintenanceFailpoint::AfterRetirementNamedParentSync,
                    true,
                )?;
                self.retired_directory_guard.sync()?;
                self.hit(
                    RedbMaintenanceFailpoint::AfterRetirementStageParentSync,
                    true,
                )?;
            }
            (Err(named_error), Ok(stage_metadata))
                if named_error.kind() == std::io::ErrorKind::NotFound
                    && stage_metadata.file_type().is_dir()
                    && !stage_metadata.file_type().is_symlink() =>
            {
                let (_, identity) = validate_immutable_backup(&stage)?;
                if &identity != receipt.retirement().manifest_identity() {
                    return Err(corrupt());
                }
            }
            _ => return Err(corrupt()),
        }
        self.verify_path_ownership()
    }

    /// Removes only the closed immutable inventory from a published retire stage.
    pub fn delete_published_backup_retirement(
        &mut self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_retire_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Validating {
            return Err(invariant());
        }
        let stage = self.retired_directory.join(operation_id.to_string());
        match fs::symlink_metadata(&stage) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.verify_path_ownership()?;
                return Ok(());
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() => {
            }
            Ok(_) => return Err(corrupt()),
        }
        validate_retired_stage_inventory(&stage, true)?;
        for (name, failpoint) in [
            (
                crate::backup::DATABASE_ARTIFACT_FILE_NAME,
                RedbMaintenanceFailpoint::AfterRetirementDatabaseDelete,
            ),
            (
                crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME,
                RedbMaintenanceFailpoint::AfterRetirementFormatDelete,
            ),
            (
                crate::backup::JOURNAL_ARTIFACT_FILE_NAME,
                RedbMaintenanceFailpoint::AfterRetirementJournalDelete,
            ),
            (
                crate::backup::MANIFEST_FILE_NAME,
                RedbMaintenanceFailpoint::AfterRetirementManifestDelete,
            ),
        ] {
            let mut removed_any = false;
            // The fence leaves with the v2 marker artifact it stands beside.
            if name == crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME {
                let fence_path = stage.join(crate::backup::FENCE_MARKER_ARTIFACT_FILE_NAME);
                match fs::symlink_metadata(&fence_path) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(io_unavailable(error)),
                    Ok(metadata)
                        if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
                    {
                        fs::remove_file(&fence_path).map_err(io_unavailable)?;
                        removed_any = true;
                    }
                    Ok(_) => return Err(corrupt()),
                }
            }
            if name == crate::backup::JOURNAL_ARTIFACT_FILE_NAME {
                for sealed_name in crate::backup::sealed_artifact_names(&stage)? {
                    let sealed_path = stage.join(sealed_name);
                    match fs::symlink_metadata(&sealed_path) {
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_unavailable(error)),
                        Ok(metadata)
                            if metadata.file_type().is_file()
                                && !metadata.file_type().is_symlink() =>
                        {
                            fs::remove_file(&sealed_path).map_err(io_unavailable)?;
                            removed_any = true;
                        }
                        Ok(_) => return Err(corrupt()),
                    }
                }
            }
            let path = stage.join(name);
            match fs::symlink_metadata(&path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_unavailable(error)),
                Ok(metadata)
                    if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
                {
                    fs::remove_file(&path).map_err(io_unavailable)?;
                    removed_any = true;
                }
                Ok(_) => return Err(corrupt()),
            }
            if removed_any {
                self.hit(failpoint, true)?;
            }
        }
        crate::backup::sync_directory(&stage)?;
        fs::remove_dir(&stage).map_err(io_unavailable)?;
        self.hit(RedbMaintenanceFailpoint::AfterRetirementStageDelete, true)?;
        self.retired_directory_guard.sync()?;
        self.hit(
            RedbMaintenanceFailpoint::AfterRetirementDeleteParentSync,
            true,
        )?;
        self.verify_path_ownership()
    }

    /// Materializes and completely validates one operation-private restore.
    ///
    /// The supplied digest inventory is server configuration, never a public
    /// selector. This method ignores copied clean eligibility and returns only
    /// after both complete evidence streams reach exact end.
    pub fn stage_restore(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        self.require_offline_operation(
            operation_id,
            OfflineMaintenanceOperationKind::RestoreBackup,
            backup_name,
        )?;
        let stage = RedbStagedRestore::materialize_owned(
            operation_id,
            backup_name.clone(),
            self.named_backup_directory(backup_name),
            self.staged_directory.join(operation_id.to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Native ordinary preparation whose source extents require the existing
    /// receipt-authorized RestoreAnchor before self-contained publication.
    #[doc(hidden)]
    pub fn stage_restore_for_receipt_stamp(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        self.require_offline_operation(
            operation_id,
            OfflineMaintenanceOperationKind::RestoreBackup,
            backup_name,
        )?;
        let stage = RedbStagedRestore::materialize_owned_stamp(
            operation_id,
            backup_name.clone(),
            self.named_backup_directory(backup_name),
            self.staged_directory.join(operation_id.to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Materializes a source candidate for staged-only recovery authorization.
    ///
    /// This narrow path is used only when the configured target cannot provide
    /// trustworthy ordinary readiness or current authorization. It creates no
    /// receipt, changes no configured database file, grants no authority, and
    /// returns only the same move-only, completely validated stage that still
    /// requires fresh staged authorization, sealing, and a durable source-less
    /// restore receipt before publication.
    pub fn stage_recovery_restore_candidate(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        let stage = RedbStagedRestore::materialize(
            operation_id,
            backup_name.clone(),
            self.named_backup_directory(backup_name),
            self.staged_directory.join(operation_id.to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Decides only a named backup's own release format, reading its bounded
    /// manifest and format marker and nothing else (`ADR-0404` Amendment 1
    /// decision 2). An error whose [`StorageError::format_refusal`] is set
    /// names another release's decoded identity; every other error is left
    /// to the full restore path, which decides it as before.
    #[doc(hidden)]
    pub fn preflight_backup_format(&self, backup_name: &BackupNameV1) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let backup_directory = self.named_backup_directory(backup_name);
        let pinned = PinnedDirectory::open(&backup_directory)?;
        pinned.verify()?;
        crate::backup::preflight_backup_format(&backup_directory)?;
        pinned.verify()
    }

    /// Opens an immutable read-only authorization snapshot of a named backup
    /// artifact without copying or staging any files.
    #[doc(hidden)]
    pub fn open_backup_authorization_snapshot(
        &self,
        backup_name: &BackupNameV1,
    ) -> Result<(riffdb_types::DatabaseId, crate::RedbOwnedSnapshot), StorageError> {
        self.verify_path_ownership()?;
        let backup_directory = self.named_backup_directory(backup_name);
        let pinned = PinnedDirectory::open(&backup_directory)?;
        pinned.verify()?;
        let (manifest, _) = crate::backup::read_backup_manifest_binding(&backup_directory)?;
        pinned.verify()?;
        let file = pinned
            .open_file(OsStr::new(crate::backup::DATABASE_ARTIFACT_FILE_NAME))?
            .into_std();
        let database = super::archive_backup::owned_read_only_database(&file)?;
        let read = redb::ReadableDatabase::begin_read(&**database)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let database_id = crate::administration::read_database_id_readonly(&read)?;
        if database_id != manifest.database_id() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        pinned.verify()?;
        let root = crate::checkpoint_root::CheckpointRootOwner::new(
            crate::checkpoint_root::CheckpointRoot::new(read, 0)?
                .retain_engine_and_history(database, None),
        );
        Ok((
            database_id,
            crate::RedbOwnedSnapshot::from_read_access(crate::store::RedbReadAccess::Durable(root)),
        ))
    }

    /// Opens an immutable read-only authorization snapshot of the configured
    /// target database when it is present and readable. Returns `Ok(None)` when
    /// the target database is absent, empty, or unreadable (disaster recovery).
    #[doc(hidden)]
    pub fn open_configured_target_authorization_snapshot(
        &self,
    ) -> Result<Option<(riffdb_types::DatabaseId, crate::RedbOwnedSnapshot)>, StorageError> {
        self.verify_path_ownership()?;
        let Some(parent) = self.database_file.parent() else {
            return Ok(None);
        };
        let Some(file_name) = self.database_file.file_name() else {
            return Ok(None);
        };
        let Ok(pinned) = PinnedDirectory::open(parent) else {
            return Ok(None);
        };
        if pinned.verify().is_err() {
            return Ok(None);
        }
        let Ok(file) = pinned.open_file(file_name) else {
            return Ok(None);
        };
        let file = file.into_std();
        let Ok(database) = super::archive_backup::owned_read_only_database(&file) else {
            return Ok(None);
        };
        let Ok(read) = redb::ReadableDatabase::begin_read(&**database) else {
            return Ok(None);
        };
        let Ok(database_id) = crate::administration::read_database_id_readonly(&read) else {
            return Ok(None);
        };
        let Ok(checkpoint) = crate::checkpoint_root::CheckpointRoot::new(read, 0) else {
            return Ok(None);
        };
        if pinned.verify().is_err() {
            return Ok(None);
        }
        let root = crate::checkpoint_root::CheckpointRootOwner::new(
            checkpoint.retain_engine_and_history(database, None),
        );
        Ok(Some((
            database_id,
            crate::RedbOwnedSnapshot::from_read_access(crate::store::RedbReadAccess::Durable(root)),
        )))
    }

    /// Native complete-proof construction for the ordinary server recovery driver.
    /// No caller-supplied proof, source principal, selector or receipt is accepted.
    #[doc(hidden)]
    pub fn stage_owned_recovery_restore_candidate(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        let stage = RedbStagedRestore::materialize_owned_stamp(
            operation_id,
            backup_name.clone(),
            self.named_backup_directory(backup_name),
            self.staged_directory.join(operation_id.to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Native exact-image construction for the archived-backup recovery driver.
    /// No caller-supplied proof, source principal, selector or receipt is accepted.
    #[doc(hidden)]
    pub fn stage_owned_archive_recovery_restore_candidate(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: &BackupNameV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        let stage = RedbStagedRestore::materialize_owned_archive(
            operation_id,
            backup_name.clone(),
            self.named_backup_directory(backup_name),
            self.staged_directory.join(operation_id.to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Removes an exact staged-only recovery attempt before receipt admission.
    ///
    /// This operation is idempotent, but fails closed if the operation already
    /// owns a durable receipt. Receipt-backed stages are reconciliation
    /// evidence and cannot be discarded through this pre-admission boundary.
    pub fn discard_pre_receipt_recovery_stage(
        &self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let (ordinary, retirement, archive, scrub, _) = self.read_complete_inventory(false)?;
        if ordinary
            .receipts()
            .iter()
            .any(|r| r.operation_id() == operation_id)
            || scrub
                .receipts()
                .iter()
                .any(|r| r.operation_id() == operation_id)
            || retirement
                .receipts()
                .iter()
                .any(|r| r.operation_id() == operation_id)
            || archive
                .receipts()
                .iter()
                .any(|r| r.operation_id() == operation_id)
        {
            return Err(invariant());
        }
        remove_stage_if_present(&self.staged_directory.join(operation_id.to_string()))?;
        self.verify_path_ownership()
    }

    /// Publishes one sealed stage only after exact receipt evidence is durable.
    pub fn publish_sealed_restore(
        &self,
        sealed: RedbSealedStagedRestore,
        overwrite_policy: OfflineRestoreOverwritePolicyV1,
    ) -> Result<OfflineRestoreResultV1, StorageError> {
        self.verify_path_ownership()?;
        let receipt = read_receipt_file(&self.receipt_path(sealed.operation_id()))?;
        let expected_policy = match receipt.replacement_confirmation() {
            OfflineMaintenanceReplacementConfirmation::NotProvided => {
                OfflineRestoreOverwritePolicyV1::RefuseNonEmpty
            }
            OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget => {
                OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive
            }
        };
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
            || receipt.backup_name() != sealed.backup_name()
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
            || receipt.staged_database_id() != Some(sealed.manifest_identity().database_id())
            || receipt.manifest_identity() != Some(sealed.manifest_identity())
            || sealed.configured_database_file() != self.database_file
            || overwrite_policy != expected_policy
        {
            return Err(invariant());
        }
        let result = if receipt.source_database_id().is_none()
            && overwrite_policy == OfflineRestoreOverwritePolicyV1::RefuseNonEmpty
            && sealed.permits_native_transfer()?
        {
            if receipt.published_history_incarnation() != Some(sealed.staged_history_incarnation())
            {
                return Err(invariant());
            }
            sealed.publish_by_native_transfer(self)?
        } else {
            // Eligibility is decided before any durable intent or artifact move.
            sealed.publish_to_configured_database(overwrite_policy)?
        };
        self.verify_path_ownership()?;
        Ok(result)
    }

    // Qualification-only entry until restart/startup/success transitions pass.
    #[cfg(test)]
    pub(in crate::maintenance) fn publish_native_transfer_for_qualification(
        &self,
        sealed: RedbSealedStagedRestore,
    ) -> Result<OfflineRestoreResultV1, StorageError> {
        self.verify_path_ownership()?;
        let receipt = read_receipt_file(&self.receipt_path(sealed.operation_id()))?;
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
            || receipt.source_database_id().is_some()
            || receipt.backup_name() != sealed.backup_name()
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
            || receipt.staged_database_id() != Some(sealed.manifest_identity().database_id())
            || receipt.manifest_identity() != Some(sealed.manifest_identity())
            || receipt.published_history_incarnation() != Some(sealed.staged_history_incarnation())
            || sealed.configured_database_file() != self.database_file
            || !sealed.permits_native_transfer()?
        {
            return Err(invariant());
        }
        let result = sealed.publish_by_native_transfer(self)?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    /// Revalidates every receipt and associated exact filesystem evidence.
    pub fn reconcile(&mut self) -> Result<RedbMaintenanceReconciliation, StorageError> {
        self.verify_path_ownership()?;
        let native_operation = self.reconcile_native_publication()?;
        let (inventory, retire_inventory, archive_inventory, scrub_inventory, removed_temps) =
            self.read_complete_inventory(true)?;
        let incomplete_count = inventory
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let retire_incomplete_count = retire_inventory
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let archive_incomplete_count = archive_inventory
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        let scrub_incomplete_count = scrub_inventory
            .receipts()
            .iter()
            .filter(|receipt| !receipt.current_phase().is_terminal())
            .count();
        if incomplete_count
            .checked_add(retire_incomplete_count)
            .ok_or_else(limit_exceeded)?
            .checked_add(archive_incomplete_count)
            .ok_or_else(limit_exceeded)?
            .checked_add(scrub_incomplete_count)
            .ok_or_else(limit_exceeded)?
            > 1
        {
            return Err(invariant());
        }

        let receipt_by_stage_name = inventory
            .receipts()
            .iter()
            .map(|receipt| (receipt.operation_id().to_string(), receipt))
            .collect::<BTreeMap<_, _>>();
        let (staged_names, removed_unadmitted_stages) = checked_staged_inventory(
            &self.staged_directory,
            &receipt_by_stage_name,
            &archive_inventory
                .receipts()
                .iter()
                .map(|r| r.operation_id().to_string())
                .collect(),
        )?;
        validate_retired_directory_inventory(&self.retired_directory, &retire_inventory)?;
        let removed_unpublished_target_temps = self
            .remove_unpublished_target_temps(inventory.receipts(), archive_inventory.receipts())?;
        let mut removed_incomplete_stages = removed_unadmitted_stages;
        let mut removed_terminal_stages = 0usize;
        let mut operations = Vec::with_capacity(inventory.receipts().len());
        let mut retirement_by_origin = BTreeMap::new();
        for retirement in retire_inventory.receipts() {
            self.check_retirement_origin(&inventory, retirement)?;
            let named_directory = self.named_backup_directory(retirement.backup_name());
            let retired_stage = self
                .retired_directory
                .join(retirement.operation_id().to_string());
            reconcile_retired_artifact(&named_directory, &retired_stage, retirement)?;
            // Several retire receipts may bind one origin only when all but
            // at most one are failures that never moved the backup.
            let consumes = retirement_consumes_name(&retired_stage, retirement)?;
            match retirement_by_origin
                .entry(retirement.retirement().originating_create_operation_id())
            {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((retirement, consumes));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (_, prior_consumes) = *entry.get();
                    if prior_consumes && consumes {
                        return Err(corrupt());
                    }
                    if consumes {
                        entry.insert((retirement, consumes));
                    }
                }
            }
        }
        for receipt in inventory.receipts() {
            // A restore that failed closed before it resolved any manifest
            // (a mistyped, missing or retired name, or an unreadable backup)
            // binds no artifact: no stage, target or backup byte came from it
            // (ADR-0050: no success is invented, and there is nothing to
            // reconcile). Neither its absent backup nor an unrelated entry
            // under that name refuses readiness.
            let binds_no_artifact = receipt.operation_kind()
                == OfflineMaintenanceOperationKind::RestoreBackup
                && receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed
                && receipt.manifest_identity().is_none();
            let backup_directory = self.named_backup_directory(receipt.backup_name());
            let named = match fs::symlink_metadata(&backup_directory) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(io_unavailable(error)),
                Ok(_) => match validate_immutable_backup(&backup_directory) {
                    Ok(named) => Some(named),
                    // `ADR-0404` Amendment 2 decision 1: an authorized refusal's
                    // terminal receipt names a backup another release wrote,
                    // which was never staged or read past its format marker.
                    Err(error)
                        if error.format_refusal().is_some()
                            && is_format_refusal_receipt(receipt)
                            && !staged_names.contains(&receipt.operation_id().to_string()) =>
                    {
                        operations.push(RedbMaintenanceOperationEvidence {
                            operation_id: receipt.operation_id(),
                            named_backup_matches: false,
                            staged_restore_matches: false,
                            configured_target_matches: false,
                            native_publication_target_owned: false,
                        });
                        continue;
                    }
                    Err(error)
                        if binds_no_artifact
                            && (error.format_refusal().is_some()
                                || matches!(
                                    error.kind(),
                                    StorageErrorKind::CorruptData
                                        | StorageErrorKind::IncompatibleFormat
                                )) =>
                    {
                        None
                    }
                    Err(error) => return Err(error),
                },
            };
            let named_backup_matches = named.as_ref().is_some_and(|(_, identity)| {
                receipt
                    .manifest_identity()
                    .is_none_or(|expected| expected == identity)
            });
            // The retirement recorded for the backup's origin (a create or a
            // migration), found by the name and manifest it retired.
            let matching_retirement = retirement_by_origin
                .values()
                .map(|(retirement, _)| *retirement)
                .find(|retirement| {
                    retirement.backup_name() == receipt.backup_name()
                        && Some(retirement.retirement().manifest_identity())
                            == receipt.manifest_identity()
                })
                .is_some_and(|retirement| {
                    matches!(
                        retirement.current_phase(),
                        OfflineMaintenanceReceiptPhaseV1::Offline
                            | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
                            | OfflineMaintenanceReceiptPhaseV1::Validating
                            | OfflineMaintenanceReceiptPhaseV1::Succeeded
                            | OfflineMaintenanceReceiptPhaseV1::FailedClosed
                    )
                });
            if receipt.manifest_identity().is_some()
                && !named_backup_matches
                && !matching_retirement
            {
                return Err(corrupt());
            }
            if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
                && named.is_none()
                && !matching_retirement
                && !binds_no_artifact
            {
                return Err(corrupt());
            }

            let stage_name = receipt.operation_id().to_string();
            let stage_exists = staged_names.contains(&stage_name);
            let native_publication_target_owned = native_operation == Some(receipt.operation_id());
            let staged_artifact_checksum = if native_publication_target_owned {
                // The original three files have moved out of the stage. Native
                // ownership is not a copied-stage semantic validation proof.
                None
            } else if stage_exists && receipt.current_phase().is_terminal() {
                remove_incomplete_stage(&self.staged_directory.join(&stage_name))?;
                removed_terminal_stages = removed_terminal_stages
                    .checked_add(1)
                    .ok_or_else(limit_exceeded)?;
                None
            } else if stage_exists {
                let Some((manifest, identity)) = named.as_ref() else {
                    return Err(corrupt());
                };
                if receipt
                    .manifest_identity()
                    .is_some_and(|expected| expected != identity)
                {
                    return Err(corrupt());
                }
                let stage_directory = self.staged_directory.join(&stage_name);
                let stage_required = matches!(
                    receipt.current_phase(),
                    OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
                        | OfflineMaintenanceReceiptPhaseV1::Validating
                );
                match validate_stage_inventory(&stage_directory) {
                    Ok(()) => {
                        let artifact =
                            stage_directory.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
                        let checksum = crate::backup::sha256_file(&artifact)?;
                        match crate::backup::validate_database_semantics(&artifact, manifest) {
                            Ok(database) => {
                                drop(database);
                                Some(checksum)
                            }
                            Err(error)
                                if !stage_required
                                    && matches!(
                                        error.kind(),
                                        StorageErrorKind::CorruptData
                                            | StorageErrorKind::IncompatibleFormat
                                    ) =>
                            {
                                remove_incomplete_stage(&stage_directory)?;
                                removed_incomplete_stages = removed_incomplete_stages
                                    .checked_add(1)
                                    .ok_or_else(limit_exceeded)?;
                                None
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Err(error)
                        if !stage_required
                            && matches!(
                                error.kind(),
                                StorageErrorKind::CorruptData
                                    | StorageErrorKind::IncompatibleFormat
                            ) =>
                    {
                        remove_incomplete_stage(&stage_directory)?;
                        removed_incomplete_stages = removed_incomplete_stages
                            .checked_add(1)
                            .ok_or_else(limit_exceeded)?;
                        None
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let staged_restore_matches = staged_artifact_checksum.is_some();

            let target_must_match = matches!(
                receipt.current_phase(),
                OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
                    | OfflineMaintenanceReceiptPhaseV1::Validating
            );
            let configured_target_matches = if native_publication_target_owned {
                false
            } else if receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
                && !receipt.current_phase().is_terminal()
                && matches!(
                    receipt.current_phase(),
                    OfflineMaintenanceReceiptPhaseV1::Offline
                        | OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
                        | OfflineMaintenanceReceiptPhaseV1::Validating
                )
            {
                let Some((manifest, _)) = named.as_ref() else {
                    return Err(corrupt());
                };
                match staged_artifact_checksum.as_ref() {
                    None if target_must_match => return Err(corrupt()),
                    None => false,
                    Some(staged_checksum) => {
                        let target_checksum = match fs::symlink_metadata(&self.database_file) {
                            Ok(metadata) if metadata.file_type().is_file() => {
                                Some(crate::backup::sha256_file(&self.database_file)?)
                            }
                            Ok(_) if target_must_match => return Err(corrupt()),
                            Ok(_) => None,
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                            Err(error) => return Err(io_unavailable(error)),
                        };
                        let target_candidate_is_current = target_checksum.as_ref()
                            == Some(staged_checksum)
                            && crate::preflight_durable_format_path(&self.database_file)
                                == Ok(crate::RedbDurableFormatPreflight::OpenCurrent);
                        if !target_candidate_is_current {
                            if target_must_match {
                                return Err(corrupt());
                            }
                            false
                        } else {
                            let database = crate::backup::validate_database_semantics(
                                &self.database_file,
                                manifest,
                            )?;
                            drop(database);
                            true
                        }
                    }
                }
            } else {
                false
            };

            operations.push(RedbMaintenanceOperationEvidence {
                operation_id: receipt.operation_id(),
                named_backup_matches,
                staged_restore_matches,
                configured_target_matches,
                native_publication_target_owned,
            });
        }
        let reconciliation = RedbMaintenanceReconciliation {
            receipts: inventory,
            retire_receipts: retire_inventory,
            archive_receipts: archive_inventory,
            scrub_receipts: scrub_inventory,
            migration_receipts: Vec::new(),
            operations,
            removed_unpublished_receipt_temps: removed_temps,
            removed_unpublished_target_temps,
            removed_incomplete_stages,
            removed_terminal_stages,
        };
        self.verify_path_ownership()?;
        Ok(reconciliation)
    }

    fn remove_unpublished_target_temps(
        &self,
        receipts: &[OfflineMaintenanceReceiptV1],
        archives: &[OfflineMaintenanceReceiptV3],
    ) -> Result<usize, StorageError> {
        let mut removed = 0usize;
        let journal = crate::journal::journal_path(&self.database_file);
        let marker = crate::durable_format_marker_path(&self.database_file);
        let targets = [
            self.database_file.file_name().ok_or_else(invariant)?,
            journal.file_name().ok_or_else(invariant)?,
            marker.file_name().ok_or_else(invariant)?,
        ];
        let operations = receipts
            .iter()
            .filter(|receipt| {
                receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
            })
            .map(OfflineMaintenanceReceiptV1::operation_id)
            .chain(
                archives
                    .iter()
                    .map(OfflineMaintenanceReceiptV3::operation_id),
            );
        for operation_id in operations {
            for target_name in targets {
                let name = super::staged::target_temporary_name(target_name, operation_id);
                if self.database_parent_guard.remove_file_if_present(&name)? {
                    removed = removed.checked_add(1).ok_or_else(limit_exceeded)?;
                }
            }
        }
        if removed != 0 {
            self.database_parent_guard.sync()?;
        }
        Ok(removed)
    }

    pub(crate) fn named_backup_directory(&self, backup_name: &BackupNameV1) -> PathBuf {
        self.backup_root.join(backup_name.as_str())
    }

    fn require_offline_operation(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        operation_kind: OfflineMaintenanceOperationKind,
        backup_name: &BackupNameV1,
    ) -> Result<OfflineMaintenanceReceiptV1, StorageError> {
        let receipt = read_receipt_file(&self.receipt_path(operation_id))?;
        if receipt.operation_kind() != operation_kind
            || receipt.backup_name() != backup_name
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
        {
            return Err(invariant());
        }
        Ok(receipt)
    }

    fn read_complete_inventory(
        &self,
        remove_temps: bool,
    ) -> Result<
        (
            OfflineMaintenanceReceiptInventoryV1,
            OfflineMaintenanceReceiptInventoryV2,
            OfflineMaintenanceReceiptInventoryV3,
            OfflineMaintenanceReceiptInventoryV4,
            usize,
        ),
        StorageError,
    > {
        self.read_complete_inventory_mode(remove_temps, true)
    }

    fn read_complete_inventory_mode(
        &self,
        remove_temps: bool,
        cleanup: bool,
    ) -> Result<
        (
            OfflineMaintenanceReceiptInventoryV1,
            OfflineMaintenanceReceiptInventoryV2,
            OfflineMaintenanceReceiptInventoryV3,
            OfflineMaintenanceReceiptInventoryV4,
            usize,
        ),
        StorageError,
    > {
        let publication =
            native_publication::IntentInventory::read(&self.receipts_directory_guard)?;
        let mut receipts = Vec::new();
        let mut retire_receipts = Vec::new();
        let mut archive_receipts = Vec::new();
        let mut scrub_receipts = Vec::new();
        let mut temporaries = Vec::new();
        let mut identities = BTreeSet::new();
        for entry in fs::read_dir(&self.receipts_directory).map_err(io_unavailable)? {
            let entry = entry.map_err(io_unavailable)?;
            let file_type = entry.file_type().map_err(io_unavailable)?;
            if !file_type.is_file() || file_type.is_symlink() {
                return Err(corrupt());
            }
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(corrupt)?;
            if publication.owns_name(name) {
                continue;
            }
            let temporary_operation = name.strip_prefix('.').and_then(|value| {
                value
                    .strip_suffix(RECEIPT_TEMP_SUFFIX)
                    .or_else(|| value.strip_suffix(RETIRE_RECEIPT_TEMP_SUFFIX))
                    .or_else(|| value.strip_suffix(ARCHIVE_RECEIPT_TEMP_SUFFIX))
                    .or_else(|| value.strip_suffix(SCRUB_RECEIPT_TEMP_SUFFIX))
            });
            if let Some(operation_text) = temporary_operation {
                if !remove_temps {
                    return Err(corrupt());
                }
                parse_operation_id(operation_text).ok_or_else(corrupt)?;
                if temporaries.len() == MAX_UNPUBLISHED_RECEIPT_TEMPS {
                    return Err(limit_exceeded());
                }
                temporaries.push(entry.path());
                continue;
            }
            if identities.len() == MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
                return Err(limit_exceeded());
            }
            let id = if name.ends_with(RECEIPT_FILE_SUFFIX) {
                let receipt = read_receipt_file(&entry.path())?;
                if name != receipt_file_name(receipt.operation_id()) {
                    return Err(corrupt());
                }
                let id = receipt.operation_id();
                receipts.push(receipt);
                id
            } else if name.ends_with(RETIRE_RECEIPT_FILE_SUFFIX) {
                let receipt = read_retire_receipt_file(&entry.path())?;
                if name != retire_receipt_file_name(receipt.operation_id()) {
                    return Err(corrupt());
                }
                let id = receipt.operation_id();
                retire_receipts.push(receipt);
                id
            } else if name.ends_with(ARCHIVE_RECEIPT_FILE_SUFFIX) {
                let receipt = read_archive_receipt_file(&entry.path())?;
                if name != archive_receipt_file_name(receipt.operation_id()) {
                    return Err(corrupt());
                }
                let id = receipt.operation_id();
                archive_receipts.push(receipt);
                id
            } else if name.ends_with(SCRUB_RECEIPT_FILE_SUFFIX) {
                let receipt = read_scrub_receipt_file(&entry.path())?;
                if name != scrub_receipt_file_name(receipt.operation_id()) {
                    return Err(corrupt());
                }
                let id = receipt.operation_id();
                scrub_receipts.push(receipt);
                id
            } else {
                return Err(corrupt());
            };
            if !identities.insert(id) {
                return Err(corrupt());
            }
        }
        // Validate the entire inventory before removing even unpublished files.
        // Unknown/corrupt versions must never turn a refused open into cleanup.
        let v1 = OfflineMaintenanceReceiptInventoryV1::new(receipts).map_err(value_error)?;
        let v2 = OfflineMaintenanceReceiptInventoryV2::new(retire_receipts).map_err(value_error)?;
        let v3 =
            OfflineMaintenanceReceiptInventoryV3::new(archive_receipts).map_err(value_error)?;
        let v4 = OfflineMaintenanceReceiptInventoryV4::new(scrub_receipts).map_err(value_error)?;
        {
            publication.validate(&v1, &v2, &v3, &v4)?;
            if let Some(temporary) = publication.temporary_name() {
                if !remove_temps {
                    return Err(corrupt());
                }
                // Only a fully bound admitted inventory may release this temp.
                temporaries.push(self.receipts_directory.join(temporary));
            }
        }
        if cleanup {
            for path in &temporaries {
                fs::remove_file(path).map_err(io_unavailable)?;
            }
            if !temporaries.is_empty() {
                self.receipts_directory_guard.sync()?;
            }
        }
        Ok((v1, v2, v3, v4, if cleanup { temporaries.len() } else { 0 }))
    }

    fn receipt_path(&self, operation_id: OfflineMaintenanceOperationId) -> PathBuf {
        self.receipts_directory
            .join(receipt_file_name(operation_id))
    }

    fn scrub_receipt_path(&self, operation_id: OfflineMaintenanceOperationId) -> PathBuf {
        self.receipts_directory
            .join(scrub_receipt_file_name(operation_id))
    }

    fn write_scrub_receipt(
        &self,
        receipt: &OfflineMaintenanceReceiptV4,
    ) -> Result<(), StorageError> {
        let destination = self.scrub_receipt_path(receipt.operation_id());
        let temporary = self.receipts_directory.join(format!(
            ".{}{}",
            receipt.operation_id(),
            SCRUB_RECEIPT_TEMP_SUFFIX
        ));
        let bytes = encode_scrub_receipt(receipt)?;
        let mut temporary_file = TemporaryReceiptFile::create(&temporary)?;
        temporary_file.write_all(&bytes)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptFileSync, false)?;
        temporary_file.sync_all()?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptFileSync, false)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptRename, false)?;
        fs::rename(&temporary, &destination).map_err(io_unavailable)?;
        temporary_file.published = true;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptRename, true)?;
        if crate::backup::sync_directory(&self.receipts_directory).is_err() {
            return Err(unknown());
        }
        self.hit(RedbMaintenanceFailpoint::AfterReceiptParentSync, true)
    }

    fn retire_receipt_path(&self, operation_id: OfflineMaintenanceOperationId) -> PathBuf {
        self.receipts_directory
            .join(retire_receipt_file_name(operation_id))
    }

    fn migration_operation_directory(&self, operation_id: ContractMigrationOperationId) -> PathBuf {
        self.migrations_directory.join(operation_id.to_string())
    }

    fn contract_migration_stage_path(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<PathBuf, StorageError> {
        let target = self
            .database_file
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(invariant)?;
        Ok(self
            .database_file
            .with_file_name(format!(".{target}.migration-{operation_id}.stage")))
    }

    /// Removes the fence of each recorded contract migration stage that no
    /// longer exists (CVT-013). Publication renames the stage and its v2
    /// marker over the target before it removes the stage's own fence, so a
    /// cut between the two leaves that fence beside the published store.
    /// Materialization writes a fresh fence whenever it creates a stage, so
    /// a fence without its stage is never needed.
    fn remove_orphaned_migration_stage_fences(
        &self,
        operations: impl Iterator<Item = ContractMigrationOperationId>,
    ) -> Result<(), StorageError> {
        let mut removed = false;
        for operation in operations {
            let stage = self.contract_migration_stage_path(operation)?;
            if self
                .database_parent_guard
                .regular_file_length(stage.file_name().ok_or_else(invariant)?)?
                .is_some()
            {
                continue;
            }
            let fence = crate::format_preflight::durable_format_fence_marker_path(&stage);
            removed |= self
                .database_parent_guard
                .remove_file_if_present(fence.file_name().ok_or_else(invariant)?)?;
        }
        if removed {
            self.database_parent_guard.sync()?;
        }
        Ok(())
    }

    fn contract_migration_rollback_path(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<PathBuf, StorageError> {
        let target = self
            .database_file
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(invariant)?;
        Ok(self
            .database_file
            .with_file_name(format!(".{target}.migration-{operation_id}.rollback")))
    }

    fn contract_migration_reservation_path(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<PathBuf, StorageError> {
        let target = self
            .database_file
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(invariant)?;
        Ok(self
            .database_file
            .with_file_name(format!(".{target}.migration-{operation_id}.reservation")))
    }

    fn validate_migration_inventory(
        &self,
    ) -> Result<Vec<ContractMigrationReceiptV1>, StorageError> {
        self.validate_migration_inventory_mode(true)
    }

    fn validate_migration_inventory_mode(
        &self,
        cleanup: bool,
    ) -> Result<Vec<ContractMigrationReceiptV1>, StorageError> {
        let mut count = 0usize;
        let mut reservation_count = 0usize;
        let mut receipts = Vec::new();
        for entry in fs::read_dir(&self.migrations_directory).map_err(io_unavailable)? {
            let entry = entry.map_err(io_unavailable)?;
            let name = entry.file_name().into_string().map_err(|_| corrupt())?;
            if let Some(operation) = parse_migration_backup_reservation_name(&name) {
                reservation_count = reservation_count
                    .checked_add(1)
                    .ok_or_else(limit_exceeded)?;
                if reservation_count > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1
                    || self.read_contract_migration_receipt(operation)?.is_none()
                {
                    return Err(corrupt());
                }
                if !entry.file_type().map_err(io_unavailable)?.is_file() {
                    return Err(corrupt());
                }
                continue;
            }
            count = count.checked_add(1).ok_or_else(limit_exceeded)?;
            if count > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
                return Err(limit_exceeded());
            }
            if !entry.file_type().map_err(io_unavailable)?.is_dir() {
                return Err(corrupt());
            }
            let operation = parse_contract_migration_operation_id(&name).ok_or_else(corrupt)?;
            let receipt =
                read_migration_receipt_file(&entry.path().join(MIGRATION_RECEIPT_FILE_NAME))?;
            if receipt.operation_id() != operation {
                return Err(corrupt());
            }
            let candidate = read_bounded_file(
                &entry.path().join(MIGRATION_CANDIDATE_FILE_NAME),
                receipt.operation_artifacts().candidate().length(),
            )?;
            let migration = read_bounded_file(
                &entry.path().join(MIGRATION_BUNDLE_FILE_NAME),
                receipt.operation_artifacts().migration().length(),
            )?;
            if !artifact_matches(receipt.operation_artifacts().candidate(), &candidate)
                || !artifact_matches(receipt.operation_artifacts().migration(), &migration)
            {
                return Err(corrupt());
            }
            receipts.push(receipt);
        }
        receipts.sort_unstable_by_key(ContractMigrationReceiptV1::operation_id);
        if receipts
            .windows(2)
            .any(|pair| pair[0].operation_id() == pair[1].operation_id())
            || receipts
                .iter()
                .filter(|receipt| !receipt.current_phase().is_terminal())
                .count()
                > 1
        {
            return Err(invariant());
        }
        if cleanup {
            self.release_migration_reservations(&receipts)?;
        }
        Ok(receipts)
    }

    fn release_migration_reservations(
        &self,
        receipts: &[ContractMigrationReceiptV1],
    ) -> Result<(), StorageError> {
        for receipt in receipts {
            remove_regular_file_if_present(
                &self
                    .migrations_directory
                    .join(format!(".{}.backup-reservation", receipt.operation_id())),
            )?;
            remove_regular_file_if_present(
                &self.contract_migration_reservation_path(receipt.operation_id())?,
            )?;
        }
        Ok(())
    }

    fn write_receipt(&self, receipt: &OfflineMaintenanceReceiptV1) -> Result<(), StorageError> {
        let destination = self.receipt_path(receipt.operation_id());
        let temporary = self.receipts_directory.join(format!(
            ".{}{}",
            receipt.operation_id(),
            RECEIPT_TEMP_SUFFIX
        ));
        let bytes = encode_receipt(receipt)?;
        let mut temporary_file = TemporaryReceiptFile::create(&temporary)?;
        temporary_file.write_all(&bytes)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptFileSync, false)?;
        temporary_file.sync_all()?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptFileSync, false)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptRename, false)?;
        fs::rename(&temporary, &destination).map_err(io_unavailable)?;
        temporary_file.published = true;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptRename, true)?;
        if crate::backup::sync_directory(&self.receipts_directory).is_err() {
            return Err(unknown());
        }
        self.hit(RedbMaintenanceFailpoint::AfterReceiptParentSync, true)
    }

    fn write_retire_receipt(
        &self,
        receipt: &OfflineMaintenanceReceiptV2,
    ) -> Result<(), StorageError> {
        let destination = self.retire_receipt_path(receipt.operation_id());
        let temporary = self.receipts_directory.join(format!(
            ".{}{}",
            receipt.operation_id(),
            RETIRE_RECEIPT_TEMP_SUFFIX
        ));
        let bytes = encode_retire_receipt(receipt)?;
        let mut temporary_file = TemporaryReceiptFile::create(&temporary)?;
        temporary_file.write_all(&bytes)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptFileSync, false)?;
        temporary_file.sync_all()?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptFileSync, false)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptRename, false)?;
        fs::rename(&temporary, &destination).map_err(io_unavailable)?;
        temporary_file.published = true;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptRename, true)?;
        if crate::backup::sync_directory(&self.receipts_directory).is_err() {
            return Err(unknown());
        }
        self.hit(RedbMaintenanceFailpoint::AfterReceiptParentSync, true)
    }

    fn hit(
        &self,
        failpoint: RedbMaintenanceFailpoint,
        publication_may_be_durable: bool,
    ) -> Result<(), StorageError> {
        self.test_controller.as_ref().map_or(Ok(()), |controller| {
            controller.hit(failpoint, publication_may_be_durable)
        })
    }
}

impl OfflineMaintenanceReceiptPersistencePort for RedbMaintenanceStorage {
    fn create_or_read_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV1,
    ) -> Result<OfflineMaintenanceReceiptCreateResultV1, StorageError> {
        self.verify_path_ownership()?;
        let path = self.receipt_path(receipt.operation_id());
        let result = match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_file() => {
                Ok(OfflineMaintenanceReceiptCreateResultV1::Existing(Box::new(
                    read_receipt_file(&path)?,
                )))
            }
            Ok(_) => Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (inventory, retire_inventory, archive_inventory, scrub_inventory, _) =
                    self.read_complete_inventory(false)?;
                if inventory.receipts().len()
                    + retire_inventory.receipts().len()
                    + archive_inventory.receipts().len()
                    + scrub_inventory.receipts().len()
                    >= MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1
                {
                    return Err(limit_exceeded());
                }
                if scrub_conflicts(&scrub_inventory, receipt.operation_id())
                    || retire_inventory
                        .receipts()
                        .iter()
                        .any(|r| r.operation_id() == receipt.operation_id())
                    || archive_inventory.receipts().iter().any(|r| {
                        r.operation_id() == receipt.operation_id()
                            || !r.current_phase().is_terminal()
                    })
                    || self
                        .validate_migration_inventory()?
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || self.has_active_online_contract_migration()?
                {
                    return Err(invariant());
                }
                if inventory
                    .receipts()
                    .iter()
                    .any(|existing| !existing.current_phase().is_terminal())
                {
                    return Err(invariant());
                }
                if retire_inventory
                    .receipts()
                    .iter()
                    .any(|existing| !existing.current_phase().is_terminal())
                {
                    return Err(invariant());
                }
                if receipt.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup {
                    if inventory.receipts().iter().any(|existing| {
                        existing.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup
                            && existing.backup_name() == receipt.backup_name()
                    }) || retire_inventory
                        .receipts()
                        .iter()
                        .any(|existing| existing.backup_name() == receipt.backup_name())
                    {
                        return Err(storage_error(StorageErrorKind::Unavailable));
                    }
                    match fs::symlink_metadata(self.named_backup_directory(receipt.backup_name())) {
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_unavailable(error)),
                        Ok(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
                    }
                }
                self.write_receipt(receipt)?;
                Ok(OfflineMaintenanceReceiptCreateResultV1::Created)
            }
            Err(error) => Err(io_unavailable(error)),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    fn replace_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV1,
    ) -> Result<OfflineMaintenanceReceiptReplaceResultV1, StorageError> {
        self.verify_path_ownership()?;
        let path = self.receipt_path(receipt.operation_id());
        let current = read_receipt_file(&path)?;
        if current == *receipt {
            self.verify_path_ownership()?;
            return Ok(OfflineMaintenanceReceiptReplaceResultV1::AlreadyCurrent);
        }
        if !receipt.monotonically_extends(&current) {
            return Err(invariant());
        }
        self.write_receipt(receipt)?;
        self.verify_path_ownership()?;
        Ok(OfflineMaintenanceReceiptReplaceResultV1::Replaced)
    }

    fn read_receipt(
        &mut self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<Option<OfflineMaintenanceReceiptV1>, StorageError> {
        self.verify_path_ownership()?;
        let path = self.receipt_path(operation_id);
        let result = match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_file() => read_receipt_file(&path).map(Some),
            Ok(_) => Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    fn validate_receipt_inventory(
        &mut self,
    ) -> Result<OfflineMaintenanceReceiptInventoryV1, StorageError> {
        self.verify_path_ownership()?;
        let (inventory, _, _, _, _) = self.read_complete_inventory(false)?;
        self.verify_path_ownership()?;
        Ok(inventory)
    }

    fn create_or_read_retire_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV2,
    ) -> Result<OfflineMaintenanceReceiptCreateResultV2, StorageError> {
        self.verify_path_ownership()?;
        if self.read_receipt(receipt.operation_id())?.is_some() {
            return Err(corrupt());
        }
        let path = self.retire_receipt_path(receipt.operation_id());
        let result = match fs::symlink_metadata(&path) {
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                Ok(OfflineMaintenanceReceiptCreateResultV2::Existing(Box::new(
                    read_retire_receipt_file(&path)?,
                )))
            }
            Ok(_) => Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (v1, v2, v3, v4, _) = self.read_complete_inventory(false)?;
                if v1.receipts().len()
                    + v2.receipts().len()
                    + v3.receipts().len()
                    + v4.receipts().len()
                    >= MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1
                {
                    return Err(limit_exceeded());
                }
                if scrub_conflicts(&v4, receipt.operation_id())
                    || v3.receipts().iter().any(|r| {
                        r.operation_id() == receipt.operation_id()
                            || !r.current_phase().is_terminal()
                    })
                    || self
                        .validate_migration_inventory()?
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                    || self.has_active_online_contract_migration()?
                {
                    return Err(invariant());
                }
                if v1
                    .receipts()
                    .iter()
                    .any(|existing| !existing.current_phase().is_terminal())
                    || v2
                        .receipts()
                        .iter()
                        .any(|existing| !existing.current_phase().is_terminal())
                {
                    return Err(invariant());
                }
                self.check_retirement_origin(&v1, receipt)?;
                let origin = receipt.retirement().originating_create_operation_id();
                // Only an earlier retirement that moved the backup consumes
                // its name and origin; an unmoved failure may be retried.
                for prior in v2.receipts() {
                    if (prior.backup_name() == receipt.backup_name()
                        || prior.retirement().originating_create_operation_id() == origin)
                        && retirement_consumes_name(
                            &self
                                .retired_directory
                                .join(prior.operation_id().to_string()),
                            prior,
                        )?
                    {
                        return Err(corrupt());
                    }
                }
                let (_, identity) =
                    validate_immutable_backup(&self.named_backup_directory(receipt.backup_name()))?;
                if &identity != receipt.retirement().manifest_identity() {
                    return Err(corrupt());
                }
                self.write_retire_receipt(receipt)?;
                Ok(OfflineMaintenanceReceiptCreateResultV2::Created)
            }
            Err(error) => Err(io_unavailable(error)),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    fn replace_retire_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV2,
    ) -> Result<OfflineMaintenanceReceiptReplaceResultV2, StorageError> {
        self.verify_path_ownership()?;
        let path = self.retire_receipt_path(receipt.operation_id());
        let current = read_retire_receipt_file(&path)?;
        if current == *receipt {
            return Ok(OfflineMaintenanceReceiptReplaceResultV2::AlreadyCurrent);
        }
        if !receipt.monotonically_extends(&current) {
            return Err(invariant());
        }
        self.write_retire_receipt(receipt)?;
        self.verify_path_ownership()?;
        Ok(OfflineMaintenanceReceiptReplaceResultV2::Replaced)
    }

    fn read_retire_receipt(
        &mut self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<Option<OfflineMaintenanceReceiptV2>, StorageError> {
        self.verify_path_ownership()?;
        match fs::symlink_metadata(self.receipt_path(operation_id)) {
            Ok(_) => return Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_unavailable(error)),
        }
        let path = self.retire_receipt_path(operation_id);
        let result = match fs::symlink_metadata(&path) {
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                read_retire_receipt_file(&path).map(Some)
            }
            Ok(_) => Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    fn validate_retire_receipt_inventory(
        &mut self,
    ) -> Result<OfflineMaintenanceReceiptInventoryV2, StorageError> {
        self.verify_path_ownership()?;
        let (_, inventory, _, _, _) = self.read_complete_inventory(false)?;
        self.verify_path_ownership()?;
        Ok(inventory)
    }

    fn create_or_read_scrub_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV4,
    ) -> Result<OfflineMaintenanceReceiptCreateResultV4, StorageError> {
        self.verify_path_ownership()?;
        let (v1, v2, v3, v4, _) = self.read_complete_inventory(false)?;
        if v1
            .receipts()
            .iter()
            .any(|r| r.operation_id() == receipt.operation_id())
            || v2
                .receipts()
                .iter()
                .any(|r| r.operation_id() == receipt.operation_id())
            || v3
                .receipts()
                .iter()
                .any(|r| r.operation_id() == receipt.operation_id())
        {
            return Err(corrupt());
        }
        if let Some(existing) = v4
            .receipts()
            .iter()
            .find(|r| r.operation_id() == receipt.operation_id())
        {
            let result =
                OfflineMaintenanceReceiptCreateResultV4::Existing(Box::new(existing.clone()));
            self.verify_path_ownership()?;
            return Ok(result);
        }
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Accepted {
            return Err(invariant());
        }
        if v1.receipts().len() + v2.receipts().len() + v3.receipts().len() + v4.receipts().len()
            >= MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1
        {
            return Err(limit_exceeded());
        }
        // ADR-0203 Decision 7: one incomplete maintenance operation of any kind.
        if v1
            .receipts()
            .iter()
            .any(|r| !r.current_phase().is_terminal())
            || v2
                .receipts()
                .iter()
                .any(|r| !r.current_phase().is_terminal())
            || v3
                .receipts()
                .iter()
                .any(|r| !r.current_phase().is_terminal())
            || v4
                .receipts()
                .iter()
                .any(|r| !r.current_phase().is_terminal())
            || self
                .validate_migration_inventory()?
                .iter()
                .any(|r| !r.current_phase().is_terminal())
        {
            return Err(invariant());
        }
        self.write_scrub_receipt(receipt)?;
        self.verify_path_ownership()?;
        Ok(OfflineMaintenanceReceiptCreateResultV4::Created)
    }

    fn replace_scrub_receipt(
        &mut self,
        receipt: &OfflineMaintenanceReceiptV4,
    ) -> Result<OfflineMaintenanceReceiptReplaceResultV4, StorageError> {
        self.verify_path_ownership()?;
        let path = self.scrub_receipt_path(receipt.operation_id());
        let current = read_scrub_receipt_file(&path)?;
        if current == *receipt {
            return Ok(OfflineMaintenanceReceiptReplaceResultV4::AlreadyCurrent);
        }
        if !receipt.monotonically_extends(&current) {
            return Err(invariant());
        }
        self.write_scrub_receipt(receipt)?;
        self.verify_path_ownership()?;
        Ok(OfflineMaintenanceReceiptReplaceResultV4::Replaced)
    }

    fn read_scrub_receipt(
        &mut self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<Option<OfflineMaintenanceReceiptV4>, StorageError> {
        self.verify_path_ownership()?;
        let path = self.scrub_receipt_path(operation_id);
        let result = match fs::symlink_metadata(&path) {
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                read_scrub_receipt_file(&path).map(Some)
            }
            Ok(_) => Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
        }?;
        self.verify_path_ownership()?;
        Ok(result)
    }

    fn validate_scrub_receipt_inventory(
        &mut self,
    ) -> Result<OfflineMaintenanceReceiptInventoryV4, StorageError> {
        self.verify_path_ownership()?;
        let (_, _, _, inventory, _) = self.read_complete_inventory(false)?;
        self.verify_path_ownership()?;
        Ok(inventory)
    }
}

struct TemporaryReceiptFile {
    path: PathBuf,
    file: File,
    published: bool,
}

impl TemporaryReceiptFile {
    fn create(path: &Path) -> Result<Self, StorageError> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(io_unavailable)?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            published: false,
        })
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<(), StorageError> {
        self.file.write_all(bytes).map_err(io_unavailable)
    }

    fn sync_all(&self) -> Result<(), StorageError> {
        self.file.sync_all().map_err(io_unavailable)
    }
}

/// Publishes the first receipt of a new operation directory by writing a
/// temporary file, syncing it and renaming it into place. The caller syncs
/// the directory.
fn publish_first_receipt(
    temporary: &Path,
    destination: &Path,
    bytes: &[u8],
) -> Result<(), StorageError> {
    let mut file = TemporaryReceiptFile::create(temporary)?;
    run_first_receipt_publication_hook();
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(temporary, destination).map_err(io_unavailable)?;
    file.published = true;
    Ok(())
}

#[cfg(feature = "test-fixtures")]
thread_local! {
    static FIRST_RECEIPT_PUBLICATION_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn run_first_receipt_publication_hook() {
    #[cfg(feature = "test-fixtures")]
    if let Some(hook) = FIRST_RECEIPT_PUBLICATION_HOOK.with(|cell| cell.borrow_mut().take()) {
        hook();
    }
}

impl RedbMaintenanceStorage {
    /// Runs `hook` once, inside the next first-receipt publication of a
    /// contract migration on this thread, after the receipt file is created
    /// and before it is published. Test evidence for a reader racing the
    /// first publish.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn on_next_first_receipt_publication_for_test(hook: impl FnOnce() + 'static) {
        FIRST_RECEIPT_PUBLICATION_HOOK.with(|cell| *cell.borrow_mut() = Some(Box::new(hook)));
    }
}

impl Drop for TemporaryReceiptFile {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn validate_configured_paths(database_file: &Path, backup_root: &Path) -> Result<(), StorageError> {
    if !is_normal_absolute_path(database_file) || !is_normal_absolute_path(backup_root) {
        return Err(invariant());
    }
    if database_file.starts_with(backup_root) || database_file == backup_root {
        return Err(invariant());
    }
    reject_symlink_components(database_file)?;
    reject_symlink_components(backup_root)?;
    if let Ok(metadata) = fs::symlink_metadata(database_file)
        && metadata.file_type().is_symlink()
    {
        return Err(corrupt());
    }
    Ok(())
}

fn reject_symlink_components(path: &Path) -> Result<(), StorageError> {
    let mut prefix = PathBuf::new();
    for component in path.components() {
        prefix.push(component.as_os_str());
        match fs::symlink_metadata(&prefix) {
            Ok(metadata) if metadata.file_type().is_symlink() => return Err(corrupt()),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(error) => return Err(io_unavailable(error)),
        }
    }
    Ok(())
}

fn resolve_database_file(path: &Path) -> Result<PathBuf, StorageError> {
    if path.is_absolute() {
        return is_normal_absolute_path(path)
            .then(|| path.to_path_buf())
            .ok_or_else(invariant);
    }
    if path.as_os_str().is_empty()
        || !path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(invariant());
    }
    let current_directory = std::env::current_dir().map_err(io_unavailable)?;
    let resolved = current_directory.join(path);
    is_normal_absolute_path(&resolved)
        .then_some(resolved)
        .ok_or_else(invariant)
}

fn is_normal_absolute_path(path: &Path) -> bool {
    path.is_absolute()
        && path.components().all(|component| {
            matches!(
                component,
                Component::Prefix(_) | Component::RootDir | Component::Normal(_)
            )
        })
}

fn create_checked_directory(path: &Path) -> Result<(), StorageError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => Ok(()),
        Ok(_) => Err(corrupt()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir(path).map_err(io_unavailable)?;
            crate::backup::sync_parent(path)
        }
        Err(error) => Err(io_unavailable(error)),
    }
}

#[cfg(unix)]
fn ensure_checked_backup_root_directory(path: &Path) -> Result<(), StorageError> {
    use cap_std::ambient_authority;
    use cap_std::fs::{Dir, DirBuilder, DirBuilderExt, MetadataExt};

    if !is_normal_absolute_path(path) {
        return Err(invariant());
    }
    let mut directory = Dir::open_ambient_dir("/", ambient_authority()).map_err(io_unavailable)?;
    let mut prefix = PathBuf::from("/");
    let mut count = 0_usize;
    for component in path.components() {
        let name = match component {
            Component::RootDir => continue,
            Component::Normal(name) => name,
            _ => return Err(invariant()),
        };
        count = count.saturating_add(1);
        if count > 64 {
            return Err(invariant());
        }
        prefix.push(name);
        let before = match directory.symlink_metadata(name) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut builder = DirBuilder::new();
                builder.mode(0o700);
                match directory.create_dir_with(name, &builder) {
                    Ok(()) => {
                        crate::backup::sync_parent(&prefix)?;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(io_unavailable(error)),
                }
                directory.symlink_metadata(name).map_err(io_unavailable)?
            }
            Err(error) => return Err(io_unavailable(error)),
        };
        if !before.is_dir() {
            return Err(corrupt());
        }
        let child = directory.open_dir(name).map_err(io_unavailable)?;
        let opened = child.dir_metadata().map_err(io_unavailable)?;
        let after = directory.symlink_metadata(name).map_err(io_unavailable)?;
        if !opened.is_dir()
            || !after.is_dir()
            || (before.dev(), before.ino()) != (opened.dev(), opened.ino())
            || (after.dev(), after.ino()) != (opened.dev(), opened.ino())
        {
            return Err(corrupt());
        }
        directory = child;
    }
    if count == 0 {
        return Err(invariant());
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let leaf_metadata = directory.dir_metadata().map_err(io_unavailable)?;
        let owner = backup_root_effective_uid()?;
        if leaf_metadata.uid() != owner {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_checked_backup_root_directory(path: &Path) -> Result<(), StorageError> {
    if !is_normal_absolute_path(path) {
        return Err(invariant());
    }
    let mut prefix = PathBuf::new();
    for component in path.components() {
        prefix.push(component.as_os_str());
        if matches!(component, Component::Normal(_)) {
            create_checked_directory(&prefix)?;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn backup_root_effective_uid() -> Result<u32, StorageError> {
    use std::io::Read;
    let mut bytes = [0_u8; 65537];
    let mut file = File::open("/proc/self/status").map_err(io_unavailable)?;
    let mut length = 0;
    while length < bytes.len() {
        let read = file.read(&mut bytes[length..]).map_err(io_unavailable)?;
        if read == 0 {
            break;
        }
        length += read;
    }
    if length > 65536 {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let text = std::str::from_utf8(&bytes[..length])
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let mut lines = text.lines().filter_map(|line| line.strip_prefix("Uid:"));
    let line = lines
        .next()
        .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
    if lines.next().is_some() {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let mut ids = line.split_ascii_whitespace();
    let _real = ids
        .next()
        .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?
        .parse::<u32>()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let effective = ids
        .next()
        .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?
        .parse::<u32>()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    for _ in 0..2 {
        ids.next()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?
            .parse::<u32>()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    }
    if ids.next().is_some() {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    Ok(effective)
}

#[cfg(target_os = "macos")]
fn backup_root_effective_uid() -> Result<u32, StorageError> {
    use std::process::Command;
    use std::sync::OnceLock;

    static CACHED_EUID: OnceLock<u32> = OnceLock::new();
    if let Some(uid) = CACHED_EUID.get() {
        return Ok(*uid);
    }
    let output = Command::new("/usr/bin/id")
        .arg("-u")
        .output()
        .map_err(io_unavailable)?;
    if !output.status.success() {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let trimmed = std::str::from_utf8(&output.stdout)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        .trim();
    let uid = trimmed
        .parse::<u32>()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let _ = CACHED_EUID.set(uid);
    Ok(uid)
}

fn acquire_exclusive_ownership_lock(path: &Path) -> Result<LegacyFileCustody, StorageError> {
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => {
            file.sync_all().map_err(io_unavailable)?;
            crate::backup::sync_parent(path)?;
            file
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
            if !metadata.file_type().is_file()
                || metadata.file_type().is_symlink()
                || metadata.len() != 0
            {
                return Err(corrupt());
            }
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(io_unavailable)?
        }
        Err(error) => return Err(io_unavailable(error)),
    };
    verify_regular_file_path(&file, path)?;
    let file = LegacyFileCustody::acquire(file)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    verify_regular_file_path(file.file(), path)?;
    Ok(file)
}

fn validate_reserved_inventory(maintenance_directory: &Path) -> Result<(), StorageError> {
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(maintenance_directory).map_err(io_unavailable)? {
        let entry = entry.map_err(io_unavailable)?;
        let name = entry.file_name();
        let file_type = entry.file_type().map_err(io_unavailable)?;
        let expected_type = if name == OsStr::new(OWNERSHIP_LOCK_FILE_NAME)
            || name == OsStr::new(promotion_receipts::RECEIPT_LOSS_ACKNOWLEDGEMENT_FILE)
            || name == OsStr::new(CONTROL_JOIN_MARKER_FILE_NAME)
            || name == OsStr::new(CONTROL_JOIN_MARKER_TEMP_FILE_NAME)
            || name == OsStr::new(CONTROL_ROLLBACK_MARKER_FILE_NAME)
            || name == OsStr::new(CONTROL_ROLLBACK_MARKER_TEMP_FILE_NAME)
            || name == OsStr::new(CONTROL_ROLLBACK_QUARANTINE_FILE_NAME)
            || name == OsStr::new(CONTROL_ROLLBACK_QUARANTINE_TEMP_FILE_NAME)
        {
            file_type.is_file() && !file_type.is_symlink()
        } else if matches!(
            name.to_str(),
            Some(
                RECEIPTS_DIRECTORY_NAME
                    | STAGED_DIRECTORY_NAME
                    | RETIRED_DIRECTORY_NAME
                    | MIGRATIONS_DIRECTORY_NAME
                    | PROMOTIONS_DIRECTORY_NAME
                    | ONLINE_MIGRATIONS_DIRECTORY_NAME
            )
        ) {
            file_type.is_dir()
        } else {
            false
        };
        if !expected_type {
            return Err(corrupt());
        }
        names.insert(name);
    }
    let expected = BTreeSet::from([
        OsStr::new(OWNERSHIP_LOCK_FILE_NAME).to_os_string(),
        OsStr::new(RECEIPTS_DIRECTORY_NAME).to_os_string(),
        OsStr::new(STAGED_DIRECTORY_NAME).to_os_string(),
        OsStr::new(RETIRED_DIRECTORY_NAME).to_os_string(),
        OsStr::new(MIGRATIONS_DIRECTORY_NAME).to_os_string(),
    ]);
    // Older stores have no promotion ledger. Create it only when the explicit
    // promotion owner first persists an attempt; ordinary opens stay unchanged.
    names.remove(OsStr::new(PROMOTIONS_DIRECTORY_NAME));
    names.remove(OsStr::new(ONLINE_MIGRATIONS_DIRECTORY_NAME));
    names.remove(OsStr::new(
        promotion_receipts::RECEIPT_LOSS_ACKNOWLEDGEMENT_FILE,
    ));
    // A control-plane member's join marker (ADR-0387 annex 4.5), and the
    // temporary file a write of it killed before its rename leaves, which
    // the next write replaces.
    names.remove(OsStr::new(CONTROL_JOIN_MARKER_FILE_NAME));
    names.remove(OsStr::new(CONTROL_JOIN_MARKER_TEMP_FILE_NAME));
    // Control-plane member rollback counter and quarantine markers (ADR-0387
    // Amendment 10), and any interrupted atomic-write temp left beside them.
    names.remove(OsStr::new(CONTROL_ROLLBACK_MARKER_FILE_NAME));
    names.remove(OsStr::new(CONTROL_ROLLBACK_MARKER_TEMP_FILE_NAME));
    names.remove(OsStr::new(CONTROL_ROLLBACK_QUARANTINE_FILE_NAME));
    names.remove(OsStr::new(CONTROL_ROLLBACK_QUARANTINE_TEMP_FILE_NAME));
    if names != expected {
        return Err(corrupt());
    }
    Ok(())
}

fn checked_staged_inventory(
    staged_directory: &Path,
    receipts: &BTreeMap<String, &OfflineMaintenanceReceiptV1>,
    archive_operations: &BTreeSet<String>,
) -> Result<(BTreeSet<String>, usize), StorageError> {
    checked_staged_inventory_mode(staged_directory, receipts, archive_operations, true)
}

fn checked_staged_inventory_mode(
    staged_directory: &Path,
    receipts: &BTreeMap<String, &OfflineMaintenanceReceiptV1>,
    archive_operations: &BTreeSet<String>,
    cleanup: bool,
) -> Result<(BTreeSet<String>, usize), StorageError> {
    let mut names = BTreeSet::new();
    let mut unadmitted = Vec::new();
    let mut seen = 0usize;
    for entry in fs::read_dir(staged_directory).map_err(io_unavailable)? {
        if seen == MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
            return Err(limit_exceeded());
        }
        seen = seen.checked_add(1).ok_or_else(limit_exceeded)?;
        let entry = entry.map_err(io_unavailable)?;
        if !entry.file_type().map_err(io_unavailable)?.is_dir() {
            return Err(corrupt());
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            return Err(corrupt());
        };
        if archive_operations.contains(&name) {
            // Replay changes the original backup head. Retain this admitted private
            // stage for its archive owner; ordinary backup validation cannot adopt it.
            continue;
        }
        let Some(receipt) = receipts.get(&name) else {
            parse_operation_id(&name).ok_or_else(corrupt)?;
            unadmitted.push(entry.path());
            continue;
        };
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
            || !names.insert(name)
        {
            return Err(corrupt());
        }
    }
    if cleanup {
        for path in &unadmitted {
            fs::remove_dir_all(path).map_err(io_unavailable)?;
        }
        if !unadmitted.is_empty() {
            crate::backup::sync_directory(staged_directory)?;
        }
    }
    Ok((names, if cleanup { unadmitted.len() } else { 0 }))
}

fn validate_retired_directory_inventory(
    retired_directory: &Path,
    receipts: &OfflineMaintenanceReceiptInventoryV2,
) -> Result<(), StorageError> {
    let by_name = receipts
        .receipts()
        .iter()
        .map(|receipt| (receipt.operation_id().to_string(), receipt))
        .collect::<BTreeMap<_, _>>();
    let mut count = 0usize;
    for entry in fs::read_dir(retired_directory).map_err(io_unavailable)? {
        count = count.checked_add(1).ok_or_else(limit_exceeded)?;
        if count > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
            return Err(limit_exceeded());
        }
        let entry = entry.map_err(io_unavailable)?;
        let name = entry.file_name().into_string().map_err(|_| corrupt())?;
        if !entry.file_type().map_err(io_unavailable)?.is_dir()
            || !by_name.contains_key(&name)
            || parse_operation_id(&name).is_none()
        {
            return Err(corrupt());
        }
    }
    Ok(())
}

fn validate_stage_inventory(stage_directory: &Path) -> Result<(), StorageError> {
    let format_marker_name =
        crate::durable_format_marker_path(Path::new(crate::backup::DATABASE_ARTIFACT_FILE_NAME))
            .file_name()
            .ok_or_else(invariant)?
            .to_os_string();
    let journal_name =
        crate::journal::journal_path(Path::new(crate::backup::DATABASE_ARTIFACT_FILE_NAME))
            .file_name()
            .ok_or_else(invariant)?
            .to_os_string();
    let derived_name =
        crate::store::derived_store_path(Path::new(crate::backup::DATABASE_ARTIFACT_FILE_NAME))
            .file_name()
            .ok_or_else(invariant)?
            .to_os_string();
    let mut expected = BTreeSet::from([
        OsString::from(crate::backup::DATABASE_ARTIFACT_FILE_NAME),
        format_marker_name,
        journal_name,
    ]);
    let mut seen = BTreeSet::new();
    for entry in fs::read_dir(stage_directory).map_err(io_unavailable)? {
        let entry = entry.map_err(io_unavailable)?;
        let name = entry.file_name();
        let allowed = expected.remove(&name) || name == derived_name;
        if !entry.file_type().map_err(io_unavailable)?.is_file() || !allowed || !seen.insert(name) {
            return Err(corrupt());
        }
    }
    if !expected.is_empty() || !(3..=4).contains(&seen.len()) {
        return Err(corrupt());
    }
    Ok(())
}

/// Whether one retire receipt consumed its backup name. A retirement moves
/// the backup only by renaming it into its own reserved stage, and records
/// `ArtifactPublished` before any deletion. A retirement that failed closed
/// without recording `ArtifactPublished` and whose own stage does not exist
/// therefore never moved the backup and consumes nothing; every other retire
/// receipt consumes the name. Only the receipt's own evidence decides, so a
/// later retirement that moved the backup does not change this answer.
fn retirement_consumes_name(
    retired_stage: &Path,
    receipt: &OfflineMaintenanceReceiptV2,
) -> Result<bool, StorageError> {
    if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::FailedClosed
        || receipt.transitions().iter().any(|transition| {
            transition.receipt_phase() == OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
        })
    {
        return Ok(true);
    }
    match fs::symlink_metadata(retired_stage) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_unavailable(error)),
        Ok(_) => Ok(true),
    }
}

fn reconcile_retired_artifact(
    named_directory: &Path,
    retired_stage: &Path,
    receipt: &OfflineMaintenanceReceiptV2,
) -> Result<(), StorageError> {
    let named_exists = match fs::symlink_metadata(named_directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(io_unavailable(error)),
        Ok(metadata) if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() => {
            let (_, identity) = validate_immutable_backup(named_directory)?;
            if &identity != receipt.retirement().manifest_identity() {
                return Err(corrupt());
            }
            true
        }
        Ok(_) => return Err(corrupt()),
    };
    let stage_exists = match fs::symlink_metadata(retired_stage) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(io_unavailable(error)),
        Ok(metadata) if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() => {
            if matches!(
                receipt.current_phase(),
                OfflineMaintenanceReceiptPhaseV1::Validating
                    | OfflineMaintenanceReceiptPhaseV1::FailedClosed
            ) {
                validate_retired_stage_inventory(retired_stage, true)?;
            } else {
                let (_, identity) = validate_immutable_backup(retired_stage)?;
                if &identity != receipt.retirement().manifest_identity() {
                    return Err(corrupt());
                }
            }
            true
        }
        Ok(_) => return Err(corrupt()),
    };
    match receipt.current_phase() {
        OfflineMaintenanceReceiptPhaseV1::Accepted | OfflineMaintenanceReceiptPhaseV1::Draining => {
            if !named_exists || stage_exists {
                return Err(corrupt());
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Offline => {
            if named_exists == stage_exists {
                return Err(corrupt());
            }
        }
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished => {
            if named_exists || !stage_exists {
                return Err(corrupt());
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Validating => {
            if named_exists {
                return Err(corrupt());
            }
        }
        OfflineMaintenanceReceiptPhaseV1::Succeeded => {
            if named_exists || stage_exists {
                return Err(corrupt());
            }
        }
        OfflineMaintenanceReceiptPhaseV1::FailedClosed => {
            // F-139: FailedClosed may be entered from Accepted/Draining
            // (backup still in named location), Offline/ArtifactPublished
            // (backup moved to retired stage), or Validating (retired stage
            // partially or fully deleted). Only reject impossible states where
            // both the live named backup and the retired stage exist together.
            if named_exists && stage_exists {
                return Err(corrupt());
            }
        }
    }
    Ok(())
}

fn validate_retired_stage_inventory(
    directory: &Path,
    allow_partial: bool,
) -> Result<(), StorageError> {
    let expected = BTreeSet::from([
        OsString::from(crate::backup::DATABASE_ARTIFACT_FILE_NAME),
        OsString::from(crate::backup::FENCE_MARKER_ARTIFACT_FILE_NAME),
        OsString::from(crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME),
        OsString::from(crate::backup::JOURNAL_ARTIFACT_FILE_NAME),
        OsString::from(crate::backup::MANIFEST_FILE_NAME),
    ]);
    let mut seen = BTreeSet::new();
    let mut sealed = 0usize;
    for entry in fs::read_dir(directory).map_err(io_unavailable)? {
        let entry = entry.map_err(io_unavailable)?;
        let name = entry.file_name();
        let metadata = fs::symlink_metadata(entry.path()).map_err(io_unavailable)?;
        let is_sealed = crate::backup::sealed_artifact_generation(&name).is_some();
        if is_sealed {
            sealed = sealed.checked_add(1).ok_or_else(corrupt)?;
            if sealed > crate::backup::MAX_SEALED_ARTIFACTS {
                return Err(corrupt());
            }
        }
        if !metadata.file_type().is_file()
            || metadata.file_type().is_symlink()
            || (!expected.contains(&name) && !is_sealed)
            || !seen.insert(name)
        {
            return Err(corrupt());
        }
    }
    if !allow_partial && seen.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}

fn remove_incomplete_stage(stage_directory: &Path) -> Result<(), StorageError> {
    fs::remove_dir_all(stage_directory).map_err(io_unavailable)?;
    crate::backup::sync_parent(stage_directory)
}

fn remove_stage_if_present(stage_directory: &Path) -> Result<(), StorageError> {
    match fs::symlink_metadata(stage_directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_unavailable(error)),
        Ok(metadata) if metadata.file_type().is_dir() => remove_incomplete_stage(stage_directory),
        Ok(_) => Err(corrupt()),
    }
}

fn read_receipt_file(path: &Path) -> Result<OfflineMaintenanceReceiptV1, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    let mut file = File::open(path).map_err(io_unavailable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(u64::try_from(MAX_RECEIPT_BYTES + 1).map_err(|_| limit_exceeded())?)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if bytes.len() > MAX_RECEIPT_BYTES {
        return Err(limit_exceeded());
    }
    decode_receipt(&bytes)
}

/// Whether an existing scrub receipt conflicts with admitting `operation_id`:
/// the identity is already a scrub's, or a scrub is still incomplete
/// (ADR-0203 Decision 7's one-incomplete-operation rule).
fn scrub_conflicts(
    scrubs: &OfflineMaintenanceReceiptInventoryV4,
    operation_id: OfflineMaintenanceOperationId,
) -> bool {
    scrubs
        .receipts()
        .iter()
        .any(|r| r.operation_id() == operation_id || !r.current_phase().is_terminal())
}

fn read_scrub_receipt_file(path: &Path) -> Result<OfflineMaintenanceReceiptV4, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    let mut file = File::open(path).map_err(io_unavailable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(u64::try_from(MAX_RECEIPT_BYTES + 1).map_err(|_| limit_exceeded())?)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if bytes.len() > MAX_RECEIPT_BYTES {
        return Err(limit_exceeded());
    }
    decode_scrub_receipt(&bytes)
}

fn scrub_receipt_file_name(operation_id: OfflineMaintenanceOperationId) -> String {
    format!("{operation_id}{SCRUB_RECEIPT_FILE_SUFFIX}")
}

fn read_retire_receipt_file(path: &Path) -> Result<OfflineMaintenanceReceiptV2, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    let mut file = File::open(path).map_err(io_unavailable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(u64::try_from(MAX_RECEIPT_BYTES + 1).map_err(|_| limit_exceeded())?)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if bytes.len() > MAX_RECEIPT_BYTES {
        return Err(limit_exceeded());
    }
    decode_retire_receipt(&bytes)
}

fn read_migration_receipt_file(path: &Path) -> Result<ContractMigrationReceiptV1, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    let mut file = File::open(path).map_err(io_unavailable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(u64::try_from(MAX_MIGRATION_RECEIPT_BYTES + 1).map_err(|_| limit_exceeded())?)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    decode_migration_receipt(&bytes)
}

fn write_new_synced(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io_unavailable)?;
    file.write_all(bytes).map_err(io_unavailable)?;
    file.sync_all().map_err(io_unavailable)
}

fn copy_new_synced(source: &Path, destination: &Path) -> Result<(), StorageError> {
    let mut source_file = File::open(source).map_err(io_unavailable)?;
    let mut destination_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(io_unavailable)?;
    std::io::copy(&mut source_file, &mut destination_file).map_err(io_unavailable)?;
    destination_file.sync_all().map_err(io_unavailable)
}

fn remove_regular_file_if_present(path: &Path) -> Result<(), StorageError> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_unavailable(error)),
        Ok(metadata) if metadata.file_type().is_file() && !metadata.file_type().is_symlink() => {
            fs::remove_file(path).map_err(io_unavailable)?;
            crate::backup::sync_parent(path)
        }
        Ok(_) => Err(corrupt()),
    }
}

fn reserve_disk_file(path: &Path, bytes: u64) -> Result<ReservedDiskFile, StorageError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io_unavailable)?;
    let zeros = [0_u8; MIGRATION_RESERVATION_CHUNK_BYTES];
    let mut remaining = bytes;
    while remaining != 0 {
        let chunk = usize::try_from(remaining.min(MIGRATION_RESERVATION_CHUNK_BYTES as u64))
            .map_err(|_| limit_exceeded())?;
        if let Err(error) = file.write_all(&zeros[..chunk]) {
            drop(file);
            let _ = fs::remove_file(path);
            return Err(io_unavailable(error));
        }
        remaining -= u64::try_from(chunk).map_err(|_| limit_exceeded())?;
    }
    if let Err(error) = file.sync_all() {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(io_unavailable(error));
    }
    crate::backup::sync_parent(path)?;
    Ok(ReservedDiskFile {
        path: path.to_path_buf(),
        file,
    })
}

fn release_reserved_file(file: &mut Option<ReservedDiskFile>) -> Result<(), StorageError> {
    let Some(reserved) = file.take() else {
        return Ok(());
    };
    let ReservedDiskFile { path, file } = reserved;
    drop(file);
    fs::remove_file(&path).map_err(io_unavailable)?;
    crate::backup::sync_parent(&path)
}

fn read_bounded_file(path: &Path, exact_length: u64) -> Result<Vec<u8>, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if !metadata.file_type().is_file()
        || metadata.file_type().is_symlink()
        || metadata.len() != exact_length
    {
        return Err(corrupt());
    }
    let mut file = File::open(path).map_err(io_unavailable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(exact_length.checked_add(1).ok_or_else(limit_exceeded)?)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if u64::try_from(bytes.len()).map_err(|_| limit_exceeded())? != exact_length {
        return Err(corrupt());
    }
    Ok(bytes)
}

fn artifact_matches(
    expected: riffdb_storage_api::ContractMigrationArtifactFileV1,
    bytes: &[u8],
) -> bool {
    u64::try_from(bytes.len()).ok() == Some(expected.length())
        && <[u8; 32]>::from(Sha256::digest(bytes)) == expected.sha256()
}

fn migration_stage_identity(
    operation_id: ContractMigrationOperationId,
    manifest: &OfflineBackupManifestIdentityV1,
) -> Result<[u8; 32], StorageError> {
    let mut digest = Sha256::new();
    digest.update(b"riffdb.contract-migration-stage/v1\0");
    digest.update(operation_id.as_bytes());
    digest.update(manifest.database_id().as_bytes());
    let checksum = manifest.manifest_checksum().as_bytes();
    digest.update(
        u32::try_from(checksum.len())
            .map_err(|_| limit_exceeded())?
            .to_be_bytes(),
    );
    digest.update(checksum);
    Ok(digest.finalize().into())
}

fn migration_receipt_extends(
    replacement: &ContractMigrationReceiptV1,
    expected: &ContractMigrationReceiptV1,
) -> bool {
    replacement.database_id() == expected.database_id()
        && replacement.operation_id() == expected.operation_id()
        && replacement.input_hash() == expected.input_hash()
        && replacement.artifacts() == expected.artifacts()
        && replacement.operation_artifacts() == expected.operation_artifacts()
        && replacement.admission() == expected.admission()
        && expected
            .backup_name()
            .is_none_or(|value| replacement.backup_name() == Some(value))
        && expected
            .backup_manifest()
            .is_none_or(|value| replacement.backup_manifest() == Some(value))
        && expected
            .stage_identity()
            .is_none_or(|value| replacement.stage_identity() == Some(value))
        && replacement
            .transitions()
            .starts_with(expected.transitions())
        && replacement.transitions().len() >= expected.transitions().len()
}

fn receipt_file_name(operation_id: OfflineMaintenanceOperationId) -> String {
    format!("{operation_id}{RECEIPT_FILE_SUFFIX}")
}

fn retire_receipt_file_name(operation_id: OfflineMaintenanceOperationId) -> String {
    format!("{operation_id}{RETIRE_RECEIPT_FILE_SUFFIX}")
}

fn parse_operation_id(value: &str) -> Option<OfflineMaintenanceOperationId> {
    let operation_id = OfflineMaintenanceOperationId::from_bytes(parse_uuid_bytes(value)?).ok()?;
    (operation_id.to_string() == value).then_some(operation_id)
}

fn parse_uuid_bytes(value: &str) -> Option<[u8; 16]> {
    if value.len() != 36 {
        return None;
    }
    let bytes = value.as_bytes();
    if bytes.get(8) != Some(&b'-')
        || bytes.get(13) != Some(&b'-')
        || bytes.get(18) != Some(&b'-')
        || bytes.get(23) != Some(&b'-')
    {
        return None;
    }
    let mut decoded = [0_u8; 16];
    let mut output = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        if matches!(index, 8 | 13 | 18 | 23) {
            index += 1;
            continue;
        }
        let high = decode_lower_hex(*bytes.get(index)?)?;
        let low = decode_lower_hex(*bytes.get(index + 1)?)?;
        *decoded.get_mut(output)? = (high << 4) | low;
        output += 1;
        index += 2;
    }
    Some(decoded)
}

fn parse_contract_migration_operation_id(value: &str) -> Option<ContractMigrationOperationId> {
    if value.len() != 36 {
        return None;
    }
    let bytes = value.as_bytes();
    if bytes.get(8) != Some(&b'-')
        || bytes.get(13) != Some(&b'-')
        || bytes.get(18) != Some(&b'-')
        || bytes.get(23) != Some(&b'-')
    {
        return None;
    }
    let mut decoded = [0_u8; 16];
    let mut output = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        if matches!(index, 8 | 13 | 18 | 23) {
            index += 1;
            continue;
        }
        let high = decode_lower_hex(*bytes.get(index)?)?;
        let low = decode_lower_hex(*bytes.get(index + 1)?)?;
        *decoded.get_mut(output)? = (high << 4) | low;
        output += 1;
        index += 2;
    }
    let operation_id = ContractMigrationOperationId::from_bytes(decoded).ok()?;
    (operation_id.to_string() == value).then_some(operation_id)
}

fn parse_migration_backup_reservation_name(value: &str) -> Option<ContractMigrationOperationId> {
    parse_contract_migration_operation_id(
        value
            .strip_prefix('.')?
            .strip_suffix(".backup-reservation")?,
    )
}

const fn decode_lower_hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

fn value_error(error: StorageValueError) -> StorageError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => limit_exceeded(),
        StorageValueError::Empty
        | StorageValueError::NonCanonicalOrder
        | StorageValueError::Duplicate
        | StorageValueError::IdentityMismatch
        | StorageValueError::InvalidShape => corrupt(),
    }
}

fn io_unavailable(_error: std::io::Error) -> StorageError {
    storage_error(StorageErrorKind::Unavailable)
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

fn limit_exceeded() -> StorageError {
    storage_error(StorageErrorKind::LimitExceeded)
}

fn unknown() -> StorageError {
    storage_error(StorageErrorKind::CommitStatusUnknown)
}

/// The join marker's bytes (ADR-0387 annex 4.5, ADR-0414 decision 4(d)):
/// `RDBJOIN1`, the node id (u64 LE), the cluster id, and a CRC-32C of the
/// preceding bytes (u32 LE); 36 bytes.
fn encode_control_join_marker(
    identity: riffdb_storage_api::control_store::ControlStoreIdentityV1,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CONTROL_JOIN_MARKER_BYTES);
    bytes.extend_from_slice(CONTROL_JOIN_MARKER_MAGIC);
    bytes.extend_from_slice(&identity.node_id.get().to_le_bytes());
    bytes.extend_from_slice(identity.cluster_id.as_bytes());
    let crc = riffdb_proto::envelope::payload_crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

/// The identity a join marker names; a marker that fails its length, magic,
/// checksum or nonzero ids is corrupt.
fn decode_control_join_marker(
    bytes: &[u8],
) -> Result<riffdb_storage_api::control_store::ControlStoreIdentityV1, StorageError> {
    use riffdb_storage_api::control_store::{
        ControlClusterIdV1, ControlNodeIdV1, ControlStoreIdentityV1,
    };
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    if bytes.len() != CONTROL_JOIN_MARKER_BYTES {
        return Err(corrupt());
    }
    let (body, crc) = bytes.split_at(CONTROL_JOIN_MARKER_BYTES - 4);
    if riffdb_proto::envelope::payload_crc32c(body).to_le_bytes() != crc
        || !body.starts_with(CONTROL_JOIN_MARKER_MAGIC)
    {
        return Err(corrupt());
    }
    let rest = &body[CONTROL_JOIN_MARKER_MAGIC.len()..];
    let node_id = <[u8; 8]>::try_from(&rest[..8]).map_err(|_| corrupt())?;
    let cluster_id = <[u8; 16]>::try_from(&rest[8..24]).map_err(|_| corrupt())?;
    Ok(ControlStoreIdentityV1 {
        node_id: ControlNodeIdV1::new(u64::from_le_bytes(node_id)).ok_or_else(corrupt)?,
        cluster_id: ControlClusterIdV1::new(cluster_id).ok_or_else(corrupt)?,
    })
}

fn encode_control_rollback_marker(
    marker: riffdb_storage_api::control_store::ControlRollbackMarkerV1,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CONTROL_ROLLBACK_MARKER_BYTES);
    bytes.extend_from_slice(CONTROL_ROLLBACK_MARKER_MAGIC);
    bytes.extend_from_slice(&marker.identity.node_id.get().to_le_bytes());
    bytes.extend_from_slice(marker.identity.cluster_id.as_bytes());
    bytes.extend_from_slice(&marker.counter.to_le_bytes());
    bytes.extend_from_slice(&marker.max_acked_epoch.to_le_bytes());
    bytes.extend_from_slice(&marker.max_acked_sequence.to_le_bytes());
    let crc = riffdb_proto::envelope::payload_crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

fn decode_control_rollback_marker(
    bytes: &[u8],
) -> Result<riffdb_storage_api::control_store::ControlRollbackMarkerV1, StorageError> {
    use riffdb_storage_api::control_store::{
        ControlClusterIdV1, ControlNodeIdV1, ControlRollbackMarkerV1, ControlStoreIdentityV1,
    };
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    if bytes.len() != CONTROL_ROLLBACK_MARKER_BYTES {
        return Err(corrupt());
    }
    let (body, crc) = bytes.split_at(CONTROL_ROLLBACK_MARKER_BYTES - 4);
    if riffdb_proto::envelope::payload_crc32c(body).to_le_bytes() != crc
        || !body.starts_with(CONTROL_ROLLBACK_MARKER_MAGIC)
    {
        return Err(corrupt());
    }
    let rest = &body[CONTROL_ROLLBACK_MARKER_MAGIC.len()..];
    let take_u64 = |offset: usize| -> Result<u64, StorageError> {
        let array: [u8; 8] = rest[offset..offset + 8].try_into().map_err(|_| corrupt())?;
        Ok(u64::from_le_bytes(array))
    };
    let node_id = ControlNodeIdV1::new(take_u64(0)?).ok_or_else(corrupt)?;
    let cluster_id: [u8; 16] = rest[8..24].try_into().map_err(|_| corrupt())?;
    let cluster_id = ControlClusterIdV1::new(cluster_id).ok_or_else(corrupt)?;
    Ok(ControlRollbackMarkerV1 {
        identity: ControlStoreIdentityV1 {
            node_id,
            cluster_id,
        },
        counter: take_u64(24)?,
        max_acked_epoch: take_u64(32)?,
        max_acked_sequence: take_u64(40)?,
    })
}

fn read_control_rollback_marker_at(
    path: &Path,
) -> Result<Option<riffdb_storage_api::control_store::ControlRollbackMarkerV1>, StorageError> {
    let mut bytes = Vec::new();
    match std::fs::File::open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
        Ok(file) => {
            use std::io::Read as _;
            file.take(CONTROL_ROLLBACK_MARKER_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
    }
    decode_control_rollback_marker(&bytes).map(Some)
}

pub(crate) fn advance_control_rollback_marker_at(
    path: &Path,
    identity: riffdb_storage_api::control_store::ControlStoreIdentityV1,
    counter: u64,
    acked_epoch: u64,
    acked_sequence: u64,
) -> Result<(), StorageError> {
    use riffdb_storage_api::control_store::ControlRollbackMarkerV1;
    let existing = read_control_rollback_marker_at(path)?;
    let next = match existing {
        Some(prev) => {
            if prev.identity != identity {
                return Err(storage_error(StorageErrorKind::RequestConflict));
            }
            let next_counter = prev.counter.max(counter);
            let (next_epoch, next_seq) =
                (prev.max_acked_epoch, prev.max_acked_sequence).max((acked_epoch, acked_sequence));
            let merged = ControlRollbackMarkerV1 {
                identity,
                counter: next_counter,
                max_acked_epoch: next_epoch,
                max_acked_sequence: next_seq,
            };
            if merged == prev {
                return Ok(());
            }
            merged
        }
        None => ControlRollbackMarkerV1 {
            identity,
            counter,
            max_acked_epoch: acked_epoch,
            max_acked_sequence: acked_sequence,
        },
    };
    crate::migration_stage::cutover_stage::write_file_durably(
        path,
        &encode_control_rollback_marker(next),
    )
}

fn encode_control_rollback_quarantine(
    quarantine: riffdb_storage_api::control_store::ControlRollbackQuarantineV1,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CONTROL_ROLLBACK_QUARANTINE_BYTES);
    bytes.extend_from_slice(CONTROL_ROLLBACK_QUARANTINE_MAGIC);
    bytes.extend_from_slice(&quarantine.identity.node_id.get().to_le_bytes());
    bytes.extend_from_slice(quarantine.identity.cluster_id.as_bytes());
    bytes.extend_from_slice(&quarantine.observed_counter.to_le_bytes());
    bytes.extend_from_slice(&quarantine.observed_voted_term.to_le_bytes());
    bytes.extend_from_slice(&quarantine.observed_acked_epoch.to_le_bytes());
    bytes.extend_from_slice(&quarantine.observed_acked_sequence.to_le_bytes());
    let crc = riffdb_proto::envelope::payload_crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

fn decode_control_rollback_quarantine(
    bytes: &[u8],
) -> Result<riffdb_storage_api::control_store::ControlRollbackQuarantineV1, StorageError> {
    use riffdb_storage_api::control_store::{
        ControlClusterIdV1, ControlNodeIdV1, ControlRollbackQuarantineV1, ControlStoreIdentityV1,
    };
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    if bytes.len() != CONTROL_ROLLBACK_QUARANTINE_BYTES {
        return Err(corrupt());
    }
    let (body, crc) = bytes.split_at(CONTROL_ROLLBACK_QUARANTINE_BYTES - 4);
    if riffdb_proto::envelope::payload_crc32c(body).to_le_bytes() != crc
        || !body.starts_with(CONTROL_ROLLBACK_QUARANTINE_MAGIC)
    {
        return Err(corrupt());
    }
    let rest = &body[CONTROL_ROLLBACK_QUARANTINE_MAGIC.len()..];
    let take_u64 = |offset: usize| -> Result<u64, StorageError> {
        let array: [u8; 8] = rest[offset..offset + 8].try_into().map_err(|_| corrupt())?;
        Ok(u64::from_le_bytes(array))
    };
    let node_id = ControlNodeIdV1::new(take_u64(0)?).ok_or_else(corrupt)?;
    let cluster_id: [u8; 16] = rest[8..24].try_into().map_err(|_| corrupt())?;
    let cluster_id = ControlClusterIdV1::new(cluster_id).ok_or_else(corrupt)?;
    Ok(ControlRollbackQuarantineV1 {
        identity: ControlStoreIdentityV1 {
            node_id,
            cluster_id,
        },
        observed_counter: take_u64(24)?,
        observed_voted_term: take_u64(32)?,
        observed_acked_epoch: take_u64(40)?,
        observed_acked_sequence: take_u64(48)?,
    })
}

fn read_control_rollback_quarantine_at(
    path: &Path,
) -> Result<Option<riffdb_storage_api::control_store::ControlRollbackQuarantineV1>, StorageError> {
    let mut bytes = Vec::new();
    match std::fs::File::open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
        Ok(file) => {
            use std::io::Read as _;
            file.take(CONTROL_ROLLBACK_QUARANTINE_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
    }
    decode_control_rollback_quarantine(&bytes).map(Some)
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static NEXT_TEST_PATH: AtomicU64 = AtomicU64::new(1);

    // ADR-0414 decision 4(d): the join marker's encoding is frozen by its
    // compatibility fixture, and every damaged form is corrupt.
    // req: CPC-030
    #[test]
    fn the_join_marker_encoding_matches_its_compatibility_fixture() {
        use riffdb_storage_api::control_store::{
            ControlClusterIdV1, ControlNodeIdV1, ControlStoreIdentityV1,
        };
        let identity = ControlStoreIdentityV1 {
            node_id: ControlNodeIdV1::new(0x0102_0304_0506_0708).unwrap(),
            cluster_id: ControlClusterIdV1::new([0x5a; 16]).unwrap(),
        };
        let encoded = encode_control_join_marker(identity);
        let hex = encoded
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
            + "\n";
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility/control-join-marker-v1.hex");
        if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
            fs::write(&path, &hex).expect("write the join marker fixture");
            return;
        }
        assert_eq!(
            hex,
            fs::read_to_string(&path).expect("the join marker compatibility fixture")
        );
        assert_eq!(encoded.len(), CONTROL_JOIN_MARKER_BYTES);
        assert_eq!(decode_control_join_marker(&encoded).unwrap(), identity);
        let corrupt = |bytes: &[u8]| {
            decode_control_join_marker(bytes).map_err(|error| error.kind())
                == Err(StorageErrorKind::CorruptData)
        };
        for index in 0..encoded.len() {
            let mut damaged = encoded.clone();
            damaged[index] ^= 1;
            assert!(corrupt(&damaged), "a flipped byte {index} is corrupt");
        }
        assert!(corrupt(&encoded[..encoded.len() - 1]));
        assert!(corrupt(&[encoded.as_slice(), &[0]].concat()));
    }

    struct TestRoot(PathBuf);

    impl TestRoot {
        fn new() -> Self {
            let ordinal = NEXT_TEST_PATH.fetch_add(1, Ordering::Relaxed);
            let path = crate::test_path::root().join(format!(
                "riffdb-redb-maintenance-drop-lock-{}-{ordinal}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir(&path).expect("create test root");
            Self(path)
        }

        fn join(&self, value: &str) -> PathBuf {
            self.0.join(value)
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn drop_releases_ownership_shared_with_an_inherited_descriptor() {
        let root = TestRoot::new();
        let database = root.join("database.redb");
        let backup_root = root.join("backups");
        let (storage, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
        let inherited = storage
            .ownership_lock
            .file()
            .expect("actual original ownership lock")
            .try_clone()
            .expect("model inherited lock descriptor");

        drop(storage);
        let (reopened, _) = RedbMaintenanceStorage::open(&database, &backup_root)
            .expect("drop must release ownership despite an inherited descriptor");
        drop(reopened);
        drop(inherited);
    }
}

#[cfg(all(test, unix))]
#[path = "publication_reconcile_tests.rs"]
mod native_reconcile_tests;

#[path = "publication_reconciliation.rs"]
mod native_reconciliation;

#[path = "retirement_origin.rs"]
mod retirement_origin;
#[cfg(test)]
#[path = "retirement_origin_tests.rs"]
mod retirement_origin_tests;

#[path = "source_execution.rs"]
#[cfg(unix)]
mod source_execution;
#[cfg(unix)]
#[path = "source_ordinary.rs"]
mod source_ordinary;
#[cfg(unix)]
pub use source_execution::SourceOfflineStorageSlotV1;
#[cfg(unix)]
pub use source_ordinary::{SourceMaintenanceAccessV1, SourceOrdinaryMaintenanceV1};

/// A terminal restore receipt recording a format refusal: it carries no
/// manifest identity and its backup was never staged (`ADR-0404` Amendment 2).
fn is_format_refusal_receipt(receipt: &riffdb_storage_api::OfflineMaintenanceReceiptV1) -> bool {
    receipt.operation_kind() == OfflineMaintenanceOperationKind::RestoreBackup
        && receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::FailedClosed
        && receipt.manifest_identity().is_none()
        && receipt.staged_database_id().is_none()
        && matches!(
            receipt
                .transitions()
                .last()
                .and_then(|transition| transition.failure()),
            Some(riffdb_storage_api::OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. })
        )
}
