//! Path-guarded handle for running long online backup, scrub, and restore
//! staging phases under `MaintenanceCustody` without holding the maintenance
//! slot write lock (`ADR-0389` decision 7).

use std::fs;
use std::path::{Path, PathBuf};

use riffdb_storage_api::{
    ArchiveEncryptionPostureV1, BackupBuildMetadataV1, OfflineBackupManifestIdentityV1,
    OfflineBackupManifestV1, OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptV1,
    OfflineMaintenanceReceiptV2, OfflineMaintenanceReceiptV3, StartupValidationInputs,
    StorageError, StorageErrorKind,
};
use riffdb_types::{BackupNameV1, OfflineMaintenanceOperationKind};

use super::super::failpoint::{RedbMaintenanceFailpoint, RedbMaintenanceTestController};
use super::super::path_guard::PinnedDirectory;
use super::super::staged::RedbStagedRestore;
use super::{corrupt, invariant, io_unavailable};
use crate::backup::validate_immutable_backup;
use crate::error::storage_error;

/// Path-guarded handle taken from [`super::RedbMaintenanceStorage`] under a
/// short slot hold so long artifact builds and restore staging/replay phases
/// run under `MaintenanceCustody` with no slot guard (`ADR-0389` decision 7).
pub struct MaintenanceArtifactHandle {
    database_file: PathBuf,
    backup_root: PathBuf,
    staged_directory: PathBuf,
    retired_directory: PathBuf,
    database_parent_guard: PinnedDirectory,
    backup_root_guard: PinnedDirectory,
    maintenance_directory_guard: PinnedDirectory,
    staged_directory_guard: PinnedDirectory,
    retired_directory_guard: PinnedDirectory,
    test_controller: Option<RedbMaintenanceTestController>,
}

impl std::fmt::Debug for MaintenanceArtifactHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MaintenanceArtifactHandle([REDACTED])")
    }
}

impl MaintenanceArtifactHandle {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn retain(
        database_file: PathBuf,
        backup_root: PathBuf,
        staged_directory: PathBuf,
        retired_directory: PathBuf,
        database_parent_guard: &PinnedDirectory,
        backup_root_guard: &PinnedDirectory,
        maintenance_directory_guard: &PinnedDirectory,
        staged_directory_guard: &PinnedDirectory,
        retired_directory_guard: &PinnedDirectory,
        test_controller: Option<RedbMaintenanceTestController>,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            database_file,
            backup_root,
            staged_directory,
            retired_directory,
            database_parent_guard: database_parent_guard.retained_clone()?,
            backup_root_guard: backup_root_guard.retained_clone()?,
            maintenance_directory_guard: maintenance_directory_guard.retained_clone()?,
            staged_directory_guard: staged_directory_guard.retained_clone()?,
            retired_directory_guard: retired_directory_guard.retained_clone()?,
            test_controller,
        })
    }

    /// Configured target database file path retained by this handle.
    #[must_use]
    pub fn database_file(&self) -> &Path {
        &self.database_file
    }

    /// Verifies that every retained directory handle still matches its
    /// configured path identity.
    pub fn verify_path_ownership(&self) -> Result<(), StorageError> {
        self.database_parent_guard.verify()?;
        self.backup_root_guard.verify()?;
        self.maintenance_directory_guard.verify()?;
        self.staged_directory_guard.verify()?;
        self.retired_directory_guard.verify()
    }

    fn named_backup_directory(&self, backup_name: &BackupNameV1) -> PathBuf {
        self.backup_root.join(backup_name.as_str())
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

    /// Creates one immutable named snapshot backup online over a live
    /// [`crate::RedbSharedPorts`] without holding the maintenance slot
    /// (`ADR-0336`, `ADR-0389` decision 7).
    pub fn create_online_named_backup(
        &self,
        shared_ports: &crate::RedbSharedPorts,
        receipt: &OfflineMaintenanceReceiptV1,
        build: &BackupBuildMetadataV1,
    ) -> Result<(OfflineBackupManifestV1, OfflineBackupManifestIdentityV1), StorageError> {
        self.verify_path_ownership()?;
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::CreateBackup
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
        {
            return Err(invariant());
        }
        let backup_directory = self.named_backup_directory(receipt.backup_name());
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

    /// Materializes a receipt-stamped ordinary restore stage without holding
    /// the maintenance slot (`ADR-0389` decision 7).
    #[doc(hidden)]
    pub fn stage_restore_for_receipt_stamp(
        &self,
        receipt: &OfflineMaintenanceReceiptV1,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        if receipt.operation_kind() != OfflineMaintenanceOperationKind::RestoreBackup
            || receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline
        {
            return Err(invariant());
        }
        let stage = RedbStagedRestore::materialize_owned_stamp(
            receipt.operation_id(),
            receipt.backup_name().clone(),
            self.named_backup_directory(receipt.backup_name()),
            self.staged_directory
                .join(receipt.operation_id().to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Opens an archive restore repository against an admitted `Offline` V3
    /// receipt's named backup without holding the maintenance slot (`ADR-0389`
    /// decision 7).
    pub fn open_archive_restore_repository(
        &self,
        receipt: &OfflineMaintenanceReceiptV3,
        archive: &Path,
        encryption: ArchiveEncryptionPostureV1,
    ) -> Result<crate::RedbArchiveRepository, StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline {
            return Err(invariant());
        }
        let backup = crate::RedbVerifiedArchiveBackup::open(
            &self.named_backup_directory(receipt.backup_name()),
        )?;
        if receipt.selection().is_some_and(|selection| {
            selection.backup().manifest_checksum().as_bytes() != backup.manifest_digest()
        }) {
            return Err(corrupt());
        }
        let repository = backup
            .open_existing_archive_fresh(archive, encryption)
            .map_err(|error| match error {
                riffdb_storage_api::ArchiveConsumerErrorV1::SinkUnavailable => {
                    storage_error(StorageErrorKind::Unavailable)
                }
                _ => corrupt(),
            })?;
        self.verify_path_ownership()?;
        Ok(repository)
    }

    /// Stages an admitted `Offline` archive restore candidate without holding
    /// the maintenance slot (`ADR-0389` decision 7).
    pub fn stage_archive_restore(
        &self,
        receipt: &OfflineMaintenanceReceiptV3,
        validation_inputs: StartupValidationInputs,
    ) -> Result<RedbStagedRestore, StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline {
            return Err(invariant());
        }
        let directory = self.named_backup_directory(receipt.backup_name());
        let (_, identity) = validate_immutable_backup(&directory)?;
        if receipt
            .selection()
            .is_some_and(|selection| selection.backup() != &identity)
        {
            return Err(corrupt());
        }
        let stage = RedbStagedRestore::materialize_owned_archive(
            receipt.operation_id(),
            receipt.backup_name().clone(),
            directory,
            self.staged_directory
                .join(receipt.operation_id().to_string()),
            self.database_file.clone(),
            validation_inputs,
            self.test_controller.clone(),
        )?;
        self.verify_path_ownership()?;
        Ok(stage)
    }

    /// Atomically moves one checked named backup into its operation-private
    /// retire stage without holding the maintenance slot (`ADR-0389` decision 7).
    pub fn publish_backup_retirement(
        &self,
        receipt: &OfflineMaintenanceReceiptV2,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Offline {
            return Err(invariant());
        }
        let named = self.named_backup_directory(receipt.backup_name());
        let stage = self
            .retired_directory
            .join(receipt.operation_id().to_string());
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

    /// Removes only the closed immutable inventory from a published retire
    /// stage without holding the maintenance slot (`ADR-0389` decision 7).
    pub fn delete_published_backup_retirement(
        &self,
        receipt: &OfflineMaintenanceReceiptV2,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != OfflineMaintenanceReceiptPhaseV1::Validating {
            return Err(invariant());
        }
        let stage = self
            .retired_directory
            .join(receipt.operation_id().to_string());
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
        super::validate_retired_stage_inventory(&stage, true)?;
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
}
