//! Protected custody for online catch-up contract migration receipts, online
//! MVCC snapshot backups, and chunk-paced sibling stages (`ADR-0352`, `MIG-007`,
//! `MIG-021`).

use super::*;
use riffdb_storage_api::{
    ChangelogHistoryStateV3, OnlineContractMigrationReceiptV1, OnlineMigrationPhaseV1,
};

pub(super) const ONLINE_MIGRATIONS_DIRECTORY_NAME: &str = "online_migrations";
pub(super) const ONLINE_MIGRATION_RECEIPT_FILE_NAME: &str = "online-receipt-v1";
const ONLINE_MIGRATION_RECEIPT_TEMP_FILE_NAME: &str = ".online-receipt-v1.tmp";
const ONLINE_MIGRATION_PROPOSAL_SIDECAR_FILE_NAME: &str = "online-proposal-v1";
pub(super) const MAX_ONLINE_MIGRATION_RECEIPT_BYTES: u64 = 16 * 1024;
/// Default bounded I/O chunk size when materializing an online migration stage.
pub const DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES: usize = 256 * 1024;

#[cfg(feature = "test-fixtures")]
thread_local! {
    static RECEIPT_READ_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs the hook installed for the next receipt read on this thread, once.
#[cfg(feature = "test-fixtures")]
pub(super) fn run_receipt_read_hook() {
    if let Some(hook) = RECEIPT_READ_HOOK.with(|cell| cell.borrow_mut().take()) {
        hook();
    }
}

impl RedbMaintenanceStorage {
    /// Runs `hook` once, inside the next online migration receipt read on this
    /// thread, after the reader has chosen the receipt it will return. Test
    /// evidence for a receipt replaced while it is read.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn on_next_online_receipt_read_for_test(hook: impl FnOnce() + 'static) {
        RECEIPT_READ_HOOK.with(|cell| *cell.borrow_mut() = Some(Box::new(hook)));
    }

    /// Durably accepts an online catch-up contract migration operation and its
    /// canonical candidate/migration bundle artifacts while enforcing `MIG-007`
    /// (at most one active migration or maintenance operation per database).
    pub fn accept_online_contract_migration(
        &self,
        receipt: &OnlineContractMigrationReceiptV1,
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if receipt.current_phase() != OnlineMigrationPhaseV1::Snapshotting
            || !artifact_matches(receipt.operation_artifacts().candidate(), candidate_bundle)
            || !artifact_matches(receipt.operation_artifacts().migration(), migration_bundle)
        {
            return Err(invariant());
        }
        let online_root = self.online_migrations_directory();
        create_checked_directory(&online_root)?;
        crate::backup::sync_parent(&online_root)?;
        let directory = self.online_migration_operation_directory(receipt.operation_id());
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
                    || self
                        .online_contract_migration_receipts()?
                        .iter()
                        .any(|r| !r.current_phase().is_terminal())
                {
                    return Err(invariant());
                }
                let encoded = receipt.encode_canonical().map_err(|_| invariant())?;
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
                    &directory.join(ONLINE_MIGRATION_RECEIPT_TEMP_FILE_NAME),
                    &directory.join(ONLINE_MIGRATION_RECEIPT_FILE_NAME),
                    &encoded,
                )?;
                crate::backup::sync_directory(&directory)?;
                crate::backup::sync_directory(&online_root)?;
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                let existing = read_online_migration_receipt_file(
                    &directory.join(ONLINE_MIGRATION_RECEIPT_FILE_NAME),
                )?;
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

    /// Reads one checksum-validated online contract migration receipt when present.
    pub fn read_online_contract_migration_receipt(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<OnlineContractMigrationReceiptV1>, StorageError> {
        let directory = self.online_migration_operation_directory(operation_id);
        let path = directory.join(ONLINE_MIGRATION_RECEIPT_FILE_NAME);
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                let receipt = read_online_migration_receipt_file(&path)?;
                if receipt.operation_id() != operation_id {
                    return Err(corrupt());
                }
                Ok(Some(receipt))
            }
            Ok(_) => Err(corrupt()),
        }
    }

    /// Atomically replaces one online contract migration receipt after verifying
    /// `expected` matches on-disk custody.
    pub fn replace_online_contract_migration_receipt(
        &self,
        replacement: &OnlineContractMigrationReceiptV1,
        expected: &OnlineContractMigrationReceiptV1,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        if !online_migration_receipt_extends(replacement, expected) {
            return Err(invariant());
        }
        let directory = self.online_migration_operation_directory(replacement.operation_id());
        let destination = directory.join(ONLINE_MIGRATION_RECEIPT_FILE_NAME);
        let current = read_online_migration_receipt_file(&destination)?;
        if &current != expected {
            return Err(invariant());
        }
        let encoded = replacement.encode_canonical().map_err(|_| invariant())?;
        let temporary = directory.join(ONLINE_MIGRATION_RECEIPT_TEMP_FILE_NAME);
        let mut temporary_file = TemporaryReceiptFile::create(&temporary)?;
        temporary_file.write_all(&encoded)?;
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

    /// Reads and verifies the canonical `(candidate_bundle, migration_bundle)`
    /// pair for an online contract migration operation.
    pub fn read_online_contract_migration_artifacts(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(Vec<u8>, Vec<u8>), StorageError> {
        let receipt = self
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        let directory = self.online_migration_operation_directory(operation_id);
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

    /// Lists every checksum-validated online contract migration receipt in
    /// canonical operation order, removing any unpublished `.online-receipt-v1.tmp`
    /// left by a crash before atomic rename.
    pub fn online_contract_migration_receipts(
        &self,
    ) -> Result<Vec<OnlineContractMigrationReceiptV1>, StorageError> {
        let online_root = self.online_migrations_directory();
        match fs::symlink_metadata(&online_root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {}
            Ok(_) => return Err(corrupt()),
        }
        let mut count = 0usize;
        let mut receipts = Vec::new();
        for entry in fs::read_dir(&online_root).map_err(io_unavailable)? {
            let entry = entry.map_err(io_unavailable)?;
            count = count.checked_add(1).ok_or_else(limit_exceeded)?;
            if count > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
                return Err(limit_exceeded());
            }
            if !entry.file_type().map_err(io_unavailable)?.is_dir() {
                return Err(corrupt());
            }
            let name = entry.file_name().into_string().map_err(|_| corrupt())?;
            let operation = parse_contract_migration_operation_id(&name).ok_or_else(corrupt)?;
            let temp = entry.path().join(ONLINE_MIGRATION_RECEIPT_TEMP_FILE_NAME);
            remove_regular_file_if_present(&temp)?;
            let receipt = read_online_migration_receipt_file(
                &entry.path().join(ONLINE_MIGRATION_RECEIPT_FILE_NAME),
            )?;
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
        receipts.sort_unstable_by_key(OnlineContractMigrationReceiptV1::operation_id);
        if receipts
            .windows(2)
            .any(|pair| pair[0].operation_id() == pair[1].operation_id())
            || receipts
                .iter()
                .filter(|r| !r.current_phase().is_terminal())
                .count()
                > 1
        {
            return Err(invariant());
        }
        Ok(receipts)
    }

    /// Returns the sole non-terminal online contract migration receipt on this
    /// database when one is active (`MIG-007`).
    pub fn active_online_contract_migration_receipt(
        &self,
    ) -> Result<Option<OnlineContractMigrationReceiptV1>, StorageError> {
        Ok(self
            .online_contract_migration_receipts()?
            .into_iter()
            .find(|receipt| !receipt.current_phase().is_terminal()))
    }

    /// Returns whether a non-terminal online contract migration is active on this database.
    pub fn has_active_online_contract_migration(&self) -> Result<bool, StorageError> {
        Ok(self.active_online_contract_migration_receipt()?.is_some())
    }

    /// Resolves the active online migration operation on this database, or the
    /// chronologically latest `Apply` (or any) contract migration receipt (`MIG-024`).
    pub fn latest_contract_migration_operation_id(
        &self,
    ) -> Result<Option<ContractMigrationOperationId>, StorageError> {
        let online = self.online_contract_migration_receipts()?;
        if let Some(active) = online.iter().find(|r| !r.current_phase().is_terminal()) {
            return Ok(Some(active.operation_id()));
        }
        let offline = self.validate_migration_inventory_mode(false)?;
        if let Some(active_offline) = offline.iter().find(|r| !r.current_phase().is_terminal()) {
            return Ok(Some(active_offline.operation_id()));
        }
        let latest_online = online
            .last()
            .map(OnlineContractMigrationReceiptV1::operation_id);
        let latest_offline_apply = offline
            .iter()
            .filter(|r| {
                r.operation_kind() == riffdb_storage_api::ContractMigrationOperationKindV1::Apply
            })
            .map(riffdb_storage_api::ContractMigrationReceiptV1::operation_id)
            .max();
        let latest_any_offline = offline
            .last()
            .map(riffdb_storage_api::ContractMigrationReceiptV1::operation_id);
        Ok(latest_online
            .into_iter()
            .chain(latest_offline_apply)
            .max()
            .or(latest_any_offline))
    }

    /// Creates or crash-resumes the online MVCC `pre-migration-<operation-id>`
    /// snapshot backup while pinning `ReplicationSourceHoldIdV1` at the exact
    /// snapshot `anchor_seq` (`MIG-010`, `MIG-021`) with `0ms` live writer drain.
    pub fn snapshot_online_contract_migration_backup(
        &self,
        shared_ports: &crate::RedbSharedPorts,
        operation_id: ContractMigrationOperationId,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<
        (
            BackupNameV1,
            OfflineBackupManifestV1,
            OfflineBackupManifestIdentityV1,
            ChangelogHistoryStateV3,
        ),
        StorageError,
    > {
        self.verify_path_ownership()?;
        let receipt = self
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if receipt.current_phase() != OnlineMigrationPhaseV1::Snapshotting {
            return Err(invariant());
        }
        let name =
            BackupNameV1::new(format!("pre-migration-{operation_id}")).map_err(|_| invariant())?;
        let directory = self.named_backup_directory(&name);
        cleanup_unfinished_backup_staging(&directory)?;
        let (manifest, identity, history, published_now) = match fs::symlink_metadata(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (manifest, history) = crate::backup::create_online_migration_snapshot_backup(
                    shared_ports.shared_redb(),
                    receipt.source_hold_id(),
                    &directory,
                    build,
                )?;
                let (validated, identity) =
                    crate::backup::validate_immutable_backup_metadata(&directory)?;
                if manifest != validated {
                    let _ = shared_ports
                        .release_online_migration_source_hold_v3(&receipt.source_hold_id());
                    return Err(corrupt());
                }
                (manifest, identity, history, true)
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                let (manifest, identity) = validate_immutable_backup(&directory)?;
                let history = crate::backup::read_backup_v3_history(&directory)?;
                shared_ports
                    .restore_online_migration_source_hold_v3(
                        receipt.source_hold_id(),
                        history.lineage(),
                        history.tail(),
                        manifest.last_commit_sequence(),
                    )
                    .map_err(|error| match error {
                        riffdb_storage_api::ChangelogCursorErrorV3::Storage(inner) => inner,
                        _ => storage_error(StorageErrorKind::HistoryPruned),
                    })?;
                (manifest, identity, history, false)
            }
            Ok(_) => return Err(corrupt()),
        };
        if identity.database_id() != receipt.database_id() {
            let _ = shared_ports.release_online_migration_source_hold_v3(&receipt.source_hold_id());
            return Err(corrupt());
        }
        if published_now {
            self.hit(RedbMaintenanceFailpoint::AfterNamedBackupPublication, true)?;
        }
        self.verify_path_ownership()?;
        Ok((name, manifest, identity, history))
    }

    /// Returns the `pre-migration-<operation-id>` backup the operation
    /// published, validated, when one exists (ADR-0388 decision 4).
    ///
    /// Publication is an atomic rename, so the directory is either absent or
    /// complete. A present one must pass immutable-backup validation, which
    /// checks every artifact against its manifest checksum, and must be this
    /// database's; anything else is refused as corrupt rather than adopted or
    /// deleted. Unfinished staging beside it is left for the snapshot path.
    pub fn published_online_migration_backup(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<(BackupNameV1, OfflineBackupManifestIdentityV1)>, StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        let name =
            BackupNameV1::new(format!("pre-migration-{operation_id}")).map_err(|_| invariant())?;
        let directory = self.named_backup_directory(&name);
        match fs::symlink_metadata(&directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {}
            Ok(_) => return Err(corrupt()),
        }
        let (_, identity) = validate_immutable_backup(&directory)?;
        if identity.database_id() != receipt.database_id() {
            return Err(corrupt());
        }
        self.verify_path_ownership()?;
        Ok(Some((name, identity)))
    }

    /// Materializes or crash-resumes the protected same-filesystem sibling
    /// `.stage` from `pre-migration-<operation-id>` using bounded `chunk_bytes`
    /// I/O pacing and invoking `on_chunk(bytes_copied, total_bytes)` after each
    /// written slice (`ADR-0352`, `MIG-021`).
    pub fn materialize_online_contract_migration_stage_paced<F>(
        &self,
        operation_id: ContractMigrationOperationId,
        chunk_bytes: usize,
        mut on_chunk: F,
    ) -> Result<(PathBuf, [u8; 32]), StorageError>
    where
        F: FnMut(u64, u64) -> Result<(), StorageError>,
    {
        self.verify_path_ownership()?;
        let receipt = self
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::Snapshotting
                | OnlineMigrationPhaseV1::Backfilling
                | OnlineMigrationPhaseV1::Paused
                | OnlineMigrationPhaseV1::CatchingUp
                | OnlineMigrationPhaseV1::CuttingOver
        ) {
            return Err(invariant());
        }
        let backup_name = receipt.backup_name().ok_or_else(corrupt)?;
        let expected_manifest = receipt.backup_manifest().ok_or_else(corrupt)?;
        let backup_directory = self.named_backup_directory(backup_name);
        let (manifest, identity, expected_db_checksum) =
            crate::backup::validate_immutable_backup_non_database_artifacts(&backup_directory)?;
        if &identity != expected_manifest {
            return Err(corrupt());
        }
        let source = backup_directory.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
        let source_format_marker =
            backup_directory.join(crate::backup::FORMAT_MARKER_ARTIFACT_FILE_NAME);
        let stage = self.contract_migration_stage_path(operation_id)?;
        let stage_copying = stage.with_extension("stage.copying");
        let stage_format_marker = crate::durable_format_marker_path(&stage);
        let bounded_chunk = chunk_bytes.clamp(4 * 1024, 4 * 1024 * 1024);
        let materialized_now = match fs::symlink_metadata(&stage) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                remove_regular_file_if_present(&stage_copying)?;
                crate::store::discard_replaced_derived_sidecar(&stage)?;
                copy_paced_verified_synced(
                    &source,
                    &stage_copying,
                    bounded_chunk,
                    expected_db_checksum.as_bytes(),
                    &mut on_chunk,
                )?;
                fs::rename(&stage_copying, &stage).map_err(io_unavailable)?;
                remove_regular_file_if_present(&stage_format_marker)?;
                // CVT-013: the stage, opened as a store, carries this
                // release's fence before its v2 marker.
                crate::format_preflight::ensure_current_fence(&stage)
                    .map_err(crate::store::format_preflight_storage_error)?;
                copy_new_synced(&source_format_marker, &stage_format_marker)?;
                self.database_parent_guard.sync()?;
                true
            }
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata)
                if metadata.file_type().is_file() && !metadata.file_type().is_symlink() =>
            {
                let (validated_manifest, validated_identity) =
                    validate_immutable_backup(&backup_directory)?;
                if validated_manifest != manifest || &validated_identity != expected_manifest {
                    return Err(corrupt());
                }
                remove_regular_file_if_present(&stage_copying)?;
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
        if crate::backup::backup_has_history_extents(&backup_directory, &manifest)? {
            let _history = crate::history_stub::HistoryResolver::register_backup(
                manifest.database_id(),
                &backup_directory,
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
        if materialized_now {
            self.hit(RedbMaintenanceFailpoint::AfterStagedMaterialization, false)?;
        }
        self.verify_path_ownership()?;
        Ok((stage, stage_identity))
    }

    /// Returns the protected sibling stage `.redb` path for `operation_id`.
    pub fn online_contract_migration_stage_path(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<PathBuf, StorageError> {
        self.contract_migration_stage_path(operation_id)
    }

    /// Returns the path of the operation's proposal sidecar (`RDBOMXV1`,
    /// `ADR-0380` decisions 6 and 7), beside its receipt.
    #[must_use]
    pub fn online_contract_migration_proposal_sidecar_path(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> PathBuf {
        self.online_migration_operation_directory(operation_id)
            .join(ONLINE_MIGRATION_PROPOSAL_SIDECAR_FILE_NAME)
    }

    /// Atomically publishes a closed, validated online contract migration stage
    /// during `CuttingOver` (`ADR-0352`, `MIG-022`).
    pub fn publish_online_contract_migration_stage(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let receipt = self
            .read_online_contract_migration_receipt(operation_id)?
            .ok_or_else(corrupt)?;
        // `Activating` publishes a stage holding the held `C` (`ADR-0380`
        // decision 10); `CuttingOver` is the final phase of ADR-0352.
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::CuttingOver | OnlineMigrationPhaseV1::Activating
        ) || receipt.stage_identity().is_none()
        {
            return Err(invariant());
        }
        let stage = self.contract_migration_stage_path(operation_id)?;
        let metadata = fs::symlink_metadata(&stage).map_err(io_unavailable)?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(corrupt());
        }
        if crate::format_preflight::preflight_staged_durable_format_path(&stage)
            != Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
        {
            return Err(corrupt());
        }
        self.hit(RedbMaintenanceFailpoint::BeforeTargetPublication, false)?;
        // Clean only stage-side temporary journal extents before swapping so
        // a crash prior to `fs::rename(&stage, &self.database_file)` leaves
        // the predecessor database, journal, and sealed extents intact
        // (F-130/F-131).
        remove_regular_file_if_present(&crate::journal::checkpoint_journal_path(&stage))?;
        remove_regular_file_if_present(&crate::journal::sealing_journal_path(&stage))?;
        remove_regular_file_if_present(&crate::journal::recycled_journal_path(&stage))?;
        remove_regular_file_if_present(&crate::journal::spare_journal_path(&stage))?;
        remove_regular_file_if_present(&crate::journal::preparing_spare_journal_path(&stage))?;
        crate::backup::remove_sealed_extents_beside(&stage)?;
        self.database_parent_guard.sync()?;
        // Atomic commit point: once `stage` replaces `self.database_file`,
        // recovery opens the successor database rather than the predecessor.
        fs::rename(&stage, &self.database_file).map_err(io_unavailable)?;
        self.database_parent_guard.sync()?;
        // Now that the successor database is durably in place, remove
        // predecessor journal extents (so the successor's generation-1 journal
        // can never collide with leftover sealed extents, F-130) and move the
        // stage's clean-close journal, derived sidecar, locator, and format
        // marker into place without unlinking the marker first (F-131/F-142).
        self.finalize_published_online_contract_migration_sidecars(&stage)?;
        self.hit(RedbMaintenanceFailpoint::AfterTargetPublication, true)?;
        self.database_parent_guard.sync()?;
        self.hit(RedbMaintenanceFailpoint::AfterTargetParentSync, true)?;
        self.verify_path_ownership()
    }

    /// Completes post-rename sidecar publication and predecessor journal/extent
    /// cleanup if a crash occurred in `CuttingOver` immediately after
    /// `fs::rename(&stage, &self.database_file)` and before all stage sidecars
    /// replaced the target sidecars (F-130/F-131).
    pub fn complete_interrupted_online_migration_cutover_if_needed(
        &self,
    ) -> Result<bool, StorageError> {
        self.verify_path_ownership()?;
        let Some(receipt) = self.active_online_contract_migration_receipt()? else {
            return Ok(false);
        };
        if !matches!(
            receipt.current_phase(),
            OnlineMigrationPhaseV1::CuttingOver | OnlineMigrationPhaseV1::Activating
        ) {
            return Ok(false);
        }
        let stage = self.contract_migration_stage_path(receipt.operation_id())?;
        if stage.try_exists().map_err(io_unavailable)? {
            // Atomic target rename did not happen before the crash; leave `v1`
            // and its sidecars untouched for fail-closed pre-publish recovery.
            return Ok(false);
        }
        let stage_format_marker = crate::durable_format_marker_path(&stage);
        let stage_journal = crate::journal::journal_path(&stage);
        let stage_derived = crate::store::derived_store_path(&stage);
        let has_pending_stage_sidecar = stage_format_marker.try_exists().map_err(io_unavailable)?
            || stage_journal.try_exists().map_err(io_unavailable)?
            || stage_derived.try_exists().map_err(io_unavailable)?;
        if !has_pending_stage_sidecar {
            return Ok(false);
        }
        if !self.database_file.try_exists().map_err(io_unavailable)? {
            return Err(corrupt());
        }
        self.finalize_published_online_contract_migration_sidecars(&stage)?;
        self.database_parent_guard.sync()?;
        self.verify_path_ownership()?;
        Ok(true)
    }

    fn finalize_published_online_contract_migration_sidecars(
        &self,
        stage: &Path,
    ) -> Result<(), StorageError> {
        let stage_format_marker = crate::durable_format_marker_path(stage);
        let target_format_marker = crate::durable_format_marker_path(&self.database_file);
        let stage_journal = crate::journal::journal_path(stage);
        let target_journal = crate::journal::journal_path(&self.database_file);
        let stage_derived = crate::store::derived_store_path(stage);
        let target_derived = crate::store::derived_store_path(&self.database_file);

        remove_regular_file_if_present(&crate::journal::checkpoint_journal_path(
            &self.database_file,
        ))?;
        remove_regular_file_if_present(&crate::journal::sealing_journal_path(&self.database_file))?;
        remove_regular_file_if_present(&crate::journal::recycled_journal_path(
            &self.database_file,
        ))?;
        remove_regular_file_if_present(&crate::journal::spare_journal_path(&self.database_file))?;
        remove_regular_file_if_present(&crate::journal::preparing_spare_journal_path(
            &self.database_file,
        ))?;
        crate::backup::remove_sealed_extents_beside(&self.database_file)?;
        if stage_journal.try_exists().map_err(io_unavailable)? {
            fs::rename(&stage_journal, &target_journal).map_err(io_unavailable)?;
        } else {
            remove_regular_file_if_present(&target_journal)?;
        }
        crate::store::discard_replaced_derived_sidecar(&self.database_file)?;
        if stage_derived.try_exists().map_err(io_unavailable)? {
            fs::rename(&stage_derived, &target_derived).map_err(io_unavailable)?;
        }
        // F-65: sync parent directory before renaming the format marker so a
        // crash cannot publish the new marker ahead of derived-sidecar replacement.
        self.database_parent_guard.sync()?;
        if stage_format_marker.try_exists().map_err(io_unavailable)? {
            // CVT-013: this release's fence precedes the published v2 marker.
            crate::format_preflight::ensure_current_fence(&self.database_file)
                .map_err(crate::store::format_preflight_storage_error)?;
            fs::rename(&stage_format_marker, &target_format_marker).map_err(io_unavailable)?;
        }
        self.hit(RedbMaintenanceFailpoint::AfterStageMarkerPublication, true)?;
        remove_regular_file_if_present(
            &crate::format_preflight::durable_format_fence_marker_path(stage),
        )?;
        self.database_parent_guard.sync()?;
        Ok(())
    }

    /// Deletes any sibling `.stage` and stage sidecars for a failed-closed or
    /// aborted online contract migration while keeping the live `v1` database
    /// completely untouched (`MIG-020`, `MIG-021`, `MIG-022`).
    pub fn discard_online_contract_migration_stage(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<(), StorageError> {
        self.verify_path_ownership()?;
        let stage = self.contract_migration_stage_path(operation_id)?;
        let stage_copying = stage.with_extension("stage.copying");
        remove_regular_file_if_present(&stage_copying)?;
        crate::store::discard_replaced_derived_sidecar(&stage)?;
        crate::backup::remove_sealed_extents_beside(&stage)?;
        for owned in crate::store::owned_store_files(&stage) {
            remove_regular_file_if_present(&owned)?;
        }
        self.database_parent_guard.sync()?;
        self.verify_path_ownership()
    }

    /// Discards all source-side online migration receipts, proposal sidecars,
    /// artifacts, and sibling source stages when a primary is deposed and
    /// re-attaches as a follower (`ADR-0380` decision 14).
    pub fn discard_all_online_contract_migration_state(&self) -> Result<(), StorageError> {
        let online_root = self.online_migrations_directory();
        match fs::symlink_metadata(&online_root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if metadata.file_type().is_dir() => {
                let mut ops = Vec::new();
                for (seen, entry) in fs::read_dir(&online_root)
                    .map_err(io_unavailable)?
                    .enumerate()
                {
                    if seen >= MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 + 16 {
                        return Err(limit_exceeded());
                    }
                    let entry = entry.map_err(io_unavailable)?;
                    if let Ok(name) = entry.file_name().into_string()
                        && let Some(op_id) = parse_contract_migration_operation_id(&name)
                    {
                        ops.push((op_id, entry.path()));
                    } else {
                        let path = entry.path();
                        if entry.file_type().map_err(io_unavailable)?.is_dir() {
                            fs::remove_dir_all(&path).map_err(io_unavailable)?;
                        } else {
                            remove_regular_file_if_present(&path)?;
                        }
                    }
                }
                for (op_id, dir_path) in ops {
                    let keep_terminal = matches!(
                        self.read_online_contract_migration_receipt(op_id),
                        Ok(Some(receipt))
                            if matches!(
                                receipt.current_phase(),
                                OnlineMigrationPhaseV1::Complete
                                    | OnlineMigrationPhaseV1::Aborted
                                    | OnlineMigrationPhaseV1::FailedClosed
                            )
                    );
                    let _ = self.discard_online_contract_migration_stage(op_id);
                    if !keep_terminal && dir_path.exists() {
                        fs::remove_dir_all(&dir_path).map_err(io_unavailable)?;
                    }
                }
                let _ = crate::backup::sync_directory(&online_root);
            }
            Ok(_) => return Err(corrupt()),
        }
        discard_deposed_primary_stage_files_beside(&self.database_file)?;
        self.database_parent_guard.sync()?;
        Ok(())
    }

    fn online_migrations_directory(&self) -> PathBuf {
        self.migrations_directory
            .with_file_name(ONLINE_MIGRATIONS_DIRECTORY_NAME)
    }

    fn online_migration_operation_directory(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> PathBuf {
        self.online_migrations_directory()
            .join(operation_id.to_string())
    }
}

fn read_online_migration_receipt_file(
    path: &Path,
) -> Result<OnlineContractMigrationReceiptV1, StorageError> {
    // The receipt is replaced by an atomic rename while readers observe it
    // without the receipt lock. Measure and read one opened file, so a reader
    // returns the whole receipt it opened, never a length taken from one file
    // checked against the bytes of its replacement.
    let file = open_receipt_no_follow(path)?;
    let metadata = file.metadata().map_err(io_unavailable)?;
    if !metadata.file_type().is_file()
        || metadata.len() == 0
        || metadata.len() > MAX_ONLINE_MIGRATION_RECEIPT_BYTES
    {
        return Err(corrupt());
    }
    #[cfg(feature = "test-fixtures")]
    run_receipt_read_hook();
    let mut bytes = Vec::new();
    Read::by_ref(&mut &file)
        .take(metadata.len() + 1)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if u64::try_from(bytes.len()).map_err(|_| corrupt())? != metadata.len() {
        return Err(corrupt());
    }
    OnlineContractMigrationReceiptV1::decode_canonical(&bytes).map_err(|_| corrupt())
}

/// Opens the receipt itself, refusing a symbolic link at its name.
#[cfg(unix)]
fn open_receipt_no_follow(path: &Path) -> Result<File, StorageError> {
    use std::os::unix::fs::OpenOptionsExt as _;
    match fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
        .open(path)
    {
        Ok(file) => Ok(file),
        Err(error) if error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) => {
            Err(corrupt())
        }
        Err(error) => Err(io_unavailable(error)),
    }
}

#[cfg(not(unix))]
fn open_receipt_no_follow(path: &Path) -> Result<File, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    File::open(path).map_err(io_unavailable)
}

fn online_migration_receipt_extends(
    replacement: &OnlineContractMigrationReceiptV1,
    expected: &OnlineContractMigrationReceiptV1,
) -> bool {
    !expected.current_phase().is_terminal()
        && replacement.database_id() == expected.database_id()
        && replacement.operation_id() == expected.operation_id()
        && replacement.input_hash() == expected.input_hash()
        && replacement.artifacts() == expected.artifacts()
        && replacement.operation_artifacts() == expected.operation_artifacts()
        && replacement.source_hold_id() == expected.source_hold_id()
        && replacement.admission() == expected.admission()
}

fn copy_paced_verified_synced<F>(
    source: &Path,
    destination: &Path,
    chunk_bytes: usize,
    expected_sha256: &[u8],
    on_chunk: &mut F,
) -> Result<(), StorageError>
where
    F: FnMut(u64, u64) -> Result<(), StorageError>,
{
    let metadata = fs::symlink_metadata(source).map_err(io_unavailable)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt());
    }
    let total_bytes = metadata.len();
    let mut reader = File::open(source).map_err(io_unavailable)?;
    let mut writer = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(io_unavailable)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; chunk_bytes];
    let mut copied = 0_u64;
    loop {
        let read_len = match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(len) => len,
            Err(error) => {
                drop(writer);
                let _ = fs::remove_file(destination);
                return Err(io_unavailable(error));
            }
        };
        let chunk = &buffer[..read_len];
        hasher.update(chunk);
        if let Err(error) = writer.write_all(chunk) {
            drop(writer);
            let _ = fs::remove_file(destination);
            return Err(io_unavailable(error));
        }
        copied = match copied.checked_add(u64::try_from(read_len).map_err(|_| limit_exceeded())?) {
            Some(total) => total,
            None => {
                drop(writer);
                let _ = fs::remove_file(destination);
                return Err(limit_exceeded());
            }
        };
        if let Err(error) = on_chunk(copied, total_bytes) {
            drop(writer);
            let _ = fs::remove_file(destination);
            return Err(error);
        }
    }
    if copied != total_bytes || hasher.finalize().as_slice() != expected_sha256 {
        drop(writer);
        let _ = fs::remove_file(destination);
        return Err(corrupt());
    }
    writer.sync_all().map_err(io_unavailable)
}

fn cleanup_unfinished_backup_staging(backup_directory: &Path) -> Result<(), StorageError> {
    let Some(parent) = backup_directory.parent() else {
        return Ok(());
    };
    let Some(base_name) = backup_directory.file_name().and_then(OsStr::to_str) else {
        return Ok(());
    };
    let prefix = format!(".{base_name}.backup-staging-");
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_unavailable(error)),
    };
    let mut cleaned = false;
    for entry in entries {
        let entry = entry.map_err(io_unavailable)?;
        if let Some(name) = entry.file_name().to_str()
            && name.starts_with(&prefix)
        {
            fs::remove_dir_all(entry.path()).map_err(io_unavailable)?;
            cleaned = true;
        }
    }
    if cleaned {
        crate::backup::sync_directory(parent)?;
    }
    Ok(())
}

/// Removes any sibling online-migration stage files (`<db>.<op>.stage*`) left
/// beside a deposed primary's database file (`ADR-0380` decision 14).
pub(crate) fn discard_deposed_primary_stage_files_beside(
    database_file: &Path,
) -> Result<(), StorageError> {
    const MAX_STAGE_SWEEP_ENTRIES: usize = 4_096;
    let Some(parent) = database_file.parent() else {
        return Ok(());
    };
    let Some(file_name) = database_file.file_name().and_then(OsStr::to_str) else {
        return Ok(());
    };
    let prefix = format!("{file_name}.");
    let dot_prefix = format!(".{file_name}.");
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_unavailable(error)),
    };
    let mut targets = Vec::new();
    for (seen, entry) in entries.enumerate() {
        if seen >= MAX_STAGE_SWEEP_ENTRIES {
            return Err(limit_exceeded());
        }
        let entry = entry.map_err(io_unavailable)?;
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let is_source_stage = (name.starts_with(&prefix) || name.starts_with(&dot_prefix))
            && (name.contains(".stage") || name.ends_with(".stage.copying"));
        if is_source_stage {
            targets.push(entry.path());
        }
    }
    for target in targets {
        remove_regular_file_if_present(&target)?;
    }
    Ok(())
}
