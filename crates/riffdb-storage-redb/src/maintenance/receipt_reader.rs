//! Lock-free, read-only access to published maintenance receipts and
//! migration artifacts (ADR-0389 decisions 1, 4 and 5).
//!
//! Every receipt is published by writing a temporary file, syncing it and
//! renaming it into place, and migration artifacts never change once their
//! receipt exists. So one `openat` of a receipt yields either the receipt
//! before a rename or the one after it, and reading that one open file whole
//! returns a whole published receipt. The reader takes no lock, mutates
//! nothing (it never removes an unpublished temporary), and works whether the
//! owner is installed, loaned out or busy.
//!
//! It checks path custody: each retained directory must still be the
//! directory its configured path names, before and after every read. It does
//! not apply the owner's promotion-reconciliation gate, which guards acting on
//! receipts, not reporting them.

use std::sync::{Arc, OnceLock};

use riffdb_storage_api::{ContractMigrationArtifactFileV1, OnlineContractMigrationReceiptV1};

use super::online_migration_store::{
    MAX_ONLINE_MIGRATION_RECEIPT_BYTES, ONLINE_MIGRATION_RECEIPT_FILE_NAME,
    ONLINE_MIGRATIONS_DIRECTORY_NAME,
};
use super::*;

/// One published contract migration receipt, offline or online.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MaintenanceMigrationReceiptV1 {
    /// A receipt of an offline check or apply.
    Offline(ContractMigrationReceiptV1),
    /// A receipt of an online catch-up apply (`ADR-0352`).
    Online(OnlineContractMigrationReceiptV1),
}

impl MaintenanceMigrationReceiptV1 {
    /// The operation the receipt belongs to.
    #[must_use]
    pub fn operation_id(&self) -> ContractMigrationOperationId {
        match self {
            Self::Offline(receipt) => receipt.operation_id(),
            Self::Online(receipt) => receipt.operation_id(),
        }
    }

    fn is_terminal(&self) -> bool {
        match self {
            Self::Offline(receipt) => receipt.current_phase().is_terminal(),
            Self::Online(receipt) => receipt.current_phase().is_terminal(),
        }
    }

    fn operation_artifacts(&self) -> riffdb_storage_api::ContractMigrationOperationArtifactsV1 {
        match self {
            Self::Offline(receipt) => receipt.operation_artifacts(),
            Self::Online(receipt) => receipt.operation_artifacts(),
        }
    }
}

/// The one published receipt of an offline maintenance operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OfflineMaintenanceReceiptReadV1 {
    /// A backup create or restore receipt.
    Maintenance(OfflineMaintenanceReceiptV1),
    /// A retire-only receipt.
    Retire(OfflineMaintenanceReceiptV2),
    /// A scrub-only receipt.
    Scrub(OfflineMaintenanceReceiptV4),
    /// An archive receipt.
    Archive(OfflineMaintenanceReceiptV3),
}

/// A published migration receipt and the migration bundle it names, both
/// checked against the receipt's recorded length and SHA-256.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaintenanceMigrationReadV1 {
    receipt: MaintenanceMigrationReceiptV1,
    migration_bundle: Vec<u8>,
}

impl MaintenanceMigrationReadV1 {
    /// The receipt as it was published when the read opened it.
    #[must_use]
    pub const fn receipt(&self) -> &MaintenanceMigrationReceiptV1 {
        &self.receipt
    }

    /// The canonical migration bundle the receipt names.
    #[must_use]
    pub fn migration_bundle(&self) -> &[u8] {
        &self.migration_bundle
    }

    /// Splits the read into its receipt and migration bundle.
    #[must_use]
    pub fn into_parts(self) -> (MaintenanceMigrationReceiptV1, Vec<u8>) {
        (self.receipt, self.migration_bundle)
    }
}

/// A freely cloneable, lock-free reader of one database's published
/// maintenance receipts, opened together with its [`RedbMaintenanceStorage`]
/// owner (ADR-0389 decision 1).
#[derive(Clone)]
pub struct MaintenanceReceiptReader {
    directories: Arc<ReaderDirectories>,
}

struct ReaderDirectories {
    backup_root: PinnedDirectory,
    maintenance: PinnedDirectory,
    receipts: PinnedDirectory,
    migrations: PinnedDirectory,
    // Created by the first online migration; retained once seen.
    online_migrations: OnceLock<PinnedDirectory>,
}

#[cfg(feature = "test-fixtures")]
thread_local! {
    static OFFLINE_RECEIPT_STEP_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(feature = "test-fixtures")]
thread_local! {
    static RECEIPT_SYNC_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce() -> bool>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs the hook installed for the next receipt directory sync on this thread,
/// once; `false` means that sync fails as an I/O failure would.
fn run_receipt_sync_hook() -> bool {
    #[cfg(feature = "test-fixtures")]
    if let Some(hook) = RECEIPT_SYNC_HOOK.with(|cell| cell.borrow_mut().take()) {
        return hook();
    }
    true
}

/// Runs the hook installed for the next offline receipt read on this thread,
/// once, after the V1 receipt was found absent.
fn run_offline_receipt_step_hook() {
    #[cfg(feature = "test-fixtures")]
    if let Some(hook) = OFFLINE_RECEIPT_STEP_HOOK.with(|cell| cell.borrow_mut().take()) {
        hook();
    }
}

impl std::fmt::Debug for MaintenanceReceiptReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MaintenanceReceiptReader([READ_ONLY_RECEIPTS])")
    }
}

impl MaintenanceReceiptReader {
    /// Runs `hook` once, inside the next offline maintenance receipt read on
    /// this thread, after it found no V1 receipt and before it looks for the
    /// other receipt kinds. Test evidence for a receipt created mid-read.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn on_next_offline_receipt_step_for_test(hook: impl FnOnce() + 'static) {
        OFFLINE_RECEIPT_STEP_HOOK.with(|cell| *cell.borrow_mut() = Some(Box::new(hook)));
    }

    /// Runs `hook` once, at the next [`Self::sync_published_receipts`] on this
    /// thread, before the directory sync; `false` makes that sync fail as an
    /// I/O failure would. Test evidence for answers that wait on the sync.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn on_next_receipt_sync_for_test(hook: impl FnOnce() -> bool + 'static) {
        RECEIPT_SYNC_HOOK.with(|cell| *cell.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn retain(
        backup_root: &PinnedDirectory,
        maintenance: &PinnedDirectory,
        receipts: &PinnedDirectory,
        migrations: &PinnedDirectory,
    ) -> Result<Self, StorageError> {
        let online_migrations = OnceLock::new();
        if let Some(online) =
            maintenance.child_directory(OsStr::new(ONLINE_MIGRATIONS_DIRECTORY_NAME))?
        {
            let _ = online_migrations.set(online);
        }
        Ok(Self {
            directories: Arc::new(ReaderDirectories {
                backup_root: backup_root.retained_clone()?,
                maintenance: maintenance.retained_clone()?,
                receipts: receipts.retained_clone()?,
                migrations: migrations.retained_clone()?,
                online_migrations,
            }),
        })
    }

    /// Reads the one published receipt of an offline maintenance operation:
    /// its V1 receipt, else its retire-only V2, scrub-only V4 or archive V3
    /// receipt, in that order, as the owner reads them.
    ///
    /// A V1 or V2 receipt that appears after an earlier step of this read saw
    /// it absent was published by a start racing the read, not corruption:
    /// the read starts over once and reports what is then published. A
    /// second pass that is still inconsistent is refused as corrupt
    /// (ADR-0389 decision 5).
    pub fn read_offline_maintenance_receipt(
        &self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<Option<OfflineMaintenanceReceiptReadV1>, StorageError> {
        self.checked(|reader| {
            for _ in 0..2 {
                if let Some(found) = reader.offline_receipt_pass(operation_id)? {
                    return Ok(found);
                }
            }
            Err(corrupt())
        })
    }

    /// Syncs the offline receipt directory, so every receipt a read has seen
    /// renamed into place is durable. A start answering a repeat from a
    /// published receipt calls it before it answers (ADR-0389 Amendment 2);
    /// status reads never do. It changes no directory entry and takes no lock.
    pub fn sync_published_receipts(&self) -> Result<(), StorageError> {
        self.checked(|reader| {
            if !run_receipt_sync_hook() {
                return Err(StorageError::new(StorageErrorKind::Unavailable, None));
            }
            reader.directories.receipts.sync()
        })
    }

    /// Syncs the directory of one published contract migration and the
    /// migration directory that names it, so the receipt and artifacts a read
    /// has seen renamed into place are durable. A start answering a repeat
    /// from them calls it before it answers (ADR-0389 Amendment 2); status
    /// reads never do. It changes no directory entry and takes no lock.
    pub fn sync_published_migration(
        &self,
        receipt: &MaintenanceMigrationReceiptV1,
    ) -> Result<(), StorageError> {
        self.checked(|reader| {
            let parent = match receipt {
                MaintenanceMigrationReceiptV1::Offline(_) => &reader.directories.migrations,
                MaintenanceMigrationReceiptV1::Online(_) => {
                    reader.online_migrations()?.ok_or_else(corrupt)?
                }
            };
            parent
                .child_directory(OsStr::new(&receipt.operation_id().to_string()))?
                .ok_or_else(corrupt)?
                .sync()?;
            parent.sync()
        })
    }

    /// One pass of [`Self::read_offline_maintenance_receipt`]; `None` means a
    /// receipt seen absent by an earlier step exists now.
    fn offline_receipt_pass(
        &self,
        operation_id: OfflineMaintenanceOperationId,
    ) -> Result<Option<Option<OfflineMaintenanceReceiptReadV1>>, StorageError> {
        use OfflineMaintenanceReceiptReadV1 as Found;
        let v1 = receipt_file_name(operation_id);
        let v2 = retire_receipt_file_name(operation_id);
        if let Some(bytes) = self.read_receipt_bytes(&v1)? {
            return Ok(Some(Some(Found::Maintenance(decode_receipt(&bytes)?))));
        }
        run_offline_receipt_step_hook();
        if let Some(bytes) = self.read_receipt_bytes(&v2)? {
            if self.receipt_exists(&v1)? {
                return Ok(None);
            }
            return Ok(Some(Some(Found::Retire(decode_retire_receipt(&bytes)?))));
        }
        if let Some(bytes) = self.read_receipt_bytes(&scrub_receipt_file_name(operation_id))? {
            return Ok(Some(Some(Found::Scrub(decode_scrub_receipt(&bytes)?))));
        }
        let archive = self.read_receipt_bytes(&archive_receipt_file_name(operation_id))?;
        if self.receipt_exists(&v1)? || self.receipt_exists(&v2)? {
            return Ok(None);
        }
        archive
            .map(|bytes| decode_archive_receipt(&bytes).map(Found::Archive))
            .transpose()
            .map(Some)
    }

    /// Reads the published receipt of one contract migration, offline first,
    /// without its artifacts.
    pub fn read_contract_migration_receipt(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<MaintenanceMigrationReceiptV1>, StorageError> {
        self.checked(|reader| reader.read_migration_receipt(operation_id))
    }

    /// Reads the published receipt of one contract migration together with
    /// the artifacts it names (ADR-0389 decision 5).
    ///
    /// If an artifact is missing beside the receipt, the receipt is read once
    /// more: a receipt that changed is reported in its new form (or as absent),
    /// and one that did not change is refused as corrupt.
    pub fn read_contract_migration(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<MaintenanceMigrationReadV1>, StorageError> {
        self.checked(|reader| reader.read_migration(operation_id))
    }

    /// The active online migration, else the active offline one, else the
    /// latest apply (or, failing that, any) migration, chosen exactly as the
    /// owner chooses it (`MIG-024`). Directories whose receipt was never
    /// published are an acceptance in flight and are skipped.
    pub fn latest_contract_migration_operation_id(
        &self,
    ) -> Result<Option<ContractMigrationOperationId>, StorageError> {
        self.checked(|reader| {
            let online = reader.published_migrations(true)?;
            if let Some(active) = online.iter().find(|receipt| !receipt.is_terminal()) {
                return Ok(Some(active.operation_id()));
            }
            let offline = reader.published_migrations(false)?;
            if let Some(active) = offline.iter().find(|receipt| !receipt.is_terminal()) {
                return Ok(Some(active.operation_id()));
            }
            let latest_online = online
                .last()
                .map(MaintenanceMigrationReceiptV1::operation_id);
            let latest_offline_apply = offline
                .iter()
                .filter(|receipt| {
                    matches!(
                        receipt,
                        MaintenanceMigrationReceiptV1::Offline(offline)
                            if offline.operation_kind()
                                == riffdb_storage_api::ContractMigrationOperationKindV1::Apply
                    )
                })
                .map(MaintenanceMigrationReceiptV1::operation_id)
                .max();
            let latest_any_offline = offline
                .last()
                .map(MaintenanceMigrationReceiptV1::operation_id);
            Ok(latest_online
                .into_iter()
                .chain(latest_offline_apply)
                .max()
                .or(latest_any_offline))
        })
    }

    fn checked<T>(
        &self,
        read: impl FnOnce(&Self) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        self.verify_custody()?;
        let value = read(self)?;
        self.verify_custody()?;
        Ok(value)
    }

    fn verify_custody(&self) -> Result<(), StorageError> {
        let directories = &self.directories;
        directories.backup_root.verify()?;
        directories.maintenance.verify()?;
        directories.receipts.verify()?;
        directories.migrations.verify()?;
        if let Some(online) = directories.online_migrations.get() {
            online.verify()?;
        }
        Ok(())
    }

    fn online_migrations(&self) -> Result<Option<&PinnedDirectory>, StorageError> {
        if let Some(online) = self.directories.online_migrations.get() {
            return Ok(Some(online));
        }
        let Some(online) = self
            .directories
            .maintenance
            .child_directory(OsStr::new(ONLINE_MIGRATIONS_DIRECTORY_NAME))?
        else {
            return Ok(None);
        };
        // A racing reader may have retained the same directory first; its
        // handle is then the one kept, and both name the same directory.
        let _ = self.directories.online_migrations.set(online);
        let online = self
            .directories
            .online_migrations
            .get()
            .ok_or_else(invariant)?;
        online.verify()?;
        Ok(Some(online))
    }

    fn receipt_exists(&self, name: &str) -> Result<bool, StorageError> {
        Ok(self
            .directories
            .receipts
            .open_regular_once(None, OsStr::new(name))?
            .is_some())
    }

    fn read_receipt_bytes(&self, name: &str) -> Result<Option<Vec<u8>>, StorageError> {
        self.directories
            .receipts
            .open_regular_once(None, OsStr::new(name))?
            .map(|file| read_open_file(&file, MAX_RECEIPT_BYTES as u64))
            .transpose()
    }

    fn read_migration_receipt(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<MaintenanceMigrationReceiptV1>, StorageError> {
        let directory = operation_id.to_string();
        if let Some(file) = self.directories.migrations.open_regular_once(
            Some(OsStr::new(&directory)),
            OsStr::new(MIGRATION_RECEIPT_FILE_NAME),
        )? {
            let receipt = decode_migration_receipt(&read_open_file(
                &file,
                MAX_MIGRATION_RECEIPT_BYTES as u64,
            )?)?;
            if receipt.operation_id() != operation_id {
                return Err(corrupt());
            }
            return Ok(Some(MaintenanceMigrationReceiptV1::Offline(receipt)));
        }
        let Some(online) = self.online_migrations()? else {
            return Ok(None);
        };
        let Some(file) = online.open_regular_once(
            Some(OsStr::new(&directory)),
            OsStr::new(ONLINE_MIGRATION_RECEIPT_FILE_NAME),
        )?
        else {
            return Ok(None);
        };
        #[cfg(feature = "test-fixtures")]
        super::online_migration_store::run_receipt_read_hook();
        let bytes = read_open_file(&file, MAX_ONLINE_MIGRATION_RECEIPT_BYTES)?;
        let receipt =
            OnlineContractMigrationReceiptV1::decode_canonical(&bytes).map_err(|_| corrupt())?;
        if receipt.operation_id() != operation_id {
            return Err(corrupt());
        }
        Ok(Some(MaintenanceMigrationReceiptV1::Online(receipt)))
    }

    fn read_migration(
        &self,
        operation_id: ContractMigrationOperationId,
    ) -> Result<Option<MaintenanceMigrationReadV1>, StorageError> {
        let Some(mut receipt) = self.read_migration_receipt(operation_id)? else {
            return Ok(None);
        };
        let mut reread = false;
        loop {
            if let Some(migration_bundle) = self.read_migration_artifacts(&receipt)? {
                return Ok(Some(MaintenanceMigrationReadV1 {
                    receipt,
                    migration_bundle,
                }));
            }
            if reread {
                return Err(corrupt());
            }
            reread = true;
            match self.read_migration_receipt(operation_id)? {
                None => return Ok(None),
                Some(current) if current != receipt => receipt = current,
                Some(_) => return Err(corrupt()),
            }
        }
    }

    /// The migration bundle, after both artifacts match the receipt; `None`
    /// when either artifact is missing.
    fn read_migration_artifacts(
        &self,
        receipt: &MaintenanceMigrationReceiptV1,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let directory = match receipt {
            MaintenanceMigrationReceiptV1::Offline(_) => &self.directories.migrations,
            MaintenanceMigrationReceiptV1::Online(_) => {
                self.online_migrations()?.ok_or_else(corrupt)?
            }
        };
        let operation = receipt.operation_id().to_string();
        let artifacts = receipt.operation_artifacts();
        let read = |name: &str, expected: ContractMigrationArtifactFileV1| {
            directory
                .open_regular_once(Some(OsStr::new(&operation)), OsStr::new(name))?
                .map(|file| {
                    let bytes = read_open_file(&file, expected.length())?;
                    if artifact_matches(expected, &bytes) {
                        Ok(bytes)
                    } else {
                        Err(corrupt())
                    }
                })
                .transpose()
        };
        if read(MIGRATION_CANDIDATE_FILE_NAME, artifacts.candidate())?.is_none() {
            return Ok(None);
        }
        read(MIGRATION_BUNDLE_FILE_NAME, artifacts.migration())
    }

    /// Every published receipt under the online (`true`) or offline
    /// migration directory, in operation order, with its artifacts checked.
    fn published_migrations(
        &self,
        online: bool,
    ) -> Result<Vec<MaintenanceMigrationReceiptV1>, StorageError> {
        let directory = if online {
            match self.online_migrations()? {
                Some(directory) => directory,
                None => return Ok(Vec::new()),
            }
        } else {
            &self.directories.migrations
        };
        let mut operations = Vec::new();
        // Offline migrations also hold one reservation file per operation.
        directory.visit_entries_bounded(
            MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1.saturating_mul(2),
            |name, is_directory| {
                let name = name.to_str().ok_or_else(corrupt)?;
                if !is_directory {
                    return if !online && parse_migration_backup_reservation_name(name).is_some() {
                        Ok(())
                    } else {
                        Err(corrupt())
                    };
                }
                operations.push(parse_contract_migration_operation_id(name).ok_or_else(corrupt)?);
                if operations.len() > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
                    return Err(limit_exceeded());
                }
                Ok(())
            },
        )?;
        let mut receipts = Vec::with_capacity(operations.len());
        for operation in operations {
            let Some(read) = self.read_migration(operation)? else {
                continue;
            };
            let receipt = read.receipt;
            if matches!(receipt, MaintenanceMigrationReceiptV1::Online(_)) != online {
                return Err(corrupt());
            }
            receipts.push(receipt);
        }
        receipts.sort_unstable_by_key(MaintenanceMigrationReceiptV1::operation_id);
        if receipts
            .windows(2)
            .any(|pair| pair[0].operation_id() == pair[1].operation_id())
            || receipts
                .iter()
                .filter(|receipt| !receipt.is_terminal())
                .count()
                > 1
        {
            return Err(invariant());
        }
        Ok(receipts)
    }
}

/// Reads one open file whole: its length is taken from the open handle and
/// must be nonzero, within `maximum`, and exactly the number of bytes read.
fn read_open_file(file: &File, maximum: u64) -> Result<Vec<u8>, StorageError> {
    let length = file.metadata().map_err(io_unavailable)?.len();
    if length > maximum {
        return Err(limit_exceeded());
    }
    if length == 0 {
        return Err(corrupt());
    }
    let mut bytes = Vec::with_capacity(usize::try_from(length).map_err(|_| limit_exceeded())?);
    Read::by_ref(&mut &*file)
        .take(length + 1)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if u64::try_from(bytes.len()).map_err(|_| corrupt())? != length {
        return Err(corrupt());
    }
    Ok(bytes)
}
