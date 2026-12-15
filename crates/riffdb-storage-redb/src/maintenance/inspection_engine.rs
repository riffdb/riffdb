//! Read-only inspection of a store before an owner decides whether to refuse.
use super::{File, Path, StorageError, io_unavailable};
use crate::error::{database_error, transaction_error};
use redb::ReadableDatabase as _;

/// Directories whose entry `N` re-opens this process's descriptor `N`, in
/// order of preference.
const DESCRIPTOR_DIRECTORIES: &[&str] = &["/proc/self/fd", "/dev/fd"];

/// The descriptor path of `file` under the first directory that exists.
#[cfg(unix)]
fn descriptor_path(file: &File, directories: &[&str]) -> Result<std::path::PathBuf, StorageError> {
    use std::os::fd::AsRawFd as _;
    let descriptor = file.as_raw_fd().to_string();
    for directory in directories {
        let directory = Path::new(directory);
        match std::fs::metadata(directory) {
            Ok(metadata) if metadata.is_dir() => return Ok(directory.join(&descriptor)),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_unavailable(error)),
        }
    }
    Err(crate::error::storage_error(
        riffdb_storage_api::StorageErrorKind::Unavailable,
    ))
}

#[cfg(not(unix))]
fn descriptor_path(_: &File, _: &[&str]) -> Result<std::path::PathBuf, StorageError> {
    Err(crate::error::storage_error(
        riffdb_storage_api::StorageErrorKind::Unavailable,
    ))
}

/// An engine opened only to decide refusals. A cleanly closed file is opened
/// read-only, so an inspection of it that ends in a refusal writes no byte.
/// Only a file the engine reports as needing repair (`RepairAborted`: no saved
/// allocator state, as after any crash) is opened read-write. That repair
/// rebuilds allocator state only, keeps every committed row, and is what any
/// binary, including the previous one, performs on its first open.
pub(super) enum InspectionEngine {
    ReadOnly(redb::ReadOnlyDatabase),
    Repairing(redb::Database),
}

impl InspectionEngine {
    /// Opens the store through its pinned handle `file`, never by its name.
    /// redb's read-only constructor takes a path, so it is given the kernel
    /// descriptor path of `file`, which resolves to that exact inode even if
    /// the store's name has been replaced. Without a descriptor directory the
    /// open fails closed. The caller's re-check that the name still denotes
    /// the pinned file is defence in depth.
    pub(super) fn open(file: &File) -> Result<Self, StorageError> {
        Self::open_through(file, DESCRIPTOR_DIRECTORIES)
    }

    fn open_through(file: &File, directories: &[&str]) -> Result<Self, StorageError> {
        let descriptor = descriptor_path(file, directories)?;
        match redb::Database::builder().open_read_only(descriptor) {
            Ok(database) => Ok(Self::ReadOnly(database)),
            Err(redb::DatabaseError::RepairAborted) => redb::Database::builder()
                .create_with_backend(redb::backends::FileBackend::new(
                    file.try_clone().map_err(io_unavailable)?,
                ))
                .map(Self::Repairing)
                .map_err(database_error),
            Err(error) => Err(database_error(error)),
        }
    }

    pub(super) fn begin_read(&self) -> Result<redb::ReadTransaction, StorageError> {
        match self {
            Self::ReadOnly(database) => database.begin_read(),
            Self::Repairing(database) => database.begin_read(),
        }
        .map_err(transaction_error)
    }

    /// The writable engine for an owner that decided not to refuse. A repairing
    /// engine is already writable; a read-only one is closed first, then the
    /// pinned `file` is opened read-write. Nothing has been written before this.
    pub(super) fn into_writable(self, file: &File) -> Result<redb::Database, StorageError> {
        match self {
            Self::Repairing(database) => Ok(database),
            Self::ReadOnly(database) => {
                drop(database);
                redb::Database::builder()
                    .create_with_backend(redb::backends::FileBackend::new(
                        file.try_clone().map_err(io_unavailable)?,
                    ))
                    .map_err(database_error)
            }
        }
    }

    /// Whether the recovery journal beside `path` provably holds nothing the
    /// engine lacks: one active extent whose checkpoint and tail equal the
    /// engine's committed frontiers, with no frame after them and no checkpoint,
    /// spare or sealing extent. A journal replay of such a store materialises
    /// nothing. Any failure to prove it answers `false`, which keeps the replay.
    pub(super) fn journal_at_engine_frontier(&self, path: &Path) -> Result<bool, StorageError> {
        // A sealing extent left by an interrupted seal is finished by recovery.
        if crate::journal::sealing_journal_path(path).exists() {
            return Ok(false);
        }
        let read = self.begin_read()?;
        // The commit tail of a Standard store may be a history stub whose
        // segment lives in a sealed journal extent beside the store.
        let _extent_resolver = crate::history_stub::HistoryResolver::register_beside(path, &read);
        let frontiers = crate::store::read_identity_from_read_transaction(&read).and_then(|id| {
            Ok((
                id,
                crate::store::read_commit_tail(&read)?,
                crate::store::read_administration_tail(&read)?,
            ))
        });
        let Ok((database_id, application, administration)) = frontiers else {
            return Ok(false);
        };
        Ok(crate::journal::verify_clean_close_header_digest_with_media(
            &crate::media::RealJournalMedia,
            path,
            database_id,
            application,
            administration,
        )
        .is_ok())
    }

    /// The follower open invariants, checked without a writable engine.
    pub(super) fn validate_follower_open(
        &self,
        path: &Path,
        commit_profile: crate::RedbCommitProfile,
    ) -> Result<(), StorageError> {
        let media = crate::media::RealJournalMedia;
        match self {
            Self::ReadOnly(database) => {
                crate::store::validate_follower_open(database, path, &media, commit_profile)
            }
            Self::Repairing(database) => {
                crate::store::validate_follower_open(database, path, &media, commit_profile)
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use redb::ReadableTable as _;

    const WHICH: redb::TableDefinition<&str, u64> = redb::TableDefinition::new("which");

    fn store(path: &Path, value: u64) {
        let database = redb::Database::create(path).unwrap();
        let transaction = database.begin_write().unwrap();
        transaction
            .open_table(WHICH)
            .unwrap()
            .insert("store", value)
            .unwrap();
        transaction.commit().unwrap();
    }

    fn which(read: &redb::ReadTransaction) -> u64 {
        let table = read.open_table(WHICH).unwrap();
        table.get("store").unwrap().unwrap().value()
    }

    // A store's name replaced after the owner pinned it cannot redirect the
    // inspection: the engine reads the pinned file, read-only.
    #[test]
    fn inspection_reads_the_pinned_file_after_its_name_is_replaced() {
        let directory = tempfile::tempdir().unwrap();
        let name = directory.path().join("store.redb");
        let substitute = directory.path().join("substitute.redb");
        store(&name, 1);
        store(&substitute, 2);
        let pinned = File::options().read(true).write(true).open(&name).unwrap();
        let pinned_bytes = std::fs::read(&name).unwrap();
        std::fs::rename(&substitute, &name).unwrap();

        let engine = InspectionEngine::open(&pinned).unwrap();
        assert!(matches!(engine, InspectionEngine::ReadOnly(_)));
        assert_eq!(
            which(&engine.begin_read().unwrap()),
            1,
            "inspection must read the pinned file"
        );
        drop(engine);
        let by_name = redb::ReadOnlyDatabase::open(&name).unwrap();
        assert_eq!(
            which(&by_name.begin_read().unwrap()),
            2,
            "the name now denotes the substitute"
        );
        let mut reread = Vec::new();
        std::io::Read::read_to_end(&mut &pinned, &mut reread).unwrap();
        assert_eq!(
            reread, pinned_bytes,
            "a read-only inspection writes nothing"
        );
    }

    // Without a descriptor directory there is no way to open the pinned
    // handle read-only; inspection refuses rather than fall back to the name.
    #[test]
    fn inspection_fails_closed_without_a_descriptor_directory() {
        let directory = tempfile::tempdir().unwrap();
        let name = directory.path().join("store.redb");
        store(&name, 1);
        let pinned = File::options().read(true).write(true).open(&name).unwrap();
        let missing = directory.path().join("no-descriptor-directory");
        let refused = InspectionEngine::open_through(&pinned, &[missing.to_str().unwrap()]);
        assert!(matches!(
            refused,
            Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
        ));
    }
}
