//! Read-only inspection of a store before an owner decides whether to refuse.
use super::{File, Path, StorageError, io_unavailable};
use crate::error::{database_error, transaction_error};
use redb::ReadableDatabase as _;

/// An engine opened only to decide refusals. A cleanly closed file is opened
/// read-only, so an inspection that ends in a refusal writes no byte of it.
/// Only a file the engine reports as needing repair (`RepairAborted`: no saved
/// allocator state, as after any crash) is opened read-write. That repair
/// rebuilds allocator state only, keeps every committed row, and is what any
/// binary, including the previous one, performs on its first open.
pub(super) enum InspectionEngine {
    ReadOnly(redb::ReadOnlyDatabase),
    Repairing(redb::Database),
}

impl InspectionEngine {
    /// Opens the store at `path`, whose pinned handle is `file`. The read-only
    /// engine opens by path, so the caller verifies the pinned handle still
    /// names the store after this returns, and again before any write.
    pub(super) fn open(path: &Path, file: &File) -> Result<Self, StorageError> {
        match redb::ReadOnlyDatabase::open(path) {
            Ok(database) => Ok(Self::ReadOnly(database)),
            Err(redb::DatabaseError::RepairAborted) => redb::Database::builder()
                .create_file(file.try_clone().map_err(io_unavailable)?)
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
                    .create_file(file.try_clone().map_err(io_unavailable)?)
                    .map_err(database_error)
            }
        }
    }

    /// Whether the recovery journal beside `path` provably holds nothing the
    /// engine lacks: one active extent whose checkpoint and tail equal the
    /// engine's committed frontiers, with no frame after them and no checkpoint
    /// or spare extent. A journal replay of such a store materialises nothing.
    /// Any failure to prove it answers `false`, which keeps the replay.
    pub(super) fn journal_at_engine_frontier(&self, path: &Path) -> Result<bool, StorageError> {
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
    pub(super) fn validate_follower_open(&self, path: &Path) -> Result<(), StorageError> {
        let media = crate::media::RealJournalMedia;
        match self {
            Self::ReadOnly(database) => {
                crate::store::validate_follower_open(database, path, &media)
            }
            Self::Repairing(database) => {
                crate::store::validate_follower_open(database, path, &media)
            }
        }
    }
}
