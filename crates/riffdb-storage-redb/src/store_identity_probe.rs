//! Reads the `DatabaseId` and the instance identity a store records without
//! changing a byte of it (`ADR-0353`, `ADR-0398`, WP-997).
//!
//! The instance identity is in the store's follower state record in its
//! engine (ADR-0398 decision 5); the database identity may also be in its
//! journal.
//!
//! A store's identity is in its live journal header, in its sealing extent
//! after a crash between retiring the active extent and creating its
//! successor, or, for a store with neither (a follower or promoted follower
//! store, or one left journal-free by a refused offline conversion), in its
//! engine. A cleanly closed engine is read through a read-only open. An engine
//! that was not closed cleanly cannot be read until it is repaired, so the
//! probe repairs it in memory: the engine opens over a copy-on-write view of
//! the file, opened read-only, whose writes land in a bounded in-memory
//! overlay and are discarded. The file on disk is never written; the store's
//! own open later performs and reports the real repair.

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::Path;
use std::sync::Mutex;

use riffdb_storage_api::{StorageError, StorageErrorKind};
use riffdb_types::{DatabaseId, StoreInstanceId};

/// Granularity of the in-memory overlay.
const OVERLAY_BLOCK_BYTES: u64 = 4096;
/// Upper bound on the bytes an in-memory repair may write. Repair rewrites
/// allocator state and a commit header, far below this for any supported
/// store; a store needing more is refused rather than read.
const OVERLAY_LIMIT_BYTES: u64 = 256 << 20;
/// Page cache for the probe's engine open; the probe reads a handful of pages.
const PROBE_CACHE_BYTES: usize = 16 << 20;

/// The identities one store records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProbedStoreIdentity {
    /// The database the store holds.
    pub database_id: DatabaseId,
    /// The store's instance identity, `None` when it records none.
    pub store_instance: Option<StoreInstanceId>,
}

/// The `DatabaseId` the store at `database_path` records, or `None` when no
/// database file exists. It writes nothing: no record, marker, sibling, or
/// engine repair. Any state whose identity cannot be read is an error: the
/// caller cannot bind evidence to a store whose identity it cannot read.
pub fn probe_store_database_id(
    database_path: impl AsRef<Path>,
) -> Result<Option<DatabaseId>, StorageError> {
    let database_path = database_path.as_ref();
    if !database_file_exists(database_path)? {
        return Ok(None);
    }
    if let Some(database_id) = crate::journal::probe_journal_database_id(database_path)? {
        return Ok(Some(database_id));
    }
    with_engine(
        database_path,
        crate::store::read_identity_from_read_transaction,
    )
    .map(Some)
}

/// The database and instance identities the store at `database_path` records,
/// or `None` when no database file exists. Like [`probe_store_database_id`] it
/// writes nothing. The instance identity is read from the engine even when the
/// journal names the database, since only the engine records it.
pub fn probe_store_identity(
    database_path: impl AsRef<Path>,
) -> Result<Option<ProbedStoreIdentity>, StorageError> {
    let database_path = database_path.as_ref();
    if !database_file_exists(database_path)? {
        return Ok(None);
    }
    let journaled = crate::journal::probe_journal_database_id(database_path)?;
    with_engine(database_path, |transaction| {
        let database_id = match journaled {
            Some(database_id) => database_id,
            None => crate::store::read_identity_from_read_transaction(transaction)?,
        };
        Ok(ProbedStoreIdentity {
            database_id,
            store_instance: crate::follower_lifecycle::store_instance(transaction)?,
        })
    })
    .map(Some)
}

/// Refuses, before the engine is opened for writing, a cleanly closed store
/// whose follower record does not decode, such as one an earlier build wrote
/// without the store's instance identity (ADR-0399 decision 11). Opening the
/// engine for writing rewrites its header even when nothing is committed, so
/// a refusal after it would change the store. It reads through a read-only
/// open and writes nothing. A store with no follower record yet is left to
/// its own validation, and a store that cannot be opened read-only, such as
/// one that was not closed cleanly, is left to the open that repairs it.
pub(crate) fn refuse_undecodable_follower_record(database_path: &Path) -> Result<(), StorageError> {
    let Ok(database) = redb::ReadOnlyDatabase::open(database_path) else {
        return Ok(());
    };
    read_in(&database, crate::follower_lifecycle::store_instance).map(|_| ())
}

fn database_file_exists(database_path: &Path) -> Result<bool, StorageError> {
    match std::fs::symlink_metadata(database_path) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(true),
        Ok(_) => Err(crate::error::storage_error(StorageErrorKind::CorruptData)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(unavailable()),
    }
}

/// Runs `read` in one read transaction of the engine, opened read-only, or
/// for an engine that was not closed cleanly, over an in-memory overlay.
fn with_engine<T>(
    database_path: &Path,
    read: impl FnOnce(&redb::ReadTransaction) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    match redb::ReadOnlyDatabase::open(database_path) {
        Ok(database) => read_in(&database, read),
        Err(redb::DatabaseError::RepairAborted) => {
            let file = File::open(database_path).map_err(|_| unavailable())?;
            let database = redb::Builder::new()
                .set_cache_size(PROBE_CACHE_BYTES)
                .create_with_backend(ReadOnlyOverlay::new(file, OVERLAY_LIMIT_BYTES)?)
                .map_err(crate::error::database_error)?;
            read_in(&database, read)
        }
        Err(error) => Err(crate::error::database_error(error)),
    }
}

/// Opens the engine at `path` over a copy-on-write view of the file, opened
/// read-only: redb's open, any repair, and every write transaction committed
/// through the returned handle land in an in-memory overlay of at most
/// `limit_bytes` and are discarded with it. A write past the limit fails the
/// transaction. The file on disk is never written. An open that outgrows the
/// limit is refused as `LimitExceeded`.
pub(crate) fn open_engine_view(
    path: &Path,
    cache_bytes: usize,
    limit_bytes: u64,
) -> Result<redb::Database, StorageError> {
    open_engine_view_bounded(path, cache_bytes, limit_bytes).map(|(database, _)| database)
}

/// [`open_engine_view`], also returning the view's bound, which says whether
/// a later write through the view outgrew it.
pub(crate) fn open_engine_view_bounded(
    path: &Path,
    cache_bytes: usize,
    limit_bytes: u64,
) -> Result<(redb::Database, ViewBound), StorageError> {
    let file = File::open(path).map_err(|_| unavailable())?;
    let overlay = ReadOnlyOverlay::new(file, limit_bytes)?;
    let bound = ViewBound(std::sync::Arc::clone(&overlay.exceeded));
    let database = redb::Builder::new()
        .set_cache_size(cache_bytes)
        .create_with_backend(overlay)
        .map_err(|error| bound.classify(crate::error::database_error(error)))?;
    Ok((database, bound))
}

/// Whether a copy-on-write view refused a write past its limit.
#[derive(Clone, Debug)]
pub(crate) struct ViewBound(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl ViewBound {
    /// `error`, or `LimitExceeded` when the view refused a write past its
    /// limit: the redb error that write surfaces as says only that I/O
    /// failed.
    pub(crate) fn classify(&self, error: StorageError) -> StorageError {
        if self.0.load(std::sync::atomic::Ordering::Acquire) {
            crate::error::storage_error(StorageErrorKind::LimitExceeded)
        } else {
            error
        }
    }
}

fn read_in<T>(
    database: &impl redb::ReadableDatabase,
    read: impl FnOnce(&redb::ReadTransaction) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    let transaction = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    read(&transaction)
}

fn unavailable() -> StorageError {
    crate::error::storage_error(StorageErrorKind::Unavailable)
}

/// A copy-on-write view of a file opened read-only: reads see the file under
/// every write made through the view, and writes stay in memory.
#[derive(Debug)]
struct ReadOnlyOverlay {
    file: File,
    /// Upper bound on the overlay's written bytes.
    limit_bytes: u64,
    /// Set once a write was refused for passing `limit_bytes`.
    exceeded: std::sync::Arc<std::sync::atomic::AtomicBool>,
    state: Mutex<OverlayState>,
}

#[derive(Debug)]
struct OverlayState {
    /// The view's length.
    len: u64,
    /// File bytes at or past this offset read as zero: the view was shortened
    /// below them.
    file_visible: u64,
    /// Written blocks by block index, each `OVERLAY_BLOCK_BYTES` long.
    blocks: BTreeMap<u64, Box<[u8]>>,
}

impl ReadOnlyOverlay {
    fn new(file: File, limit_bytes: u64) -> Result<Self, StorageError> {
        let len = file.metadata().map_err(|_| unavailable())?.len();
        Ok(Self {
            file,
            limit_bytes,
            exceeded: std::sync::Arc::default(),
            state: Mutex::new(OverlayState {
                len,
                file_visible: len,
                blocks: BTreeMap::new(),
            }),
        })
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, OverlayState>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other("store identity overlay poisoned"))
    }
}

impl OverlayState {
    /// Fills `out` with the view's bytes of block `index` from `start` within it.
    fn read_block(&self, file: &File, index: u64, start: u64, out: &mut [u8]) -> io::Result<()> {
        if let Some(block) = self.blocks.get(&index) {
            let start = usize::try_from(start).map_err(io::Error::other)?;
            out.copy_from_slice(&block[start..start + out.len()]);
            return Ok(());
        }
        let offset = index * OVERLAY_BLOCK_BYTES + start;
        let from_file = self
            .file_visible
            .saturating_sub(offset)
            .min(out.len() as u64);
        let from_file = usize::try_from(from_file).map_err(io::Error::other)?;
        let (head, tail) = out.split_at_mut(from_file);
        file.read_exact_at(head, offset)?;
        tail.fill(0);
        Ok(())
    }
}

/// Splits `[offset, offset + len)` into per-block `(index, start, length)`.
fn block_spans(offset: u64, len: usize) -> impl Iterator<Item = (u64, u64, usize)> {
    let end = offset + len as u64;
    let mut position = offset;
    std::iter::from_fn(move || {
        if position >= end {
            return None;
        }
        let index = position / OVERLAY_BLOCK_BYTES;
        let start = position % OVERLAY_BLOCK_BYTES;
        let length = (OVERLAY_BLOCK_BYTES - start).min(end - position);
        position += length;
        Some((index, start, length as usize))
    })
}

impl redb::StorageBackend for ReadOnlyOverlay {
    fn len(&self) -> core::result::Result<u64, redb::BackendError> {
        Ok(self.lock()?.len)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> core::result::Result<(), redb::BackendError> {
        let state = self.lock()?;
        let end = offset
            .checked_add(out.len() as u64)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if end > state.len {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        let mut written = 0;
        for (index, start, length) in block_spans(offset, out.len()) {
            state.read_block(
                &self.file,
                index,
                start,
                &mut out[written..written + length],
            )?;
            written += length;
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> core::result::Result<(), redb::BackendError> {
        let mut state = self.lock()?;
        if len < state.len {
            state.file_visible = state.file_visible.min(len);
            let first_dropped = len.div_ceil(OVERLAY_BLOCK_BYTES);
            state.blocks.split_off(&first_dropped);
            let tail = len % OVERLAY_BLOCK_BYTES;
            if let Some(block) = state.blocks.get_mut(&(len / OVERLAY_BLOCK_BYTES)) {
                let tail = usize::try_from(tail).map_err(io::Error::other)?;
                block[tail..].fill(0);
            }
        }
        state.len = len;
        Ok(())
    }

    fn sync_data(&self) -> core::result::Result<(), redb::BackendError> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> core::result::Result<(), redb::BackendError> {
        let mut state = self.lock()?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if end > state.len {
            state.len = end;
        }
        let mut consumed = 0;
        for (index, start, length) in block_spans(offset, data.len()) {
            if !state.blocks.contains_key(&index) {
                if (state.blocks.len() as u64 + 1) * OVERLAY_BLOCK_BYTES > self.limit_bytes {
                    self.exceeded
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(io::Error::from(io::ErrorKind::OutOfMemory).into());
                }
                let block_len = usize::try_from(OVERLAY_BLOCK_BYTES).map_err(io::Error::other)?;
                let mut block = vec![0; block_len].into_boxed_slice();
                state.read_block(&self.file, index, 0, &mut block)?;
                state.blocks.insert(index, block);
            }
            let start = usize::try_from(start).map_err(io::Error::other)?;
            if let Some(block) = state.blocks.get_mut(&index) {
                block[start..start + length].copy_from_slice(&data[consumed..consumed + length]);
            }
            consumed += length;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database_id(seed: u8) -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
            .expect("database ID")
    }

    fn remove_journals(database: &Path) {
        for journal in [
            crate::journal::journal_path(database),
            crate::journal::sealing_journal_path(database),
        ] {
            let _ = std::fs::remove_file(journal);
        }
    }

    // A probe reads the live journal, then the sealing extent, then a cleanly
    // closed engine, and refuses a non-file database path.
    // req: REP-011
    #[test]
    fn store_identity_probe_reads_journal_then_sealing_extent_then_clean_engine() {
        let scratch = crate::test_path::ScopedDirectory::new("identity-probe-ordered");
        let database = scratch.join("probe.redb");
        assert_eq!(probe_store_database_id(&database).unwrap(), None);

        let stored = database_id(31);
        let mut store = crate::RedbStore::open(&database).expect("open store");
        store.initialize_database(stored).expect("initialize store");
        drop(store);
        remove_journals(&database);
        assert_eq!(probe_store_database_id(&database).unwrap(), Some(stored));

        let journaled = database_id(32);
        crate::journal::write_test_journal_header(&database, journaled);
        assert_eq!(probe_store_database_id(&database).unwrap(), Some(journaled));

        std::fs::rename(
            crate::journal::journal_path(&database),
            crate::journal::sealing_journal_path(&database),
        )
        .unwrap();
        assert_eq!(probe_store_database_id(&database).unwrap(), Some(journaled));

        let directory = scratch.join("directory.redb");
        std::fs::create_dir(&directory).unwrap();
        assert!(probe_store_database_id(&directory).is_err());
    }

    // An engine that was not closed cleanly is read without a byte of the file
    // changing, and the store's own open still finds it needing repair.
    // req: REP-011
    #[test]
    fn store_identity_probe_reads_an_unclean_engine_without_writing_it() {
        let scratch = crate::test_path::ScopedDirectory::new("identity-probe-unclean");
        let clean = scratch.join("clean.redb");
        let stored = database_id(33);
        let mut store = crate::RedbStore::open(&clean).expect("open store");
        store.initialize_database(stored).expect("initialize store");
        drop(store);
        // An image of the engine taken while a writer holds it open and has
        // committed since opening is what a crash leaves behind.
        let database = redb::Database::open(&clean).expect("reopen engine");
        let table: redb::TableDefinition<'_, u64, u64> = redb::TableDefinition::new("probe-churn");
        let transaction = database.begin_write().expect("write");
        transaction
            .open_table(table)
            .expect("table")
            .insert(1, 1)
            .expect("insert");
        transaction.commit().expect("commit");
        let unclean = scratch.join("unclean.redb");
        std::fs::copy(&clean, &unclean).unwrap();
        drop(database);
        assert!(matches!(
            redb::ReadOnlyDatabase::open(&unclean),
            Err(redb::DatabaseError::RepairAborted)
        ));

        let before = std::fs::read(&unclean).unwrap();
        assert_eq!(probe_store_database_id(&unclean).unwrap(), Some(stored));
        assert_eq!(std::fs::read(&unclean).unwrap(), before);
        assert!(matches!(
            redb::ReadOnlyDatabase::open(&unclean),
            Err(redb::DatabaseError::RepairAborted)
        ));
    }

    #[test]
    fn overlay_reads_writes_and_shortens_without_touching_the_file() {
        let scratch = crate::test_path::ScopedDirectory::new("identity-probe-overlay");
        let path = scratch.join("file");
        let original: Vec<u8> = (0..10_000_u32).map(|value| value as u8).collect();
        std::fs::write(&path, &original).unwrap();
        let overlay =
            ReadOnlyOverlay::new(File::open(&path).unwrap(), OVERLAY_LIMIT_BYTES).unwrap();
        let backend: &dyn redb::StorageBackend = &overlay;

        backend.write(4090, &[0xAA; 12]).unwrap();
        let mut read = vec![0; 20];
        backend.read(4085, &mut read).unwrap();
        assert_eq!(&read[..5], &original[4085..4090]);
        assert_eq!(&read[5..17], &[0xAA; 12]);
        assert_eq!(&read[17..], &original[4102..4105]);

        backend.set_len(4095).unwrap();
        backend.set_len(12_000).unwrap();
        let mut grown = vec![0xFF; 12_000 - 4090];
        backend.read(4090, &mut grown).unwrap();
        assert_eq!(&grown[..5], &[0xAA; 5]);
        assert!(grown[5..].iter().all(|byte| *byte == 0));
        assert!(backend.read(11_999, &mut [0; 2]).is_err());

        assert_eq!(std::fs::read(&path).unwrap(), original);
    }
}
