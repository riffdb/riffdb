//! Reads the `DatabaseId` a store records without changing a byte of it
//! (`ADR-0353`, WP-997).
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
use riffdb_types::DatabaseId;

/// Granularity of the in-memory overlay.
const OVERLAY_BLOCK_BYTES: u64 = 4096;
/// Upper bound on the bytes an in-memory repair may write. Repair rewrites
/// allocator state and a commit header, far below this for any supported
/// store; a store needing more is refused rather than read.
const OVERLAY_LIMIT_BYTES: u64 = 256 << 20;
/// Page cache for the probe's engine open; the probe reads a handful of pages.
const PROBE_CACHE_BYTES: usize = 16 << 20;

/// The `DatabaseId` the store at `database_path` records, or `None` when no
/// database file exists. It writes nothing: no record, marker, sibling, or
/// engine repair. Any state whose identity cannot be read is an error: the
/// caller cannot bind evidence to a store whose identity it cannot read.
pub fn probe_store_database_id(
    database_path: impl AsRef<Path>,
) -> Result<Option<DatabaseId>, StorageError> {
    let database_path = database_path.as_ref();
    match std::fs::symlink_metadata(database_path) {
        Ok(metadata) if metadata.file_type().is_file() => {}
        Ok(_) => return Err(crate::error::storage_error(StorageErrorKind::CorruptData)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(unavailable()),
    }
    if let Some(database_id) = crate::journal::probe_journal_database_id(database_path)? {
        return Ok(Some(database_id));
    }
    match redb::ReadOnlyDatabase::open(database_path) {
        Ok(database) => read_identity(&database).map(Some),
        Err(redb::DatabaseError::RepairAborted) => {
            let file = File::open(database_path).map_err(|_| unavailable())?;
            let database = redb::Builder::new()
                .set_cache_size(PROBE_CACHE_BYTES)
                .create_with_backend(ReadOnlyOverlay::new(file)?)
                .map_err(crate::error::database_error)?;
            read_identity(&database).map(Some)
        }
        Err(error) => Err(crate::error::database_error(error)),
    }
}

fn read_identity(database: &impl redb::ReadableDatabase) -> Result<DatabaseId, StorageError> {
    let transaction = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    crate::store::read_identity_from_read_transaction(&transaction)
}

fn unavailable() -> StorageError {
    crate::error::storage_error(StorageErrorKind::Unavailable)
}

/// A copy-on-write view of a file opened read-only: reads see the file under
/// every write made through the view, and writes stay in memory.
#[derive(Debug)]
struct ReadOnlyOverlay {
    file: File,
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
    fn new(file: File) -> Result<Self, StorageError> {
        let len = file.metadata().map_err(|_| unavailable())?.len();
        Ok(Self {
            file,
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
    fn len(&self) -> io::Result<u64> {
        Ok(self.lock()?.len)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let state = self.lock()?;
        let end = offset
            .checked_add(out.len() as u64)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if end > state.len {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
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

    fn set_len(&self, len: u64) -> io::Result<()> {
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

    fn sync_data(&self) -> io::Result<()> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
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
                if (state.blocks.len() as u64 + 1) * OVERLAY_BLOCK_BYTES > OVERLAY_LIMIT_BYTES {
                    return Err(io::Error::from(io::ErrorKind::OutOfMemory));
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

    struct Scratch(std::path::PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "riffdb-identity-probe-{name}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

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
        let scratch = Scratch::new("ordered");
        let database = scratch.0.join("probe.redb");
        assert_eq!(probe_store_database_id(&database).unwrap(), None);

        let stored = database_id(31);
        let mut store = crate::RedbStore::open(&database).expect("open store");
        store
            .initialize_legacy_fixture(stored)
            .expect("initialize store");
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

        let directory = scratch.0.join("directory.redb");
        std::fs::create_dir(&directory).unwrap();
        assert!(probe_store_database_id(&directory).is_err());
    }

    // An engine that was not closed cleanly is read without a byte of the file
    // changing, and the store's own open still finds it needing repair.
    // req: REP-011
    #[test]
    fn store_identity_probe_reads_an_unclean_engine_without_writing_it() {
        let scratch = Scratch::new("unclean");
        let clean = scratch.0.join("clean.redb");
        let stored = database_id(33);
        let mut store = crate::RedbStore::open(&clean).expect("open store");
        store
            .initialize_legacy_fixture(stored)
            .expect("initialize store");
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
        let unclean = scratch.0.join("unclean.redb");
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
        let scratch = Scratch::new("overlay");
        let path = scratch.0.join("file");
        let original: Vec<u8> = (0..10_000_u32).map(|value| value as u8).collect();
        std::fs::write(&path, &original).unwrap();
        let overlay = ReadOnlyOverlay::new(File::open(&path).unwrap()).unwrap();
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
