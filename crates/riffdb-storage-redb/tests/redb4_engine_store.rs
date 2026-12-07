#![forbid(unsafe_code)]
//! ADR-0419: a store the redb 4.4 engine wrote opens under redb 5.0 with
//! every authoritative row intact, takes a write, and reopens.
//!
//! `fixtures/storage/redb4-engine-stores-v1.bin` holds two stores that a main
//! build on the redb 4.4 fork (`fdb728c`) wrote through the real daemon: the
//! replication workload's populated primary after a clean stop, and the same
//! store after a restart killed with SIGKILL, which leaves the engine's
//! recovery flag set. Each file is kept as its non-zero 4 KiB blocks; the
//! dirty store is a block delta over the clean one. The expected digest and
//! row counts are what the redb 4.4 build read from the same bytes (the dirty
//! store after its own repairing open). Frozen; never edited.
// req: STO-001, STO-020, STO-021, REC-001

use std::fs;
use std::path::{Path, PathBuf};

use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_redb::RedbStore;
use riffdb_storage_redb::benchmark_support::{
    authoritative_table_inventory_v1, recovery_authority_snapshot_v1,
};

const BLOCK: usize = 4096;
const AUTHORITY: &str = "d510953ca88383ccf4113cfd59a51b7056ede7f30d27d34bb9adc549ff320b78";
const ROWS: &[(&str, u64)] = &[
    ("meta", 18),
    ("entities", 109),
    ("secondary_indexes", 189),
    ("index_epochs", 26),
    ("idempotency", 0),
    ("idempotency_pending", 0),
    ("commits", 108),
    ("provenance", 0),
    ("events", 0),
    ("event_routes", 0),
    ("outbox", 0),
    ("audit", 36),
    ("audit_by_request", 31),
];

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take(&mut self, count: usize) -> &[u8] {
        let (head, tail) = self.0.split_at(count);
        self.0 = tail;
        head
    }
    fn u8(&mut self) -> u8 {
        self.take(1)[0]
    }
    fn u16(&mut self) -> u16 {
        u16::from_le_bytes(self.take(2).try_into().unwrap())
    }
    fn u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take(4).try_into().unwrap())
    }
    fn u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take(8).try_into().unwrap())
    }
}

/// Expands both stores into `root/clean` and `root/dirty`.
fn expand(root: &Path) {
    let bytes = fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/storage/redb4-engine-stores-v1.bin"),
    )
    .unwrap();
    let mut reader = Reader(&bytes);
    assert_eq!(reader.take(10), b"RDB4STORE1");
    let mut clean: Vec<Vec<u8>> = Vec::new();
    for _ in 0..2 {
        let length = usize::from(reader.u8());
        let store = String::from_utf8(reader.take(length).to_vec()).unwrap();
        let directory = root.join(&store);
        fs::create_dir_all(directory.join("primary.redb.riffreplication")).unwrap();
        fs::write(
            directory.join("primary.redb.riffreplication/inventory.lock"),
            b"",
        )
        .unwrap();
        for index in 0..usize::from(reader.u16()) {
            let length = usize::from(reader.u16());
            let name = String::from_utf8(reader.take(length).to_vec()).unwrap();
            let size = usize::try_from(reader.u64()).unwrap();
            let mut data = if store == "dirty" {
                clean[index].clone()
            } else {
                Vec::new()
            };
            data.resize(size.div_ceil(BLOCK) * BLOCK, 0);
            for _ in 0..reader.u32() {
                let at = usize::try_from(reader.u32()).unwrap() * BLOCK;
                data[at..at + BLOCK].copy_from_slice(reader.take(BLOCK));
            }
            data.truncate(size);
            fs::write(directory.join(&name), &data).unwrap();
            if store == "clean" {
                clean.push(data);
            }
        }
    }
    assert!(reader.0.is_empty());
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn assert_every_row(database: &Path) {
    let snapshot = recovery_authority_snapshot_v1(database).unwrap();
    assert_eq!(hex(&snapshot.authority_digest()), AUTHORITY);
    let rows: Vec<(&str, u64)> = authoritative_table_inventory_v1(database)
        .unwrap()
        .iter()
        .map(|table| (table.name(), table.rows()))
        .collect();
    assert_eq!(rows, ROWS);
}

/// Opens the store through RiffDB's ordinary repairing open, closes it, and
/// checks every row.
fn open_and_close(database: &Path) {
    drop(RedbStore::open(database).unwrap());
    assert_every_row(database);
}

const PROBE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("adr0419_probe");

/// A redb 5 write into the file the redb 4.4 engine wrote, read back after a
/// reopen, then removed so the store holds only RiffDB's tables again.
fn write_reopen_and_remove(database: &Path) {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    {
        let engine = redb::Database::open(database).unwrap();
        let write = engine.begin_write().unwrap();
        write
            .open_table(PROBE)
            .unwrap()
            .insert(7, b"redb5".as_slice())
            .unwrap();
        write.commit().unwrap();
    }
    let engine = redb::Database::open(database).unwrap();
    let read = engine.begin_read().unwrap();
    let probe = read.open_table(PROBE).unwrap();
    assert_eq!(probe.get(7).unwrap().unwrap().value(), b"redb5");
    drop(probe);
    drop(read);
    let write = engine.begin_write().unwrap();
    assert!(write.delete_table(PROBE).unwrap());
    write.commit().unwrap();
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_store_written_by_the_redb_4_engine_opens_and_round_trips_under_redb_5() {
    let scratch = Scratch(
        riffdb_bench_root::test_data_root(
            "storage-redb-redb4-engine-store",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!("riffdb-redb4-engine-store-{}", std::process::id())),
    );
    let _ = fs::remove_dir_all(&scratch.0);
    expand(&scratch.0);

    // Clean: redb 5 reads every row read-only, before any write.
    let clean = scratch.0.join("clean/primary.redb");
    assert_every_row(&clean);
    // RiffDB's own open, an engine write and a reopen.
    open_and_close(&clean);
    write_reopen_and_remove(&clean);
    open_and_close(&clean);

    // Dirty: the redb 4.4 recovery flag is honoured, so a non-repairing
    // read-only open is refused, and RiffDB's repairing open recovers it.
    let dirty = scratch.0.join("dirty/primary.redb");
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&dirty),
        Err(redb::DatabaseError::RepairAborted)
    ));
    open_and_close(&dirty);
    write_reopen_and_remove(&dirty);
    open_and_close(&dirty);

    // STO-021: an unknown future redb commit-slot format version (4 > 3) causes
    // a controlled startup error and neither deletes nor modifies the store.
    let future_dir = scratch.0.join("future");
    fs::create_dir_all(future_dir.join("primary.redb.riffreplication")).unwrap();
    for name in [
        "primary.redb",
        "primary.redb.riffdb-format-v1",
        "primary.redb.riffdb-format-v2",
        "primary.redb.riffjournal",
        "primary.redb.riffreplication/inventory.lock",
    ] {
        fs::copy(scratch.0.join("clean").join(name), future_dir.join(name)).unwrap();
    }
    let future_db = future_dir.join("primary.redb");
    let mut future_bytes = fs::read(&future_db).unwrap();
    assert_eq!(future_bytes[64], 3);
    assert_eq!(future_bytes[192], 3);
    future_bytes[64] = 4;
    future_bytes[192] = 4;
    fs::write(&future_db, &future_bytes).unwrap();
    let refused = match RedbStore::open(&future_db) {
        Ok(_) => panic!("future redb format version 4 must be refused at startup"),
        Err(error) => error,
    };
    assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    assert_eq!(fs::read(&future_db).unwrap(), future_bytes);
}
