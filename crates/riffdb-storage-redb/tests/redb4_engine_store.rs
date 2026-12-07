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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use redb::{ReadableDatabase as _, ReadableTable as _, TableHandle as _};
use riffdb_storage_api::proto_codec::decode_record_registry_digest;
use riffdb_storage_api::{
    AuthoritativeNamespaceV1, StorageErrorKind, current_durable_format_fence_marker,
    current_durable_format_marker, current_record_registry_digest, decode_durable_format_marker,
    decode_durable_format_marker_v1, encode_durable_format_marker, encode_durable_format_marker_v1,
};
use riffdb_storage_redb::benchmark_support::{
    authoritative_table_inventory_v1, recovery_authority_snapshot_v1,
};
use riffdb_storage_redb::{
    RedbDurableFormatPreflightError, RedbStore, durable_format_fence_marker_path,
    durable_format_marker_path, preflight_durable_format_path,
};
use riffdb_types::SchemaHash;
use sha2::{Digest as _, Sha256};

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

const META_TABLE: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("meta");
const AUTHORITATIVE_BYTE_TABLES: [redb::TableDefinition<&[u8], &[u8]>; 39] = [
    redb::TableDefinition::new("contract_bundles"),
    redb::TableDefinition::new("catalog_active"),
    redb::TableDefinition::new("query_modules"),
    redb::TableDefinition::new("query_module_active"),
    redb::TableDefinition::new("entities"),
    redb::TableDefinition::new("entity_chain_heads"),
    redb::TableDefinition::new("secondary_indexes"),
    redb::TableDefinition::new("index_epochs"),
    redb::TableDefinition::new("idempotency"),
    redb::TableDefinition::new("idempotency_pending"),
    redb::TableDefinition::new("commits"),
    redb::TableDefinition::new("provenance"),
    redb::TableDefinition::new("events"),
    redb::TableDefinition::new("event_routes"),
    redb::TableDefinition::new("outbox"),
    redb::TableDefinition::new("outbox_status"),
    redb::TableDefinition::new("projection_state"),
    redb::TableDefinition::new("projection_frontier"),
    redb::TableDefinition::new("projection_applied"),
    redb::TableDefinition::new("capabilities"),
    redb::TableDefinition::new("capability_tokens"),
    redb::TableDefinition::new("audit"),
    redb::TableDefinition::new("audit_by_request"),
    redb::TableDefinition::new("contract_migration_journal"),
    redb::TableDefinition::new("contract_migrations"),
    redb::TableDefinition::new("contract_write_retirements"),
    redb::TableDefinition::new("retired_entities"),
    redb::TableDefinition::new("history_tombstones"),
    redb::TableDefinition::new("reactive_modules"),
    redb::TableDefinition::new("event_consumers"),
    redb::TableDefinition::new("event_consumer_deliveries"),
    redb::TableDefinition::new("application_installation_campaigns"),
    redb::TableDefinition::new("application_export_operations"),
    redb::TableDefinition::new("application_export_page_commitments"),
    redb::TableDefinition::new("vector_evidence"),
    redb::TableDefinition::new("vector_observations"),
    redb::TableDefinition::new("vector_evidence_index"),
    redb::TableDefinition::new("vector_projection_controls"),
    redb::TableDefinition::new("columnar_projection_controls"),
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

fn hash_component(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(bytes);
}

/// Computes the `riffdb-recovery-authority-snapshot-v1` digest directly over
/// `redb::ReadOnlyDatabase` so the permanent engine-layer compatibility check
/// continues to verify the frozen redb 4.4 B-tree rows even after future
/// releases advance RiffDB's outer format writer or record-registry digest.
fn engine_authority_digest_and_registry(database: &Path) -> (String, SchemaHash) {
    let engine = redb::ReadOnlyDatabase::open(database).unwrap();
    let transaction = engine.begin_read().unwrap();
    let mut hasher = Sha256::new();
    hash_component(&mut hasher, b"riffdb-recovery-authority-snapshot-v1");

    let meta = transaction.open_table(META_TABLE).unwrap();
    hash_component(&mut hasher, META_TABLE.name().as_bytes());
    let mut saw_clean_close = false;
    let mut stored_registry = None;
    for entry in meta.iter().unwrap() {
        let (key, value) = entry.unwrap();
        let key_str = key.value();
        if key_str == "record_registry/v2" {
            stored_registry = Some(
                *decode_record_registry_digest(value.value())
                    .unwrap()
                    .value(),
            );
        }
        if key_str == "clean_close_certificate/v1" {
            assert!(!value.value().is_empty());
            saw_clean_close = true;
            continue;
        }
        if key_str == "validated_prefix_checkpoint/v1" || key_str == "command_row_fold_watermark/v1"
        {
            continue;
        }
        let excluded = [
            AuthoritativeNamespaceV1::ChangelogHistoryState,
            AuthoritativeNamespaceV1::NextChangelogTransaction,
        ]
        .iter()
        .any(|namespace| namespace.metadata_key() == Some(key_str));
        if excluded {
            continue;
        }
        hash_component(&mut hasher, key_str.as_bytes());
        hash_component(&mut hasher, value.value());
    }
    drop(meta);
    assert!(saw_clean_close, "expected clean_close_certificate/v1 row");

    for definition in AUTHORITATIVE_BYTE_TABLES {
        hash_component(&mut hasher, definition.name().as_bytes());
        let table = transaction.open_table(definition).unwrap();
        for entry in table.iter().unwrap() {
            let (key, value) = entry.unwrap();
            hash_component(&mut hasher, key.value());
            hash_component(&mut hasher, value.value());
        }
    }

    let digest: [u8; 32] = hasher.finalize().into();
    (
        hex(&digest),
        stored_registry.expect("expected record_registry/v2 row"),
    )
}

fn assert_every_row(database: &Path) {
    let (digest, stored_registry) = engine_authority_digest_and_registry(database);
    assert_eq!(digest, AUTHORITY);
    if stored_registry == current_record_registry_digest() {
        let snapshot = recovery_authority_snapshot_v1(database).unwrap();
        assert_eq!(hex(&snapshot.authority_digest()), AUTHORITY);
    }
    let rows: Vec<(&str, u64)> = authoritative_table_inventory_v1(database)
        .unwrap()
        .iter()
        .map(|table| (table.name(), table.rows()))
        .collect();
    assert_eq!(rows, ROWS);
}

/// Opens `database` through `redb::Builder` with a repair callback matching
/// `OwnedEngineOpen::create`, closes it cleanly, and returns whether redb
/// observed and repaired a dirty recovery flag.
fn engine_open_and_close(
    database: &Path,
    refuse_repair: bool,
) -> Result<bool, redb::DatabaseError> {
    let repair_observed = Arc::new(AtomicBool::new(false));
    let observed_for_callback = Arc::clone(&repair_observed);
    let mut builder = redb::Builder::new();
    builder.set_repair_callback(move |session| {
        observed_for_callback.store(true, Ordering::Release);
        if refuse_repair {
            session.abort();
        }
    });
    let engine = builder.open(database)?;
    drop(engine);
    Ok(repair_observed.load(Ordering::Acquire))
}

fn refresh_outer_format_markers(database: &Path) {
    fs::write(
        durable_format_fence_marker_path(database),
        encode_durable_format_marker_v1(current_durable_format_fence_marker()),
    )
    .unwrap();
    fs::write(
        durable_format_marker_path(database),
        encode_durable_format_marker(current_durable_format_marker()),
    )
    .unwrap();
}

const PROBE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("adr0419_probe");

/// A redb 5 write into the file the redb 4.4 engine wrote, read back after a
/// reopen, then removed so the store holds only RiffDB's tables again.
fn write_reopen_and_remove(database: &Path) {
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

    // 1. Permanent redb 5.0 engine-layer proof over the unmodified frozen bytes.
    // Clean: redb 5 reads every row read-only before any write, opens without
    // repair, accepts a redb 5 write, and reopens with every row equal.
    let clean = scratch.0.join("clean/primary.redb");
    assert_every_row(&clean);
    assert!(!engine_open_and_close(&clean, false).unwrap());
    assert_every_row(&clean);
    write_reopen_and_remove(&clean);
    assert!(!engine_open_and_close(&clean, false).unwrap());
    assert_every_row(&clean);

    // Dirty: the redb 4.4 recovery flag is honoured (read-only and non-repairing
    // opens refuse with RepairAborted), a repairing redb 5 open repairs it with
    // every authoritative row intact, and a subsequent open requires no repair.
    let dirty = scratch.0.join("dirty/primary.redb");
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&dirty),
        Err(redb::DatabaseError::RepairAborted)
    ));
    assert!(matches!(
        engine_open_and_close(&dirty, true),
        Err(redb::DatabaseError::RepairAborted)
    ));
    assert!(engine_open_and_close(&dirty, false).unwrap());
    assert_every_row(&dirty);
    write_reopen_and_remove(&dirty);
    assert!(!engine_open_and_close(&dirty, false).unwrap());
    assert_every_row(&dirty);

    // 2. RiffDB RedbStore::open wrapper proof on a separate scratch copy so
    // future ADR-0399 writer/registry advances do not require editing the
    // frozen redb 4.4 fixture.
    let riffdb_root = scratch.0.join("riffdb_wrapper");
    expand(&riffdb_root);
    let clean_riffdb = riffdb_root.join("clean/primary.redb");
    let dirty_riffdb = riffdb_root.join("dirty/primary.redb");

    let frozen_fence = decode_durable_format_marker_v1(
        &fs::read(durable_format_fence_marker_path(&clean_riffdb)).unwrap(),
    )
    .unwrap();
    let frozen_marker =
        decode_durable_format_marker(&fs::read(durable_format_marker_path(&clean_riffdb)).unwrap())
            .unwrap();
    let (_, stored_registry) = engine_authority_digest_and_registry(&clean_riffdb);

    if frozen_marker != current_durable_format_marker()
        || frozen_fence != current_durable_format_fence_marker()
    {
        let before = fs::read(&clean_riffdb).unwrap();
        assert!(matches!(
            preflight_durable_format_path(&clean_riffdb),
            Err(RedbDurableFormatPreflightError::Unsupported(_))
        ));
        let refused = match RedbStore::open(&clean_riffdb) {
            Ok(_) => panic!("unrefreshed writer-6 markers must be refused after a format advance"),
            Err(error) => error,
        };
        assert_eq!(refused.kind(), StorageErrorKind::IncompatibleFormat);
        assert_eq!(fs::read(&clean_riffdb).unwrap(), before);
    }

    refresh_outer_format_markers(&clean_riffdb);
    refresh_outer_format_markers(&dirty_riffdb);
    if stored_registry == current_record_registry_digest() {
        drop(RedbStore::open(&clean_riffdb).unwrap());
        assert_every_row(&clean_riffdb);
        drop(RedbStore::open(&dirty_riffdb).unwrap());
        assert_every_row(&dirty_riffdb);
    } else {
        // Once a future package rotates WRITABLE_RECORD_SCHEMAS, refreshing outer
        // markers alone must still fail closed inside RedbStore::open on the
        // inner META["record_registry/v2"] mismatch (AFC-003).
        let refused = match RedbStore::open(&clean_riffdb) {
            Ok(_) => panic!("mismatched inner record_registry/v2 must fail closed"),
            Err(error) => error,
        };
        assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    }

    // 3. STO-021: an unknown future redb commit-slot format version (4 > 3) on
    // a current-format store causes a controlled startup error (CorruptData)
    // and neither deletes nor modifies the store.
    let future_dir = scratch.0.join("future");
    fs::create_dir_all(&future_dir).unwrap();
    let future_db = future_dir.join("primary.redb");
    drop(RedbStore::open(&future_db).unwrap());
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
