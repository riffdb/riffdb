//! CVT-004 at the storage boundary: a store with committed application
//! commands and a pruned retention watermark backs up, restores into a new
//! incarnation whose anchor carries the restore inheritance fact (ADR-0326
//! decision 14, ADR-0384 decision 5) and rebinds the watermark, reopens
//! through full startup validation, and restores again across a second
//! incarnation. A process cut at each restore edge leaves the predecessor or
//! the successor, never a mixture, and the retried stamp is idempotent. The
//! catalog V3 leg runs this over catalog V3 stores; a default build checks the
//! same edges over catalog V2.
// req: CVT-004, REC-001, STO-012

use super::*;
use riffdb_storage_api::proto_codec::{
    decode_changelog_history_state_v3, decode_replication_primary_admission_v2,
    decode_source_inheritance_admitted_v1,
};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV2, AuthoritativeNamespaceV3,
    AuthoritativeStateCatalogV3, AuthoritativeTransactionV3, BackupBuildMetadataV1,
    ChangelogAttributionV3, ChangelogHistoryStateV3, OfflineBackupPersistencePort,
    OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort, OfflineRestoreResultV1,
    ReplicationPrimaryAdmissionV1, SourceInheritanceCauseV1,
};
use riffdb_storage_redb::{
    RedbOfflineBackup, RedbOfflineRestore, read_history_incarnation, stamp_history_incarnation,
    stamp_pre_fence_history_incarnation,
};
use riffdb_types::ProjectionSourceWorkingBudgetV1;
use std::collections::BTreeMap;

const CHILD_DATABASE: &str = "RIFFDB_CVT004_RESTORE_DATABASE";
const CHILD_INCARNATION: &str = "RIFFDB_CVT004_RESTORE_INCARNATION";
const CHILD_TEST: &str = "catalog_v3_restore::restore_edge_child";
const CRASH_EDGE: &str = "RIFFDB_WP772_RESTORE_CRASH";
const CRASH_EXIT: i32 = 93;
/// Every edge of one offline restore stamp, in order. Only `committed` follows
/// the durable commit.
const RESTORE_EDGES: [&str; 5] = [
    "preflight",
    "incarnation",
    "local-reset",
    "anchor",
    "committed",
];

fn expected_catalog() -> [u8; 32] {
    AuthoritativeStateCatalogV3.digest()
}

/// Opens through the complete startup validation, the cold-origin proof
/// included, and closes gracefully so the file can be backed up offline.
fn validate_and_close(path: &Path) {
    let ports = open_operational(RedbStore::open(path).expect("open store"));
    let _closed = ports.complete_graceful_close();
}

/// Two committed application commands, outbox delivery and a retention prune,
/// so the restored predecessor carries a nonzero retention watermark.
fn committed_pruned_origin(path: &Path) {
    let _ = prepare_two_command_database(path);
    retention_deliver_outbox_status_raw(path, 1);
    retention_deliver_outbox_status_raw(path, 2);
    let maintenance = riffdb_storage_redb::RedbOfflineRetention::bind(path);
    maintenance
        .add_hold("cvt-004", 5, "restore fixture")
        .expect("hold");
    assert_eq!(
        maintenance.prune_to(1).expect("prune").watermark_sequence,
        1
    );
    validate_and_close(path);
}

fn backup_and_restore(source: &Path, root: &Path, generation: &str) -> PathBuf {
    let backup = root.join(format!("{generation}.backup"));
    let build = BackupBuildMetadataV1::new(
        env!("CARGO_PKG_VERSION"),
        "0123456789abcdef",
        "rustc",
        1,
        vec!["cvt-004".to_owned()],
    )
    .expect("build metadata");
    RedbOfflineBackup::bind(source, &backup)
        .create_offline_backup(&build)
        .expect("offline backup");
    let target = root.join(format!("{generation}.restored"));
    std::fs::create_dir(&target).expect("restore directory");
    let restored = RedbOfflineRestore::bind(&backup, &target)
        .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
        .expect("offline restore");
    assert!(matches!(restored, OfflineRestoreResultV1::Restored { .. }));
    target.join("database.redb")
}

/// Every table's rows, so a cut is compared with the exact predecessor bytes.
fn image(path: &Path) -> BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> {
    let database = redb::ReadOnlyDatabase::open(path).expect("read-only database");
    let read = database.begin_read().expect("read transaction");
    let mut image = BTreeMap::new();
    for handle in read.list_tables().expect("tables") {
        let name = handle.name().to_owned();
        let rows = if name == "meta" {
            let table = read
                .open_table(TableDefinition::<&str, &[u8]>::new(&name))
                .expect("meta table");
            table
                .iter()
                .expect("meta rows")
                .map(|row| {
                    let (key, value) = row.expect("meta row");
                    (key.value().as_bytes().to_vec(), value.value().to_vec())
                })
                .collect()
        } else {
            let Ok(table) = read.open_table(TableDefinition::<&[u8], &[u8]>::new(&name)) else {
                continue;
            };
            table
                .iter()
                .expect("rows")
                .map(|row| {
                    let (key, value) = row.expect("row");
                    (key.value().to_vec(), value.value().to_vec())
                })
                .collect()
        };
        image.insert(name, rows);
    }
    image
}

fn meta_value(path: &Path, key: &str) -> Option<Vec<u8>> {
    let database = redb::ReadOnlyDatabase::open(path).expect("read-only database");
    let read = database.begin_read().expect("read transaction");
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .expect("meta table");
    meta.get(key)
        .expect("meta root")
        .map(|value| value.value().to_vec())
}

fn history(path: &Path) -> (ChangelogHistoryStateV3, Vec<AuthoritativeTransactionV3>) {
    let root = meta_value(
        path,
        N::ChangelogHistoryState
            .metadata_key()
            .expect("history key"),
    )
    .expect("history root present");
    let state = *decode_changelog_history_state_v3(&root)
        .expect("history state")
        .value();
    let database = redb::ReadOnlyDatabase::open(path).expect("read-only database");
    let read = database.begin_read().expect("read transaction");
    let rows = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new(
            N::ChangelogHistory.table(),
        ))
        .expect("history table");
    assert!(rows.len().expect("history length") <= 64);
    let receipts = rows
        .iter()
        .expect("history rows")
        .map(|row| {
            AuthoritativeTransactionV3::decode(row.expect("row").1.value()).expect("receipt")
        })
        .collect();
    (state, receipts)
}

/// ADR-0326 decision 14 and ADR-0384 decision 5: the successor's only history
/// row is its restore anchor; on catalog V3 the anchor carries exactly one
/// inheritance fact, cause restore, with an empty witness list, binding the
/// exact anchor and successor lineage at the next administration sequence,
/// attributes the rebound retention watermark, and admits the successor with
/// an Active revision-2 record.
fn assert_successor(path: &Path, predecessor: &ChangelogHistoryStateV3, incarnation: u64) {
    let (state, receipts) = history(path);
    let lineage = state.lineage();
    assert_eq!(lineage.catalog_digest(), expected_catalog());
    assert_eq!(lineage.history_incarnation(), incarnation);
    assert_eq!(lineage.database_id(), predecessor.lineage().database_id());
    assert_eq!(state.anchor(), state.tail());
    assert_eq!(receipts.len(), 1);
    let anchor = &receipts[0];
    assert_eq!(anchor.attribution(), ChangelogAttributionV3::RestoreAnchor);
    assert_eq!(anchor.binding().predecessor, None);
    assert_eq!(anchor.binding().sequence.get(), 1);
    assert_eq!(anchor.binding().prior_history_hash, [0; 32]);
    let stop = predecessor.tail().frontier();
    assert_eq!(anchor.binding().predecessor_frontier, stop);
    assert_eq!(anchor.binding().covered_frontier, state.tail().frontier());
    assert!(
        meta_value(
            path,
            N::RetentionWatermark.metadata_key().expect("watermark key")
        )
        .is_some(),
        "the pruned watermark survives the restore"
    );
    let in_namespace = |namespace: N| {
        let namespace: AuthoritativeNamespaceV3 = namespace.into();
        anchor
            .mutations()
            .iter()
            .filter(|mutation| mutation.namespace() == namespace)
            .collect::<Vec<_>>()
    };
    let watermark = in_namespace(N::RetentionWatermark);
    assert_eq!(
        watermark.len(),
        1,
        "the anchor attributes the watermark rebind"
    );
    assert_eq!(
        watermark[0].value(),
        meta_value(
            path,
            N::RetentionWatermark.metadata_key().expect("watermark key")
        )
        .as_deref()
    );
    let facts = in_namespace(N::Audit);
    assert_eq!(
        facts.len(),
        1,
        "a restore anchor carries its inheritance fact"
    );
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let fact =
        decode_source_inheritance_admitted_v1(facts[0].value().expect("fact value"), &budget)
            .expect("inheritance fact");
    let parts = fact.value().parts();
    assert_eq!(parts.cause, SourceInheritanceCauseV1::Restore);
    assert!(parts.witnesses.is_empty());
    assert_eq!(parts.successor_lineage, lineage);
    assert_eq!(parts.anchor_binding, anchor.binding());
    let fact_sequence = stop
        .administration()
        .map_or(riffdb_types::AdministrationSequence::first(), |sequence| {
            sequence.checked_next().expect("next administration")
        });
    assert_eq!(parts.administration_sequence, fact_sequence);
    assert_eq!(
        state.tail().frontier(),
        riffdb_types::DualFrontier::new(stop.application(), Some(fact_sequence))
    );
    let admission = meta_value(
        path,
        AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
            .metadata_key()
            .expect("admission key"),
    )
    .expect("admission present");
    assert_eq!(
        *decode_replication_primary_admission_v2(&admission)
            .expect("revision-2 admission")
            .value(),
        ReplicationPrimaryAdmissionV1::active_catalog_bound(lineage).expect("active admission")
    );
}

/// The child half of the process cut: stamps the named restored file with the
/// requested edge armed. The edge exits the process before returning.
#[test]
fn restore_edge_child() {
    let Some(path) = std::env::var_os(CHILD_DATABASE) else {
        return;
    };
    let incarnation = std::env::var(CHILD_INCARNATION)
        .expect("child incarnation")
        .parse()
        .expect("incarnation");
    stamp_history_incarnation(
        path,
        incarnation,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .expect("stamp");
    panic!("requested restore crash edge did not fire");
}

fn cut_at(path: &Path, incarnation: u64, edge: &str) {
    let status = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", CHILD_TEST, "--nocapture"])
        .env(CHILD_DATABASE, path)
        .env(CHILD_INCARNATION, incarnation.to_string())
        .env(CRASH_EDGE, edge)
        .status()
        .expect("child process");
    assert_eq!(
        status.code(),
        Some(CRASH_EXIT),
        "edge {edge} must cut the process"
    );
}

/// Restores `source` once per edge, cuts the stamp there, and proves the file
/// is the whole predecessor or the whole successor; then retries to the
/// successor and proves the retry idempotent and the successor reopens.
fn restore_with_cuts(source: &Path, root: &Path, generation: &str, incarnation: u64) -> PathBuf {
    let (predecessor, _) = history(source);
    let mut successor = None;
    for edge in RESTORE_EDGES {
        let restored = backup_and_restore(source, root, &format!("{generation}-{edge}"));
        let before = image(&restored);
        cut_at(&restored, incarnation, edge);
        // The production open performs the engine's own crash recovery of the
        // cut process before anything inspects the file.
        drop(RedbStore::open(&restored).expect("open after the cut"));
        if edge == "committed" {
            assert_eq!(
                read_history_incarnation(&restored).unwrap(),
                Some(incarnation)
            );
            assert_successor(&restored, &predecessor, incarnation);
        } else {
            assert_eq!(
                read_history_incarnation(&restored).unwrap(),
                Some(predecessor.lineage().history_incarnation())
            );
            assert!(
                image(&restored) == before,
                "edge {edge} left a partial restore"
            );
        }
        stamp_history_incarnation(
            &restored,
            incarnation,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .expect("retry the stamp");
        assert_successor(&restored, &predecessor, incarnation);
        let stamped = image(&restored);
        stamp_history_incarnation(
            &restored,
            incarnation,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .expect("idempotent retry");
        assert!(image(&restored) == stamped, "an equal retry writes nothing");
        assert!(
            stamp_history_incarnation(
                &restored,
                incarnation - 1,
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap()
            )
            .is_err(),
            "a backwards stamp is refused"
        );
        assert!(image(&restored) == stamped);
        validate_and_close(&restored);
        successor = Some(restored);
    }
    successor.expect("a successor")
}

#[test]
fn restore_cut_at_each_edge_leaves_predecessor_or_successor_across_incarnations() {
    let origin = TestDatabasePath::new("cvt004-restore-cuts");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    // Incarnation 2 inherits from the store's own origin; incarnation 3 from
    // the incarnation 2 inheritance fact, so cold-origin validation follows the
    // direct origin reference across both incarnations.
    let second = restore_with_cuts(&origin.0, &root, "second", 2);
    let third = restore_with_cuts(&second, &root, "third", 3);
    let (state, _) = history(&third);
    assert_eq!(state.lineage().history_incarnation(), 3);
}

/// ADR-0326 decision 14: an equal-incarnation retry is a no-op only over the
/// successor this restore wrote. On catalog V3 the current anchor must name an
/// inheritance fact for the current lineage; an anchor whose fact is gone is
/// refused before any write, rather than left for the next open to find.
#[test]
fn equal_retry_refuses_an_anchor_without_its_successor_inheritance_fact() {
    let origin = TestDatabasePath::new("cvt004-equal-retry");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    let restored = backup_and_restore(&origin.0, &root, "retry");
    stamp_history_incarnation(
        &restored,
        2,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .expect("stamp");
    stamp_history_incarnation(
        &restored,
        2,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .expect("an intact successor retries");
    let (_, receipts) = history(&restored);
    let audit: AuthoritativeNamespaceV3 = N::Audit.into();
    let fact_key = receipts[0]
        .mutations()
        .iter()
        .find(|mutation| mutation.namespace() == audit)
        .expect("inheritance fact")
        .key()
        .to_vec();
    {
        let database = Database::open(&restored).expect("raw database");
        let write = database.begin_write().expect("write");
        assert!(
            write
                .open_table(TableDefinition::<&[u8], &[u8]>::new(N::Audit.table()))
                .expect("audit table")
                .remove(fact_key.as_slice())
                .expect("remove fact")
                .is_some()
        );
        write.commit().expect("commit");
    }
    let damaged = image(&restored);
    assert_eq!(
        stamp_history_incarnation(
            &restored,
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap()
        )
        .expect_err("a retry over an anchor without its fact")
        .kind(),
        riffdb_storage_api::StorageErrorKind::CorruptData
    );
    assert!(
        image(&restored) == damaged,
        "the refused retry writes nothing"
    );
}

/// ADR-0326 decisions 12 and 16: a catalog V3 restore writes an empty witness
/// ADR-0392 D13 / ADR-0324 D21: catalog V3 restore preserves populated
/// authoritative projection source namespaces verbatim without rewriting
/// inherited source IDs while advancing `history_incarnation` and resetting
/// the new incarnation's `ProjectionSourceAllocator` to `Next(1)`.
#[test]
fn restore_preserves_populated_source_namespaces_and_advances_incarnation() {
    let origin = TestDatabasePath::new("cvt004-source-preserve");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    for namespace in [
        AuthoritativeNamespaceV3::ProjectionSourceRows,
        AuthoritativeNamespaceV3::ProjectionSourceObjects,
        AuthoritativeNamespaceV3::ProjectionSourceRoots,
        AuthoritativeNamespaceV3::ProjectionSourceMaintenance,
    ] {
        let restored = backup_and_restore(&origin.0, &root, namespace.table());
        {
            let database = Database::open(&restored).expect("raw database");
            let write = database.begin_write().expect("write");
            write
                .open_table(TableDefinition::<&[u8], &[u8]>::new(namespace.table()))
                .expect("source table")
                .insert(b"populated".as_slice(), b"record".as_slice())
                .expect("insert");
            write.commit().expect("commit");
        }
        stamp_history_incarnation(
            &restored,
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap_or_else(|error| {
            panic!(
                "ADR-0392 D13 restore must preserve populated {}: {error:?}",
                namespace.table()
            )
        });
        assert_eq!(read_history_incarnation(&restored).unwrap(), Some(2));
        let database = Database::open(&restored).expect("reopen restored");
        let read = database.begin_read().expect("read");
        let table = read
            .open_table(TableDefinition::<&[u8], &[u8]>::new(namespace.table()))
            .expect("source table");
        assert_eq!(
            table
                .get(b"populated".as_slice())
                .expect("get")
                .map(|value| value.value().to_vec()),
            Some(b"record".to_vec()),
            "populated {} row must survive restore verbatim",
            namespace.table()
        );
    }
}

/// ADR-0326 decision 11: the pre-fence published-incarnation repair a
/// maintenance driver applies to a receipt that records no selection writes no
/// unbound inheritance fact. On catalog V3 it refuses before any write; a
/// catalog V2 target is stamped as before.
#[test]
fn pre_fence_repair_refuses_a_catalog_v3_target_before_writing() {
    let origin = TestDatabasePath::new("cvt004-pre-fence");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    let restored = backup_and_restore(&origin.0, &root, "pre-fence");
    let before = image(&restored);
    let stamped = stamp_pre_fence_history_incarnation(
        &restored,
        2,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    );
    assert_eq!(
        stamped
            .expect_err("a catalog V3 target refuses the unbound repair")
            .kind(),
        riffdb_storage_api::StorageErrorKind::InvariantViolation
    );
    assert!(image(&restored) == before, "the refusal writes nothing");
    assert_eq!(read_history_incarnation(&restored).unwrap(), Some(1));
}

/// The fence artifact a backup of this release carries beside its v2 marker
/// artifact (CVT-013).
const BACKUP_FENCE: &str = "format-fence.riffdb";

/// Every entry of `directory` with its bytes, so a refusal is checked to leave
/// the restore target exactly as it was.
fn directory_image(directory: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
    std::fs::read_dir(directory)
        .expect("read directory")
        .map(|entry| {
            let entry = entry.expect("directory entry");
            (
                entry.file_name(),
                std::fs::read(entry.path()).expect("read entry"),
            )
        })
        .collect()
}

/// CVT-013: every backup of this release carries the v1 fence marker beside
/// its v2 marker artifact, byte-equal to this release's fence. Restore refuses
/// a backup whose fence is missing or foreign as an unsupported format, and a
/// malformed one as corrupt, before it changes the target.
// req: CVT-013
#[test]
fn a_backup_carries_this_releases_fence_and_restore_refuses_any_other() {
    use riffdb_storage_api::{
        DurableFormatIdentity, DurableFormatMarkerV1, DurableFormatWriter, StorageErrorKind,
        current_durable_format_fence_marker, encode_durable_format_marker_v1,
    };
    let origin = TestDatabasePath::new("cvt013-backup-fence");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    let build = BackupBuildMetadataV1::new(
        env!("CARGO_PKG_VERSION"),
        "0123456789abcdef",
        "rustc",
        1,
        vec!["cvt-013".to_owned()],
    )
    .expect("build metadata");
    let backup = root.join("fenced.backup");
    RedbOfflineBackup::bind(&origin.0, &backup)
        .create_offline_backup(&build)
        .expect("offline backup");
    let fence = backup.join(BACKUP_FENCE);
    let current_fence = current_durable_format_fence_marker();
    let current = encode_durable_format_marker_v1(current_fence);
    assert_eq!(
        std::fs::read(&fence).expect("the backup carries the fence"),
        current.to_vec(),
        "the backup fence is this release's fence, byte for byte"
    );

    let foreign = encode_durable_format_marker_v1(DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(
            current_fence.identity().epoch(),
            DurableFormatWriter::new(current_fence.identity().writer().get() + 1),
        ),
        current_fence.registry_digest(),
        current_fence.compatibility_fixture_digest(),
    ));
    let cases: [(&str, Option<Vec<u8>>, StorageErrorKind); 3] = [
        ("missing", None, StorageErrorKind::IncompatibleFormat),
        (
            "foreign",
            Some(foreign.to_vec()),
            StorageErrorKind::IncompatibleFormat,
        ),
        (
            "malformed",
            Some(current[..current.len() - 1].to_vec()),
            StorageErrorKind::CorruptData,
        ),
    ];
    for (case, bytes, kind) in cases {
        match &bytes {
            None => std::fs::remove_file(&fence).expect("remove fence"),
            Some(bytes) => std::fs::write(&fence, bytes).expect("plant fence"),
        }
        let target = root.join(format!("{case}.restored"));
        std::fs::create_dir(&target).expect("restore directory");
        std::fs::write(target.join("keep.txt"), b"unrelated").expect("target content");
        let before = directory_image(&target);
        let error = RedbOfflineRestore::bind(&backup, &target)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
            .expect_err("restore refuses a backup without this release's fence");
        assert_eq!(error.kind(), kind, "{case}");
        assert_eq!(directory_image(&target), before, "{case}: target unchanged");
    }
    std::fs::write(&fence, current).expect("restore the fence");
    let target = root.join("fenced.restored");
    std::fs::create_dir(&target).expect("restore directory");
    assert!(matches!(
        RedbOfflineRestore::bind(&backup, &target)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
            .expect("a fenced backup restores"),
        OfflineRestoreResultV1::Restored { .. }
    ));
}

/// CVT-013: an offline restore over an existing store installs this release's
/// fence before it removes the replaced v2 marker, so a cut before the
/// restored database is published leaves an interrupted restore of this
/// release (fence, no v2 marker), never an unmarked store.
// req: CVT-013
#[test]
fn offline_restore_cut_after_target_marker_removal_keeps_this_releases_fence() {
    let origin = TestDatabasePath::new("cvt013-restore-fence-cut");
    committed_pruned_origin(&origin.0);
    let root = origin.0.parent().expect("scope").to_path_buf();
    let restored = backup_and_restore(&origin.0, &root, "fence-cut");
    let target = restored.parent().expect("target directory").to_path_buf();
    let backup = root.join("fence-cut.backup");
    let fence = riffdb_storage_redb::durable_format_fence_marker_path(&restored);
    assert!(fence.is_file(), "the replaced store carries its fence");
    let error = riffdb_storage_redb::RedbOfflineRestore::bind_with_test_controller(
        &backup,
        &target,
        riffdb_storage_redb::RedbTestController::return_unknown_after_target_marker_removal(
            riffdb_storage_redb::RedbTestOperation::Restore,
        ),
    )
    .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
    .expect_err("the cut after marker removal");
    assert_eq!(
        error.kind(),
        riffdb_storage_api::StorageErrorKind::CommitStatusUnknown
    );
    assert!(
        !riffdb_storage_redb::durable_format_marker_path(&restored).exists(),
        "the cut falls after the replaced v2 marker is removed"
    );
    assert_eq!(
        std::fs::read(&fence).expect("this release's fence is in place"),
        riffdb_storage_api::encode_durable_format_marker_v1(
            riffdb_storage_api::current_durable_format_fence_marker()
        )
        .to_vec()
    );
}
