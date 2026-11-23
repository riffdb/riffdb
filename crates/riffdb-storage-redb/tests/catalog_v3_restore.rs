#![forbid(unsafe_code)]
//! CVT-004 at the storage boundary: a store backs up, restores into a new
//! incarnation whose anchor carries the restore inheritance fact (ADR-0326
//! decision 14, ADR-0384 decision 5), reopens through full startup validation,
//! and restores again across a second incarnation. A process cut at each
//! restore edge leaves the predecessor or the successor, never a mixture, and
//! the retried stamp is idempotent. The catalog V3 leg runs this over catalog
//! V3 stores; a default build checks the same edges over catalog V2.
// req: CVT-004, REP-003, REC-001, STO-012

use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle};
use riffdb_catalog::CatalogHistoryOutcome;
use riffdb_storage_api::proto_codec::{
    decode_changelog_history_state_v3, decode_replication_primary_admission_v2,
    decode_source_inheritance_admitted_v1,
};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV2, AuthoritativeNamespaceV3,
    AuthoritativeStateCatalogV2, AuthoritativeStateCatalogV3, AuthoritativeTransactionV3,
    BackupBuildMetadataV1, ChangelogAttributionV3, ChangelogHistoryStateV3,
    DatabaseInitializationPort, EvidencePageLimit, OfflineBackupPersistencePort,
    OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort, OfflineRestoreResultV1,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    ReplicationPrimaryAdmissionV1, SourceInheritanceCauseV1, StartupValidationInputs,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, StructuralOpenOutcome,
};
use riffdb_storage_redb::{
    CATALOG_V3_LEG, RedbOfflineBackup, RedbOfflineRestore, RedbStore, read_history_incarnation,
    stamp_history_incarnation,
};
use riffdb_types::{DatabaseId, DigestKeyId, ProjectionSourceWorkingBudgetV1, Timestamp};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const CHILD_DATABASE: &str = "RIFFDB_CVT004_RESTORE_DATABASE";
const CHILD_INCARNATION: &str = "RIFFDB_CVT004_RESTORE_INCARNATION";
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
    if CATALOG_V3_LEG {
        AuthoritativeStateCatalogV3.digest()
    } else {
        AuthoritativeStateCatalogV2.digest()
    }
}

/// Opens through the complete startup validation, the cold-origin proof
/// included, and closes gracefully so the file can be backed up offline.
fn validate_and_close(path: &Path) {
    let store = RedbStore::open(path).expect("open store");
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).expect("digest key ID"));
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![key]).expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![key]).expect("idempotency digest inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural evidence");
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "restored store findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("catalog history validates")
        .into_parts();
    assert!(matches!(catalog, CatalogHistoryOutcome::Ready(_)));
    let StructuralOpenOutcome::Clean(opened) = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence")
    else {
        panic!("a restored store opens clean");
    };
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("operational ports");
    let _closed = ports.complete_graceful_close();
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

/// The restored source's Active admission record, written by the anchor.
fn admission(path: &Path) -> Vec<u8> {
    let database = redb::ReadOnlyDatabase::open(path).expect("read-only database");
    let read = database.begin_read().expect("read transaction");
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .expect("meta table");
    let key = AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
        .metadata_key()
        .expect("admission key");
    meta.get(key)
        .expect("admission root")
        .expect("admission present")
        .value()
        .to_vec()
}

fn history(path: &Path) -> (ChangelogHistoryStateV3, Vec<AuthoritativeTransactionV3>) {
    let database = redb::ReadOnlyDatabase::open(path).expect("read-only database");
    let read = database.begin_read().expect("read transaction");
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .expect("meta table");
    let root = meta
        .get(
            N::ChangelogHistoryState
                .metadata_key()
                .expect("history key"),
        )
        .expect("history root")
        .expect("history root present");
    let state = *decode_changelog_history_state_v3(root.value())
        .expect("history state")
        .value();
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
/// exact anchor and successor lineage at the next administration sequence.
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
    if !CATALOG_V3_LEG {
        assert!(anchor.mutations().is_empty());
        assert_eq!(state.tail().frontier(), stop);
        return;
    }
    let audit: AuthoritativeNamespaceV3 = N::Audit.into();
    let facts = anchor
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == audit)
        .collect::<Vec<_>>();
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
    // The restored source is admitted as primary by an Active revision-2
    // record bound to the successor lineage, never the predecessor's record.
    assert_eq!(
        *decode_replication_primary_admission_v2(&admission(path))
            .expect("revision-2 admission")
            .value(),
        ReplicationPrimaryAdmissionV1::active_catalog_bound(lineage).expect("active admission")
    );
    assert_eq!(
        state.tail().frontier(),
        riffdb_types::DualFrontier::new(stop.application(), Some(fact_sequence))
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
    stamp_history_incarnation(path, incarnation).expect("stamp");
    panic!("requested restore crash edge did not fire");
}

fn cut_at(path: &Path, incarnation: u64, edge: &str) {
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "restore_edge_child", "--nocapture"])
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
        stamp_history_incarnation(&restored, incarnation).expect("retry the stamp");
        assert_successor(&restored, &predecessor, incarnation);
        let stamped = image(&restored);
        stamp_history_incarnation(&restored, incarnation).expect("idempotent retry");
        assert!(image(&restored) == stamped, "an equal retry writes nothing");
        assert!(
            stamp_history_incarnation(&restored, incarnation - 1).is_err(),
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
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let origin = scope.path().join("origin.redb");
    let mut store = RedbStore::open(&origin).expect("open new store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x4c; 10])
                .expect("database ID"),
        )
        .expect("initialize");
    drop(store);
    validate_and_close(&origin);
    // Incarnation 2 inherits from the store's own origin; incarnation 3 from
    // the incarnation 2 inheritance fact, so cold-origin validation follows the
    // direct origin reference across both incarnations.
    let second = restore_with_cuts(&origin, scope.path(), "second", 2);
    let third = restore_with_cuts(&second, scope.path(), "third", 3);
    let (state, _) = history(&third);
    assert_eq!(state.lineage().history_incarnation(), 3);
}
