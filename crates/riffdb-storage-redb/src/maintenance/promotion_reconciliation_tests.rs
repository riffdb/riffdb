//! Recovery after committed cutover requires exact ledger and full source proof.
// req: REP-005, REC-001, STO-012
use super::*;
use std::sync::{Arc, atomic::AtomicBool};

#[path = "promotion_maintenance_tests.rs"]
mod maintenance_owner;
#[path = "promotion_retired_join_tests.rs"]
mod retired_join;

#[test]
fn committed_promotion_discovery_joins_physical_cutover_and_external_attempt() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-discovery");
    let (path, mut owner, record, _) = fixture(&scope);
    assert!(owner.discover_committed_promotion().unwrap().is_none());
    owner.apply_promotion_cutover(&record).unwrap();
    assert_eq!(
        owner.discover_committed_promotion().unwrap(),
        Some(record.clone())
    );
    assert_eq!(
        owner.promotion_receipts().unwrap().receipts(),
        &[record.attempt().clone()]
    );
    drop(owner);
    std::fs::remove_file(
        scope
            .join("backups/.maintenance/replication_promotion")
            .join(format!("{}.receipt-v1", record.attempt().request_id())),
    )
    .unwrap();
    let owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups")).unwrap();
    assert!(owner.discover_committed_promotion().is_err());
}

#[test]
fn committed_promotion_discovery_preserves_ordinary_source_and_absent_target() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-discovery-ordinary");
    let path = scope.join("ordinary.redb");
    let mut source = crate::RedbStore::open(&path).unwrap();
    source
        .initialize_database(DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap())
        .unwrap();
    drop(source);
    let before = database_rows(&path);
    let bytes = store_bytes(&path);
    let owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups")).unwrap();
    assert!(owner.discover_committed_promotion().unwrap().is_none());
    assert!(owner.promotion_receipts().unwrap().receipts().is_empty());
    assert!(
        database_rows(&path) == before,
        "discovery changed stored rows"
    );
    // Inspection of a cleanly closed store is read-only: not even the engine
    // header changes.
    assert!(store_bytes(&path) == bytes, "discovery rewrote the store");
    drop(owner);

    let absent = scope.join("absent.redb");
    let owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&absent, scope.join("absent-backups"))
            .unwrap();
    assert!(owner.discover_committed_promotion().is_err());
    assert!(!absent.exists());
    assert!(!crate::durable_format_marker_path(&absent).exists());
    assert!(owner.promotion_receipts().unwrap().receipts().is_empty());
}

type TableRows = Vec<(Vec<u8>, Vec<u8>)>;

/// The exact bytes of the store file and its format marker.
fn store_bytes(path: &std::path::Path) -> (Vec<u8>, Vec<u8>) {
    (
        std::fs::read(path).unwrap(),
        std::fs::read(crate::durable_format_marker_path(path)).unwrap(),
    )
}

fn database_rows(path: &std::path::Path) -> std::collections::BTreeMap<String, TableRows> {
    use redb::{ReadableTable, TableHandle};
    // A normal writable redb open can update backend bookkeeping. Compare all
    // logical tables, including metadata, rather than physical file pages.
    let database = redb::ReadOnlyDatabase::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let mut result = std::collections::BTreeMap::new();
    for table in read.list_tables().unwrap() {
        let name = table.name();
        let rows = if name == crate::layout::META.name() {
            read.open_table(crate::layout::META)
                .unwrap()
                .iter()
                .unwrap()
                .map(|entry| {
                    let (key, value) = entry.unwrap();
                    (key.value().as_bytes().to_vec(), value.value().to_vec())
                })
                .collect()
        } else {
            read.open_table(redb::TableDefinition::<&[u8], &[u8]>::new(name))
                .unwrap()
                .iter()
                .unwrap()
                .map(|entry| {
                    let (key, value) = entry.unwrap();
                    (key.value().to_vec(), value.value().to_vec())
                })
                .collect()
        };
        result.insert(name.to_owned(), rows);
    }
    result
}

#[test]
fn committed_promotion_discovery_refuses_incomplete_audit_linkage() {
    for success_index in [false, true] {
        let scope = crate::test_path::ScopedDirectory::new("promotion-discovery-audit");
        let (path, mut owner, record, _) = fixture(&scope);
        owner.apply_promotion_cutover(&record).unwrap();
        let database = redb::Database::open(&path).unwrap();
        let write = database.begin_write().unwrap();
        if success_index {
            write
                .open_table(crate::layout::AUDIT_BY_REQUEST)
                .unwrap()
                .remove(
                    crate::keys::encode_audit_by_request_key(
                        record.attempt().request_id(),
                        record.succeeded_sequence(),
                    )
                    .as_slice(),
                )
                .unwrap();
        } else {
            write
                .open_table(crate::layout::AUDIT)
                .unwrap()
                .remove(crate::keys::encode_audit_key(record.started_sequence()).as_slice())
                .unwrap();
        }
        write.commit().unwrap();
        drop(database);
        assert!(owner.discover_committed_promotion().is_err());
        assert_eq!(
            owner.promotion_receipts().unwrap().receipts(),
            &[record.attempt().clone()]
        );
    }
}

fn reconcile(
    owner: &mut RedbMaintenanceStorage,
    record: &StoredPromotionAdministrationV1,
) -> Result<crate::RedbStore, StorageError> {
    owner.reconcile_committed_promotion(
        record,
        inputs(),
        Arc::new(AtomicBool::new(false)),
        crate::RedbCommitProfile::Standard,
        Arc::new(NoChangelogPublicationPort),
    )
}

#[test]
fn committed_promotion_reconciliation_preserves_post_success_source_transactions() {
    for profile in [
        crate::RedbCommitProfile::Standard,
        crate::RedbCommitProfile::Hardened,
    ] {
        let scope = crate::test_path::ScopedDirectory::new("promotion-reconciliation-source");
        let (_, mut owner, record, _) = fixture(&scope);
        owner.apply_promotion_cutover(&record).unwrap();
        let store = owner
            .reconcile_committed_promotion(
                &record,
                inputs(),
                Arc::new(AtomicBool::new(false)),
                profile,
                Arc::new(NoChangelogPublicationPort),
            )
            .unwrap();
        let ports = crate::startup::validate_source_store_fixture(store, inputs());
        let held = ports
            .prepare_replication_bootstrap_v3(
                &scope.join("promoted-transfer"),
                ReplicationSourceHoldIdV1::new([0x74; 16]).unwrap(),
            )
            .unwrap();
        let after = crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.database.begin_read().unwrap(),
        )
        .unwrap()
        .unwrap();
        let original = crate::promotion_cutover::stored_history(
            &ports.shared.database.begin_read().unwrap(),
            &record,
        );
        assert_eq!(after.lineage(), original.lineage());
        assert_eq!(after.anchor(), original.anchor());
        assert!(after.tail().sequence() > original.tail().sequence());
        drop(held);
        drop(ports);
        let reopened = owner
            .reconcile_committed_promotion(
                &record,
                inputs(),
                Arc::new(AtomicBool::new(false)),
                profile,
                Arc::new(NoChangelogPublicationPort),
            )
            .unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(
                &reopened.shared.database.begin_read().unwrap()
            )
            .unwrap(),
            Some(after)
        );
    }
}

#[test]
fn committed_promotion_reconciliation_requires_cutover_and_reuses_one_lineage() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-reconciliation");
    let (path, mut owner, record, _) = fixture(&scope);
    let bytes = store_bytes(&path);
    assert!(reconcile(&mut owner, &record).is_err());
    assert_eq!(
        owner.promotion_receipts().unwrap().receipts(),
        &[record.attempt().clone()]
    );
    // The refusal is decided before any write: the store is byte-identical.
    assert!(
        store_bytes(&path) == bytes,
        "a refused join rewrote the store"
    );
    owner.apply_promotion_cutover(&record).unwrap();
    for _ in 0..2 {
        let store = reconcile(&mut owner, &record).unwrap();
        let read = store.shared.database.begin_read().unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&read).unwrap(),
            Some(crate::promotion_cutover::reconciled_history(&read, &record))
        );
        assert_eq!(
            owner.promotion_receipts().unwrap().receipts()[0].phase(),
            ReplicationPromotionPhaseV1::Succeeded
        );
        assert!(!store.shared.is_follower_mode());
        drop(read);
        drop(store);
    }
    // Catalog V2: reconciliation is still required on future opens; numeric
    // lineage alone cannot replace the exact external audit. Catalog V3: the
    // promotion is retired, so the ordinary open admits the store
    // (ADR-0379 decision 5 and its consequences).
    assert!(crate::RedbStore::open(&path).is_ok());
    assert!(owner.apply_promotion_cutover(&record).is_err());
}

#[test]
fn committed_promotion_full_validation_refuses_corruption_outside_anchor_roots() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-reconciliation-corrupt");
    let (path, mut owner, record, _) = fixture(&scope);
    owner.apply_promotion_cutover(&record).unwrap();
    let database = redb::Database::open(&path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::layout::ENTITIES)
        .unwrap()
        .insert(
            b"malformed-entity-key".as_slice(),
            b"malformed-value".as_slice(),
        )
        .unwrap();
    write.commit().unwrap();
    drop(database);
    // Discovery proves the bounded authority join, not the whole database.
    // A caller cannot substitute it for reconciliation's complete source scrub.
    assert_eq!(
        owner.discover_committed_promotion().unwrap(),
        Some(record.clone())
    );
    assert!(reconcile(&mut owner, &record).is_err());
    assert_eq!(
        owner.promotion_receipts().unwrap().receipts()[0].phase(),
        ReplicationPromotionPhaseV1::CutoverCommitted
    );
    assert!(crate::RedbStore::open(&path).is_err());
}

#[test]
fn committed_promotion_reconciliation_refuses_cancelled_missing_and_terminal_claims() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-reconciliation-refusals");
    let (path, mut owner, record, _) = fixture(&scope);
    owner.apply_promotion_cutover(&record).unwrap();
    assert!(
        owner
            .reconcile_committed_promotion(
                &record,
                inputs(),
                Arc::new(AtomicBool::new(true)),
                crate::RedbCommitProfile::Standard,
                Arc::new(NoChangelogPublicationPort)
            )
            .is_err()
    );
    assert_eq!(
        owner.promotion_receipts().unwrap().receipts(),
        &[record.attempt().clone()]
    );
    let substituted = StoredPromotionAdministrationV1::new(
        record.attempt().clone(),
        Timestamp::new(1234, 3).unwrap(),
        ServiceIngressKindV1::Grpc,
    )
    .unwrap();
    assert!(reconcile(&mut owner, &substituted).is_err());
    assert_eq!(
        owner.promotion_receipts().unwrap().receipts(),
        &[record.attempt().clone()]
    );
    // The audit adapter is intentionally not a runtime precondition proof.
    let mut claimed = record.attempt().clone();
    for phase in [
        ReplicationPromotionPhaseV1::CutoverCommitted,
        ReplicationPromotionPhaseV1::Validated,
        ReplicationPromotionPhaseV1::Succeeded,
    ] {
        claimed
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
        owner.persist_promotion_receipt(&claimed).unwrap();
    }
    let database = redb::Database::open(&path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::layout::ENTITIES)
        .unwrap()
        .insert(b"bad-key".as_slice(), b"bad-value".as_slice())
        .unwrap();
    write.commit().unwrap();
    drop(database);
    assert!(reconcile(&mut owner, &record).is_err());
    drop(owner);
    std::fs::remove_file(
        scope
            .join("backups/.maintenance/replication_promotion")
            .join(format!("{}.receipt-v1", record.attempt().request_id())),
    )
    .unwrap();
    let mut owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups")).unwrap();
    assert!(reconcile(&mut owner, &record).is_err());
    assert!(crate::RedbStore::open(&path).is_err());
}

#[cfg(unix)]
#[test]
fn committed_promotion_reconciliation_process_crashes_resume_without_restamping() {
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "RIFFDB_PROMOTION_RECONCILIATION_CHILD_ROOT";
    const TEST: &str = "maintenance::bootstrap_materialize_tests::promotion_cutover::reconciliation::committed_promotion_reconciliation_process_crashes_resume_without_restamping";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = std::path::PathBuf::from(root);
        let mut owner = RedbMaintenanceStorage::open_for_promotion_recovery(
            root.join("candidate/follower.redb"),
            root.join("backups"),
        )
        .unwrap();
        let record = StoredPromotionAdministrationV1::new(
            owner.promotion_receipts().unwrap().receipts()[0].clone(),
            Timestamp::new(1234, 2).unwrap(),
            ServiceIngressKindV1::Grpc,
        )
        .unwrap();
        drop(reconcile(&mut owner, &record).unwrap());
        panic!("armed promotion reconciliation edge was not reached");
    }
    const RECONCILIATION: &str = "RIFFDB_PROMOTION_RECONCILIATION_CRASH_EDGE";
    const RETIREMENT: &str = "RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE";
    // Catalog V3 retires the promotion as its last step (ADR-0379 decision
    // 4): every cut around the retirement resumes to one exact retirement.
    let edges: &[(&str, &str, bool)] = &[
        (RECONCILIATION, "authority-joined", false),
        (RECONCILIATION, "committed-receipt", false),
        (RECONCILIATION, "source-validated", false),
        (RECONCILIATION, "validated-receipt", false),
        (RECONCILIATION, "succeeded-receipt", false),
        (RETIREMENT, "opened", false),
        (RETIREMENT, "audit", false),
        (RETIREMENT, "roots", false),
        (RETIREMENT, "committed", true),
        (RECONCILIATION, "retired", true),
        (RECONCILIATION, "source-opened", true),
    ];
    for &(variable, edge, retired) in edges {
        let scope = crate::test_path::ScopedDirectory::new("promotion-reconciliation-crash");
        let (path, mut owner, record, _) = fixture(&scope);
        owner.apply_promotion_cutover(&record).unwrap();
        drop(owner);
        let child = std::process::Command::new("sh")
            .args([
                "-c",
                "ulimit -c 0; exec \"$@\"",
                "promotion-reconciliation-crash",
            ])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD, scope.join(""))
            .env(variable, edge)
            .output()
            .unwrap();
        assert_eq!(
            child.status.signal(),
            Some(6),
            "{edge}: {}",
            String::from_utf8_lossy(&child.stderr)
        );
        // Only a durable retirement ends the store-side fence (ADR-0379
        // decision 5); before it, a raw open is still refused.
        assert_eq!(crate::RedbStore::open(&path).is_ok(), retired, "{edge}");
        let mut owner =
            RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups"))
                .unwrap();
        let store = reconcile(&mut owner, &record).unwrap();
        let read = store.shared.database.begin_read().unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&read).unwrap(),
            Some(crate::promotion_cutover::reconciled_history(&read, &record))
        );
        drop(read);
        let inventory = owner.promotion_receipts().unwrap();
        assert_eq!(inventory.receipts().len(), 1);
        let receipt = &inventory.receipts()[0];
        assert_eq!(receipt.phase(), ReplicationPromotionPhaseV1::Succeeded);
        assert!(receipt.monotonically_extends(record.attempt()));
        assert_eq!(receipt.steps().len(), record.attempt().steps().len() + 3);
        drop(store);
        assert!(owner.apply_promotion_cutover(&record).is_err());
    }
}

/// Ported from WP-952: on a real promotion, the retired-join probe and the
/// receipt-loss acknowledgement take no join over a committed, unretired
/// promotion and leave its reconciliation in place. Catalog V3 holds such a
/// promotion between its cutover and its last step; catalog V2 holds it
/// after its reconciliation too.
// req: PRT-004
#[test]
fn retired_join_probe_keeps_an_existing_committed_join() {
    let scope = crate::test_path::ScopedDirectory::new("retired-join-keeps");
    let (_, mut owner, record, _) = fixture(&scope);
    owner.apply_promotion_cutover(&record).unwrap();
    let probe = |owner: &mut RedbMaintenanceStorage| {
        assert!(owner.join_retired_promotion().unwrap().is_none());
        assert_eq!(
            owner.acknowledge_promotion_receipt_loss().unwrap(),
            PromotionReceiptLossAcknowledgementV1::NoRetiredPromotion
        );
    };
    probe(&mut owner);
    // The probes left the committed promotion to its reconciliation.
    drop(reconcile(&mut owner, &record).unwrap());
    assert!(owner.reconcile().is_ok());
    // Its last step retired it: the probe now joins that retirement.
    assert!(owner.join_retired_promotion().unwrap().is_some());
}

#[test]
fn promotion_cutover_and_reconciliation_avoid_redundant_history_walks() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-walk-budget");
    let (_, mut owner, record, _) = fixture(&scope);
    crate::changelog_v3_roots::COMPLETE_HISTORY_VALIDATIONS.with(|count| count.set(0));
    owner.apply_promotion_cutover(&record).unwrap();
    let after_cutover = crate::changelog_v3_roots::COMPLETE_HISTORY_VALIDATIONS.with(|c| c.get());
    assert_eq!(
        after_cutover, 0,
        "apply_promotion_cutover should read O(1) checkpoint roots, not walk retained history"
    );
    let store = reconcile(&mut owner, &record).unwrap();
    drop(store);
    let total = crate::changelog_v3_roots::COMPLETE_HISTORY_VALIDATIONS.with(|c| c.get());
    assert!(
        total <= 1,
        "apply_promotion_cutover + reconcile_committed_promotion ran {total} complete history walks (expected <= 1)"
    );
}

#[test]
fn promotion_cutover_refuses_request_id_present_in_command_locators() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-locator-collision");
    let (path, mut owner, record, _) = fixture(&scope);
    let exact = crate::keys::encode_audit_by_request_key(
        record.attempt().request_id(),
        AdministrationSequence::first(),
    );
    let locator_key = crate::command_locators::encode_key(
        riffdb_storage_api::CommandDerivedIndexKindV1::AuditRequest,
        &exact,
    );
    let locator_value = crate::command_locators::encode_value(
        riffdb_storage_api::CommandDerivedIndexKindV1::AuditRequest,
        &crate::transient::CommandDerivedLocator {
            segment_first: CommitSequence::new(1).unwrap(),
            command_ordinal: 0,
            member: riffdb_storage_api::CommandDerivedMemberV1::AuditStarted,
            member_ordinal: 0,
        },
    );
    {
        let database = redb::Database::open(&path).unwrap();
        let write = database.begin_write().unwrap();
        write
            .open_table(crate::layout::COMMAND_LOCATORS)
            .unwrap()
            .insert(locator_key.as_slice(), locator_value.as_slice())
            .unwrap();
        write.commit().unwrap();
    }
    let error = owner
        .apply_promotion_cutover(&record)
        .expect_err("request ID colliding with COMMAND_LOCATORS must be refused");
    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
}
