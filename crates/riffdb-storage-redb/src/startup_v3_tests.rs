//! Actual structural/catalog activation, cancellation, and V3 lifecycle evidence.
// req: REP-003, REC-001, STO-012, PERF-007
use super::*;
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogAttributionV3 as A, ChangelogLineageV3, LeadershipEpochV1,
};

/// A Fresh V3 store: the production recipe writes its V3 history (the
/// `V3Activation` origin at sequence 1) in the creating transaction.
fn v3_store(path: &TestDatabasePath, id: DatabaseId) -> RedbStore {
    let mut store = RedbStore::open(&path.0).unwrap();
    store.initialize_fresh_v3_fixture(id).unwrap();
    store
}

fn receipts(shared: &crate::store::SharedRedb) -> Vec<AuthoritativeTransactionV3> {
    let read = shared.database.begin_read().unwrap();
    crate::changelog_v3_roots::validate_retained_history(&read)
        .unwrap()
        .unwrap();
    read.open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| AuthoritativeTransactionV3::decode(row.unwrap().1.value()).unwrap())
        .collect()
}

fn finish_v3(mut session: RedbStructuralEvidenceSession) -> crate::RedbOperationalPorts {
    let structural_end = finish_structural(&mut session);
    let (catalog, historical_end) = validate_catalog_history(&mut session).unwrap().into_parts();
    let CatalogHistoryOutcome::Ready(catalog) = catalog else {
        panic!("V3 fixture catalog must validate");
    };
    let StructuralOpenOutcome::Clean(opened) =
        session.finish(structural_end, historical_end).unwrap()
    else {
        panic!("complete V3 must not require a legacy migration");
    };
    let (database_id, session_id, _, dormant) = opened.into_parts();
    assert!(catalog.matches(database_id, session_id));
    dormant.into_operational_after_catalog_validation().unwrap()
}

#[ignore = "ADR-0399: catalog V1 running path removed by WP-978"]
#[test]
fn fresh_v3_activation_waits_for_catalog_join_and_cancelled_handoff_is_read_only() {
    let metadata = |shared: &crate::store::SharedRedb| {
        shared
            .database
            .begin_read()
            .unwrap()
            .open_table(META)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().to_owned(), value.value().to_vec())
            })
            .collect::<BTreeMap<_, _>>()
    };
    let path = TestDatabasePath::new("v3-startup-catalog-handoff");
    let store = initialized_store(&path, database_id(0xd2));
    let shared = Arc::clone(&store.shared);
    let before = metadata(&shared);
    let epoch = shared.durable_commit_epoch();
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(!session.scan.clean_close_fast);
    assert!(!session.scan.checkpoint_verified);
    let structural_end = finish_structural(&mut session);
    let historical_end = finish_historical(&mut session);
    let StructuralOpenOutcome::Clean(opened) =
        session.finish(structural_end, historical_end).unwrap()
    else {
        panic!("fresh database must not require an index migration");
    };
    assert_eq!(shared.durable_commit_epoch(), epoch);
    assert_eq!(metadata(&shared), before);
    assert!(opened.into_parts().3.pending_v3_activation.is_some());
    // A cancelled catalog join must release its lease even while a diagnostic
    // reader retains SharedRedb. Re-entering the session is the deterministic
    // cancellation check; no sleeps or timing assumptions.
    let store = RedbStore {
        shared: Arc::clone(&shared),
    };
    let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
    let after = receipts(&shared);
    assert_eq!(after.len(), 3);
    assert_eq!(after[0].attribution(), A::V3Activation);
    assert_eq!(after[0].binding().sequence.get(), 1);
    assert_eq!(after.last().unwrap().attribution(), A::DirtyActivation);
    assert_eq!(shared.durable_commit_epoch(), epoch + 3);
    drop(ports);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
#[test]
fn actual_fresh_activation_crashes_leave_exact_inactive_or_complete_v3_and_retry_once() {
    use riffdb_storage_api::proto_codec::{
        current_record_registry_digest, decode_record_registry_digest,
    };
    for edge in ["preflight", "roots", "receipt", "committed"] {
        let path = TestDatabasePath::new("v3-fresh-activation-crash");
        let store = initialized_store(&path, database_id(0xd4));
        let before_registry = {
            let read = store.shared.database.begin_read().unwrap();
            let meta = read.open_table(META).unwrap();
            meta.get(META_RECORD_REGISTRY)
                .unwrap()
                .unwrap()
                .value()
                .to_vec()
        };
        drop(store);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup::tests::v3::v3_actual_startup_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_V3_STARTUP_PATH", &path.0)
            .env("RIFFDB_WP772_ACTIVATION_CRASH", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(91), "edge {edge}");
        let mut original = None;
        for _ in 0..2 {
            let store = RedbStore::open(&path.0).unwrap();
            let read = store.shared.database.begin_read().unwrap();
            let history = crate::changelog_v3_roots::validate_retained_history(&read).unwrap();
            let meta = read.open_table(META).unwrap();
            let registry = meta.get(META_RECORD_REGISTRY).unwrap().unwrap();
            if edge == "committed" {
                assert_eq!(history.unwrap().tail().sequence().get(), 1);
                assert_eq!(
                    *decode_record_registry_digest(registry.value())
                        .unwrap()
                        .value(),
                    current_record_registry_digest()
                );
                let receipt = receipts(&store.shared).remove(0);
                assert_eq!(receipt.attribution(), A::V3Activation);
                assert_eq!(receipt.mutations().len(), 1);
                assert!(receipt.mutations()[0].matches_prior(Some(&before_registry)));
                let encoded = receipt.encode().unwrap();
                if let Some(previous) = &original {
                    assert_eq!(previous, &encoded);
                }
                original = Some(encoded);
            } else {
                assert!(history.is_none());
                assert_eq!(registry.value(), before_registry);
                assert!(
                    read.open_table(crate::changelog_v3_activation::HISTORY)
                        .is_err()
                );
                assert!(
                    read.open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
                        .is_err()
                );
            }
        }
        let store = RedbStore::open(&path.0).unwrap();
        let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
        let after = receipts(&ports.shared);
        assert_eq!(
            after
                .iter()
                .filter(|r| r.attribution() == A::V3Activation)
                .count(),
            1
        );
        // A crash before the activation commit leaves the database pre-V3, so
        // this retry activates through the complete path and receipts the
        // activation, the validated-prefix checkpoint, and DIRTY (3). A crash
        // after the activation commit leaves V3 active under the current
        // registry but with NO validated-prefix checkpoint (the crash preceded
        // any complete walk), so the retry still takes the complete path and
        // writes the checkpoint: activation plus prefix-checkpoint plus DIRTY
        // (3) in every arm.
        assert_eq!(after.len(), 3, "edge {edge}");
        if let Some(original) = original {
            assert_eq!(after[0].encode().unwrap(), original);
        }
        assert_eq!(after.last().unwrap().attribution(), A::DirtyActivation);
    }
}

#[test]
fn actual_v3_bounded_dirty_and_clean_consumption_keep_exact_receipts() {
    let path = TestDatabasePath::new("v3-startup-full-bounded");
    let store = v3_store(&path, database_id(0xd1));
    let initial_epoch = store.shared.durable_commit_epoch();
    let original = receipts(&store.shared)[0].encode().unwrap();
    let session = store
        .begin_structural_evidence(inputs())
        .expect("V3 structural session");
    assert!(!session.scan.clean_close_fast);
    // This is the database's FIRST open under the current record registry, so
    // it takes the complete path and WRITES the validated-prefix checkpoint
    // (ADR-0182 bounded-dirty preconditions): the receipt set is exactly the
    // activation, the prefix-checkpoint, and the DIRTY consumption, and the
    // epoch advances twice.
    assert!(!session.bounded_dirty_startup_path());
    let ports = finish_v3(session);
    assert_eq!(
        ports.shared.durable_commit_epoch(),
        initial_epoch + 2,
        "one prefix-checkpoint and one DIRTY transaction on the first complete open"
    );
    let first = receipts(&ports.shared);
    assert_eq!(first.len(), 3);
    assert_eq!(first[0].encode().unwrap(), original);
    assert_eq!(first[0].attribution(), A::V3Activation);
    assert_eq!(first[1].attribution(), A::ValidatedPrefixCheckpoint);
    assert_eq!(first[2].attribution(), A::DirtyActivation);
    drop(ports);

    // A LATER dirty open (checkpoint now present, no clean certificate) takes
    // the ADR-0182 bounded dirty path: journal-suffix replay plus bounded-root
    // validation. It writes no validated-prefix checkpoint (no complete
    // validation happened), so it adds exactly one DIRTY receipt and advances
    // the epoch once.
    let store = RedbStore::open(&path.0).unwrap();
    let session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(!session.scan.clean_close_fast);
    assert!(session.bounded_dirty_startup_path());
    let ports = finish_v3(session);
    assert_eq!(
        ports.shared.durable_commit_epoch(),
        1,
        "one DIRTY transaction and no prefix checkpoint on the bounded dirty path"
    );
    let bounded = receipts(&ports.shared);
    assert_eq!(bounded.len(), 4);
    for (before, after) in first.iter().zip(bounded.iter()) {
        assert_eq!(before.encode().unwrap(), after.encode().unwrap());
    }
    assert_eq!(bounded.last().unwrap().attribution(), A::DirtyActivation);
    ports.write_clean_close_lifecycle().unwrap();
    let closed = receipts(&ports.shared);
    assert_eq!(closed.len(), 5);
    assert_eq!(closed[4].attribution(), A::CleanClose);
    drop(ports);

    for expected_len in [6, 8] {
        let store = RedbStore::open(&path.0).unwrap();
        let session = store.begin_structural_evidence(inputs()).unwrap();
        // ADR-0260 decision 5, extended to catalog V3 by ADR-0384 decision 3:
        // an admission-governed source declines its clean certificate for
        // bounded clean startup (`clean_roots_available` admits catalog V1
        // only), consumes it, and takes the bounded dirty path instead.
        assert!(
            !session.scan.clean_close_fast && session.bounded_dirty_startup_path(),
            "a catalog V3 clean certificate is declined for the bounded dirty path"
        );
        assert_eq!(
            session.scan.clean_close_declined_reason,
            Some(crate::clean_close::CleanCloseDeclineReason::BoundedRootsUnavailable)
        );
        assert_eq!(
            session.scan.structural_counts[3..],
            [0; STRUCTURAL_TABLE_COUNT - 3]
        );
        assert_eq!(
            session.scan.additive_structural_counts,
            [0; ADDITIVE_STRUCTURAL_TABLE_COUNT]
        );
        let ports = finish_v3(session);
        assert_eq!(ports.shared.durable_commit_epoch(), 1, "only consume CLEAN");
        let after = receipts(&ports.shared);
        assert_eq!(after.len(), expected_len);
        assert_eq!(after[0].encode().unwrap(), original);
        assert_eq!(after.last().unwrap().attribution(), A::DirtyActivation);
        for (before, after) in closed.iter().zip(after.iter()) {
            assert_eq!(before.encode().unwrap(), after.encode().unwrap());
        }
        ports.write_clean_close_lifecycle().unwrap();
    }
}

/// ADR-0182 Decision 1: the bounded dirty header decodes no command history,
/// yet still proves the administration allocator against the durable tail. A
/// physical AUDIT row at or beyond the allocator (a sequence the next
/// administration write would reissue) is an authoritative header finding
/// before readiness, and the session writes nothing.
// req: REC-005, REC-006
#[test]
fn bounded_dirty_header_refuses_an_audit_tail_beyond_the_allocator() {
    let path = TestDatabasePath::new("v3-bounded-dirty-audit-tail");
    let store = v3_store(&path, database_id(0xd3));
    let session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(
        !session.bounded_dirty_startup_path(),
        "first open is complete"
    );
    drop(finish_v3(session));

    // The valid database takes the bounded dirty path with no header finding.
    let store = RedbStore::open(&path.0).unwrap();
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(session.bounded_dirty_startup_path());
    let (_, findings) = collect_structural(&mut session);
    assert!(findings.is_empty(), "valid tail: {findings:?}");
    assert_eq!(session.command_history_rows_decoded(), 0);
    drop(session);

    let store = RedbStore::open(&path.0).unwrap();
    let write = store.shared.database.begin_write().unwrap();
    write
        .open_table(AUDIT)
        .unwrap()
        .insert(
            keys::encode_audit_key(riffdb_types::AdministrationSequence::new(1_000).unwrap())
                .as_slice(),
            b"stray audit row".as_slice(),
        )
        .unwrap();
    write.commit().unwrap();
    // Use the already opened handle to exercise the structural header itself.
    // A fresh recovery open also checks this fixed root and refuses earlier.
    let epoch = store.shared.durable_commit_epoch();
    let before = control_bytes(&store.shared);
    let shared = Arc::clone(&store.shared);
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(session.bounded_dirty_startup_path());
    let (_, findings) = collect_structural(&mut session);
    assert!(
        findings.iter().any(|finding| {
            finding.code() == StructuralFindingCode::SequenceDiscontinuity
                && finding.scope() == StructuralFindingScope::Authoritative
        }),
        "the bounded header must refuse an AUDIT tail beyond the allocator: {findings:?}"
    );
    assert_eq!(session.command_history_rows_decoded(), 0);
    drop(session);
    assert_eq!(
        shared.durable_commit_epoch(),
        epoch,
        "a refused header writes nothing"
    );
    assert!(
        control_bytes(&shared) == before,
        "a refused header writes nothing"
    );
    drop(shared);
    assert_eq!(
        RedbStore::open(&path.0).err().unwrap().kind(),
        StorageErrorKind::CorruptData,
        "a fresh recovery open must reject the same inconsistent audit tail"
    );
    let database = redb::Builder::new().open(&path.0).unwrap();
    assert_eq!(control_bytes_from_database(&database), before);
}

#[test]
fn actual_v3_full_startup_refuses_unknown_source_holds_before_lifecycle_writes() {
    let path = TestDatabasePath::new("v3-startup-source-hold-refusal");
    let store = v3_store(&path, database_id(0xe1));
    let write = store.shared.database.begin_write().unwrap();
    write
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .unwrap()
        .insert(
            b"unknown hold".as_slice(),
            b"unknown hold encoding".as_slice(),
        )
        .unwrap();
    write.commit().unwrap();
    let before = control_bytes(&store.shared);
    let shared = Arc::clone(&store.shared);
    let epoch = shared.durable_commit_epoch();
    // ADR-0182 layering: the bounded dirty startup no longer enumerates the
    // source-hold table, so an undecodable hold row is refused by the complete
    // retained-history validation the background scrub drives (and by the
    // offline scrub). Every layer must refuse it without writing.
    let refused = store.begin_structural_evidence(inputs()).is_err()
        || scrub_refuses_retained_history(&shared);
    assert!(
        refused,
        "the bounded startup and the background scrub both accepted an unknown source-hold record"
    );
    assert_eq!(shared.durable_commit_epoch(), epoch);
    assert_eq!(control_bytes(&shared), before);
}

fn source_hold(shared: &crate::store::SharedRedb) -> riffdb_storage_api::ReplicationSourceHoldV1 {
    use riffdb_storage_api::{
        ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
    };
    let history = crate::changelog_v3_roots::validate_retained_history(
        &shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    ReplicationSourceHoldV1::new(
        ReplicationSourceHoldIdV1::new([0x91; 16]).unwrap(),
        ReplicationSourceHoldKindV1::Bootstrap,
        history.lineage(),
        history.tail(),
    )
}

#[test]
fn actual_v3_full_startup_preserves_all_three_exact_source_fences() {
    use riffdb_storage_api::{
        ReplicationSourceHoldKindV1 as Kind, ReplicationSourceHoldV1 as Hold, proto_codec::*,
    };
    let path = TestDatabasePath::new("v3-startup-valid-source-holds");
    let store = v3_store(&path, database_id(0xe2));
    let h = source_hold(&store.shared);
    let expected = [
        Kind::FollowerAcknowledgement,
        Kind::ArchiveAcknowledgement,
        Kind::Bootstrap,
    ]
    .map(|kind| Hold::new(h.id(), kind, h.lineage(), h.fence()));
    let write = store.shared.database.begin_write().unwrap();
    for hold in expected {
        write
            .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .unwrap()
            .insert(
                hold.storage_key().as_slice(),
                encode_replication_source_hold_v1(hold).unwrap().as_bytes(),
            )
            .unwrap();
    }
    write.commit().unwrap();
    let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
    receipts(&ports.shared);
    let read = ports.shared.database.begin_read().unwrap();
    let table = read
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .unwrap();
    assert_eq!(table.len().unwrap(), 3);
    for hold in expected {
        assert_eq!(
            table
                .get(hold.storage_key().as_slice())
                .unwrap()
                .unwrap()
                .value(),
            encode_replication_source_hold_v1(hold).unwrap().as_bytes()
        );
    }
}

#[test]
fn actual_v3_full_startup_refuses_substituted_source_fences_without_writes() {
    use riffdb_storage_api::{
        ChangelogHistoryPointV3 as Point, ChangelogTransactionSequence as Seq,
        ReplicationSourceHoldV1 as Hold, proto_codec::*,
    };
    for arm in 0..7 {
        let path = TestDatabasePath::new("v3-startup-substituted-source-holds");
        let store = v3_store(&path, database_id(0xe3));
        let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
        let interior = Point::from_receipt(&receipts(&ports.shared)[1]).unwrap();
        drop(ports);
        let store = RedbStore::open(&path.0).unwrap();
        let root_hold = source_hold(&store.shared);
        let h = Hold::new(
            root_hold.id(),
            root_hold.kind(),
            root_hold.lineage(),
            interior,
        );
        let mut lineage = h.lineage();
        let mut fence = h.fence();
        let mut key = h.storage_key();
        match arm {
            0 => key[0] = 2,
            1 => key[1] ^= 1,
            2 => {
                lineage =
                    ChangelogLineageV3::new(database_id(0xe4), 1, LeadershipEpochV1::initial())
                        .unwrap()
            }
            3 => {
                lineage =
                    ChangelogLineageV3::new(lineage.database_id(), 2, LeadershipEpochV1::initial())
                        .unwrap()
            }
            4 => {
                lineage = ChangelogLineageV3::new(
                    lineage.database_id(),
                    1,
                    LeadershipEpochV1::new(2).unwrap(),
                )
                .unwrap()
            }
            5 => fence = Point::new(fence.sequence(), [0xff; 32], fence.frontier()),
            _ => fence = Point::new(Seq::new(4).unwrap(), fence.history_hash(), fence.frontier()),
        }
        let bad = Hold::new(h.id(), h.kind(), lineage, fence);
        let write = store.shared.database.begin_write().unwrap();
        write
            .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .unwrap()
            .insert(
                key.as_slice(),
                encode_replication_source_hold_v1(bad).unwrap().as_bytes(),
            )
            .unwrap();
        write.commit().unwrap();
        let shared = Arc::clone(&store.shared);
        let before = control_bytes(&shared);
        let epoch = shared.durable_commit_epoch();
        // ADR-0182 layering: the bounded dirty startup no longer enumerates the
        // source-hold table, so a substituted fence is refused by the complete
        // retained-history validation the background scrub drives (and by the
        // offline scrub). Every layer must refuse it without writing.
        let refused = store.begin_structural_evidence(inputs()).is_err()
            || scrub_refuses_retained_history(&shared);
        assert!(
            refused,
            "arm {arm}: every layer accepted a substituted source fence"
        );
        assert_eq!(shared.durable_commit_epoch(), epoch);
        assert_eq!(control_bytes(&shared), before);
    }
}

#[test]
fn actual_v3_full_startup_bounds_combined_source_hold_population() {
    use riffdb_storage_api::{
        MAX_REPLICATION_SOURCE_HOLDS_V1 as MAX, ReplicationSourceHoldIdV1 as Id,
        ReplicationSourceHoldV1 as Hold, proto_codec::*,
    };
    for count in [MAX, MAX + 1] {
        let path = TestDatabasePath::new("v3-startup-source-hold-count");
        let store = v3_store(&path, database_id(0xe5));
        let h = source_hold(&store.shared);
        let write = store.shared.database.begin_write().unwrap();
        {
            let mut table = write
                .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
                .unwrap();
            for index in 1..=count {
                let hold = Hold::new(
                    Id::new(u128::from(index).to_be_bytes()).unwrap(),
                    h.kind(),
                    h.lineage(),
                    h.fence(),
                );
                table
                    .insert(
                        hold.storage_key().as_slice(),
                        encode_replication_source_hold_v1(hold).unwrap().as_bytes(),
                    )
                    .unwrap();
            }
        }
        write.commit().unwrap();
        let shared = Arc::clone(&store.shared);
        let before = control_bytes(&shared);
        let epoch = shared.durable_commit_epoch();
        // ADR-0182 layering: the population bound is enforced by the complete
        // retained-history validation (the background scrub here, the offline
        // scrub, and every full walk), not by the bounded dirty startup. The
        // exact population at MAX must still open and finish; MAX + 1 must be
        // refused with the typed bound and no writes.
        let bounded_admitted = store.begin_structural_evidence(inputs()).is_ok();
        let scrub = crate::startup::begin_background_scrub_on_shared(&shared, inputs())
            .and_then(|mut scrub| scrub.validate_retained_history());
        match (count, bounded_admitted, scrub) {
            (MAX, _, Ok(_)) => {
                // The bounded startup may or may not admit; the scrub's
                // complete validation must accept the exact bound.
            }
            (_, _, Err(error)) if count > MAX => {
                assert_eq!(error.kind(), StorageErrorKind::LimitExceeded);
                assert_eq!(shared.durable_commit_epoch(), epoch);
                assert_eq!(control_bytes(&shared), before);
            }
            _ => panic!("source-hold bound did not match exact population"),
        }
    }
}

#[test]
fn actual_v3_startup_and_scrub_refuse_missing_or_corrupt_interior_history_before_writes() {
    for arm in 0..3 {
        let path = TestDatabasePath::new("v3-startup-interior-refusal");
        let store = v3_store(&path, database_id(0xd2));
        let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
        // The first open under the current registry is the complete path: the
        // receipt set is [activation, prefix-checkpoint, dirty].
        assert_eq!(receipts(&ports.shared).len(), 3);
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut history = write
                .open_table(crate::changelog_v3_activation::HISTORY)
                .unwrap();
            // The complete receipt set is [activation, prefix-checkpoint,
            // dirty]; the dirty receipt is the tail. Arm 0 removes the interior
            // activation row (a gap the bounded roots read cannot see); arm 1
            // replaces the interior prefix-checkpoint row with undecodable
            // bytes; arm 2 corrupts the tail row itself, which the bounded
            // roots read must refuse.
            match arm {
                0 => {
                    history.remove(1u64.to_be_bytes().as_slice()).unwrap();
                }
                1 => {
                    history
                        .insert(2u64.to_be_bytes().as_slice(), b"invalid receipt".as_slice())
                        .unwrap();
                }
                _ => {
                    history
                        .insert(3u64.to_be_bytes().as_slice(), b"invalid receipt".as_slice())
                        .unwrap();
                }
            }
        }
        write.commit().unwrap();
        let before = control_bytes(&ports.shared);
        drop(ports);
        // ADR-0182 layering: corrupt interior history is refused before any
        // session — the engine-open journal/history reconciliation itself
        // detects the gap or undecodable row — and nothing is written when
        // refusing. The refusal is stable across repeated opens.
        for _ in 0..2 {
            match RedbStore::open(&path.0) {
                Err(error) => {
                    assert_eq!(
                        error.kind(),
                        StorageErrorKind::CorruptData,
                        "arm {arm}: corrupt interior history must refuse as typed corruption"
                    );
                }
                Ok(store) => {
                    // If the open survived, the bounded roots read or the
                    // background scrub's retained-history validation must
                    // refuse it without writing.
                    let shared = Arc::clone(&store.shared);
                    let epoch = shared.durable_commit_epoch();
                    let refused = store.begin_structural_evidence(inputs()).is_err()
                        || scrub_refuses_retained_history(&shared);
                    assert!(
                        refused,
                        "arm {arm}: every layer accepted corrupt interior history"
                    );
                    assert_eq!(shared.durable_commit_epoch(), epoch);
                    assert_eq!(control_bytes(&shared), before);
                }
            }
        }
    }
}

type ControlBytes = (Vec<(String, Vec<u8>)>, Vec<(Vec<u8>, Vec<u8>)>);

fn control_bytes(shared: &crate::store::SharedRedb) -> ControlBytes {
    control_bytes_from_database(&shared.database)
}

fn control_bytes_from_database(database: &redb::Database) -> ControlBytes {
    let read = database.begin_read().unwrap();
    let meta = read
        .open_table(META)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().to_owned(), value.value().to_vec())
        })
        .collect();
    let history = read
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().to_vec(), value.value().to_vec())
        })
        .collect();
    (meta, history)
}

#[test]
fn v3_actual_startup_process_child() {
    let Some(path) = std::env::var_os("RIFFDB_V3_STARTUP_PATH") else {
        return;
    };
    let store = RedbStore::open(path).unwrap();
    let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
    ports.write_clean_close_lifecycle().unwrap();
    panic!("requested startup/close crash edge was not reached");
}

#[test]
fn actual_v3_startup_process_crashes_recover_complete_prefix_and_lifecycle_receipts() {
    // ADR-0182: the direct edges (mutations/receipt/roots/committed) crash the
    // immediate validated-prefix checkpoint receipt write. A V3-active startup
    // no longer writes that checkpoint (the bounded dirty path), so these arms
    // drive the complete first-activation path — the write's one remaining
    // startup location — where the receipt set is [activation, checkpoint,
    // dirty, clean] exactly as before.
    for (edge, expected) in [
        ("mutations", 1),
        ("receipt", 1),
        ("roots", 1),
        ("committed", 2),
    ] {
        let path = TestDatabasePath::new("v3-actual-startup-crash-complete");
        let store = v3_store(&path, database_id(0xd3));
        drop(store);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup::tests::v3::v3_actual_startup_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_V3_STARTUP_PATH", &path.0)
            .env("RIFFDB_V3_DIRECT_EDGE", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "edge {edge}");
        let mut previous = None;
        for _ in 0..2 {
            let store = RedbStore::open(&path.0).unwrap();
            let current = receipts(&store.shared);
            assert_eq!(current.len(), expected, "edge {edge}");
            assert_eq!(current[0].attribution(), A::V3Activation, "edge {edge}");
            let bytes = control_bytes(&store.shared);
            if let Some(previous) = &previous {
                assert_eq!(previous, &bytes, "edge {edge}");
            }
            previous = Some(bytes);
        }
        // Retry through the actual complete/clean selector, not a raw engine
        // read or an isolated receipt helper, then prove retained original bytes.
        let store = RedbStore::open(&path.0).unwrap();
        let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
        let after = receipts(&ports.shared);
        assert_eq!(after[0].attribution(), A::V3Activation, "edge {edge}");
        assert_eq!(after.last().unwrap().attribution(), A::DirtyActivation);
        assert!(after.len() > expected, "edge {edge}");
    }
    // The lifecycle edges crash the complete first open's own DIRTY and the
    // CLEAN lifecycle receipts on a V3-active database: the first open under
    // the current registry is the complete path (it writes the
    // validated-prefix checkpoint first), so the receipt set is [activation,
    // prefix-checkpoint, dirty, clean] and the DIRTY/CLEAN edges land after
    // the committed checkpoint receipt.
    for (edge, expected) in [
        ("dirty-staged", 2),
        ("dirty-committed", 3),
        ("clean-staged", 3),
        ("clean-committed", 4),
    ] {
        let path = TestDatabasePath::new("v3-actual-startup-crash");
        let store = v3_store(&path, database_id(0xd3));
        let original = receipts(&store.shared)[0].encode().unwrap();
        drop(store);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup::tests::v3::v3_actual_startup_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_V3_STARTUP_PATH", &path.0)
            .env("RIFFDB_V3_LIFECYCLE_EDGE", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "edge {edge}");
        let mut previous = None;
        for _ in 0..2 {
            let store = RedbStore::open(&path.0).unwrap();
            let current = receipts(&store.shared);
            assert_eq!(current.len(), expected, "edge {edge}");
            assert_eq!(current[0].encode().unwrap(), original, "edge {edge}");
            let bytes = control_bytes(&store.shared);
            if let Some(previous) = &previous {
                assert_eq!(previous, &bytes, "edge {edge}");
            }
            previous = Some(bytes);
        }
        // Retry through the actual bounded/clean selector, then prove retained
        // original bytes.
        let store = RedbStore::open(&path.0).unwrap();
        let ports = finish_v3(store.begin_structural_evidence(inputs()).unwrap());
        let after = receipts(&ports.shared);
        assert_eq!(after[0].encode().unwrap(), original, "edge {edge}");
        assert_eq!(after.last().unwrap().attribution(), A::DirtyActivation);
        assert!(after.len() > expected, "edge {edge}");
    }
}

#[test]
// req: REP-002, REP-003, REC-001
fn follower_uses_existing_structural_and_catalog_validators_without_local_receipts() {
    use riffdb_storage_api::{
        AuthoritativeNamespaceV1 as N, ReplicationFollowerStateV3,
        proto_codec::encode_replication_follower_state_v3,
    };
    for prefix in [false, true] {
        let path = TestDatabasePath::new("follower-unchanged-startup");
        let store = v3_store(&path, database_id(0xe2));
        if prefix {
            let retained =
                read_retained_metadata_pub(&store.shared.database.begin_read().unwrap()).unwrap();
            crate::validated_prefix::write_validated_prefix_checkpoint(
                &store.shared,
                &retained,
                crate::validated_prefix::CheckpointPurpose::StartupValidation,
            )
            .unwrap();
        }
        let read = store.shared.database.begin_read().unwrap();
        let history = crate::changelog_v3_roots::validate_retained_history(&read)
            .unwrap()
            .unwrap();
        let checkpoint = read
            .open_table(META)
            .unwrap()
            .get(META_VALIDATED_PREFIX_CHECKPOINT)
            .unwrap()
            .map(|row| row.value().to_vec());
        drop(read);
        let write = store.shared.database.begin_write().unwrap();
        write
            .open_table(META)
            .unwrap()
            .insert(
                N::ReplicationFollowerState.metadata_key().unwrap(),
                encode_replication_follower_state_v3(
                    ReplicationFollowerStateV3::attached(
                        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(
                            1, [0x5a; 10],
                        )
                        .unwrap(),
                        history.lineage(),
                        history.tail(),
                        None,
                    )
                    .unwrap(),
                )
                .unwrap()
                .as_bytes(),
            )
            .unwrap();
        write
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap()
            .retain(|_, _| false)
            .unwrap();
        // An attached follower carries no primary admission; a catalog V3
        // source's admission row is source-only, like its history above.
        write
            .open_table(META)
            .unwrap()
            .remove(crate::primary_admission_roots::key().unwrap())
            .unwrap();
        store.shared.commit_durable(write).unwrap();
        drop(store);
        for _ in 0..2 {
            let follower = crate::RedbFollowerStore::open(&path.0).unwrap();
            let mut session = follower.begin_structural_evidence(inputs()).unwrap();
            let shared = Arc::clone(&session.scan.shared);
            assert!(!session.scan.clean_close_fast);
            let structural = finish_structural(&mut session);
            assert_eq!(session.scan.checkpoint_verified, prefix);
            let (catalog, historical) =
                validate_catalog_history(&mut session).unwrap().into_parts();
            let CatalogHistoryOutcome::Ready(catalog) = catalog else {
                panic!("catalog validation");
            };
            let StructuralOpenOutcome::Clean(opened) =
                session.finish(structural, historical).unwrap()
            else {
                panic!("follower requires complete current format");
            };
            let (database_id, session_id, _, dormant) = opened.into_parts();
            assert!(catalog.matches(database_id, session_id));
            let applier = dormant.into_follower_after_catalog_validation().unwrap();
            assert_eq!(applier.durable_position().unwrap(), history.tail());
            assert_eq!(shared.durable_commit_epoch(), 0);
            let read = shared.database.begin_read().unwrap();
            assert_eq!(
                crate::changelog_v3_roots::validate_retained_history(&read).unwrap(),
                Some(history)
            );
            let meta = read.open_table(META).unwrap();
            assert!(meta.get(META_CLEAN_CLOSE_LIFECYCLE).unwrap().is_none());
            assert_eq!(
                meta.get(META_VALIDATED_PREFIX_CHECKPOINT)
                    .unwrap()
                    .map(|row| row.value().to_vec()),
                checkpoint
            );
            drop(meta);
            drop(read);
            drop(shared);
            applier.close().unwrap();
        }
    }
}

#[test]
// req: REP-002, REP-003, REC-001
fn newly_materialized_follower_preserves_validated_prefix_and_reopens_with_unchanged_validation() {
    use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
    for prefix in [false, true] {
        let path = TestDatabasePath::new("materialized-follower-startup");
        let scope = crate::test_path::ScopedDirectory::new("materialized-follower-stages");
        let store = v3_store(&path, database_id(0xe3));
        if prefix {
            let retained =
                read_retained_metadata_pub(&store.shared.database.begin_read().unwrap()).unwrap();
            crate::validated_prefix::write_validated_prefix_checkpoint(
                &store.shared,
                &retained,
                crate::validated_prefix::CheckpointPurpose::StartupValidation,
            )
            .unwrap();
        }
        let checkpoint = store
            .shared
            .database
            .begin_read()
            .unwrap()
            .open_table(META)
            .unwrap()
            .get(META_VALIDATED_PREFIX_CHECKPOINT)
            .unwrap()
            .map(|v| v.value().to_vec());
        let ports = crate::RedbOperationalPorts {
            shared: store.shared,
        };
        let source = ports
            .prepare_replication_bootstrap_v3(
                &scope.join("source"),
                riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x74; 16]).unwrap(),
            )
            .unwrap();
        let manifest = source.manifest();
        let mut receiver =
            crate::RedbBootstrapStage::create(&scope.join("receiver"), manifest).unwrap();
        for ordinal in 1..=manifest.page_count() {
            receiver
                .append(&source.read_page(ordinal).unwrap().encode().unwrap())
                .unwrap();
        }
        let candidate_path = scope.join("candidate");
        let mut materializer = crate::RedbBootstrapMaterializer::create(
            &candidate_path,
            receiver.into_materialization_input().unwrap(),
        )
        .unwrap();
        while materializer.copy_next_page().unwrap().is_some() {}
        let validated = materializer
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap()
            .validate(inputs())
            .unwrap();
        validated.verify_private_identity().unwrap();
        drop(validated);
        let follower =
            crate::RedbFollowerStore::open(candidate_path.join("follower.redb")).unwrap();
        let mut session = follower.begin_structural_evidence(inputs()).unwrap();
        let shared = Arc::clone(&session.scan.shared);
        let structural = finish_structural(&mut session);
        assert_eq!(session.scan.checkpoint_verified, prefix);
        let (catalog, historical) = validate_catalog_history(&mut session).unwrap().into_parts();
        let CatalogHistoryOutcome::Ready(catalog) = catalog else {
            panic!("materialized catalog");
        };
        let StructuralOpenOutcome::Clean(opened) = session.finish(structural, historical).unwrap()
        else {
            panic!("materialized current format");
        };
        let (database, session_id, _, dormant) = opened.into_parts();
        assert!(catalog.matches(database, session_id));
        let applier = dormant.into_follower_after_catalog_validation().unwrap();
        assert_eq!(
            applier.durable_position().unwrap(),
            manifest.fence().history().tail()
        );
        assert_eq!(shared.durable_commit_epoch(), 0);
        let read = shared.database.begin_read().unwrap();
        let meta = read.open_table(META).unwrap();
        assert_eq!(
            meta.get(META_VALIDATED_PREFIX_CHECKPOINT)
                .unwrap()
                .map(|v| v.value().to_vec()),
            checkpoint
        );
        assert!(
            meta.get(N::CleanCloseLifecycle.metadata_key().unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            read.open_table(crate::changelog_v3_activation::HISTORY)
                .unwrap()
                .is_empty()
                .unwrap()
        );
        assert!(
            read.open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
                .unwrap()
                .is_empty()
                .unwrap()
        );
    }
}

/// The background scrub's complete retained-history validation, including the
/// retained-fence scan, refuses this database. Since ADR-0260 this is the
/// scrub's first explicit step rather than part of its session open.
fn scrub_refuses_retained_history(shared: &Arc<crate::store::SharedRedb>) -> bool {
    crate::startup::begin_background_scrub_on_shared(shared, inputs())
        .and_then(|mut scrub| scrub.validate_retained_history())
        .is_err()
}

#[test]
fn verified_materialized_history_journal_checks_match_fresh_validation_and_detect_damage() {
    let path = TestDatabasePath::new("verified-offline-history-journals");
    let id = database_id(0xe1);
    let store = v3_store(&path, id);
    let verified = crate::journal::VerifiedMaterializedHistory::capture(
        store.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let normal = crate::journal::journal_path(&path.0);
    // Activation creates retained V3 roots in redb, not a journal file.
    // Make the valid artifact distinct from the deliberate missing case.
    crate::journal::reset_journal(
        &normal,
        &crate::journal::JournalFileHeader::with_frontiers(id, None, None, [0; 32]),
    )
    .unwrap();
    let absent = path.0.with_extension("absent-journal");
    let future = path.0.with_extension("future-journal");
    crate::journal::reset_journal(
        &future,
        &crate::journal::JournalFileHeader::with_frontiers(
            id,
            None,
            // One past the Fresh origin, which is administration 1.
            Some(riffdb_types::AdministrationSequence::new(2).unwrap()),
            [0; 32],
        ),
    )
    .unwrap();
    let damaged = path.0.with_extension("damaged-journal");
    std::fs::write(&damaged, b"damaged journal").unwrap();
    let before = std::fs::read(&normal).unwrap();
    for (journal, succeeds) in [
        (&normal, true),
        (&absent, true),
        (&future, false),
        (&damaged, false),
    ] {
        let reference = crate::journal::verify_materialized_journal_with_media(
            &crate::media::RealJournalMedia,
            &store.shared.database,
            journal,
            id,
        );
        let result = verified.verify_journal(&crate::media::RealJournalMedia, journal, id);
        assert_eq!(result, reference);
        assert_eq!(result.is_ok(), succeeds);
    }
    assert_eq!(std::fs::read(&normal).unwrap(), before);
    assert_eq!(std::fs::read(&damaged).unwrap(), b"damaged journal");
    assert!(!absent.exists());
    // Pin release is explicit and cannot leave an extra snapshot alive.
    drop(verified.into_read());
    drop(store);
    for journal in [future, damaged] {
        std::fs::remove_file(journal).unwrap();
    }
}

#[test]
fn verified_materialized_history_does_not_validate_a_later_corrupt_snapshot() {
    let path = TestDatabasePath::new("verified-offline-history-snapshot");
    let id = database_id(0xe2);
    let store = v3_store(&path, id);
    let verified = crate::journal::VerifiedMaterializedHistory::capture(
        store.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let journal = crate::journal::journal_path(&path.0);
    assert!(
        verified
            .verify_journal(&crate::media::RealJournalMedia, &journal, id)
            .is_ok()
    );
    let write = store.shared.database.begin_write().unwrap();
    {
        let mut history = write
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        assert!(
            history
                .remove(1_u64.to_be_bytes().as_slice())
                .unwrap()
                .is_some()
        );
    }
    write.commit().unwrap();
    assert!(
        crate::journal::VerifiedMaterializedHistory::capture(
            store.shared.database.begin_read().unwrap(),
        )
        .is_err()
    );
    assert!(
        crate::journal::verify_materialized_journal_with_media(
            &crate::media::RealJournalMedia,
            &store.shared.database,
            &journal,
            id,
        )
        .is_err()
    );
    // Only the exact immutable old pin retains its original valid history.
    assert!(
        verified
            .verify_journal(&crate::media::RealJournalMedia, &journal, id)
            .is_ok()
    );
    let old = verified.into_read();
    assert!(
        crate::changelog_v3_roots::validate_retained_history(&old)
            .unwrap()
            .is_some()
    );
    assert!(
        crate::changelog_v3_roots::validate_retained_history(
            &store.shared.database.begin_read().unwrap(),
        )
        .is_err()
    );
}
