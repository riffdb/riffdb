//! Isolated applier transaction evidence; fixtures do not grant server readiness.
// req: REP-002, REP-003, REC-001
#[path = "store_follower_tests/batch.rs"]
mod batch;
#[path = "store_follower_tests/command_prefix.rs"]
mod command_prefix;
#[path = "store_follower_tests/epoch_step.rs"]
mod epoch_step;
#[path = "store_follower_tests/indexes.rs"]
mod indexes;
#[path = "store_follower_tests/journaled_transitions.rs"]
mod journaled_transitions;
#[path = "store_follower_tests/migration_cutover.rs"]
mod migration_cutover;
use super::*;
use riffdb_storage_api::{
    AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogFrameBindingV3, ChangelogFrameV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    LeadershipEpochV1, ReplicationFollowerStateV3,
    proto_codec::encode_replication_follower_state_v3,
};

fn fixture(path: &Path) -> ChangelogHistoryStateV3 {
    let mut store = RedbStore::open(path).unwrap();
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x76; 10]).unwrap();
    let history = store.initialize_fresh_v3_fixture(database_id).unwrap();
    store.attach_fresh_v3_follower_fixture(history).unwrap();
    history
}

fn frame(history: ChangelogHistoryStateV3, mutations: Vec<Vec<Mutation>>) -> Vec<u8> {
    frame_with_attribution(history, mutations, ChangelogAttributionV3::OutboxTransition)
}

fn frame_with_attribution(
    history: ChangelogHistoryStateV3,
    mutations: Vec<Vec<Mutation>>,
    attribution: ChangelogAttributionV3,
) -> Vec<u8> {
    let mut successor = history;
    let receipts = mutations
        .into_iter()
        .map(|mutations| {
            let tail = successor.tail();
            let receipt = AuthoritativeTransactionV3::new(
                AuthoritativeTransactionBindingV3 {
                    database_id: history.lineage().database_id(),
                    history_incarnation: 1,
                    predecessor: Some(tail.sequence()),
                    sequence: tail.sequence().checked_next().unwrap(),
                    predecessor_frontier: tail.frontier(),
                    covered_frontier: tail.frontier(),
                    prior_history_hash: tail.history_hash(),
                },
                attribution,
                mutations,
            )
            .unwrap();
            successor = successor.advance(&receipt).unwrap();
            receipt
        })
        .collect();
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            history.lineage().database_id(),
            1,
            1,
            history.lineage().catalog_digest(),
            history.tail().history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap()
}

fn isolated_applier(store: RedbFollowerStore) -> RedbFollowerApplier {
    // Only this module bypasses the separate structural/catalog proof join to
    // test physical transactions over deliberately opaque row values.
    RedbFollowerApplier::from_validated_shared(store.0.shared).unwrap()
}

fn require_follower_engine_repair(path: &Path) -> Vec<u8> {
    let mut bytes = std::fs::read(path).unwrap();
    assert_eq!(&bytes[..9], b"redb\x1a\x0a\xa9\x0d\x0a");
    assert_eq!(bytes[9] & 2, 0);
    bytes[9] = (bytes[9] | 2) & !4;
    std::fs::write(path, &bytes).unwrap();
    bytes
}

// req: REC-001, REC-006, END-001
#[test]
fn private_archive_follower_refuses_repair_before_replay_and_projection_preparation() {
    for needs_repair in [false, true] {
        let scope = crate::test_path::ScopedDirectory::new("private-archive-follower-repair");
        let path = scope.join("db.redb");
        let expected = fixture(&path);
        let damaged = needs_repair.then(|| require_follower_engine_repair(&path));
        let result = RedbFollowerStore::open_private_archive(&path);
        if let Some(damaged) = damaged {
            let refused = matches!(&result,
                Err(error) if error.kind() == StorageErrorKind::CorruptData);
            drop(result);
            assert!(refused, "private archive follower must abort native repair");
            assert_eq!(std::fs::read(&path).unwrap(), damaged);
        } else {
            let store = result.expect("healthy private archive follower remains supported");
            assert!(!store.0.shared.engine_repaired_at_open);
            let read = store.0.shared.database.begin_read().unwrap();
            assert_eq!(
                crate::changelog_v3_roots::read_checkpoint_roots(&read).unwrap(),
                Some(expected)
            );
        }
    }
}

// req: REP-003, REC-001, REC-006
#[test]
fn ordinary_published_follower_retains_engine_crash_recovery() {
    let scope = crate::test_path::ScopedDirectory::new("published-follower-engine-recovery");
    let path = scope.join("db.redb");
    let expected = fixture(&path);
    require_follower_engine_repair(&path);
    let store = RedbFollowerStore::open(&path).expect("published follower crash recovery");
    assert!(store.0.shared.engine_repaired_at_open);
    let read = store.0.shared.database.begin_read().unwrap();
    assert_eq!(
        crate::changelog_v3_roots::read_checkpoint_roots(&read).unwrap(),
        Some(expected)
    );
}

#[test]
fn follower_handle_refuses_source_state_and_never_exposes_source_activation() {
    let scope = crate::test_path::ScopedDirectory::new("follower-open");
    let path = scope.join("db.redb");
    assert!(RedbFollowerStore::open(&path).is_err());
    assert!(!path.exists());
    let mut source = RedbStore::open(&path).unwrap();
    source
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x76; 10]).unwrap(),
        )
        .unwrap();
    drop(source);
    assert!(RedbFollowerStore::open(&path).is_err());
    let attached = scope.join("attached.redb");
    let history = fixture(&attached);
    assert!(RedbStore::open(&attached).is_err());
    let follower = RedbFollowerStore::open(&attached).unwrap();
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(
            &follower.0.shared.database.begin_read().unwrap(),
        )
        .unwrap(),
        Some(history)
    );
    assert_eq!(follower.0.shared.durable_commit_epoch(), 0);
    let dormant = RedbDormantPorts {
        shared: follower.0.shared,
    };
    assert!(dormant.into_operational_after_catalog_validation().is_err());
}

#[test]
fn follower_frame_is_one_durable_transaction_and_repeated_receipts_are_read_only() {
    let scope = crate::test_path::ScopedDirectory::new("follower-atomic-frame");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let bytes = frame(
        history,
        vec![
            vec![Mutation::put(N::OutboxStatus, b"key", None, b"first").unwrap()],
            vec![Mutation::replace(N::OutboxStatus, b"key", b"first", b"second").unwrap()],
        ],
    );
    let mut applier = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
    let point = applier.apply_frame(&bytes).unwrap();
    assert_eq!(point.sequence().get(), history.tail().sequence().get() + 2);
    assert_eq!(applier.shared.durable_commit_epoch(), 1);
    assert_eq!(applier.apply_frame(&bytes).unwrap(), point);
    assert_eq!(applier.shared.durable_commit_epoch(), 1);
    assert_eq!(applier.journal_tail_position().unwrap(), point);
    let read = applier.shared.database.begin_read().unwrap();
    assert_eq!(
        read.open_table(OUTBOX_STATUS)
            .unwrap()
            .get(b"key".as_slice())
            .unwrap()
            .unwrap()
            .value(),
        b"second"
    );
    assert!(
        read.open_table(META)
            .unwrap()
            .get(META_CLEAN_CLOSE_LIFECYCLE)
            .unwrap()
            .is_none()
    );
    drop(read);
    applier.close().unwrap();
    let mut reopened = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
    assert_eq!(reopened.journal_tail_position().unwrap(), point);
    assert_eq!(reopened.apply_frame(&bytes).unwrap(), point);
    assert_eq!(reopened.shared.durable_commit_epoch(), 0);
}

#[test]
fn follower_late_predecessor_failure_aborts_all_rows_and_fuses_the_applier() {
    let scope = crate::test_path::ScopedDirectory::new("follower-aborted-frame");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let bytes = frame(
        history,
        vec![
            vec![Mutation::put(N::OutboxStatus, b"key", None, b"first").unwrap()],
            vec![Mutation::replace(N::OutboxStatus, b"key", b"wrong", b"second").unwrap()],
        ],
    );
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert!(applier.apply_frame(&bytes).is_err());
    assert_eq!(applier.shared.durable_commit_epoch(), 0);
    let read = applier.shared.database.begin_read().unwrap();
    assert!(
        read.open_table(OUTBOX_STATUS)
            .unwrap()
            .get(b"key".as_slice())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(&read).unwrap(),
        Some(history)
    );
    drop(read);
    assert!(applier.apply_frame(&frame(history, vec![vec![]])).is_err());
    drop(applier);
    let reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(reopened.journal_tail_position().unwrap(), history.tail());
}

#[test]
fn follower_apply_process_child() {
    let Some(path) = std::env::var_os("RIFFDB_FOLLOWER_APPLY_DATABASE") else {
        return;
    };
    let store =
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap();
    let history = crate::changelog_v3_roots::validate_retained_history(
        &store.0.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let bytes = frame(
        history,
        vec![
            vec![Mutation::put(N::OutboxStatus, b"key", None, b"first").unwrap()],
            vec![Mutation::replace(N::OutboxStatus, b"key", b"first", b"second").unwrap()],
        ],
    );
    let mut applier = isolated_applier(store);
    // An applied frame records its own acknowledgement, so the separate
    // acknowledgement transaction is exercised where it still runs: an open
    // that finds the applied point not yet recorded (ADR-0415 decision 3).
    if !std::env::var("RIFFDB_FOLLOWER_APPLY_EDGE")
        .is_ok_and(|edge| edge.starts_with("acknowledgement"))
    {
        applier.apply_frame(&bytes).unwrap();
    }
    applier.acknowledge_durable_position().unwrap();
    panic!("requested follower crash edge did not fire");
}

#[test]
fn follower_process_crashes_preserve_whole_frames_and_exact_retry_positions() {
    for edge in ["receipt", "roots", "committed"] {
        let scope = crate::test_path::ScopedDirectory::new("follower-frame-crash");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let bytes = frame(
            original,
            vec![
                vec![Mutation::put(N::OutboxStatus, b"key", None, b"first").unwrap()],
                vec![Mutation::replace(N::OutboxStatus, b"key", b"first", b"second").unwrap()],
            ],
        );
        let expected = riffdb_storage_api::ChangelogHistoryPointV3::from_receipt(
            ChangelogFrameV3::decode(&bytes)
                .unwrap()
                .receipts()
                .last()
                .unwrap(),
        )
        .unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::follower_tests::follower_apply_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_FOLLOWER_APPLY_DATABASE", &path)
            .env("RIFFDB_FOLLOWER_APPLY_EDGE", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "edge {edge}");
        for attempt in 0..3 {
            let mut applier = isolated_applier(
                RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened)
                    .unwrap(),
            );
            let committed = edge == "committed" || attempt > 0;
            assert_eq!(
                applier.journal_tail_position().unwrap(),
                if committed { expected } else { original.tail() }
            );
            let read = applier.shared.database.begin_read().unwrap();
            let table = read.open_table(OUTBOX_STATUS).unwrap();
            let row = table.get(b"key".as_slice()).unwrap();
            assert_eq!(
                row.as_ref().map(|row| row.value()),
                committed.then_some(b"second".as_slice())
            );
            drop(row);
            drop(table);
            drop(read);
            assert_eq!(applier.apply_frame(&bytes).unwrap(), expected);
            assert_eq!(applier.shared.durable_commit_epoch(), u64::from(!committed));
            applier.close().unwrap();
        }
    }
}

#[test]
// req: REP-004, REC-002
fn follower_acknowledgement_crashes_never_allocate_or_rewrite_source_receipts() {
    use riffdb_storage_api::proto_codec::decode_replication_follower_state_v3;
    for edge in ["acknowledgement", "acknowledgement-committed"] {
        let scope = crate::test_path::ScopedDirectory::new("follower-ack-crash");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::follower_tests::follower_apply_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_FOLLOWER_APPLY_DATABASE", &path)
            .env("RIFFDB_FOLLOWER_APPLY_EDGE", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "edge {edge}");
        for attempt in 0..3 {
            let mut applier = isolated_applier(
                RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened)
                    .unwrap(),
            );
            let read = applier.shared.database.begin_read().unwrap();
            let history = crate::changelog_v3_roots::validate_retained_history(&read)
                .unwrap()
                .unwrap();
            assert_eq!(history, original);
            let meta = read.open_table(META).unwrap();
            let row = meta
                .get(N::ReplicationFollowerState.metadata_key().unwrap())
                .unwrap()
                .unwrap();
            let (_, applied, acknowledged) = decode_replication_follower_state_v3(row.value())
                .unwrap()
                .value()
                .attached_state()
                .unwrap();
            assert_eq!(applied, history.tail());
            let committed = edge == "acknowledgement-committed" || attempt > 0;
            assert_eq!(acknowledged, committed.then_some(applied));
            let (observed_history, observed_state, _snapshot) =
                applier.capture_read_progress_snapshot().unwrap();
            assert_eq!(observed_history, history);
            assert_eq!(observed_state.attached_state().unwrap().1, applied);
            assert_eq!(observed_state.attached_state().unwrap().2, acknowledged);
            assert_eq!(applier.shared.durable_commit_epoch(), 0);
            drop(row);
            drop(meta);
            drop(read);
            assert_eq!(applier.acknowledge_durable_position().unwrap(), applied);
            assert_eq!(applier.acknowledge_durable_position().unwrap(), applied);
            assert_eq!(
                applier
                    .capture_read_progress_snapshot()
                    .unwrap()
                    .1
                    .attached_state()
                    .unwrap()
                    .2,
                Some(applied)
            );
            assert_eq!(applier.shared.durable_commit_epoch(), u64::from(!committed));
            let read = applier.shared.database.begin_read().unwrap();
            assert_eq!(
                crate::changelog_v3_roots::validate_retained_history(&read).unwrap(),
                Some(history)
            );
            drop(read);
            applier.close().unwrap();
        }
    }
}

#[test]
fn follower_refuses_substituted_frames_lineage_epoch_and_sequence_without_mutation() {
    for arm in 0..5 {
        let scope = crate::test_path::ScopedDirectory::new("follower-binding-refusal");
        let path = scope.join("db.redb");
        let history = fixture(&path);
        let original = frame(history, vec![vec![]]);
        let checked = ChangelogFrameV3::decode(&original).unwrap();
        let binding = checked.binding();
        let mut bytes = match arm {
            0 => {
                let mut bytes = original.clone();
                bytes[0] ^= 1;
                bytes
            }
            2 => ChangelogFrameV3::new(
                ChangelogFrameBindingV3::new(
                    binding.database_id(),
                    1,
                    1,
                    binding.catalog_digest(),
                    [0x88; 32],
                )
                .unwrap(),
                checked.receipts().to_vec(),
            )
            .unwrap()
            .encode()
            .unwrap(),
            3 => {
                let foreign = ChangelogLineageV3::new_with_catalog(
                    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x79; 10])
                        .unwrap(),
                    1,
                    LeadershipEpochV1::initial(),
                    riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
                )
                .unwrap();
                frame(
                    ChangelogHistoryStateV3::new_unstepped_for_test(
                        foreign,
                        history.anchor(),
                        history.tail(),
                        history.minimum_resume(),
                    )
                    .unwrap(),
                    vec![vec![]],
                )
            }
            _ => {
                let future = history.advance(&checked.receipts()[0]).unwrap();
                frame(future, vec![vec![]])
            }
        };
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert!(applier.apply_frame(&bytes).is_err(), "arm {arm}");
        assert_eq!(applier.shared.durable_commit_epoch(), 0);
        bytes.clear();
        assert!(applier.apply_frame(&original).is_err());
        drop(applier);
        let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert_eq!(applier.journal_tail_position().unwrap(), history.tail());
    }
}

#[test]
fn follower_consumer_port_preserves_durable_position_across_reconnect() {
    let scope = crate::test_path::ScopedDirectory::new("follower-consumer-port");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    let mut port: Box<dyn riffdb_storage_api::ChangelogFollowerApplyPortV3> = Box::new(applier);
    assert_eq!(port.resume_stream().unwrap(), original.tail());
    let bytes = frame(original, vec![vec![]]);
    let applied = port.apply_batch(&[&bytes]).unwrap();
    assert_eq!(port.acknowledge_durable_position().unwrap(), applied);
    assert_eq!(port.resume_stream().unwrap(), applied);
    let history = original
        .advance(&ChangelogFrameV3::decode(&bytes).unwrap().receipts()[0])
        .unwrap();
    let next = port.apply_batch(&[&frame(history, vec![vec![]])]).unwrap();
    assert_eq!(next.sequence(), applied.sequence().checked_next().unwrap());
    port.close().unwrap();
    let reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(reopened.journal_tail_position().unwrap(), next);
}

#[test]
fn follower_never_copies_or_materializes_source_history_rows() {
    let scope = crate::test_path::ScopedDirectory::new("follower-source-only-history");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let bytes = frame(original, vec![vec![]]);
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    applier.apply_frame(&bytes).unwrap();
    let read = applier.shared.database.begin_read().unwrap();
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

#[test]
fn empty_history_requires_exact_attached_progress_and_no_source_controls() {
    use riffdb_storage_api::proto_codec::encode_replication_source_hold_v1;
    for arm in 0..5 {
        let scope = crate::test_path::ScopedDirectory::new("follower-empty-history-refusal");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let database = Database::open(&path).unwrap();
        let write = database.begin_write().unwrap();
        match arm {
            0 => {
                write
                    .open_table(META)
                    .unwrap()
                    .remove(N::ReplicationFollowerState.metadata_key().unwrap())
                    .unwrap();
            }
            1 | 2 => {
                let state = if arm == 1 {
                    ReplicationFollowerStateV3::detached(
                        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(
                            1, [0x5a; 10],
                        )
                        .unwrap(),
                    )
                } else {
                    let point = riffdb_storage_api::ChangelogHistoryPointV3::new(
                        original.tail().sequence(),
                        [0x99; 32],
                        original.tail().frontier(),
                    );
                    ReplicationFollowerStateV3::attached(
                        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(
                            1, [0x5a; 10],
                        )
                        .unwrap(),
                        original.lineage(),
                        point,
                        None,
                    )
                    .unwrap()
                };
                write
                    .open_table(META)
                    .unwrap()
                    .insert(
                        N::ReplicationFollowerState.metadata_key().unwrap(),
                        encode_replication_follower_state_v3(state)
                            .unwrap()
                            .as_bytes(),
                    )
                    .unwrap();
            }
            3 => {
                let hold = riffdb_storage_api::ReplicationSourceHoldV1::new(
                    riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x21; 16]).unwrap(),
                    riffdb_storage_api::ReplicationSourceHoldKindV1::Bootstrap,
                    original.lineage(),
                    original.tail(),
                );
                write
                    .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
                    .unwrap()
                    .insert(
                        hold.storage_key().as_slice(),
                        encode_replication_source_hold_v1(hold).unwrap().as_bytes(),
                    )
                    .unwrap();
            }
            _ => {
                write
                    .open_table(META)
                    .unwrap()
                    .insert(META_CLEAN_CLOSE_LIFECYCLE, b"source certificate".as_slice())
                    .unwrap();
            }
        }
        write.commit().unwrap();
        assert!(
            crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
                .is_err(),
            "arm {arm}"
        );
        drop(database);
        assert!(RedbFollowerStore::open(&path).is_err(), "arm {arm}");
    }
}

#[test]
fn durable_applied_hash_rejects_changed_retry_payload_after_restart() {
    let scope = crate::test_path::ScopedDirectory::new("follower-retry-hash");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let bytes = frame(
        original,
        vec![vec![
            Mutation::put(N::OutboxStatus, b"key", None, b"real").unwrap(),
        ]],
    );
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    let applied = applier.apply_frame(&bytes).unwrap();
    applier.close().unwrap();
    let changed = frame(
        original,
        vec![vec![
            Mutation::put(N::OutboxStatus, b"key", None, b"substituted").unwrap(),
        ]],
    );
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert!(applier.apply_frame(&changed).is_err());
    assert_eq!(applier.shared.durable_commit_epoch(), 0);
    drop(applier);
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(applier.apply_frame(&bytes).unwrap(), applied);
    assert_eq!(applier.shared.durable_commit_epoch(), 0);
}

// req: EXP-006, EXP-007, EXP-009, REP-003
#[test]
fn follower_export_ledger_applies_complete_prefix_and_survives_exact_retry_restart() {
    use riffdb_storage_api::{
        ApplicationExportLedgerPrefixV1, ApplicationExportPageCommitmentV1,
        ApplicationExportPageOrdinalV1, StoredApplicationExportOperationV2,
        encode_application_export_operation_v2, encode_application_export_page_commitment_v1,
    };
    use riffdb_types::{
        ApplicationExportClassV1, ApplicationExportOperationId, ApplicationExportPageHash,
        ContractLineage,
    };
    let scope = crate::test_path::ScopedDirectory::new("follower-export-ledger");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let operation =
        ApplicationExportOperationId::from_unix_milliseconds_and_random(1, [0x29; 10]).unwrap();
    let binding = b"exact immutable operation binding".to_vec();
    let prefix = ApplicationExportLedgerPrefixV1::genesis(operation, &binding).unwrap();
    let initial = StoredApplicationExportOperationV2::new(
        operation,
        ContractLineage::new("ExportLedger").unwrap(),
        binding.clone(),
        b"accepted".to_vec(),
        prefix,
    )
    .unwrap();
    let page = ApplicationExportPageCommitmentV1::new(
        operation,
        ApplicationExportPageOrdinalV1::new(1).unwrap(),
        ApplicationExportClassV1::Entity,
        ApplicationExportPageHash::from_bytes([0x31; 32]),
        1,
        64,
    )
    .unwrap();
    let encoded_page = encode_application_export_page_commitment_v1(&page).unwrap();
    let prefix = prefix
        .advance(
            &page,
            page.canonical_key().len() + encoded_page.as_bytes().len(),
        )
        .unwrap();
    let next = StoredApplicationExportOperationV2::new(
        operation,
        initial.lineage().clone(),
        binding,
        b"exporting".to_vec(),
        prefix,
    )
    .unwrap();
    let old = encode_application_export_operation_v2(&initial).unwrap();
    let new = encode_application_export_operation_v2(&next).unwrap();
    let bytes = frame_with_attribution(
        history,
        vec![
            vec![
                Mutation::put(
                    N::ApplicationExportOperations,
                    operation.as_bytes(),
                    None,
                    old.as_bytes(),
                )
                .unwrap(),
            ],
            vec![
                Mutation::replace(
                    N::ApplicationExportOperations,
                    operation.as_bytes(),
                    old.as_bytes(),
                    new.as_bytes(),
                )
                .unwrap(),
                Mutation::put(
                    N::ApplicationExportPageCommitments,
                    &page.canonical_key(),
                    None,
                    encoded_page.as_bytes(),
                )
                .unwrap(),
            ],
        ],
        ChangelogAttributionV3::ApplicationExportOperation,
    );
    let mut applier = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
    let point = applier.apply_frame(&bytes).unwrap();
    assert_eq!(applier.shared.durable_commit_epoch(), 1);
    assert_eq!(applier.apply_frame(&bytes).unwrap(), point);
    assert_eq!(applier.shared.durable_commit_epoch(), 1);
    applier.close().unwrap();
    let mut applier = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
    assert_eq!(applier.apply_frame(&bytes).unwrap(), point);
    assert_eq!(applier.shared.durable_commit_epoch(), 0);
    let read = applier.shared.database.begin_read().unwrap();
    crate::application_export_ledger::inspect_head(&read, operation.as_bytes(), new.as_bytes())
        .unwrap();
    let heads = read
        .open_table(crate::layout::APPLICATION_EXPORT_OPERATIONS)
        .unwrap();
    assert_eq!(
        heads
            .get(operation.as_bytes().as_slice())
            .unwrap()
            .unwrap()
            .value(),
        new.as_bytes()
    );
    let pages = read
        .open_table(crate::layout::APPLICATION_EXPORT_PAGE_COMMITMENTS)
        .unwrap();
    assert_eq!(
        pages
            .get(page.canonical_key().as_slice())
            .unwrap()
            .unwrap()
            .value(),
        encoded_page.as_bytes()
    );
}

// req: REP-002, REP-005
#[test]
fn standard_follower_drain_journal_bypasses_checkpoint_pacing_immediately() {
    let scope = crate::test_path::ScopedDirectory::new("follower-drain-bypasses-pacing");
    let path = scope.join("db.redb");
    let mut chain = batch::Chain::new(fixture(&path));
    let first_bytes = chain.frame(vec![vec![
        Mutation::put(N::OutboxStatus, b"k1", None, b"v1").unwrap(),
    ]]);
    let p1_expected = chain.history.tail();
    let second_bytes = chain.frame(vec![vec![
        Mutation::put(N::OutboxStatus, b"k2", None, b"v2").unwrap(),
    ]]);
    let p2_expected = chain.history.tail();

    let mut applier = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Standard).unwrap(),
    );
    let p1 = applier.apply_frame(&first_bytes).unwrap();
    assert_eq!(p1, p1_expected);
    applier.drain_journal().unwrap();
    assert_eq!(applier.materialized_position().unwrap(), p1);

    // Immediately apply a second batch within the 50 ms inter-checkpoint
    // pacing interval: `drain_journal()` must wake the worker immediately
    // without sleeping out the pacing window (ADR-0422 Amendment 1 decision 2).
    let p2 = applier.apply_frame(&second_bytes).unwrap();
    assert_eq!(p2, p2_expected);
    let before_drain = std::time::Instant::now();
    applier.drain_journal().unwrap();
    let elapsed = before_drain.elapsed();
    assert_eq!(applier.materialized_position().unwrap(), p2);
    assert!(
        elapsed < std::time::Duration::from_millis(45),
        "drain_journal waited for checkpoint pacing instead of bypassing it immediately: {elapsed:?}"
    );
    applier.close().unwrap();
}
