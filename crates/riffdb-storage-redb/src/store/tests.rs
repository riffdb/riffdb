use std::num::NonZeroU16;

use riffdb_types::{CommitSequence, EventId};

use super::*;

include!("async_checkpoint_retry_tests.rs");

// These legacy migration fixtures stop at dormant open. Their terminal registry
// is PRE_V3_REGISTRY; only a separate complete startup/catalog join activates V3.

/// Admitted background construction completes while its caller retains the
/// original live read. Pending refuses immediately; an explicit completion
/// predicate then proves the ancillary handoff does not wait on that reader.
// req: TXN-042, STO-032
#[test]
fn background_locator_construction_completes_under_the_callers_live_read_transaction() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let scope = crate::test_path::ScopedDirectory::new("warm-under-live-read");
        let path = scope.join("db.redb");
        let mut store = RedbStore::open(&path).expect("open");
        let database_id = DatabaseId::from_bytes({
            let mut bytes = [0x33; 16];
            bytes[6] = 0x71;
            bytes[8] = 0xa1;
            bytes
        })
        .expect("database");
        store.initialize_database(database_id).expect("initialize");
        {
            let mut frontier = store
                .shared
                .durable_read_frontier
                .write()
                .expect("durable read frontier lock");
            *frontier = Some(
                store
                    .shared
                    .capture_checkpoint_root()
                    .expect("actual engine-owned durable frontier"),
            );
        }
        drop(
            store
                .shared
                .journal_runtime()
                .expect("initialise the journal runtime"),
        );
        assert!(
            store
                .shared
                .journal_runtime
                .lock()
                .expect("journal runtime lock")
                .is_some(),
            "a live journal runtime is what makes the barrier take begin_write; \
                 without it this arm degrades to the no-write path"
        );
        assert!(
            matches!(
                *store
                    .shared
                    .transient_indexes
                    .read()
                    .expect("transient index lock"),
                TransientIndexState::Dormant
            ),
            "the arm must start from a cold index or it warms nothing"
        );

        // The caller's read transaction, held across the whole warm.
        let read = store
            .shared
            .begin_composite_operational_read()
            .expect("caller read access");
        assert!(
            store.shared.owns_current_locator_source(&read),
            "the caller retains the actual engine-owned source being warmed"
        );
        let pending = store
            .shared
            .ensure_transient_indexes_ready()
            .expect_err("pending construction refuses without a synchronous population walk");
        assert_eq!(pending.kind(), StorageErrorKind::Unavailable);
        read.locator_capability()
            .wait_for_builder_for_test()
            .expect("background construction completes under a live read transaction");
        store
            .shared
            .ensure_transient_indexes_ready()
            .expect("complete ancillary handoff");
        assert!(
            matches!(
                *store
                    .shared
                    .transient_indexes
                    .read()
                    .expect("transient index lock"),
                TransientIndexState::Ready(_)
            ),
            "the warm must publish a populated index"
        );
        drop(read);
        sender.send(()).expect("report completion");
    });
    receiver
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect(
            "warming must not block on the caller's live read transaction; \
                 a timeout here is a deadlock, not a slow machine",
        );
    worker.join().expect("worker thread");
}

#[test]
fn async_checkpoint_starts_half_full_and_reserves_one_maximum_physical_frame() {
    assert_eq!(JOURNAL_CHECKPOINT_START_TRANSITIONS, 32_768);
    assert_eq!(JOURNAL_CHECKPOINT_START_BYTES, 128 * 1024 * 1024);
    assert_eq!(JOURNAL_CHECKPOINT_START_OVERLAY_BYTES, 128 * 1024 * 1024);
    assert_eq!(
        JOURNAL_STAGE_OVERLAY_MAX_PREDECESSOR_BYTES,
        192 * 1024 * 1024
    );
    let maximum_frame = crate::journal::extent_frame_bytes(crate::journal::MAX_JOURNAL_FRAME_BYTES)
        .expect("maximum physical frame");
    let start_physical =
        journal_checkpoint_start_physical_bytes().expect("physical start watermark");
    assert_eq!(
        start_physical.checked_add(maximum_frame),
        Some(crate::journal::EXTENT_DATA_BYTES)
    );
}

#[test]
fn command_fence_drains_for_direct_commits_and_pending_checkpoint_installation() {
    assert!(!command_fence_requires_pipeline_drain(true, false));
    assert!(command_fence_requires_pipeline_drain(false, false));
    assert!(command_fence_requires_pipeline_drain(true, true));
    assert!(command_fence_requires_pipeline_drain(false, true));
}

#[test]
fn journal_capacity_turns_checkpoint_headroom_into_backpressure_boundary() {
    let exact = JournalCapacityCharge {
        checkpoint_transitions: 32_768,
        checkpoint_bytes: 128 * 1024 * 1024,
        suffix_transitions: 32_767,
        suffix_bytes: 128 * 1024 * 1024 - 1,
        // One 4 KiB frame and the one-page footer then indexing it fit
        // exactly (ADR-0417 Amendment 1).
        suffix_physical_bytes: crate::journal::EXTENT_DATA_BYTES - 2 * 4_096,
        extent_frames: 0,
        unpublished_transitions: 0,
        unpublished_bytes: 0,
    };
    assert!(exact.admits(1, 1, 4_096));
    assert!(!exact.admits(2, 1, 4_096));
    assert!(!exact.admits(1, 2, 4_096));
    assert!(!exact.admits(1, 1, 4_097));

    let unpublished = JournalCapacityCharge {
        checkpoint_transitions: 0,
        checkpoint_bytes: 0,
        suffix_transitions: 0,
        suffix_bytes: 0,
        suffix_physical_bytes: 0,
        extent_frames: 0,
        unpublished_transitions: crate::journal::MAX_JOURNAL_TRANSITIONS,
        unpublished_bytes: crate::journal::MAX_JOURNAL_FRAME_BYTES,
    };
    assert!(!unpublished.admits(1, 1, 4_096));
}

#[test]
fn durability_epoch_totals_accept_exact_bounds_and_reject_each_successor() {
    let one = riffdb_storage_api::StagedBatchMetrics::new(NonZeroU16::MIN, 1, 1)
        .expect("one-command metrics");
    assert_eq!(
        checked_epoch_totals(
            riffdb_storage_api::MAX_STAGED_COMMANDS - 1,
            riffdb_storage_api::MAX_STAGED_WRITE_BYTES - 1,
            riffdb_storage_api::MAX_STAGED_WRITE_BYTES - 1,
            1,
            one,
        )
        .expect("exact epoch bounds"),
        (
            riffdb_storage_api::MAX_STAGED_COMMANDS,
            riffdb_storage_api::MAX_STAGED_WRITE_BYTES,
            riffdb_storage_api::MAX_STAGED_WRITE_BYTES,
        )
    );
    assert_eq!(
        checked_epoch_totals(riffdb_storage_api::MAX_STAGED_COMMANDS, 0, 0, 1, one,)
            .expect_err("command successor exceeds epoch")
            .kind(),
        StorageErrorKind::LimitExceeded
    );
    assert_eq!(
        checked_epoch_totals(0, riffdb_storage_api::MAX_STAGED_WRITE_BYTES, 0, 1, one,)
            .expect_err("semantic successor exceeds epoch")
            .kind(),
        StorageErrorKind::LimitExceeded
    );
    assert_eq!(
        checked_epoch_totals(0, 0, riffdb_storage_api::MAX_STAGED_WRITE_BYTES, 1, one,)
            .expect_err("encoded successor exceeds epoch")
            .kind(),
        StorageErrorKind::LimitExceeded
    );
}

#[test]
fn dropping_pristine_durability_epoch_is_a_proven_safe_cancellation() {
    let path = TestDatabasePath::new("empty-epoch-cancellation");
    let mut store = RedbStore::open(&path.0).expect("open store");
    store
        .initialize_database(database_id(0x31))
        .expect("initialize store");
    let ports = RedbDormantPorts {
        shared: store.shared,
    }
    .into_operational_after_catalog_validation()
    .expect("activate ports");

    let epoch = ports.begin_deferred_epoch().expect("begin pristine epoch");
    assert!(!epoch.has_unpublished_state());
    drop(epoch);

    ports
        .begin_write()
        .expect("pristine cancellation must not fence later writes")
        .abort()
        .expect("abort probe write");
    assert!(
        ports
            .pending_outbox_page(None, 1)
            .expect("pristine cancellation keeps transient indexes usable")
            .0
            .is_empty()
    );
}

#[test]
fn dropping_nonempty_durability_epoch_remains_fail_closed() {
    let path = TestDatabasePath::new("nonempty-epoch-drop");
    let mut store = RedbStore::open(&path.0).expect("open store");
    store
        .initialize_database(database_id(0x32))
        .expect("initialize store");
    let ports = RedbDormantPorts {
        shared: store.shared,
    }
    .into_operational_after_catalog_validation()
    .expect("activate ports");

    let mut epoch = ports.begin_deferred_epoch().expect("begin epoch");
    epoch.command_count = 1;
    assert!(epoch.has_unpublished_state());
    drop(epoch);

    let error = match ports.begin_write() {
        Ok(_) => panic!("nonempty dropped epoch must fence later writes"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), StorageErrorKind::Unavailable);
    assert_eq!(
        ports
            .pending_outbox_page(None, 1)
            .expect_err("nonempty dropped epoch invalidates transient indexes")
            .kind(),
        StorageErrorKind::Unavailable
    );
}

/// Whole-directory scope: the database and every side file it grows
/// (journal, checkpoint, spare, durable-format marker, …) live in one
/// [`crate::test_path::ScopedDirectory`] removed on drop — pass, fail, or
/// panic — so cleanup never depends on a hand-maintained file list.
struct TestDatabasePath(
    PathBuf,
    // Held only so `Drop` removes the whole scope.
    #[expect(
        dead_code,
        reason = "RAII guard keeps scoped test directory alive until Drop"
    )]
    crate::test_path::ScopedDirectory,
);

impl TestDatabasePath {
    fn new(label: &str) -> Self {
        let scope = crate::test_path::ScopedDirectory::new(label);
        Self(scope.join("db.redb"), scope)
    }
}

fn database_id(seed: u8) -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
        .expect("valid deterministic UUIDv7")
}

#[test]
fn open_publishes_current_marker_and_refuses_unmarked_existing_bytes() {
    let current_path = TestDatabasePath::new("format-marker-current");
    drop(RedbStore::open(&current_path.0).expect("open new current database"));
    assert_eq!(
        crate::preflight_durable_format_path(&current_path.0),
        Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
    );

    let predecessor_path = TestDatabasePath::new("format-marker-predecessor");
    let predecessor_bytes = b"predecessor bytes remain unchanged";
    std::fs::write(&predecessor_path.0, predecessor_bytes).expect("write predecessor bytes");
    let error = match RedbStore::open(&predecessor_path.0) {
        Ok(_) => panic!("predecessor needs upgrade"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), StorageErrorKind::IncompatibleFormat);
    assert_eq!(
        std::fs::read(&predecessor_path.0).expect("read predecessor"),
        predecessor_bytes
    );
    assert!(!crate::durable_format_marker_path(&predecessor_path.0).exists());
}

#[test]
fn application_commit_profile_defaults_to_standard_and_can_be_hardened() {
    let standard_path = TestDatabasePath::new("standard-commit-profile");
    let standard = RedbStore::open(&standard_path.0).expect("open standard store");
    assert_eq!(
        standard.shared.application_commit_profile,
        RedbCommitProfile::Standard
    );
    assert!(!standard.shared.application_commit_profile.uses_two_phase());

    let hardened_path = TestDatabasePath::new("hardened-commit-profile");
    let hardened =
        RedbStore::open_with_commit_profile(&hardened_path.0, RedbCommitProfile::Hardened)
            .expect("open hardened store");
    assert_eq!(
        hardened.shared.application_commit_profile,
        RedbCommitProfile::Hardened
    );
    assert!(hardened.shared.application_commit_profile.uses_two_phase());
}

#[test]
fn empty_initialize_probe_and_reopen_preserve_one_database_identity() {
    let path = TestDatabasePath::new("identity");
    let expected = database_id(0x11);
    {
        let mut store = RedbStore::open(&path.0).expect("open empty store");
        assert_eq!(
            store.probe_database_identity().expect("probe empty store"),
            DatabaseIdentityProbe::NeedsInitialization
        );
        assert_eq!(
            store
                .initialize_database(expected)
                .expect("initialize database"),
            DatabaseInitializationResult::Installed(expected)
        );
        assert_eq!(
            store.probe_database_identity().expect("probe identity"),
            DatabaseIdentityProbe::Existing(expected)
        );
    }

    let reopened = RedbStore::open(&path.0).expect("reopen database");
    assert_eq!(
        reopened
            .probe_database_identity()
            .expect("probe reopened identity"),
        DatabaseIdentityProbe::Existing(expected)
    );
}

#[test]
fn current_format_rejects_unknown_compact_identity_before_probe() {
    let path = TestDatabasePath::new("unknown-compact-tag");
    let mut store = RedbStore::open(&path.0).expect("open empty store");
    store
        .initialize_database(database_id(0x1a))
        .expect("initialize current database");
    let transaction = store
        .shared
        .database
        .begin_write()
        .expect("begin corruption fixture");
    let mut metadata = transaction.open_table(META).expect("open metadata");
    let mut identity = metadata
        .get(META_DATABASE_ID)
        .expect("read identity")
        .expect("identity exists")
        .value()
        .to_vec();
    identity[5] = u8::MAX;
    metadata
        .insert(META_DATABASE_ID, identity.as_slice())
        .expect("install unknown tag");
    drop(metadata);
    transaction.commit().expect("commit corruption fixture");
    drop(store);

    assert_eq!(
        RedbStore::open(&path.0)
            .expect_err("unknown compact identity must fail")
            .kind(),
        StorageErrorKind::IncompatibleFormat
    );
}

#[test]
fn initialization_recheck_returns_the_durable_winner() {
    let path = TestDatabasePath::new("winner");
    let mut first = RedbStore::open(&path.0).expect("open store");
    let mut second = first.reopen_for_test();
    let winner = database_id(0x22);
    let loser = database_id(0x33);

    assert_eq!(
        first.initialize_database(winner).expect("install winner"),
        DatabaseInitializationResult::Installed(winner)
    );
    assert_eq!(
        second.initialize_database(loser).expect("observe winner"),
        DatabaseInitializationResult::ConcurrentWinner(winner)
    );
}

#[test]
fn precommit_failure_is_proven_absent_and_postcommit_unknown_fences_writes() {
    let before_path = TestDatabasePath::new("before-commit");
    let before = RedbTestController::return_before_commit(RedbTestOperation::Initialization);
    let mut store = RedbStore::open_with_test_controller(&before_path.0, before)
        .expect("open controlled store");
    assert_eq!(
        store
            .initialize_database(database_id(0x44))
            .expect_err("injected precommit failure")
            .kind(),
        StorageErrorKind::Unavailable
    );
    assert_eq!(
        store.probe_database_identity().expect("probe after abort"),
        DatabaseIdentityProbe::NeedsInitialization
    );

    let after_path = TestDatabasePath::new("after-commit");
    let after = RedbTestController::return_unknown_after_commit(RedbTestOperation::Initialization);
    let mut store =
        RedbStore::open_with_test_controller(&after_path.0, after).expect("open controlled store");
    assert_eq!(
        store
            .initialize_database(database_id(0x55))
            .expect_err("injected uncertain response")
            .kind(),
        StorageErrorKind::CommitStatusUnknown
    );
    assert_eq!(
        store.probe_database_identity().expect("durable winner"),
        DatabaseIdentityProbe::Existing(database_id(0x55))
    );
    assert_eq!(
        store
            .initialize_database(database_id(0x66))
            .expect_err("fenced handle")
            .kind(),
        StorageErrorKind::Unavailable
    );

    drop(store);
    let reopened = RedbStore::open(&after_path.0).expect("reopen clears process-local fence");
    assert_eq!(
        reopened.probe_database_identity().expect("reopen identity"),
        DatabaseIdentityProbe::Existing(database_id(0x55))
    );
}

#[test]
fn postcommit_accelerator_failure_preserves_known_success_and_does_not_fence_core_writes() {
    let path = TestDatabasePath::new("postcommit-accelerator");
    let mut store = RedbStore::open(&path.0).expect("open store");
    store
        .initialize_database(database_id(0x77))
        .expect("initialize store");
    let dormant = RedbDormantPorts {
        shared: store.shared,
    };
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate ports");
    let event_id = EventId::new(CommitSequence::first(), 0);

    for _ in 0..2 {
        ports
            .begin_write()
            .expect("begin known-success transaction")
            .commit_for_with_delta(
                RedbTestOperation::CommandBatch,
                Some(TransientIndexDelta::PendingOutboxInserted(vec![event_id])),
            )
            .expect("confirmed engine commit remains known success");
    }
    assert_eq!(
        ports
            .pending_outbox_page(None, 1)
            .expect_err("duplicate delta degrades only the outbox accelerator")
            .kind(),
        StorageErrorKind::Unavailable
    );
    ports
        .begin_write()
        .expect("core writes remain unfenced")
        .abort()
        .expect("abort proof transaction");
}

fn empty_armed_ports(
    label: &str,
    seed: u8,
    controller: Option<RedbTestController>,
) -> (RedbOperationalPorts, TestDatabasePath) {
    let path = TestDatabasePath::new(label);
    let mut store = RedbStore::open(&path.0).expect("open store");
    store
        .initialize_database(database_id(seed))
        .expect("initialize store");
    drop(store);
    let store = match controller {
        Some(controller) => RedbStore::open_with_test_controller(&path.0, controller)
            .expect("reopen controlled fresh process"),
        None => RedbStore::open(&path.0).expect("reopen fresh process"),
    };
    let ports = RedbDormantPorts {
        shared: store.shared,
    }
    .into_operational_after_catalog_validation()
    .expect("activate ports");
    let access = ports.begin_write().expect("begin arm write");
    access.abort().expect("abort arm transaction");
    (ports, path)
}

// req: OUT-001, OUT-002, TXN-042, REC-004, STO-030, STO-032
#[test]
fn durable_root_capture_retries_the_engine_visible_before_identity_window() {
    let path = TestDatabasePath::new("durable-root-publication-seqlock");
    let mut store = RedbStore::open(&path.0).expect("open store");
    store
        .initialize_database(database_id(0x40))
        .expect("initialize store");
    drop(store);
    let (controller, schedule) = RedbTestController::pause_root_publication_after_engine_commit();
    let store = RedbStore::open_with_test_controller(&path.0, controller)
        .expect("reopen controlled process");
    let shared = Arc::clone(&store.shared);
    let predecessor = shared.current_read_root().expect("predecessor root");
    let predecessor_identity = predecessor.identity();
    let predecessor_qualification = shared.source_continuation_epoch.load(Ordering::Acquire);
    drop(predecessor);

    let writer_shared = Arc::clone(&shared);
    let writer = std::thread::spawn(move || {
        let transaction = writer_shared.database.begin_write().expect("begin write");
        transaction
            .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
            .expect("installation table")
            .insert(b"visible-root".as_slice(), b"row".as_slice())
            .expect("insert marker");
        writer_shared
            .commit_durable(transaction)
            .expect("commit exact successor");
    });
    schedule.wait_until_commit_is_visible();
    assert!(
        !shared.checkpoint_publication_matches(predecessor_identity),
        "an in-flight engine root must discard optional prefix work"
    );
    assert_ne!(
        shared.source_continuation_epoch.load(Ordering::Acquire),
        predecessor_qualification,
        "invalidate before an uncovered successor is visible"
    );

    let reader_shared = Arc::clone(&shared);
    let reader = std::thread::spawn(move || {
        let root = reader_shared
            .current_read_root()
            .expect("capture stable successor root");
        let present = root
            .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
            .expect("installation table")
            .get(b"visible-root".as_slice())
            .expect("read marker")
            .is_some();
        (root.identity(), present)
    });
    schedule.release_after_reader_retries();
    writer.join().expect("writer joins");
    let (successor_identity, present) = reader.join().expect("reader joins");
    assert!(
        present,
        "captured successor must include the visible commit"
    );
    assert_ne!(successor_identity, predecessor_identity);
    assert!(shared.checkpoint_publication_matches(successor_identity));
    assert!(!shared.checkpoint_publication_matches(predecessor_identity));
    assert_eq!(
        successor_identity,
        shared.durable_root_publication.load(Ordering::Acquire)
    );
}

fn armed_shared_with_empty_journal_runtime(
    label: &str,
    seed: u8,
) -> (Arc<SharedRedb>, TestDatabasePath) {
    let (ports, path) = empty_armed_ports(label, seed, None);
    {
        let mut frontier = ports
            .shared
            .durable_read_frontier
            .write()
            .expect("frontier lock");
        if frontier.is_none() {
            *frontier = Some(
                ports
                    .shared
                    .capture_checkpoint_root()
                    .expect("capture exact journal predecessor"),
            );
        }
    }
    drop(
        ports
            .shared
            .journal_runtime()
            .expect("initialize empty journal runtime"),
    );
    (Arc::clone(&ports.shared), path)
}

fn install_completed_async_checkpoint(shared: &Arc<SharedRedb>) {
    let covered_view = shared
        .capture_or_initialize_composite_view()
        .expect("capture covered view");
    let batch = {
        let runtime = shared.journal_runtime.lock().expect("journal runtime lock");
        let runtime = runtime.as_ref().expect("journal runtime");
        JournalCheckpointBatch {
            database_id: runtime.database_id,
            checkpoint_sequence: runtime.published_sequence,
            checkpoint_administration_sequence: runtime.published_administration_sequence,
            checkpoint_hash: runtime.published_hash,
            last_sequence: runtime.last_sequence,
            last_administration_sequence: runtime.last_administration_sequence,
            last_hash: runtime.last_hash,
            transition_count: runtime.suffix_transitions,
            command_count: runtime.suffix_commands,
            audit_count: runtime.suffix_audits,
            encoded_bytes: runtime.suffix_bytes,
            frames: runtime.suffix_frames.clone(),
        }
    };
    *shared
        .journal_checkpoint
        .lock()
        .expect("checkpoint state lock") = Some(AsyncJournalCheckpoint {
        batch,
        covered_view,
        locator_descriptor: Some(
            crate::composite_view::RedbCompositeReadView::admit_descriptor(
                crate::locator_memory::LocatorAllocationClass::Maintenance,
            )
            .unwrap(),
        ),
        completion: None,
        result: Some(Ok(())),
        rotates: true,
    });
}

// req: OUT-001, OUT-002, TXN-042, REC-004
#[test]
fn completed_async_checkpoint_lock_poison_is_uncertain_and_fenced() {
    for poison_checkpoint in [true, false] {
        let (shared, _path) = armed_shared_with_empty_journal_runtime(
            if poison_checkpoint {
                "fresh-locator-async-state-poison"
            } else {
                "fresh-locator-async-runtime-poison"
            },
            if poison_checkpoint { 0x43 } else { 0x44 },
        );
        install_completed_async_checkpoint(&shared);
        let poison_shared = Arc::clone(&shared);
        assert!(
            std::thread::spawn(move || {
                if poison_checkpoint {
                    let _guard = poison_shared
                        .journal_checkpoint
                        .lock()
                        .expect("checkpoint lock before poison");
                    panic!("poison completed checkpoint state");
                }
                let _guard = poison_shared
                    .journal_runtime
                    .lock()
                    .expect("runtime lock before poison");
                panic!("poison completed checkpoint runtime");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            shared
                .poll_async_checkpoint_locked(false)
                .expect_err("completed checkpoint poison must be uncertain")
                .kind(),
            StorageErrorKind::CommitStatusUnknown
        );
        assert!(shared.write_fenced.load(Ordering::Acquire));
    }
}

// req: OUT-001, OUT-002, TXN-042, REC-004
#[test]
fn journal_reset_then_frontier_lock_failure_is_uncertain_and_fenced() {
    let (shared, _path) =
        armed_shared_with_empty_journal_runtime("fresh-locator-after-reset-poison", 0x45);
    let runtime = shared
        .take_published_journal_suffix_locked(true)
        .expect("take empty published suffix")
        .expect("journal runtime");
    let poison_shared = Arc::clone(&shared);
    assert!(
        std::thread::spawn(move || {
            let _guard = poison_shared
                .durable_read_frontier
                .write()
                .expect("frontier lock before poison");
            panic!("poison frontier before post-reset install");
        })
        .join()
        .is_err()
    );
    assert_eq!(
        shared
            .finish_journal_checkpoint(runtime)
            .expect_err("post-reset frontier poison is uncertain")
            .kind(),
        StorageErrorKind::CommitStatusUnknown
    );
    assert!(shared.write_fenced.load(Ordering::Acquire));
    assert!(
        crate::journal::scan_journal_with_media(
            shared.journal_media.as_ref(),
            &crate::journal::journal_path(&shared.path),
            database_id(0x45),
            |_| Ok(()),
        )
        .expect("scan reset journal")
        .is_some(),
        "the canonical reset completed before the frontier lock failure"
    );
}
