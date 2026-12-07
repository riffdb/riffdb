// req: TXN-042, REC-005
use std::collections::BTreeMap;

use super::*;
use crate::journal::JournalTable;
use redb::{ReadableDatabase, ReadableTable as _};
use riffdb_storage_api::ChangelogAttributionV3;
use riffdb_types::CommitSequence;

fn locator_key(sequence: u64) -> Vec<u8> {
    let mut key = vec![2];
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn pending_key(state: u8, sequence: u64) -> Vec<u8> {
    let mut key = vec![state];
    key.extend_from_slice(&sequence.to_be_bytes());
    key.extend_from_slice(&0_u32.to_be_bytes());
    key
}

/// One run holding segment `sequence`: a locator row and its event's
/// state-1 pending row.
fn segment_run(sequence: u64) -> Run {
    let mut run = RunBuilder::default();
    run.put(
        DeferredTable::CommandLocators,
        &locator_key(sequence),
        &[7; 15],
    )
    .unwrap();
    run.put(
        DeferredTable::OutboxPending,
        &pending_key(1, sequence),
        &[1],
    )
    .unwrap();
    run.note_segment(sequence);
    run.finish()
}

fn moved_run(sequence: u64, from: u8, to: u8) -> Run {
    let mut run = RunBuilder::default();
    run.tombstone(DeferredTable::OutboxPending, &pending_key(from, sequence));
    run.put(
        DeferredTable::OutboxPending,
        &pending_key(to, sequence),
        &[1],
    )
    .unwrap();
    run.finish()
}

fn rows(
    snapshot: &Snapshot,
    table: JournalTable,
    base: Vec<Row>,
    reverse: bool,
) -> Result<Vec<Row>, StorageError> {
    merge_range(
        snapshot,
        table,
        &[0],
        None,
        reverse,
        base.into_iter().map(Ok),
        corrupt,
    )
    .collect()
}

fn row(key: Vec<u8>, value: &[u8]) -> Row {
    (key.into_boxed_slice(), value.into())
}

// req: TXN-042
/// Reads merge the newest change of each key over the root: a tombstone
/// hides a root row, a put present only in the map is a row, and a put that
/// differs from its root row is corruption, never either value.
#[test]
fn merged_reads_take_the_newest_change_and_refuse_a_differing_root_row() {
    let snapshot = Snapshot::default()
        .with_run(segment_run(5), 64)
        .with_run(moved_run(5, 1, 2), 64);
    assert_eq!(
        snapshot.point(DeferredTable::OutboxPending, &pending_key(1, 5)),
        Some(None)
    );
    assert_eq!(
        merge_point(
            snapshot.point(DeferredTable::OutboxPending, &pending_key(2, 5)),
            None
        )
        .unwrap(),
        Some(vec![1])
    );
    let base = vec![row(pending_key(1, 3), &[1]), row(pending_key(1, 5), &[1])];
    let forward = rows(&snapshot, JournalTable::OutboxPending, base.clone(), false).unwrap();
    assert_eq!(
        forward,
        vec![row(pending_key(1, 3), &[1]), row(pending_key(2, 5), &[1])]
    );
    let mut reversed_base = base;
    reversed_base.reverse();
    let reverse = rows(&snapshot, JournalTable::OutboxPending, reversed_base, true).unwrap();
    assert_eq!(
        reverse,
        vec![row(pending_key(2, 5), &[1]), row(pending_key(1, 3), &[1])]
    );
    let differing = vec![row(locator_key(5), &[9; 15])];
    assert_eq!(
        rows(&snapshot, JournalTable::CommandLocators, differing, false)
            .unwrap_err()
            .kind(),
        StorageErrorKind::CorruptData
    );
    assert_eq!(
        merge_point(
            snapshot.point(DeferredTable::CommandLocators, &locator_key(5)),
            Some(vec![9; 15])
        )
        .unwrap_err()
        .kind(),
        StorageErrorKind::CorruptData
    );
    // Every other table passes through untouched.
    let other = vec![row(locator_key(5), &[9; 15])];
    assert_eq!(
        rows(&snapshot, JournalTable::Entities, other.clone(), false).unwrap(),
        other
    );
}

// req: TXN-042, REC-005
/// Amendment 5 item 2: each fold batch writes at most the batch bound of
/// committed rows, in sequence order, and the folds together leave redb
/// holding exactly the merged view, however many runs merged on the way.
#[test]
fn the_fold_writes_bounded_batches_in_sequence_order() {
    const BATCH: usize = 8;
    let mut snapshot = Snapshot::default().with_watermark(Some(0));
    for sequence in 1..=40 {
        snapshot = snapshot.with_run(segment_run(sequence), BATCH / 2);
        if sequence % 3 == 0 {
            snapshot = snapshot.with_run(moved_run(sequence - 1, 1, 3), BATCH / 2);
        }
    }
    assert!(snapshot.runs() < 40, "adjacent runs merge");
    let expected = rows(&snapshot, JournalTable::OutboxPending, Vec::new(), false).unwrap();
    let mut folded: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut watermark = 0;
    let mut batches = 0;
    while let Some(plan) = snapshot.fold_plan(BATCH) {
        batches += 1;
        assert!(
            plan.committed_entries <= BATCH,
            "a batch folded {} rows",
            plan.committed_entries
        );
        assert!(plan.watermark >= watermark, "the watermark never retreats");
        watermark = plan.watermark;
        for (table, key, change) in &plan.changes {
            if *table == DeferredTable::OutboxPending {
                match change {
                    Some(value) => folded.insert(key.to_vec(), value.as_slice().to_vec()),
                    None => folded.remove(key.as_ref()),
                };
            }
        }
        // What remains concerns only sequences above the watermark.
        for (key, _) in rows(
            &plan.remaining,
            JournalTable::OutboxPending,
            Vec::new(),
            false,
        )
        .unwrap()
        {
            assert!(pending_event_sequence(&key).unwrap() > plan.watermark);
        }
        snapshot = plan.remaining;
    }
    assert!(
        batches >= 10,
        "{batches} batches for 40 segments of two rows"
    );
    assert_eq!(watermark, 40);
    assert!(snapshot.is_empty());
    let folded = folded
        .into_iter()
        .map(|(key, value)| row(key, &value))
        .collect::<Vec<_>>();
    assert_eq!(folded, expected);
}

fn hardened_ports() -> (
    crate::test_path::ScopedDirectory,
    crate::RedbOperationalPorts,
) {
    crate::store::deferred_fold::SUPPRESS_BACKGROUND_FOLD.with(|cell| cell.set(true));
    let (scope, ports, _) = crate::changelog_v3_control_tests::fixture_with_commit_profile(
        crate::RedbCommitProfile::Hardened,
    );
    crate::store::deferred_fold::SUPPRESS_BACKGROUND_FOLD.with(|cell| cell.set(false));
    (scope, ports)
}

fn head(ports: &crate::RedbOperationalPorts) -> u64 {
    crate::store::read_commit_tail(&ports.shared.capture_checkpoint_root().unwrap())
        .unwrap()
        .map_or(0, CommitSequence::get)
}

/// Commits one direct segment at `sequence`; returns its provenance row key.
fn commit_segment(ports: &crate::RedbOperationalPorts, sequence: u64) -> Vec<u8> {
    let sequence = CommitSequence::new(sequence).unwrap();
    let value = crate::command_locators::fixture_commit_value_at(sequence);
    let access = ports
        .begin_attributed_write(ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup)
        .unwrap();
    access
        .put_command_value(
            JournalTable::Commits,
            crate::keys::encode_application_sequence_key(sequence).to_vec(),
            value.clone(),
        )
        .unwrap();
    let allocator = crate::codec::encode_application_sequence_allocator_v1(
        riffdb_storage_api::ApplicationSequenceAllocator::Next(sequence.checked_next().unwrap()),
    )
    .unwrap();
    access
        .put_command_value(
            JournalTable::Meta,
            crate::layout::META_APPLICATION_SEQUENCE.as_bytes().to_vec(),
            allocator.as_bytes().to_vec(),
        )
        .unwrap();
    access.commit().unwrap();
    crate::command_locators::commits_value_rows(&value)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|(key, _)| key.to_vec())
        .find(|key| key.first() == Some(&2))
        .unwrap()
}

fn in_redb(ports: &crate::RedbOperationalPorts, key: &[u8]) -> bool {
    let read = ports.shared.database.begin_read().unwrap();
    read.open_table(crate::layout::COMMAND_LOCATORS)
        .unwrap()
        .get(key)
        .unwrap()
        .is_some()
}

fn watermark(ports: &crate::RedbOperationalPorts) -> Option<u64> {
    let read = ports.shared.database.begin_read().unwrap();
    read_watermark(&read.open_table(crate::layout::META).unwrap()).unwrap()
}

fn visible(ports: &crate::RedbOperationalPorts, key: &[u8]) -> bool {
    ports
        .begin_read()
        .unwrap()
        .read_value(JournalTable::CommandLocators, key)
        .unwrap()
        .is_some()
}

// req: TXN-042, REC-005
/// Amendment 5 items 1, 2 and 4 under one deterministic schedule: direct
/// commits defer their rows, which every reader sees from the commit on; a
/// writer at the trigger waits, off the lease, until a fold publishes room;
/// and a prune step through a deferred sequence folds through it first.
#[test]
fn the_fold_the_prune_and_the_writer_wait_interact_correctly() {
    let (_scope, ports) = hardened_ports();
    let rows = &ports.shared.deferred_rows;
    assert!(rows.enabled() && !rows.background());
    // No fold starts on its own; a batch holds two segments' rows.
    rows.set_limits_for_test(usize::MAX, usize::MAX, usize::MAX);
    let first = head(&ports) + 1;
    let mut keys = vec![commit_segment(&ports, first)];
    let per_segment = rows.current().unwrap().entries();
    assert!(per_segment >= 2, "a segment deferred {per_segment} rows");
    let batch = 2 * per_segment;
    rows.set_limits_for_test(usize::MAX, batch, usize::MAX);
    keys.extend((first + 1..first + 6).map(|sequence| commit_segment(&ports, sequence)));
    assert_eq!(watermark(&ports), Some(first - 1));
    for key in &keys {
        assert!(
            !in_redb(&ports, key),
            "a direct commit wrote a deferred row"
        );
        assert!(visible(&ports, key), "a reader missed a committed row");
    }
    assert_eq!(rows.current().unwrap().entries(), 6 * per_segment);

    // At the trigger the next writer waits off the lease for the fold.
    rows.set_limits_for_test(usize::MAX, batch, 1);
    let waiter = {
        let ports = crate::RedbOperationalPorts {
            shared: std::sync::Arc::clone(&ports.shared),
        };
        std::thread::spawn(move || commit_segment(&ports, first + 6))
    };
    rows.await_waiting_writer().unwrap();
    assert_eq!(rows.waiting_writers(), 1);
    assert_eq!(head(&ports), first + 5, "the waiting writer committed");
    assert!(ports.shared.fold_deferred_rows_once().unwrap());
    // One batch is the two oldest segments, no more.
    assert_eq!(watermark(&ports), Some(first + 1));
    assert_eq!(rows.largest_fold(), batch);
    assert!(in_redb(&ports, &keys[1]) && !in_redb(&ports, &keys[2]));
    // Still at the trigger: the writer keeps waiting until the map is empty,
    // which two more batches of two segments reach.
    assert_eq!(rows.waiting_writers(), 1);
    assert!(ports.shared.fold_deferred_rows_once().unwrap());
    assert_eq!(rows.waiting_writers(), 1);
    assert!(ports.shared.fold_deferred_rows_once().unwrap());
    let late = waiter.join().unwrap();
    assert_eq!(watermark(&ports), Some(first + 5));
    assert!(keys.iter().all(|key| in_redb(&ports, key)));
    assert!(!in_redb(&ports, &late) && visible(&ports, &late));

    // A prune step reaching a deferred sequence folds through it in its own
    // transaction before it removes anything.
    rows.set_limits_for_test(usize::MAX, batch, usize::MAX);
    let more = (first + 7..first + 12)
        .map(|sequence| commit_segment(&ports, sequence))
        .collect::<Vec<_>>();
    let prune = ports
        .begin_attributed_write(ChangelogAttributionV3::RetentionPrune)
        .unwrap();
    prune
        .transaction()
        .unwrap()
        .fold_deferred_through(first + 8)
        .unwrap();
    prune.commit().unwrap();
    let through = watermark(&ports).unwrap();
    assert!(
        through >= first + 8,
        "the prune folded only through {through}"
    );
    assert!(in_redb(&ports, &late) && in_redb(&ports, &more[0]) && in_redb(&ports, &more[1]));
    assert!(more.iter().all(|key| visible(&ports, key)));
    let remaining = rows.current().unwrap();
    assert_eq!(remaining.watermark(), Some(through));
    for key in &more {
        assert_eq!(
            in_redb(&ports, key),
            remaining
                .point(DeferredTable::CommandLocators, key)
                .is_none()
        );
    }
    assert!(rows.folds() >= 2);
}

// req: TXN-042, REC-005
/// A graceful close returns only once the background fold holds the store
/// for no pass, even when a pass was waiting for the close's lease, and
/// leaves no deferred row: dropping the last handle then closes the file.
#[test]
fn a_graceful_close_waits_out_a_background_fold_pass() {
    let scope = crate::test_path::ScopedDirectory::new("deferred-rows-close");
    let path = scope.join("db.redb");
    let mut store =
        crate::RedbStore::open_with_commit_profile(&path, crate::RedbCommitProfile::Hardened)
            .unwrap();
    store
        .initialize_fresh_v3_fixture(
            riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                1_700_000_000_000,
                [0x5d; 10],
            )
            .unwrap(),
        )
        .unwrap();
    drop(store);
    // A validated source open, which a graceful close requires.
    let key = riffdb_storage_api::ReadableDigestKey::v1(riffdb_types::DigestKeyId::new(1).unwrap());
    let ports = crate::startup::open_validated_source_fixture(
        &path,
        crate::RedbCommitProfile::Hardened,
        riffdb_storage_api::StartupValidationInputs::new(
            riffdb_types::Timestamp::new(20, 0).unwrap(),
            riffdb_storage_api::ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            riffdb_storage_api::ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        ),
    );
    let rows = &ports.shared.deferred_rows;
    assert!(rows.enabled() && rows.background());
    let handles = std::sync::Arc::strong_count(&ports.shared);
    rows.set_limits_for_test(usize::MAX, usize::MAX, usize::MAX);
    let first = head(&ports) + 1;
    let keys = (first..first + 4)
        .map(|sequence| commit_segment(&ports, sequence))
        .collect::<Vec<_>>();
    // A background pass upgrades its reference to the store and holds it at
    // the hook, before it folds, while the close runs.
    rows.set_limits_for_test(1, usize::MAX, usize::MAX);
    rows.arm_hold();
    rows.request_fold();
    rows.await_holding().unwrap();
    std::thread::scope(|scope| {
        let close = scope.spawn(|| {
            let closed = ports.write_clean_close_lifecycle().map(drop);
            let held = rows.holding();
            rows.note_close_returned();
            (closed, held)
        });
        // The close folds every row under the lease, then waits for the pass
        // that holds the store; only then does the test release the pass.
        let waited = rows.await_idle_waiter_or_close().unwrap();
        rows.release_hold();
        let (closed, held_at_return) = close.join().unwrap();
        closed.unwrap();
        assert!(
            waited && !held_at_return,
            "the close returned while a fold pass held the store"
        );
    });
    assert_eq!(std::sync::Arc::strong_count(&ports.shared), handles);
    assert!(rows.current().unwrap().is_empty());
    assert_eq!(watermark(&ports), Some(first + 3));
    assert!(keys.iter().all(|key| in_redb(&ports, key)));
}

/// The provenance row key of the fixture segment at `sequence`.
fn provenance_key(value: &[u8]) -> Vec<u8> {
    crate::command_locators::commits_value_rows(value)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|(key, _)| key.to_vec())
        .find(|key| key.first() == Some(&2))
        .unwrap()
}

fn begin_root_reads() -> u64 {
    crate::store::BEGIN_ROOT_LOCATOR_READS.with(std::cell::Cell::get)
}

// req: TXN-042
/// A deferring direct transaction reads `COMMAND_LOCATORS` through the root
/// it began from, with its own staged rows and the map merged over it. A
/// later command in the transaction finds the locator of an earlier one,
/// which only the transaction's stage holds, and a command committed before
/// it is found in the map. Once the transaction has written a locator row it
/// reads through itself.
#[test]
fn a_later_command_in_one_direct_transaction_reads_an_earlier_commands_locator() {
    let (_scope, ports) = hardened_ports();
    let first = head(&ports) + 1;
    let committed = commit_segment(&ports, first);
    assert!(
        !in_redb(&ports, &committed),
        "the first command's rows are deferred"
    );
    let second = CommitSequence::new(first + 1).unwrap();
    let value = crate::command_locators::fixture_commit_value_at(second);
    let earlier = provenance_key(&value);
    let access = ports
        .begin_attributed_write(ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup)
        .unwrap();
    let reads = begin_root_reads();
    assert_eq!(
        access
            .read_command_value(JournalTable::CommandLocators, &earlier)
            .unwrap(),
        None
    );
    access
        .put_command_value(
            JournalTable::Commits,
            crate::keys::encode_application_sequence_key(second).to_vec(),
            value,
        )
        .unwrap();
    assert!(
        access
            .read_command_value(JournalTable::CommandLocators, &earlier)
            .unwrap()
            .is_some(),
        "a later command in the transaction must find the earlier command's locator"
    );
    assert!(
        access
            .read_command_value(JournalTable::CommandLocators, &committed)
            .unwrap()
            .is_some(),
        "a command committed before the transaction is found through the map"
    );
    assert_eq!(
        begin_root_reads() - reads,
        3,
        "every read used the begin root"
    );
    let _ = access.transaction().unwrap().command_locator_transaction();
    assert!(
        access
            .read_command_value(JournalTable::CommandLocators, &earlier)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        begin_root_reads() - reads,
        3,
        "a transaction that may have written locators reads through itself"
    );
    access.abort().unwrap();
}
