//! The store's evidence outlet is fixed-size and never blocks a writer.
// req: END-007, END-008, END-010
use super::*;

fn fixture() -> (
    crate::test_path::ScopedDirectory,
    crate::store::RedbOperationalPorts,
) {
    let scope = crate::test_path::ScopedDirectory::new("evidence-outlet");
    let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
    let database =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(23, [0x45; 10]).unwrap();
    store.initialize_database(database).unwrap();
    (
        scope,
        crate::store::RedbOperationalPorts {
            shared: store.shared,
        },
    )
}

/// `ADR-0407` decision 2: a saturated outlet drops the newest sample and
/// counts it; neither a commit nor the production emitter waits for a drain.
#[test]
fn a_saturated_outlet_drops_and_counts_without_blocking_a_commit() {
    let (_scope, ports) = fixture();
    let drain = ports.storage_evidence_drain();
    for index in 0..STORAGE_EVIDENCE_OUTLET_CAPACITY as u64 {
        ports
            .shared
            .evidence
            .record(StorageEvidence::BackendReadProbe([index, index]));
    }
    assert_eq!(drain.take_dropped(), 0, "the first 64 samples fit");

    // A commit, then a sample recorded on the same writer thread, run
    // against the full outlet. Completion is observed through a channel; the
    // deadline is only a failure bound, never synchronisation.
    let writer = std::sync::Arc::clone(&ports.shared);
    let (done, completed) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let write = writer.database.begin_write().unwrap();
        writer.commit_durable(write).unwrap();
        writer
            .evidence
            .record(StorageEvidence::PhysicalBytesRefusal(
                StorageErrorKind::LimitExceeded,
            ));
        done.send(()).unwrap();
    });
    completed
        .recv_timeout(std::time::Duration::from_secs(120))
        .expect("a commit and a record complete against a full outlet");
    worker.join().unwrap();
    assert_eq!(
        drain.take_dropped(),
        1,
        "the newest sample was dropped and counted"
    );
    assert_eq!(drain.take_dropped(), 0, "taking the count resets it");

    // The retained samples are the oldest 64, in order.
    let mut retained = Vec::new();
    assert_eq!(
        drain.drain(usize::MAX, |sample| retained.push(sample)),
        STORAGE_EVIDENCE_OUTLET_CAPACITY
    );
    assert_eq!(
        retained,
        (0..STORAGE_EVIDENCE_OUTLET_CAPACITY as u64)
            .map(|index| StorageEvidence::BackendReadProbe([index, index]))
            .collect::<Vec<_>>()
    );
    assert_eq!(drain.drain(usize::MAX, |_| {}), 0);
    // Drained space admits a new sample again.
    ports
        .shared
        .evidence
        .record(StorageEvidence::LogicalBytesRefusal(
            StorageErrorKind::LimitExceeded,
        ));
    assert_eq!(drain.drain(1, |_| {}), 1);
    assert_eq!(drain.take_dropped(), 0);
    assert!(!drain.store_released());
    drop(ports);
}

/// Each sample spells its versioned line exactly as earlier releases printed
/// it, field for field and in order.
#[test]
fn every_sample_renders_its_unchanged_versioned_line() {
    let cases = [
        (
            StorageEvidence::BootstrapCustodyWork([1, 2, 3, 4]),
            "riffdb-bootstrap-custody-work-v1\tresult=1\telapsed_us=2\tinitial_rows=3\tcontinued_rows=4",
        ),
        (
            StorageEvidence::FollowerAckWork([1, 2, 3, 4, 5, 6, 7]),
            "riffdb-follower-ack-work-v1\tphase=1\tresult=2\toff_gate_us=3\twriter_wait_us=4\tgate_held_us=5\tinitial_rows=6\tcontinued_rows=7",
        ),
        (
            StorageEvidence::SourceBytesV1([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
            "riffdb-retention-source-bytes-v1\troot=1\tincarnation=2\tresume=3\tceiling=4\trows=5\tcanonical_receipt_bytes=6\tkey_bytes=7\tcapture_age_us=8\tcollection_us=9\tpages=10",
        ),
        (
            StorageEvidence::SourceBytesV2([
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
            ]),
            "riffdb-retention-source-bytes-v2\troot=1\tincarnation=2\tresume=3\tceiling=4\trows=5\tcanonical_receipt_bytes=6\tkey_bytes=7\tcapture_age_us=8\tcollection_us=9\tpages=10\treused_rows=11\tchecked_rows=12\tsubtracted_rows=13\tpublication_kind=14\tpublication_hash_a=15\tpublication_hash_b=16\tpublication_hash_c=17\tpublication_hash_d=18",
        ),
        (
            StorageEvidence::BackendReadProbe([5, 4096]),
            "riffdb-backend-read-probe-v1\t5\t4096",
        ),
        (
            StorageEvidence::ExtentRetired([2, 7, 1, 0]),
            "riffdb-retention-extent-retired-v1\troot=2\tgeneration=7\tdeleted=1\trecycled=0",
        ),
        (
            StorageEvidence::PhysicalBytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 12, 13]),
            "riffdb-retention-physical-bytes-v1\troot=1\tincarnation=2\twatermark=3\tminimum_resume=4\tactive_generation=5\tsealed_extents=6\teligible_allocated_bytes=7\tprotected_allocated_bytes=8\treference_protected_allocated_bytes=9\treader_protected_allocated_bytes=10\treader_held=1\tcapture_age_us=12\tpages=13\tdiagnostic_pin_excluded=1",
        ),
        (
            StorageEvidence::PhysicalBytesRefusal(StorageErrorKind::LimitExceeded),
            "riffdb-retention-physical-bytes-refusal-v1\tkind=LimitExceeded",
        ),
        (
            StorageEvidence::LogicalBytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]),
            "riffdb-retention-logical-bytes-v1\troot=1\tincarnation=2\twatermark=3\thead=4\tceiling=5\tthrough=6\trows=7\tcanonical_history_value_bytes=8\tremoved_key_bytes=9\tcapture_age_us=10\tpages=11",
        ),
        (
            StorageEvidence::LogicalBytesRefusal(StorageErrorKind::CorruptData),
            "riffdb-retention-logical-bytes-refusal-v1\tkind=CorruptData",
        ),
    ];
    for (sample, line) in cases {
        assert_eq!(sample.render_line(), line);
    }
}
