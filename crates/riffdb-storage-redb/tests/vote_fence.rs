#![forbid(unsafe_code)]
//! ADR-0408 decision 7: a node writes no history receipt at an epoch below
//! the epoch its persisted vote maps to. The fence sits at the one physical
//! owner every self-written receipt passes, so it covers every kind; this
//! binary installs the process-wide vote source once and drives it.
// req: CPC-004

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_storage_api::{
    ChangelogHistoryStateV3, EvidencePageLimit, LeadershipEpochV1,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StorageErrorKind, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession,
};
use riffdb_storage_redb::{RedbOfflineRetention, RedbOperationalPorts, RedbStore};
use riffdb_types::{DatabaseId, DigestKeyId, Timestamp};

/// The epoch the test's vote maps to; 0 is no vote.
static VOTE: AtomicU64 = AtomicU64::new(0);

fn open_operational(store: RedbStore) -> RedbOperationalPorts {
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
                assert!(findings.is_empty(), "store findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("catalog history validates")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence");
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("operational ports")
}

fn history(path: &std::path::Path) -> ChangelogHistoryStateV3 {
    open_operational(RedbStore::open(path).expect("reopen"))
        .shared_ports()
        .observe_replication_source_progress_v3()
        .expect("source progress")
        .history()
}

#[test]
fn a_node_writes_no_receipt_of_its_own_below_its_votes_epoch() {
    assert!(riffdb_storage_redb::install_vote_epoch_source(Arc::new(
        || match VOTE.load(Ordering::SeqCst) {
            0 => None,
            epoch => LeadershipEpochV1::new(epoch),
        }
    )));
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    let mut store = RedbStore::open(&path).expect("open new store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x53; 10]).unwrap(),
        )
        .expect("initialize");
    drop(store);
    let before = history(&path);
    let lineage = before.lineage().leadership_epoch().get();
    let retention = RedbOfflineRetention::bind(path.clone());

    // The vote maps above the lineage epoch: an operator hold, a receipt this
    // node writes itself, is refused with nothing written.
    VOTE.store(lineage + 3, Ordering::SeqCst);
    let refused = retention
        .add_hold("vote-fenced", 1, "written after the vote moved")
        .expect_err("a receipt below the vote's epoch is refused");
    assert_eq!(refused.kind(), StorageErrorKind::Unavailable);
    // Reopening writes no lifecycle or checkpoint receipt either: the tail
    // the vote froze is still the tail.
    let frozen = history(&path);
    assert!(
        frozen.tail() == before.tail(),
        "no receipt joined the frozen frontier"
    );
    assert!(retention.status().expect("status").holds.holds().is_empty());

    // A vote at the lineage epoch, and no vote, admit the same write.
    VOTE.store(lineage, Ordering::SeqCst);
    retention
        .add_hold("at-the-epoch", 1, "the vote is at the lineage epoch")
        .expect("a receipt at the vote's epoch is written");
    VOTE.store(0, Ordering::SeqCst);
    retention
        .add_hold("no-vote", 1, "no control plane vote")
        .expect("a receipt without a vote is written");
    assert_eq!(retention.status().expect("status").holds.holds().len(), 2);
}
