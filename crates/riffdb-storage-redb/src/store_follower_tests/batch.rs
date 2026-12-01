//! Batches of received frames (ADR-0415): every frame is checked in order,
//! the whole batch is one durable transaction that also records the local
//! acknowledgement, and any failing frame aborts the whole batch.
// req: REP-002, REP-006

use super::*;
use riffdb_types::{CommitSequence, DualFrontier};

/// Consecutive frames after a durable point, each naming the one before it.
#[derive(Clone, Copy)]
struct Chain {
    history: ChangelogHistoryStateV3,
    prior_frame: [u8; 32],
}

impl Chain {
    fn new(history: ChangelogHistoryStateV3) -> Self {
        Self {
            history,
            prior_frame: history.tail().history_hash(),
        }
    }

    /// One frame of one receipt per mutation list.
    fn frame(&mut self, receipts: Vec<Vec<Mutation>>) -> Vec<u8> {
        self.build(
            receipts
                .into_iter()
                .map(|mutations| (ChangelogAttributionV3::OutboxTransition, false, mutations))
                .collect(),
        )
    }

    /// One frame of `(attribution, advances the application frontier,
    /// mutations)` receipts.
    fn build(&mut self, receipts: Vec<(ChangelogAttributionV3, bool, Vec<Mutation>)>) -> Vec<u8> {
        let lineage = self.history.lineage();
        let receipts = receipts
            .into_iter()
            .map(|(attribution, advances, mutations)| {
                let tail = self.history.tail();
                let covered = if advances {
                    DualFrontier::new(
                        CommitSequence::new(
                            tail.frontier().application().map_or(1, |v| v.get() + 1),
                        ),
                        tail.frontier().administration(),
                    )
                } else {
                    tail.frontier()
                };
                let receipt = AuthoritativeTransactionV3::new(
                    AuthoritativeTransactionBindingV3 {
                        database_id: lineage.database_id(),
                        history_incarnation: 1,
                        predecessor: Some(tail.sequence()),
                        sequence: tail.sequence().checked_next().unwrap(),
                        predecessor_frontier: tail.frontier(),
                        covered_frontier: covered,
                        prior_history_hash: tail.history_hash(),
                    },
                    attribution,
                    mutations,
                )
                .unwrap();
                self.history = self.history.advance(&receipt).unwrap();
                receipt
            })
            .collect();
        let bytes = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                lineage.database_id(),
                1,
                1,
                lineage.catalog_digest(),
                self.prior_frame,
            )
            .unwrap(),
            receipts,
        )
        .unwrap()
        .encode()
        .unwrap();
        self.prior_frame = *bytes.last_chunk::<32>().unwrap();
        bytes
    }
}

fn put(value: &[u8]) -> Vec<Mutation> {
    vec![Mutation::put(N::OutboxStatus, b"key", None, value).unwrap()]
}

fn replace(from: &[u8], to: &[u8]) -> Vec<Mutation> {
    vec![Mutation::replace(N::OutboxStatus, b"key", from, to).unwrap()]
}

fn row(applier: &RedbFollowerApplier) -> Option<Vec<u8>> {
    let read = applier.shared.database.begin_read().unwrap();
    let table = read.open_table(OUTBOX_STATUS).unwrap();
    table
        .get(b"key".as_slice())
        .unwrap()
        .map(|row| row.value().to_vec())
}

/// The durable applied and acknowledged points the follower state records.
fn recorded(
    applier: &RedbFollowerApplier,
) -> (
    riffdb_storage_api::ChangelogHistoryPointV3,
    Option<riffdb_storage_api::ChangelogHistoryPointV3>,
) {
    // Read from the engine, so a fused applier can still be inspected.
    let read = applier.shared.database.begin_read().unwrap();
    let meta = read.open_table(META).unwrap();
    let row = meta
        .get(N::ReplicationFollowerState.metadata_key().unwrap())
        .unwrap()
        .unwrap();
    let state = *riffdb_storage_api::proto_codec::decode_replication_follower_state_v3(row.value())
        .unwrap()
        .value();
    let (_, applied, acknowledged) = state.attached_state().unwrap();
    (applied, acknowledged)
}

#[test]
fn follower_batch_is_one_durable_transaction_that_records_the_acknowledgement() {
    let scope = crate::test_path::ScopedDirectory::new("follower-batch-one-transaction");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let mut chain = Chain::new(original);
    let first = chain.frame(vec![put(b"first"), replace(b"first", b"second")]);
    let second = chain.frame(vec![replace(b"second", b"third")]);
    let third = chain.frame(vec![vec![]]);
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(recorded(&applier), (original.tail(), None));

    let applied = applier.apply_batch(&[&first, &second, &third]).unwrap();
    assert_eq!(applied, chain.history.tail());
    assert_eq!(applier.shared.durable_commit_epoch(), 1);
    assert_eq!(row(&applier).as_deref(), Some(b"third".as_slice()));
    // The acknowledged point is the applied point, with no second
    // transaction, and acknowledging it again writes nothing.
    assert_eq!(recorded(&applier), (applied, Some(applied)));
    assert_eq!(applier.acknowledge_durable_position().unwrap(), applied);
    assert_eq!(applier.shared.durable_commit_epoch(), 1);

    // A batch of one is one transaction too, and records its point.
    let fourth = chain.frame(vec![replace(b"third", b"fourth")]);
    let next = applier.apply_batch(&[&fourth]).unwrap();
    assert_eq!(applier.shared.durable_commit_epoch(), 2);
    assert_eq!(recorded(&applier), (next, Some(next)));
    applier.close().unwrap();

    let reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(reopened.durable_position().unwrap(), next);
    assert_eq!(recorded(&reopened), (next, Some(next)));
    assert_eq!(row(&reopened).as_deref(), Some(b"fourth".as_slice()));
}

#[test]
fn follower_batch_second_frame_failure_commits_nothing_and_fuses_the_applier() {
    for arm in ["frame chain", "pre-image", "frontier", "receipt chain"] {
        let scope = crate::test_path::ScopedDirectory::new("follower-batch-abort");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let mut chain = Chain::new(original);
        let first = chain.frame(vec![put(b"first")]);
        let second = match arm {
            "frame chain" => {
                chain.prior_frame = [0x55; 32];
                chain.frame(vec![replace(b"first", b"second")])
            }
            "pre-image" => chain.frame(vec![replace(b"wrong", b"second")]),
            // Claims an application commit its rows do not carry.
            "frontier" => chain.build(vec![(
                ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
                true,
                replace(b"first", b"second"),
            )]),
            _ => {
                let mut skipped = chain;
                skipped.frame(vec![vec![]]);
                skipped.prior_frame = chain.prior_frame;
                skipped.frame(vec![replace(b"first", b"second")])
            }
        };
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert!(applier.apply_batch(&[&first, &second]).is_err(), "{arm}");
        assert_eq!(applier.shared.durable_commit_epoch(), 0, "{arm}");
        assert_eq!(
            row(&applier),
            None,
            "{arm}: the first frame stays unapplied"
        );
        assert_eq!(recorded(&applier), (original.tail(), None), "{arm}");
        // The failed applier is fused.
        assert!(applier.apply_batch(&[&first]).is_err(), "{arm}");
        drop(applier);
        // A reopened applier resumes at the pre-batch point, where the valid
        // first frame alone still applies.
        let mut reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert_eq!(reopened.durable_position().unwrap(), original.tail());
        reopened.apply_batch(&[&first]).unwrap();
        assert_eq!(row(&reopened).as_deref(), Some(b"first".as_slice()));
    }
}

#[test]
fn follower_batch_refuses_more_than_its_bounds_and_a_retry_inside_it() {
    for arm in ["frames", "retry"] {
        let scope = crate::test_path::ScopedDirectory::new("follower-batch-bounds");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let mut chain = Chain::new(original);
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        let frames = match arm {
            "frames" => (0..=RedbFollowerApplier::MAX_BATCH_FRAMES)
                .map(|_| chain.frame(vec![vec![]]))
                .collect::<Vec<_>>(),
            _ => {
                let first = chain.frame(vec![put(b"first")]);
                applier.apply_batch(&[&first]).unwrap();
                vec![first, chain.frame(vec![replace(b"first", b"second")])]
            }
        };
        let expected = applier.durable_position().unwrap();
        let epoch = applier.shared.durable_commit_epoch();
        let frames = frames.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            applier.apply_batch(&frames).unwrap_err().kind(),
            StorageErrorKind::InvariantViolation,
            "{arm}"
        );
        assert_eq!(applier.shared.durable_commit_epoch(), epoch, "{arm}");
        drop(applier);
        let reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert_eq!(reopened.durable_position().unwrap(), expected, "{arm}");
    }
}

#[test]
fn follower_batch_process_child() {
    let Some(path) = std::env::var_os("RIFFDB_FOLLOWER_BATCH_DATABASE") else {
        return;
    };
    let store = RedbFollowerStore::open(&path).unwrap();
    let history = crate::changelog_v3_roots::validate_retained_history(
        &store.0.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let mut chain = Chain::new(history);
    let first = chain.frame(vec![put(b"first"), replace(b"first", b"second")]);
    let second = chain.frame(vec![replace(b"second", b"third")]);
    let mut applier = isolated_applier(store);
    applier.apply_batch(&[&first, &second]).unwrap();
    panic!("requested follower crash edge did not fire");
}

// req: REP-002, REC-001
#[test]
fn follower_batch_crash_at_each_edge_reopens_at_the_pre_batch_point() {
    for edge in ["receipt", "frame", "roots", "committed"] {
        let scope = crate::test_path::ScopedDirectory::new("follower-batch-crash");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let mut chain = Chain::new(original);
        let first = chain.frame(vec![put(b"first"), replace(b"first", b"second")]);
        let second = chain.frame(vec![replace(b"second", b"third")]);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::follower_tests::batch::follower_batch_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_FOLLOWER_BATCH_DATABASE", &path)
            .env("RIFFDB_FOLLOWER_APPLY_EDGE", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "edge {edge}");
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        if edge == "committed" {
            // The whole batch and its acknowledgement are durable together.
            let applied = chain.history.tail();
            assert_eq!(recorded(&applier), (applied, Some(applied)), "edge {edge}");
            assert_eq!(row(&applier).as_deref(), Some(b"third".as_slice()));
            assert_eq!(applier.acknowledge_durable_position().unwrap(), applied);
            assert_eq!(applier.shared.durable_commit_epoch(), 0);
        } else {
            // Nothing of the batch is durable: no frame, no row, no
            // acknowledgement.
            assert_eq!(recorded(&applier), (original.tail(), None), "edge {edge}");
            assert_eq!(row(&applier), None, "edge {edge}");
            let applied = applier.apply_batch(&[&first, &second]).unwrap();
            assert_eq!(applied, chain.history.tail());
            assert_eq!(applier.shared.durable_commit_epoch(), 1);
            assert_eq!(row(&applier).as_deref(), Some(b"third".as_slice()));
        }
        applier.close().unwrap();
    }
}
