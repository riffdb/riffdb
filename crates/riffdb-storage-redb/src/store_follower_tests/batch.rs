//! Batches of received frames (ADR-0415): every frame is checked in order,
//! the whole batch is one durable transaction that also records the local
//! acknowledgement, and any failing frame aborts the whole batch.
// req: REP-002, REP-006

use super::*;
use riffdb_types::{AdministrationSequence, CommitSequence, DualFrontier};

/// Consecutive frames after a durable point, each naming the one before it.
#[derive(Clone, Copy)]
pub(super) struct Chain {
    pub(super) history: ChangelogHistoryStateV3,
    prior_frame: [u8; 32],
}

impl Chain {
    pub(super) fn new(history: ChangelogHistoryStateV3) -> Self {
        Self {
            history,
            prior_frame: history.tail().history_hash(),
        }
    }

    /// One frame of one receipt per mutation list.
    pub(super) fn frame(&mut self, receipts: Vec<Vec<Mutation>>) -> Vec<u8> {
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
        self.build_with(
            1,
            receipts
                .into_iter()
                .map(|(attribution, advances, mutations)| {
                    (attribution, u64::from(advances), 0, mutations)
                })
                .collect(),
        )
    }

    /// One frame headed by leadership `epoch`, of `(attribution, application
    /// commits, administration commits, mutations)` receipts.
    fn build_with(
        &mut self,
        epoch: u64,
        receipts: Vec<(ChangelogAttributionV3, u64, u64, Vec<Mutation>)>,
    ) -> Vec<u8> {
        let lineage = self.history.lineage();
        let receipts = receipts
            .into_iter()
            .map(|(attribution, application, administration, mutations)| {
                let tail = self.history.tail();
                let frontier = tail.frontier();
                let covered = DualFrontier::new(
                    if application == 0 {
                        frontier.application()
                    } else {
                        CommitSequence::new(
                            frontier.application().map_or(0, |v| v.get()) + application,
                        )
                    },
                    if administration == 0 {
                        frontier.administration()
                    } else {
                        AdministrationSequence::new(
                            frontier.administration().map_or(0, |v| v.get()) + administration,
                        )
                    },
                );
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
                epoch,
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
    let mut applier = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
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

    let reopened = isolated_applier(
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap(),
    );
    assert_eq!(reopened.journal_tail_position().unwrap(), next);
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
        assert_eq!(reopened.journal_tail_position().unwrap(), original.tail());
        reopened.apply_batch(&[&first]).unwrap();
        reopened.drain_journal().unwrap();
        assert_eq!(row(&reopened).as_deref(), Some(b"first".as_slice()));
    }
}

/// A frame of one receipt chained after `chain`, whose header and receipt
/// name `database_id` and `incarnation`.
fn foreign_frame(
    chain: &Chain,
    database_id: riffdb_types::DatabaseId,
    incarnation: u64,
) -> Vec<u8> {
    let lineage = chain.history.lineage();
    let tail = chain.history.tail();
    let receipt = AuthoritativeTransactionV3::new(
        AuthoritativeTransactionBindingV3 {
            database_id,
            history_incarnation: incarnation,
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().unwrap(),
            predecessor_frontier: tail.frontier(),
            covered_frontier: tail.frontier(),
            prior_history_hash: tail.history_hash(),
        },
        ChangelogAttributionV3::OutboxTransition,
        vec![],
    )
    .unwrap();
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            database_id,
            incarnation,
            1,
            lineage.catalog_digest(),
            chain.prior_frame,
        )
        .unwrap(),
        vec![receipt],
    )
    .unwrap()
    .encode()
    .unwrap()
}

/// The applier itself refuses a batch past its bounds, or one holding a
/// frame that is applied alone, before anything is written; a frame of
/// another store fails the batch (ADR-0415 decisions 1 and 2).
#[test]
fn follower_batch_refuses_more_than_its_bounds_and_a_retry_inside_it() {
    let foreign_database =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x5a; 10])
            .unwrap();
    for arm in [
        "frames",
        "retry",
        "bytes",
        "receipts",
        "transitions",
        "mixed header epoch",
        "epoch step",
        "foreign database",
        "foreign incarnation",
        "reserved catalog",
    ] {
        let scope = crate::test_path::ScopedDirectory::new("follower-batch-bounds");
        let path = scope.join("db.redb");
        let original = fixture(&path);
        let mut chain = Chain::new(original);
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        let (frames, kind) = match arm {
            "frames" => (
                (0..=RedbFollowerApplier::MAX_BATCH_FRAMES)
                    .map(|_| chain.frame(vec![vec![]]))
                    .collect::<Vec<_>>(),
                StorageErrorKind::InvariantViolation,
            ),
            "retry" => {
                let first = chain.frame(vec![put(b"first")]);
                applier.apply_batch(&[&first]).unwrap();
                (
                    vec![first, chain.frame(vec![replace(b"first", b"second")])],
                    StorageErrorKind::InvariantViolation,
                )
            }
            // Refused on its size before any frame is decoded.
            "bytes" => {
                let half = riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES / 2 + 1;
                (
                    vec![vec![0x01; half], vec![0x01; half]],
                    StorageErrorKind::LimitExceeded,
                )
            }
            // 300 receipts pass one frame's ceiling of 256.
            "receipts" => (
                (0..3)
                    .map(|_| chain.frame((0..100).map(|_| vec![]).collect()))
                    .collect(),
                StorageErrorKind::LimitExceeded,
            ),
            // 300 claimed application commits pass the transition ceiling.
            "transitions" => (
                (0..2)
                    .map(|_| {
                        chain.build_with(
                            1,
                            vec![(
                                ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
                                150,
                                0,
                                put(b"group"),
                            )],
                        )
                    })
                    .collect(),
                StorageErrorKind::LimitExceeded,
            ),
            "mixed header epoch" => (
                vec![
                    chain.frame(vec![put(b"first")]),
                    chain.build_with(
                        2,
                        vec![(
                            ChangelogAttributionV3::OutboxTransition,
                            0,
                            0,
                            replace(b"first", b"second"),
                        )],
                    ),
                ],
                StorageErrorKind::InvariantViolation,
            ),
            "epoch step" => (
                vec![
                    chain.frame(vec![put(b"first")]),
                    chain.build_with(
                        1,
                        vec![(ChangelogAttributionV3::EpochStep, 0, 1, put(b"step"))],
                    ),
                ],
                StorageErrorKind::InvariantViolation,
            ),
            "foreign database" => {
                let first = chain.frame(vec![put(b"first")]);
                (
                    vec![first, foreign_frame(&chain, foreign_database, 1)],
                    StorageErrorKind::CorruptData,
                )
            }
            "foreign incarnation" => {
                let first = chain.frame(vec![put(b"first")]);
                let database = chain.history.lineage().database_id();
                (
                    vec![first, foreign_frame(&chain, database, 2)],
                    StorageErrorKind::CorruptData,
                )
            }
            // A second frame naming a reserved catalog is another release's
            // format, refused as such before it is decoded.
            _ => {
                let first = chain.frame(vec![put(b"first")]);
                let lineage = chain.history.lineage();
                let reserved = ChangelogFrameV3::new(
                    ChangelogFrameBindingV3::new(
                        lineage.database_id(),
                        1,
                        1,
                        riffdb_storage_api::AuthoritativeStateCatalogV1.digest(),
                        chain.prior_frame,
                    )
                    .unwrap(),
                    vec![
                        AuthoritativeTransactionV3::new(
                            AuthoritativeTransactionBindingV3 {
                                database_id: lineage.database_id(),
                                history_incarnation: 1,
                                predecessor: Some(chain.history.tail().sequence()),
                                sequence: chain.history.tail().sequence().checked_next().unwrap(),
                                predecessor_frontier: chain.history.tail().frontier(),
                                covered_frontier: chain.history.tail().frontier(),
                                prior_history_hash: chain.history.tail().history_hash(),
                            },
                            ChangelogAttributionV3::OutboxTransition,
                            vec![],
                        )
                        .unwrap(),
                    ],
                )
                .unwrap()
                .encode()
                .unwrap();
                (
                    vec![first, reserved],
                    StorageError::incompatible_format(
                        riffdb_storage_api::FormatRemedy::CreateNewDatabase,
                        riffdb_storage_api::FormatRefusalCause::EarlierRelease,
                    )
                    .kind(),
                )
            }
        };
        let expected = applier.journal_tail_position().unwrap();
        applier.drain_journal().unwrap();
        let epoch = applier.shared.durable_commit_epoch();
        let frames = frames.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            applier.apply_batch(&frames).unwrap_err().kind(),
            kind,
            "{arm}"
        );
        assert_eq!(applier.shared.durable_commit_epoch(), epoch, "{arm}");
        assert_eq!(row(&applier).is_some(), arm == "retry", "{arm}");
        drop(applier);
        let reopened = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert_eq!(reopened.journal_tail_position().unwrap(), expected, "{arm}");
    }
}

/// The first frame of another header epoch, applied alone, is a batch of
/// one that commits like any other; frames of that epoch then batch again.
// req: REP-002
#[test]
fn follower_batch_of_one_applies_the_first_frame_of_a_new_header_epoch() {
    let scope = crate::test_path::ScopedDirectory::new("follower-batch-alone");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let mut chain = Chain::new(original);
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    let first = chain.frame(vec![put(b"first")]);
    applier.apply_batch(&[&first]).unwrap();
    let stepped = chain.build_with(
        2,
        vec![(
            ChangelogAttributionV3::OutboxTransition,
            0,
            0,
            replace(b"first", b"second"),
        )],
    );
    let applied = applier.apply_batch(&[&stepped]).unwrap();
    assert_eq!(applied, chain.history.tail());
    applier.drain_journal().unwrap();
    assert_eq!(recorded(&applier), (applied, Some(applied)));
    assert_eq!(row(&applier).as_deref(), Some(b"second".as_slice()));
    let following = chain.build_with(
        2,
        vec![(
            ChangelogAttributionV3::OutboxTransition,
            0,
            0,
            replace(b"second", b"third"),
        )],
    );
    let more = chain.build_with(
        2,
        vec![(
            ChangelogAttributionV3::OutboxTransition,
            0,
            0,
            replace(b"third", b"fourth"),
        )],
    );
    applier.apply_batch(&[&following, &more]).unwrap();
    applier.drain_journal().unwrap();
    assert_eq!(row(&applier).as_deref(), Some(b"fourth".as_slice()));
    applier.close().unwrap();
}

/// Every frame's header is checked against the store before any frame of
/// the batch is staged: a process stopped at the first receipt edge never
/// reaches it when the second frame belongs to another database.
// req: REP-002
#[test]
fn follower_batch_checks_every_frame_header_before_staging_any_frame() {
    let scope = crate::test_path::ScopedDirectory::new("follower-batch-foreign-header");
    let path = scope.join("db.redb");
    let original = fixture(&path);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "store::follower_tests::batch::follower_batch_process_child",
            "--nocapture",
        ])
        .env("RIFFDB_FOLLOWER_BATCH_DATABASE", &path)
        .env("RIFFDB_FOLLOWER_BATCH_FOREIGN", "1")
        .env("RIFFDB_FOLLOWER_APPLY_EDGE", "receipt")
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(0),
        "a receipt edge fired before the refusal"
    );
    let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(recorded(&applier), (original.tail(), None));
    applier.close().unwrap();
}

#[test]
fn follower_batch_process_child() {
    let Some(path) = std::env::var_os("RIFFDB_FOLLOWER_BATCH_DATABASE") else {
        return;
    };
    let store =
        RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened).unwrap();
    let history = crate::changelog_v3_roots::validate_retained_history(
        &store.0.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let mut chain = Chain::new(history);
    let first = chain.frame(vec![put(b"first"), replace(b"first", b"second")]);
    let mut applier = isolated_applier(store);
    if std::env::var_os("RIFFDB_FOLLOWER_BATCH_FOREIGN").is_some() {
        // A foreign second frame is refused before anything of the batch is
        // staged, so no crash edge fires and the child returns.
        let foreign = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
            1_700_000_000_000,
            [0x5a; 10],
        )
        .unwrap();
        let second = foreign_frame(&chain, foreign, 1);
        assert_eq!(
            applier.apply_batch(&[&first, &second]).unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
        return;
    }
    let second = chain.frame(vec![replace(b"second", b"third")]);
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
        let mut applier = isolated_applier(
            RedbFollowerStore::open_with_commit_profile(&path, RedbCommitProfile::Hardened)
                .unwrap(),
        );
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
