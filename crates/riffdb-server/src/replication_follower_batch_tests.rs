//! Batches of received frames (ADR-0415): a receive takes the frames the
//! transport has already delivered, ends a batch at a frame applied alone or
//! refused by the vote, and makes the batch durable before anything of it is
//! published or acknowledged.
// req: REP-002, REP-004, REP-006
use super::*;
use riffdb_storage_api::{AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N};
use riffdb_types::{AdministrationSequence, CommitSequence, DualFrontier};

/// A stream that publishes `vote` as it yields the frame at `at`, so the
/// vote moves above the stream's epoch while a batch is being taken.
struct VotingPeer<'a> {
    peer: &'a ReceiptPeer,
    vote: Arc<riffdb_commit::ControlVoteCell>,
    above: riffdb_storage_api::LeadershipEpochV1,
    at: usize,
}
struct VotingStream {
    inner: Box<dyn ReplicationItemSource>,
    vote: Arc<riffdb_commit::ControlVoteCell>,
    above: riffdb_storage_api::LeadershipEpochV1,
    remaining: Option<usize>,
}
impl ReplicationItemSource for VotingStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.inner.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            let item = self.inner.next_item().await;
            match self.remaining {
                Some(0) => {
                    self.vote.publish(self.above);
                    self.remaining = None;
                }
                Some(remaining) => self.remaining = Some(remaining - 1),
                None => {}
            }
            item
        })
    }
}
impl ReplicationSourcePort for VotingPeer<'_> {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            Ok(Box::new(VotingStream {
                inner: self.peer.open(request).await?,
                vote: Arc::clone(&self.vote),
                above: self.above,
                remaining: Some(self.at),
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}

/// A frame the vote refuses is not added to the batch being taken: the
/// frames before it are made durable and published, then the refusal is
/// returned and nothing of that epoch is applied.
// req: REP-002, CPC-006
#[tokio::test]
async fn a_vote_refused_frame_ends_the_batch_with_the_frames_before_it_durable() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 6);
    let epoch = fixture
        .manifest
        .fence()
        .history()
        .lineage()
        .leadership_epoch();
    let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
    vote.publish(epoch);
    let voting = VotingPeer {
        peer: &peer,
        vote: Arc::clone(&vote),
        above: epoch.checked_next().unwrap(),
        at: 4,
    };
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    receiver.set_control_vote(Some(Arc::clone(&vote)));
    let readers = receiver.prepare_readers().await.unwrap();
    // The first frame after the attachment claim is applied alone.
    assert_eq!(
        receiver.advance(&voting).await.unwrap(),
        Some(Point::from_receipt(&peer.receipts[0]).unwrap())
    );
    // Frames 1 to 3 are already delivered; the vote refuses frame 4 as it
    // is taken.
    assert_eq!(
        receiver.advance(&voting).await,
        Err(Failure::Source(
            riffdb_service::ReplicationStreamErrorV3::StaleEpoch
        ))
    );
    let durable = Point::from_receipt(&peer.receipts[3]).unwrap();
    receiver.drain_and_publish_for_test().await.unwrap();
    assert_eq!(readers.latest().unwrap().history().tail(), durable);
    assert_eq!(
        receiver
            .owner
            .as_ref()
            .unwrap()
            .value
            .journal_tail_position()
            .unwrap(),
        durable
    );
    receiver.close().await.unwrap();
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(reopened.applier.journal_tail_position().unwrap(), durable);
}

/// A frame whose header epoch differs from the batch's ends the batch and
/// is applied alone; batching resumes after it (ADR-0415 decision 2).
// req: REP-002
#[tokio::test]
async fn a_frame_of_another_header_epoch_is_applied_alone() {
    let (fixture, build) = fixture().await;
    let mut peer = receipts(fixture.manifest, 6);
    peer.header_step_from = Some(3);
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    for through in [0, 2, 3, 5] {
        assert_eq!(
            receiver.advance(&peer).await.unwrap(),
            Some(Point::from_receipt(&peer.receipts[through]).unwrap()),
            "the batch through frame {through}"
        );
    }
    receiver.close().await.unwrap();
}

/// Frames a batch split leaves behind keep their order: a receive that
/// took five frames of 100 receipts each applies two (a third would pass
/// one frame's receipt ceiling of 256) and leaves three, which the next
/// receives apply in sequence on the same stream (ADR-0415 decision 2).
// req: REP-002
#[tokio::test]
async fn frames_a_split_leaves_behind_are_applied_in_order_on_the_same_stream() {
    let (fixture, build) = fixture().await;
    let mut peer = receipts(fixture.manifest, 600);
    peer.receipts_per_frame = 100;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    // The claim frame alone, then frames 1 and 2 with 3 to 5 left behind,
    // then 3 and 4 with 5 left behind, then 5.
    for through in [99, 299, 499, 599] {
        assert_eq!(
            receiver.advance(&peer).await.unwrap(),
            Some(Point::from_receipt(&peer.receipts[through]).unwrap()),
            "the batch through receipt {through}"
        );
    }
    assert_eq!(
        peer.requests.lock().unwrap().len(),
        1,
        "one stream carried all"
    );
    receiver.close().await.unwrap();
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(
        reopened.applier.journal_tail_position().unwrap(),
        Point::from_receipt(&peer.receipts[599]).unwrap()
    );
}

/// A stream that delivers the frame at `repeat` twice in a row.
struct RepeatingPeer<'a> {
    peer: &'a ReceiptPeer,
    repeat: usize,
}
struct RepeatingStream {
    inner: Box<dyn ReplicationItemSource>,
    taken: usize,
    repeat: usize,
    again: Option<ReplicationItem>,
}
impl ReplicationItemSource for RepeatingStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.inner.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            if let Some(item) = self.again.take() {
                return Ok(Some(item));
            }
            let item = self.inner.next_item().await?;
            if self.taken == self.repeat {
                self.again.clone_from(&item);
            }
            self.taken += 1;
            Ok(item)
        })
    }
}
impl ReplicationSourcePort for RepeatingPeer<'_> {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            Ok(Box::new(RepeatingStream {
                inner: self.peer.open(request).await?,
                taken: 0,
                repeat: self.repeat,
                again: None,
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}

/// A frame that repeats the applied point never joins a batch or advances
/// the follower: received first it is refused before apply, and received
/// inside a batch it fails the whole batch, with nothing of it durable.
// req: REP-002
#[tokio::test]
async fn a_repeated_frame_is_never_applied_with_a_batch() {
    for repeat in [0, 1] {
        let (fixture, build) = fixture().await;
        let peer = receipts(fixture.manifest, 4);
        let repeating = RepeatingPeer {
            peer: &peer,
            repeat,
        };
        let mut receiver = build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap();
        // The claim frame alone.
        let first = Point::from_receipt(&peer.receipts[0]).unwrap();
        assert_eq!(receiver.advance(&repeating).await.unwrap(), Some(first));
        // Repeat 0: the claim frame again, first in the next receive.
        // Repeat 1: frames 1, 1 again, 2 and 3 taken as one batch.
        assert!(
            receiver.advance(&repeating).await.is_err(),
            "repeat {repeat}"
        );
        // The refusal released the applier; the store reopens untouched.
        drop(receiver);
        let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            reopened.applier.journal_tail_position().unwrap(),
            first,
            "repeat {repeat}"
        );
    }
}

/// Builds one frame of one receipt after a frontier of `(10, 10)`, advanced
/// by `application` and `administration` commits.
fn standalone_frame(
    attribution: ChangelogAttributionV3,
    application: u64,
    administration: u64,
    mutations: Vec<Mutation>,
) -> riffdb_service::ReplicationFrame {
    let database_id =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x76; 10])
            .unwrap();
    let digest = riffdb_storage_api::AuthoritativeStateCatalogV3.digest();
    let frontier = |app: u64, admin: u64| {
        DualFrontier::new(CommitSequence::new(app), AdministrationSequence::new(admin))
    };
    let receipt = AuthoritativeTransactionV3::new(
        AuthoritativeTransactionBindingV3 {
            database_id,
            history_incarnation: 1,
            predecessor: riffdb_storage_api::ChangelogTransactionSequence::new(100),
            sequence: riffdb_storage_api::ChangelogTransactionSequence::new(101).unwrap(),
            predecessor_frontier: frontier(10, 10),
            covered_frontier: frontier(10 + application, 10 + administration),
            prior_history_hash: [0x31; 32],
        },
        attribution,
        mutations,
    )
    .unwrap();
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(database_id, 1, 1, digest, [0x31; 32]).unwrap(),
        vec![receipt],
    )
    .unwrap()
    .encode()
    .unwrap()
    .into()
}

fn ordinary() -> riffdb_service::ReplicationFrame {
    standalone_frame(
        ChangelogAttributionV3::OutboxTransition,
        0,
        0,
        vec![Mutation::put(N::OutboxStatus, b"key", None, b"value").unwrap()],
    )
}

fn epoch_step() -> riffdb_service::ReplicationFrame {
    standalone_frame(
        ChangelogAttributionV3::EpochStep,
        0,
        1,
        vec![Mutation::put(N::OutboxStatus, b"step", None, b"value").unwrap()],
    )
}

fn migration_abort() -> riffdb_service::ReplicationFrame {
    let operation = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1_700_000_000_000,
        [0x42; 10],
    )
    .unwrap();
    let event = riffdb_storage_api::OnlineMigrationReplicationEventV1::Abort(
        riffdb_storage_api::OnlineMigrationAbortV1::new(
            riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                1_700_000_000_000,
                [0x76; 10],
            )
            .unwrap(),
            operation,
            None,
        )
        .unwrap(),
    );
    // The online-migration sync key: its tag, then the operation id.
    let mut key = vec![0x68];
    key.extend_from_slice(&operation.into_bytes());
    standalone_frame(
        ChangelogAttributionV3::OutboxTransition,
        0,
        0,
        vec![
            Mutation::put(
                N::ContractMigrationJournal,
                &key,
                None,
                &event.encode_canonical().unwrap(),
            )
            .unwrap(),
        ],
    )
}

fn application_group(commits: u64) -> riffdb_service::ReplicationFrame {
    standalone_frame(
        ChangelogAttributionV3::JournaledApplicationGroup,
        commits,
        0,
        vec![Mutation::put(N::OutboxStatus, b"group", None, b"value").unwrap()],
    )
}

/// The frames a receive took are split before the first frame applied
/// alone, or the first that would pass one frame's transition ceiling; a
/// frame applied alone heads a batch of one (ADR-0415 decision 2).
// req: REP-002
#[test]
fn a_batch_ends_before_a_frame_applied_alone_or_past_the_frame_ceilings() {
    let epoch = Some(1);
    let kept = |frames: Vec<riffdb_service::ReplicationFrame>| {
        let mut batch = frames;
        let total = batch.len();
        let (frames, leftover) = split_batch(&mut batch, epoch, None).unwrap();
        assert_eq!(frames.len(), batch.len());
        assert_eq!(frames.len() + leftover.len(), total);
        frames.len()
    };
    assert_eq!(kept(vec![ordinary(), ordinary(), ordinary()]), 3);
    assert_eq!(
        kept(vec![ordinary(), ordinary(), epoch_step(), ordinary()]),
        2
    );
    assert_eq!(kept(vec![epoch_step(), ordinary()]), 1);
    assert_eq!(kept(vec![ordinary(), migration_abort(), ordinary()]), 1);
    assert_eq!(kept(vec![migration_abort(), ordinary()]), 1);
    // 200 transitions fit one frame's ceiling of 256; 300 do not.
    assert_eq!(
        kept(vec![
            application_group(100),
            application_group(100),
            application_group(100)
        ]),
        2
    );
    // A frame whose decoded header epoch is not the batch's is corrupt.
    let mut other = vec![ordinary()];
    assert_eq!(
        split_batch(&mut other, Some(2), None).unwrap_err().kind(),
        StorageErrorKind::CorruptData
    );
}
