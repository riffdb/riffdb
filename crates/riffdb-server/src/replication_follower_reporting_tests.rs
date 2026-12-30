//! Isolated exact V3 control receipts prove receiver batching and retries,
//! and that every durable frame is acknowledged on the open stream (ADR-0413).
//! Full authoritative workload equivalence is a separate package exit proof.
// req: REP-002, REP-003, REP-006, REC-001, PERF-007
use super::*;
use riffdb_storage_api::{
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogFrameBindingV3,
};
use std::collections::VecDeque;

#[path = "replication_follower_batch_tests.rs"]
mod batch;

struct ReceiptPeer {
    lineage: ChangelogLineageV3,
    receipts: Vec<AuthoritativeTransactionV3>,
    requests: Mutex<Vec<ReplicationRequest>>,
    /// Every acknowledgement sent on an open stream, in order.
    acknowledgements: Arc<Acknowledged>,
    /// The index of the first receipt whose frame header names the next
    /// leadership epoch, above the receipts' own (ADR-0403 decision 6).
    header_step_from: Option<usize>,
    /// The receipts each frame carries (one unless a test asks for more).
    receipts_per_frame: usize,
}
#[derive(Default)]
struct Acknowledged {
    points: Mutex<Vec<Point>>,
    sent: tokio::sync::Notify,
}
impl Acknowledged {
    fn points(&self) -> Vec<Point> {
        self.points.lock().unwrap().clone()
    }
}
struct ReceiptStream {
    frames: VecDeque<Vec<u8>>,
    head: Option<riffdb_service::ReplicationSourceHead>,
    acknowledgements: Option<Arc<Acknowledged>>,
}
struct RecordedAcknowledgements(Arc<Acknowledged>);
impl riffdb_service::ReplicationAcknowledgementSink for RecordedAcknowledgements {
    fn take_pending(&mut self) -> Option<Point> {
        None
    }

    fn acknowledge(&mut self, point: Point) -> ReplicationFuture<'_, ()> {
        Box::pin(async move {
            self.0.points.lock().unwrap().push(point);
            self.0.sent.notify_one();
            Ok(())
        })
    }
}
impl ReplicationItemSource for ReceiptStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.acknowledgements.take().map(|acknowledged| {
            Box::new(RecordedAcknowledgements(acknowledged))
                as Box<dyn riffdb_service::ReplicationAcknowledgementSink>
        })
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            Ok(self.frames.pop_front().map(|bytes| {
                ReplicationItem::Frame(riffdb_service::ReplicationFrame::new(bytes, self.head))
            }))
        })
    }
}
impl ReplicationSourcePort for ReceiptPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request.clone());
            let mut frame_hash = request.after_hash;
            let unsent = self
                .receipts
                .iter()
                .enumerate()
                .filter(|(_, receipt)| receipt.binding().sequence.get() > request.after_sequence)
                .collect::<Vec<_>>();
            let frames = unsent
                .chunks(self.receipts_per_frame)
                .map(|chunk| {
                    let index = chunk[0].0;
                    let stepped = self.header_step_from.is_some_and(|from| index >= from);
                    let bytes = ChangelogFrameV3::new(
                        ChangelogFrameBindingV3::new(
                            self.lineage.database_id(),
                            self.lineage.history_incarnation(),
                            self.lineage.leadership_epoch().get() + u64::from(stepped),
                            self.lineage.catalog_digest(),
                            frame_hash,
                        )
                        .unwrap(),
                        chunk
                            .iter()
                            .map(|(_, receipt)| (*receipt).clone())
                            .collect(),
                    )
                    .unwrap()
                    .encode()
                    .unwrap();
                    frame_hash = *bytes.last_chunk::<32>().unwrap();
                    bytes
                })
                .collect();
            let head = self.receipts.last().and_then(|receipt| {
                riffdb_service::ReplicationSourceHead::new(
                    receipt.binding().sequence.get(),
                    receipt.binding().covered_frontier,
                )
            });
            let acknowledgements = matches!(
                request.phase,
                ReplicationPhase::Follower { .. } | ReplicationPhase::Attach { .. }
            )
            .then(|| Arc::clone(&self.acknowledgements));
            Ok(Box::new(ReceiptStream {
                frames,
                head,
                acknowledgements,
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}
fn receipts(manifest: Manifest, count: usize) -> ReceiptPeer {
    let attributions = (0..count)
        .map(|index| {
            if index == count - 1 {
                ChangelogAttributionV3::ReplicationSourceHold
            } else {
                ChangelogAttributionV3::HistoryReclamation
            }
        })
        .collect::<Vec<_>>();
    receipts_with(manifest, &attributions)
}

/// One single-receipt frame per attribution, each a control receipt with no
/// state mutation and an unchanged frontier.
fn receipts_with(manifest: Manifest, attributions: &[ChangelogAttributionV3]) -> ReceiptPeer {
    let lineage = manifest.fence().history().lineage();
    let mut position = manifest.fence().history().tail();
    let mut receipts = Vec::new();
    for attribution in attributions {
        let receipt = AuthoritativeTransactionV3::new(
            AuthoritativeTransactionBindingV3 {
                database_id: lineage.database_id(),
                history_incarnation: lineage.history_incarnation(),
                predecessor: Some(position.sequence()),
                sequence: position.sequence().checked_next().unwrap(),
                predecessor_frontier: position.frontier(),
                covered_frontier: position.frontier(),
                prior_history_hash: position.history_hash(),
            },
            *attribution,
            vec![],
        )
        .unwrap();
        position = Point::from_receipt(&receipt).unwrap();
        receipts.push(receipt);
    }
    ReceiptPeer {
        lineage,
        receipts,
        requests: Mutex::new(vec![]),
        acknowledgements: Arc::default(),
        header_step_from: None,
        receipts_per_frame: 1,
    }
}

#[tokio::test]
// req: REP-004
async fn continuous_receiver_reports_after_bounded_batches_and_flushes_progress_at_eof() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 34);
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let readers = receiver.prepare_readers().await.unwrap();
    assert!(readers.latest().unwrap().source_head().is_none());
    // The first frame after the attachment claim is applied alone; the
    // others are already delivered, so the next batch takes the 31 that fill
    // the 32 frames one acknowledgement may cover, and the last two are
    // another (ADR-0415 decisions 1 and 2, REP-006).
    let mut through = 0;
    // Frame 1 is applied alone (claim_pending) and acknowledged immediately
    // before the next receive (`ADR-0422` Amendment 1 decision 1), so the
    // already-delivered backlog coalesces into a full 32-frame batch followed
    // by the final frame (no acknowledgement covers more than 32 durable
    // frames, `ADR-0415` decision 3).
    for frames in [1, 32, 1] {
        through += frames;
        let applied = receiver.advance(&peer).await.unwrap().unwrap();
        assert_eq!(
            applied,
            Point::from_receipt(&peer.receipts[through - 1]).unwrap()
        );
        receiver.drain_and_publish_for_test().await.unwrap();
        let view = readers.latest().unwrap();
        assert_eq!(view.history().tail(), applied);
        let head = view.source_head().unwrap();
        assert_eq!(
            head.transaction_sequence(),
            peer.receipts.last().unwrap().binding().sequence.get()
        );
        assert_eq!(
            head.frontier(),
            peer.receipts.last().unwrap().binding().covered_frontier
        );
    }
    assert_eq!(through, peer.receipts.len());
    // All 34 frames arrive on the attaching stream; each durable batch is
    // acknowledged immediately on that open stream before the next receive
    // without reopening (`ADR-0413` decision 1, `ADR-0422` Amendment 1).
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    assert_eq!(
        peer.acknowledgements.points(),
        [
            Point::from_receipt(&peer.receipts[0]).unwrap(),
            Point::from_receipt(&peer.receipts[32]).unwrap(),
        ]
    );
    assert_eq!(receiver.advance(&peer).await.unwrap(), None); // acknowledges frame 34, then source closes
    assert_eq!(
        peer.acknowledgements.points(),
        [
            Point::from_receipt(&peer.receipts[0]).unwrap(),
            Point::from_receipt(&peer.receipts[32]).unwrap(),
            Point::from_receipt(&peer.receipts[33]).unwrap(),
        ]
    );
    assert_eq!(receiver.advance(&peer).await.unwrap(), None); // the reopen's EOF
    {
        // A stream that ended owing frames is reopened; that open carries
        // the durable position, as every open does.
        let requests = peer.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(matches!(requests[0].phase, ReplicationPhase::Attach { .. }));
        assert!(
            matches!(requests[1].phase, ReplicationPhase::Follower { hold_id } if hold_id == *fixture.manifest.fence().hold_id().as_bytes())
        );
        let point = Point::from_receipt(&peer.receipts[33]).unwrap();
        assert_eq!(requests[1].after_sequence, point.sequence().get());
        assert_eq!(requests[1].after_hash, point.history_hash());
        assert_eq!(requests[1].after_frontier, point.frontier());
    }
    receiver.close().await.unwrap();
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(
        reopened.applier.journal_tail_position().unwrap(),
        Point::from_receipt(peer.receipts.last().unwrap()).unwrap()
    );
}

struct LostClaim<'a>(&'a ReceiptPeer);
#[tokio::test]
// req: REP-004, REC-002
async fn source_head_mismatch_or_regression_refuses_before_apply_and_withdraws_reads() {
    for fault in 0..3 {
        let (fixture, build) = fixture().await;
        let peer = receipts(fixture.manifest, 2);
        let mut receiver = build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap();
        let readers = receiver.prepare_readers().await.unwrap();
        let initial = fixture.manifest.fence().history().tail();
        let first = Point::from_receipt(&peer.receipts[0]).unwrap();
        let second = Point::from_receipt(&peer.receipts[1]).unwrap();
        let item = |receipt: &AuthoritativeTransactionV3, head| {
            let frame = ChangelogFrameV3::new(
                ChangelogFrameBindingV3::new(
                    peer.lineage.database_id(),
                    peer.lineage.history_incarnation(),
                    peer.lineage.leadership_epoch().get(),
                    peer.lineage.catalog_digest(),
                    receipt.binding().prior_history_hash,
                )
                .unwrap(),
                vec![receipt.clone()],
            )
            .unwrap()
            .encode()
            .unwrap();
            ItemPeer {
                item: Mutex::new(Some(ReplicationItem::Frame(
                    riffdb_service::ReplicationFrame::new(frame, Some(head)),
                ))),
            }
        };
        let expected = if fault == 2 {
            let far = riffdb_service::ReplicationSourceHead::new(
                second.sequence().get() + 10,
                second.frontier(),
            )
            .unwrap();
            assert_eq!(
                receiver
                    .advance(&item(&peer.receipts[0], far))
                    .await
                    .unwrap(),
                Some(first)
            );
            // Source progress never substitutes for actual durable apply.
            receiver.drain_and_publish_for_test().await.unwrap();
            assert_eq!(readers.latest().unwrap().history().tail(), first);
            assert_eq!(readers.latest().unwrap().source_head(), Some(far));
            assert_eq!(
                receiver
                    .advance(&item(&peer.receipts[0], far))
                    .await
                    .unwrap(),
                None
            );
            first
        } else {
            initial
        };
        let (receipt, sequence, frontier) = match fault {
            0 => (
                &peer.receipts[0],
                initial.sequence().get(),
                first.frontier(),
            ),
            1 => (
                &peer.receipts[0],
                first.sequence().get(),
                riffdb_types::DualFrontier::new(
                    Some(
                        riffdb_types::CommitSequence::new(
                            first.frontier().application().map_or(1, |v| v.get() + 1),
                        )
                        .unwrap(),
                    ),
                    first.frontier().administration(),
                ),
            ),
            _ => (
                &peer.receipts[1],
                second.sequence().get(),
                second.frontier(),
            ),
        };
        let bad = riffdb_service::ReplicationSourceHead::new(sequence, frontier).unwrap();
        assert_eq!(
            receiver.advance(&item(receipt, bad)).await,
            Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::CorruptHistory,
            ))
        );
        assert_eq!(
            readers.latest().unwrap_err().kind(),
            StorageErrorKind::Unavailable
        );
        drop(receiver);
        let opened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(opened.applier.journal_tail_position().unwrap(), expected);
    }
}

struct LostClaimStream(Box<dyn ReplicationItemSource>);
impl ReplicationSourcePort for LostClaim<'_> {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            Ok(Box::new(LostClaimStream(self.0.open(request).await?))
                as Box<dyn ReplicationItemSource>)
        })
    }
}
impl ReplicationItemSource for LostClaimStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.0.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            assert!(self.0.next_item().await?.is_none());
            Err(Failure::Unavailable)
        })
    }
}

#[tokio::test]
async fn continuous_receiver_retries_an_uncertain_tail_claim_after_validated_reopen() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 2);
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    receiver.advance(&peer).await.unwrap().unwrap();
    let position = receiver.advance(&peer).await.unwrap().unwrap();
    assert_eq!(receiver.advance(&peer).await.unwrap(), None);
    assert_eq!(
        receiver.advance(&LostClaim(&peer)).await,
        Err(Failure::Unavailable)
    );
    assert_eq!(fixture.jobs.capacity.available_permits(), 0);
    drop(receiver); // Simulate a restart after the uncertain network result.
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    let mut receiver = fixture
        .jobs
        .reopen_follower(
            fixture.path.clone(),
            inputs(),
            peer.lineage,
            fixture.manifest.fence().hold_id(),
            Some(fixture.manifest),
        )
        .await
        .unwrap();
    assert_eq!(receiver.advance(&peer).await.unwrap(), None);
    {
        let requests = peer.requests.lock().unwrap();
        for index in [1, 2] {
            assert!(matches!(
                requests[index].phase,
                ReplicationPhase::Follower { .. }
            ));
            assert_eq!(requests[index].after_sequence, position.sequence().get());
            assert_eq!(requests[index].after_hash, position.history_hash());
        }
    }
    receiver.close().await.unwrap();
}

#[tokio::test]
async fn continuous_receiver_network_deadline_reconnects_without_releasing_the_applier() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let peer = WithheldPeer {
        peer: &fixture.peer,
        entered: Arc::new(tokio::sync::Notify::new()),
        dropped: Arc::new(AtomicBool::new(false)),
    };
    let mut receive = Box::pin(receiver.advance(&peer));
    tokio::select! {
        () = peer.entered.notified() => {},
        result = &mut receive => panic!("expected withheld reply, got {result:?}"),
    }
    let after_attachment = fixture.peer.history();
    tokio::time::pause();
    tokio::time::advance(LIFETIME).await;
    assert_eq!(receive.await.unwrap(), None);
    tokio::time::resume();
    assert!(peer.dropped.load(Ordering::SeqCst));
    assert_eq!(fixture.jobs.capacity.available_permits(), 0);
    assert!(riffdb_storage_redb::RedbFollowerStore::open(&fixture.path).is_err());
    assert!(receiver.attachment.is_some());
    assert!(receiver.advance(&fixture.peer).await.unwrap().is_some());
    assert_eq!(fixture.peer.history(), after_attachment);
    receiver.close().await.unwrap();
}

struct UnavailablePeer {
    at_open: bool,
    error: Failure,
}
struct UnavailableStream(Failure);
impl ReplicationSourcePort for UnavailablePeer {
    fn open(&self, _: ReplicationRequest) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            if self.at_open {
                Err(self.error)
            } else {
                Ok(Box::new(UnavailableStream(self.error)) as Box<dyn ReplicationItemSource>)
            }
        })
    }
}
impl ReplicationItemSource for UnavailableStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move { Err(self.0) })
    }
}

#[tokio::test]
async fn continuous_receiver_transient_peer_failures_preserve_custody_for_same_position_retry() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    for at_open in [false, true] {
        for error in [
            Failure::Unavailable,
            Failure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable),
        ] {
            assert_eq!(
                receiver.advance(&UnavailablePeer { at_open, error }).await,
                Err(error)
            );
            assert_eq!(fixture.jobs.capacity.available_permits(), 0);
            assert!(riffdb_storage_redb::RedbFollowerStore::open(&fixture.path).is_err());
            assert!(receiver.attachment.is_some());
        }
    }
    assert!(receiver.advance(&fixture.peer).await.unwrap().is_some());
    receiver.close().await.unwrap();
}

#[tokio::test]
async fn continuous_receiver_terminal_refusals_require_validated_reopen() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    for (index, error) in [
        Failure::AuthorizationDenied,
        Failure::Source(riffdb_service::ReplicationStreamErrorV3::HistoryPruned),
        Failure::Source(riffdb_service::ReplicationStreamErrorV3::StaleEpoch),
    ]
    .into_iter()
    .enumerate()
    {
        if index != 0 {
            receiver = fixture
                .jobs
                .reopen_follower(
                    fixture.path.clone(),
                    inputs(),
                    fixture.manifest.fence().history().lineage(),
                    fixture.manifest.fence().hold_id(),
                    Some(fixture.manifest),
                )
                .await
                .unwrap();
        }
        let peer = UnavailablePeer {
            at_open: index % 2 == 0,
            error,
        };
        assert_eq!(receiver.advance(&peer).await, Err(error));
        assert_eq!(fixture.jobs.capacity.available_permits(), 1);
        assert_eq!(
            receiver.advance(&fixture.peer).await,
            Err(Failure::Unavailable)
        );
        let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            reopened.applier.journal_tail_position().unwrap(),
            fixture.manifest.fence().history().tail()
        );
    }
}

/// A source that keeps its first stream open, silent, once its frames are
/// sent, as a primary's tail stream does when its writes pause.
struct QuietPeer<'a> {
    peer: &'a ReceiptPeer,
    quiet: AtomicBool,
}
struct QuietStream(Box<dyn ReplicationItemSource>, bool);
impl ReplicationSourcePort for QuietPeer<'_> {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            let quiet = !self.quiet.swap(true, Ordering::SeqCst);
            Ok(Box::new(QuietStream(self.peer.open(request).await?, quiet))
                as Box<dyn ReplicationItemSource>)
        })
    }
}
impl ReplicationItemSource for QuietStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.0.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            match self.0.next_item().await? {
                None if self.1 => std::future::pending().await,
                item => Ok(item),
            }
        })
    }
}

/// ADR-0413 decision 3 across an epoch step: frames applied on a stream of
/// the old epoch cannot be acknowledged on it, so once its quiet window ends
/// the stream ends and the reopen that acknowledges them is owed at once, not
/// after the retry pacing. The grant is once: a repeat without an
/// acknowledgement on a stream in between is paced.
// req: REP-003, REP-006
#[tokio::test]
async fn after_an_epoch_step_the_acknowledging_reopen_is_not_paced() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 2);
    let quiet = QuietPeer {
        peer: &peer,
        quiet: AtomicBool::new(false),
    };
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let first = receiver.advance(&quiet).await.unwrap().unwrap();
    let applied = receiver.advance(&quiet).await.unwrap().unwrap();
    let lineage = receiver.lineage;
    let stepped = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch().checked_next().unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    receiver.follow_applied_lineage(stepped);
    assert!(!receiver.take_prompt_reopen(), "nothing is owed yet");
    // The stream of the old epoch ends after its quiet window; `applied`
    // (owed after the epoch step) is not sent on it (`first` was sent
    // before the epoch step).
    assert_eq!(receiver.advance(&quiet).await.unwrap(), None);
    assert_eq!(peer.acknowledgements.points(), [first]);
    assert!(receiver.take_prompt_reopen(), "the reopen is owed now");
    assert!(!receiver.take_prompt_reopen(), "granted once");
    // The worker reopens at once on that grant; the reopen is an
    // acknowledging open of the applied point, as every open is. (This test
    // steps only the receiver's lineage, not its store, so it stops here.)
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    assert_eq!(
        receiver
            .owner
            .as_ref()
            .unwrap()
            .value
            .journal_tail_position()
            .unwrap(),
        applied
    );
}

/// A follower acknowledges each durable append batch on its open stream
/// once that stream falls quiet, without reopening it and without waiting
/// for the source to close it, for a frame count, or for its lifetime.
// req: REP-002, REP-003, REP-004, REP-006
#[tokio::test]
async fn continuous_receiver_acknowledges_an_applied_batch_on_its_quiet_open_stream() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 2);
    let quiet = QuietPeer {
        peer: &peer,
        quiet: AtomicBool::new(false),
    };
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let first = receiver.advance(&quiet).await.unwrap().unwrap();
    let applied = receiver.advance(&quiet).await.unwrap().unwrap();
    assert_eq!(peer.acknowledgements.points(), [first]);
    // The stream stays open and silent; the acknowledgement for `applied` is
    // sent immediately on the open stream (`ADR-0422` Amendment 1 decision 1).
    // Wait until the second point is actually recorded, ignoring any stored
    // notification permit left by the acknowledgement of `first`.
    while peer.acknowledgements.points().len() < 2 {
        let sent = peer.acknowledgements.sent.notified();
        tokio::select! {
            result = receiver.advance(&quiet) => panic!("the quiet stream ended: {result:?}"),
            () = sent => {}
        }
    }
    assert_eq!(peer.acknowledgements.points(), [first, applied]);
    let requests = peer.requests.lock().unwrap();
    assert_eq!(requests.len(), 1, "acknowledging never reopens the stream");
    assert!(matches!(requests[0].phase, ReplicationPhase::Attach { .. }));
}

/// ADR-0413 decision 1: a frame holding only a hold receipt, or only another
/// control receipt that changes no frontier, is acknowledged like any other,
/// within the quiet window, on the open stream. (A service-audit-only frame
/// is acknowledged over the real source and wire in
/// `replication_tls_real_source_transfers_complete_bootstrap_and_attaches_exact_successor`.)
// req: REP-003, REP-006
#[tokio::test]
async fn hold_only_and_control_only_frames_are_each_acknowledged_on_the_open_stream() {
    for attribution in [
        ChangelogAttributionV3::ReplicationSourceHold,
        ChangelogAttributionV3::HistoryReclamation,
    ] {
        let (fixture, build) = fixture().await;
        let peer = receipts_with(fixture.manifest, &[attribution]);
        let quiet = QuietPeer {
            peer: &peer,
            quiet: AtomicBool::new(false),
        };
        let mut receiver = build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap();
        let applied = receiver.advance(&quiet).await.unwrap().unwrap();
        assert_eq!(applied, Point::from_receipt(&peer.receipts[0]).unwrap());
        let durable = std::time::Instant::now();
        let sent = peer.acknowledgements.sent.notified();
        tokio::select! {
            result = receiver.advance(&quiet) => panic!("the quiet stream ended: {result:?}"),
            () = sent => {}
        }
        // The quiet window is 20 ms; the slack absorbs scheduling only.
        assert!(
            durable.elapsed() < Duration::from_secs(2),
            "{attribution:?}: acknowledged after {:?}",
            durable.elapsed()
        );
        assert_eq!(peer.acknowledgements.points(), [applied], "{attribution:?}");
        assert_eq!(peer.requests.lock().unwrap().len(), 1, "{attribution:?}");
    }
}

/// A member whose vote moved above its applied epoch owes no acknowledgement
/// it could send. It keeps the quiet stream, on which the step it waits for
/// arrives, sends nothing on it and does not reopen.
// req: CPC-006, REP-003
#[tokio::test]
async fn continuous_receiver_behind_its_vote_keeps_a_quiet_stream() {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 2);
    let quiet = QuietPeer {
        peer: &peer,
        quiet: AtomicBool::new(false),
    };
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
    receiver.set_control_vote(Some(Arc::clone(&vote)));
    let first = receiver.advance(&quiet).await.unwrap().unwrap();
    let _second = receiver.advance(&quiet).await.unwrap().unwrap();
    vote.publish(peer.lineage.leadership_epoch().checked_next().unwrap());
    tokio::time::pause();
    let mut quiet_wait = Box::pin(receiver.advance(&quiet));
    // The first poll reaches the item wait and arms its deadline; a second,
    // after a second has passed, would see an acknowledgement window end.
    for _ in 0..2 {
        tokio::select! {
            biased;
            result = &mut quiet_wait => panic!("a member behind its vote reopened: {result:?}"),
            () = std::future::ready(()) => {}
        }
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    drop(quiet_wait);
    tokio::time::resume();
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    // ADR-0413 decision 1 under ADR-0387 decision 6a: no acknowledgement is
    // sent after the vote moved above the stream's epoch (`first` was
    // acknowledged before `vote.publish`, and `_second` is withheld).
    assert_eq!(peer.acknowledgements.points(), [first]);
}

/// ADR-0422 Amendment 1 decision 1: an acknowledging open stream sends its
/// `ReplicationAcknowledgement` immediately once a durable batch is owed,
/// without waiting for `ACKNOWLEDGEMENT_QUIET` (20 ms) or further frames,
/// while already-delivered frames still coalesce into one bounded batch.
// req: REP-002, REP-003, REP-006
#[tokio::test]
async fn open_stream_acknowledges_each_durable_batch_immediately_without_quiet_delay_while_backlog_coalesces()
 {
    let (fixture, build) = fixture().await;
    let peer = receipts(fixture.manifest, 2);
    let quiet = QuietPeer {
        peer: &peer,
        quiet: AtomicBool::new(false),
    };
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let first = receiver.advance(&quiet).await.unwrap().unwrap();
    let second = receiver.advance(&quiet).await.unwrap().unwrap();
    assert_eq!(peer.acknowledgements.points(), [first]);
    // Drain the notification stored when `first` was acknowledged so `sent`
    // below waits for `second`'s acknowledgement rather than returning at once.
    peer.acknowledgements.sent.notified().await;
    // Pause virtual time so any 20 ms `ACKNOWLEDGEMENT_QUIET` wait would stall
    // forever; immediate per-batch ack fires without advancing the clock.
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let sent = peer.acknowledgements.sent.notified();
    tokio::select! {
        result = receiver.advance(&quiet) => panic!("the quiet stream ended: {result:?}"),
        () = sent => {}
    }
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "open-stream acknowledgement waited for a timer instead of sending immediately"
    );
    tokio::time::resume();
    assert_eq!(peer.acknowledgements.points(), [first, second]);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
}

/// A source whose first stream carries no acknowledgement half (as a stream
/// opened before an epoch step cannot carry one) and then stays quiet; it
/// records when each open arrives.
struct HalflessFirstPeer {
    peer: ReceiptPeer,
    opens: Mutex<Vec<tokio::time::Instant>>,
    reopened: tokio::sync::Notify,
}
struct HalflessStream(Box<dyn ReplicationItemSource>);
impl ReplicationItemSource for HalflessStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            match self.0.next_item().await? {
                None => std::future::pending().await,
                item => Ok(item),
            }
        })
    }
}
impl ReplicationSourcePort for HalflessFirstPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            let first = {
                let mut opens = self.opens.lock().unwrap();
                opens.push(tokio::time::Instant::now());
                opens.len() == 1
            };
            if !first {
                self.reopened.notify_one();
                return std::future::pending().await;
            }
            Ok(Box::new(HalflessStream(self.peer.open(request).await?))
                as Box<dyn ReplicationItemSource>)
        })
    }
}

/// ADR-0413 decision 3 in the running worker: a stream that ends because it
/// cannot carry the owed acknowledgement is reopened within the quiet window,
/// not after the 250 ms retry pacing. The paused clock makes the bound exact.
// req: REP-003, REP-006
#[tokio::test(start_paused = true)]
async fn the_worker_reopens_to_acknowledge_without_retry_pacing() {
    let (fixture, build) = fixture().await;
    let peer = Arc::new(HalflessFirstPeer {
        peer: receipts(fixture.manifest, 2),
        opens: Mutex::new(vec![]),
        reopened: tokio::sync::Notify::new(),
    });
    let receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let mut worker =
        super::super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    tokio::select! {
        () = peer.reopened.notified() => {}
        result = worker.finished() => panic!("the follower stopped: {result:?}"),
    }
    let opens = peer.opens.lock().unwrap().clone();
    let gap = opens[1] - opens[0];
    assert!(
        gap < Duration::from_millis(250),
        "the acknowledging reopen waited {gap:?}"
    );
    worker.shutdown().await.unwrap();
}
