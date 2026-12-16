//! Continuous tail custody over a real published source and validated follower.
// req: REP-002, REP-003, REC-001, PERF-007
use super::*;
use crate::{
    replication_bootstrap::BootstrapSourceJobs, replication_source::PublishedReplicationSource,
};
use riffdb_service::{
    ReplicationFailure as Failure, ReplicationFuture, ReplicationItem, ReplicationItemSource,
    ReplicationPhase, ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{
    ChangelogHistoryStateV3, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, ReplicationSourceHoldIdV1,
};
use riffdb_storage_redb::RedbOperationalPorts;
use riffdb_types::{DigestKeyId, Timestamp};
use std::sync::Mutex;

#[path = "replication_follower_read_auth_tests.rs"]
mod read_auth;

#[path = "maintenance_staged_authorization_tests.rs"]
mod staged_authorization;

#[path = "replication_follower_columnar_tests.rs"]
mod columnar;

fn inputs() -> StartupValidationInputs {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    StartupValidationInputs::new(
        Timestamp::new(1000, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    )
}
struct Fixture {
    peer: FinitePeer,
    jobs: BootstrapReceiverJobs,
    manifest: Manifest,
    path: PathBuf,
    _scope: tempfile::TempDir,
}
struct FinitePeer {
    source: PublishedReplicationSource,
    ports: Arc<RedbOperationalPorts>,
    requests: Mutex<Vec<ReplicationRequest>>,
}
impl FinitePeer {
    fn history(&self) -> ChangelogHistoryStateV3 {
        self.ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history()
    }
}
// Explicit connection rollover after one real frame, including exact EOF when
// the source has no successor. No clock sleeps synchronize this test.
struct FiniteStream {
    source: Box<dyn ReplicationItemSource>,
    remaining: bool,
}
impl ReplicationItemSource for FiniteStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.source.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            if !std::mem::take(&mut self.remaining) {
                return Ok(None);
            }
            self.source.next_item().await
        })
    }
}
impl ReplicationSourcePort for FinitePeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request.clone());
            let source = self.source.open(request.clone()).await?;
            Ok(Box::new(FiniteStream {
                source,
                remaining: request.after_sequence < self.history().tail().sequence().get(),
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}
async fn fixture() -> (Fixture, BootstrapReceiverBuildJob) {
    fixture_with_setup(|_| {}).await
}

async fn fixture_with_setup(
    setup: impl FnOnce(&mut RedbOperationalPorts),
) -> (Fixture, BootstrapReceiverBuildJob) {
    let (scope, path) =
        crate::real_storage_support::temporary_database_scope("continuous-receiver");
    let mut startup = crate::startup::open_redb_startup(
        &path,
        inputs(),
        &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
    )
    .unwrap();
    let publications = startup.take_replication_publications().unwrap();
    let (_, _, _, _, _, mut ports) = startup.into_parts();
    setup(&mut ports);
    let ports = Arc::new(ports);
    let repository = ports
        .bootstrap_repository(&scope.path().join("source-artifacts"))
        .unwrap();
    let id = ReplicationSourceHoldIdV1::new([0x71; 16]).unwrap();
    let mut source = repository.begin(id).unwrap();
    while !source.advance().unwrap() {}
    let held = source.finish().unwrap();
    let manifest = held.manifest();
    let jobs = BootstrapReceiverJobs::new();
    let mut transfer = jobs
        .begin(scope.path().join("transfer"), manifest)
        .await
        .unwrap();
    for ordinal in 1..=manifest.page_count() {
        transfer
            .append(held.read_page(ordinal).unwrap().encode().unwrap())
            .await
            .unwrap();
    }
    drop(held);
    let mut build = transfer
        .materialize(
            scope.path().join("candidate"),
            false,
            inputs(),
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .await
        .unwrap();
    while !build.advance().await.unwrap() {}
    let peer = FinitePeer {
        source: PublishedReplicationSource::new(
            publications,
            BootstrapSourceJobs::from_repository(repository),
        ),
        ports,
        requests: Mutex::new(vec![]),
    };
    (
        Fixture {
            peer,
            jobs,
            manifest,
            path: scope.path().join("follower.redb"),
            _scope: scope,
        },
        build,
    )
}

#[tokio::test]
async fn continuous_receiver_attaches_after_local_ack_and_reconnects_without_idle_receipt_churn() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    assert_eq!(fixture.jobs.capacity.available_permits(), 0);
    let mut applied = receiver.advance(&fixture.peer).await.unwrap().unwrap();
    for _ in 0..8 {
        if applied == fixture.peer.history().tail() {
            break;
        }
        if let Some(next) = receiver.advance(&fixture.peer).await.unwrap() {
            assert!(next.sequence() > applied.sequence());
            applied = next;
        }
    }
    assert_eq!(applied, fixture.peer.history().tail());
    assert!(applied.sequence() > fixture.manifest.fence().history().tail().sequence());
    let after_attachment = fixture.peer.history();
    for _ in 0..4 {
        assert_eq!(receiver.advance(&fixture.peer).await.unwrap(), None);
    }
    assert_eq!(
        fixture.peer.history(),
        after_attachment,
        "idle reconnects cannot acknowledge acknowledgement receipts forever"
    );
    {
        let requests = fixture.peer.requests.lock().unwrap();
        assert!(matches!(requests[0].phase, ReplicationPhase::Attach { .. }));
        assert_eq!(
            requests[0].after_sequence,
            fixture.manifest.fence().history().tail().sequence().get()
        );
        // Every later open acknowledges the durable position (ADR-0413
        // decision 2); re-acknowledging it writes nothing.
        assert!(
            requests[1..]
                .iter()
                .all(|r| matches!(r.phase, ReplicationPhase::Follower { .. })
                    && r.after_sequence <= applied.sequence().get())
        );
    }
    receiver.close().await.unwrap();
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(reopened.applier.journal_tail_position().unwrap(), applied);
}

/// CPC-006 and decision 6a: once its persisted vote maps above the stream's
/// epoch, a member applies no newly received frame and sends no
/// acknowledgement of that epoch. Frames durable before the vote stay; the
/// refusal is the typed stale-epoch outcome. ADR-0403 decision 6: the member
/// still tails, without acknowledging, so a continued primary's frames at or
/// above the vote reach it; every request after the vote is a plain tail.
// req: CPC-006, CPC-027, REP-003
#[tokio::test]
async fn a_member_refuses_frames_and_acknowledgements_of_an_epoch_below_its_vote() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let epoch = fixture
        .manifest
        .fence()
        .history()
        .lineage()
        .leadership_epoch();
    let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
    // A vote at the stream's own epoch admits it: attach, then apply.
    vote.publish(epoch);
    receiver.set_control_vote(Some(Arc::clone(&vote)));
    let applied = receiver.advance(&fixture.peer).await.unwrap().unwrap();
    let sent = fixture.peer.requests.lock().unwrap().len();
    assert!(matches!(
        fixture.peer.requests.lock().unwrap()[0].phase,
        ReplicationPhase::Attach { .. }
    ));

    // The member votes for a higher term: nothing more is applied or
    // acknowledged, whether or not a stream is still open.
    vote.publish(epoch.checked_next().unwrap());
    for _ in 0..3 {
        assert_eq!(
            receiver.advance(&fixture.peer).await,
            Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::StaleEpoch
            ))
        );
    }
    assert!(
        fixture.peer.requests.lock().unwrap()[sent..]
            .iter()
            .all(|request| matches!(request.phase, ReplicationPhase::Tail)),
        "no acknowledgement of the old epoch is sent after the vote"
    );
    receiver.close().await.unwrap();
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(
        reopened.applier.journal_tail_position().unwrap(),
        applied,
        "frames durable before the vote stay; none after it is applied"
    );
}

struct WithheldPeer<'a> {
    peer: &'a FinitePeer,
    entered: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
}
struct WithheldStream {
    _source: Box<dyn ReplicationItemSource>,
    entered: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
}
impl Drop for WithheldStream {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl ReplicationItemSource for WithheldStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self._source.take_acknowledgements()
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            self.entered.notify_one();
            std::future::pending().await
        })
    }
}
impl ReplicationSourcePort for WithheldPeer<'_> {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            let source = self.peer.open(request).await?;
            Ok(Box::new(WithheldStream {
                _source: source,
                entered: Arc::clone(&self.entered),
                dropped: Arc::clone(&self.dropped),
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}

#[tokio::test]
async fn continuous_receiver_cancellation_recovers_a_lost_attachment_reply_from_local_state() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let readers = receiver.prepare_readers().await.unwrap();
    let historical = readers.latest().unwrap();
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
    assert!(
        after_attachment.tail().sequence() > fixture.manifest.fence().history().tail().sequence()
    );
    drop(receive);
    assert_eq!(
        readers.latest().unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    assert_eq!(historical.history(), fixture.manifest.fence().history());
    drop(historical);
    assert!(peer.dropped.load(Ordering::SeqCst));
    assert!(matches!(
        receiver.advance(&fixture.peer).await,
        Err(Failure::Unavailable)
    ));
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    let mut recovered = fixture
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
    assert_eq!(
        recovered
            .owner
            .as_ref()
            .unwrap()
            .value
            .journal_tail_position()
            .unwrap(),
        fixture.manifest.fence().history().tail()
    );
    let mut applied = None;
    for _ in 0..8 {
        applied = recovered.advance(&fixture.peer).await.unwrap().or(applied);
        if applied == Some(after_attachment.tail()) {
            break;
        }
    }
    assert_eq!(applied, Some(after_attachment.tail()));
    assert_eq!(
        fixture.peer.history(),
        after_attachment,
        "attachment retry is read-only even after a lost response"
    );
    assert!(matches!(
        fixture.peer.requests.lock().unwrap()[1].phase,
        ReplicationPhase::Attach { .. }
    ));
    recovered.close().await.unwrap();
}

struct ItemPeer {
    item: Mutex<Option<ReplicationItem>>,
}
struct ItemStream {
    item: Option<ReplicationItem>,
}
impl ReplicationItemSource for ItemStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move { Ok(self.item.take()) })
    }
}
impl ReplicationSourcePort for ItemPeer {
    fn open(&self, _: ReplicationRequest) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            Ok(Box::new(ItemStream {
                item: self.item.lock().unwrap().take(),
            }) as Box<dyn ReplicationItemSource>)
        })
    }
}

#[tokio::test]
async fn continuous_receiver_wrong_phase_or_corrupt_frame_fuses_without_advancing_the_prefix() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    for (index, item) in [
        crate::replication_bootstrap::manifest_item(vec![1]),
        ReplicationItem::Frame(vec![1].into()),
        ReplicationItem::Frame(vec![].into()),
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
        let peer = ItemPeer {
            item: Mutex::new(Some(item)),
        };
        let readers = receiver.prepare_readers().await.unwrap();
        assert_eq!(
            receiver.advance(&peer).await,
            Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::CorruptHistory
            ))
        );
        assert_eq!(receiver.advance(&peer).await, Err(Failure::Unavailable));
        assert_eq!(
            readers.latest().unwrap_err().kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(fixture.jobs.capacity.available_permits(), 1);
        let opened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            opened.applier.journal_tail_position().unwrap(),
            fixture.manifest.fence().history().tail()
        );
    }
    let lineage = fixture.manifest.fence().history().lineage();
    let wrong = ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation() + 1,
        lineage.leadership_epoch(),
        lineage.catalog_digest(),
    )
    .unwrap();
    assert!(
        fixture
            .jobs
            .reopen_follower(
                fixture.path.clone(),
                inputs(),
                wrong,
                fixture.manifest.fence().hold_id(),
                None
            )
            .await
            .is_err()
    );
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
}

/// A registered catalog V3 frame relabelled to `catalog` at its header's
/// catalog field; `reseal` recomputes the footer checksum as a peer would.
fn relabelled_frame(catalog: [u8; 32], reseal: bool) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let hex = include_str!(
        "../../../fixtures/replication/changelog-frame-v3-catalog-v3-promotion-retirement.hex"
    )
    .trim();
    let mut bytes: Vec<u8> = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    assert_eq!(
        ChangelogFrameV3::declared_catalog(&bytes),
        Some(riffdb_storage_api::AuthoritativeStateCatalogV3.digest())
    );
    // Magic, version, database ID, incarnation and epoch precede the catalog.
    bytes[42..74].copy_from_slice(&catalog);
    if reseal {
        // The footer is magic, total length and the checksum of the body.
        let end = bytes.len() - 48;
        let checksum: [u8; 32] = Sha256::digest(&bytes[..end]).into();
        let at = bytes.len() - 32;
        bytes[at..].copy_from_slice(&checksum);
    }
    bytes
}

// req: AFC-013, REP-010, REP-002
#[tokio::test]
async fn continuous_receiver_refuses_a_reserved_catalog_frame_as_an_unsupported_format() {
    // ADR-0399: a peer's frame naming the reserved catalog V1 or V2 is another
    // release's format. The receiver refuses it before decoding, so the typed
    // refusal does not depend on whether the build compiles the frozen-vector
    // decoders; a damaged V3 catalog field stays corruption.
    let mut damaged = riffdb_storage_api::AuthoritativeStateCatalogV3.digest();
    damaged[0] ^= 1;
    let cases = [
        (
            relabelled_frame(
                riffdb_storage_api::AuthoritativeStateCatalogV1.digest(),
                true,
            ),
            riffdb_service::ReplicationStreamErrorV3::UnsupportedFormat,
        ),
        (
            relabelled_frame(
                riffdb_storage_api::AuthoritativeStateCatalogV2.digest(),
                true,
            ),
            riffdb_service::ReplicationStreamErrorV3::UnsupportedFormat,
        ),
        (
            relabelled_frame(
                riffdb_storage_api::AuthoritativeStateCatalogV2.digest(),
                false,
            ),
            riffdb_service::ReplicationStreamErrorV3::UnsupportedFormat,
        ),
        (
            relabelled_frame(damaged, false),
            riffdb_service::ReplicationStreamErrorV3::CorruptHistory,
        ),
    ];
    let (fixture, build) = fixture().await;
    let mut receiver = Some(
        build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap(),
    );
    for (frame, expected) in cases {
        let mut current = match receiver.take() {
            Some(current) => current,
            None => fixture
                .jobs
                .reopen_follower(
                    fixture.path.clone(),
                    inputs(),
                    fixture.manifest.fence().history().lineage(),
                    fixture.manifest.fence().hold_id(),
                    Some(fixture.manifest),
                )
                .await
                .unwrap(),
        };
        let peer = ItemPeer {
            item: Mutex::new(Some(ReplicationItem::Frame(frame.into()))),
        };
        assert_eq!(current.advance(&peer).await, Err(Failure::Source(expected)));
        drop(current);
        let opened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            opened.applier.journal_tail_position().unwrap(),
            fixture.manifest.fence().history().tail(),
            "a refused frame applies nothing"
        );
        drop(opened);
    }
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
}

#[tokio::test]
async fn continuous_receiver_cancelled_blocking_apply_retains_the_sole_writer_until_completion() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let owner = receiver.owner.take().unwrap();
    drop(receiver);
    let owner = run_step(owner, |mut applier, _| {
        applier.acknowledge_durable_position()?;
        Ok(applier)
    })
    .await
    .unwrap();
    let lineage = fixture.manifest.fence().history().lineage();
    let position = fixture.manifest.fence().history().tail();
    let mut source = fixture
        .peer
        .source
        .open(ReplicationRequest {
            cutover_reports: Default::default(),
            replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            phase: ReplicationPhase::Attach {
                manifest: fixture.manifest.encode().unwrap(),
            },
            after_sequence: position.sequence().get(),
            after_hash: position.history_hash(),
            after_frontier: position.frontier(),
            readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
            catalog_digest: lineage.catalog_digest(),
            maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
            maximum_transitions: MAX_STAGED_COMMANDS as u64,
        })
        .await
        .unwrap();
    let Some(ReplicationItem::Frame(bytes)) = source.next_item().await.unwrap() else {
        panic!("source frame");
    };
    drop(source);
    let (started, observing) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    // Pause real storage after the durable apply and before its caller regains
    // ownership. Cancellation must not release the engine or receiver slot.
    let waiter = tokio::spawn(run_step(owner, move |mut applier, flag| {
        let applied = applier.apply_frame(&bytes)?;
        started.send(applied).unwrap();
        blocked.recv().unwrap();
        check_cancel(flag)?;
        applier.acknowledge_durable_position()?;
        Ok(applier)
    }));
    let applied = observing.await.unwrap();
    waiter.abort();
    assert!(matches!(waiter.await, Err(error) if error.is_cancelled()));
    assert_eq!(fixture.jobs.capacity.available_permits(), 0);
    assert!(riffdb_storage_redb::RedbFollowerStore::open(&fixture.path).is_err());
    release.send(()).unwrap();
    drop(
        Arc::clone(&fixture.jobs.capacity)
            .acquire_owned()
            .await
            .unwrap(),
    );
    let recovered = fixture
        .jobs
        .reopen_follower(
            fixture.path.clone(),
            inputs(),
            lineage,
            fixture.manifest.fence().hold_id(),
            Some(fixture.manifest),
        )
        .await
        .unwrap();
    assert_eq!(
        recovered
            .owner
            .as_ref()
            .unwrap()
            .value
            .journal_tail_position()
            .unwrap(),
        applied
    );
    // Every open acknowledges the durable position (ADR-0413 decision 2).
    assert!(recovered.attachment.is_none());
    recovered.close().await.unwrap();
}

#[cfg(test)]
#[path = "replication_follower_reporting_tests.rs"]
mod reporting;

struct WorkerPeer {
    peer: FinitePeer,
    calls: std::sync::atomic::AtomicUsize,
    waiting: tokio::sync::Notify,
    terminal: bool,
}

struct IdleWorkerPeer {
    peer: FinitePeer,
    idle_calls: Mutex<Vec<tokio::time::Instant>>,
}
impl ReplicationSourcePort for IdleWorkerPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            if request.after_sequence == self.peer.history().tail().sequence().get() {
                let count = {
                    let mut calls = self.idle_calls.lock().unwrap();
                    calls.push(tokio::time::Instant::now());
                    calls.len()
                };
                if count <= 4 {
                    return Err(Failure::Unavailable);
                }
                if count == 10 {
                    return Err(Failure::AuthorizationDenied);
                }
            }
            self.peer.open(request).await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn follower_worker_clean_eof_resets_failure_backoff_and_stays_fixed() {
    let (fixture, build) = fixture().await;
    let receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let peer = Arc::new(IdleWorkerPeer {
        peer: fixture.peer,
        idle_calls: Mutex::new(Vec::new()),
    });
    let mut worker = super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    assert_eq!(worker.finished().await, Err(Failure::AuthorizationDenied));
    let calls = peer.idle_calls.lock().unwrap();
    assert_eq!(calls.len(), 10);
    for (i, pair) in calls[..5].windows(2).enumerate() {
        assert_eq!(pair[1] - pair[0], Duration::from_millis(250 << i));
    }
    for pair in calls[4..].windows(2) {
        assert_eq!(pair[1] - pair[0], Duration::from_millis(250));
    }
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
}
impl ReplicationSourcePort for WorkerPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.terminal {
                return Err(Failure::AuthorizationDenied);
            }
            if call == 0 {
                return Err(Failure::Unavailable);
            }
            if request.after_sequence == self.peer.history().tail().sequence().get() {
                self.waiting.notify_one();
                return std::future::pending().await;
            }
            self.peer.open(request).await
        })
    }
}

#[tokio::test]
async fn follower_worker_retries_transient_source_failure_and_drains_on_shutdown() {
    let (fixture, build) = fixture().await;
    let receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let peer = Arc::new(WorkerPeer {
        peer: fixture.peer,
        calls: 0.into(),
        waiting: tokio::sync::Notify::new(),
        terminal: false,
    });
    let worker = super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    peer.waiting.notified().await;
    assert!(peer.calls.load(Ordering::SeqCst) >= 3);
    assert_eq!(fixture.jobs.capacity.available_permits(), 0);
    worker.shutdown().await.unwrap();
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    let checked = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(
        checked.applier.journal_tail_history().unwrap(),
        peer.peer.history()
    );
}

#[tokio::test]
async fn follower_worker_terminal_source_refusal_stops_without_retry_and_releases_engine() {
    let (fixture, build) = fixture().await;
    let receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let peer = Arc::new(WorkerPeer {
        peer: fixture.peer,
        calls: 0.into(),
        waiting: tokio::sync::Notify::new(),
        terminal: true,
    });
    let mut worker = super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    assert_eq!(worker.finished().await, Err(Failure::AuthorizationDenied));
    assert_eq!(peer.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    assert!(crate::startup::open_redb_follower_startup(&fixture.path, inputs()).is_ok());
}

/// A source that answers its first `refusals` opens with `refusal`, then
/// serves, parking at its tail.
struct RefusingWorkerPeer {
    peer: FinitePeer,
    calls: std::sync::atomic::AtomicUsize,
    refusals: usize,
    refusal: riffdb_service::ReplicationStreamErrorV3,
    waiting: tokio::sync::Notify,
}
impl ReplicationSourcePort for RefusingWorkerPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) < self.refusals {
                return Err(Failure::Source(self.refusal));
            }
            if request.after_sequence == self.peer.history().tail().sequence().get() {
                self.waiting.notify_one();
                return std::future::pending().await;
            }
            self.peer.open(request).await
        })
    }
}

/// Under a control plane a follower behind its source's epoch step (the
/// source answers `StaleEpoch`) reconnects at the bounded backoff and
/// resumes, keeping its store and reads, as a Raft follower behind a term
/// does; only a foreign lineage is terminal.
// req: CPC-027, REP-003
#[tokio::test(start_paused = true)]
async fn a_control_plane_follower_behind_a_step_reconnects_and_only_a_foreign_lineage_is_terminal()
{
    use riffdb_service::ReplicationStreamErrorV3 as Refusal;
    for (refusal, terminal) in [
        (Refusal::StaleEpoch, false),
        (Refusal::ForeignLineage, true),
    ] {
        let (fixture, build) = fixture().await;
        let mut receiver = build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap();
        let epoch = fixture
            .manifest
            .fence()
            .history()
            .lineage()
            .leadership_epoch();
        let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
        vote.publish(epoch);
        receiver.set_control_vote(Some(vote));
        let peer = Arc::new(RefusingWorkerPeer {
            peer: fixture.peer,
            calls: 0.into(),
            refusals: 3,
            refusal,
            waiting: tokio::sync::Notify::new(),
        });
        let mut worker =
            super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
        if terminal {
            assert_eq!(worker.finished().await, Err(Failure::Source(refusal)));
            assert_eq!(peer.calls.load(Ordering::SeqCst), 1, "no retry");
            assert_eq!(fixture.jobs.capacity.available_permits(), 1);
            continue;
        }
        // Bounded on the paused clock: the backoff totals under a minute.
        tokio::select! {
            () = peer.waiting.notified() => {}
            result = worker.finished() => {
                panic!("the follower stopped after {refusal:?}: {result:?}")
            }
            () = tokio::time::sleep(Duration::from_secs(600)) => {
                panic!("the follower never reached the tail after {refusal:?}")
            }
        }
        assert!(
            peer.calls.load(Ordering::SeqCst) > 3,
            "the follower reconnected after {refusal:?} and reached the tail"
        );
        worker.shutdown().await.unwrap();
        assert_eq!(fixture.jobs.capacity.available_permits(), 1);
        let checked = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            checked.applier.journal_tail_history().unwrap(),
            peer.peer.history()
        );
    }
}

/// A stream that fails its first read with `refusal`: the source refused
/// the follower after the open succeeded.
struct RefusedStream(riffdb_service::ReplicationStreamErrorV3);
impl ReplicationItemSource for RefusedStream {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        let refusal = self.0;
        Box::pin(async move { Err(Failure::Source(refusal)) })
    }
}

/// A source whose first `refusals` streams open and then fail their first
/// read with `refusal`, then serves, parking at its tail.
struct RefusingStreamPeer {
    peer: FinitePeer,
    calls: std::sync::atomic::AtomicUsize,
    refusals: usize,
    refusal: riffdb_service::ReplicationStreamErrorV3,
    waiting: tokio::sync::Notify,
}
impl ReplicationSourcePort for RefusingStreamPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) < self.refusals {
                return Ok(Box::new(RefusedStream(self.refusal)) as Box<dyn ReplicationItemSource>);
            }
            if request.after_sequence == self.peer.history().tail().sequence().get() {
                self.waiting.notify_one();
                return std::future::pending().await;
            }
            self.peer.open(request).await
        })
    }
}

/// The source refusing a stream it already opened as stale-epoch (its
/// leadership moved to a later term, or it stepped its epoch) is, under a
/// control plane, the same follower behind a step as a refused open: the
/// follower keeps its store and reconnects. Without a control plane the
/// refusal stays terminal. Before the fix a mid-stream refusal dropped the
/// store's writer and stopped the follower runtime, so its database left
/// service and its control plane went unreachable (the WP-983 leadership-blip
/// defect).
// req: CPC-027, REP-003
#[tokio::test(start_paused = true)]
async fn a_control_plane_follower_refused_mid_stream_as_stale_epoch_reconnects() {
    use riffdb_service::ReplicationStreamErrorV3 as Refusal;
    for controlled in [true, false] {
        let (fixture, build) = fixture().await;
        let mut receiver = build
            .publish_and_follow(fixture.path.clone())
            .await
            .unwrap();
        if controlled {
            let epoch = fixture
                .manifest
                .fence()
                .history()
                .lineage()
                .leadership_epoch();
            let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
            vote.publish(epoch);
            receiver.set_control_vote(Some(vote));
        }
        let peer = Arc::new(RefusingStreamPeer {
            peer: fixture.peer,
            calls: 0.into(),
            refusals: 3,
            refusal: Refusal::StaleEpoch,
            waiting: tokio::sync::Notify::new(),
        });
        let mut worker =
            super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
        if !controlled {
            assert_eq!(
                worker.finished().await,
                Err(Failure::Source(Refusal::StaleEpoch))
            );
            assert_eq!(peer.calls.load(Ordering::SeqCst), 1, "no retry");
            assert_eq!(fixture.jobs.capacity.available_permits(), 1);
            continue;
        }
        // Bounded on the paused clock: the backoff totals under a minute.
        tokio::select! {
            () = peer.waiting.notified() => {}
            result = worker.finished() => {
                panic!("the follower stopped after a mid-stream refusal: {result:?}")
            }
            () = tokio::time::sleep(Duration::from_secs(600)) => {
                panic!("the follower never reached the tail after a mid-stream refusal")
            }
        }
        assert!(peer.calls.load(Ordering::SeqCst) > 3, "it reconnected");
        worker.shutdown().await.unwrap();
        assert_eq!(fixture.jobs.capacity.available_permits(), 1);
        let checked = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
        assert_eq!(
            checked.applier.journal_tail_history().unwrap(),
            peer.peer.history()
        );
    }
}

#[tokio::test]
async fn dropping_follower_worker_requests_stop_and_preserves_drain_custody() {
    let (fixture, build) = fixture().await;
    let receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let peer = Arc::new(WorkerPeer {
        peer: fixture.peer,
        calls: 0.into(),
        waiting: tokio::sync::Notify::new(),
        terminal: false,
    });
    let worker = super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    peer.waiting.notified().await;
    drop(worker);
    // Real capacity release, rather than a delay or a task-handle drop, proves
    // that the engine can be reopened after the caller abandons its supervisor.
    let drained = fixture.jobs.capacity.acquire().await.unwrap();
    let checked = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(
        checked.applier.journal_tail_history().unwrap(),
        peer.peer.history()
    );
    drop(drained);
}

/// ADR-0403 decision 6: once an applied step raises the published lineage,
/// the receiver's vote fence reads the stepped epoch, so a vote for it admits
/// the member again. A lineage of another incarnation or a lower epoch never
/// moves it.
// req: CPC-006, CPC-027
#[tokio::test]
async fn a_receiver_follows_an_applied_step_but_never_another_lineage() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let lineage = receiver.lineage;
    let epoch = lineage.leadership_epoch();
    let stepped = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation(),
        epoch.checked_next().unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
    vote.publish(stepped.leadership_epoch());
    receiver.set_control_vote(Some(Arc::clone(&vote)));
    assert!(
        !receiver.vote_admits_lineage(),
        "the vote is above the lineage"
    );

    let other_incarnation = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation() + 1,
        stepped.leadership_epoch().checked_next().unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    receiver.follow_applied_lineage(other_incarnation);
    assert!(
        receiver.lineage == lineage,
        "another incarnation is not followed"
    );

    receiver.follow_applied_lineage(stepped);
    assert!(receiver.lineage == stepped);
    assert!(
        receiver.vote_admits_lineage(),
        "the stepped epoch meets the vote"
    );

    receiver.follow_applied_lineage(lineage);
    assert!(receiver.lineage == stepped, "the lineage never moves down");
    receiver.close().await.unwrap();
}

/// A source that refuses every open with `StaleEpoch` while `refusing` is
/// set, signalling each open, then serves and parks at its tail.
struct StallingPeer {
    peer: FinitePeer,
    refusing: std::sync::atomic::AtomicBool,
    calls: std::sync::atomic::AtomicUsize,
    called: tokio::sync::Notify,
    waiting: tokio::sync::Notify,
}
impl ReplicationSourcePort for StallingPeer {
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.called.notify_one();
            if self.refusing.load(Ordering::SeqCst) {
                return Err(Failure::Source(
                    riffdb_service::ReplicationStreamErrorV3::StaleEpoch,
                ));
            }
            if request.after_sequence == self.peer.history().tail().sequence().get() {
                self.waiting.notify_one();
                return std::future::pending().await;
            }
            self.peer.open(request).await
        })
    }
}

/// Counts operational events carrying one event code.
#[derive(Clone, Default)]
struct EventCodeCounter(Arc<std::sync::atomic::AtomicUsize>, &'static str);
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventCodeCounter {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Code<'a>(&'a str, bool);
        impl tracing::field::Visit for Code<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "event_code" && value == self.0 {
                    self.1 = true;
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut code = Code(self.1, false);
        event.record(&mut code);
        if code.1 {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Hazard (b): a control-plane follower whose source keeps refusing it as
/// behind an epoch step keeps its bounded retry, and after
/// `STALL_REPORT_ATTEMPTS` refusals reports the stall: its replication health
/// is degraded (its source head reads unknown) and exactly one RDB-LOG-0308
/// event is written however long the stall lasts. Once the source serves it
/// again the report clears.
// req: CPC-027, REP-003
#[tokio::test(start_paused = true)]
async fn a_follower_stalled_behind_a_step_reports_once_and_keeps_retrying() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let counter = EventCodeCounter(Arc::default(), "RDB-LOG-0308");
    let _events =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(counter.clone()));
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let epoch = fixture
        .manifest
        .fence()
        .history()
        .lineage()
        .leadership_epoch();
    let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
    vote.publish(epoch);
    receiver.set_control_vote(Some(vote));
    let reads = receiver.prepare_readers().await.unwrap();
    let peer = Arc::new(StallingPeer {
        peer: fixture.peer,
        refusing: true.into(),
        calls: 0.into(),
        called: tokio::sync::Notify::new(),
        waiting: tokio::sync::Notify::new(),
    });
    let mut worker = super::worker::RunningFollowerReceiver::start(receiver, peer.clone()).unwrap();
    let attempts = usize::try_from(super::worker::STALL_REPORT_ATTEMPTS).unwrap();
    let mut seen = 0;
    // Each open is observed in turn; the paused clock runs the backoff.
    while seen < attempts + 4 {
        tokio::select! {
            () = peer.called.notified() => {}
            result = worker.finished() => panic!("the follower stopped: {result:?}"),
        }
        seen = peer.calls.load(Ordering::SeqCst);
        if seen + 1 == attempts {
            assert!(
                !reads.source_stalled(),
                "fewer than the bounded number of refusals reports nothing"
            );
            assert_eq!(counter.0.load(Ordering::SeqCst), 0);
        }
        if seen > attempts {
            assert!(
                reads.source_stalled(),
                "after {attempts} refusals the stall is reported"
            );
        }
    }
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        1,
        "one deduplicated event however long the stall lasts"
    );
    let view = reads.latest().unwrap();
    let statistics =
        crate::process_graph::follower_replication_statistics(&view, reads.source_stalled())
            .unwrap();
    assert_eq!(
        riffdb_service::ComponentHealth::replication(statistics).status(),
        riffdb_service::HealthComponentStatus::Degraded,
        "a stalled follower's replication health is degraded"
    );
    peer.refusing.store(false, Ordering::SeqCst);
    tokio::select! {
        () = peer.waiting.notified() => {}
        result = worker.finished() => panic!("the follower stopped: {result:?}"),
    }
    assert!(
        !reads.source_stalled(),
        "the report clears once the source serves the follower"
    );
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    worker.shutdown().await.unwrap();
}

#[path = "replication_follower_drain_tests.rs"]
mod drain;
