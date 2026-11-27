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
        assert!(
            requests[1..]
                .iter()
                .all(|r| matches!(r.phase, ReplicationPhase::Tail)
                    && r.after_sequence <= applied.sequence().get())
        );
    }
    receiver.close().await.unwrap();
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
    let reopened = crate::startup::open_redb_follower_startup(&fixture.path, inputs()).unwrap();
    assert_eq!(reopened.applier.durable_position().unwrap(), applied);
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
            .durable_position()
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
        ReplicationItem::BootstrapManifest(vec![1]),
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
            opened.applier.durable_position().unwrap(),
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
            opened.applier.durable_position().unwrap(),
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
            .durable_position()
            .unwrap(),
        applied
    );
    assert!(recovered.attachment.is_none());
    assert!(recovered.report_pending);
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
        checked.applier.durable_history().unwrap(),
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
        checked.applier.durable_history().unwrap(),
        peer.peer.history()
    );
    drop(drained);
}

#[tokio::test]
async fn follower_worker_auto_failover_refreshes_on_primary_activity_and_fences_epoch_on_timeout() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let hold_id = fixture.manifest.fence().hold_id();
    let other_voter = ReplicationSourceHoldIdV1::new([0x72; 16]).unwrap();
    let coord = crate::replication_source::AutoFailoverCoordinator::new(
        vec![hold_id, other_voter],
        hold_id,
        Duration::from_secs(10),
        Duration::from_secs(20),
        std::time::Instant::now() - Duration::from_secs(25),
    )
    .unwrap();
    receiver.set_auto_failover(Some(coord));
    // Receiving a live stream and frame from the primary records primary activity,
    // resetting the election timeout so poll_auto_failover_election returns None.
    let applied = receiver.advance(&fixture.peer).await.unwrap().unwrap();
    assert!(applied.sequence() > fixture.manifest.fence().history().tail().sequence());
    assert_eq!(receiver.poll_auto_failover_election(Instant::now()), None);
    let promised_handle = receiver.promised_epoch_handle();
    let initial_epoch = fixture
        .manifest
        .fence()
        .history()
        .lineage()
        .leadership_epoch();
    assert_eq!(promised_handle.load(Ordering::SeqCst), initial_epoch.get());

    // Now configure an already-expired coordinator and run the supervised follower worker
    // against a transiently unavailable primary; the worker must trigger election and
    // fence its promised leadership epoch to initial_epoch + 1.
    let expired_coord = crate::replication_source::AutoFailoverCoordinator::new(
        vec![hold_id, other_voter],
        hold_id,
        Duration::from_secs(10),
        Duration::from_secs(20),
        std::time::Instant::now() - Duration::from_secs(25),
    )
    .unwrap();
    receiver.set_auto_failover(Some(expired_coord));
    let peer = Arc::new(WorkerPeer {
        peer: fixture.peer,
        calls: 0.into(),
        waiting: tokio::sync::Notify::new(),
        terminal: false,
    });
    let mut worker = super::worker::RunningFollowerReceiver::start(receiver, peer).unwrap();
    assert_eq!(
        worker.finished().await,
        Err(Failure::Source(
            riffdb_service::ReplicationStreamErrorV3::StaleEpoch
        ))
    );
    assert_eq!(
        promised_handle.load(Ordering::SeqCst),
        initial_epoch.checked_next().unwrap().get()
    );
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
}

#[tokio::test]
async fn f48_auto_failover_election_is_suppressed_while_local_cutover_backfill_is_pending() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let hold_id = fixture.manifest.fence().hold_id();
    let other_voter = ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap();
    // Manual clock: one base instant, and every `now` is that instant plus an
    // offset. Nothing is read from the clock again and nothing is subtracted
    // from it, so the test cannot drift or underflow on a freshly booted host.
    let t0 = std::time::Instant::now();
    let at = |offset: Duration| -> Instant { (t0 + offset).into() };
    let election_timeout = Duration::from_secs(20);
    let coord = crate::replication_source::AutoFailoverCoordinator::new(
        vec![hold_id, other_voter],
        hold_id,
        Duration::from_secs(10),
        election_timeout,
        t0,
    )
    .unwrap();
    // This follower is voter rank 0, so its effective timeout has no offset.
    assert_eq!(coord.effective_election_timeout(), election_timeout);
    receiver.set_auto_failover(Some(coord));
    let tick = Duration::from_nanos(1);

    // A multi-slice local cutover backfill is in progress. No renewal has been
    // answered, so the normal election timeout applies from the last frame.
    receiver.pending_cutover = Some((vec![0x01], None));
    let promised = receiver.promised_epoch_handle();
    let before = promised.load(Ordering::SeqCst);
    for offset in [election_timeout / 2, election_timeout - tick] {
        assert!(
            !receiver.should_start_auto_failover_election(at(offset)),
            "no election before the timeout during pending_cutover backfill at {offset:?}"
        );
        assert_eq!(receiver.poll_auto_failover_election(at(offset)), None);
    }
    // Nothing is promised while the election is not due.
    assert_eq!(promised.load(Ordering::SeqCst), before);

    // A renewal the primary answered moves the baseline, and only that.
    let renewed = election_timeout - tick;
    receiver
        .auto_failover
        .as_mut()
        .unwrap()
        .record_answered_renewal(t0 + renewed);
    assert_eq!(promised.load(Ordering::SeqCst), before);
    for offset in [election_timeout, renewed + election_timeout - tick] {
        assert!(
            !receiver.should_start_auto_failover_election(at(offset)),
            "an answered renewal must defer the election at {offset:?}"
        );
    }
    assert!(receiver.pending_cutover.is_some());

    // Renewals then stop being answered: the election is due one timeout after
    // the last answered one, and is submitted once per election timeout, not
    // once per backfill slice.
    let bound = renewed + election_timeout;
    assert!(
        receiver.should_start_auto_failover_election(at(bound)),
        "a follower whose renewals go unanswered must elect during backfill"
    );
    for offset in [bound + tick, bound + election_timeout - tick] {
        assert!(
            !receiver.should_start_auto_failover_election(at(offset)),
            "a second submission within one election timeout at {offset:?}"
        );
        assert_eq!(receiver.poll_auto_failover_election(at(offset)), None);
    }
    assert_eq!(promised.load(Ordering::SeqCst), before);
    assert!(
        receiver
            .poll_auto_failover_election(at(bound + election_timeout))
            .is_some()
    );
    assert!(!receiver.should_start_auto_failover_election(at(bound + election_timeout + tick)));

    // Once pending_cutover clears (and without fresh primary activity), the
    // normal, unpaced election eligibility resumes.
    receiver.pending_cutover = None;
    assert!(receiver.should_start_auto_failover_election(at(bound)));
    assert!(receiver.should_start_auto_failover_election(at(bound + tick)));
}

#[tokio::test]
async fn idle_primary_quorum_lease_stays_alive_with_connected_follower_worker() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let hold_id = fixture.manifest.fence().hold_id();
    let lease_duration = Duration::from_millis(120);
    let election_timeout = Duration::from_millis(360);
    let primary_routing = crate::runtime_support::RuntimeRoutingState::new();
    let tracker = crate::replication_source::PrimaryQuorumLeaseTracker::new(
        vec![hold_id],
        lease_duration,
        election_timeout,
        primary_routing.clone(),
        std::time::Instant::now(),
    )
    .unwrap();
    let monitor = tracker.spawn_monitor();
    let source = Arc::new(
        fixture
            .peer
            .source
            .with_lease_tracker(Some(Arc::clone(&tracker))),
    );
    let coord = crate::replication_source::AutoFailoverCoordinator::new(
        vec![hold_id],
        hold_id,
        lease_duration,
        election_timeout,
        std::time::Instant::now(),
    )
    .unwrap();
    receiver.set_auto_failover(Some(coord));
    let worker = super::worker::RunningFollowerReceiver::start(receiver, source).unwrap();

    // Wait deterministically until the idle voter follower has delivered
    // multiple periodic stream refreshes across > 2x lease_duration; the
    // primary quorum lease must stay alive and unfenced throughout.
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), async {
        while tracker.voter_refresh_count() < 4 || started.elapsed() < lease_duration * 2 {
            assert!(
                !tracker.is_fenced() && primary_routing.is_routing_allowed(),
                "connected idle voter follower must keep primary quorum lease alive across refreshes"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle voter follower must deliver >=4 quorum lease refreshes within timeout");
    assert!(
        !tracker.is_fenced() && primary_routing.is_routing_allowed(),
        "connected idle voter follower must refresh primary quorum lease within lease_duration"
    );

    // Once the follower stops, the primary lease monitor must expire and self-fence.
    worker.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !(tracker.is_fenced() && !primary_routing.is_routing_allowed()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("primary must self-fence after voter follower disconnects beyond lease_duration");
    monitor.abort();
}

#[tokio::test]
async fn follower_worker_with_promotion_controller_submits_auto_failover_without_fencing_routing() {
    let (fixture, build) = fixture().await;
    let mut receiver = build
        .publish_and_follow(fixture.path.clone())
        .await
        .unwrap();
    let hold_id = fixture.manifest.fence().hold_id();
    let other_voter = ReplicationSourceHoldIdV1::new([0x72; 16]).unwrap();
    let expired_coord = crate::replication_source::AutoFailoverCoordinator::new(
        vec![hold_id, other_voter],
        hold_id,
        Duration::from_millis(50),
        Duration::from_millis(120),
        std::time::Instant::now() - Duration::from_secs(1),
    )
    .unwrap();
    receiver.set_auto_failover(Some(expired_coord));
    let peer = Arc::new(WorkerPeer {
        peer: fixture.peer,
        calls: 0.into(),
        waiting: tokio::sync::Notify::new(),
        terminal: false,
    });
    let follower_routing = crate::runtime_support::RuntimeRoutingState::new();
    let (controller, mut triggers) = crate::promotion_admission::PromotionController::channel();
    let worker = super::worker::RunningFollowerReceiver::start_with_routing_and_promotion(
        receiver,
        peer,
        follower_routing.clone(),
        Some(Arc::clone(&controller)),
    )
    .unwrap();

    let trigger = tokio::time::timeout(Duration::from_secs(2), triggers.recv())
        .await
        .expect("auto-failover trigger timed out")
        .expect("promotion channel closed");
    assert!(matches!(
        trigger,
        crate::promotion_admission::PromotionTrigger::AutoFailover
    ));
    assert!(
        follower_routing.is_routing_allowed(),
        "follower worker must not self-fence routing before daemon promotion drains and cuts over"
    );
    worker.shutdown().await.unwrap();
    assert_eq!(fixture.jobs.capacity.available_permits(), 1);
}

#[path = "replication_follower_drain_tests.rs"]
mod drain;
