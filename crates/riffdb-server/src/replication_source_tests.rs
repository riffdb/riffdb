//! Real source storage composed with the production item adapter.
// req: REP-002, REP-003, REC-001, PERF-007
use super::*;
use crate::replication_bootstrap::BootstrapSourceJobs;
use crate::replication_publication::ReplicationPublication;
use riffdb_service::{ReplicationItem, ReplicationPhase};
use riffdb_storage_api::{
    ChangelogFrameV3, ChangelogPublicationPort, ReadableCapabilityDigestInventory,
    ReadableDigestKey, ReadableIdempotencyDigestInventory,
    ReplicationBootstrapManifestV1 as Manifest, ReplicationBootstrapPageV3 as Page,
    ReplicationBootstrapTranscriptV3, StartupValidationInputs,
};
use riffdb_types::{DigestKeyId, DualFrontier, Timestamp};

/// Opens a `Follower` stream and applies its open's acknowledgement, which is
/// the stream's first pending one (`ADR-0416` decision 2), as the transport
/// does beside the frames.
async fn open_acknowledged(
    source: &PublishedReplicationSource,
    request: ReplicationRequest,
) -> Result<Box<dyn riffdb_service::ReplicationItemSource>, ReplicationFailure> {
    let mut stream = source.open(request).await?;
    let mut half = stream
        .take_acknowledgements()
        .expect("an acknowledgement half");
    let point = half.take_pending().expect("the open's acknowledgement");
    half.acknowledge(point).await?;
    // The hold persists lazily, off the acknowledgement (`ADR-0413`
    // Amendment 1 decision 3); these tests read the persisted advance.
    source.bootstrap.hold_persistence().settled().await;
    Ok(stream)
}

#[tokio::test]
/// Under Hardened, which keeps no journal suffix, a hold persists through
/// ADR-0296's Immediate control transaction and its hold receipt (`ADR-0413`
/// Amendment 1 decision 3, kept by Amendment 2 decision 1).
async fn production_source_bootstrap_resumes_exact_pages_and_attaches_to_retained_successors() {
    let (_scope, path) = crate::real_storage_support::temporary_database_scope("production-source");
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    let startup = crate::startup::open_redb_startup_with_commit_profile(
        &path,
        StartupValidationInputs::new(
            Timestamp::new(1000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        ),
        &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
        riffdb_storage_redb::RedbCommitProfile::Hardened,
    )
    .unwrap();
    let (database_id, _, _, _, _, mut ports) = startup.into_parts();
    let root = path.parent().unwrap().join("source-artifacts");
    let jobs = BootstrapSourceJobs::from_repository(ports.bootstrap_repository(&root).unwrap());
    let (publisher, publications) = ReplicationPublication::channel();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let history = pin.authoritative_state_v3().unwrap().history();
    publisher.observe_published_snapshot_v3(pin);
    let source = PublishedReplicationSource::new(publications, jobs);
    let id = [0x62; 16];
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: history.lineage().database_id(),
        phase: ReplicationPhase::Bootstrap {
            hold_id: id,
            resume_manifest: vec![],
            after_page: 0,
        },
        history_incarnation: history.lineage().history_incarnation(),
        leadership_epoch: history.lineage().leadership_epoch().get(),
        after_sequence: 0,
        after_hash: [0; 32],
        after_frontier: DualFrontier::INITIAL,
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: history.lineage().catalog_digest(),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
    };
    for changed in 0..4 {
        let mut wrong = request.clone();
        match changed {
            0 => wrong.catalog_digest = [0; 32],
            1 => wrong.history_incarnation += 1,
            2 => wrong.leadership_epoch += 1,
            _ => wrong.catalog_digest = riffdb_storage_api::AuthoritativeStateCatalogV1.digest(),
        }
        assert!(source.open(wrong).await.is_err());
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    }
    let mut stream = source.open(request.clone()).await.unwrap();
    let Some(ReplicationItem::BootstrapManifest {
        manifest: bytes, ..
    }) = stream.next_item().await.unwrap()
    else {
        panic!("manifest first")
    };
    let manifest = Manifest::decode(&bytes).unwrap();
    assert_eq!(manifest.fence().history(), history);
    let mut transcript = ReplicationBootstrapTranscriptV3::new(manifest.fence());
    let Some(ReplicationItem::BootstrapPage(bytes)) = stream.next_item().await.unwrap() else {
        panic!("page one")
    };
    transcript.observe(&Page::decode(&bytes).unwrap()).unwrap();
    drop(stream);
    // The source hold receipt may advance publication while the immutable
    // artifact remains bound to the earlier complete snapshot.
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    let mut resume = request.clone();
    resume.phase = ReplicationPhase::Bootstrap {
        hold_id: id,
        resume_manifest: manifest.encode().unwrap(),
        after_page: 1,
    };
    let mut stream = source.open(resume.clone()).await.unwrap();
    assert_eq!(
        stream.next_item().await.unwrap(),
        Some(crate::replication_bootstrap::manifest_item(
            manifest.encode().unwrap()
        ))
    );
    for ordinal in 2..=manifest.page_count() {
        let Some(ReplicationItem::BootstrapPage(bytes)) = stream.next_item().await.unwrap() else {
            panic!("next page")
        };
        let page = Page::decode(&bytes).unwrap();
        assert_eq!(page.ordinal(), ordinal);
        transcript.observe(&page).unwrap();
    }
    transcript.verify_manifest(manifest).unwrap();
    assert_eq!(stream.next_item().await.unwrap(), None);
    drop(stream);
    let mut interrupted = request.clone();
    interrupted.phase = ReplicationPhase::Bootstrap {
        hold_id: id,
        resume_manifest: manifest.encode().unwrap(),
        after_page: 0,
    };
    let mut stream = source.open(interrupted).await.unwrap();
    assert!(matches!(
        stream.next_item().await.unwrap(),
        Some(ReplicationItem::BootstrapManifest { .. })
    ));
    publisher.observe_source_unavailable_v3();
    assert_eq!(
        stream.next_item().await.err(),
        Some(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::Unavailable
        ))
    );
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    assert_eq!(
        stream.next_item().await.unwrap(),
        None,
        "failed source cannot recover its artifact owner"
    );
    drop(stream);
    let mut changed = manifest.encode().unwrap();
    changed[30] ^= 1;
    resume.phase = ReplicationPhase::Bootstrap {
        hold_id: id,
        resume_manifest: changed,
        after_page: 1,
    };
    assert!(source.open(resume).await.is_err());
    let mut attachment = request;
    attachment.phase = ReplicationPhase::Attach {
        manifest: manifest.encode().unwrap(),
    };
    let acknowledged = manifest.fence().history().tail();
    attachment.after_sequence = acknowledged.sequence().get();
    attachment.after_hash = acknowledged.history_hash();
    attachment.after_frontier = acknowledged.frontier();
    let mut wrong = attachment.clone();
    wrong.after_hash[0] ^= 1;
    assert!(source.open(wrong).await.is_err());
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
    let source_pin = ports.published_changelog_snapshot_v3().unwrap();
    let source_head = source_pin
        .authoritative_state_v3()
        .unwrap()
        .history()
        .tail();
    publisher.observe_published_snapshot_v3(Arc::clone(&source_pin));
    for round in 0..2 {
        let mut stream = source.open(attachment.clone()).await.unwrap();
        // The second round drops its first poll while the bounded read is in
        // flight: the stream is cancel-safe, so the next poll returns the
        // same next frame (ADR-0415 decision 1).
        let dropped = if round == 1 {
            futures_util::FutureExt::now_or_never(stream.next_item())
        } else {
            None
        };
        let item = match dropped {
            Some(item) => item,
            None => stream.next_item().await,
        };
        let Some(ReplicationItem::Frame(bytes)) = item.unwrap() else {
            panic!("retained successor")
        };
        let reported = bytes
            .source_head()
            .expect("source reports its published head");
        assert_eq!(
            reported.transaction_sequence(),
            source_head.sequence().get()
        );
        assert_eq!(reported.frontier(), source_head.frontier());
        let frame = ChangelogFrameV3::decode(&bytes).unwrap();
        assert_eq!(
            frame.receipts()[0].binding().predecessor,
            Some(acknowledged.sequence())
        );
        assert_eq!(
            frame.receipts()[0].binding().prior_history_hash,
            acknowledged.history_hash()
        );
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        // A prefetched prefix must not hide the source's unavailable fence.
        publisher.observe_source_unavailable_v3();
        assert_eq!(
            stream.next_item().await.err(),
            Some(ReplicationFailure::Source(
                riffdb_errors::ReplicationStreamErrorV3::Unavailable
            ))
        );
        publisher.observe_published_snapshot_v3(Arc::clone(&source_pin));
    }
    // Pure ReplicationSourceHold advancement with unchanged frontier must not
    // mint a self-feeding hold receipt when acknowledged.
    let hold_only = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    let mut idle_ack = attachment.clone();
    idle_ack.phase = ReplicationPhase::Follower { hold_id: id };
    idle_ack.after_sequence = hold_only.tail().sequence().get();
    idle_ack.after_hash = hold_only.tail().history_hash();
    idle_ack.after_frontier = hold_only.tail().frontier();
    drop(open_acknowledged(&source, idle_ack).await.unwrap());
    assert_eq!(
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history(),
        hold_only,
        "acknowledging a pure hold-receipt tail with unchanged frontier must not churn receipts"
    );

    // Commit one frontier-advancing administrative write so follower
    // acknowledgement records a real durable fence advance.
    crate::replication_bootstrap::tests::bootstrap(&mut ports, database_id);
    let current_history = || {
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history()
    };
    let before = current_history();
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    let mut follower = attachment.clone();
    follower.phase = ReplicationPhase::Follower { hold_id: id };
    follower.after_sequence = before.tail().sequence().get();
    follower.after_hash = before.tail().history_hash();
    follower.after_frontier = before.tail().frontier();
    for fault in 0..4 {
        let mut wrong = follower.clone();
        let expected = match fault {
            0 => {
                wrong.phase = ReplicationPhase::Follower {
                    hold_id: [0x63; 16],
                };
                riffdb_errors::ReplicationStreamErrorV3::InvalidPosition
            }
            1 => {
                wrong.after_hash[0] ^= 1;
                riffdb_errors::ReplicationStreamErrorV3::InvalidPosition
            }
            2 => {
                wrong.history_incarnation += 1;
                riffdb_errors::ReplicationStreamErrorV3::ForeignLineage
            }
            _ => {
                wrong.leadership_epoch += 1;
                riffdb_errors::ReplicationStreamErrorV3::StaleEpoch
            }
        };
        assert_eq!(
            source.open(wrong).await.err(),
            Some(ReplicationFailure::Source(expected))
        );
        assert_eq!(current_history(), before);
    }
    drop(open_acknowledged(&source, follower.clone()).await.unwrap());
    let advanced = current_history();
    assert_eq!(
        advanced.tail().sequence(),
        before.tail().sequence().checked_next().unwrap()
    );
    drop(open_acknowledged(&source, follower.clone()).await.unwrap());
    assert_eq!(
        current_history(),
        advanced,
        "an uncertain acknowledgement retries without another receipt"
    );
    let mut regression = attachment;
    regression.phase = ReplicationPhase::Follower { hold_id: id };
    assert_eq!(
        source.open(regression).await.err(),
        Some(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::InvalidPosition
        ))
    );
    assert_eq!(current_history(), advanced);

    // ADR-0413 decision 2: an acknowledgement on an open stream takes the
    // acknowledging open's checks. A tail stream has no acknowledgement half;
    // a point of a foreign lineage, a stale epoch or an unknown position is
    // the same typed refusal the open gives, and records nothing.
    let mut tail = follower.clone();
    tail.phase = ReplicationPhase::Tail;
    assert!(
        source
            .open(tail)
            .await
            .unwrap()
            .take_acknowledgements()
            .is_none()
    );
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    let mut open = follower.clone();
    open.after_sequence = advanced.tail().sequence().get();
    open.after_hash = advanced.tail().history_hash();
    open.after_frontier = advanced.tail().frontier();
    let mut stream = source.open(open.clone()).await.unwrap();
    assert!(stream.take_acknowledgements().is_some());
    assert!(stream.take_acknowledgements().is_none(), "taken once");
    let at_open = current_history();
    let hold = riffdb_storage_api::ReplicationSourceHoldIdV1::new(id).unwrap();
    for fault in 0..3 {
        let mut request = open.clone();
        let mut point = at_open.tail();
        let expected = match fault {
            0 => {
                request.history_incarnation += 1;
                riffdb_errors::ReplicationStreamErrorV3::ForeignLineage
            }
            1 => {
                request.leadership_epoch += 1;
                riffdb_errors::ReplicationStreamErrorV3::StaleEpoch
            }
            _ => {
                let mut hash = point.history_hash();
                hash[0] ^= 1;
                point = riffdb_storage_api::ChangelogHistoryPointV3::new(
                    point.sequence(),
                    hash,
                    point.frontier(),
                );
                riffdb_errors::ReplicationStreamErrorV3::InvalidPosition
            }
        };
        let mut half = PublishedAcknowledgements {
            jobs: source.bootstrap.clone(),
            hold,
            lineage: request_lineage(&request).unwrap(),
            request,
            publications: source.publications.clone(),
            cutover_quorum: None,
            hold_rows: crate::cutover_quorum::HoldRowGate::new(),
            permit: Arc::new(
                Arc::new(tokio::sync::Semaphore::new(1))
                    .try_acquire_owned()
                    .unwrap(),
            ),
            pending: None,
            opening: None,
            received_under: None,
            gate: None,
        };
        assert_eq!(
            riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut half, point)
                .await
                .err(),
            Some(ReplicationFailure::Source(expected)),
            "fault {fault}"
        );
        assert_eq!(current_history(), at_open);
    }
    drop(stream);

    // ADR-0416 decision 2: the open's read-only check takes no bootstrap job
    // permit. With every job permit held, as paced acknowledgement turns and
    // bootstraps can hold them, a caught-up follower still opens.
    let jobs = source.bootstrap.hold_every_job_permit_for_test();
    let mut held = source
        .open(open.clone())
        .await
        .expect("a caught-up follower opens while every job permit is held");
    assert!(held.take_acknowledgements().is_some());
    drop(held);
    drop(jobs);

    // ADR-0416 decision 2: an acknowledgement task keeps its stream's
    // capacity permit until it ends, even after the stream and its half are
    // gone, so detached acknowledgement tasks stay within the stream limit.
    let streams = source.capacity.available_permits();
    let gate = Arc::new(AcknowledgementGate::default());
    let mut detached = PublishedAcknowledgements {
        jobs: source.bootstrap.clone(),
        hold,
        lineage: request_lineage(&open).unwrap(),
        request: open.clone(),
        publications: source.publications.clone(),
        cutover_quorum: None,
        hold_rows: crate::cutover_quorum::HoldRowGate::new(),
        permit: Arc::new(Arc::clone(&source.capacity).try_acquire_owned().unwrap()),
        pending: None,
        opening: None,
        received_under: None,
        gate: Some(Arc::clone(&gate)),
    };
    let reached = gate.reached.notified();
    drop(riffdb_service::ReplicationAcknowledgementSink::acknowledge(
        &mut detached,
        at_open.tail(),
    ));
    drop(detached);
    reached.await;
    assert_eq!(
        source.capacity.available_permits(),
        streams - 1,
        "a detached acknowledgement task holds its stream's permit"
    );
    gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        while source.capacity.available_permits() != streams {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the permit returns once the task ends");

    // ADR-0380 decisions 5 and 8 on the open stream: while a cutover proposal
    // is frozen an acknowledgement is admitted to no hold advance, is
    // validated read-only against the stored hold, renews the hold's open
    // report and commits nothing; a refused point is still refused.
    let quorum = crate::cutover_quorum::CutoverQuorum::new(
        crate::cutover_quorum::CutoverQuorumPolicy {
            k: std::num::NonZeroU32::new(1).unwrap(),
            quorum_ack_timeout: Duration::from_secs(5),
            voters: None,
        },
        Duration::from_secs(60),
        Box::new(crate::cutover_quorum::PendingControlPlaneCountingSets),
    );
    let freeze = quorum.hold_rows().begin_freeze();
    let half = |request: ReplicationRequest| PublishedAcknowledgements {
        jobs: source.bootstrap.clone(),
        hold,
        lineage: request_lineage(&request).unwrap(),
        request,
        publications: source.publications.clone(),
        cutover_quorum: Some(Arc::clone(&quorum)),
        hold_rows: quorum.hold_rows(),
        permit: Arc::new(
            Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
        ),
        pending: None,
        opening: None,
        received_under: None,
        gate: None,
    };
    let mut stale = open.clone();
    stale.leadership_epoch += 1;
    assert_eq!(
        riffdb_service::ReplicationAcknowledgementSink::acknowledge(
            &mut half(stale),
            at_open.tail()
        )
        .await
        .err(),
        Some(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::StaleEpoch
        ))
    );
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(
        &mut half(open.clone()),
        at_open.tail(),
    )
    .await
    .unwrap();
    assert_eq!(
        current_history(),
        at_open,
        "a frozen acknowledgement commits nothing"
    );
    assert!(
        quorum.hold_rows().admit_acknowledgement().is_none(),
        "the freeze still admits no acknowledgement"
    );
    drop(freeze);

    // ADR-0416 decisions 2 and 3: an open's cutover reports are recorded
    // when its acknowledgement, the stream's first, is applied, not when the
    // stream is returned; a later open's changed reports replace them the
    // same way, and a later acknowledgement on a stream only renews.
    struct OneMember;
    impl crate::cutover_quorum::CutoverCountingSets for OneMember {
        fn counting_sets(&self) -> Option<Vec<crate::cutover_quorum::CountingSet>> {
            Some(vec![crate::cutover_quorum::CountingSet {
                size: 1,
                members: None,
            }])
        }
    }
    let quorum = crate::cutover_quorum::CutoverQuorum::new(
        crate::cutover_quorum::CutoverQuorumPolicy {
            k: std::num::NonZeroU32::new(1).unwrap(),
            quorum_ack_timeout: Duration::from_secs(5),
            voters: None,
        },
        Duration::from_secs(60),
        Box::new(OneMember),
    );
    let operation = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1_785_000_000_000,
        [3; 10],
    )
    .unwrap();
    let stage_ready = riffdb_service::CutoverStreamReportsV1 {
        stage_ready: Some(operation),
        ..riffdb_service::CutoverStreamReportsV1::NONE
    };
    let head = at_open.tail();
    let ready = || {
        quorum.ready(
            operation,
            head,
            open.leadership_epoch,
            std::time::Instant::now(),
            &|_| true,
        )
    };
    let opened = |reports: riffdb_service::CutoverStreamReportsV1| PublishedAcknowledgements {
        jobs: source.bootstrap.clone(),
        hold,
        lineage: request_lineage(&open).unwrap(),
        request: open.clone(),
        publications: source.publications.clone(),
        cutover_quorum: Some(Arc::clone(&quorum)),
        hold_rows: quorum.hold_rows(),
        permit: Arc::new(
            Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
        ),
        pending: Some(head),
        opening: Some(OpeningAcknowledgement {
            point: head,
            reports,
            opened: Some(quorum.stamp_open()),
        }),
        received_under: None,
        gate: None,
    };
    let mut first = opened(stage_ready);
    assert!(!ready(), "nothing is recorded before the acknowledgement");
    let point = riffdb_service::ReplicationAcknowledgementSink::take_pending(&mut first).unwrap();
    assert_eq!(point, head);
    assert_eq!(
        riffdb_service::ReplicationAcknowledgementSink::take_pending(&mut first),
        None,
        "taken once"
    );
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut first, point)
        .await
        .unwrap();
    assert!(
        ready(),
        "the open's reports are recorded once it is applied"
    );
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut first, point)
        .await
        .unwrap();
    assert!(ready(), "a later acknowledgement renews the open's reports");
    // A reopen whose reports changed: until its acknowledgement is applied
    // the earlier report stands; then the changed one replaces it.
    let mut changed = opened(riffdb_service::CutoverStreamReportsV1::NONE);
    assert!(ready());
    let point = riffdb_service::ReplicationAcknowledgementSink::take_pending(&mut changed).unwrap();
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut changed, point)
        .await
        .unwrap();
    assert!(!ready(), "the changed report replaced the earlier one");
    // An earlier open whose acknowledgement is applied only after a later
    // open's: the earlier open is ordered by its open, not by when its
    // acknowledgement lands, so its reports never replace the later ones.
    let mut earlier = opened(stage_ready);
    let mut later = opened(riffdb_service::CutoverStreamReportsV1::NONE);
    let point = riffdb_service::ReplicationAcknowledgementSink::take_pending(&mut later).unwrap();
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut later, point)
        .await
        .unwrap();
    let point = riffdb_service::ReplicationAcknowledgementSink::take_pending(&mut earlier).unwrap();
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut earlier, point)
        .await
        .unwrap();
    assert!(
        !ready(),
        "a delayed earlier open's reports never replace a later open's"
    );
    assert_eq!(
        current_history(),
        at_open,
        "a repeated point commits nothing"
    );

    // ADR-0413 Amendment 1 decisions 1 and 3: an acknowledgement is counted
    // in memory after its read-only checks and commits nothing itself. A
    // cutover freeze stops the persisted advance, not the in-memory point;
    // after the freeze the next acknowledgement persists the hold lazily,
    // one hold receipt, off the acknowledgement's path.
    let next = at_open
        .tail()
        .frontier()
        .application()
        .map_or(1, |sequence| sequence.get() + 1);
    ports
        .shared_ports()
        .record_application_commit_sequence_for_test(
            riffdb_types::CommitSequence::new(next).unwrap(),
        )
        .unwrap();
    let history_now = || {
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history()
    };
    let written = history_now();
    assert!(written.tail().sequence() > at_open.tail().sequence());
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    let counted = || {
        source
            .bootstrap
            .acknowledged_points()
            .counted()
            .into_iter()
            .find(|(id, _, _)| *id == hold)
            .map(|(_, _, point)| point)
    };
    let quorum = crate::cutover_quorum::CutoverQuorum::new(
        crate::cutover_quorum::CutoverQuorumPolicy {
            k: std::num::NonZeroU32::new(1).unwrap(),
            quorum_ack_timeout: Duration::from_secs(5),
            voters: None,
        },
        Duration::from_secs(60),
        Box::new(crate::cutover_quorum::PendingControlPlaneCountingSets),
    );
    let half =
        |quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>| PublishedAcknowledgements {
            jobs: source.bootstrap.clone(),
            hold,
            lineage: request_lineage(&open).unwrap(),
            request: open.clone(),
            publications: source.publications.clone(),
            hold_rows: quorum
                .as_ref()
                .map_or_else(crate::cutover_quorum::HoldRowGate::new, |quorum| {
                    quorum.hold_rows()
                }),
            cutover_quorum: quorum,
            permit: Arc::new(
                Arc::new(tokio::sync::Semaphore::new(1))
                    .try_acquire_owned()
                    .unwrap(),
            ),
            pending: None,
            opening: None,
            received_under: None,
            gate: None,
        };
    let freeze = quorum.hold_rows().begin_freeze();
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(
        &mut half(Some(Arc::clone(&quorum))),
        written.tail(),
    )
    .await
    .unwrap();
    source.bootstrap.hold_persistence().settled().await;
    assert_eq!(counted(), Some(written.tail()), "counted while frozen");
    assert_eq!(
        history_now(),
        written,
        "a frozen persisted advance commits nothing"
    );
    drop(freeze);
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(
        &mut half(Some(Arc::clone(&quorum))),
        written.tail(),
    )
    .await
    .unwrap();
    source.bootstrap.hold_persistence().settled().await;
    let persisted = history_now();
    assert_eq!(
        persisted.tail().sequence(),
        written.tail().sequence().checked_next().unwrap(),
        "one lazily persisted hold receipt"
    );
    assert_eq!(counted(), Some(written.tail()));

    // ADR-0413 Amendment 1 decision 3: a hold persists at most once an
    // interval. Points acknowledged inside it coalesce into the next advance,
    // the latest one, and the clean close persists what is still pending.
    let persistence = Arc::new(HoldPersistence::with_interval(Duration::from_secs(3_600)));
    let write = || {
        let next = history_now()
            .tail()
            .frontier()
            .application()
            .map_or(1, |sequence| sequence.get() + 1);
        ports
            .shared_ports()
            .record_application_commit_sequence_for_test(
                riffdb_types::CommitSequence::new(next).unwrap(),
            )
            .unwrap();
        publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
        history_now()
    };
    let ask = |point: riffdb_storage_api::ChangelogHistoryPointV3| {
        persistence.request(
            &source.bootstrap,
            hold,
            PersistRequest {
                lineage: request_lineage(&open).unwrap(),
                point,
                publications: source.publications.clone(),
                hold_rows: crate::cutover_quorum::HoldRowGate::new(),
            },
        );
    };
    let first = write();
    ask(first.tail());
    tokio::time::timeout(Duration::from_secs(10), async {
        while history_now().tail().sequence() == first.tail().sequence() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first point persists at once");
    let advanced = history_now();
    assert_eq!(
        advanced.tail().sequence(),
        first.tail().sequence().checked_next().unwrap(),
        "one hold receipt"
    );
    let second = write();
    ask(second.tail());
    let third = write();
    ask(third.tail());
    {
        let slots = persistence.slots();
        let slot = slots.get(&hold).expect("the hold's slot");
        assert!(slot.running, "the worker waits out the interval");
        assert_eq!(
            slot.pending.as_ref().map(|pending| pending.point),
            Some(third.tail()),
            "later points coalesce to the latest"
        );
    }
    assert_eq!(history_now(), third, "nothing persists inside the interval");
    persistence.flush(&source.bootstrap).await;
    let flushed = history_now();
    assert_eq!(
        flushed.tail().sequence(),
        third.tail().sequence().checked_next().unwrap(),
        "the clean close persists the pending point in one hold receipt"
    );
    assert!(persistence.slots().get(&hold).unwrap().pending.is_none());
    // The clean close ends the worker that was waiting out its hour: none
    // outlives the close holding the source's jobs, and none starts after it.
    assert_eq!(*persistence.workers.borrow(), 0, "no worker outlives close");
    assert!(!persistence.slots().get(&hold).unwrap().running);
    let fourth = write();
    ask(fourth.tail());
    assert_eq!(
        *persistence.workers.borrow(),
        0,
        "no worker starts after close"
    );
    assert!(persistence.slots().get(&hold).unwrap().pending.is_none());
    assert_eq!(history_now(), fourth, "nothing persists after close");
}

#[tokio::test]
// req: REP-005
async fn production_source_fence_evidence_refuses_active_missing_and_capacity_exhausted_sources() {
    use riffdb_storage_api::PrimaryFenceRequestV1;
    use riffdb_types::{
        ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1,
        RequestId,
    };
    let (_scope, path) = crate::real_storage_support::temporary_database_scope("fence-source");
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    let startup = crate::startup::open_redb_startup(
        &path,
        StartupValidationInputs::new(
            Timestamp::new(1000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        ),
        &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
    )
    .unwrap();
    let (_, _, _, _, _, ports) = startup.into_parts();
    let jobs = BootstrapSourceJobs::from_repository(
        ports
            .bootstrap_repository(&path.parent().unwrap().join("artifacts"))
            .unwrap(),
    );
    let (publisher, publications) = ReplicationPublication::channel();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let history = pin.authoritative_state_v3().unwrap().history();
    let lineage = history.lineage();
    let request = PrimaryFenceRequestV1::new(
        RequestId::from_unix_milliseconds_and_random(1, [1; 10]).unwrap(),
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1, [1; 10]).unwrap(),
        ReplicationFollowerAuditTargetV1::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            ReplicationSourceHoldIdV1::new([1; 16]).unwrap(),
        )
        .unwrap(),
        history.tail().sequence(),
    );
    let source = PublishedReplicationSource::new(publications, jobs);
    assert_eq!(
        source
            .primary_fence_source_evidence(request, history.tail())
            .await,
        Err(ReplicationFailure::Unavailable)
    );
    publisher.observe_published_snapshot_v3(pin);
    assert_eq!(
        source
            .primary_fence_source_evidence(request, history.tail())
            .await,
        Err(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::InvalidPosition
        ))
    );
    let permit = Arc::clone(&source.capacity)
        .try_acquire_many_owned(MAX_STREAMS as u32)
        .unwrap();
    assert_eq!(
        source
            .primary_fence_source_evidence(request, history.tail())
            .await,
        Err(ReplicationFailure::Unavailable)
    );
    drop(permit);
    publisher.observe_source_unavailable_v3();
    assert_eq!(
        source
            .primary_fence_source_evidence(request, history.tail())
            .await,
        Err(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::Unavailable
        ))
    );
}

/// One acknowledged service audit, journaled by the Standard writer.
fn journal_audit(ports: &mut riffdb_storage_redb::RedbOperationalPorts, ordinal: u64) {
    use riffdb_storage_api::{
        AuditPrincipalV1, ServiceAuditAppendIntentV1, ServiceAuditAppendRepository,
        ServiceAuditGroupAppend,
    };
    use riffdb_types::{
        ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
        ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    };
    let intent = ServiceAuditAppendIntentV1::new(
        RequestId::from_unix_milliseconds_and_random(40 + ordinal, [0x71; 10]).unwrap(),
        Timestamp::new(1_700_000_000, 0).unwrap(),
        ServiceOperationV1::GetHealth,
        ServiceAuditPhaseV1::Denied,
        AuditPrincipalV1::new(
            ActorId::new("hold-advance-proposal").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(40, [0x72; 10]).unwrap(),
            std::num::NonZeroU64::MIN,
        ),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .unwrap();
    let ServiceAuditGroupAppend::Submitted(fence) =
        ports.submit_service_audit_group(&[intent]).unwrap()
    else {
        panic!("the Standard writer journals the audit");
    };
    assert_eq!(fence.wait().unwrap().len(), 1);
}

#[tokio::test]
// req: REP-006
/// `ADR-0413` Amendment 2 decision 5 with `ADR-0380`: under Standard an
/// acknowledgement offers its hold advance to the next transaction that
/// materializes the journal suffix, holding a cutover admission. A cutover
/// freeze withdraws the untaken offer, so its drain completes, and a carrying
/// commit during the open proposal (the cutover's own barrier drain, a forced
/// background checkpoint, and a direct write's drain) leaves the hold row
/// unchanged. After the proposal a background checkpoint takes the next
/// offer; a freeze begun while it is held before its commit returns from its
/// drain only once the advance committed, with no receipt.
async fn a_carrying_commit_during_an_open_proposal_carries_no_hold_advance() {
    carrying_commit_during_an_open_proposal(true).await;
}

#[tokio::test]
// req: REP-006, MIG-023
/// `ADR-0380` decisions 5 and 8 are unconditional: a primary at the default
/// `local` acknowledgement, with no quorum table, freezes its hold rows for
/// a proposal exactly as a quorum primary does. The source's own freeze
/// holds the offer's admission and withdraws it.
async fn a_local_acknowledgement_source_freezes_its_hold_rows_for_a_proposal() {
    carrying_commit_during_an_open_proposal(false).await;
}

async fn carrying_commit_during_an_open_proposal(quorum_acknowledgement: bool) {
    use riffdb_storage_redb::RedbCheckpointTestPoint as Point;
    let (_scope, path) = crate::real_storage_support::temporary_database_scope("proposal-carry");
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    drop(
        crate::startup::open_redb_startup(
            &path,
            StartupValidationInputs::new(
                Timestamp::new(1000, 0).unwrap(),
                ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
                ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
            ),
            &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
        )
        .unwrap(),
    );
    // Reopened with a checkpoint schedule, so a background checkpoint can be
    // forced, and held before its commit.
    let (controller, schedule) = riffdb_storage_redb::RedbTestController::checkpoint_schedule();
    let mut ports =
        crate::replication_bootstrap::projection_recovery_tests::command_support::open_operational(
            riffdb_storage_redb::RedbStore::open_with_test_controller(&path, controller).unwrap(),
        );
    let background_checkpoint = |ports: &mut riffdb_storage_redb::RedbOperationalPorts,
                                 ordinal: u64| {
        journal_audit(ports, ordinal);
        schedule.arm(Point::Materialized);
        ports.start_background_checkpoint_for_test().unwrap();
        schedule.wait(Point::Materialized);
        schedule.release(Point::Materialized);
    };
    let direct_write = |ports: &riffdb_storage_redb::RedbOperationalPorts| {
        let next = ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history()
            .tail()
            .frontier()
            .application()
            .map_or(1, |sequence| sequence.get() + 1);
        ports
            .shared_ports()
            .record_application_commit_sequence_for_test(
                riffdb_types::CommitSequence::new(next).unwrap(),
            )
            .unwrap();
    };
    let jobs = BootstrapSourceJobs::from_repository(
        ports
            .bootstrap_repository(&path.parent().unwrap().join("artifacts"))
            .unwrap(),
    );
    let offers = jobs
        .hold_advance_offers()
        .cloned()
        .expect("Standard carries hold advances");
    let history = |ports: &riffdb_storage_redb::RedbOperationalPorts| {
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .authoritative_state_v3()
            .unwrap()
            .history()
    };
    let persisted = |ports: &riffdb_storage_redb::RedbOperationalPorts| {
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .replication_source_progress_v3()
            .unwrap()
            .oldest_acknowledged()
            .expect("the follower's hold")
    };
    let id = [0x63; 16];
    let hold = riffdb_storage_api::ReplicationSourceHoldIdV1::new(id).unwrap();
    let registered = history(&ports);
    ports
        .shared_ports()
        .register_replication_source_hold_v3(riffdb_storage_api::ReplicationSourceHoldV1::new(
            hold,
            riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement,
            registered.lineage(),
            registered.tail(),
        ))
        .unwrap();
    let registered = persisted(&ports);
    journal_audit(&mut ports, 1);
    let written = history(&ports);
    assert!(written.tail().sequence() > registered.sequence());
    let (publisher, publications) = ReplicationPublication::channel();
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    drop(offers);
    // The source binds its offers to the freeze it shares: its own under
    // `local` acknowledgement, the quorum table's under `quorum`.
    let quorum = quorum_acknowledgement.then(|| {
        crate::cutover_quorum::CutoverQuorum::new(
            crate::cutover_quorum::CutoverQuorumPolicy {
                k: std::num::NonZeroU32::new(1).unwrap(),
                quorum_ack_timeout: Duration::from_secs(5),
                voters: None,
            },
            Duration::from_secs(60),
            Box::new(crate::cutover_quorum::PendingControlPlaneCountingSets),
        )
    });
    let source =
        PublishedReplicationSource::new(publications, jobs).with_cutover_quorum(quorum.clone());
    let rows = source.hold_rows();
    if let Some(quorum) = &quorum {
        assert!(Arc::ptr_eq(&rows, &quorum.hold_rows()));
    }
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: written.lineage().database_id(),
        phase: ReplicationPhase::Follower { hold_id: id },
        history_incarnation: written.lineage().history_incarnation(),
        leadership_epoch: written.lineage().leadership_epoch().get(),
        after_sequence: written.tail().sequence().get(),
        after_hash: written.tail().history_hash(),
        after_frontier: written.tail().frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: written.lineage().catalog_digest(),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
    };
    let half = || PublishedAcknowledgements {
        jobs: source.bootstrap.clone(),
        hold,
        lineage: request_lineage(&request).unwrap(),
        request: request.clone(),
        publications: source.publications.clone(),
        cutover_quorum: quorum.clone(),
        hold_rows: Arc::clone(&rows),
        permit: Arc::new(
            Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
        ),
        pending: None,
        opening: None,
        received_under: None,
        gate: None,
    };
    let drained = || futures_util::FutureExt::now_or_never(rows.drain_acknowledgements()).is_some();
    let carry = |ports: &riffdb_storage_redb::RedbOperationalPorts| {
        ports
            .shared_ports()
            .flush_journal_checkpoint_for_online_cutover()
            .unwrap();
    };

    // The acknowledgement is counted and offered; the offer holds an admission.
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut half(), written.tail())
        .await
        .unwrap();
    assert!(!drained(), "an untaken offer holds its admission");
    assert_eq!(
        persisted(&ports),
        registered,
        "the acknowledgement commits nothing"
    );

    // The freeze withdraws the offer, so its drain completes; a carrying
    // commit during the proposal carries nothing.
    let freeze = rows.begin_freeze();
    assert!(drained(), "the freeze withdrew the untaken offer");
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut half(), written.tail())
        .await
        .unwrap();
    assert!(drained(), "a frozen acknowledgement makes no offer");
    carry(&ports);
    assert_eq!(
        persisted(&ports),
        registered,
        "the drain carried no hold advance"
    );
    journal_audit(&mut ports, 2);
    carry(&ports);
    assert_eq!(
        persisted(&ports),
        registered,
        "nor did a later carrying commit"
    );
    // A forced background checkpoint and a direct write's drain during the
    // proposal both commit, and the hold row stays unchanged.
    background_checkpoint(&mut ports, 3);
    assert_eq!(
        persisted(&ports),
        registered,
        "the background checkpoint carried no hold advance"
    );
    assert!(drained(), "no offer exists during the proposal");
    drop(freeze);

    // After the proposal the next carrying commit, a background checkpoint,
    // takes the offer. A freeze that begins while that commit is held before
    // it commits withdraws nothing, and its drain returns only once the
    // advance committed, with no receipt.
    let acknowledged = history(&ports);
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(&mut half(), acknowledged.tail())
        .await
        .unwrap();
    journal_audit(&mut ports, 5);
    let before = history(&ports);
    schedule.arm(Point::BeforeCheckpointCommit);
    ports.start_background_checkpoint_for_test().unwrap();
    schedule.wait(Point::BeforeCheckpointCommit);
    let freeze = rows.begin_freeze();
    let drain = rows.drain_acknowledgements();
    tokio::pin!(drain);
    assert!(
        futures_util::FutureExt::now_or_never(drain.as_mut()).is_none(),
        "the taken offer holds its admission"
    );
    assert_eq!(persisted(&ports), registered, "not yet committed");
    assert_eq!(
        ports
            .replication_hold_advance_offers_v3()
            .unwrap()
            .carried_counts(),
        (0, 0),
        "not yet committed"
    );
    schedule.release(Point::BeforeCheckpointCommit);
    tokio::time::timeout(Duration::from_secs(30), drain)
        .await
        .expect("the drain returns once the carrying commit ends");
    // The carrying commit counts its advance only once committed, and
    // releases the admission after that; the published snapshot shows the
    // row once the checkpoint installs (asserted below).
    assert_eq!(
        ports
            .replication_hold_advance_offers_v3()
            .unwrap()
            .carried_counts(),
        (1, 1),
        "the taken offer committed before the drain returned"
    );
    assert_eq!(history(&ports).tail(), before.tail(), "no hold receipt");
    assert!(drained(), "the carrying commit released the admission");

    // With this proposal open, an acknowledgement makes no offer and a
    // direct write's drain commits with the hold row unchanged. The fixture's
    // direct write is last: no journaled write follows it.
    journal_audit(&mut ports, 6);
    publisher.observe_published_snapshot_v3(ports.published_changelog_snapshot_v3().unwrap());
    riffdb_service::ReplicationAcknowledgementSink::acknowledge(
        &mut half(),
        history(&ports).tail(),
    )
    .await
    .unwrap();
    assert!(drained(), "a frozen acknowledgement makes no offer");
    let before = history(&ports);
    direct_write(&ports);
    assert!(history(&ports).tail().sequence() > before.tail().sequence());
    assert_eq!(
        persisted(&ports),
        acknowledged.tail(),
        "the direct write's drain carried no hold advance"
    );
    drop(freeze);
}

// req: REP-003, REP-006
#[tokio::test]
async fn bootstrap_open_defers_artifact_build_to_stream_lifetime() {
    let (_scope, path) = crate::real_storage_support::temporary_database_scope("bootstrap-defer");
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    let startup = crate::startup::open_redb_startup(
        &path,
        StartupValidationInputs::new(
            riffdb_types::Timestamp::new(1000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        ),
        &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
    )
    .unwrap();
    let (_, _, _, _, _, ports) = startup.into_parts();
    let root = path.parent().unwrap().join("source-artifacts");
    let jobs = BootstrapSourceJobs::from_repository(ports.bootstrap_repository(&root).unwrap());
    let (publisher, publications) = ReplicationPublication::channel();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let history = pin.authoritative_state_v3().unwrap().history();
    publisher.observe_published_snapshot_v3(pin);
    let source = PublishedReplicationSource::new(publications, jobs);
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: history.lineage().database_id(),
        phase: ReplicationPhase::Bootstrap {
            hold_id: [0x73; 16],
            resume_manifest: vec![],
            after_page: 0,
        },
        history_incarnation: history.lineage().history_incarnation(),
        leadership_epoch: history.lineage().leadership_epoch().get(),
        after_sequence: 0,
        after_hash: [0; 32],
        after_frontier: DualFrontier::INITIAL,
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: history.lineage().catalog_digest(),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
    };

    // Opening the bootstrap stream must establish in bounded O(1) time without
    // synchronously building the full artifact and committing the bootstrap
    // hold receipt before stream establishment (which is bounded by the unary
    // request deadline rather than the stream's 15-minute lifetime).
    let mut stream = source.open(request).await.unwrap();
    let after_open = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    assert_eq!(
        after_open.tail().sequence(),
        history.tail().sequence(),
        "bootstrap artifact build and hold registration must run on stream pull, not during open establishment"
    );

    // First pull builds the artifact, registers the durable bootstrap hold,
    // and emits the exact manifest.
    let Some(ReplicationItem::BootstrapManifest {
        manifest: bytes, ..
    }) = stream.next_item().await.unwrap()
    else {
        panic!("expected bootstrap manifest on first pull");
    };
    let manifest = Manifest::decode(&bytes).unwrap();
    assert_eq!(manifest.fence().history(), history);
    let after_first_pull = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    assert!(
        after_first_pull.tail().sequence() > history.tail().sequence(),
        "first pull must register the durable bootstrap hold receipt"
    );
    let mut transcript = ReplicationBootstrapTranscriptV3::new(manifest.fence());
    for ordinal in 1..=manifest.page_count() {
        let Some(ReplicationItem::BootstrapPage(bytes)) = stream.next_item().await.unwrap() else {
            panic!("expected bootstrap page {ordinal}");
        };
        let page = Page::decode(&bytes).unwrap();
        assert_eq!(page.ordinal(), ordinal);
        transcript.observe(&page).unwrap();
    }
    transcript.verify_manifest(manifest).unwrap();
    assert_eq!(stream.next_item().await.unwrap(), None);
}
