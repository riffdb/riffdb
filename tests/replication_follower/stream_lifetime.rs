//! Replication delivery never waits on an acknowledgement (ADR-0416): a
//! stream outlives the request deadline, and a sparsely written database's
//! applied frontier keeps tracking the primary while an acknowledgement turn
//! of its follower is in flight at the source.
use super::causal_query_wait::{ORGANIZATION, authority, deploy};
use super::columnar_reads::write;
use super::support::*;
use riffdb_client_rust::{CallMetadata, v1};
use std::time::{Duration, Instant};

/// Sparse writes, one every [`SPARSE_INTERVAL`]: together they span well
/// past the 30 seconds after which the follower used to end its stream.
const SPARSE_WRITES: u8 = 24;
const SPARSE_INTERVAL: Duration = Duration::from_secs(2);
/// The longest the follower's applied frontier may trail one sparse write.
const TRACKING_BOUND: Duration = Duration::from_secs(5);
/// The first sparse write's document and request id.
const FIRST_SPARSE: u8 = 0x30;

/// Waits at most `bound` for the follower's applied frontier to reach
/// `expected`, and returns how long it took, or the frontier it saw.
async fn applied_within(
    fixture: &Fixture,
    metadata: &CallMetadata,
    expected: u64,
    bound: Duration,
) -> Result<Duration, Option<u64>> {
    let mut reader = fixture.client("follower").await;
    let started = Instant::now();
    let mut observed = None;
    while started.elapsed() < bound {
        let stats = reader
            .stats(
                v1::StatsRequest {
                    request_id: request_id(96),
                },
                metadata,
            )
            .await
            .unwrap();
        observed = stats.last_commit_sequence;
        if observed.is_some_and(|value| value >= expected) {
            return Ok(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(observed)
}

/// A primary whose follower has one acknowledgement turn resting at the
/// source for the rest of the test.
#[cfg(feature = "test-fixtures")]
struct HeldTurn {
    fixture: Fixture,
    primary: riffdb_testkit_server::process::ChildProcessController,
    follower: riffdb_testkit_server::process::ChildProcessController,
    client: riffdb_client_rust::RiffDbClient,
    admin: CallMetadata,
    caller: CallMetadata,
}

#[cfg(feature = "test-fixtures")]
impl HeldTurn {
    async fn start() -> Self {
        let fixture = Fixture::new();
        let mut initial = fixture.start("primary", None);
        stop(&mut initial);
        let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
        // Every paced acknowledgement turn rests for its whole lifetime and
        // the first rest is announced, so a turn stays in flight without
        // timing.
        let primary =
            fixture.start_with_env("primary", None, &[("RIFFDB_TEST_ACK_PACING_REST", "hold")]);
        let mut client = fixture.client("primary").await;
        let replication = create_replication_capability(&mut client, &admin).await;
        let module = deploy(&mut client, &admin).await;
        let caller = authority(&mut client, &admin, module).await;
        fixture.configure_follower(lineage, &replication);
        let follower = fixture.start("follower", Some("follower"));
        // Writes until the follower's acknowledgements reach a paced turn,
        // which then rests at the source for the rest of the test.
        let mut id = 0x0a;
        let first = write(
            &mut client,
            &caller,
            id,
            ORGANIZATION,
            "warm",
            [1.0, 0.0, 0.0, 0.0],
        )
        .await;
        super::wait_for_commit(&fixture, &admin, first).await;
        for _ in 0..8 {
            id += 1;
            let last = write(
                &mut client,
                &caller,
                id,
                ORGANIZATION,
                "warm",
                [1.0, 0.0, 0.0, 0.0],
            )
            .await;
            super::wait_for_commit(&fixture, &admin, last).await;
        }
        primary
            .wait_for_readiness("riffdbd-test-ack-resting-v1", STARTUP_TIMEOUT)
            .unwrap();
        Self {
            fixture,
            primary,
            follower,
            client,
            admin,
            caller,
        }
    }
}

// req: REP-003, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sparse_database_keeps_tracking_while_an_acknowledgement_turn_is_in_flight() {
    let HeldTurn {
        fixture,
        mut primary,
        mut follower,
        mut client,
        admin,
        caller,
    } = HeldTurn::start().await;

    // Sparse writes past the 30-second mark: each one must reach the
    // follower's applied frontier within the bound, whatever the in-flight
    // acknowledgement turn does.
    let started = Instant::now();
    let mut lags = Vec::new();
    for id in FIRST_SPARSE..FIRST_SPARSE + SPARSE_WRITES {
        // The interval spaces the writes; it synchronizes nothing.
        tokio::time::sleep(SPARSE_INTERVAL).await;
        let sequence = write(
            &mut client,
            &caller,
            id,
            ORGANIZATION,
            "sparse",
            [0.0, 1.0, 0.0, 0.0],
        )
        .await;
        match applied_within(&fixture, &admin, sequence, TRACKING_BOUND).await {
            Ok(lag) => lags.push(lag),
            Err(observed) => panic!(
                "{:?} into the sparse writes the follower's applied frontier stalled at \
                 {observed:?} behind commit {sequence} for {TRACKING_BOUND:?}; lags so far: \
                 {lags:?}",
                started.elapsed()
            ),
        }
    }
    eprintln!(
        "{SPARSE_WRITES} sparse writes over {:?}; follower lags {lags:?}",
        started.elapsed()
    );

    stop(&mut follower);
    stop(&mut primary);
}

/// A follower restarted while its acknowledgement turn rests at the source
/// opens a stream that serves frames at once: the open's acknowledgement is
/// recorded beside the frames, never before them.
// req: REP-003, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acknowledging_open_serves_frames_while_its_turn_rests() {
    let HeldTurn {
        fixture,
        mut primary,
        mut follower,
        mut client,
        admin,
        caller,
    } = HeldTurn::start().await;
    stop(&mut follower);
    let mut follower = fixture.start("follower", Some("follower"));
    for id in FIRST_SPARSE..FIRST_SPARSE + 3 {
        let sequence = write(
            &mut client,
            &caller,
            id,
            ORGANIZATION,
            "reopened",
            [0.0, 1.0, 0.0, 0.0],
        )
        .await;
        if let Err(observed) = applied_within(&fixture, &admin, sequence, TRACKING_BOUND).await {
            panic!(
                "the restarted follower's applied frontier stalled at {observed:?} behind \
                 commit {sequence} for {TRACKING_BOUND:?}"
            );
        }
    }
    stop(&mut follower);
    stop(&mut primary);
}

/// One tail stream of a production-durability primary carries continuous
/// writes past three request deadlines. Only its establishment is bounded by
/// the request deadline, so it is established, and audited, exactly once.
// req: REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_stream_outlives_the_request_deadline() {
    use riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient;
    use riffdb_proto::v1 as wire;
    use riffdb_storage_api::{
        AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
        ChangelogFrameV3, StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    use riffdb_types::{ServiceAuditPhaseV1 as Phase, ServiceOperationV1};

    /// The stream must still deliver a frame after this long: three
    /// 30-second request deadlines.
    const BUSY: Duration = Duration::from_secs(95);
    const STREAM_REQUEST: u8 = 0xfa;
    fn frontier(value: Option<u64>) -> Option<wire::FrontierPosition> {
        Some(wire::FrontierPosition {
            position: Some(match value {
                Some(value) => wire::frontier_position::Position::AppliedThrough(value),
                None => wire::frontier_position::Position::BeforeFirst(wire::Unit {}),
            }),
        })
    }

    let fixture = Fixture::new();
    // Production durability: the standard commit profile.
    let path = fixture.config("primary");
    let document = std::fs::read_to_string(&path).unwrap().replacen(
        "[server]\n",
        "[server]\nredb_commit_profile = \"standard\"\n",
        1,
    );
    std::fs::write(path, document).unwrap();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));
    let history = open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let token = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;

    let lineage = history.lineage();
    let after = history.tail();
    let mut open = tonic::Request::new(wire::StreamChangelogRequest {
        request_id: request_id(STREAM_REQUEST),
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        readable_format: ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: lineage.catalog_digest().to_vec(),
        after: Some(wire::ReplicationPosition {
            transaction_sequence: after.sequence().get(),
            history_hash: after.history_hash().to_vec(),
            application_frontier: frontier(after.frontier().application().map(|v| v.get())),
            administration_frontier: frontier(after.frontier().administration().map(|v| v.get())),
        }),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        ..Default::default()
    });
    let mut credential: tonic::metadata::MetadataValue<_> =
        format!("Bearer {token}").parse().unwrap();
    credential.set_sensitive(true);
    open.metadata_mut().insert("authorization", credential);
    // The caller asks for the source's whole lifetime, as a follower does.
    open.set_timeout(Duration::from_secs(15 * 60));
    let mut replication = ReplicationServiceClient::new(fixture.channel("primary").await);
    let mut stream = replication
        .stream_changelog(riffdb_proto::replication_open_only(open))
        .await
        .unwrap()
        .into_inner();
    let opened = Instant::now();
    // Reads the stream until the test drops it, publishing when its latest
    // frame arrived. It returns only if the stream ended on its own.
    let (arrived, latest) = tokio::sync::watch::channel(None::<Duration>);
    let reader = tokio::spawn(async move {
        loop {
            match stream.message().await {
                Ok(Some(wire::StreamChangelogResponse {
                    item: Some(wire::stream_changelog_response::Item::Frame(_)),
                    ..
                })) => {
                    arrived.send_replace(Some(opened.elapsed()));
                }
                ended => return format!("{ended:?}"),
            }
        }
    });

    // One write every two seconds, far inside the 30-second idle limit, so
    // the stream is never idle. Ids 0x20 to 0x4f, and their replays at
    // 0x84 to 0xb3, reuse no request id of the setup.
    let mut id = 0x20;
    while opened.elapsed() < BUSY {
        assert!(id < 0x50, "the busy writes ran out of request ids");
        write(
            &mut client,
            &caller,
            id,
            ORGANIZATION,
            "busy",
            [1.0, 0.0, 0.0, 0.0],
        )
        .await;
        id += 1;
        if reader.is_finished() {
            panic!(
                "the busy stream ended {:?} after it opened: {}",
                opened.elapsed(),
                reader.await.unwrap()
            );
        }
        // The interval spaces the writes; it synchronizes nothing.
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let last = *latest.borrow();
    assert!(
        last.is_some_and(|last| last >= BUSY - Duration::from_secs(5)),
        "the stream's last frame arrived {last:?} after it opened"
    );
    assert!(!reader.is_finished(), "the busy stream ended");
    reader.abort();
    drop(replication);
    drop(client);
    stop(&mut primary);

    let ports = open_primary(&fixture.database("primary"));
    // The busy writes audit too: read the whole inventory a page at a time.
    let mut records = Vec::new();
    let mut after = None;
    for _ in 0..64 {
        match ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                after,
                StorageScanLimit::new(256).unwrap(),
            ))
            .unwrap()
        {
            AdministrationAuditScan::Page {
                records: page,
                next_after,
            } => {
                records.extend(page);
                after = Some(next_after);
            }
            AdministrationAuditScan::ExactEnd { records: page } => {
                records.extend(page);
                after = None;
                break;
            }
        }
    }
    assert!(after.is_none(), "bounded audit inventory");
    let phases: Vec<_> = records
        .into_iter()
        .filter_map(|record| match record.into_parts().0 {
            StoredAdministrationAuditRecordV1::Service(record)
                if record.operation() == ServiceOperationV1::StreamChangelog
                    && record.request_id().as_bytes().as_slice()
                        == request_id(STREAM_REQUEST).as_slice() =>
            {
                Some(record.phase())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        phases,
        [Phase::Started, Phase::Succeeded],
        "the busy stream was established exactly once"
    );
}
