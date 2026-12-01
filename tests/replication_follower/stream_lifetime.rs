//! Replication delivery never waits on an acknowledgement (ADR-0416): a
//! stream outlives the request deadline, and a sparsely written database's
//! applied frontier keeps tracking the primary while an acknowledgement turn
//! of its follower is in flight at the source.
use super::causal_query_wait::{ORGANIZATION, authority, deploy};
use super::columnar_reads::write;
use super::support::*;
use riffdb_client_rust::{BearerCredential, CallMetadata, v1};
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

fn wire_frontier(value: Option<u64>) -> Option<riffdb_proto::v1::FrontierPosition> {
    use riffdb_proto::v1 as wire;
    Some(wire::FrontierPosition {
        position: Some(match value {
            Some(value) => wire::frontier_position::Position::AppliedThrough(value),
            None => wire::frontier_position::Position::BeforeFirst(wire::Unit {}),
        }),
    })
}

/// A `StreamChangelog` open at `after`, under the replication credential
/// `token`, asking for the source's whole lifetime as a follower does: a
/// `Follower` open of `hold` when one is named, a tail open otherwise.
fn open_request(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    after: riffdb_storage_api::ChangelogHistoryPointV3,
    token: &str,
    seed: u8,
    hold: Option<[u8; 16]>,
) -> tonic::Request<riffdb_proto::v1::StreamChangelogRequest> {
    use riffdb_proto::v1 as wire;
    let mut open = tonic::Request::new(wire::StreamChangelogRequest {
        request_id: request_id(seed),
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        readable_format: riffdb_storage_api::ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: lineage.catalog_digest().to_vec(),
        after: Some(wire::ReplicationPosition {
            transaction_sequence: after.sequence().get(),
            history_hash: after.history_hash().to_vec(),
            application_frontier: wire_frontier(after.frontier().application().map(|v| v.get())),
            administration_frontier: wire_frontier(
                after.frontier().administration().map(|v| v.get()),
            ),
        }),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        follower_hold_id: hold.map(Vec::from).unwrap_or_default(),
        ..Default::default()
    });
    let mut credential: tonic::metadata::MetadataValue<_> =
        format!("Bearer {token}").parse().unwrap();
    credential.set_sensitive(true);
    open.metadata_mut().insert("authorization", credential);
    open.set_timeout(Duration::from_secs(15 * 60));
    open
}

/// A retired follower's `Follower` open is refused before its stream is
/// returned, typed, and it receives no frame: the open's read-only check
/// admits only an attached hold, or a registration its acknowledgement
/// would attach.
// req: REP-003, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_followers_open_is_refused_without_frames() {
    refused_without_frames(true).await;
}

/// A registration still awaiting its bootstrap on a source with no
/// switchover anchor is no delta attach: no acknowledgement could attach it,
/// so its `Follower` open is refused the same way.
// req: REP-003, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_awaiting_its_bootstrap_cannot_open_as_a_follower() {
    refused_without_frames(false).await;
}

/// Registers one follower hold, retires it when `retire`, and requires its
/// `Follower` open to be refused as an invalid position before any frame.
async fn refused_without_frames(retire: bool) {
    use riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient;
    use riffdb_proto::v1 as wire;
    const HOLD: [u8; 16] = [0x7a; 16];

    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let after = open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
        .tail();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let token = create_replication_capability(&mut client, &admin).await;
    // Commits after `after`, so the open has frames to serve.
    let module = deploy(&mut client, &admin).await;
    authority(&mut client, &admin, module).await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: HOLD.to_vec(),
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(0xc0),
                target: Some(target.clone()),
                hold_budget_sequences: 10_000,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registration receipt")
    };
    if retire {
        let Some(v1::retire_follower_response::Result::Receipt(_)) = client
            .retire_follower(
                v1::RetireFollowerRequest {
                    request_id: request_id(0xc1),
                    target: Some(target),
                    registration_generation: registered.registration_generation,
                },
                &admin,
            )
            .await
            .unwrap()
            .result
        else {
            panic!("retirement receipt")
        };
    }

    let mut replication = ReplicationServiceClient::new(fixture.channel("primary").await);
    let mut stream = replication
        .stream_changelog(riffdb_proto::replication_open_only(open_request(
            lineage,
            after,
            &token,
            0xc2,
            Some(HOLD),
        )))
        .await
        .unwrap()
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(30), stream.message())
        .await
        .expect("the open answers")
        .unwrap()
        .and_then(|message| message.item);
    assert_eq!(
        first,
        Some(wire::stream_changelog_response::Item::Refusal(
            wire::ReplicationRefusal::InvalidPosition as i32
        )),
        "the hold's open must be refused before any frame"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(30), stream.message())
            .await
            .expect("the refused stream ends")
            .unwrap()
            .is_none()
    );
    drop(replication);
    drop(client);
    stop(&mut primary);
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
        StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    use riffdb_types::{ServiceAuditPhaseV1 as Phase, ServiceOperationV1};

    /// The stream must still deliver a frame after this long: three
    /// 30-second request deadlines.
    const BUSY: Duration = Duration::from_secs(95);
    const STREAM_REQUEST: u8 = 0xfa;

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

    // The caller asks for the source's whole lifetime, as a follower does.
    let open = open_request(
        history.lineage(),
        history.tail(),
        &token,
        STREAM_REQUEST,
        None,
    );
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

/// One call the replication principal may not make: its denied audit is
/// journaled as one standalone service-audit receipt.
async fn denied_audit(fixture: &Fixture, node: &str, replicator: &CallMetadata, seed: u8) {
    let denied = fixture
        .client(node)
        .await
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: request_id(seed),
                capability_id: capability_id(1).as_bytes().to_vec(),
                reason: v1::RevocationReason::Requested as i32,
            },
            replicator,
        )
        .await;
    assert!(denied.is_err(), "the replication principal may not revoke");
}

/// A delta switchover's re-attaching follower whose first acknowledgement
/// was refused keeps applying frames the new primary has only journaled.
/// Its reopen at such a point is judged on the history its acknowledgement
/// is judged on, the checkpoint root plus the journal suffix, and served.
// req: REP-003, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_switchover_reopen_past_the_checkpoint_tail_is_served() {
    use super::switchover_lineage::{
        FOLLOWER, PRIMARY, Pair, pair, prepare, promotion, register, target,
    };
    use riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient;
    use riffdb_proto::v1 as wire;
    use riffdb_storage_api::{ChangelogAttributionV3, ChangelogFrameV3, ChangelogHistoryPointV3};
    const REATTACH: u8 = 0x5e;

    let fixture = Fixture::with_peers(&[]);
    let Pair {
        mut a,
        mut b,
        lineage,
        admin,
        fence,
        replication,
        generation,
    } = pair(&fixture, &[], &[]).await;
    let current = target(lineage, lineage.leadership_epoch().get(), 1);
    // A switchover's first phases: A drains and demotes, B is promoted
    // losslessly and registers A's re-attaching hold. A never attaches.
    prepare(&fixture, PRIMARY, &fence, current.clone(), generation, 0x40).await;
    let mut promoted = fixture.client(FOLLOWER).await;
    let receipt = promoted
        .promote_follower(promotion(current.clone(), generation, 0x40), &admin)
        .await
        .unwrap()
        .receipt
        .unwrap();
    register(
        &mut promoted,
        &admin,
        v1::ReplicationFollowerTarget {
            leadership_epoch: receipt.leadership_epoch,
            hold_id: vec![REATTACH; 16],
            ..current
        },
        0x44,
    )
    .await;
    drop(promoted);
    stop(&mut a);
    stop(&mut b);
    let history = open_primary(&fixture.database(FOLLOWER))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    assert!(history.anchor().sequence().get() > 1, "a switchover anchor");
    let stepped = history.lineage();
    let mut b = fixture.start(FOLLOWER, Some("follower"));

    // Three journaled audits past B's checkpoint; the follower's point is
    // the last of them, read from B's own stream.
    let replicator = CallMetadata::authenticated(BearerCredential::new(&replication).unwrap());
    for seed in 0..3 {
        denied_audit(&fixture, FOLLOWER, &replicator, 0x48 + seed).await;
    }
    let mut tail = ReplicationServiceClient::new(fixture.channel(FOLLOWER).await)
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(open_request(
            stepped,
            history.tail(),
            &replication,
            0x46,
            None,
        )))
        .await
        .unwrap()
        .into_inner();
    let mut audits = 0;
    let after = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let Some(wire::stream_changelog_response::Item::Frame(bytes)) = tail
                .message()
                .await
                .unwrap()
                .and_then(|message| message.item)
            else {
                panic!("the tail stream serves frames")
            };
            let frame = ChangelogFrameV3::decode(&bytes).unwrap();
            for receipt in frame.receipts() {
                if receipt.attribution() == ChangelogAttributionV3::JournaledServiceAudit {
                    audits += 1;
                }
                if audits == 3 {
                    return ChangelogHistoryPointV3::from_receipt(receipt).unwrap();
                }
            }
        }
    })
    .await
    .expect("the three audits are served");
    drop(tail);

    let mut stream = ReplicationServiceClient::new(fixture.channel(FOLLOWER).await)
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(open_request(
            stepped,
            after,
            &replication,
            0x47,
            Some([REATTACH; 16]),
        )))
        .await
        .unwrap()
        .into_inner();
    // One more receipt for the open to serve.
    denied_audit(&fixture, FOLLOWER, &replicator, 0x4b).await;
    let first = tokio::time::timeout(Duration::from_secs(30), stream.message())
        .await
        .expect("the open answers")
        .unwrap()
        .and_then(|message| message.item);
    assert!(
        matches!(first, Some(wire::stream_changelog_response::Item::Frame(_))),
        "the re-attaching follower's open must be served, not refused: {first:?}"
    );
    drop(stream);
    stop(&mut b);
}
