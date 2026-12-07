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
        replication_protocol: 3,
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
/// source for the rest of the test. The primary runs Hardened: only there
/// does an acknowledged point persist through an acknowledgement turn, its
/// lazy hold write (`ADR-0413` Amendment 1 decision 3); under Standard the
/// hold is carried by a transaction that materializes the journal and no
/// acknowledgement takes a turn (Amendment 2).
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
        fixture.set_commit_profile("primary", "hardened");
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

/// The saga contract of [`a_saga_workload_keeps_a_completed_acknowledgement_validation`]:
/// one note entity and one saga whose only step archives a note. Every saga
/// the test starts names a note that does not exist, so it aborts cleanly,
/// and its durable effect is its saga instance rows
/// (`ApplicationInstallationCampaigns`, ADR-0334) and the step's outcome.
const SAGA_CONTRACT: &str = r#"contract SagaAcknowledgement version 1 {

  entity Note {
    key (organization_id: uuid, note_id: uuid)
    field title: string<128>
  }

  aggregate NoteRoot {
    root Note
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }

  command ArchiveNote {
    input idempotency_key: string<128>
    input organization_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    mutate Note(organization_id, note_id) as note else NoteMissing {}
    overwrite note.title = "archived"
    return Archived {}
  }

  role NoteOrchestrator {
    commands (
      ArchiveNote
    )
  }

  saga ArchiveNoteSaga {
    partition_by organization_id
    input idempotency_key: string<128>
    input saga_id: uuid
    input organization_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    execution_role NoteOrchestrator

    step archive {
      command ArchiveNote(idempotency_key, organization_id, note_id)
      on Archived (effectful) => complete NoteArchived {}
      on NoteMissing (no_effect) => abort NoteUnavailable { note_id: note_id }
    }
  }
}
"#;

/// Deploys [`SAGA_CONTRACT`] and returns a capability that may start its saga.
#[cfg(feature = "test-fixtures")]
async fn deploy_saga(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &CallMetadata,
) -> CallMetadata {
    use v1::capability_permission::Permission;
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(0xd0),
                source: SAGA_CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "{deployed:?}"
    );
    let compiled = riffdb_contract_compiler::compile_contract_source(SAGA_CONTRACT).unwrap();
    let lineage = compiled.lineage().as_str().to_owned();
    let permissions = compiled
        .commands()
        .iter()
        .map(|command| {
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: command.command_id().get(),
            })
        })
        .chain(compiled.schema().saga_plans().iter().map(|saga| {
            Permission::ExecuteSaga(v1::SagaPermission {
                contract_lineage: lineage.clone(),
                saga_name: saga.name().to_owned(),
            })
        }))
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect();
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(0xd1),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(0xd1).as_bytes().to_vec(),
                principal_id: "saga-starter".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability")
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

/// Starts saga `ordinal` and waits for it to abort on its missing note.
#[cfg(feature = "test-fixtures")]
async fn run_saga(
    client: &mut riffdb_client_rust::RiffDbClient,
    starter: &CallMetadata,
    ordinal: u16,
) {
    use riffdb_client_rust::{
        ApplicationUuid, ApplicationValue, AttemptBudget, ClientSagaDisposition, ClientSagaStatus,
    };
    let [high, low] = ordinal.to_be_bytes();
    let saga_id = riffdb_types::SagaId::from_unix_milliseconds_and_random(
        1_000 + u64::from(ordinal),
        [high, low, 0x5a, 0, 0, 0, 0, 0, 0, 0],
    )
    .unwrap()
    .to_string();
    let mut note = [0; 16];
    note[..3].copy_from_slice(&[high, low, 0x6b]);
    let input = std::collections::BTreeMap::from([
        (
            "idempotency_key".to_owned(),
            ApplicationValue::String(format!("saga-{ordinal}")),
        ),
        (
            "organization_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes([ORGANIZATION; 16])),
        ),
        (
            "note_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(note)),
        ),
    ]);
    let started = client
        .start_saga(
            "ArchiveNoteSaga",
            Some(&saga_id),
            input,
            Some(Duration::from_secs(5)),
            AttemptBudget::new(1).unwrap(),
            starter,
        )
        .await
        .unwrap();
    assert_eq!(started.disposition, ClientSagaDisposition::Admitted);
    assert_eq!(
        started.instance.status,
        ClientSagaStatus::AbortedClean,
        "saga {ordinal} settles on its missing note"
    );
}

/// Each changelog receipt the tail stream served: when it arrived, its
/// sequence, and whether it is a hold receipt.
#[cfg(feature = "test-fixtures")]
type Served = std::sync::Arc<std::sync::Mutex<Vec<(Instant, u64, bool)>>>;

/// The acknowledged position each follower acknowledgement persisted, by
/// the sequence of its hold receipt, from the daemon's test-only record
/// (`RIFFDB_TEST_HOLD_ADVANCES`). A hold receipt carries no mutation, since
/// `ReplicationSourceHolds` is source-only, so its position is read here.
/// The record must exist and be complete.
#[cfg(feature = "test-fixtures")]
fn hold_advances(path: &std::path::Path) -> std::collections::BTreeMap<u64, u64> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|error| {
        panic!("the daemon wrote no hold-advance record at {path:?}: {error}")
    });
    text.lines()
        .map(|line| {
            assert_ne!(line, "truncated", "the hold-advance record was truncated");
            let (receipt, acknowledged) = line.split_once('\t').expect("receipt\tacknowledged");
            (receipt.parse().unwrap(), acknowledged.parse().unwrap())
        })
        .collect()
}

/// Tails the primary from `history`'s tail with the replication credential
/// and records every receipt it serves.
#[cfg(feature = "test-fixtures")]
async fn tail_receipts(
    fixture: &Fixture,
    token: &str,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
) -> (Served, tokio::task::JoinHandle<()>) {
    use riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient;
    use riffdb_proto::v1 as wire;
    use riffdb_storage_api::{ChangelogAttributionV3, ChangelogFrameV3};
    let mut stream = ReplicationServiceClient::new(fixture.channel("primary").await)
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(open_request(
            history.lineage(),
            history.tail(),
            token,
            0xd2,
            None,
        )))
        .await
        .unwrap()
        .into_inner();
    let served = Served::default();
    let recorded = std::sync::Arc::clone(&served);
    let reader = tokio::spawn(async move {
        while let Ok(Some(message)) = stream.message().await {
            let Some(wire::stream_changelog_response::Item::Frame(bytes)) = message.item else {
                break;
            };
            let arrived = Instant::now();
            let frame = ChangelogFrameV3::decode(&bytes).unwrap();
            let mut served = recorded.lock().unwrap();
            for receipt in frame.receipts() {
                served.push((
                    arrived,
                    receipt.binding().sequence.get(),
                    receipt.attribution() == ChangelogAttributionV3::ReplicationSourceHold,
                ));
            }
        }
    });
    (served, reader)
}

/// The `ChangedQualification` causes of the test-only yield counter.
#[cfg(feature = "test-fixtures")]
const CHANGED_QUALIFICATION: [&str; 9] = [
    "WalkIncomplete",
    "EpochMovedByOneRebasableReclamation",
    "EpochMovedWithHistoryReclaimed",
    "EpochMovedWithoutReclamation",
    "OwnReclamationNotRebased",
    "HistoryReplaced",
    "ContinuationRefusedOther",
    "RootChanged",
    "FinishUnvalidated",
];

/// The `ChangedQualification` yields the daemon's test-only counter wrote
/// to `path`, and the whole file for the report.
#[cfg(feature = "test-fixtures")]
fn changed_qualification_yields(path: &std::path::Path) -> (u64, String) {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("no yield counter at {path:?}: {error}"));
    let total = text
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .filter(|(cause, _)| CHANGED_QUALIFICATION.contains(cause))
        .filter_map(|(_, count)| count.split('\t').next()?.trim().parse::<u64>().ok())
        .sum();
    (total, text)
}

/// The paced acknowledgement rests the daemon's test-only counter wrote to
/// `path`.
#[cfg(feature = "test-fixtures")]
fn paced_rests(path: &std::path::Path) -> u64 {
    std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("no paced-rest counter at {path:?}: {error}"))
        .trim()
        .parse()
        .unwrap()
}

/// For each receipt served at or after `from` that is not a hold receipt,
/// how long it waited for the first later hold receipt whose acknowledgement
/// persisted a position at or above its sequence, or `None` when none was
/// served. A hold receipt with no recorded advance (a registration's health
/// record) acknowledges nothing.
#[cfg(feature = "test-fixtures")]
fn acknowledgement_lags(
    served: &[(Instant, u64, bool)],
    advances: &std::collections::BTreeMap<u64, u64>,
    from: Instant,
) -> Vec<Option<Duration>> {
    served
        .iter()
        .filter(|(arrived, _, hold)| *arrived >= from && !hold)
        .map(|(arrived, sequence, _)| {
            served
                .iter()
                .find(|(_, later, hold)| {
                    *hold
                        && later > sequence
                        && advances
                            .get(later)
                            .is_some_and(|acknowledged| acknowledged >= sequence)
                })
                .map(|(recorded, _, _)| recorded.saturating_duration_since(*arrived))
        })
        .collect()
}

/// A receipt is acknowledged only by a hold receipt whose recorded position
/// reaches it: the first later hold receipt is not enough when it persisted
/// an earlier point.
// req: REP-006
#[cfg(feature = "test-fixtures")]
#[test]
fn an_acknowledgement_counts_only_at_a_hold_position_at_or_above_the_receipt() {
    let start = Instant::now();
    let at = |millis| start + Duration::from_millis(millis);
    // Receipt 10 at 0 ms; hold receipt 11 acknowledges 9 at 100 ms; hold
    // receipt 12 acknowledges 10 at 900 ms; hold receipt 13 is a health
    // record with no advance.
    let served = [
        (at(0), 10, false),
        (at(100), 11, true),
        (at(900), 12, true),
        (at(950), 13, true),
        (at(960), 14, false),
    ];
    let advances = std::collections::BTreeMap::from([(11, 9), (12, 10)]);
    // The first-later-hold-receipt rule would have counted receipt 10 at
    // 100 ms.
    let first_later = served
        .iter()
        .find(|(_, later, hold)| *hold && *later > 10)
        .map(|(at, _, _)| at.saturating_duration_since(start));
    assert_eq!(first_later, Some(Duration::from_millis(100)));
    assert_eq!(
        acknowledgement_lags(&served, &advances, start),
        vec![Some(Duration::from_millis(900)), None],
        "receipt 10 waits for the hold that reaches it; 14 is never acknowledged"
    );
}

/// ADR-0416 Amendment 1 at the boundary: saga transitions write only
/// `Independent` namespaces, so under a steady saga workload a caught-up
/// follower's completed acknowledgement validation is never revoked. No
/// submission yields `ChangedQualification`, no acknowledgement repeats
/// paced validation, and every receipt the follower makes durable is
/// acknowledged, as a hold receipt on the primary, within a second plus the
/// lazy hold write's one-second interval (`ADR-0413` Amendment 1 decision 3).
// req: REP-006, REP-003
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saga_workload_keeps_a_completed_acknowledgement_validation() {
    /// One saga transition every interval, for the whole workload.
    const INTERVAL: Duration = Duration::from_millis(500);
    const WORKLOAD: Duration = Duration::from_secs(60);
    /// A hold receipt records the acknowledged position the lazy hold write
    /// persisted, which happens at most once per second per hold (`ADR-0413`
    /// Amendment 1 decision 3): a receipt is persisted within the
    /// acknowledgement bound of a second plus that interval.
    const ACKNOWLEDGED_WITHIN: Duration = Duration::from_secs(2);
    /// Bounds the warm-up's first, paced, validation.
    const WARM_UP: Duration = Duration::from_secs(120);

    let fixture = Fixture::new();
    // The Hardened profile: under Standard an attached follower's
    // acknowledgement takes no turn and commits no hold receipt, its hold
    // being carried by a materializing commit (ADR-0413 Amendment 2), so the
    // acknowledgement turn and hold receipts measured here exist only under
    // Hardened's lazy hold write.
    let path = fixture.config("primary");
    let document = std::fs::read_to_string(&path).unwrap().replacen(
        "[server]\n",
        "[server]\nredb_commit_profile = \"hardened\"\n",
        1,
    );
    std::fs::write(path, document).unwrap();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let history = open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    let yields = fixture.root().join("qualification-yields.tsv");
    let rests = fixture.root().join("ack-paced-rests.txt");
    let advances = fixture.root().join("hold-advances.tsv");
    let mut primary = fixture.start_with_env(
        "primary",
        None,
        &[
            ("RIFFDB_TEST_QUALIFICATION_YIELDS", yields.to_str().unwrap()),
            ("RIFFDB_TEST_ACK_PACED_RESTS", rests.to_str().unwrap()),
            ("RIFFDB_TEST_HOLD_ADVANCES", advances.to_str().unwrap()),
        ],
    );
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let starter = deploy_saga(&mut client, &admin).await;
    let (served, reader) = tail_receipts(&fixture, &replication, history).await;
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));

    // Warm-up: the follower's first acknowledgements complete the source's
    // initial, paced, validation. It is done once a hold receipt follows
    // the last saga's receipts.
    let mut ordinal = 0;
    run_saga(&mut client, &starter, ordinal).await;
    let warm = Instant::now();
    loop {
        let caught_up = {
            let served = served.lock().unwrap();
            let advances = std::fs::read_to_string(&advances)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| line.split_once('\t')?.1.parse::<u64>().ok())
                .max();
            let last = served.iter().rev().find(|(_, _, hold)| !hold).map(|r| r.1);
            last.is_some_and(|last| advances.is_some_and(|acknowledged| acknowledged >= last))
        };
        if caught_up {
            break;
        }
        assert!(
            warm.elapsed() < WARM_UP,
            "the follower's first acknowledgement was never recorded"
        );
        assert!(!reader.is_finished(), "the tail stream ended");
        // Polls the tail recorder; the bound above is the synchronization.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The fixture daemon writes both counters at its first acknowledgement,
    // so an absent file means the evidence is missing, never zero.
    assert!(yields.is_file(), "the daemon wrote no yield counter");
    assert!(rests.is_file(), "the daemon wrote no paced-rest counter");
    let (yields_before, _) = changed_qualification_yields(&yields);
    let rests_before = paced_rests(&rests);

    // The workload: one saga transition every interval.
    let workload = Instant::now();
    while workload.elapsed() < WORKLOAD {
        ordinal += 1;
        run_saga(&mut client, &starter, ordinal).await;
        // The interval spaces the sagas; it synchronizes nothing.
        tokio::time::sleep(INTERVAL).await;
    }
    // Lets the last saga's acknowledgement be recorded and served.
    tokio::time::sleep(2 * ACKNOWLEDGED_WITHIN).await;
    assert!(!reader.is_finished(), "the tail stream ended");
    reader.abort();

    let (yields_after, counted) = changed_qualification_yields(&yields);
    let rests_after = paced_rests(&rests);
    let lags = acknowledgement_lags(&served.lock().unwrap(), &hold_advances(&advances), workload);
    let slowest = lags.iter().copied().max().flatten();
    let late = lags
        .iter()
        .filter(|lag| lag.is_none_or(|lag| lag > ACKNOWLEDGED_WITHIN))
        .count();
    eprintln!(
        "{ordinal} sagas over {WORKLOAD:?}: ChangedQualification yields {yields_before} -> \
         {yields_after}, paced rests {rests_before} -> {rests_after}, {} receipts, {late} \
         acknowledged late, slowest {slowest:?}\n{counted}",
        lags.len()
    );
    assert_eq!(
        yields_after, yields_before,
        "a saga transition revoked the completed validation:\n{counted}"
    );
    assert_eq!(
        rests_after, rests_before,
        "an acknowledgement repeated paced validation"
    );
    assert!(lags.len() >= 100, "the workload's receipts were served");
    assert_eq!(
        late, 0,
        "{late} receipts were not acknowledged within {ACKNOWLEDGED_WITHIN:?}; slowest {slowest:?}"
    );
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

/// Past the promoted primary's 256-transition source suffix bound, so the
/// re-attaching follower's acknowledgement yields for a checkpoint.
const OVERSIZED_SUFFIX_AUDITS: u32 = 400;
/// A delta-switchover attach's source checkpoint requests: one turn starts
/// the checkpoint and later turns wait for it off the lease, so a handful
/// suffice; a spinning retry makes thousands.
const SOURCE_REQUESTS_PER_ATTACH: usize = 16;
/// An idle promoted primary installs the attach's checkpoint itself.
const IDLE_ATTACH_WITHIN: Duration = Duration::from_secs(10);
/// A loaded attach's bound, which load only shortens: writers' begins also
/// start and install checkpoints.
const LOADED_ATTACH_WITHIN: Duration = Duration::from_secs(30);
const REATTACH_HOLD: u8 = 0x5e;

/// One administration write refused for authority; it still journals an
/// audit. `n` keys its request id, unique across the test.
async fn numbered_denied_audit(fixture: &Fixture, node: &str, replicator: &CallMetadata, n: u32) {
    let mut random = [0x77_u8; 10];
    random[..4].copy_from_slice(&n.to_be_bytes());
    let request_id = riffdb_types::RequestId::from_unix_milliseconds_and_random(2000, random)
        .unwrap()
        .as_bytes()
        .to_vec();
    let denied = fixture
        .client(node)
        .await
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id,
                capability_id: capability_id(1).as_bytes().to_vec(),
                reason: v1::RevocationReason::Requested as i32,
            },
            replicator,
        )
        .await;
    assert!(denied.is_err(), "the replication principal may not revoke");
}

/// What the promoted primary's source turns recorded for the attach, up to
/// the re-attaching hold's first advance.
struct AttachEvidence {
    /// Time from the attach to the hold's first advance, if within the bound.
    advanced_after: Option<Duration>,
    /// Source checkpoint requests before that advance.
    requests: usize,
    /// On-demand in-place checkpoints before that advance.
    on_demand: usize,
    /// The transaction kind of the hold's first advance.
    first_advance: Option<String>,
}

fn attach_evidence(log: &std::path::Path, hold: &str) -> (usize, usize, Option<String>) {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let (mut requests, mut on_demand) = (0, 0);
    for line in text.lines() {
        match line.split(' ').collect::<Vec<_>>().as_slice() {
            ["source_request"] => requests += 1,
            ["in_place", "on_demand"] => on_demand += 1,
            ["hold_advance", by, id] if *id == hold => {
                return (requests, on_demand, Some((*by).to_owned()));
            }
            _ => {}
        }
    }
    (requests, on_demand, None)
}

/// A switchover's phases on a promoted primary whose published suffix is
/// past the source bound, then the demoted primary's delta-switchover
/// attach, with ordinary administration writes beside it when `load`.
async fn delta_switchover_attach(load: bool) -> AttachEvidence {
    use super::switchover_lineage::{
        FOLLOWER, PRIMARY, Pair, attach, attachment, pair, prepare, promotion, register, target,
    };
    let fixture = Fixture::with_peers(&[]);
    let log = fixture.root().join("source-turns.log");
    let log_env = log.to_str().unwrap().to_owned();
    let Pair {
        mut a,
        mut b,
        lineage,
        admin,
        fence,
        replication,
        generation,
    } = pair(
        &fixture,
        &[],
        &[("RIFFDB_TEST_SOURCE_TURNS", log_env.as_str())],
    )
    .await;
    let current = target(lineage, lineage.leadership_epoch().get(), 1);
    let prepared = prepare(&fixture, PRIMARY, &fence, current.clone(), generation, 0x40).await;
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
            hold_id: vec![REATTACH_HOLD; 16],
            ..current
        },
        0x44,
    )
    .await;
    drop(promoted);
    let replicator = CallMetadata::authenticated(BearerCredential::new(&replication).unwrap());
    for n in 0..OVERSIZED_SUFFIX_AUDITS {
        numbered_denied_audit(&fixture, FOLLOWER, &replicator, n).await;
    }
    // Only the attach's source turns count from here.
    std::fs::write(&log, "").unwrap();
    let hold = format!("{REATTACH_HOLD:02x}").repeat(16);
    let bound = if load {
        LOADED_ATTACH_WITHIN
    } else {
        IDLE_ATTACH_WITHIN
    };
    let started = Instant::now();
    attach(
        &fixture,
        PRIMARY,
        &fence,
        attachment(&fixture, FOLLOWER, prepared, &receipt, REATTACH_HOLD, 0x40),
    )
    .await;
    let mut n = OVERSIZED_SUFFIX_AUDITS;
    let evidence = loop {
        let (requests, on_demand, first_advance) = attach_evidence(&log, &hold);
        if first_advance.is_some() || started.elapsed() >= bound {
            break AttachEvidence {
                advanced_after: first_advance.is_some().then(|| started.elapsed()),
                requests,
                on_demand,
                first_advance,
            };
        }
        if load {
            numbered_denied_audit(&fixture, FOLLOWER, &replicator, n).await;
            n += 1;
        } else {
            // Polls the evidence file; it synchronizes nothing.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    eprintln!(
        "delta-switchover attach (load {load}): hold advanced after {:?} by {:?}, {} source \
         requests, {} on-demand checkpoints, {} writes beside it",
        evidence.advanced_after,
        evidence.first_advance,
        evidence.requests,
        evidence.on_demand,
        n - OVERSIZED_SUFFIX_AUDITS
    );
    stop(&mut a);
    stop(&mut b);
    evidence
}

/// A follower's delta-switchover attach to a primary promoted under load:
/// its acknowledgement's source turn starts the ordinary checkpoint and the
/// request waits for it off the lease, so the attach makes a bounded number
/// of source requests (ADR-0417 decision 9). The attaching hold advances
/// through its own registration write, never through the checkpoint.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_switchover_attach_under_load_waits_for_its_checkpoint_off_the_lease() {
    let evidence = delta_switchover_attach(true).await;
    assert!(
        evidence.advanced_after.is_some(),
        "the attach completed within {LOADED_ATTACH_WITHIN:?}"
    );
    assert_eq!(
        evidence.first_advance.as_deref(),
        Some("registration"),
        "the attaching hold advances through its registration write"
    );
    assert!(
        evidence.requests <= SOURCE_REQUESTS_PER_ATTACH,
        "{} source requests for one attach",
        evidence.requests
    );
}

/// With no writer at all, the promoted primary still serves the attach:
/// the source turn starts the on-demand checkpoint and a later turn installs
/// it, so the attach never waits for a writer (ADR-0417 decision 9).
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_promoted_primary_serves_a_delta_switchover_attach() {
    let evidence = delta_switchover_attach(false).await;
    assert!(
        evidence
            .advanced_after
            .is_some_and(|after| after <= IDLE_ATTACH_WITHIN),
        "the attach completed within {IDLE_ATTACH_WITHIN:?}: {:?}",
        evidence.advanced_after
    );
    assert!(evidence.on_demand >= 1, "an on-demand checkpoint started");
    assert_eq!(
        evidence.first_advance.as_deref(),
        Some("registration"),
        "the attaching hold advances through its registration write"
    );
    assert!(
        evidence.requests <= SOURCE_REQUESTS_PER_ATTACH,
        "{} source requests for one attach",
        evidence.requests
    );
}
