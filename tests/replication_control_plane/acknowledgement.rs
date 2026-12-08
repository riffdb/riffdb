//! ADR-0413 over real daemons: under quorum acknowledgement, with and without
//! a control plane, an administrative answer whose only durable effect is
//! audit is released within the quorum timeout. The follower acknowledges
//! every durable frame on its open stream, so the tail observed after the
//! answer is held by the quorum whatever its receipts are.
// req: REP-003, REP-006

use super::*;

const VOTER: [u8; 16] = [0x01; 16];
/// The configured quorum acknowledgement timeout.
const QUORUM_TIMEOUT: Duration = Duration::from_millis(2_000);

/// Deploys the ordinary write workload together with a saga the audit
/// principal may orchestrate. The saga itself is never started.
async fn deploy_audit_workload(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &riffdb_client_rust::CallMetadata,
) -> riffdb_client_rust::CallMetadata {
    let mut source = workload::CONTRACT
        .trim_end()
        .strip_suffix('}')
        .unwrap()
        .to_owned();
    source.push_str(
        r#"
  role AuditOrchestrator {
    commands (CreateOrganization)
  }

  saga AuditOnlySaga {
    partition_by organization_id
    input idempotency_key: string<128>
    input saga_id: uuid
    input organization_id: uuid
    input name: string<64>
    idempotency_key idempotency_key
    execution_role AuditOrchestrator

    step enroll {
      command CreateOrganization(idempotency_key, organization_id, name)
      on Created (effectful) => complete Created {}
      on OrganizationExists (no_effect) => abort AlreadyExists {}
    }
  }
}
"#,
    );
    workload::deploy_source(client, admin, &source).await;
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(0x77).as_bytes().to_vec(),
                principal_id: "audit-only-orchestrator".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![support::AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(v1::capability_permission::Permission::ExecuteSaga(
                            v1::SagaPermission {
                                contract_lineage: "TicketDesk".into(),
                                saga_name: "AuditOnlySaga".into(),
                            },
                        )),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal saga orchestrator capability");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created saga orchestrator capability");
    };
    riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(&created.token).unwrap(),
    )
}

/// Abandons a saga that does not exist. Its only durable effect is the
/// operation's own audit rows, so nothing but audit follows the last
/// acknowledged point. Returns the answer and how long it took.
async fn abandon_absent_saga(
    fixture: &support::Fixture,
    admin: &riffdb_client_rust::CallMetadata,
    seed: u8,
) -> (
    Result<v1::AbandonSagaResponse, riffdb_client_rust::ClientError>,
    Duration,
) {
    abandon_absent_saga_as(fixture, admin, seed, fresh_request_id()).await
}

/// As `abandon_absent_saga`, under one request identity, so a repeat is an
/// idempotent replay that commits nothing.
async fn abandon_absent_saga_as(
    fixture: &support::Fixture,
    admin: &riffdb_client_rust::CallMetadata,
    seed: u8,
    request_id: Vec<u8>,
) -> (
    Result<v1::AbandonSagaResponse, riffdb_client_rust::ClientError>,
    Duration,
) {
    let mut client = fixture.client("primary").await;
    let started = Instant::now();
    let result = client
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id,
                saga_id: [
                    0x01, 0x8f, 0, 0, 0, 0, 0x70, seed, 0x80, 0, 0, 0, 0, 0, 0, seed,
                ]
                .to_vec(),
                reason: "audit-only acknowledgement".into(),
            },
            admin,
        )
        .await;
    (result, started.elapsed())
}

/// Asserts that three audit-only answers in a row are released, never
/// `OutcomeUnknown`, each within the quorum timeout.
async fn assert_audit_only_answers_released(
    fixture: &support::Fixture,
    admin: &riffdb_client_rust::CallMetadata,
    first_seed: u8,
    setting: &str,
) {
    for attempt in 0..3u8 {
        let (result, elapsed) = abandon_absent_saga(fixture, admin, first_seed + attempt).await;
        let unknown = match &result {
            Err(riffdb_client_rust::ClientError::OutcomeUnknown(_)) => true,
            Err(error) => error.public_error().is_some_and(|public| {
                public.kind() == riffdb_errors::PublicErrorKind::OutcomeUnknown
            }),
            Ok(_) => false,
        };
        assert!(
            !unknown,
            "{setting}: audit-only answer {attempt} was not released: OutcomeUnknown after {elapsed:?}"
        );
        assert!(
            result.as_ref().is_ok_and(|reply| matches!(
                reply.result,
                Some(v1::abandon_saga_response::Result::NotFound(_))
            )),
            "{setting}: audit-only answer {attempt} failed: {result:?}"
        );
        assert!(
            elapsed < QUORUM_TIMEOUT,
            "{setting}: audit-only answer {attempt} took {elapsed:?}"
        );
    }
}

/// The primary's `StreamChangelog` service-audit phases, in audit order,
/// read from its closed store.
fn stream_audit(fixture: &support::Fixture) -> Vec<riffdb_types::ServiceAuditPhaseV1> {
    use riffdb_storage_api::{
        AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
        StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    use riffdb_types::ServiceOperationV1 as Operation;
    let ports = open_primary(&fixture.database("primary"));
    let mut rows = Vec::new();
    let mut after = None;
    loop {
        let scan = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                after,
                StorageScanLimit::new(256).unwrap(),
            ))
            .unwrap();
        let (records, next) = match scan {
            AdministrationAuditScan::ExactEnd { records } => (records, None),
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
        };
        let more = next.is_some();
        after = next;
        for record in records {
            if let StoredAdministrationAuditRecordV1::Service(record) = record.into_parts().0
                && record.operation() == Operation::StreamChangelog
            {
                rows.push(record.phase());
            }
        }
        if !more {
            return rows;
        }
        assert!(rows.len() < 1 << 16, "bounded audit inventory");
    }
}

/// ADR-0413 Checks: 64 audit-only answers in a row, each released only by an
/// acknowledgement of its frame, travel on one replication stream: one
/// Started/Succeeded pair. At rest the tail stays still: an
/// acknowledgement's own hold receipt is acknowledged without minting another.
// req: REP-003, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sixty_four_acknowledgements_travel_on_one_stream_and_the_tail_rests() {
    use riffdb_types::ServiceAuditPhaseV1 as Phase;
    let fixture = Fixture::new();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let orchestrator = deploy_audit_workload(&mut client, &admin).await;
    register_hold(&mut client, &admin, lineage, VOTER, 4096).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 41).await,
        )
        .unwrap(),
    );
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&VOTER),
    );
    drop(client);
    stop(&mut primary);
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    for batch in 0..16u8 {
        assert_audit_only_answers_released(&fixture, &orchestrator, 0x40 + batch * 4, "64 answers")
            .await;
        abandon_absent_saga(&fixture, &orchestrator, 0x40 + batch * 4 + 3)
            .await
            .0
            .unwrap();
    }
    stop(&mut follower);
    stop(&mut primary);

    // The follower's bootstrap stream, then one stream that carried every
    // acknowledgement: each establishment is one Started/Succeeded pair, and
    // the 64 acknowledged answers opened none.
    let streams = stream_audit(&fixture);
    assert_eq!(
        streams,
        [
            Phase::Started,
            Phase::Succeeded,
            Phase::Started,
            Phase::Succeeded
        ],
        "one stream carried all 64 acknowledgements"
    );

    // At rest: the follower reopens at its acknowledged position and stays
    // connected. A tail reader on the primary observes the live tail. Once it
    // has seen the probe's application frame, which the follower
    // acknowledged before the probe was released, the tail is sampled twice,
    // a rest window apart, and must not move: an acknowledgement appends no
    // receipt (ADR-0413 Amendment 2).
    let history = primary_history(&fixture);
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    let (seen, mut application_seen, holds) = observe_tail(&fixture, &replication, history).await;
    await_quorum_acknowledged_probe(&fixture, &application, 0x5c, deadline).await;
    tokio::time::timeout(GROUP_TIMEOUT, async {
        while application_seen.borrow_and_update().is_none() {
            application_seen.changed().await.unwrap();
        }
    })
    .await
    .expect("the probe's frame reaches the tail reader");
    // The rest windows are what is observed, not a synchronization.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let first = seen.load(std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let second = seen.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(first, second, "the tail moved at rest");
    assert_eq!(
        holds.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "an acknowledgement appends no hold receipt"
    );
    stop(&mut follower);
    stop(&mut primary);
}

/// The primary's changelog history, read from its closed store.
fn primary_history(fixture: &support::Fixture) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
}

/// Tails the running primary from `history`'s tail with the replication
/// credential. Returns the last sequence seen, the sequence of the last
/// frame that advanced the application frontier (`None` before one), and
/// the count of `ReplicationSourceHold` receipts seen.
async fn observe_tail(
    fixture: &support::Fixture,
    token: &str,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
) -> (
    std::sync::Arc<std::sync::atomic::AtomicU64>,
    tokio::sync::watch::Receiver<Option<u64>>,
    std::sync::Arc<std::sync::atomic::AtomicU64>,
) {
    use riffdb_storage_api::{ChangelogAttributionV3, ChangelogFrameV3};
    let frontier = |value: Option<u64>| {
        Some(v1::FrontierPosition {
            position: Some(match value {
                Some(value) => v1::frontier_position::Position::AppliedThrough(value),
                None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
            }),
        })
    };
    let lineage = history.lineage();
    let after = history.tail();
    let mut request = tonic::Request::new(v1::StreamChangelogRequest {
        request_id: fresh_request_id(),
        replication_protocol: 3,
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        readable_format: ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: lineage.catalog_digest().to_vec(),
        after: Some(v1::ReplicationPosition {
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
    request.metadata_mut().insert("authorization", credential);
    let mut stream =
        riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient::new(
            fixture.channel("primary").await,
        )
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(request))
        .await
        .unwrap()
        .into_inner();
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(after.sequence().get()));
    let (advanced, application_seen) = tokio::sync::watch::channel(None);
    let recorded = std::sync::Arc::clone(&seen);
    let holds = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let hold_receipts = std::sync::Arc::clone(&holds);
    tokio::spawn(async move {
        let application = after.frontier().application().map(|v| v.get());
        while let Ok(Some(message)) = stream.message().await {
            let Some(v1::stream_changelog_response::Item::Frame(bytes)) = message.item else {
                break;
            };
            let frame = ChangelogFrameV3::decode(&bytes).unwrap();
            let last = frame.receipts().last().unwrap().binding();
            recorded.store(last.sequence.get(), std::sync::atomic::Ordering::SeqCst);
            let hold = frame
                .receipts()
                .iter()
                .filter(|r| r.attribution() == ChangelogAttributionV3::ReplicationSourceHold)
                .count();
            hold_receipts.fetch_add(
                u64::try_from(hold).unwrap(),
                std::sync::atomic::Ordering::SeqCst,
            );
            if last.covered_frontier.application().map(|v| v.get()) != application {
                advanced.send_replace(Some(last.sequence.get()));
            }
        }
    });
    (seen, application_seen, holds)
}

/// ADR-0413 decision 1 at the boundary: when the only receipts after the last
/// acknowledgement are standalone service-audit rows (here a denied call's),
/// an answer that commits nothing (an idempotent replay) is released only if
/// the follower acknowledges those audit-only frames.
// req: REP-003, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_after_only_audit_receipts_is_released() {
    let fixture = Fixture::new();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let orchestrator = deploy_audit_workload(&mut client, &admin).await;
    register_hold(&mut client, &admin, lineage, VOTER, 4096).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 41).await,
        )
        .unwrap(),
    );
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&VOTER),
    );
    drop(client);
    stop(&mut primary);
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    let replicator = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(&replication).unwrap(),
    );
    for attempt in 0..3u8 {
        let request_id = fresh_request_id();
        // The answer itself, released once its frame is acknowledged.
        let (first, _) =
            abandon_absent_saga_as(&fixture, &orchestrator, 0x90 + attempt, request_id.clone())
                .await;
        let first = first.unwrap();
        // A denied call: its audit row is the only receipt that follows.
        let denied = fixture
            .client("primary")
            .await
            .revoke_capability(
                v1::RevokeCapabilityRequest {
                    request_id: fresh_request_id(),
                    capability_id: capability_id(1).as_bytes().to_vec(),
                    reason: v1::RevocationReason::Requested as i32,
                },
                &replicator,
            )
            .await;
        assert!(denied.is_err(), "the replication principal may not revoke");
        // The replay commits nothing; the tail it waits on is audit only.
        let (replay, elapsed) =
            abandon_absent_saga_as(&fixture, &orchestrator, 0x90 + attempt, request_id.clone())
                .await;
        assert_eq!(
            replay.as_ref().ok(),
            Some(&first),
            "replay {attempt} after an audit-only tail: {replay:?} after {elapsed:?}"
        );
        assert!(
            elapsed < QUORUM_TIMEOUT,
            "replay {attempt} took {elapsed:?}"
        );
    }
    stop(&mut follower);
    stop(&mut primary);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn audit_only_administrative_answers_are_released_under_quorum_acknowledgement() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let cluster = |id: u64| ports[usize::try_from(id - 1).unwrap()].port();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let orchestrator = deploy_audit_workload(&mut client, &admin).await;
    register_hold(&mut client, &admin, lineage, VOTER, 4096).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 41).await,
        )
        .unwrap(),
    );
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&VOTER),
    );
    drop(client);
    stop(&mut primary);

    // A static quorum of one registered follower, no control plane.
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    assert_audit_only_answers_released(&fixture, &orchestrator, 0x10, "static quorum").await;
    stop(&mut follower);
    stop(&mut primary);

    // A control plane of two voters with the replicated policy quorum:1.
    let database = hex(lineage.database_id().as_bytes());
    let record = |id: u64| format!("{id}@https://127.0.0.1:{}", cluster(id));
    let held = format!("{}#{}", record(2), hex(&VOTER));
    let members = format!("{},{held}", record(1));
    let added = format!("{};voter:{},learner:{held}", hex(&CLUSTER), record(1));
    let node = |id: u64| &certificates.nodes[usize::try_from(id - 1).unwrap()];
    // A member streams from the designee's cluster listener (CPC-024),
    // never from a configured source (ADR-0414 Amendment 1 decision 4).
    fixture.remove_source("follower");
    let mut seed = ChildProcessController::spawn(
        &spec(
            &fixture,
            &certificates,
            node(1),
            "primary",
            1,
            cluster(1),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        )
        .env("RIFFDB_TEST_CONTROL_POLICY", "quorum:1")
        .unwrap(),
    )
    .unwrap();
    expect_line(&seed, "riffdbd-ready-v1\t", deadline);
    let mut follower = ChildProcessController::spawn(
        &spec(
            &fixture,
            &certificates,
            node(2),
            "follower",
            2,
            cluster(2),
            Some("follower"),
            None,
            Some(&added),
        )
        .env("RIFFDB_TEST_CONTROL_HOLD", hex(&VOTER))
        .unwrap(),
    )
    .unwrap();
    expect_formed_and_designated(&seed, 2, deadline);
    expect_line(&follower, &format!("{OBSERVED}\tmember\t2"), deadline);
    await_quorum_acknowledged_probe(&fixture, &application, 0x5b, deadline).await;
    assert_audit_only_answers_released(&fixture, &orchestrator, 0x20, "control plane quorum:1")
        .await;
    stop(&mut follower);
    stop(&mut seed);
}

/// Each changelog receipt a tail stream served: when it arrived, its
/// sequence and attribution.
type Served = std::sync::Arc<
    std::sync::Mutex<Vec<(Instant, u64, riffdb_storage_api::ChangelogAttributionV3)>>,
>;

/// Tails the running primary from `history`'s tail with the replication
/// credential and records every receipt it serves.
async fn record_tail(
    fixture: &support::Fixture,
    token: &str,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
) -> (Served, tokio::task::JoinHandle<()>) {
    use riffdb_storage_api::ChangelogFrameV3;
    let frontier = |value: Option<u64>| {
        Some(v1::FrontierPosition {
            position: Some(match value {
                Some(value) => v1::frontier_position::Position::AppliedThrough(value),
                None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
            }),
        })
    };
    let lineage = history.lineage();
    let after = history.tail();
    let mut request = tonic::Request::new(v1::StreamChangelogRequest {
        request_id: fresh_request_id(),
        replication_protocol: 3,
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        readable_format: ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: lineage.catalog_digest().to_vec(),
        after: Some(v1::ReplicationPosition {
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
    request.metadata_mut().insert("authorization", credential);
    let mut stream =
        riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient::new(
            fixture.channel("primary").await,
        )
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(request))
        .await
        .unwrap()
        .into_inner();
    let served = Served::default();
    let recorded = std::sync::Arc::clone(&served);
    let reader = tokio::spawn(async move {
        while let Ok(Some(message)) = stream.message().await {
            let Some(v1::stream_changelog_response::Item::Frame(bytes)) = message.item else {
                break;
            };
            let arrived = Instant::now();
            let frame = ChangelogFrameV3::decode(&bytes).unwrap();
            let mut served = recorded.lock().unwrap();
            for receipt in frame.receipts() {
                served.push((
                    arrived,
                    receipt.binding().sequence.get(),
                    receipt.attribution(),
                ));
            }
        }
    });
    (served, reader)
}

/// Samples the follower's applied frontier until `stop` is set and returns
/// each time it advanced.
async fn record_applies(
    fixture: &support::Fixture,
    admin: &riffdb_client_rust::CallMetadata,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Vec<(Instant, u64)>> {
    let admin = admin.clone();
    let mut follower = fixture.client("follower").await;
    tokio::spawn(async move {
        let mut applies = Vec::new();
        let mut last = None;
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let applied = follower
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &admin,
                )
                .await
                .unwrap()
                .last_commit_sequence;
            if applied != last {
                last = applied;
                if let Some(applied) = applied {
                    applies.push((Instant::now(), applied));
                }
            }
            // The sampling period of the apply-gap measurement; it
            // synchronizes nothing.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        applies
    })
}

/// Samples the primary's in-memory acknowledged point for `hold`, which the
/// daemon's test-only probe writes to `path` on every change, until `stop`
/// is set, and returns each time it advanced.
fn record_acknowledged_points(
    path: std::path::PathBuf,
    hold: String,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Vec<(Instant, u64)>> {
    tokio::spawn(async move {
        let mut points = Vec::new();
        let mut last = None;
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let point = std::fs::read_to_string(&path)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| line.split_once('\t'))
                .find(|(id, _)| *id == hold)
                .and_then(|(_, sequence)| sequence.trim().parse::<u64>().ok());
            if point.is_some() && point > last {
                last = point;
                points.push((Instant::now(), point.unwrap_or_default()));
            }
            // The sampling period of the acknowledgement-lag measurement; it
            // synchronizes nothing.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        points
    })
}

/// ADR-0416's quorum check, with reclamation active: a production-durability
/// primary under `commit_acknowledgement = "quorum"` with one attached
/// follower and an online retention target of a few sequences, so the source
/// reclaims history below the follower's hold throughout. Under the standard
/// profile the hold persists only through a transaction that already
/// materializes the journal (`ADR-0413` Amendment 2), here the compact
/// extent profile's background checkpoint, so retention follows it once the
/// first one ran. Under continuous application writes, for a minute and until
/// the source reclaimed history ten times, every result is released, none
/// `OutcomeUnknown`; no acknowledgement takes a source-control turn, so none
/// yields `ChangedQualification` or rests for pacing; every receipt the
/// follower makes durable is counted in the primary's in-memory
/// acknowledged point within a second (Amendment 1 decision 1), and appends
/// no hold receipt; and the follower's applied frontier never pauses for
/// more than a second while writes flow.
// req: REP-006, REP-003, REP-004
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_releases_every_write_while_the_source_reclaims_history() {
    use riffdb_storage_api::ChangelogAttributionV3 as Attribution;
    use riffdb_ticketdesk::*;
    /// The least workload; it continues until the source reclaimed history
    /// [`RECLAMATIONS`] times while it ran, within [`MAXIMUM_WORKLOAD`].
    const WORKLOAD: Duration = Duration::from_secs(60);
    const RECLAMATIONS: usize = 10;
    /// About 1,000 writes reach the compact profile's first background
    /// checkpoint, the first transaction that carries the follower's hold
    /// advance; this bounds the workload on a slow host.
    const MAXIMUM_WORKLOAD: Duration = Duration::from_secs(300);
    const BOUND: Duration = Duration::from_secs(1);
    const QUORUM_TIMEOUT_MS: u64 = 5_000;

    let fixture = Fixture::new();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    // Production durability: the standard commit profile. The compact
    // journal extent profile rotates its checkpoint every 4 MiB, so the
    // background checkpoint, a transaction that already materializes the
    // journal, carries the follower's hold advance often enough for the
    // retention lane to reclaim behind it throughout the workload
    // (Amendment 2 decision 1).
    let path = fixture.config("primary");
    let mut document = std::fs::read_to_string(&path).unwrap().replacen(
        "[server]\n",
        "[server]\nredb_commit_profile = \"standard\"\n",
        1,
    );
    document.push_str("\n[maintenance.limits]\nextent_profile = \"compact\"\n");
    std::fs::write(path, document).unwrap();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    register_hold(&mut client, &admin, lineage, VOTER, 4096).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 41).await,
        )
        .unwrap(),
    );
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&VOTER),
    );
    drop(client);
    stop(&mut primary);
    append_replication(
        &fixture,
        "primary",
        &format!(
            "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = {QUORUM_TIMEOUT_MS}\n"
        ),
    );
    // Retain only a few sequences below the application head: the online
    // lane reclaims history up to the follower's hold, step after step.
    let config = fixture.config("primary");
    let mut document = std::fs::read_to_string(&config).unwrap();
    document
        .push_str("\n[maintenance.retention]\nretained_sequences = 8\nsequences_per_epoch = 8\n");
    std::fs::write(&config, document).unwrap();
    let history = primary_history(&fixture);
    let yields = fixture.root().join("qualification-yields.tsv");
    let rests = fixture.root().join("ack-paced-rests.txt");
    let points = fixture.root().join("acknowledged-points.tsv");
    let mut primary = fixture.start_with_env(
        "primary",
        None,
        &[
            ("RIFFDB_TEST_QUALIFICATION_YIELDS", yields.to_str().unwrap()),
            ("RIFFDB_TEST_ACK_PACED_RESTS", rests.to_str().unwrap()),
            ("RIFFDB_TEST_ACKNOWLEDGED_POINTS", points.to_str().unwrap()),
        ],
    );
    let (served, reader) = record_tail(&fixture, &replication, history).await;
    let mut follower = fixture.start("follower", Some("follower"));
    // Warm-up: the follower attaches and its first acknowledgements complete
    // the source's initial, paced, validation.
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    // The fixture daemon records each counted point, so this daemon carries
    // the test-only evidence. Its yield and paced-rest counters are written
    // at an acknowledgement's source-control turn, which under the standard
    // profile no acknowledgement takes (Amendment 2): both stay absent, and
    // so no acknowledgement validation can be revoked or paced.
    assert!(
        points.is_file(),
        "the daemon recorded no acknowledged point"
    );
    assert!(
        !yields.is_file() && !rests.is_file(),
        "an acknowledgement took a source-control turn under the standard profile"
    );

    let stop_sampling = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = record_applies(&fixture, &admin, std::sync::Arc::clone(&stop_sampling)).await;
    let acknowledged = record_acknowledged_points(
        points.clone(),
        hex(&VOTER),
        std::sync::Arc::clone(&stop_sampling),
    );
    let mut writer = TicketDeskClient::new(
        fixture.application_client().await,
        application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let workload = Instant::now();
    let mut released = 0_u32;
    let mut slowest = Duration::ZERO;
    let reclaimed_during_workload = || {
        served
            .lock()
            .unwrap()
            .iter()
            .filter(|(arrived, _, attribution)| {
                *arrived >= workload
                    && matches!(
                        attribution,
                        Attribution::RetentionPrune | Attribution::HistoryReclamation
                    )
            })
            .count()
    };
    while workload.elapsed() < WORKLOAD
        || (reclaimed_during_workload() < RECLAMATIONS && workload.elapsed() < MAXIMUM_WORKLOAD)
    {
        let mut organization = [0x6a; 16];
        organization[12..].copy_from_slice(&released.to_be_bytes());
        let began = Instant::now();
        let result = writer
            .create_organization(CreateOrganizationInput {
                name: "reclaimed quorum".into(),
                organization_id: riffdb_app_baseline_core::format_uuid(organization),
                idempotency_key: format!("reclaimed-quorum-{released}"),
            })
            .await;
        let elapsed = began.elapsed();
        match result {
            Ok(result) => assert!(
                matches!(result.outcome, CreateOrganizationOutcome::Created { .. }),
                "write {released} was not created"
            ),
            Err(error) => panic!("write {released} was not released after {elapsed:?}: {error:?}"),
        }
        slowest = slowest.max(elapsed);
        released += 1;
    }
    let ended = Instant::now();
    // Lets the last write's acknowledgement be served to the tail reader.
    tokio::time::sleep(2 * BOUND).await;
    stop_sampling.store(true, std::sync::atomic::Ordering::SeqCst);
    let applies = sampler.await.unwrap();
    let acknowledged = acknowledged.await.unwrap();
    assert!(!reader.is_finished(), "the tail stream ended");
    reader.abort();
    let turns_taken = yields.is_file() || rests.is_file();
    stop(&mut follower);
    stop(&mut primary);

    let served = served.lock().unwrap().clone();
    let measured: Vec<_> = served
        .iter()
        .filter(|(arrived, _, _)| *arrived >= workload && *arrived <= ended)
        .collect();
    let reclamations = measured
        .iter()
        .filter(|(_, _, attribution)| {
            matches!(
                attribution,
                Attribution::RetentionPrune | Attribution::HistoryReclamation
            )
        })
        .count();
    // The retention lag Amendment 2 leaves: no reclamation passes the
    // follower's hold until a transaction carries its advance.
    let first_reclamation = measured
        .iter()
        .find(|(_, _, attribution)| {
            matches!(
                attribution,
                Attribution::RetentionPrune | Attribution::HistoryReclamation
            )
        })
        .map(|(arrived, sequence, _)| (arrived.saturating_duration_since(workload), *sequence));
    // Each served receipt's acknowledgement: the first time the primary's
    // in-memory acknowledged point for the follower's hold reached it
    // (`ADR-0413` Amendment 1 decision 1). Under the standard profile no
    // acknowledgement appends a hold receipt (Amendment 2 decision 3).
    let hold_receipts = measured
        .iter()
        .filter(|(_, _, attribution)| *attribution == Attribution::ReplicationSourceHold)
        .count();
    let lags: Vec<_> = measured
        .iter()
        .map(|(arrived, sequence, _)| {
            acknowledged
                .iter()
                .find(|(_, point)| point >= sequence)
                .map(|(counted, _)| counted.saturating_duration_since(*arrived))
        })
        .collect();
    let late = lags
        .iter()
        .filter(|lag| lag.is_none_or(|lag| lag > BOUND))
        .count();
    let slowest_acknowledgement = lags.iter().copied().max().flatten();
    let applied: Vec<_> = applies
        .iter()
        .filter(|(at, _)| *at >= workload && *at <= ended)
        .collect();
    let apply_gap = applied
        .windows(2)
        .map(|pair| pair[1].0.saturating_duration_since(pair[0].0))
        .max()
        .unwrap_or(WORKLOAD);
    let minimum_resume = primary_history(&fixture).minimum_resume().sequence().get();
    eprintln!(
        "{released} quorum writes over {:?}: slowest release {slowest:?}; \
         {reclamations} reclamation receipts served, the first (time, sequence) \
         {first_reclamation:?}, minimum_resume {} -> {minimum_resume}; \
         acknowledgement turns taken {turns_taken}; {} receipts, {late} acknowledged late, \
         slowest {slowest_acknowledgement:?}, {} in-memory point changes, {hold_receipts} \
         hold receipts; {} follower applies, largest apply gap {apply_gap:?}",
        ended.saturating_duration_since(workload),
        history.minimum_resume().sequence().get(),
        lags.len(),
        acknowledged.len(),
        applied.len(),
    );
    assert!(released >= 50, "only {released} writes were released");
    assert!(
        reclamations >= RECLAMATIONS,
        "the source reclaimed history only {reclamations} times during the workload"
    );
    assert!(
        minimum_resume > history.tail().sequence().get(),
        "reclamation never passed the workload's start"
    );
    assert!(
        !turns_taken,
        "an acknowledgement took a source-control turn under the standard profile"
    );
    assert_eq!(
        late, 0,
        "{late} receipts were not acknowledged within {BOUND:?}; slowest {slowest_acknowledgement:?}"
    );
    assert_eq!(
        hold_receipts, 0,
        "an acknowledgement appended a hold receipt under the standard profile"
    );
    assert!(
        apply_gap <= BOUND,
        "the follower applied nothing for {apply_gap:?} while writes flowed"
    );
}
