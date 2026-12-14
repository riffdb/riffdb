//! A bootstrap receiver judges the sender, not the artifact (ADR-0410
//! Amendment 6): every bootstrap stream states the sender's current lineage
//! with its manifest, under replication protocol revision 3, and a peer of
//! another revision is refused as an unsupported format by both sides
//! (REP-010). The relay rewrites what the follower reads from a real
//! primary; the primary's bytes are unchanged.
use super::proxy::{Proxy, Rewrite};
use super::source_refusal_stall::{
    assert_ready, assert_redacted, records, spawn_logged, wait_for_health, wait_for_record,
};
use super::support::*;
use riffdb_client_rust::v1;
use riffdb_testkit_server::process::ChildProcessController;

/// A primary with a registered follower hold `[1; 16]`, and a relay to it the
/// follower is configured through.
async fn primary_and_relay(
    fixture: &Fixture,
) -> (
    ChildProcessController,
    Proxy,
    String,
    riffdb_storage_api::ChangelogLineageV3,
) {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let Some(v1::register_follower_response::Result::Receipt(_)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(0x90),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: lineage.history_incarnation(),
                    leadership_epoch: lineage.leadership_epoch().get(),
                    hold_id: vec![1; 16],
                }),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower")
    };
    let relay = Proxy::start(fixture.channel("primary").await).await;
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    (primary, relay, replication, lineage)
}

/// A source at leadership epoch 2: the follower of a seeded primary,
/// promoted after the primary is fenced, so its lineage is the next
/// incarnation at the next epoch. The node `third` is configured through a
/// relay to it under hold `[2; 16]`. Returns the promoted node, the relay
/// and the processes to stop.
async fn promoted_and_relay(fixture: &Fixture) -> (Vec<ChildProcessController>, Proxy) {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    let fence_token = super::primary_fence::create_fence_capability(&mut client, &admin).await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(0x60),
                target: Some(target.clone()),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower")
    };
    fixture.configure_follower(lineage, &replication);
    let standby = fixture.start("follower", Some("follower"));
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(0x61),
                operation_id: request_id(0x62),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &riffdb_client_rust::CallMetadata::authenticated(
                riffdb_client_rust::BearerCredential::new(&fence_token).unwrap(),
            ),
        )
        .await
        .unwrap();
    assert!(matches!(
        fence.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    let receipt = fixture
        .client("follower")
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(0x63),
                operation_id: request_id(0x64),
                fence_operation_id: request_id(0x62),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("the standby is promoted")
        .receipt
        .unwrap();
    assert_eq!(receipt.leadership_epoch, 2, "a source at epoch 2");
    let promoted = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        receipt.history_incarnation,
        riffdb_storage_api::LeadershipEpochV1::new(receipt.leadership_epoch).unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    let relay = Proxy::start(fixture.channel("follower").await).await;
    fixture.configure_source_with_hold(
        "third",
        promoted,
        &replication,
        relay.endpoint(),
        "02020202020202020202020202020202",
    );
    (vec![standby, primary], relay)
}

/// Starts the follower under `rewrite` and asserts its start ends with the
/// typed `refusal`, having written no store and no transfer stage or page.
fn assert_refused(fixture: &Fixture, relay: &Proxy, rewrite: Rewrite, refusal: &str) {
    assert_refused_as(fixture, "follower", relay, rewrite, refusal);
}

/// As [`assert_refused`], for node `name`.
fn assert_refused_as(
    fixture: &Fixture,
    name: &str,
    relay: &Proxy,
    rewrite: Rewrite,
    refusal: &str,
) {
    relay.rewrite(Some(rewrite));
    let follower = spawn_logged(fixture, name, Some("follower"));
    let line = follower
        .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
        .unwrap();
    assert_eq!(
        line,
        format!("riffdbd-test-failure-v1\tkind=replication_source refusal={refusal}"),
        "{rewrite:?}"
    );
    drop(follower);
    let database = fixture.database(name);
    assert!(!database.exists(), "{rewrite:?}: no store was published");
    let mut root = database.into_os_string();
    root.push(".riffreceiver");
    if std::path::Path::new(&root).exists() {
        let repository =
            riffdb_storage_redb::RedbBootstrapReceiverRepository::open(std::path::Path::new(&root))
                .unwrap();
        assert!(
            repository.recover_transfer().unwrap().is_none(),
            "{rewrite:?}: no stage or page was written"
        );
    }
}

/// ADR-0410 Amendment 6 decisions 2, 3 and 10: the relay rewrites a real
/// primary's stated lineage to an epoch below the manifest's, to another
/// incarnation, and to absent. The follower refuses the first two as
/// `CORRUPT_HISTORY` (step 6) and the third as `UNSUPPORTED_FORMAT`
/// (decision 2), writing no stage or page. With the statement unchanged the
/// bootstrap completes and the follower serves.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sender_statement_the_artifact_does_not_continue_into_is_refused() {
    let fixture = Fixture::with_peers(&["third"]);
    let (processes, relay) = promoted_and_relay(&fixture).await;
    for (rewrite, refusal) in [
        (Rewrite::SenderEpochBelowManifest, "CorruptHistory"),
        (Rewrite::SenderIncarnation, "CorruptHistory"),
        (Rewrite::SenderAbsent, "UnsupportedFormat"),
    ] {
        assert_refused_as(&fixture, "third", &relay, rewrite, refusal);
    }
    relay.rewrite(None);
    let mut third = fixture.start("third", Some("follower"));
    assert!(fixture.database("third").exists());
    stop(&mut third);
    for mut process in processes {
        stop(&mut process);
    }
}

/// REP-010, CQA-016, ADR-0380 decision 19 and ADR-0410 Amendment 6 decision 2,
/// in both directions. A follower reading responses of another revision
/// (`0`, `1`, `2`, `4`) refuses them as `UNSUPPORTED_FORMAT`, writes nothing,
/// and logs one terminal `RDB-LOG-0309` finding with `retry=false`; it does
/// not merely read nothing from them. A source refuses an open of another
/// revision (`0`, `1`, `2`, `4`) as `UNSUPPORTED_FORMAT`, on every stream
/// phase, before any lineage read.
// req: CQA-016, REP-003, REP-010
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_of_another_replication_protocol_revision_is_refused_in_both_directions() {
    let fixture = Fixture::new();
    let (mut primary, relay, replication, lineage) = primary_and_relay(&fixture).await;
    // The receiver: responses of another revision (including 0, the omitted
    // field of a pre-ADR-0380 binary, 1, 2, and a newer 4).
    let mut expected_records = 0_usize;
    for revision in [0, 1, 2, 4] {
        assert_refused(
            &fixture,
            &relay,
            Rewrite::Revision(revision),
            "UnsupportedFormat",
        );
        expected_records += 1;
        let found = records(&fixture, "follower", "RDB-LOG-0309");
        assert_eq!(
            found.len(),
            expected_records,
            "revision {revision}: bootstrapping follower must emit one terminal RDB-LOG-0309 finding"
        );
        let (line, refused) = found.last().expect("latest refusal record");
        assert_eq!(refused["severity"], "WARN");
        assert_eq!(refused["component"], "replication");
        assert_eq!(refused["attributes"]["reason"], "unsupported_format");
        assert_eq!(refused["attributes"]["retry"], false);
        assert_eq!(
            refused["attributes"]["fix"],
            "run_the_same_release_on_the_follower_and_its_source"
        );
        assert_redacted(line, &fixture, &replication);
    }
    assert!(
        records(&fixture, "follower", "RDB-LOG-0310").is_empty(),
        "no recovery record after terminal protocol mismatch"
    );
    // The source: an open of another revision, on each stream phase.
    let mut next_request = 0x91_u8;
    let fence_target = riffdb_types::ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        riffdb_types::ReplicationSourceHoldIdV1::new([1; 16]).unwrap(),
    )
    .unwrap();
    let fence_request = riffdb_service::PrimaryFenceRequestV1::new(
        riffdb_types::RequestId::from_bytes(request_id(0x88).as_slice().try_into().unwrap())
            .unwrap(),
        riffdb_types::ReplicationFenceOperationId::from_bytes(
            request_id(0x89).as_slice().try_into().unwrap(),
        )
        .unwrap(),
        fence_target,
        riffdb_storage_api::ChangelogTransactionSequence::new(1).unwrap(),
    );
    let phases = [
        (
            "bootstrap",
            riffdb_service::ReplicationPhase::Bootstrap {
                hold_id: [1; 16],
                resume_manifest: Vec::new(),
                after_page: 0,
            },
        ),
        ("tail", riffdb_service::ReplicationPhase::Tail),
        (
            "follower",
            riffdb_service::ReplicationPhase::Follower { hold_id: [1; 16] },
        ),
        (
            "fence_evidence",
            riffdb_service::ReplicationPhase::FenceEvidence {
                request: fence_request,
            },
        ),
    ];
    for (phase_name, phase) in phases {
        for revision in [0, 1, 2, 4] {
            let tail = !matches!(phase, riffdb_service::ReplicationPhase::Bootstrap { .. });
            let request = riffdb_service::ReplicationRequest {
                database_id: lineage.database_id(),
                history_incarnation: lineage.history_incarnation(),
                leadership_epoch: lineage.leadership_epoch().get(),
                phase: phase.clone(),
                after_sequence: u64::from(tail),
                after_hash: [0; 32],
                after_frontier: riffdb_types::DualFrontier::INITIAL,
                readable_format: riffdb_storage_api::ChangelogFrameV3::IDENTITY.into(),
                catalog_digest: riffdb_storage_redb::replication_catalog_digest(),
                maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
                maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
                cutover_reports: Default::default(),
                replication_protocol: revision,
            };
            let client =
                riffdb_api_grpc::ReplicationWireClient::new(fixture.channel("primary").await);
            let mut authorization: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
                format!("Bearer {replication}").parse().unwrap();
            authorization.set_sensitive(true);
            next_request += 1;
            let request_id = riffdb_types::RequestId::from_bytes(
                request_id(next_request).as_slice().try_into().unwrap(),
            )
            .unwrap();
            let answer = match client
                .open(
                    request,
                    request_id,
                    authorization,
                    &riffdb_types::DatabaseAlias::default_alias(),
                )
                .await
            {
                Ok(mut stream) => stream.next_item().await.map(|_| ()),
                Err(failure) => Err(failure),
            };
            assert_eq!(
                answer,
                Err(riffdb_service::ReplicationFailure::Source(
                    riffdb_service::ReplicationStreamErrorV3::UnsupportedFormat
                )),
                "phase {phase_name} revision {revision}"
            );
        }
    }
    relay.rewrite(None);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    stop(&mut primary);
}

/// CQA-016 and ADR-0380 decision 19: an already-bootstrapped healthy follower
/// receiving a first response without the binary's replication protocol
/// revision (`0`, the pre-ADR-0380 omitted field) fuses immediately without
/// retrying or stalling, logs one redacted terminal `RDB-LOG-0309` finding
/// (`reason=unsupported_format`, `retry=false`), and stops serving healthy
/// status or application reads.
// req: CQA-016, REP-003, REP-010
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_follower_fuses_with_a_typed_finding_on_a_wrong_protocol_revision_response() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    let Some(v1::register_follower_response::Result::Receipt(_)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(0xa0),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: lineage.history_incarnation(),
                    leadership_epoch: lineage.leadership_epoch().get(),
                    hold_id: vec![1; 16],
                }),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower")
    };
    let relay = Proxy::start(fixture.channel("primary").await).await;
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut follower = spawn_logged(&fixture, "follower", Some("follower"));
    assert_ready(&follower);
    wait_for_health(&fixture, &admin, v1::HealthComponentStatus::Healthy).await;
    assert!(records(&fixture, "follower", "RDB-LOG-0309").is_empty());

    // Rewrite every subsequent response from the primary to protocol revision 0
    // (as an un-upgraded pre-ADR-0380 source omitting field 9) and commit a new
    // transaction on the primary so the follower receives a frame immediately.
    relay.rewrite(Some(Rewrite::Revision(0)));
    super::workload::run(&fixture, &mut client, &admin).await;

    let (line, refused) =
        wait_for_record(&fixture, "follower", "RDB-LOG-0309", "unsupported_format").await;
    assert_eq!(refused["severity"], "WARN");
    assert_eq!(refused["component"], "replication");
    assert_eq!(refused["attributes"]["reason"], "unsupported_format");
    assert_eq!(refused["attributes"]["retry"], false);
    assert_eq!(
        refused["attributes"]["fix"],
        "run_the_same_release_on_the_follower_and_its_source"
    );
    assert_redacted(&line, &fixture, &replication);

    // The fused follower stops serving healthy status or reads while it stays up.
    let mut follower_client = fixture.client("follower").await;
    for seed in 0xe0..0xe6 {
        let health = follower_client
            .health(
                v1::HealthRequest {
                    request_id: Some(request_id(seed)),
                },
                &admin,
            )
            .await;
        assert_eq!(
            health
                .expect_err("a follower fused by a protocol mismatch serves no healthy status")
                .public_error()
                .map(|error| error.kind()),
            Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
        );
    }
    assert_eq!(
        records(&fixture, "follower", "RDB-LOG-0309").len(),
        1,
        "terminal protocol mismatch is logged once with no retry"
    );
    assert!(
        records(&fixture, "follower", "RDB-LOG-0310").is_empty(),
        "no recovery record after terminal protocol mismatch"
    );
    stop(&mut follower);
    stop(&mut primary);
    relay.shutdown().await;
}
