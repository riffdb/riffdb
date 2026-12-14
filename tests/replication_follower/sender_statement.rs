//! A bootstrap receiver judges the sender, not the artifact (ADR-0410
//! Amendment 6): every bootstrap stream states the sender's current lineage
//! with its manifest, under replication protocol revision 3, and a peer of
//! another revision is refused as an unsupported format by both sides
//! (REP-010). The relay rewrites what the follower reads from a real
//! primary; the primary's bytes are unchanged.
use super::proxy::{Proxy, Rewrite};
use super::source_refusal_stall::spawn_logged;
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

/// REP-010 and ADR-0410 Amendment 6 decision 2, in both directions. A
/// follower reading responses of revision 2 refuses them as
/// `UNSUPPORTED_FORMAT` and writes nothing; it does not merely read nothing
/// from them. A source refuses an open of revision 2 as
/// `UNSUPPORTED_FORMAT`, on every stream phase, before any lineage read.
// req: REP-010
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_of_another_replication_protocol_revision_is_refused_in_both_directions() {
    let fixture = Fixture::new();
    let (mut primary, relay, replication, lineage) = primary_and_relay(&fixture).await;
    // The receiver: responses of another revision.
    for revision in [2, 4] {
        assert_refused(
            &fixture,
            &relay,
            Rewrite::Revision(revision),
            "UnsupportedFormat",
        );
    }
    // The source: an open of another revision, on each stream phase.
    let mut next_request = 0x91_u8;
    let phases = [
        riffdb_service::ReplicationPhase::Bootstrap {
            hold_id: [1; 16],
            resume_manifest: Vec::new(),
            after_page: 0,
        },
        riffdb_service::ReplicationPhase::Tail,
        riffdb_service::ReplicationPhase::Follower { hold_id: [1; 16] },
    ];
    for phase in phases {
        for revision in [2, 4] {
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
                "revision {revision}"
            );
        }
    }
    relay.rewrite(None);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    stop(&mut primary);
}
