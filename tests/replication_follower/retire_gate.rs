//! Follower retirement admission over real daemons (`D-09`): the primary lease
//! is always enforced, the acknowledgement quorum is waited for unless the
//! target voter is positively dead, and a primary without a lease tracker
//! always waits.
// req: REP-003, REP-005, REP-006
use super::support::*;
use riffdb_client_rust::{CallMetadata, RiffDbClient, v1};
use riffdb_errors::PublicErrorKind;
use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    ChangelogLineageV3, ReplicationAdministrationActionV1, StorageScanLimit,
    StoredAdministrationAuditRecordV1,
};
use std::time::{Duration, Instant};

const VOTER_A: [u8; 16] = [0x71; 16];
/// The hold the fixture's one follower daemon attaches with.
const VOTER_B: [u8; 16] = [0x01; 16];
const QUORUM_ACK_TIMEOUT_MS: u64 = 500;

fn fresh_request_id() -> Vec<u8> {
    riffdb_client_rust::generate_request_id()
        .unwrap()
        .into_bytes()
        .to_vec()
}

fn hex(hold: [u8; 16]) -> String {
    hold.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn target(lineage: ChangelogLineageV3, hold: [u8; 16]) -> v1::ReplicationFollowerTarget {
    v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: hold.to_vec(),
    }
}

async fn register(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: ChangelogLineageV3,
    hold: [u8; 16],
) -> u64 {
    let Some(v1::register_follower_response::Result::Receipt(receipt)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(target(lineage, hold)),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registration receipt")
    };
    receipt.registration_generation
}

/// One retirement submission under a fresh request ID, as a retry is.
async fn retire(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: ChangelogLineageV3,
    hold: [u8; 16],
    generation: u64,
) -> Result<v1::FollowerAdministrationReceipt, Option<PublicErrorKind>> {
    match client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(target(lineage, hold)),
                registration_generation: generation,
            },
            admin,
        )
        .await
    {
        Ok(response) => {
            let Some(v1::retire_follower_response::Result::Receipt(receipt)) = response.result
            else {
                panic!("retirement must return its receipt, not a refusal")
            };
            Ok(receipt)
        }
        Err(error) => Err(error.public_error().map(|public| public.kind())),
    }
}

fn append_replication(fixture: &Fixture, section: &str) {
    append_replication_to(fixture, "primary", section);
}

fn append_replication_to(fixture: &Fixture, name: &str, section: &str) {
    let config = fixture.config(name);
    let mut document = std::fs::read_to_string(&config).unwrap();
    document.push_str("\n[server.replication]\n");
    document.push_str(section);
    std::fs::write(config, document).unwrap();
}

/// Retirement transitions durably recorded by the stopped primary.
///
/// Every service invocation is audited, a refused or held one included, and
/// the tests retry until the cluster is ready, so the audit grows with however
/// long that takes. Read all of it, page by page.
fn committed_retirements(fixture: &Fixture) -> usize {
    let ports = open_primary(&fixture.database("primary"));
    let mut after = None;
    let mut retirements = 0;
    loop {
        let (records, next_after) = match ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                after,
                StorageScanLimit::new(128).unwrap(),
            ))
            .unwrap()
        {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        retirements += records
            .into_iter()
            .filter(|record| {
                matches!(
                    &record.clone().into_parts().0,
                    StoredAdministrationAuditRecordV1::Replication(value)
                        if value.action() == ReplicationAdministrationActionV1::RetireFollower
                )
            })
            .count();
        match next_after {
            Some(next) => {
                assert!(after < Some(next), "the audit scan must advance");
                after = Some(next);
            }
            None => return retirements,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_is_refused_and_commits_nothing_without_a_valid_primary_lease() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    // B registers after A, so A trails the changelog tail the way a healthy
    // follower does under write load.
    let generation_a = register(&mut client, &admin, lineage, VOTER_A).await;
    let generation_b = register(&mut client, &admin, lineage, VOTER_B).await;
    drop(client);
    stop(&mut primary);

    // Neither voter ever connects: the lease is never established.
    append_replication(
        &fixture,
        &format!(
            "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 2\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\nauto_failover = true\nlease_duration_ms = 30000\nelection_timeout_ms = 60000\nvoters = [\"{}\", \"{}\"]\n",
            hex(VOTER_A),
            hex(VOTER_B)
        ),
    );
    primary = fixture.start("primary", None);
    client = fixture.client("primary").await;
    for (hold, generation) in [(VOTER_A, generation_a), (VOTER_B, generation_b)] {
        assert_eq!(
            retire(&mut client, &admin, lineage, hold, generation).await,
            Err(Some(PublicErrorKind::StorageUnavailable)),
            "a primary without a lease must refuse the retirement outright"
        );
    }
    drop(client);
    stop(&mut primary);
    assert_eq!(
        committed_retirements(&fixture),
        0,
        "a refused retirement must not commit locally"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_without_automatic_failover_commits_then_waits_for_the_quorum() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let generation = register(&mut client, &admin, lineage, VOTER_A).await;
    // A later administrative write leaves the registered follower behind the
    // tail with no other follower at it.
    let _ = create_replication_capability(&mut client, &admin).await;
    drop(client);
    stop(&mut primary);

    // No lease tracker: the primary has no acknowledgement recency signal, so
    // it can never conclude that the absent follower is dead.
    append_replication(
        &fixture,
        &format!(
            "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\n"
        ),
    );
    primary = fixture.start("primary", None);
    client = fixture.client("primary").await;
    for attempt in ["first submission", "exact retry"] {
        let began = Instant::now();
        assert_eq!(
            retire(&mut client, &admin, lineage, VOTER_A, generation).await,
            Err(Some(PublicErrorKind::OutcomeUnknown)),
            "{attempt}: the retirement must be held for the unreachable quorum"
        );
        assert!(
            began.elapsed() >= Duration::from_millis(QUORUM_ACK_TIMEOUT_MS),
            "{attempt}: the outcome is unknown only after the quorum wait ran out"
        );
    }
    drop(client);
    stop(&mut primary);
    assert_eq!(
        committed_retirements(&fixture),
        1,
        "the retirement commits locally once and is not rolled back or repeated"
    );
}

/// A primary with voters A (registered, never started) and B (the fixture's
/// follower daemon, attached and acknowledging). Returns the instant before
/// the leased primary was spawned, which precedes its lease tracker.
async fn leased_primary_with_one_live_voter(
    fixture: &Fixture,
    required_followers: u32,
    lease_ms: u64,
    election_ms: u64,
) -> (
    riffdb_testkit_server::process::ChildProcessController,
    riffdb_testkit_server::process::ChildProcessController,
    ChangelogLineageV3,
    CallMetadata,
    [u64; 2],
    Instant,
) {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    let generation_a = register(&mut client, &admin, lineage, VOTER_A).await;
    let generation_b = register(&mut client, &admin, lineage, VOTER_B).await;
    fixture.configure_follower(lineage, &replication);
    drop(client);
    stop(&mut primary);
    append_replication(
        fixture,
        &format!(
            "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = {required_followers}\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\nauto_failover = true\nlease_duration_ms = {lease_ms}\nelection_timeout_ms = {election_ms}\nvoters = [\"{}\", \"{}\"]\n",
            hex(VOTER_A),
            hex(VOTER_B)
        ),
    );
    // The follower renews its acknowledgement within the same lease period.
    append_replication_to(
        fixture,
        "follower",
        &format!(
            "auto_failover = true\nlease_duration_ms = {lease_ms}\nelection_timeout_ms = {election_ms}\nvoters = [\"{}\", \"{}\"]\n",
            hex(VOTER_A),
            hex(VOTER_B)
        ),
    );
    let spawned = Instant::now();
    let primary = fixture.start("primary", None);
    let follower = fixture.start("follower", Some("follower"));
    (
        primary,
        follower,
        lineage,
        admin,
        [generation_a, generation_b],
        spawned,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_voter_is_retired_without_waiting_for_a_quorum_it_makes_unreachable() {
    const LEASE_MS: u64 = 2_000;
    let fixture = Fixture::new();
    // Two followers must acknowledge, and A never will.
    let (mut primary, mut follower, lineage, admin, [generation_a, generation_b], spawned) =
        leased_primary_with_one_live_voter(&fixture, 2, LEASE_MS, 3_000).await;
    let mut client = fixture.client("primary").await;

    // Until A has been silent for three lease periods the retirement is
    // refused (no lease yet) or held for the quorum; it is never rolled back,
    // and the retry completes once A is positively dead.
    let deadline = Instant::now() + Duration::from_secs(120);
    let retired = loop {
        match retire(&mut client, &admin, lineage, VOTER_A, generation_a).await {
            Ok(receipt) => break receipt,
            Err(kind) => assert!(
                matches!(
                    kind,
                    Some(PublicErrorKind::OutcomeUnknown | PublicErrorKind::StorageUnavailable)
                ),
                "unexpected retirement failure: {kind:?} evidence={:?}",
                closed_failure_evidence(&primary)
            ),
        }
        assert!(
            Instant::now() < deadline,
            "the dead voter's retirement never completed"
        );
    };
    assert!(
        spawned.elapsed() >= Duration::from_millis(3 * LEASE_MS),
        "silence shorter than three lease periods is not evidence of death"
    );
    assert_eq!(retired.registration_generation, generation_a);

    // The live voter on the same cluster is never exempt.
    assert_eq!(
        retire(&mut client, &admin, lineage, VOTER_B, generation_b).await,
        Err(Some(PublicErrorKind::OutcomeUnknown)),
        "a voter that still acknowledges must be held for the quorum"
    );
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recently_acknowledging_voter_behind_the_tail_is_held_for_the_quorum() {
    let fixture = Fixture::new();
    // One acknowledgement suffices, and the lease outlives this test, so the
    // primary stays leased after its only live voter stops reading.
    let (mut primary, mut follower, lineage, admin, [_, generation_b], _) =
        leased_primary_with_one_live_voter(&fixture, 1, 10_000, 15_000).await;
    let mut client = fixture.client("primary").await;

    // A retirement naming a stale generation changes nothing, but it is admitted
    // only under a valid lease and answered only once the quorum has
    // acknowledged the tail: its refusal proves B attached and acknowledged.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let probe = client
            .retire_follower(
                v1::RetireFollowerRequest {
                    request_id: fresh_request_id(),
                    target: Some(target(lineage, VOTER_B)),
                    registration_generation: generation_b + 1_000,
                },
                &admin,
            )
            .await;
        match probe {
            Ok(response) => {
                assert_eq!(
                    response.result,
                    Some(v1::retire_follower_response::Result::Refusal(
                        v1::FollowerAdministrationRefusal::RegistrationMissingOrStale as i32
                    ))
                );
                break;
            }
            Err(error) => assert!(
                matches!(
                    error.public_error().map(|public| public.kind()),
                    Some(PublicErrorKind::OutcomeUnknown | PublicErrorKind::StorageUnavailable)
                ),
                "unexpected probe failure: {error:?}"
            ),
        }
        assert!(Instant::now() < deadline, "the follower never acknowledged");
    }

    // B stops reading. It acknowledged moments ago, so it is not dead by the
    // three-lease measure; a further administrative write commits locally and
    // leaves it behind the tail, as write load leaves a healthy follower.
    stop(&mut follower);
    let behind = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(target(lineage, [0x73; 16])),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .expect_err("no follower can acknowledge this registration");
    assert_eq!(
        behind.public_error().map(|public| public.kind()),
        Some(PublicErrorKind::OutcomeUnknown)
    );
    for attempt in ["first submission", "exact retry"] {
        assert_eq!(
            retire(&mut client, &admin, lineage, VOTER_B, generation_b).await,
            Err(Some(PublicErrorKind::OutcomeUnknown)),
            "{attempt}: trailing the tail is not evidence of death"
        );
    }
    drop(client);
    stop(&mut primary);
    assert_eq!(committed_retirements(&fixture), 1);
}
