//! Follower retirement admission over real daemons (`D-09`): a retirement
//! commits once and is then held for the acknowledgement quorum, and
//! operational health counts every degraded registration when no control
//! plane names the voters. The dead-voter skip went with the hand-built
//! election (ADR-0387 decisions 8 and 14); the voter population is now the
//! control plane's applied voters, proven in `replication_control_plane.rs`.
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
const VOTER_B: [u8; 16] = [0x01; 16];
const QUORUM_ACK_TIMEOUT_MS: u64 = 500;

fn fresh_request_id() -> Vec<u8> {
    riffdb_client_rust::generate_request_id()
        .unwrap()
        .into_bytes()
        .to_vec()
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
    register_with_budget(client, admin, lineage, hold, 4096).await
}

async fn register_with_budget(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: ChangelogLineageV3,
    hold: [u8; 16],
    hold_budget_sequences: u64,
) -> u64 {
    let Some(v1::register_follower_response::Result::Receipt(receipt)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(target(lineage, hold)),
                hold_budget_sequences,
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

    // Without a control plane the primary has no acknowledgement recency
    // signal, so it can never conclude that the absent follower is dead.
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

/// A registration that never connects.
const LAGGING: [u8; 16] = [0x74; 16];

/// The primary's replication health component, read with the operator
/// credential, and the registered-follower count the Statistics RPC reports.
async fn replication_health_and_statistics(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> (v1::HealthComponent, Option<u32>) {
    let health = client
        .health(
            v1::HealthRequest {
                request_id: Some(fresh_request_id()),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
        panic!("authenticated primary health")
    };
    let component = health
        .components
        .into_iter()
        .find(|component| component.component == v1::HealthComponentKind::Replication as i32)
        .expect("one replication component");
    let statistics = client
        .stats(
            v1::StatsRequest {
                request_id: fresh_request_id(),
            },
            admin,
        )
        .await
        .unwrap()
        .replication
        .expect("primary replication statistics");
    (component, statistics.registered_followers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_health_counts_every_degraded_registration() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    // The lagging registration may trail the application head by one sequence; the
    // workload's application commits exhaust that budget.
    register_with_budget(&mut client, &admin, lineage, LAGGING, 1).await;
    super::workload::deploy(&mut client, &admin).await;
    super::workload::run(&fixture, &mut client, &admin).await;
    register(&mut client, &admin, lineage, VOTER_B).await;

    // Every registration is counted, so the degraded one degrades
    // replication health.
    let (component, registered) = replication_health_and_statistics(&mut client, &admin).await;
    assert_eq!(registered, Some(2));
    assert_eq!(
        component.status,
        v1::HealthComponentStatus::Degraded as i32,
        "every registration counts: {component:?}"
    );
    assert_eq!(
        component
            .replication
            .and_then(|counters| counters.registered_followers),
        Some(2)
    );
    drop(client);
    stop(&mut primary);
}
