//! A follower whose replication source keeps refusing it says so: once a
//! refusal has lasted the stall period it writes `RDB-LOG-0309` (warning)
//! naming the typed refusal, its replication health is degraded while the
//! stall lasts, and when the source accepts it again it writes one
//! `RDB-LOG-0310` (information). The daemons run with a test stall period
//! (`RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS`, test fixtures only) so the
//! tests wait for the records, never for a fixed time.
// req: REP-003
use super::support::*;
use riffdb_client_rust::{CallMetadata, v1};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use serde_json::Value;
use std::time::Duration;

const STALL_MS: &str = "500";
const RECORD_TIMEOUT: Duration = Duration::from_secs(60);

/// Spawns node `name` with JSON operational logs under `<name>-logs` and
/// the test stall period, without waiting for readiness.
pub(super) fn spawn_logged(
    fixture: &Fixture,
    name: &str,
    mode: Option<&str>,
) -> ChildProcessController {
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
        .unwrap()
        .clear_environment()
        .arg("--config")
        .unwrap()
        .arg(fixture.config(name))
        .unwrap()
        .arg("--log-format")
        .unwrap()
        .arg("json")
        .unwrap()
        .arg("--log-directory")
        .unwrap()
        .arg(fixture.root().join(format!("{name}-logs")))
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap()
        .env("RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS", STALL_MS)
        .unwrap();
    if let Some(mode) = mode {
        spec = spec.arg("--mode").unwrap().arg(mode).unwrap();
    }
    ChildProcessController::spawn(&spec).unwrap()
}

pub(super) fn assert_ready(process: &ChildProcessController) {
    let readiness = process
        .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
        .unwrap();
    assert!(
        readiness.starts_with("riffdbd-ready-v1\t"),
        "daemon start refused: {readiness}"
    );
}

/// Node `name`'s operational records with `code`, in order.
pub(super) fn records(fixture: &Fixture, name: &str, code: &str) -> Vec<(String, Value)> {
    std::fs::read_to_string(fixture.root().join(format!("{name}-logs/riffdb.log")))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let record: Value = serde_json::from_str(line).ok()?;
            (record["event_code"] == code).then(|| (line.to_owned(), record))
        })
        .collect()
}

/// Waits until node `name` has written a `code` record whose reason is
/// `reason`, and returns it with its raw line.
pub(super) async fn wait_for_record(
    fixture: &Fixture,
    name: &str,
    code: &str,
    reason: &str,
) -> (String, Value) {
    let deadline = tokio::time::Instant::now() + RECORD_TIMEOUT;
    loop {
        if let Some(found) = records(fixture, name, code)
            .into_iter()
            .find(|(_, record)| record["attributes"]["reason"] == reason)
        {
            return found;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no {code} record with reason {reason}; {code} records: {:?}",
            records(fixture, name, code)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The record names the refusal and nothing that identifies the source or
/// carries the credential.
pub(super) fn assert_redacted(line: &str, fixture: &Fixture, secret: &str) {
    for forbidden in [
        secret,
        "127.0.0.1",
        "https://",
        &fixture.endpoint("primary"),
        &fixture.endpoint("follower"),
        fixture.root().to_str().unwrap(),
    ] {
        assert!(
            !line.contains(forbidden),
            "the refusal record leaked {forbidden:?}: {line}"
        );
    }
}

/// The follower's replication health component status.
async fn replication_health(fixture: &Fixture, metadata: &CallMetadata, seed: u8) -> i32 {
    let health = fixture
        .client("follower")
        .await
        .health(
            v1::HealthRequest {
                request_id: Some(request_id(seed)),
            },
            metadata,
        )
        .await
        .unwrap();
    let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
        panic!("authenticated health")
    };
    health
        .components
        .iter()
        .find(|component| component.component == v1::HealthComponentKind::Replication as i32)
        .expect("a follower reports its replication component")
        .status
}

/// Waits until the follower's replication health component reads `status`.
pub(super) async fn wait_for_health(
    fixture: &Fixture,
    metadata: &CallMetadata,
    status: v1::HealthComponentStatus,
) {
    let deadline = tokio::time::Instant::now() + RECORD_TIMEOUT;
    let mut seed = 0xb0;
    loop {
        let observed = replication_health(fixture, metadata, seed).await;
        if observed == status as i32 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "replication health stayed {observed}, expected {status:?}"
        );
        seed = seed.wrapping_add(1);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn assert_refusing(record: &Value, reason: &str) {
    assert_eq!(record["severity"], "WARN");
    assert_eq!(record["component"], "replication");
    assert_eq!(record["attributes"]["reason"], reason);
    assert_eq!(record["attributes"]["retry"], true);
    assert!(
        record["attributes"]["refusing_for_ms"].as_u64().unwrap() >= STALL_MS.parse().unwrap(),
        "reported only once the refusal has lasted the stall period: {record}"
    );
}

fn assert_accepted(record: &Value, reason: &str) {
    assert_eq!(record["severity"], "INFO");
    assert_eq!(record["component"], "replication");
    assert_eq!(record["attributes"]["reason"], reason);
}

// A follower pointed at a node that is still a standby, before that node is
// promoted, is refused UNAVAILABLE at every bootstrap attempt: a standby
// serves no replication stream. It keeps retrying, reports the refusal once
// it has lasted the stall period, and reports the recovery once the
// promotion lets it bootstrap from the new primary. It serves nothing,
// health included, before its first bootstrap, so its health is asserted in
// the next test.
// req: REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_of_a_standby_reports_the_refusal_and_its_recovery_once_the_standby_is_promoted()
{
    let fixture = Fixture::with_peers(&["third"]);
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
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
    let relay = super::proxy::Proxy::start(fixture.channel("primary").await).await;
    let attached = relay.observe_attached_frame();
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut standby = fixture.start("follower", Some("follower"));
    tokio::time::timeout(Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();

    // The third node follows the standby at the lineage its promotion will
    // publish: the next incarnation at the next leadership epoch.
    let promoted = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation() + 1,
        riffdb_storage_api::LeadershipEpochV1::new(lineage.leadership_epoch().get() + 1).unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    fixture.configure_source_with_hold(
        "third",
        promoted,
        &replication,
        &fixture.endpoint("follower"),
        "02020202020202020202020202020202",
    );
    let mut third = spawn_logged(&fixture, "third", Some("follower"));
    let (line, refusing) = wait_for_record(&fixture, "third", "RDB-LOG-0309", "unavailable").await;
    assert_refusing(&refusing, "unavailable");
    assert_redacted(&line, &fixture, &replication);
    assert!(
        records(&fixture, "third", "RDB-LOG-0310").is_empty(),
        "no recovery while the source still refuses"
    );

    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(0x61),
                operation_id: request_id(0x62),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &CallMetadata::authenticated(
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
    assert_eq!(
        (receipt.history_incarnation, receipt.leadership_epoch),
        (
            promoted.history_incarnation(),
            promoted.leadership_epoch().get()
        ),
        "the promotion published the lineage the third node follows"
    );

    assert_ready(&third);
    let (line, accepted) = wait_for_record(&fixture, "third", "RDB-LOG-0310", "unavailable").await;
    assert_accepted(&accepted, "unavailable");
    assert_redacted(&line, &fixture, &replication);
    assert_eq!(
        records(&fixture, "third", "RDB-LOG-0310").len(),
        1,
        "one recovery record"
    );
    stop(&mut third);
    drop(client);
    stop(&mut standby);
    stop(&mut primary);
    relay.shutdown().await;
}

// A bootstrapped follower whose primary stops answering is refused at the
// transport. It keeps its store and retries, reports
// `transport_unavailable` once that has lasted the stall period, and its
// replication health is degraded while the stall lasts. Once the primary
// serves it again it reports the recovery and its health is healthy again.
// req: REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_whose_source_stops_answering_reports_it_and_degrades_its_health() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    drop(client);
    fixture.configure_follower(lineage, &replication);
    let mut follower = spawn_logged(&fixture, "follower", Some("follower"));
    assert_ready(&follower);
    wait_for_health(&fixture, &admin, v1::HealthComponentStatus::Healthy).await;
    assert!(records(&fixture, "follower", "RDB-LOG-0309").is_empty());

    stop(&mut primary);
    let (line, refusing) = wait_for_record(
        &fixture,
        "follower",
        "RDB-LOG-0309",
        "transport_unavailable",
    )
    .await;
    assert_refusing(&refusing, "transport_unavailable");
    assert_redacted(&line, &fixture, &replication);
    wait_for_health(&fixture, &admin, v1::HealthComponentStatus::Degraded).await;

    let mut primary = fixture.start("primary", None);
    let (line, accepted) = wait_for_record(
        &fixture,
        "follower",
        "RDB-LOG-0310",
        "transport_unavailable",
    )
    .await;
    assert_accepted(&accepted, "transport_unavailable");
    assert_redacted(&line, &fixture, &replication);
    wait_for_health(&fixture, &admin, v1::HealthComponentStatus::Healthy).await;
    stop(&mut follower);
    stop(&mut primary);
}

// A bootstrapped follower whose capability the primary revokes is refused
// for authorization. The refusal stays terminal and is not retried: the
// follower reports it at once, exactly once, with `retry=false` and the
// missing grant as its fix, and it stops serving, health included.
// req: REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_whose_capability_is_revoked_reports_one_terminal_refusal() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    fixture.configure_follower(lineage, &replication);
    let mut follower = spawn_logged(&fixture, "follower", Some("follower"));
    assert_ready(&follower);
    wait_for_health(&fixture, &admin, v1::HealthComponentStatus::Healthy).await;

    client
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: request_id(0x5a),
                capability_id: capability_id(2).as_bytes().to_vec(),
                reason: v1::RevocationReason::Requested as i32,
            },
            &admin,
        )
        .await
        .unwrap();
    let (line, refused) =
        wait_for_record(&fixture, "follower", "RDB-LOG-0309", "authorization_denied").await;
    assert_eq!(refused["severity"], "WARN");
    assert_eq!(refused["attributes"]["retry"], false);
    assert_eq!(
        refused["attributes"]["fix"],
        "grant_the_follower_credential_replicate_changelog_on_the_source"
    );
    assert_redacted(&line, &fixture, &replication);
    // The stopped follower serves no health: it answers unavailable, never a
    // healthy replication component, while it stays up.
    let mut follower_client = fixture.client("follower").await;
    for seed in 0xd0..0xd8 {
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
                .expect_err("a follower stopped by an authorization refusal serves no health")
                .public_error()
                .map(|error| error.kind()),
            Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
        );
    }
    // Terminal: one record and no recovery.
    assert_eq!(records(&fixture, "follower", "RDB-LOG-0309").len(), 1);
    assert!(records(&fixture, "follower", "RDB-LOG-0310").is_empty());
    stop(&mut follower);
    stop(&mut primary);
}
