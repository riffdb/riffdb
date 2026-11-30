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
    let mut client = fixture.client("primary").await;
    let started = Instant::now();
    let result = client
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id: fresh_request_id(),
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
            result.is_ok(),
            "{setting}: audit-only answer {attempt} failed: {result:?}"
        );
        assert!(
            elapsed < QUORUM_TIMEOUT,
            "{setting}: audit-only answer {attempt} took {elapsed:?}"
        );
    }
}

/// The primary's changelog tail sequence, read from its closed store.
fn primary_tail(fixture: &support::Fixture) -> u64 {
    open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
        .tail()
        .sequence()
        .get()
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
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    for batch in 0..16u8 {
        assert_audit_only_answers_released(&fixture, &admin, 0x40 + batch * 4, "64 answers").await;
        abandon_absent_saga(&fixture, &admin, 0x40 + batch * 4 + 3)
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
    // connected; the observation window only bounds the test.
    let at_rest = primary_tail(&fixture);
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_probe(&fixture, &application, 0x5c, deadline).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(&mut follower);
    stop(&mut primary);
    let rested = primary_tail(&fixture);
    // One application write, its audit and its acknowledgement's hold
    // receipt, plus the restart's own bounded receipts; a loop of
    // acknowledgements would add one receipt per 20 ms window.
    assert!(
        rested - at_rest <= 16,
        "the tail moved by {} at rest",
        rested - at_rest
    );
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

    // A static quorum of one registered follower, no control plane.
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    assert_audit_only_answers_released(&fixture, &admin, 0x10, "static quorum").await;
    stop(&mut follower);
    stop(&mut primary);

    // A control plane of two voters with the replicated policy quorum:1.
    let database = hex(lineage.database_id().as_bytes());
    let record = |id: u64| format!("{id}@https://127.0.0.1:{}", cluster(id));
    let held = format!("{}#{}", record(2), hex(&VOTER));
    let members = format!("{},{held}", record(1));
    let added = format!("{};voter:{},learner:{held}", hex(&CLUSTER), record(1));
    let node = |id: u64| &certificates.nodes[usize::try_from(id - 1).unwrap()];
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
    assert_audit_only_answers_released(&fixture, &admin, 0x20, "control plane quorum:1").await;
    stop(&mut follower);
    stop(&mut seed);
}
