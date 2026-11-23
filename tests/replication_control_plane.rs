#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The control plane of ADR-0387 over real daemons and verified TLS
//! (decisions 2, 6b and 8): three daemons form a control group, elect a
//! leader, change membership and answer frontier reports, and every
//! unauthorised caller is refused with a typed outcome. Every wait reads the
//! daemons' own observation lines within a deadline, never a timer.
// req: REP-003

#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "replication_follower/workload.rs"]
mod workload;

use riffdb_client_rust::v1;
use riffdb_proto::control::ControlRpcMethodV1;
use riffdb_proto::control::v1::{
    ControlFrontierReportRequestV1, ControlFrontierReportResponseV1, ControlPeerV1,
    ControlRpcRefusalV1, control_frontier_report_response_v1,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessError, ChildProcessSpec};
use std::time::{Duration, Instant};
use support::*;

/// The observation prefix of the fixture daemon's control plane.
const OBSERVED: &str = "riffdb-control-plane-fixture-v1";
const CLUSTER: [u8; 16] = [0x0f; 16];
/// Formation, election and report collection of debug daemons; a fixture
/// budget, not a product latency.
const GROUP_TIMEOUT: Duration = Duration::from_secs(120);

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Node `id` of the group: `name`'s daemon with its control plane, the seed
/// carrying the database it governs and every member.
fn spawn(
    fixture: &Fixture,
    name: &str,
    id: u64,
    mode: Option<&str>,
    seed: Option<(&str, &str)>,
) -> ChildProcessController {
    let root = fixture.root();
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"))
        .unwrap()
        .clear_environment()
        .arg("--config")
        .unwrap()
        .arg(fixture.config(name))
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_NODE", id.to_string())
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_CLUSTER", hex(&CLUSTER))
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_TRUST_ROOT", root.join("ca.crt"))
        .unwrap()
        .env(
            "RIFFDB_TEST_CONTROL_CREDENTIAL",
            root.join("replication.token"),
        )
        .unwrap();
    if let Some((database, members)) = seed {
        spec = spec
            .env("RIFFDB_TEST_CONTROL_SEED", database)
            .unwrap()
            .env("RIFFDB_TEST_CONTROL_MEMBERS", members)
            .unwrap();
    }
    if let Some(mode) = mode {
        spec = spec.arg("--mode").unwrap().arg(mode).unwrap();
    }
    ChildProcessController::spawn(&spec).unwrap()
}

/// Reads `process`'s lines until one starts with `wanted`, failing on a
/// closed failure line or at `deadline`.
fn expect_line(process: &ChildProcessController, wanted: &str, deadline: Instant) -> String {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for `{wanted}`");
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line.starts_with(wanted) => return line,
            Ok(line) => assert!(
                !line.starts_with("riffdbd-test-failure-v1")
                    && !line.ends_with("\tfailed")
                    && !line.ends_with("\tform-failed"),
                "waiting for `{wanted}`: {line}"
            ),
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(error) => panic!("waiting for `{wanted}`: {error:?}"),
        }
    }
}

/// Whether `process` printed a line starting with `wanted` within `slice`.
fn printed_within(process: &ChildProcessController, wanted: &str, slice: Duration) -> bool {
    match process.wait_for_readiness("riffdb", slice) {
        Ok(line) => line.starts_with(wanted),
        Err(ChildProcessError::UnexpectedReadiness | ChildProcessError::ReadinessTimeout) => false,
        Err(error) => panic!("waiting for `{wanted}`: {error:?}"),
    }
}

/// One frontier report request to `name`'s daemon from member `sender`,
/// presenting `token` when given, over verified TLS.
async fn frontier_report(
    fixture: &Fixture,
    name: &str,
    token: Option<&str>,
    sender: u64,
    target: u64,
) -> Result<control_frontier_report_response_v1::Result, tonic::Code> {
    let mut grpc = tonic::client::Grpc::new(fixture.channel(name).await);
    grpc.ready().await.unwrap();
    let mut request = tonic::Request::new(ControlFrontierReportRequestV1 {
        peer: Some(ControlPeerV1 {
            cluster_id: CLUSTER.to_vec(),
            sender_node_id: sender,
            target_node_id: target,
        }),
        term: 0,
    });
    request.metadata_mut().insert(
        riffdb_proto::DATABASE_METADATA_KEY,
        "default".parse().unwrap(),
    );
    if let Some(token) = token {
        let mut bearer: tonic::metadata::MetadataValue<_> =
            format!("Bearer {token}").parse().unwrap();
        bearer.set_sensitive(true);
        request.metadata_mut().insert("authorization", bearer);
    }
    let response: tonic::Response<ControlFrontierReportResponseV1> = grpc
        .unary(
            request,
            tonic::codegen::http::uri::PathAndQuery::from_static(
                ControlRpcMethodV1::FrontierReport.path(),
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(|status| status.code())?;
    Ok(response.into_inner().result.expect("a typed outcome"))
}

fn refusal(outcome: Result<control_frontier_report_response_v1::Result, tonic::Code>) -> i32 {
    match outcome {
        Ok(control_frontier_report_response_v1::Result::Refusal(refusal)) => refusal,
        other => panic!("a typed refusal expected, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_daemons_form_a_control_group_over_verified_tls() {
    let fixture = Fixture::with_peers(&["second"]);
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut control = fixture.client("primary").await;
    let replication = create_replication_capability(&mut control, &admin).await;
    workload::deploy(&mut control, &admin).await;
    let application = workload::authority_token_with_seed(&mut control, &admin, 40).await;
    for (name, hold) in [("follower", [0x01; 16]), ("second", [0x02; 16])] {
        let registered = control
            .register_follower(
                v1::RegisterFollowerRequest {
                    request_id: riffdb_client_rust::generate_request_id()
                        .unwrap()
                        .into_bytes()
                        .to_vec(),
                    target: Some(v1::ReplicationFollowerTarget {
                        database_id: lineage.database_id().as_bytes().to_vec(),
                        history_incarnation: lineage.history_incarnation(),
                        leadership_epoch: lineage.leadership_epoch().get(),
                        hold_id: hold.to_vec(),
                    }),
                    hold_budget_sequences: 4096,
                    expires_at_application_sequence: None,
                },
                &admin,
            )
            .await
            .unwrap();
        assert!(matches!(
            registered.result,
            Some(v1::register_follower_response::Result::Receipt(_))
        ));
        fixture.configure_source_with_hold(
            name,
            lineage,
            &replication,
            &fixture.endpoint("primary"),
            &hex(&hold),
        );
    }
    drop(control);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = [("primary", 1), ("follower", 2), ("second", 3)]
        .iter()
        .map(|(name, id)| format!("{id}@{}", fixture.endpoint(name)))
        .collect::<Vec<_>>()
        .join(",");
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut seed = spawn(
        &fixture,
        "primary",
        1,
        None,
        Some((database.as_str(), members.as_str())),
    );
    expect_line(&seed, "riffdbd-ready-v1\t", deadline);
    let mut peers = [("follower", 2), ("second", 3)]
        .map(|(name, id)| spawn(&fixture, name, id, Some("follower"), None));
    for peer in &peers {
        expect_line(peer, &format!("{OBSERVED}\tstarted\t"), deadline);
    }

    // The seed leads alone, walks the learner, joint and final phases to all
    // three, and collects every voter's report over the wire.
    expect_line(&seed, &format!("{OBSERVED}\tleader\t1"), deadline);
    expect_line(&seed, &format!("{OBSERVED}\tformed\t3"), deadline);
    expect_line(&seed, &format!("{OBSERVED}\treports\t3"), deadline);

    // A member's report over verified TLS with the replication credential.
    let Ok(control_frontier_report_response_v1::Result::Report(report)) =
        frontier_report(&fixture, "primary", Some(&replication), 2, 1).await
    else {
        panic!("a voter's report expected")
    };
    assert!(report.vote_term >= 1);
    assert_eq!(report.history_incarnation, lineage.history_incarnation());
    assert_eq!(report.history_hash.len(), 32);
    assert_eq!(report.prepared_cutover, None);

    // Unauthorised callers are refused with typed outcomes.
    assert_eq!(
        frontier_report(&fixture, "primary", None, 2, 1).await,
        Err(tonic::Code::Unauthenticated)
    );
    assert_eq!(
        frontier_report(&fixture, "primary", Some("not-a-token"), 2, 1).await,
        Err(tonic::Code::Unauthenticated)
    );
    assert_eq!(
        refusal(frontier_report(&fixture, "primary", Some(&application), 2, 1).await),
        ControlRpcRefusalV1::AuthorizationDenied as i32,
        "an application credential is not a replication credential"
    );
    assert_eq!(
        refusal(frontier_report(&fixture, "primary", Some(&replication), 99, 1).await),
        ControlRpcRefusalV1::NotMember as i32,
        "a credential does not make its caller a member"
    );
    assert_eq!(
        refusal(frontier_report(&fixture, "primary", Some(&replication), 2, 3).await),
        ControlRpcRefusalV1::WrongTarget as i32
    );

    // Without the seed, the two remaining voters elect one of themselves
    // over the wire.
    stop(&mut seed);
    let elected = loop {
        assert!(Instant::now() < deadline, "no remaining voter was elected");
        if let Some(id) = [2, 3].into_iter().zip(&peers).find_map(|(id, peer)| {
            printed_within(
                peer,
                &format!("{OBSERVED}\tleader\t{id}"),
                Duration::from_millis(100),
            )
            .then_some(id)
        }) {
            break id;
        }
    };
    assert!([2, 3].contains(&elected));
    for peer in &mut peers {
        stop(peer);
    }
}
