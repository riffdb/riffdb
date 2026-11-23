#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The control plane of ADR-0387 over real daemons and verified TLS
//! (decisions 2, 6b and 8; ADR-0393): three daemons form a control group on
//! their dedicated cluster listeners, each joiner started with its `member
//! add` output as its initial membership, elect a leader, change membership
//! and answer frontier reports, and every unauthorised caller is refused: at
//! the handshake without a member leaf, and otherwise with a typed outcome. A
//! joiner hears only its initial voters' appends until it applies a
//! membership recording it, a restart before then replaces its initial
//! membership, and after then it is never read again. A node whose own leaf
//! lasts more than 90 days does not start. Member certificates are issued
//! when the test runs. Every wait reads the daemons' own observation lines or
//! typed answers within a deadline, never a timer.
// req: REP-003, CPC-021, CPC-022, CPC-023

#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "replication_follower/workload.rs"]
mod workload;

use riffdb_client_rust::v1;
use riffdb_config::{
    IssuedTlsIdentityPem, MemberLeafName, MemberLeafShape, SystemRandom, TlsServerIdentity,
    issue_member_ca, issue_member_leaf, issue_member_test_leaf,
};
use riffdb_proto::control::ControlRpcMethodV1;
use riffdb_proto::control::v1::{
    ControlFrontierReportRequestV1, ControlFrontierReportResponseV1, ControlPeerV1,
    ControlRpcRefusalV1, control_frontier_report_response_v1,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessError, ChildProcessSpec};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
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

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn identity(id: u64) -> String {
    format!("node-{id}.example.com")
}

/// A leaf as files under the fixture root.
#[derive(Clone)]
struct Leaf {
    certificate: PathBuf,
    key: PathBuf,
}

/// The member CA, each node's leaf, and the leaves no member is named by,
/// all issued now.
struct Certificates {
    ca: PathBuf,
    nodes: [Leaf; 3],
    wildcard: Leaf,
    common_name_only: Leaf,
    two_members: Leaf,
    expired: Leaf,
    foreign: Leaf,
    /// Node 3's identity, valid for 180 days.
    long_lived: Leaf,
}

fn write(fixture: &Fixture, name: &str, issued: &IssuedTlsIdentityPem) -> Leaf {
    Leaf {
        certificate: fixture
            .write_protected(&format!("{name}.crt"), issued.certificate_pem().as_bytes()),
        key: fixture.write_protected(&format!("{name}.key"), issued.private_key_pem().as_bytes()),
    }
}

fn issue(fixture: &Fixture) -> Certificates {
    let now = now();
    let rng = SystemRandom::new();
    let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
    let foreign_ca = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
    let member = |id| {
        issue_member_leaf(
            &rng,
            &ca,
            &TlsServerIdentity::parse(&identity(id)).unwrap(),
            now - 60,
            now + 86_400,
        )
        .unwrap()
    };
    let shaped = |common_name: &str, alt_names, not_after| {
        issue_member_test_leaf(
            &rng,
            &ca,
            &MemberLeafShape {
                common_name: common_name.to_owned(),
                alt_names,
            },
            now - 60,
            not_after,
        )
        .unwrap()
    };
    let ca_path = fixture.write_protected("member-ca.crt", ca.certificate_pem().as_bytes());
    Certificates {
        ca: ca_path,
        nodes: [1, 2, 3].map(|id| write(fixture, &format!("node-{id}"), &member(id))),
        wildcard: write(
            fixture,
            "wildcard",
            &shaped(
                &identity(2),
                vec![MemberLeafName::Dns("*.example.com".to_owned())],
                now + 86_400,
            ),
        ),
        common_name_only: write(
            fixture,
            "common-name",
            &shaped(&identity(2), Vec::new(), now + 86_400),
        ),
        two_members: write(
            fixture,
            "two-members",
            &shaped(
                &identity(2),
                vec![
                    MemberLeafName::Dns(identity(2)),
                    MemberLeafName::Dns(identity(3)),
                ],
                now + 86_400,
            ),
        ),
        expired: write(
            fixture,
            "expired",
            &issue_member_leaf(
                &rng,
                &ca,
                &TlsServerIdentity::parse(&identity(2)).unwrap(),
                now - 7_200,
                now - 3_600,
            )
            .unwrap(),
        ),
        foreign: write(
            fixture,
            "foreign",
            &issue_member_leaf(
                &rng,
                &foreign_ca,
                &TlsServerIdentity::parse(&identity(2)).unwrap(),
                now - 60,
                now + 86_400,
            )
            .unwrap(),
        ),
        long_lived: write(
            fixture,
            "long-lived",
            &shaped(
                &identity(3),
                vec![MemberLeafName::Dns(identity(3))],
                now + 180 * 86_400,
            ),
        ),
    }
}

/// Node `id` of the group: `name`'s daemon with its control plane on its
/// cluster listener at `cluster` presenting `leaf`, the seed carrying the
/// database it governs and every member, any other node its initial
/// membership, the `member add` output.
#[allow(clippy::too_many_arguments)]
fn spawn(
    fixture: &Fixture,
    certificates: &Certificates,
    leaf: &Leaf,
    name: &str,
    id: u64,
    cluster: u16,
    mode: Option<&str>,
    seed: Option<(&str, &str)>,
    initial: Option<&str>,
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
        .env("RIFFDB_TEST_CONTROL_TRUST_ROOT", &certificates.ca)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_CERTIFICATE", &leaf.certificate)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_KEY", &leaf.key)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_LISTEN", format!("127.0.0.1:{cluster}"))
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
    if let Some(initial) = initial {
        spec = spec.env("RIFFDB_TEST_CONTROL_INITIAL", initial).unwrap();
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

/// What a caller got: a typed answer, a status, or no served request at all
/// (the cluster listener refused the connection at the handshake).
#[derive(Debug, PartialEq)]
enum Outcome {
    Answered(control_frontier_report_response_v1::Result),
    Status(tonic::Code),
    Refused,
}

/// One frontier report request to node `called`'s cluster listener at port
/// `cluster` from member `sender`, presenting `leaf` and `token` when given.
async fn frontier_report(
    certificates: &Certificates,
    called: u64,
    cluster: u16,
    leaf: Option<&Leaf>,
    token: Option<&str>,
    sender: u64,
    target: u64,
) -> Outcome {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let mut tls = ClientTlsConfig::new()
        .domain_name(identity(called))
        .ca_certificate(Certificate::from_pem(
            std::fs::read(&certificates.ca).unwrap(),
        ));
    if let Some(leaf) = leaf {
        tls = tls.identity(Identity::from_pem(
            std::fs::read(&leaf.certificate).unwrap(),
            std::fs::read(&leaf.key).unwrap(),
        ));
    }
    let Ok(channel) = Endpoint::from_shared(format!("https://127.0.0.1:{cluster}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
    else {
        return Outcome::Refused;
    };
    let mut grpc = tonic::client::Grpc::new(channel);
    if grpc.ready().await.is_err() {
        return Outcome::Refused;
    }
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
    let response: Result<tonic::Response<ControlFrontierReportResponseV1>, _> = grpc
        .unary(
            request,
            tonic::codegen::http::uri::PathAndQuery::from_static(
                ControlRpcMethodV1::FrontierReport.path(),
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await;
    match response {
        Ok(response) => Outcome::Answered(response.into_inner().result.expect("a typed outcome")),
        // A TLS 1.3 server refuses a client certificate after the client
        // finished its handshake, so the first request fails in transport:
        // the connection is closed under it.
        Err(status)
            if matches!(
                status.code(),
                tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Cancelled
            ) =>
        {
            Outcome::Refused
        }
        Err(status) => Outcome::Status(status.code()),
    }
}

fn refused_as(refusal: ControlRpcRefusalV1) -> Outcome {
    Outcome::Answered(control_frontier_report_response_v1::Result::Refusal(
        refusal as i32,
    ))
}

/// Waits for `process`'s closed `failed` observation: its plane never ran.
fn expect_failed(process: &ChildProcessController, deadline: Instant) {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for a refused start"
        );
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line == format!("{OBSERVED}\tfailed") => return,
            Ok(line) => assert!(
                !line.starts_with(&format!("{OBSERVED}\tstarted")),
                "a plane started: {line}"
            ),
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(error) => panic!("waiting for a refused start: {error:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_daemons_form_a_control_group_over_verified_tls() {
    let fixture = Fixture::with_peers(&["second"]);
    let certificates = issue(&fixture);
    let ports = [
        fixture.reserve_port(),
        fixture.reserve_port(),
        fixture.reserve_port(),
    ];
    let cluster = |id: u64| ports[usize::try_from(id - 1).unwrap()].port();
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

    // Every member is recorded at its cluster listener.
    let database = hex(lineage.database_id().as_bytes());
    let record = |id: u64| format!("{id}@https://127.0.0.1:{}", cluster(id));
    let members = [1, 2, 3].map(record).join(",");
    // The `member add` output each joiner starts with: the seed the only
    // voter, every member recorded.
    let added = format!(
        "{};voter:{},learner:{},learner:{}",
        hex(&CLUSTER),
        record(1),
        record(2),
        record(3)
    );
    // A wrong one: node 2 its only voter.
    let misdirected = format!(
        "{};voter:{},learner:{}",
        hex(&CLUSTER),
        record(2),
        record(3)
    );
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let node = |id: u64| &certificates.nodes[usize::try_from(id - 1).unwrap()];

    let mut seed = spawn(
        &fixture,
        &certificates,
        node(1),
        "primary",
        1,
        cluster(1),
        None,
        Some((database.as_str(), members.as_str())),
        None,
    );
    expect_line(&seed, "riffdbd-ready-v1\t", deadline);

    // A node whose own leaf lasts more than 90 days does not start its plane.
    let mut long_lived = spawn(
        &fixture,
        &certificates,
        &certificates.long_lived,
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&added),
    );
    expect_failed(&long_lived, deadline);
    stop(&mut long_lived);

    let mut follower = spawn(
        &fixture,
        &certificates,
        node(2),
        "follower",
        2,
        cluster(2),
        Some("follower"),
        None,
        Some(&added),
    );
    // Node 3 starts with the wrong initial membership: it hears only node
    // 2's appends, so the seed's go unanswered and it stays joining.
    let mut second = spawn(
        &fixture,
        &certificates,
        node(3),
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&misdirected),
    );
    expect_line(&second, &format!("{OBSERVED}\tstarted\t3"), deadline);
    let mut attempts = tokio::time::interval(Duration::from_millis(100));
    let refused_seed = loop {
        attempts.tick().await;
        assert!(Instant::now() < deadline, "node 3 never answered");
        match frontier_report(
            &certificates,
            3,
            cluster(3),
            Some(node(1)),
            Some(&replication),
            1,
            3,
        )
        .await
        {
            outcome @ Outcome::Answered(_) => break outcome,
            // Its plane not yet installed.
            Outcome::Refused => {}
            other => panic!("a joining node answered {other:?}"),
        }
    };
    assert_eq!(
        refused_seed,
        refused_as(ControlRpcRefusalV1::NotMember),
        "a joining node hears no one outside its initial voters, the leader included"
    );
    assert_eq!(
        frontier_report(
            &certificates,
            3,
            cluster(3),
            Some(node(2)),
            Some(&replication),
            2,
            3,
        )
        .await,
        refused_as(ControlRpcRefusalV1::NotMember),
        "a joining node serves its initial voters' appends and snapshots only"
    );
    // A restart before any membership applies replaces the initial
    // membership with the new output; then node 3 joins.
    stop(&mut second);
    let mut second = spawn(
        &fixture,
        &certificates,
        node(3),
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&added),
    );
    for (id, peer) in [(2, &follower), (3, &second)] {
        expect_line(peer, &format!("{OBSERVED}\tstarted\t{id}"), deadline);
    }

    // The seed leads alone, walks the learner, joint and final phases to all
    // three, and collects every voter's report over the cluster listeners.
    expect_line(&seed, &format!("{OBSERVED}\tleader\t1"), deadline);
    expect_line(&seed, &format!("{OBSERVED}\tformed\t3"), deadline);
    expect_line(&seed, &format!("{OBSERVED}\treports\t3"), deadline);
    for (id, peer) in [(2, &follower), (3, &second)] {
        expect_line(peer, &format!("{OBSERVED}\tmember\t{id}"), deadline);
    }

    // Once a membership recording it applies, the initial membership is
    // gone and never read again: restarted with the wrong output, node 3
    // is a member at once and hears the seed.
    stop(&mut second);
    let mut second = spawn(
        &fixture,
        &certificates,
        node(3),
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&misdirected),
    );
    expect_line(&second, &format!("{OBSERVED}\tstarted\t3"), deadline);
    expect_line(&second, &format!("{OBSERVED}\tmember\t3"), deadline);
    let heard = loop {
        attempts.tick().await;
        assert!(Instant::now() < deadline, "node 3 never answered");
        match frontier_report(
            &certificates,
            3,
            cluster(3),
            Some(node(1)),
            Some(&replication),
            1,
            3,
        )
        .await
        {
            Outcome::Refused => {}
            outcome => break outcome,
        }
    };
    assert!(
        matches!(
            heard,
            Outcome::Answered(control_frontier_report_response_v1::Result::Report(_))
        ),
        "{heard:?}"
    );

    // Each call reaches the leader's cluster listener.
    macro_rules! call {
        ($leaf:expr, $token:expr, $sender:expr, $target:expr) => {
            frontier_report(
                &certificates,
                1,
                cluster(1),
                $leaf,
                $token,
                $sender,
                $target,
            )
        };
    }
    let node_2 = Some(node(2));
    // A member's report, under its own leaf and the replication credential.
    let Outcome::Answered(control_frontier_report_response_v1::Result::Report(report)) =
        call!(node_2, Some(&replication), 2, 1).await
    else {
        panic!("a voter's report expected")
    };
    assert!(report.vote_term >= 1);
    assert_eq!(report.history_incarnation, lineage.history_incarnation());
    assert_eq!(report.history_hash.len(), 32);
    assert_eq!(report.prepared_cutover, None);

    // No member leaf: the cluster listener serves nothing.
    for (leaf, what) in [
        (None, "no client certificate"),
        (Some(&certificates.foreign), "a leaf of another CA"),
        (Some(&certificates.expired), "an expired leaf"),
    ] {
        assert_eq!(
            call!(leaf, Some(&replication), 2, 1).await,
            Outcome::Refused,
            "{what}"
        );
    }
    // A member leaf without a valid credential.
    assert_eq!(
        call!(node_2, None, 2, 1).await,
        Outcome::Status(tonic::Code::Unauthenticated)
    );
    assert_eq!(
        call!(node_2, Some("not-a-token"), 2, 1).await,
        Outcome::Status(tonic::Code::Unauthenticated)
    );
    assert_eq!(
        call!(node_2, Some(&application), 2, 1).await,
        refused_as(ControlRpcRefusalV1::AuthorizationDenied),
        "an application credential is not a replication credential"
    );
    // A leaf names only the member its one exact name records; a leaf
    // valid for more than 90 days names nobody.
    for (leaf, sender, what) in [
        (node(3), 2, "another member's leaf"),
        (&certificates.wildcard, 2, "a wildcard leaf"),
        (&certificates.common_name_only, 2, "a common-name-only leaf"),
        (&certificates.two_members, 2, "a leaf naming two members"),
        (&certificates.long_lived, 3, "a leaf valid for 180 days"),
    ] {
        assert_eq!(
            call!(Some(leaf), Some(&replication), sender, 1).await,
            refused_as(ControlRpcRefusalV1::NotMember),
            "{what} speaks for node {sender}"
        );
    }
    assert_eq!(
        call!(node_2, Some(&replication), 99, 1).await,
        refused_as(ControlRpcRefusalV1::NotMember),
        "a credential does not make its caller a member"
    );
    assert_eq!(
        call!(node_2, Some(&replication), 2, 3).await,
        refused_as(ControlRpcRefusalV1::WrongTarget)
    );

    // Without the seed, the two remaining voters elect one of themselves
    // over their cluster listeners.
    stop(&mut seed);
    let peers = [(2, &follower), (3, &second)];
    let elected = loop {
        assert!(Instant::now() < deadline, "no remaining voter was elected");
        if let Some(id) = peers.iter().find_map(|(id, peer)| {
            printed_within(
                peer,
                &format!("{OBSERVED}\tleader\t{id}"),
                Duration::from_millis(100),
            )
            .then_some(*id)
        }) {
            break id;
        }
    };
    assert!([2, 3].contains(&elected));
    stop(&mut follower);
    stop(&mut second);
}
