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
//! lasts more than 90 days, or that the subject-name check accepts for another
//! member, does not start. A request past its deadline is refused before
//! authentication, a leaf that expires after its handshake is refused, and
//! the application listener does not serve the control service. Member
//! certificates are issued when the test runs. Every wait reads the daemons'
//! own observation lines, typed answers or the clock within a deadline, never
//! a timer.
// req: REP-003, CPC-021, CPC-022, CPC-023

#[path = "replication_control_plane/acknowledgement.rs"]
mod acknowledgement;
#[path = "replication_control_plane/bootstrap.rs"]
mod bootstrap;
#[path = "replication_control_plane/cluster_cli.rs"]
mod cluster_cli;
#[path = "replication_control_plane/deposed.rs"]
mod deposed;
#[path = "replication_control_plane/designee_hint.rs"]
mod designee_hint;
#[path = "replication_control_plane/designee_view.rs"]
mod designee_view;
#[path = "replication_control_plane/endpoint.rs"]
mod endpoint;
#[path = "replication_control_plane/failover.rs"]
mod failover;
#[path = "replication_control_plane/fault_matrix.rs"]
mod fault_matrix;
#[path = "replication_control_plane/fences.rs"]
mod fences;
#[path = "replication_control_plane/follower_journal.rs"]
mod follower_journal;
#[path = "replication_control_plane/hold_persistence.rs"]
mod hold_persistence;
#[path = "replication_control_plane/member_streams.rs"]
mod member_streams;
#[path = "replication_control_plane/membership.rs"]
mod membership;
#[path = "replication_control_plane/multi_database.rs"]
mod multi_database;
#[path = "replication_control_plane/online_cutover.rs"]
mod online_cutover;
#[allow(dead_code)]
#[path = "replication_follower/oracle.rs"]
mod oracle;
#[path = "replication_control_plane/projection_sources_v3.rs"]
mod projection_sources_v3;
#[path = "replication_control_plane/promote.rs"]
mod promote;
#[path = "replication_control_plane/reads.rs"]
mod reads;
#[path = "replication_control_plane/rebootstrap.rs"]
mod rebootstrap;
#[path = "replication_control_plane/rollback.rs"]
mod rollback;
#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;
#[path = "replication_control_plane/switchover.rs"]
mod switchover;
#[allow(dead_code)]
#[path = "replication_follower/workload.rs"]
mod workload;

use riffdb_client_rust::v1;
use riffdb_config::{
    IssuedTlsIdentityPem, MemberLeafName, MemberLeafShape, SystemRandom, TlsServerIdentity,
    issue_member_ca, issue_member_leaf, issue_member_test_crl, issue_member_test_leaf,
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
use tonic_prost::prost::Message as _;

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
    /// The member CA's certificate and key, to issue a leaf mid-test.
    authority: IssuedTlsIdentityPem,
    /// Node 2's own name and `*.example.com`, which covers every member.
    own_and_wildcard: Leaf,
    /// Node 3's own name and `*.example.com`.
    own_and_wildcard_3: Leaf,
    /// Nodes 1 to 4's own leaves.
    nodes: [Leaf; 4],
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
    let own_and_wildcard = |id| {
        shaped(
            &identity(id),
            vec![
                MemberLeafName::Dns(identity(id)),
                MemberLeafName::Dns("*.example.com".to_owned()),
            ],
            now + 86_400,
        )
    };
    Certificates {
        ca: ca_path,
        own_and_wildcard: write(fixture, "own-and-wildcard-2", &own_and_wildcard(2)),
        own_and_wildcard_3: write(fixture, "own-and-wildcard-3", &own_and_wildcard(3)),
        nodes: [1, 2, 3, 4].map(|id| write(fixture, &format!("node-{id}"), &member(id))),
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
        authority: ca,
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
    ChildProcessController::spawn(&spec(
        fixture,
        certificates,
        leaf,
        name,
        id,
        cluster,
        mode,
        seed,
        initial,
    ))
    .unwrap()
}

/// The process of node `id`, as [`spawn`] starts it.
#[allow(clippy::too_many_arguments)]
fn spec(
    fixture: &Fixture,
    certificates: &Certificates,
    leaf: &Leaf,
    name: &str,
    id: u64,
    cluster: u16,
    mode: Option<&str>,
    seed: Option<(&str, &str)>,
    initial: Option<&str>,
) -> ChildProcessSpec {
    let root = fixture.root();
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log(name))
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
    spec
}

/// Awaits `call`, an application or administrative call that may outlive
/// its own request deadline through retries and recovery, until `deadline`,
/// and fails naming `what` (with the last answer seen) if it has not
/// answered by then. Every client call in this suite goes through it, so a
/// daemon that stops answering fails the test with a diagnostic instead of
/// leaving it waiting.
async fn within<T>(
    deadline: Instant,
    what: impl FnOnce() -> String,
    call: impl std::future::Future<Output = T>,
) -> T {
    let remaining = deadline.saturating_duration_since(Instant::now());
    match tokio::time::timeout(remaining, call).await {
        Ok(answer) => answer,
        Err(_) => panic!("no answer before the deadline: {}", what()),
    }
}

/// Reads `process`'s lines until one starts with `wanted`, failing on a
/// closed failure line or at `deadline`, naming the last lines it skipped.
fn expect_line(process: &ChildProcessController, wanted: &str, deadline: Instant) -> String {
    let mut skipped = std::collections::VecDeque::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for `{wanted}`; last lines {skipped:?}"
        );
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line.starts_with(wanted) => return line,
            Ok(line) => {
                // A refused test transfer is final for its file: fail now,
                // naming the refusal, instead of at the deadline.
                assert!(
                    !line.starts_with("riffdbd-test-failure-v1")
                        && !line.ends_with("\tfailed")
                        && !line.ends_with("\tform-failed")
                        && !line.contains("\ttransfer-failed"),
                    "waiting for `{wanted}`: {line}"
                );
                if skipped.len() == 16 {
                    skipped.pop_front();
                }
                skipped.push_back(line);
            }
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(error) => panic!("waiting for `{wanted}`: {error:?}; last lines {skipped:?}"),
        }
    }
}

/// Waits until `seed` forms its group of `voters` and its control plane has
/// designated it. A primary under a control plane admits writes only once
/// designated, a `Continue` designation only once its store stepped to the
/// designated epoch, and either only once it registered every other member
/// at that epoch. Returns whether the designation came first.
fn expect_formed_and_designated(
    seed: &ChildProcessController,
    voters: usize,
    deadline: Instant,
) -> bool {
    let formed_line = format!("{OBSERVED}\tformed\t{voters}");
    let (mut formed, mut designated, mut first) = (false, false, false);
    // And registered every other member at its epoch (ADR-0410 decision 4).
    let mut registered = false;
    while !(formed && designated && registered) {
        let line = expect_line(seed, OBSERVED, deadline);
        assert!(
            !line.ends_with("\tfailed") && !line.ends_with("\tform-failed"),
            "{line}"
        );
        if line == formed_line {
            formed = true;
        } else if line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
            && line.ends_with("\tDesignated")
        {
            first |= !formed;
            designated = true;
        } else if line.starts_with(&format!("{OBSERVED}\tregistered\t")) {
            registered = true;
        }
    }
    first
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

/// A channel to node `called`'s cluster listener at port `cluster`,
/// presenting `leaf` when given, or `None` when the listener refused it.
async fn connect(
    certificates: &Certificates,
    called: u64,
    cluster: u16,
    leaf: Option<&Leaf>,
) -> Option<tonic::transport::Channel> {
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
    Endpoint::from_shared(format!("https://127.0.0.1:{cluster}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .ok()
}

fn report_request(sender: u64, target: u64) -> ControlFrontierReportRequestV1 {
    ControlFrontierReportRequestV1 {
        peer: Some(ControlPeerV1 {
            cluster_id: CLUSTER.to_vec(),
            sender_node_id: sender,
            target_node_id: target,
            sender_rollback_counter: 0,
        }),
        term: 0,
    }
}

/// One frontier report request on `channel` from member `sender`,
/// presenting `token` when given.
async fn report_on(
    channel: tonic::transport::Channel,
    token: Option<&str>,
    sender: u64,
    target: u64,
) -> Outcome {
    let mut grpc = tonic::client::Grpc::new(channel);
    if grpc.ready().await.is_err() {
        return Outcome::Refused;
    }
    let mut request = tonic::Request::new(report_request(sender, target));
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
    match connect(certificates, called, cluster, leaf).await {
        Some(channel) => report_on(channel, token, sender, target).await,
        None => Outcome::Refused,
    }
}

/// The gRPC status of one frontier report request without a credential to
/// node `called`'s cluster listener, under `leaf`, carrying `message` and
/// `grpc_timeout` when given. Sent over plain HTTP/2: a tonic client enforces
/// a zero timeout locally, and encodes only a well-formed message.
async fn status_without_credential(
    certificates: &Certificates,
    called: u64,
    cluster: u16,
    leaf: &Leaf,
    grpc_timeout: Option<&str>,
    message: Vec<u8>,
) -> tonic::Code {
    use http_body_util::BodyExt as _;
    use rustls_pki_types::pem::PemObject as _;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use tokio_rustls::rustls;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(&certificates.ca).unwrap())
        .unwrap();
    let chain = CertificateDer::pem_file_iter(&leaf.certificate)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(&leaf.key).unwrap();
    #[expect(
        deprecated,
        reason = "RiffDB selects the ring TLS provider without aws-lc-rs"
    )]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", cluster))
        .await
        .unwrap();
    let tls = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
        .connect(ServerName::try_from(identity(called)).unwrap(), tcp)
        .await
        .unwrap();
    let (mut sender, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(tls),
    )
    .await
    .unwrap();
    let driver = tokio::spawn(connection);
    let mut frame = vec![0_u8];
    frame.extend_from_slice(&u32::try_from(message.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&message);
    let mut request = tonic::codegen::http::Request::post(format!(
        "https://{}{}",
        identity(called),
        ControlRpcMethodV1::FrontierReport.path()
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .header(riffdb_proto::DATABASE_METADATA_KEY, "default");
    if let Some(timeout) = grpc_timeout {
        request = request.header("grpc-timeout", timeout);
    }
    let request = request
        .body(http_body_util::Full::new(tonic::codegen::Bytes::from(
            frame,
        )))
        .unwrap();
    let response = tokio::time::timeout(Duration::from_secs(10), sender.send_request(request))
        .await
        .expect("an answer within the fixture budget")
        .unwrap();
    let headers = response.headers().clone();
    let trailers = tokio::time::timeout(Duration::from_secs(10), response.into_body().collect())
        .await
        .expect("a complete answer within the fixture budget")
        .unwrap()
        .trailers()
        .cloned()
        .unwrap_or_default();
    driver.abort();
    let status = headers
        .get("grpc-status")
        .or_else(|| trailers.get("grpc-status"))
        .expect("a gRPC status")
        .to_str()
        .unwrap()
        .parse::<i32>()
        .unwrap();
    tonic::Code::from_i32(status)
}

/// The status a control-plane request gets on node `name`'s application
/// listener, which does not serve the control service.
async fn status_on_application_listener(fixture: &Fixture, name: &str) -> tonic::Code {
    let mut grpc = tonic::client::Grpc::new(fixture.channel(name).await);
    grpc.ready().await.unwrap();
    let response: Result<tonic::Response<ControlFrontierReportResponseV1>, _> = grpc
        .unary(
            tonic::Request::new(report_request(2, 1)),
            tonic::codegen::http::uri::PathAndQuery::from_static(
                ControlRpcMethodV1::FrontierReport.path(),
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await;
    response
        .expect_err("the application listener serves no control RPC")
        .code()
}

fn refused_as(refusal: ControlRpcRefusalV1) -> Outcome {
    Outcome::Answered(control_frontier_report_response_v1::Result::Refusal(
        refusal as i32,
    ))
}

/// Whether `process`'s control plane started: true at its `started`
/// observation, false at its closed `failed` one, or when the daemon exits
/// with a configuration refusal first: a follower refuses an own member leaf
/// its plane would refuse before it asks a source for a member stream
/// (CPC-024).
fn plane_started(process: &ChildProcessController, deadline: Instant) -> bool {
    // The daemon's own failure line, reported if it exits before its plane
    // says either way.
    let mut failure = None;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "the plane neither started nor failed (last failure: {failure:?})"
        );
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line == format!("{OBSERVED}\tfailed") => return false,
            Ok(line) if line.starts_with(&format!("{OBSERVED}\tstarted")) => return true,
            Ok(line) if line.starts_with("riffdbd-test-failure-v1") => failure = Some(line),
            Ok(_) | Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(ChildProcessError::ReadinessDisconnected)
                if failure
                    .as_deref()
                    .is_some_and(|line| line == "riffdbd-test-failure-v1\tkind=config") =>
            {
                return false;
            }
            Err(error) => {
                panic!("waiting for the plane: {error:?}; the daemon reported {failure:?}")
            }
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
    for hold in [[0x01; 16], [0x02; 16]] {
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
    }
    // No source is configured: each empty directory's first bootstrap names
    // the designee and lineage a join file would (ADR-0414 Amendments 1 and
    // 2), and the plane governs after it.
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(control);
    stop(&mut primary);
    let first_bootstrap = format!(
        "1:{}:{}",
        hex(lineage.database_id().as_bytes()),
        lineage.history_incarnation()
    );

    // Every member is recorded at its cluster listener, each follower with
    // the hold it streams under (CPC-024).
    let database = hex(lineage.database_id().as_bytes());
    let record = |id: u64| match id {
        1 => format!("1@https://127.0.0.1:{}", cluster(1)),
        _ => format!(
            "{id}@https://127.0.0.1:{}#{}",
            cluster(id),
            hex(&[u8::try_from(id - 1).unwrap(); 16])
        ),
    };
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
    // A wrong one: node 2 its only voter. The seed is recorded only as a
    // learner, so node 3 can verify it as its replication source (CPC-024)
    // yet hears none of its appends.
    let misdirected = format!(
        "{};voter:{},learner:{},learner:{}",
        hex(&CLUSTER),
        record(2),
        record(3),
        record(1)
    );
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let node = |id: u64| &certificates.nodes[usize::try_from(id - 1).unwrap()];
    // A follower node records the hold it streams under in its own member
    // record (CPC-024).
    let spawn_held = |leaf: &Leaf,
                      name: &str,
                      id: u64,
                      cluster: u16,
                      mode: Option<&str>,
                      seed: Option<(&str, &str)>,
                      initial: Option<&str>| {
        ChildProcessController::spawn(
            &spec(
                &fixture,
                &certificates,
                leaf,
                name,
                id,
                cluster,
                mode,
                seed,
                initial,
            )
            .env(
                "RIFFDB_TEST_CONTROL_HOLD",
                hex(&[u8::try_from(id - 1).unwrap(); 16]),
            )
            .unwrap()
            .env("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", &first_bootstrap)
            .unwrap(),
        )
        .unwrap()
    };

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
    let mut long_lived = spawn_held(
        &certificates.long_lived,
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&added),
    );
    assert!(
        !plane_started(&long_lived, deadline),
        "a node whose own leaf lasts 180 days started its plane"
    );
    // It refused to follow under that leaf and exited.
    assert!(
        !long_lived
            .wait_for_exit(Duration::from_secs(30))
            .unwrap()
            .status
            .success()
    );
    // Nor one whose own leaf the subject-name check accepts for another
    // member: `*.example.com` covers every member's identity.
    let mut covering = spawn_held(
        &certificates.own_and_wildcard_3,
        "second",
        3,
        cluster(3),
        Some("follower"),
        None,
        Some(&added),
    );
    assert!(
        !plane_started(&covering, deadline),
        "a node whose own leaf a wildcard makes valid for other members started its plane"
    );
    // It refused to follow under that leaf and exited.
    assert!(
        !covering
            .wait_for_exit(Duration::from_secs(30))
            .unwrap()
            .status
            .success()
    );

    let mut follower = spawn_held(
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
    let mut second = spawn_held(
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
    let mut second = spawn_held(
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
    let mut second = spawn_held(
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
            // Not listening yet, or listening with its plane running before
            // its generation serves, which refuses a frontier report
            // (ADR-0393 Amendment 1 decision 4).
            Outcome::Refused => {}
            outcome if outcome == refused_as(ControlRpcRefusalV1::Unavailable) => {}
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
    // CPC-022 as ADR-0393 Amendment 1 words it: no control RPC reads a
    // bearer credential, so a presented one changes no outcome. A member's
    // leaf without a credential, with one never issued, or with an
    // application credential, is answered as with the replication credential.
    for token in [None, Some("not-a-token"), Some(application.as_str())] {
        assert!(
            matches!(
                call!(node_2, token, 2, 1).await,
                Outcome::Answered(control_frontier_report_response_v1::Result::Report(_))
            ),
            "the sender's leaf, credential {token:?}"
        );
        for (leaf, what) in [
            (node(3), "another member's leaf"),
            (&certificates.wildcard, "a wildcard leaf"),
        ] {
            assert_eq!(
                call!(Some(leaf), token, 2, 1).await,
                refused_as(ControlRpcRefusalV1::NotMember),
                "{what}, credential {token:?}"
            );
        }
    }
    // The deadline comes before authentication: a request already past it is
    // refused as DEADLINE_EXCEEDED.
    assert_eq!(
        status_without_credential(
            &certificates,
            1,
            cluster(1),
            node(2),
            Some("0n"),
            report_request(2, 1).encode_to_vec(),
        )
        .await,
        tonic::Code::DeadlineExceeded
    );
    // Authentication is the leaf alone: a request under a valid leaf and no
    // credential passes it, and one over the method's limit is refused by
    // that bound (the decoder's message-size limit), never as
    // unauthenticated.
    assert_eq!(
        status_without_credential(
            &certificates,
            1,
            cluster(1),
            node(2),
            None,
            vec![0x0a; 4 * ControlRpcMethodV1::FrontierReport.max_request_bytes()],
        )
        .await,
        tonic::Code::OutOfRange
    );
    // The application listener does not serve the control service.
    assert_eq!(
        status_on_application_listener(&fixture, "primary").await,
        tonic::Code::Unimplemented
    );
    // A leaf valid at its connection's handshake but expired by the time of
    // a later request on that connection is refused as unauthenticated.
    let short_lived = {
        let not_after = now() + 5;
        let issued = issue_member_leaf(
            &SystemRandom::new(),
            &certificates.authority,
            &TlsServerIdentity::parse(&identity(2)).unwrap(),
            now() - 60,
            not_after,
        )
        .unwrap();
        (write(&fixture, "short-lived", &issued), not_after)
    };
    let channel = connect(&certificates, 1, cluster(1), Some(&short_lived.0))
        .await
        .expect("a handshake while the leaf is valid");
    assert!(matches!(
        report_on(channel.clone(), Some(&replication), 2, 1).await,
        Outcome::Answered(control_frontier_report_response_v1::Result::Report(_))
    ));
    // Wait on the clock, not a timer: until the leaf's notAfter has passed.
    let mut clock = tokio::time::interval(Duration::from_millis(100));
    while now() <= short_lived.1 {
        assert!(
            Instant::now() < deadline,
            "the short-lived leaf never expired"
        );
        clock.tick().await;
    }
    assert_eq!(
        report_on(channel, Some(&replication), 2, 1).await,
        Outcome::Status(tonic::Code::Unauthenticated)
    );
    // A leaf names only the member its one exact name records; a leaf
    // valid for more than 90 days names nobody.
    for (leaf, sender, what) in [
        (node(3), 2, "another member's leaf"),
        (&certificates.wildcard, 2, "a wildcard leaf"),
        (&certificates.common_name_only, 2, "a common-name-only leaf"),
        (&certificates.two_members, 2, "a leaf naming two members"),
        (
            &certificates.own_and_wildcard,
            2,
            "a leaf naming the sender and a wildcard covering the others",
        ),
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

fn fresh_request_id() -> Vec<u8> {
    riffdb_client_rust::generate_request_id()
        .unwrap()
        .into_bytes()
        .to_vec()
}

fn follower_target(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    hold: [u8; 16],
) -> v1::ReplicationFollowerTarget {
    v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: hold.to_vec(),
    }
}

/// Registers `hold` with a budget of `budget` sequences; returns its
/// registration generation.
async fn register_hold(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &riffdb_client_rust::CallMetadata,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    hold: [u8; 16],
    budget: u64,
) -> u64 {
    let Some(v1::register_follower_response::Result::Receipt(receipt)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: fresh_request_id(),
                target: Some(follower_target(lineage, hold)),
                hold_budget_sequences: budget,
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

fn append_replication(fixture: &Fixture, name: &str, section: &str) {
    let config = fixture.config(name);
    let mut document = std::fs::read_to_string(&config).unwrap();
    document.push_str("\n[server.replication]\n");
    document.push_str(section);
    std::fs::write(config, document).unwrap();
}

/// Returns once the primary releases an application write under a quorum of
/// one: the write's same-key retry is answered only once a follower
/// acknowledged it, so its success is the acknowledgement evidence.
async fn await_quorum_acknowledged_write(
    fixture: &Fixture,
    application: &riffdb_client_rust::CallMetadata,
    deadline: Instant,
) {
    await_quorum_acknowledged_probe(fixture, application, 0x5a, deadline).await;
}

/// As `await_quorum_acknowledged_write`, with a fresh write per `probe`.
async fn await_quorum_acknowledged_probe(
    fixture: &Fixture,
    application: &riffdb_client_rust::CallMetadata,
    probe: u32,
    deadline: Instant,
) {
    use riffdb_ticketdesk::*;
    let mut client = TicketDeskClient::new(
        within(
            deadline,
            || format!("connecting for probe {probe:02x}"),
            fixture.application_client(),
        )
        .await,
        application.clone(),
        riffdb_client_rust::AttemptBudget::new(2).unwrap(),
    );
    let mut organization_bytes = [u8::try_from(probe & 0xff).unwrap(); 16];
    if probe > u32::from(u8::MAX) {
        organization_bytes[12..16].copy_from_slice(&probe.to_be_bytes());
    }
    let organization_id = riffdb_app_baseline_core::format_uuid(organization_bytes);
    let idempotency_key = if probe == 0x5a {
        "acknowledgement-probe".to_owned()
    } else {
        format!("acknowledgement-probe-{probe:02x}")
    };
    let mut last = None;
    let mut attempts = 0_u32;
    loop {
        attempts += 1;
        let attempt = within(
            deadline,
            || format!("probe {probe:02x}, attempt {attempts}, after {last:?}"),
            client.create_organization(CreateOrganizationInput {
                name: "acknowledgement probe".into(),
                organization_id: organization_id.clone(),
                idempotency_key: idempotency_key.clone(),
            }),
        )
        .await;
        match attempt {
            Ok(result) => {
                assert!(matches!(
                    result.outcome,
                    CreateOrganizationOutcome::Created { .. }
                ));
                return;
            }
            Err(error) => {
                assert!(
                    matches!(
                        &error,
                        riffdb_client_rust::ApplicationClientError::Client(
                            riffdb_client_rust::ClientError::OutcomeUnknown(_)
                        )
                    ) || matches!(
                        &error,
                        riffdb_client_rust::ApplicationClientError::Client(client)
                            if matches!(
                                client.public_error().map(|public| public.kind()),
                                Some(
                                    riffdb_errors::PublicErrorKind::OutcomeUnknown
                                        | riffdb_errors::PublicErrorKind::StorageUnavailable
                                )
                            ) || matches!(
                                client.application_error().map(|error| error.code()),
                                Some(
                                    riffdb_errors::ApplicationErrorCode::OutcomeUnknown
                                        | riffdb_errors::ApplicationErrorCode::StorageUnavailable
                                )
                            )
                    ),
                    "unexpected probe failure: {error:?}"
                );
                last = Some(error);
            }
        }
        assert!(
            Instant::now() < deadline,
            "probe {probe:02x} was never released after {attempts} attempts; last answer {last:?}"
        );
    }
}

/// The primary's replication health component, read with the operator
/// credential, and the registered-follower count the Statistics RPC reports.
async fn replication_health_and_statistics(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &riffdb_client_rust::CallMetadata,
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

/// With voters in the control plane's applied membership, the primary's
/// replication health counts registered followers, acknowledgement, lag and
/// budget degradation over the voters' registrations only, while Statistics
/// report every registration (ADR-0377, voter-scoped operational health).
/// The voters are the control-plane voter configuration (ADR-0387 decision
/// 8): the primary, node 1, and the follower, node 2, whose member record
/// carries its registration hold. A registration that is no member's never
/// connects and is over its budget; it degrades health only while no
/// control plane names the voters.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_health_counts_degraded_registrations_over_the_configured_voters() {
    const VOTER: [u8; 16] = [0x01; 16];
    const NON_VOTER: [u8; 16] = [0x74; 16];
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
    // The non-voter may trail the application head by one sequence; the
    // workload's application commits exhaust that budget.
    register_hold(&mut client, &admin, lineage, NON_VOTER, 1).await;
    workload::deploy(&mut client, &admin).await;
    workload::run(&fixture, &mut client, &admin).await;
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

    // Without a control plane every registration counts, so the degraded
    // non-voter degrades replication health.
    let (component, registered) = replication_health_and_statistics(&mut client, &admin).await;
    assert_eq!(registered, Some(2));
    assert_eq!(
        component.status,
        v1::HealthComponentStatus::Degraded as i32,
        "without voters every registration counts: {component:?}"
    );
    assert_eq!(
        component
            .replication
            .and_then(|counters| counters.registered_followers),
        Some(2)
    );
    drop(client);
    stop(&mut primary);

    // Persist the non-voter's degradation while the primary is stopped, so no
    // maintenance write moves the tail after the acknowledgement evidence. The
    // running primary's maintenance worker may have recorded it already.
    {
        use riffdb_storage_api::{
            ReplicationRegistrationMaintenancePort,
            ReplicationRegistrationMaintenanceResultV1 as Maintenance,
        };
        let ports = open_primary(&fixture.database("primary"));
        let mut settled = false;
        for _ in 0..8 {
            match ports
                .maintain_replication_registration(support::now())
                .unwrap()
            {
                Maintenance::Idle => {
                    settled = true;
                    break;
                }
                Maintenance::HealthRecorded(_) => {}
                Maintenance::Expired(_) => panic!("no registration carries an expiry"),
            }
        }
        assert!(settled, "registration maintenance must settle");
    }

    // The follower acknowledges the application head; a write released
    // under a quorum of one over every registration proves it.
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 500\n",
    );
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    stop(&mut follower);
    stop(&mut primary);

    // Both nodes restart in one control group of two voters: the primary,
    // node 1, and the follower, node 2, recorded with its hold. The
    // non-voter is no member.
    let database = hex(lineage.database_id().as_bytes());
    let record = |id: u64| format!("{id}@https://127.0.0.1:{}", cluster(id));
    let held = format!("{}#{}", record(2), hex(&VOTER));
    let members = format!("{},{held}", record(1));
    let added = format!("{};voter:{},learner:{held}", hex(&CLUSTER), record(1));
    let node = |id: u64| &certificates.nodes[usize::try_from(id - 1).unwrap()];
    // A member streams from the designee's cluster listener (CPC-024),
    // never from a configured source (ADR-0414 Amendment 1 decision 4).
    fixture.remove_source("follower");
    // The replicated policy is the configured quorum of one: a configuration
    // that disagreed with it would refuse to start (annex 4.8).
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
    // The seed's designation stepped its epoch after the voter last
    // acknowledged; a write released under the quorum of one proves the voter
    // acknowledged the stepped tail before these reads.
    await_quorum_acknowledged_probe(&fixture, &application, 0x5b, deadline).await;

    let mut client = fixture.client("primary").await;
    let (component, registered) = replication_health_and_statistics(&mut client, &admin).await;
    // Statistics count every retained registration; health counts the
    // voters' only. The non-voter trails the application head by the whole
    // workload, so any count that included it would show that lag.
    assert_eq!(registered, Some(2));
    let counters = component.replication.expect("replication counters");
    assert_eq!(
        counters.registered_followers,
        Some(1),
        "health must count the voter population: {component:?}"
    );
    assert_eq!(
        counters.application_lag_sequences,
        Some(0),
        "the degraded non-voter's lag must not be counted: {component:?}"
    );
    // The voter acknowledged the tail before these reads; the reads' own
    // service audit records can leave it a few administration sequences
    // behind. Health is then exactly the voter's verdict: degraded by that lag
    // alone, never by the non-voter's exhausted budget.
    let administration_lag = counters
        .administration_lag_sequences
        .expect("administration lag over the acknowledging voter");
    assert!(
        administration_lag <= 4,
        "only the reads' own audit can trail the voter: {component:?}"
    );
    let expected = if administration_lag == 0 {
        v1::HealthComponentStatus::Healthy
    } else {
        v1::HealthComponentStatus::Degraded
    };
    assert_eq!(
        component.status, expected as i32,
        "a degraded non-voter must not degrade health: {component:?}"
    );
    drop(client);
    stop(&mut follower);
    stop(&mut seed);
}

/// ADR-0403 decisions 3 and 5: a fresh cluster's seed, the only voter,
/// designates itself `Continue` at the epoch base plus its first term, steps
/// its store to that epoch with one receipt at the designation's anchor, and
/// only then admits a write, which commits at that epoch.
// req: CPC-027
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_init_admits_the_first_write_at_base_plus_one() {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let port = fixture.reserve_port();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    // The control plane's peers authenticate with the replication credential.
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    workload::deploy(&mut client, &admin).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 42).await,
        )
        .unwrap(),
    );
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!("1@https://127.0.0.1:{}", port.port());
    let mut seed = spawn(
        &fixture,
        &certificates,
        &certificates.nodes[0],
        "primary",
        1,
        port.port(),
        None,
        Some((database.as_str(), members.as_str())),
        None,
    );
    expect_line(&seed, &format!("{OBSERVED}\tformed\t1"), deadline);
    // Refused until the step: then admitted and committed.
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    stop(&mut seed);

    // The fixture's epoch base is 1 and a fresh group's first term is 1.
    let stepped = open_primary(&fixture.database("primary"))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert_eq!(lineage.leadership_epoch().get(), 1);
    assert_eq!(stepped.leadership_epoch().get(), 2, "base plus one");
    assert!(
        lineage.continues_into(stepped),
        "the step keeps the incarnation"
    );
}

/// A seed, its group's only voter, designates itself and admits writes before
/// its group forms: its other member never starts, so formation never
/// promotes it, yet the seed's first term designates the seed `Continue`,
/// steps its store and releases a write (ADR-0403 decisions 3 and 4).
// req: CPC-027
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seed_is_designated_and_admits_writes_before_its_group_forms() {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    workload::deploy(&mut client, &admin).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, 43).await,
        )
        .unwrap(),
    );
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!(
        "1@https://127.0.0.1:{},2@https://127.0.0.1:{}",
        ports[0].port(),
        ports[1].port()
    );
    let mut seed = spawn(
        &fixture,
        &certificates,
        &certificates.nodes[0],
        "primary",
        1,
        ports[0].port(),
        None,
        Some((database.as_str(), members.as_str())),
        None,
    );
    loop {
        let line = expect_line(&seed, OBSERVED, deadline);
        assert!(
            !line.starts_with(&format!("{OBSERVED}\tformed")),
            "the group formed without its second member: {line}"
        );
        if line == format!("{OBSERVED}\tdesignation\t1\tDesignated") {
            break;
        }
    }
    await_quorum_acknowledged_probe(&fixture, &application, 0x5c, deadline).await;
    stop(&mut seed);
    let stepped = open_primary(&fixture.database("primary"))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert_eq!(
        stepped.leadership_epoch().get(),
        2,
        "base plus the first term"
    );
}

/// A deployment without a control plane has no control store, Raft task or
/// lease check (ADR-0387 decision 13): the daemon able to host one, started
/// without one configured, creates no `<database>.control.redb`, never starts
/// a control plane, and admits and releases every write without a lease,
/// although no lease is ever credited.
// req: CPC-014
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deployment_without_a_control_plane_has_no_control_store_raft_task_or_lease_check() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log("primary"))
        .arg("--config")
        .unwrap()
        .arg(fixture.config("primary"))
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap();
    let mut primary = ChildProcessController::spawn(&spec).unwrap();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    expect_line(&primary, "riffdbd-ready-v1\t", deadline);
    let mut client = fixture.client("primary").await;
    // Every write is admitted and released: no lease check runs.
    workload::deploy(&mut client, &admin).await;
    let head = workload::run(&fixture, &mut client, &admin).await;
    assert!(head > 0, "the workload committed nothing");
    // No control store beside the database.
    let control = riffdb_storage_redb::control_store_path(&fixture.database("primary"));
    assert!(
        !control.exists(),
        "a control store exists without a control plane: {}",
        control.display()
    );
    let entries = std::fs::read_dir(fixture.data_directory("primary"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".control.redb"))
        .collect::<Vec<_>>();
    assert!(entries.is_empty(), "control stores: {entries:?}");
    drop(client);
    stop(&mut primary);
    // No control-plane task ran: the fixture daemon prints a line when a
    // configured plane starts or fails, and every line it printed until it
    // exited has been read without one.
    loop {
        match primary.wait_for_readiness(OBSERVED, GROUP_TIMEOUT) {
            Ok(line) => panic!("a control plane ran: {line}"),
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(ChildProcessError::ReadinessDisconnected) => break,
            Err(error) => panic!("reading the exited daemon's output: {error:?}"),
        }
    }
    assert!(!control.exists());
}

/// Replaces the `[server.replication]` section `append_replication` wrote
/// for `name`, if any, with `section`, or removes it when `section` is
/// empty.
fn replace_replication(fixture: &Fixture, name: &str, section: &str) {
    let config = fixture.config(name);
    let mut document = std::fs::read_to_string(&config).unwrap();
    if let Some(start) = document.find("\n[server.replication]\n") {
        document.truncate(start);
    }
    std::fs::write(&config, document).unwrap();
    if !section.is_empty() {
        append_replication(fixture, name, section);
    }
}

/// Reads `process`'s lines until its failure line, which it returns once the
/// refused daemon has exited unsuccessfully of its own accord, failing if it
/// becomes ready first or at `deadline`. A refused daemon holds its data
/// directory until it exits, so the next daemon started on that directory
/// must not race its shutdown.
fn expect_refused_start(mut process: ChildProcessController, deadline: Instant) -> String {
    let line = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "the daemon neither started nor failed"
        );
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line.starts_with("riffdbd-test-failure-v1") => break line,
            Ok(line) => assert!(
                !line.starts_with("riffdbd-ready-v1"),
                "the daemon started: {line}"
            ),
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(error) => panic!("waiting for the refusal: {error:?}"),
        }
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    let exit = process
        .wait_for_exit(remaining)
        .unwrap_or_else(|error| panic!("the refused daemon did not exit: {error:?}"));
    assert!(
        !exit.status.success(),
        "a refused daemon exited successfully"
    );
    line
}

/// ADR-0387 decision 11: a control plane governs exactly the one database it
/// names, and a member never starts without it. A plane naming a database
/// this configuration does not hold is refused before any control store is
/// created; a node whose database has a control store beside it but which is
/// started with no control plane is refused before it serves, so it never
/// admits a write without a lease or vote fence. Both are typed
/// configuration errors.
// req: CPC-014
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_plane_governs_only_its_database_and_a_member_never_starts_without_it() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let port = fixture.reserve_port();
    let deadline = Instant::now() + 3 * GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!("1@https://127.0.0.1:{}", port.port());
    let control = riffdb_storage_redb::control_store_path(&fixture.database("primary"));
    let seed = |environment: &[(&str, &str)]| {
        let mut spec = spec(
            &fixture,
            &certificates,
            &certificates.nodes[0],
            "primary",
            1,
            port.port(),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        );
        for (key, value) in environment {
            spec = spec.env(key, value).unwrap();
        }
        ChildProcessController::spawn(&spec).unwrap()
    };

    // A plane naming another database: refused, and nothing created.
    let refused = seed(&[("RIFFDB_TEST_CONTROL_DATABASE", "other")]);
    assert_eq!(
        expect_refused_start(refused, deadline),
        "riffdbd-test-failure-v1\tkind=config reason=control_plane_database"
    );
    assert!(
        !control.exists(),
        "the refused plane created its control store"
    );

    // The plane naming this database forms and creates its store.
    let mut member = seed(&[]);
    expect_formed_and_designated(&member, 1, deadline);
    stop(&mut member);
    assert!(control.exists());

    // Started again with no control plane: refused before it serves.
    let plain = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log("primary"))
        .arg("--config")
        .unwrap()
        .arg(fixture.config("primary"))
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap();
    let unplanned = ChildProcessController::spawn(&plain).unwrap();
    assert_eq!(
        expect_refused_start(unplanned, deadline),
        "riffdbd-test-failure-v1\tkind=config reason=control_store_without_control_plane"
    );
    assert!(control.exists(), "the refusal changed nothing");
}

/// ADR-0387 decision 9 and annex 4.8, REP-006: under a control plane the
/// acknowledgement mode and K are the replicated policy's, never the server
/// configuration's, and a configured mode or count that disagrees with it
/// refuses start with a typed configuration error, before any control store
/// is created. Configured `local` under a replicated `quorum:1:auto`, and a
/// configured K of 1 under a replicated K of 2, are both refused; a node
/// whose configuration names the replicated policy, or names no mode at all,
/// starts; and once the store has applied its policy, a restart whose
/// configuration now disagrees is refused by the applied state.
// req: REP-006, CPC-016
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_configured_acknowledgement_disagreeing_with_the_replicated_policy_refuses_start() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let port = fixture.reserve_port();
    let deadline = Instant::now() + 3 * GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!("1@https://127.0.0.1:{}", port.port());
    let control = riffdb_storage_redb::control_store_path(&fixture.database("primary"));
    let seed = |policy: &str| {
        ChildProcessController::spawn(
            &spec(
                &fixture,
                &certificates,
                &certificates.nodes[0],
                "primary",
                1,
                port.port(),
                None,
                Some((database.as_str(), members.as_str())),
                None,
            )
            .env("RIFFDB_TEST_CONTROL_POLICY", policy)
            .unwrap(),
        )
        .unwrap()
    };
    let refusal = "riffdbd-test-failure-v1\tkind=config reason=control_plane_policy_disagrees";
    for (section, policy, case) in [
        (
            "commit_acknowledgement = \"local\"\n",
            "quorum:1:auto",
            "configured local under a replicated quorum of one",
        ),
        (
            "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\n",
            "quorum:2",
            "configured K = 1 under a replicated K = 2",
        ),
    ] {
        replace_replication(&fixture, "primary", section);
        let refused = seed(policy);
        assert_eq!(expect_refused_start(refused, deadline), refusal, "{case}");
        assert!(!control.exists(), "{case} created the control store");
    }

    // A configuration naming the replicated policy starts, as does one that
    // names no mode, which claims nothing.
    replace_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 2\n",
    );
    let mut agreeing = seed("quorum:2");
    expect_formed_and_designated(&agreeing, 1, deadline);
    stop(&mut agreeing);
    replace_replication(&fixture, "primary", "");
    let mut silent = seed("quorum:2");
    expect_formed_and_designated(&silent, 1, deadline);
    stop(&mut silent);
    assert!(control.exists());

    // The store has applied quorum:2 by now; a configuration that disagrees
    // with it is refused whatever the seed setting says.
    replace_replication(&fixture, "primary", "commit_acknowledgement = \"local\"\n");
    let restarted = seed("local");
    assert_eq!(expect_refused_start(restarted, deadline), refusal);
}
