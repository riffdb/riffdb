//! The process-held control endpoint (ADR-0393 Amendment 1, CPC-031) over
//! real daemons: three voters under a quorum policy with automatic failover,
//! production durability. A member serves the member-to-member control RPCs
//! from an endpoint its process holds, authorised by its member leaf and the
//! membership alone, whatever its data generation is doing; a presented
//! credential changes nothing; every other surface keeps its credential
//! checks; and a member without a serving generation never leads.
//!
//! A follower's generation is taken offline by the fixture: its restart
//! request (`RIFFDB_TEST_GENERATION_RESTART`) ends the follower's receiver,
//! the daemon quarantines the generation (its graph stopped and unbound from
//! the plane), the maintenance hold (`RIFFDB_TEST_MAINTENANCE_HOLD`) keeps it
//! there while its file exists, and the generation then restarts over the
//! same store. Every wait reads the daemons' own observation
//! lines or typed answers within a deadline.
// req: CPC-031

use super::failover::{Voters, await_designee, name, released_on};
use super::*;

/// The frontier report request every probe sends, from `sender` to
/// `target` on `target`'s cluster listener under `leaf`, with `token` as a
/// bearer credential when given.
async fn report(
    voters: &Voters,
    leaf: Option<&Leaf>,
    token: Option<&str>,
    sender: u64,
    target: u64,
) -> Outcome {
    frontier_report(
        &voters.certificates,
        target,
        voters.cluster(target),
        leaf,
        token,
        sender,
        target,
    )
    .await
}

fn leaf(voters: &Voters, id: u64) -> &Leaf {
    &voters.certificates.nodes[usize::try_from(id - 1).unwrap()]
}

/// The vote term node `target`'s report carries, asked by member `sender`
/// with no credential; retried while the node does not answer one.
async fn vote_term(voters: &Voters, sender: u64, target: u64, deadline: Instant) -> u64 {
    let mut last = None;
    loop {
        assert!(
            Instant::now() < deadline,
            "node {target} never reported; last {last:?}"
        );
        match report(voters, Some(leaf(voters, sender)), None, sender, target).await {
            Outcome::Answered(control_frontier_report_response_v1::Result::Report(report)) => {
                return report.vote_term;
            }
            other => last = Some(other),
        }
        tokio::task::yield_now().await;
    }
}

fn maintenance_hold(voters: &Voters) -> PathBuf {
    voters.fixture.root().join("maintenance.hold")
}

fn restart_request(voters: &Voters) -> PathBuf {
    voters.fixture.root().join("generation.restart")
}

/// Takes follower `id`'s generation offline: its receiver ends, the
/// generation is quarantined (graph stopped, unbound from the plane) and
/// held there until [`release_offline`]. A follower refuses offline backup
/// and restore (`FollowerMode`), so the fixture's restart stands in for the
/// maintenance run a primary would do.
async fn hold_offline(voters: &Voters, id: u64, deadline: Instant) {
    std::fs::write(maintenance_hold(voters), b"").unwrap();
    std::fs::write(restart_request(voters), b"").unwrap();
    expect_line(
        voters.node(id),
        &format!("{OBSERVED}\tmaintenance-held"),
        deadline,
    );
}

/// Releases the hold and waits until follower `id`'s generation restarted
/// over its store.
async fn release_offline(voters: &Voters, id: u64, deadline: Instant) {
    std::fs::remove_file(restart_request(voters)).unwrap();
    std::fs::remove_file(maintenance_hold(voters)).unwrap();
    expect_line(
        voters.node(id),
        &format!("{OBSERVED}\tfollower-restarted\tOk(())"),
        deadline,
    );
}

fn held_environment(voters: &Voters) -> [(&'static str, String); 2] {
    [
        (
            "RIFFDB_TEST_MAINTENANCE_HOLD",
            maintenance_hold(voters).to_str().unwrap().to_owned(),
        ),
        (
            "RIFFDB_TEST_GENERATION_RESTART",
            restart_request(voters).to_str().unwrap().to_owned(),
        ),
    ]
}

/// A follower's offline maintenance and its generation's restart: the
/// follower's control RPCs, sent with no bearer credential, are answered
/// throughout (its frontier report refused in band as `Unavailable` while no
/// generation serves), and the leader's term and the follower's vote epoch
/// are unchanged across it. RED before Amendment 1: a control RPC without a
/// credential was refused `UNAUTHENTICATED`, and an offline generation's
/// endpoint `UNAVAILABLE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_keeps_answering_peers_while_its_generation_is_offline() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(51).await;
    let held = held_environment(&voters);
    let held = held.each_ref().map(|(key, value)| (*key, value.as_str()));
    voters
        .form_each(&[], [held.as_slice(), &[]], deadline)
        .await;
    let leader_term = vote_term(&voters, 2, 1, deadline).await;
    let follower_term = vote_term(&voters, 1, 2, deadline).await;
    hold_offline(&voters, 2, deadline).await;

    // Offline: answered in band, with or without a credential.
    for token in [None, Some("not-a-token")] {
        assert_eq!(
            report(&voters, Some(leaf(&voters, 1)), token, 1, 2).await,
            refused_as(ControlRpcRefusalV1::Unavailable),
            "an offline generation's report, credential {token:?}"
        );
    }
    // The leader keeps its quorum and term while node 2 is offline.
    assert!(!released_on(&voters, 1, 0x80, deadline).await.replayed);
    assert_eq!(vote_term(&voters, 3, 1, deadline).await, leader_term);

    release_offline(&voters, 2, deadline).await;
    assert_eq!(vote_term(&voters, 1, 2, deadline).await, follower_term);
    assert_eq!(vote_term(&voters, 2, 1, deadline).await, leader_term);
    assert!(!released_on(&voters, 1, 0x81, deadline).await.replayed);
}

/// A voter in offline maintenance when the leader is killed never leads and
/// never receives a transfer; the other survivor leads, finds no majority of
/// reports, keeps its term without handing over, and designation completes
/// once the offline voter serves again. RED before Amendment 1: the offline
/// voter, deaf to its peers but still campaigning, won the election.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_without_a_serving_generation_never_leads() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(52).await;
    let held = held_environment(&voters);
    let held = held.each_ref().map(|(key, value)| (*key, value.as_str()));
    voters
        .form_each(&[], [held.as_slice(), &[]], deadline)
        .await;
    hold_offline(&voters, 2, deadline).await;
    voters.kill(1);

    // Until node 3 has led and failed a designation attempt for want of
    // reports, node 2 neither leads nor is handed leadership.
    let mut led = false;
    let mut failed = false;
    while !(led && failed) {
        assert!(Instant::now() < deadline, "node 3 never led and failed");
        for id in [2, 3] {
            let Seen::Line(line) =
                super::failover::seen(voters.node(id), Duration::from_millis(50))
            else {
                continue;
            };
            assert_ne!(
                line,
                format!("{OBSERVED}\tleader\t2"),
                "an offline voter led"
            );
            assert!(!line.contains("\ttransferred\t"), "node {id}: {line}");
            if id == 3 && line == format!("{OBSERVED}\tleader\t3") {
                led = true;
            }
            if id == 3
                && led
                && line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                && line.ends_with("\tFailed")
            {
                failed = true;
            }
            assert!(
                !(line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                    && line.ends_with("\tDesignated")),
                "designated without a majority of reports: node {id}: {line}"
            );
        }
    }

    release_offline(&voters, 2, deadline).await;
    let (designee, _) = await_designee(&voters, None, deadline);
    assert!(
        !released_on(&voters, designee, 0x82, deadline)
            .await
            .replayed
    );
}

use super::failover::Seen;

/// While a follower's generation is offline, its endpoint answers a valid
/// member and refuses, whatever credential is presented, a caller that is
/// not a member as `NOT_MEMBER`, a foreign-CA or expired leaf at the
/// handshake, and a leaf that expired after its handshake as
/// `UNAUTHENTICATED`; a member stream with a valid leaf and an invalid
/// credential is still refused on the serving primary. Each refusal is
/// counted, with no identity, by the process's loopback metrics. A configured
/// revocation list is not exercised: no member revocation-list configuration
/// exists in this tree yet (CPC-025).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_revoked_foreign_or_expired_peer_is_refused_while_the_generation_is_offline() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(53).await;
    // Node 1, the primary, serves its loopback metrics.
    let metrics = voters.fixture.reserve_port();
    let config = voters.fixture.config(name(1));
    let document = std::fs::read_to_string(&config).unwrap().replacen(
        "[server]\n",
        &format!(
            "[server]\nmetrics_listen = \"127.0.0.1:{}\"\n",
            metrics.port()
        ),
        1,
    );
    std::fs::write(&config, document).unwrap();
    let held = held_environment(&voters);
    let held = held.each_ref().map(|(key, value)| (*key, value.as_str()));
    voters
        .form_each(&[], [held.as_slice(), &[]], deadline)
        .await;
    // A leaf for node 1, valid for a few seconds only.
    let short_lived = {
        let not_after = now() + 5;
        let issued = issue_member_leaf(
            &SystemRandom::new(),
            &voters.certificates.authority,
            &TlsServerIdentity::parse(&identity(1)).unwrap(),
            now() - 60,
            not_after,
        )
        .unwrap();
        (write(&voters.fixture, "short-lived", &issued), not_after)
    };
    hold_offline(&voters, 2, deadline).await;
    let channel = connect(
        &voters.certificates,
        2,
        voters.cluster(2),
        Some(&short_lived.0),
    )
    .await
    .expect("a handshake while the leaf is valid");
    let primary_channel = connect(
        &voters.certificates,
        1,
        voters.cluster(1),
        Some(&short_lived.0),
    )
    .await
    .expect("a handshake while the leaf is valid");

    for token in [None, Some("not-a-token")] {
        assert_eq!(
            report(&voters, Some(leaf(&voters, 1)), token, 1, 2).await,
            refused_as(ControlRpcRefusalV1::Unavailable),
            "a member is answered, credential {token:?}"
        );
        assert_eq!(
            report(&voters, Some(leaf(&voters, 1)), token, 99, 2).await,
            refused_as(ControlRpcRefusalV1::NotMember),
            "no member, credential {token:?}"
        );
        assert_eq!(
            report(&voters, Some(leaf(&voters, 3)), token, 1, 2).await,
            refused_as(ControlRpcRefusalV1::NotMember),
            "another member's leaf, credential {token:?}"
        );
        for (refused, what) in [
            (&voters.certificates.foreign, "a leaf of another CA"),
            (&voters.certificates.expired, "an expired leaf"),
        ] {
            assert_eq!(
                report(&voters, Some(refused), token, 1, 2).await,
                Outcome::Refused,
                "{what}, credential {token:?}"
            );
        }
    }
    let mut clock = tokio::time::interval(Duration::from_millis(100));
    while now() <= short_lived.1 {
        assert!(Instant::now() < deadline, "the leaf never expired");
        clock.tick().await;
    }
    assert_eq!(
        report_on(channel, None, 1, 2).await,
        Outcome::Status(tonic::Code::Unauthenticated),
        "a leaf expired since its handshake"
    );

    // Every other surface keeps its credential checks: node 2's stream on
    // the serving primary's cluster listener, under node 2's own leaf, with
    // a credential the primary never issued.
    let primary = connect(
        &voters.certificates,
        1,
        voters.cluster(1),
        Some(leaf(&voters, 2)),
    )
    .await
    .expect("a member's connection");
    assert!(
        matches!(
            super::member_streams::open(
                primary,
                "not-a-token",
                super::member_streams::bootstrap(voters.lineage, super::failover::hold(2)),
            )
            .await,
            super::member_streams::Opened::Refused(_)
        ),
        "a member stream without a valid credential is refused"
    );

    release_offline(&voters, 2, deadline).await;
    assert!(matches!(
        report(&voters, Some(leaf(&voters, 1)), None, 1, 2).await,
        Outcome::Answered(control_frontier_report_response_v1::Result::Report(_))
    ));

    // Each refusal is counted by refusal and method, with no identity in the
    // text. Node 1, whose metrics the test scrapes, is sent four NOT_MEMBER
    // frontier reports and one under a leaf expired since its handshake.
    for token in [None, Some("not-a-token")] {
        for (leaf, sender) in [(leaf(&voters, 2), 99), (leaf(&voters, 3), 2)] {
            assert_eq!(
                report(&voters, Some(leaf), token, sender, 1).await,
                refused_as(ControlRpcRefusalV1::NotMember)
            );
        }
    }
    assert_eq!(
        report_on(primary_channel, None, 2, 1).await,
        Outcome::Status(tonic::Code::Unauthenticated)
    );
    let exposition = scrape(metrics.port(), deadline).await;
    let count = |refusal: &str, method: &str| {
        let series = format!(
            "riffdb_control_rpc_refusals_total{{refusal=\"{refusal}\",method=\"{method}\"}} "
        );
        exposition
            .lines()
            .find_map(|line| line.strip_prefix(series.as_str()))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("no {series} in the exposition"))
    };
    assert_eq!(count("not_member", "frontier_report"), 4);
    assert_eq!(count("unauthenticated", "frontier_report"), 1);
    assert_eq!(count("not_member", "vote"), 0);
    for id in [1, 2, 3] {
        assert!(
            !exposition.contains(&identity(id)),
            "an identity in the exposition"
        );
    }
}

/// One `GET /metrics` from the loopback metrics listener on `port`, retried
/// while the listener is not yet bound.
async fn scrape(port: u16, deadline: Instant) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    loop {
        assert!(
            Instant::now() < deadline,
            "the metrics listener never answered"
        );
        let Ok(mut stream) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
            tokio::task::yield_now().await;
            continue;
        };
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        within(
            deadline,
            || "the metrics response".to_owned(),
            stream.read_to_end(&mut response),
        )
        .await
        .unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        return response;
    }
}
