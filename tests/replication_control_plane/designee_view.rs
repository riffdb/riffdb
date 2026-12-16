//! ADR-0414 Amendment 4: a member answers a member stream as the designee
//! (it serves) or `NOT_DESIGNEE` only while it knows the current leader in
//! its vote's term and its applied latest designation was made in that term;
//! otherwise it answers `UNAVAILABLE`, which a joiner retries rather than
//! taking its join file for stale.
// req: CPC-030

use super::failover::{LEARNER, Seen, Voters, await_designee, hold, name, released_on, seen};
use super::member_streams::{Opened, bootstrap, open};
use super::*;
use riffdb_service::ReplicationFailure;

/// Node `id`'s whole directory lost: its data directory and its backup root,
/// which holds the join marker (ADR-0414 decision 4(d)). A node restored
/// without its marker is an empty joiner, not a store lost under a marker.
pub(super) fn lose_node(voters: &Voters, id: u64) {
    let database = voters.fixture.database(name(id));
    for directory in [
        database.parent().unwrap().to_path_buf(),
        voters.fixture.root().join(format!("{}-backups", name(id))),
    ] {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
        }
    }
}

/// Node `id`'s data directory emptied, keeping its control store, which
/// holds its applied designation.
pub(super) fn empty_store(voters: &Voters, id: u64) {
    let database = voters.fixture.database(name(id));
    let control = riffdb_storage_redb::control_store_path(&database);
    for entry in std::fs::read_dir(database.parent().unwrap()).unwrap() {
        let path = entry.unwrap().path();
        if path == control {
            continue;
        }
        if path.is_dir() {
            std::fs::remove_dir_all(&path).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
    }
}

/// After the primary dies, both survivors hold their apply of every entry of
/// the new term, the new `DesignatePrimary` among them, so each still
/// applies the dead primary's designation while its vote is in the new term.
/// An empty learner whose applied designation names the dead primary, and
/// which holds its own apply, starts from its file: the dead primary is unreachable, and each survivor answers
/// `UNAVAILABLE`, not `NOT_DESIGNEE`, so the joiner retries and reports the
/// stall (`RDB-LOG-0309`, `retry=true`, reason `unavailable`) instead of
/// refusing start as `JoinFileStale`. Released, the survivors apply the
/// designation, the designee promotes, and the joiner bootstraps from it,
/// attaches and holds a write the designee releases. Before the rule each
/// survivor answered `NOT_DESIGNEE` from the dead primary's designation and
/// the joiner refused start as stale.
// req: CPC-030, CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_joiner_retries_while_members_have_not_applied_the_new_designation() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(64).await;
    let apply = voters.fixture.root().join("apply.hold");
    let apply_path = apply.to_str().unwrap().to_owned();
    let round = voters.fixture.root().join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    // Start the learner genuinely empty before the control plane forms so it
    // never acknowledges an epoch-1 write before bootstrapping after the fork.
    empty_store(&voters, LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), first.clone()),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path),
    ];
    let held = [("RIFFDB_TEST_APPLY_HOLD", apply_path.as_str())];
    voters.form(&held, deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);

    // Kill the held empty learner before killing the primary; its control
    // store survives with zero acknowledged epoch-1 progress.
    voters.kill(LEARNER);
    std::fs::remove_file(&round).unwrap();
    // The survivors hold apply, and the primary dies.
    std::fs::write(&apply, b"").unwrap();
    voters.kill(1);
    for id in [2, 3] {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tapply-held"),
            deadline,
        );
    }

    // The joiner names the dead primary first, then each survivor.
    voters.start_logged(
        LEARNER,
        &[
            ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
            ("RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS", "500"),
            // Its own plane holds apply too, so it keeps naming the dead
            // primary first.
            ("RIFFDB_TEST_APPLY_HOLD", apply_path.as_str()),
        ],
    );
    let stalled = loop {
        assert!(
            Instant::now() < deadline,
            "the joiner never reported its stall"
        );
        match seen(voters.node(LEARNER), Duration::from_millis(100)) {
            Seen::Line(line) => assert!(
                !line.starts_with("riffdbd-test-failure-v1")
                    && !line.starts_with("riffdbd-ready-v1"),
                "the joiner ended or served while no member had applied the designation: {line}"
            ),
            Seen::Exited => panic!("the joiner exited while no member had applied the designation"),
            Seen::Quiet => {}
        }
        if let Some(record) = voters.records(LEARNER, "RDB-LOG-0309").into_iter().next() {
            break record;
        }
    };
    assert_eq!(stalled["attributes"]["retry"], true, "{stalled}");
    assert_eq!(stalled["attributes"]["reason"], "unavailable", "{stalled}");

    // Released: a survivor is designated, promotes and serves the joiner.
    std::fs::remove_file(&apply).unwrap();
    let (designee, _) = await_designee(&voters, None, deadline);
    expect_line(voters.node(LEARNER), "riffdbd-ready-v1\t", deadline);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed);
    super::failover::applied_through(&voters, LEARNER, fresh.commit_sequence.unwrap(), deadline)
        .await;
    voters.stop(LEARNER);
    voters.stop(5 - designee);
    voters.stop(designee);
    let history = super::oracle::follower(&voters.fixture.database(name(LEARNER)))
        .journal_tail_history()
        .unwrap();
    assert!(history.lineage().history_incarnation() > voters.lineage.history_incarnation());
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the joiner holds the designee's released write"
    );
}

/// ADR-0414 Amendment 4 decision 3: a member restarted with its control
/// traffic cut, so the leader's appends cannot reach it, has no leader
/// contact since it started. Its applied designation names the live primary and its
/// persisted vote is that designation's term, but it answers a member's
/// bootstrap on its cluster listener `UNAVAILABLE`, not `NOT_DESIGNEE`. Once
/// the cut is lifted and the leader's append reaches it, it answers
/// `NOT_DESIGNEE` within a few heartbeats. Before the rule it answered
/// `NOT_DESIGNEE` while cut.
// req: CPC-030
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_member_answers_unavailable_until_a_leader_reaches_it() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(65).await;
    voters.form(&[], deadline).await;
    let cut = voters.fixture.root().join("control.cut");
    let cut_path = cut.to_str().unwrap().to_owned();
    voters.stop(3);
    // Let pre-participation RollbackCheck (ADR-0387 Amendment 10) complete
    // cleanly while cutting all Raft control RPCs so no leader Append reaches
    // node 3 after restart (ADR-0414 Amendment 4 decision 3).
    std::fs::write(&cut, b"after-rollback-check").unwrap();
    voters.start(3, &[("RIFFDB_TEST_CONTROL_CUT", cut_path.as_str())]);
    // Its follower generation serves from the designee its plane applies;
    // the data plane is not cut.
    expect_line(voters.node(3), "riffdbd-ready-v1\t", deadline);
    let replication =
        std::fs::read_to_string(voters.fixture.root().join("replication.token")).unwrap();
    let ask = || async {
        let channel = connect(
            &voters.certificates,
            3,
            voters.cluster(3),
            Some(&voters.certificates.nodes[1]),
        )
        .await?;
        Some(
            open(
                channel,
                replication.trim(),
                bootstrap(voters.lineage, hold(2)),
            )
            .await,
        )
    };
    // Unheard: every answer is unavailable.
    let mut answered = 0;
    while answered < 5 {
        assert!(Instant::now() < deadline, "node 3 never answered");
        match ask().await {
            None => {}
            // `UNAVAILABLE`, as a refusal or as the stream's status.
            Some(Opened::Refused(
                ReplicationFailure::Unavailable
                | ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable),
            )) => answered += 1,
            Some(other) => panic!("node 3 answered {other:?} before hearing a leader"),
        }
        assert!(!printed_within(
            voters.node(3),
            "riffdbd-test-failure",
            Duration::from_millis(100)
        ));
    }
    // Reached: it says it is not the designee, within a few heartbeats
    // (and the reconnects of a test client).
    std::fs::remove_file(&cut).unwrap();
    let reached = (Instant::now() + Duration::from_secs(10)).min(deadline);
    loop {
        assert!(
            Instant::now() < reached,
            "node 3 never answered NOT_DESIGNEE"
        );
        match ask().await {
            Some(Opened::Refused(ReplicationFailure::NotDesignee(_))) => break,
            None
            | Some(Opened::Refused(
                ReplicationFailure::Unavailable
                | ReplicationFailure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable),
            )) => {}
            Some(other) => panic!("node 3 answered {other:?}"),
        }
    }
    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
}
