//! ADR-0410 Amendment 3 over real daemons: a registration still at the
//! anchor may bootstrap; one that has acknowledged past it never is again.
// req: CPC-029

use super::failover::{Voters, name, released_on};
use super::*;

/// ADR-0410 Amendment 3 decisions 2 and 6: an attached follower that has
/// acknowledged past the anchor resumes after a restart. With its store
/// moved aside, its bootstrap is refused `bootstrap_not_permitted`: it logs
/// `RDB-LOG-0309` at once with `retry=false` and the stated fix, and its
/// start ends. The source writes nothing for it: no registration is written
/// again, and with its store moved back the follower resumes under its
/// registration and holds every released commit.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_with_progress_is_never_bootstrapped_again() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(53).await;
    voters.form(&[], deadline).await;
    // Node 3 acknowledges past the anchor; a restart resumes it.
    let first = released_on(&voters, 1, 0x80, deadline).await;
    voters.stop(3);
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
    let resumed = released_on(&voters, 1, 0x81, deadline).await;
    assert!(resumed.commit_sequence > first.commit_sequence);

    // Its store moved aside, its bootstrap is refused for good.
    voters.stop(3);
    let store = voters.fixture.database(name(3));
    let aside = store.with_extension("aside");
    std::fs::rename(&store, &aside).unwrap();
    voters.start_logged(3, &[]);
    let mut printed = Vec::new();
    loop {
        assert!(Instant::now() < deadline, "node 3 kept running");
        match voters
            .node(3)
            .wait_for_readiness("riffdb", Duration::from_millis(200))
        {
            Err(ChildProcessError::ReadinessDisconnected) => break,
            Ok(line) => {
                assert!(
                    !line.starts_with("riffdbd-ready-v1\t"),
                    "node 3 served with its store moved aside"
                );
                printed.push(line);
            }
            Err(_) => {}
        }
    }
    voters.nodes[2] = None;
    let refused = voters.records(3, "RDB-LOG-0309");
    assert_eq!(
        refused.len(),
        1,
        "one report: {refused:?}; node 3 printed {printed:?}"
    );
    assert_eq!(
        refused[0]["attributes"],
        serde_json::json!({
            "reason": "bootstrap_not_permitted",
            "refusing_for_ms": 0,
            "retry": false,
            "fix": "remove_this_member_and_add_it_again_its_store_was_lost_or_replaced",
        })
    );
    assert!(
        !store.exists() || std::fs::read_dir(&store).unwrap().next().is_none(),
        "nothing was installed"
    );

    // Moved back, it resumes under its unchanged registration.
    if store.exists() {
        std::fs::remove_dir_all(&store).unwrap();
    }
    std::fs::rename(&aside, &store).unwrap();
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
    let last = released_on(&voters, 1, 0x82, deadline).await;
    voters.stop(2);
    // With node 2 stopped, only node 3 can acknowledge under K = 1.
    let only = released_on(&voters, 1, 0x83, deadline).await;
    assert!(only.commit_sequence > last.commit_sequence);
    voters.stop(3);
    voters.stop(1);
    let history = super::oracle::follower(&store).durable_history().unwrap();
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= only.commit_sequence,
        "the resumed follower holds every released commit"
    );
    // No registration of node 3's hold was written again.
    let (registrations, _) =
        super::failover::registrations_at_incarnation(&voters, 1, voters.lineage);
    let node3 = registrations
        .iter()
        .filter(|record| *record.after().hold().id().as_bytes() == super::failover::hold(3))
        .count();
    assert_eq!(node3, 1, "one registration of node 3's hold");
}
