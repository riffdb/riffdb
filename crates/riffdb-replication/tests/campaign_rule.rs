//! ADR-0393 Amendment 1 decision 6: the campaign rule's library premises.
//!
//! Pins, in OpenRaft 0.10.1, that `runtime_config().elect(false)` suppresses
//! an election that is due because the leader went silent; that
//! `enable_leader_restore = Some(false)` restarts a former leader as a
//! follower at its term, where the default campaigns at once at a higher
//! term; and that a leadership transfer is the only path past
//! `elect(false)`: its target campaigns although automatic elections are off.
// req: CPC-031

mod support;

use openraft::{Config, ServerState};
use support::{Cluster, LEASE, StoreState, metrics, probe_config};

use std::sync::Arc;

/// Several lease and election periods, enough for any due election.
///
/// Each proof here is a negative over a bounded window (no node campaigned),
/// so it needs the window to elapse; no hook or condition can signal that an
/// election did not happen. Every test runs with `start_paused = true`, so
/// this advances tokio's test clock: the paused runtime fires every timer due
/// in the window, in order, without wall-clock time, and the result does not
/// depend on scheduling. It is not a synchronization sleep.
async fn many_election_periods() {
    tokio::time::sleep(LEASE * 8).await;
}

#[tokio::test(start_paused = true)]
async fn elect_false_suppresses_a_due_election() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let term = cluster.term(1);
    for id in [2, 3] {
        cluster.raft(id).runtime_config().elect(false);
    }
    // The leader goes silent: without the rule, 2 or 3 would campaign.
    cluster.router.isolate(1, &[2, 3]);
    many_election_periods().await;
    for id in [2, 3] {
        assert_ne!(cluster.state(id), ServerState::Leader, "node {id}");
        assert_ne!(cluster.state(id), ServerState::Candidate, "node {id}");
        assert_eq!(cluster.term(id), term, "node {id} started no term");
    }
    // Control: the same node with elections on campaigns and wins.
    cluster.raft(2).runtime_config().elect(true);
    many_election_periods().await;
    assert!(
        cluster.term(2) > term,
        "node 2 campaigned once elections were on"
    );
    assert_eq!(cluster.state(2), ServerState::Leader);
    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_transfer_is_the_only_path_past_elect_false() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let term = cluster.term(1);
    for id in [2, 3] {
        cluster.raft(id).runtime_config().elect(false);
    }
    cluster
        .raft(1)
        .trigger()
        .transfer_leader(2)
        .await
        .expect("transfer triggered");
    cluster.wait_leader(2).await;
    assert!(
        cluster.term(2) > term,
        "the target campaigned at a new term"
    );
    assert_eq!(cluster.state(2), ServerState::Leader);
    cluster.shutdown().await;
}

/// Restarts node 1, the leader, over its own store with `config`, every
/// other node's elections off, and returns its term before and its state
/// and term several election periods after.
async fn restart_leader(config: Config) -> (u64, ServerState, u64) {
    let mut cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    for id in [2, 3] {
        cluster.raft(id).runtime_config().elect(false);
    }
    let term = cluster.term(1);
    let store: Arc<StoreState> = Arc::clone(cluster.store(1));
    let node = cluster.nodes.remove(&1).expect("node 1");
    cluster.router.remove(1);
    node.raft.shutdown().await.expect("node 1 stops");
    let restarted = cluster.start_with_store(1, config, store).await;
    restarted.runtime_config().elect(false);
    many_election_periods().await;
    let after = metrics(&restarted);
    cluster.shutdown().await;
    (term, after.state, after.current_term)
}

#[tokio::test(start_paused = true)]
async fn leader_restore_off_restarts_a_leader_as_a_follower() {
    let (term, state, after) = restart_leader(Config {
        enable_leader_restore: Some(false),
        ..probe_config()
    })
    .await;
    assert_ne!(state, ServerState::Leader, "no restore campaign");
    assert_eq!(after, term, "the restarted leader started no term");

    // Control: the default restore campaigns at once, at a higher term,
    // whatever `elect` says.
    let (term, state, after) = restart_leader(probe_config()).await;
    assert!(after > term, "the default restore campaigned");
    assert_eq!(state, ServerState::Leader);
}
