//! ADR-0387 decisions 1 and 7: pre-vote.
//!
//! Pins that pre-vote is off by default (`enable_pre_vote` is `None`), so a
//! node cut off from its leader raises its term when its election fails, and
//! that with `Some(true)` a node whose pre-vote round loses leaves its term
//! unchanged.

mod support;

use openraft::Config;
use support::{Cluster, LEASE, Rpc, probe_config};

/// Node 3 hears nothing from the leader and cannot reach it, but can talk to
/// node 2, which still follows the leader under a live lease.
async fn cut_node_3_from_the_leader(config: Config) -> (Cluster, u64) {
    let cluster = Cluster::voters(&[1, 2, 3], config).await;
    let term = cluster.term(1);
    cluster.router.drop_requests(1, 3, &support::ALL_RPCS);
    cluster.router.drop_requests(3, 1, &support::ALL_RPCS);
    // Several lease and election periods: node 3 campaigns repeatedly.
    tokio::time::sleep(LEASE * 8).await;
    (cluster, term)
}

#[tokio::test(start_paused = true)]
async fn pre_vote_is_off_by_default_and_a_failed_election_raises_the_term() {
    assert_eq!(
        Config::default().enable_pre_vote,
        None,
        "pre-vote is unset by default"
    );
    assert_eq!(probe_config().enable_pre_vote, None);

    let (cluster, term) = cut_node_3_from_the_leader(probe_config()).await;
    assert!(
        !cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 3 && d.rpc == Rpc::PreVote),
        "no pre-vote round without Some(true)"
    );
    assert!(
        cluster.term(3) > term,
        "node 3 raised its term campaigning without pre-vote"
    );
    assert_eq!(
        cluster.term(1),
        term,
        "the leader's lease held node 2's vote"
    );
    assert_eq!(cluster.term(2), term);

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn pre_vote_some_true_leaves_the_term_unchanged_when_it_loses() {
    let config = Config {
        enable_pre_vote: Some(true),
        ..probe_config()
    };
    let (cluster, term) = cut_node_3_from_the_leader(config).await;
    assert!(
        cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 3 && d.to == 2 && d.rpc == Rpc::PreVote && d.replied),
        "node 3 ran pre-vote rounds and node 2 answered them"
    );
    assert!(
        !cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 3 && d.rpc == Rpc::Vote),
        "a lost pre-vote starts no real election"
    );
    assert_eq!(
        cluster.term(3),
        term,
        "a lost pre-vote leaves the term unchanged"
    );
    assert_eq!(cluster.term(2), term);
    assert_eq!(cluster.term(1), term);

    cluster.shutdown().await;
}
