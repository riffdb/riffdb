//! ADR-0387 decisions 1, 6(c) and 7 (annex 4.2 and 4.7): leadership transfer.
//!
//! Pins that an authorised transfer disables the lease on every follower
//! that receives it, so any up-to-date candidate collects votes at once; that
//! a target whose log lags the leader's ignores the transfer; and that a
//! target whose log matches takes leadership without waiting for an election
//! timeout.
//!
//! Detail beyond the source the record cites (`core/raft_core.rs`): before
//! the core check, the target's API layer (`raft/api/protocol.rs`) waits up to
//! `election_timeout_min` for its log to reach the leader's last log id. A
//! target still lagging then answers `LogNotFlushed` and never campaigns; one
//! that catches up inside that window takes the transfer.

mod support;

use std::time::Duration;

use openraft::ServerState;
use support::{Cluster, ELECTION_TIMEOUT_MIN, Probe, Rpc, metrics, probe_config, vote_request};

/// Let the network deliver what is in flight without advancing past any
/// election timeout.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

#[tokio::test(start_paused = true)]
async fn authorised_transfer_disables_every_follower_lease() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let term = cluster.term(1);
    let last_log_id = metrics(cluster.raft(3)).last_applied;

    // Control: under the live lease, follower 3 refuses an unauthorised
    // candidate with an up-to-date log.
    let refused = cluster
        .raft(3)
        .vote(vote_request(term + 1, 2, last_log_id))
        .await
        .expect("vote handled");
    assert!(
        !refused.vote_granted,
        "lease live before the transfer: {refused:?}"
    );

    // Transfer to node 2, but keep node 2 from campaigning so the only effect
    // on node 3 is the transfer message itself.
    cluster
        .router
        .drop_requests(2, 1, &[Rpc::Vote, Rpc::PreVote]);
    cluster
        .router
        .drop_requests(2, 3, &[Rpc::Vote, Rpc::PreVote]);
    let before = tokio::time::Instant::now();
    cluster
        .raft(1)
        .trigger()
        .transfer_leader(2)
        .await
        .expect("transfer triggered");
    settle().await;
    assert!(
        cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 1 && d.to == 3 && d.rpc == Rpc::Transfer && d.replied),
        "follower 3 received the transfer"
    );

    // Follower 3 now grants an unauthorised up-to-date candidate at once: no
    // election timeout and no lease period has passed.
    let granted = cluster
        .raft(3)
        .vote(vote_request(term + 1, 2, last_log_id))
        .await
        .expect("vote handled");
    assert!(
        granted.vote_granted,
        "the transfer disabled follower 3's lease: {granted:?}"
    );
    assert!(
        tokio::time::Instant::now() - before < ELECTION_TIMEOUT_MIN,
        "granted before any election timeout"
    );

    cluster.shutdown().await;
}

/// Wait until the transfer request to `target` has been answered.
async fn transfer_answered(cluster: &Cluster, target: u64) {
    for _ in 0..2_000 {
        let answered = cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 1 && d.to == target && d.rpc == Rpc::Transfer && d.replied);
        if answered {
            return;
        }
        settle().await;
    }
    panic!("node {target} never answered the transfer");
}

/// Nodes 1 and 2 commit three entries node 3 never receives. Node 3 hears
/// only the transfer from node 1.
async fn cluster_with_lagging_node_3() -> (Cluster, u64) {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let term = cluster.term(1);
    cluster
        .router
        .drop_requests(1, 3, &[Rpc::Append, Rpc::Vote, Rpc::PreVote]);
    for value in 0..3 {
        cluster
            .raft(1)
            .client_write(Probe(value))
            .await
            .expect("write commits on 1 and 2");
    }
    let leader_last = metrics(cluster.raft(1)).last_log_index;
    assert!(
        metrics(cluster.raft(3)).last_log_index < leader_last,
        "node 3 lags the leader's log"
    );
    (cluster, term)
}

#[tokio::test(start_paused = true)]
async fn lagging_transfer_target_ignores_the_transfer() {
    let (cluster, term) = cluster_with_lagging_node_3().await;

    let before = tokio::time::Instant::now();
    cluster
        .raft(1)
        .trigger()
        .transfer_leader(3)
        .await
        .expect("transfer triggered");
    transfer_answered(&cluster, 3).await;
    assert!(
        tokio::time::Instant::now() - before >= ELECTION_TIMEOUT_MIN,
        "the target waited election_timeout_min for its log before answering"
    );
    assert_eq!(cluster.term(3), term, "a lagging target does not campaign");
    assert_eq!(cluster.state(3), ServerState::Follower);
    assert!(
        !cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 3 && matches!(d.rpc, Rpc::Vote | Rpc::PreVote)),
        "a lagging target sends no vote request"
    );

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn transfer_target_that_catches_up_within_election_timeout_min_takes_it() {
    let (cluster, term) = cluster_with_lagging_node_3().await;

    cluster
        .raft(1)
        .trigger()
        .transfer_leader(3)
        .await
        .expect("transfer triggered");
    tokio::time::sleep(ELECTION_TIMEOUT_MIN / 5).await;
    cluster.router.heal();
    cluster
        .raft(3)
        .wait(Some(ELECTION_TIMEOUT_MIN))
        .state(ServerState::Leader, "the caught-up target leads")
        .await
        .expect("node 3 takes the transfer once its log matches");
    assert_eq!(cluster.term(3), term + 1);

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn matching_transfer_target_takes_leadership_at_once() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let term = cluster.term(1);
    cluster
        .raft(1)
        .client_write(Probe(7))
        .await
        .expect("write commits");
    cluster
        .raft(2)
        .wait(Some(Duration::from_secs(5)))
        .log_index(
            metrics(cluster.raft(1)).last_log_index,
            "node 2 matches the leader",
        )
        .await
        .expect("node 2 caught up");

    let before = tokio::time::Instant::now();
    cluster
        .raft(1)
        .trigger()
        .transfer_leader(2)
        .await
        .expect("transfer triggered");
    cluster
        .raft(2)
        .wait(Some(ELECTION_TIMEOUT_MIN))
        .state(ServerState::Leader, "the matching target leads")
        .await
        .expect("node 2 leads before any election timeout");
    assert!(tokio::time::Instant::now() - before < ELECTION_TIMEOUT_MIN);
    assert_eq!(
        cluster.term(2),
        term + 1,
        "the target campaigns once, in the next term"
    );

    cluster.shutdown().await;
}
