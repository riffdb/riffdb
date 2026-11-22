//! ADR-0387 decision 7 (annex 4.3): the self-quorum leader's lease.
//!
//! Pins that a leader that alone forms a quorum holds its lease without any
//! acknowledgement while it is not transferring, refuses other candidates'
//! votes meanwhile, and loses the lease once it starts a transfer.

mod support;

use openraft::{EmptyNode, ReadPolicy};
use support::{Cluster, LEASE, Probe, metrics, probe_config, vote_request};

#[tokio::test(start_paused = true)]
async fn self_quorum_leader_lease_holds_while_not_transferring() {
    let mut cluster = Cluster::voters(&[1], probe_config()).await;
    let leader = cluster.raft(1).clone();

    // Ten lease periods with nobody to acknowledge anything.
    tokio::time::sleep(LEASE * 10).await;
    leader
        .ensure_linearizable(ReadPolicy::LeaseRead)
        .await
        .expect("a self-quorum leader's lease holds without acknowledgements");
    leader
        .client_write(Probe(1))
        .await
        .expect("and it admits writes");

    let term = metrics(&leader).current_term;
    let last = metrics(&leader).last_applied;
    let refused = leader
        .vote(vote_request(term + 1, 2, last))
        .await
        .expect("vote handled");
    assert!(
        !refused.vote_granted,
        "it refuses other candidates while leading: {refused:?}"
    );
    assert_eq!(metrics(&leader).current_term, term);

    // Start a transfer to a learner that never answers.
    cluster.start(2, probe_config()).await;
    leader
        .add_learner(2, EmptyNode {}, true)
        .await
        .expect("learner 2 joins");
    cluster.router.isolate(2, &[1]);
    leader
        .trigger()
        .transfer_leader(2)
        .await
        .expect("transfer triggered");
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;

    let transferring = leader.ensure_linearizable(ReadPolicy::LeaseRead).await;
    assert!(
        transferring.is_err(),
        "the lease is gone while transferring: {transferring:?}"
    );

    cluster.shutdown().await;
}
