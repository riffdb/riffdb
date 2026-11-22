//! ADR-0387 decisions 1 and 4: the standard leader id.
//!
//! Pins that `leader_id_std` admits one leader per term: a node that voted
//! for one candidate in a term refuses every other candidate of that term,
//! and a log id's committed leader id is the term alone, so a designation's
//! epoch can be derived from the term in its own log id.

mod support;

use std::collections::BTreeMap;

use openraft::impls::leader_id_std;
use openraft::vote::RaftLeaderId;
use support::{Cluster, ProbeConfig, Rpc, metrics, probe_config, vote_request};

#[tokio::test(start_paused = true)]
async fn standard_leader_id_admits_one_leader_per_term() {
    // The probe configuration is in leader_id_std mode.
    let leader_id: <ProbeConfig as openraft::RaftTypeConfig>::LeaderId =
        leader_id_std::LeaderId::new(5, 1);
    assert_eq!(
        leader_id.to_committed(),
        openraft::vote::leader_id_std::CommittedLeaderId::new(5),
        "committed id is the term"
    );

    let mut cluster = Cluster::new();
    let node = cluster.start(9, probe_config()).await;

    let first = node
        .vote(vote_request(5, 1, None))
        .await
        .expect("vote handled");
    assert!(first.vote_granted, "first candidate of term 5 is granted");
    let second = node
        .vote(vote_request(5, 2, None))
        .await
        .expect("vote handled");
    assert!(
        !second.vote_granted,
        "a second candidate of term 5 is refused: {second:?}"
    );
    let again = node
        .vote(vote_request(5, 1, None))
        .await
        .expect("vote handled");
    assert!(again.vote_granted, "the same candidate is granted again");
    cluster.shutdown().await;

    // Across repeated forced elections, no term ever has two leaders.
    let cluster = Cluster::voters(&[1, 2, 3, 4, 5], probe_config()).await;
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    for _ in 0..6 {
        let leader =
            (1..=5).find(|id| metrics(cluster.raft(*id)).state == openraft::ServerState::Leader);
        if let Some(leader) = leader {
            let term = cluster.term(leader);
            let previous = leaders.insert(term, leader);
            assert!(
                previous.is_none_or(|p| p == leader),
                "term {term} had leaders {previous:?} and {leader}"
            );
            // Cut the leader off so the others elect a new one.
            cluster.router.isolate(leader, &[1, 2, 3, 4, 5]);
        }
        tokio::time::sleep(support::LEASE * 4).await;
        cluster.router.heal();
        tokio::time::sleep(support::LEASE).await;
        for id in 1..=5u64 {
            let m = metrics(cluster.raft(id));
            if m.state == openraft::ServerState::Leader {
                let previous = leaders.insert(m.current_term, id);
                assert!(
                    previous.is_none_or(|p| p == id),
                    "term {} had leaders {previous:?} and {id}",
                    m.current_term
                );
            }
        }
    }
    assert!(
        leaders.len() >= 3,
        "the probe forced several elections: {leaders:?}"
    );
    assert!(
        cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.rpc == Rpc::Vote)
    );
    cluster.shutdown().await;
}
