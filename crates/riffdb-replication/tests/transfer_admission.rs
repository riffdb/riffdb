//! WP-980 finding (b), ADR-0387 decision 5 and annex 4.2: a transfer target
//! whose control log lags first waits up to `election_timeout_min` for it and
//! takes the transfer if it catches up meanwhile. Admission stays closed on
//! the old leader for that whole wait, and the time from the transfer to the
//! new leader's first admission is bounded.
// req: CPC-005

mod control_net;

use std::time::{Duration, Instant};

use control_net::{
    Net, Node, config, designation, eventually, form_group, leader_of, membership, propose,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_transfer_target_admits_within_the_bound_and_the_old_leader_stays_closed() {
    let config = config();
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group(&net, &mut nodes, config).await;
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    // The target misses one entry: it lags the leader's log.
    net.partition(ids[0], ids[2]);
    propose(nodes[0].plane(), membership(&[&ids], &ids))
        .await
        .unwrap();
    net.heal();

    let transferred = Instant::now();
    nodes[0].plane().transfer_leadership(ids[2]).await.unwrap();
    assert!(
        nodes[0].check().is_err(),
        "admission closed before the transfer"
    );
    eventually("the target leads", || leader_of(&nodes) == Some(2)).await;
    // A new leader's writes are refused until its lease is credited.
    let mut designated_new = false;
    for _ in 0..200 {
        if nodes[2].plane().designate(designation()).await.is_ok() {
            designated_new = true;
            break;
        }
        assert!(nodes[0].check().is_err(), "the old leader stays closed");
        tokio::time::sleep(config.heartbeat_interval / 4).await;
    }
    assert!(designated_new, "the new leader designates itself");
    let mut old_leader_closed = true;
    eventually("the new leader admits", || {
        old_leader_closed &= nodes[0].check().is_err();
        nodes[2].check().is_ok()
    })
    .await;
    let first_admission = transferred.elapsed();
    assert!(
        old_leader_closed,
        "the old leader never reopened during the wait"
    );
    // The target's wait for its log, its campaign, its designation and the
    // first credited round each fit inside one lease period.
    let bound = config.election_timeout_min + config.lease_duration * 2;
    assert!(
        first_admission < bound,
        "the new leader admitted {first_admission:?} after the transfer, bound {bound:?}"
    );
    assert!(first_admission > Duration::ZERO);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
