//! ADR-0387 decision 7 and annex 4.3: the data lease is credited from the
//! send time of a quorum-acknowledged heartbeat round, moved to the lease
//! clock, which counts suspension, by an offset sampled at or before that
//! send time. A suspension after the round counts against the deadline.
// req: CPC-008

mod control_net;

use std::time::{Duration, Instant};

use control_net::{Net, Node, config, designation, eventually, form_group};
use riffdb_commit::AdmissionRefusal;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suspension_after_the_last_acknowledged_round_ends_the_lease() {
    let config = config();
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group(&net, &mut nodes, config).await;
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    // No round is acknowledged any more, and the leader's lease clock jumps
    // past the whole lease, as a suspension would, while tokio's does not.
    let (leader, others) = (nodes[0].id(), [nodes[1].id(), nodes[2].id()]);
    for other in others {
        net.partition(leader, other);
        net.partition(other, leader);
    }
    let suspended = Instant::now();
    nodes[0].clock.suspend(config.lease_duration * 4);
    eventually("the suspended leader's lease ends", || {
        nodes[0].check() == Err(AdmissionRefusal::LeaseExpired)
            || nodes[0].check() == Err(AdmissionRefusal::Closed)
    })
    .await;
    let closed_after = suspended.elapsed();
    // Real time alone would end the lease only a lease window after the
    // last acknowledged round; the suspension ends it at the next refresh.
    assert!(
        closed_after < config.lease_duration / 2,
        "the suspension counted against the deadline: closed after {closed_after:?}"
    );
    assert!(closed_after < Duration::from_secs(1));
    // And it stays ended: no refresh of the cell reopens it, though tokio's
    // clock says the last round was moments ago.
    let watch_until = Instant::now() + config.heartbeat_interval * 4;
    while Instant::now() < watch_until {
        assert!(
            nodes[0].check().is_err(),
            "the cell reopened on the suspended lease clock"
        );
        tokio::task::yield_now().await;
    }
    net.heal();
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
