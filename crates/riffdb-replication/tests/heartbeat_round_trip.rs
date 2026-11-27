//! WP-980 finding (a), ADR-0387 decision 7: OpenRaft bounds each heartbeat
//! RPC by `heartbeat_interval`, so only a round trip below it credits the
//! lease. A healthy group whose control round trip stays below it keeps its
//! leader leased; one whose round trip exceeds it loses the lease although
//! every node is healthy.
// req: CPC-008

mod control_net;

use std::time::Instant;

use control_net::{Net, Node, config, designation, eventually, form_group};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_trip_below_the_heartbeat_interval_keeps_the_lease() {
    let config = config();
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group(&net, &mut nodes, config).await;
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    // Round trip: half the heartbeat interval.
    net.set_delay(config.heartbeat_interval / 4);
    let watch_until = Instant::now() + config.lease_duration * 4;
    while Instant::now() < watch_until {
        assert_eq!(
            nodes[0].check(),
            Ok(designated),
            "a healthy group under the configured delay keeps its lease"
        );
        tokio::task::yield_now().await;
    }

    // Round trip: more than the heartbeat interval. No heartbeat reply
    // arrives within the library's bound, so no round credits the lease.
    net.set_delay(config.heartbeat_interval * 3 / 5);
    eventually("the lease ends without a credited round", || {
        nodes[0].check().is_err()
    })
    .await;
    net.set_delay(std::time::Duration::ZERO);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
