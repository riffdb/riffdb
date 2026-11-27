//! WP-980 finding (a), ADR-0387 decision 7: OpenRaft bounds each heartbeat
//! RPC by `heartbeat_interval`, so only a round trip below it credits the
//! lease. A healthy group whose control round trip stays below it keeps its
//! leader leased; one whose round trip exceeds it loses the lease although
//! every node is healthy.
// req: CPC-008

mod control_net;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use control_net::{Net, Node, config, designation, eventually, form_group};
use riffdb_commit::ControlLeaseClock as _;
use riffdb_replication::rpc::ControlRpc;
use tokio::sync::Notify;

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

    // Round trip: half the heartbeat interval. The leader's cell is read as
    // each of its heartbeats arrives, for four lease periods of heartbeats:
    // every reading admits.
    net.set_delay(config.heartbeat_interval / 4);
    let leader = nodes[0].id();
    let watched = u64::try_from(
        (config.lease_duration * 4).as_millis() / config.heartbeat_interval.as_millis(),
    )
    .unwrap()
        * 2;
    let arrivals = Arc::new(AtomicU64::new(0));
    let refusals = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(Notify::new());
    {
        let (arrivals, refusals, done) = (arrivals.clone(), refusals.clone(), done.clone());
        let (authority, vote, clock) = (
            nodes[0].authority.clone(),
            nodes[0].vote.clone(),
            nodes[0].clock.clone(),
        );
        net.on_arrive(Arc::new(move |request| {
            if request.header.sender != leader
                || !matches!(&request.body, ControlRpc::Append(append) if append.entries.is_empty())
            {
                return;
            }
            let check = authority.check(&vote, clock.now());
            if check != Ok(designated) {
                refusals
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(check);
            }
            if arrivals.fetch_add(1, Ordering::SeqCst) + 1 == watched {
                done.notify_one();
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(30), done.notified())
        .await
        .expect("the leader kept heartbeating");
    assert_eq!(
        *refusals.lock().unwrap_or_else(PoisonError::into_inner),
        Vec::new(),
        "a healthy group under the configured delay keeps its lease"
    );

    // Round trip: more than the heartbeat interval. No heartbeat reply
    // arrives within the library's bound, so no round credits the lease.
    net.set_delay(config.heartbeat_interval * 3 / 5);
    eventually("the lease ends without a credited round", || {
        nodes[0].check().is_err()
    })
    .await;
    net.set_delay(Duration::ZERO);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
