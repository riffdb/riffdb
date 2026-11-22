//! ADR-0387 decision 11, premise U8: steady-state heartbeats write nothing.
//!
//! Pins that once a group is idle, the heartbeats that keep its lease alive
//! perform no storage write on any node: no vote, append, truncation, purge,
//! committed-index save or apply.

mod support;

use support::{Cluster, HEARTBEAT, LEASE, Rpc, probe_config};

#[tokio::test(start_paused = true)]
async fn steady_state_heartbeats_perform_no_storage_write() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    // Let the group reach its steady state.
    tokio::time::sleep(LEASE * 2).await;

    let before: Vec<_> = [1, 2, 3].map(|id| cluster.store(id).writes()).into();
    let sent_before = cluster.router.delivery_count();

    // Fifty heartbeat intervals, every one acknowledged.
    tokio::time::sleep(HEARTBEAT * 50).await;

    let heartbeats: Vec<_> = cluster.router.deliveries()[sent_before..]
        .iter()
        .filter(|d| d.rpc == Rpc::Append && d.replied)
        .cloned()
        .collect();
    assert!(
        heartbeats.len() >= 2 * 40,
        "heartbeats flowed to both followers: {}",
        heartbeats.len()
    );
    assert!(
        heartbeats.iter().all(|d| d.entries == 0),
        "they carried no entries"
    );

    let after: Vec<_> = [1, 2, 3].map(|id| cluster.store(id).writes()).into();
    assert_eq!(
        after, before,
        "no storage write on any node during steady-state heartbeats"
    );

    // The lease stayed live throughout.
    cluster
        .raft(1)
        .ensure_linearizable(openraft::ReadPolicy::LeaseRead)
        .await
        .expect("heartbeats kept the lease");

    cluster.shutdown().await;
}
