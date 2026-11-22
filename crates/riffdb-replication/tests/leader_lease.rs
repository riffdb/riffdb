//! ADR-0387 decisions 1 and 7: the OpenRaft leader lease.
//!
//! Pins that the lease is `election_timeout_max`, that the leader credits it
//! from the send time of a quorum-acknowledged heartbeat rather than from the
//! reply, that the metrics watch exposes that send time as
//! `last_quorum_acked`, and that a follower refuses votes while the lease of
//! the leader it follows is live.

mod support;

use std::time::Duration;

use openraft::ReadPolicy;
use support::{Cluster, LEASE, Rpc, metrics, probe_config, run_until, to_tokio, vote_request};

// Below `heartbeat_interval`: OpenRaft abandons a heartbeat whose reply takes
// longer than `heartbeat_interval` (its RPC timeout), crediting nothing.
const REPLY_DELAY: Duration = Duration::from_millis(60);

#[tokio::test(start_paused = true)]
async fn leader_lease_is_election_timeout_max_credited_from_heartbeat_send_time() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let leader = cluster.raft(1).clone();

    // Every acknowledgement now reaches the leader REPLY_DELAY after the
    // follower answered. Let the delayed acknowledgements settle.
    cluster.router.delay_replies(2, 1, REPLY_DELAY);
    cluster.router.delay_replies(3, 1, REPLY_DELAY);
    tokio::time::sleep(LEASE * 3).await;

    // Stop all further acknowledgements: the latest quorum-acknowledged send
    // stamp is now fixed.
    cluster.router.drop_replies(1, 2, &[Rpc::Append]);
    cluster.router.drop_replies(1, 3, &[Rpc::Append]);
    tokio::time::sleep(REPLY_DELAY + Duration::from_millis(50)).await;

    let handle = leader.as_leader().expect("node 1 leads");
    let acked = to_tokio(handle.last_quorum_acked().expect("a quorum acknowledged"));

    // The metrics watch exposes the same instant.
    let metrics_acked = metrics(&leader)
        .last_quorum_acked
        .map(|instant| to_tokio(instant.into_inner()))
        .expect("metrics expose last_quorum_acked");
    assert_eq!(metrics_acked, acked, "metrics and the leader handle agree");

    // The acknowledged instant is the moment a request was handed to the
    // network, not the moment its delayed reply arrived.
    let replied_sends: Vec<_> = cluster
        .router
        .deliveries()
        .into_iter()
        .filter(|d| d.from == 1 && d.rpc == Rpc::Append && d.replied)
        .map(|d| d.sent_at)
        .collect();
    assert!(
        replied_sends.contains(&acked),
        "last_quorum_acked {acked:?} is the send time of an acknowledged request"
    );
    assert!(
        replied_sends
            .iter()
            .all(|sent| *sent + REPLY_DELAY != acked),
        "no acknowledgement arrival time was credited"
    );

    // The lease is exactly election_timeout_max from that send time: valid
    // one millisecond before, expired at the boundary.
    run_until(acked + LEASE - Duration::from_millis(1)).await;
    leader
        .ensure_linearizable(ReadPolicy::LeaseRead)
        .await
        .expect("lease valid just before send time + election_timeout_max");
    run_until(acked + LEASE).await;
    let expired = leader.ensure_linearizable(ReadPolicy::LeaseRead).await;
    assert!(
        expired.is_err(),
        "lease expired at send time + election_timeout_max: {expired:?}"
    );

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn follower_refuses_vote_while_leader_lease_is_live() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let follower = cluster.raft(2).clone();

    // Cut the leader's heartbeats to node 2 and note the last one it received.
    cluster.router.drop_requests(1, 2, &[Rpc::Append]);
    let last_heartbeat = cluster
        .router
        .deliveries()
        .into_iter()
        .filter(|d| d.from == 1 && d.to == 2 && d.rpc == Rpc::Append)
        .map(|d| d.sent_at)
        .max()
        .expect("node 2 received heartbeats");

    let term = cluster.term(2);
    let last_log_id = metrics(&follower).last_applied;

    // A candidate with an up-to-date log and a higher term is refused for the
    // whole lease, boundary included, and granted one millisecond after it.
    run_until(last_heartbeat + LEASE).await;
    let refused = follower
        .vote(vote_request(term + 1, 3, last_log_id))
        .await
        .expect("vote handled");
    assert!(
        !refused.vote_granted,
        "refused while the leader lease is live: {refused:?}"
    );

    run_until(last_heartbeat + LEASE + Duration::from_millis(1)).await;
    let granted = follower
        .vote(vote_request(term + 1, 3, last_log_id))
        .await
        .expect("vote handled");
    assert!(
        granted.vote_granted,
        "granted once the lease expired: {granted:?}"
    );

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_reply_slower_than_heartbeat_interval_credits_no_lease() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let leader = cluster.raft(1).clone();

    // Every follower answers, but each reply takes three heartbeat intervals.
    // OpenRaft's heartbeat RPC timeout is `heartbeat_interval`, so no reply is
    // credited and the lease runs out although no node failed. The binding
    // must keep the control-plane round trip below `heartbeat_interval`.
    let slow = support::HEARTBEAT * 3;
    cluster.router.delay_replies(2, 1, slow);
    cluster.router.delay_replies(3, 1, slow);
    tokio::time::sleep(LEASE * 2).await;

    let recent = tokio::time::Instant::now() - LEASE;
    assert!(
        cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 1 && d.rpc == Rpc::Append && d.sent_at >= recent),
        "the leader kept sending heartbeats"
    );
    let stale = leader.ensure_linearizable(ReadPolicy::LeaseRead).await;
    assert!(
        stale.is_err(),
        "no lease from replies slower than heartbeat_interval: {stale:?}"
    );

    cluster.shutdown().await;
}
