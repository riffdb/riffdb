//! ADR-0387 decision 7 (annex 4.9): `ReadPolicy::ReadIndex` confirmation.
//!
//! Pins that a ReadIndex read is answered only after a heartbeat round
//! broadcast after the call is acknowledged by a quorum: an acknowledgement
//! recorded before the call is never reused, even on a clock that has not
//! moved, because rounds are ordered by a send stamp of time and round.

mod support;

use std::time::Duration;

use openraft::ReadPolicy;
use support::{Cluster, Rpc, probe_config};

#[tokio::test(start_paused = true)]
async fn read_index_waits_for_a_round_broadcast_after_the_call() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let leader = cluster.raft(1).clone();

    // With a healthy network, the read is answered on the same clock reading
    // it was issued at: the confirming round was broadcast after the call
    // and acknowledged without time moving.
    let called = tokio::time::Instant::now();
    let sent_before = cluster.router.delivery_count();
    leader
        .ensure_linearizable(ReadPolicy::ReadIndex)
        .await
        .expect("confirmed");
    assert_eq!(
        tokio::time::Instant::now(),
        called,
        "confirmed without the clock moving"
    );
    let confirming: Vec<_> = cluster.router.deliveries()[sent_before..]
        .iter()
        .filter(|d| d.from == 1 && d.rpc == Rpc::Append && d.replied)
        .map(|d| d.to)
        .collect();
    assert!(
        !confirming.is_empty(),
        "a new round was sent and acknowledged after the call"
    );

    // Cut every acknowledgement. The quorum acknowledgements recorded before
    // the call, including any at this very instant, do not confirm a new read.
    cluster.router.drop_replies(1, 2, &[Rpc::Append]);
    cluster.router.drop_replies(1, 3, &[Rpc::Append]);
    let unconfirmed = tokio::time::timeout(
        Duration::from_secs(5),
        leader.ensure_linearizable(ReadPolicy::ReadIndex),
    )
    .await;
    match unconfirmed {
        Err(_elapsed) => {}
        Ok(result) => assert!(
            result.is_err(),
            "no read confirmed without a fresh round: {result:?}"
        ),
    }

    // Restore acknowledgements: the next read is confirmed again.
    cluster.router.heal();
    leader
        .ensure_linearizable(ReadPolicy::ReadIndex)
        .await
        .expect("confirmed after healing");

    cluster.shutdown().await;
}
