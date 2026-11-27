//! ADR-0387 decision 7 and annex 4.3: the data lease is credited from the
//! send time of a quorum-acknowledged heartbeat round, moved to the lease
//! clock, which counts suspension, by an offset sampled at or before that
//! send time. A suspension after the round counts against the deadline.
//!
//! The leader runs the production lease clock, `BoottimeLeaseClock` over
//! the real `CLOCK_BOOTTIME`; the suspension is a jump injected into that
//! source with no jump of the monotonic clock OpenRaft and tokio run on.
// req: CPC-008

mod control_net;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use control_net::{Net, Node, config, designation, eventually, form_group};
use riffdb_commit::{AdmissionRefusal, ControlLeaseClock as _};
use riffdb_replication::rpc::ControlRpc;
use tokio::sync::Notify;

/// Heartbeats the suspended leader sends while the test watches its cell.
const WATCHED_HEARTBEATS: u64 = 4;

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

    // No round is acknowledged any more, and the leader's boot-time clock
    // jumps past the whole lease, as a suspension would, while its
    // monotonic clock does not.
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

    // And it stays ended: as each of the next heartbeats the leader sends
    // enters the network, a tick of the loop that refreshes the cell, its
    // cell refuses, though the monotonic clock says the last acknowledged
    // round was moments ago.
    let sent = Arc::new(AtomicU64::new(0));
    let admitted = Arc::new(Mutex::new(Vec::new()));
    let watched = Arc::new(Notify::new());
    {
        let (sent, admitted, watched) = (sent.clone(), admitted.clone(), watched.clone());
        let (authority, vote, clock) = (
            nodes[0].authority.clone(),
            nodes[0].vote.clone(),
            nodes[0].clock.clone(),
        );
        net.on_send(Arc::new(move |request| {
            if request.header.sender != leader
                || !matches!(&request.body, ControlRpc::Append(append) if append.entries.is_empty())
            {
                return;
            }
            if let Ok(epoch) = authority.check(&vote, clock.now()) {
                admitted
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(epoch);
            }
            if sent.fetch_add(1, Ordering::SeqCst) + 1 == WATCHED_HEARTBEATS * 2 {
                watched.notify_one();
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(15), watched.notified())
        .await
        .expect("the leader kept sending heartbeats");
    assert_eq!(
        *admitted.lock().unwrap_or_else(PoisonError::into_inner),
        Vec::new(),
        "the cell reopened on the suspended lease clock"
    );
    net.heal();
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// A failed boot-time read fails that admission check closed, but records
/// no offset sample: once reads succeed again, the next acknowledged round
/// credits the lease as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_boot_time_read_closes_admission_only_while_it_fails() {
    let config = config();
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group(&net, &mut nodes, config).await;
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    nodes[0].clock.fail_reads(true);
    // The check itself reads past every bounded deadline.
    assert_eq!(nodes[0].check(), Err(AdmissionRefusal::LeaseExpired));
    // Let the authority task sample the failing clock: wait for leader
    // heartbeats, each sent after at least one more tick of the task.
    let leader = nodes[0].id();
    let sent = Arc::new(AtomicU64::new(0));
    let watched = Arc::new(Notify::new());
    {
        let (sent, watched) = (sent.clone(), watched.clone());
        net.on_send(Arc::new(move |request| {
            if request.header.sender == leader
                && matches!(&request.body, ControlRpc::Append(append) if append.entries.is_empty())
                && sent.fetch_add(1, Ordering::SeqCst) + 1 == WATCHED_HEARTBEATS * 2
            {
                watched.notify_one();
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(15), watched.notified())
        .await
        .expect("the leader kept sending heartbeats");

    nodes[0].clock.fail_reads(false);
    eventually("admission reopens once reads succeed", || {
        nodes[0].check() == Ok(designated)
    })
    .await;
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
