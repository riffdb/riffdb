//! The slow-store lease probe deferred by WP-981 (ADR-0387 decision 7), run
//! over the control RPCs.
//!
//! A follower's control-store appends lag by three heartbeat intervals while
//! the leader depends on that follower for its quorum. Heartbeat replies wait
//! only for the request's previous entry to be durable, so the leader's
//! lease must keep being credited and its authority cell must stay open the
//! whole time, while concurrent membership churn drives the slow follower
//! through a snapshot and a log purge. A leadership transfer then makes the
//! slow follower persist a vote. Purge and vote are the store calls that
//! still hold the consensus core inline; the probe measures how long each
//! took, the longest gap between the follower's acknowledgements of the
//! leader's appends and heartbeats (each needs the follower's core), and the
//! follower's vote round trip.

mod control_net;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use control_net::{
    Net, Node, config, designation, epoch, eventually, form_group, leader_of, membership, propose,
};
use riffdb_replication::ControlPlaneConfig;
use riffdb_replication::rpc::{ControlRpcMethod, ControlRpcReply};
use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlInitialMembershipV1, ControlLogEntryV1, ControlLogIdV1, ControlLogStateV1,
    ControlNodeIdV1, ControlSnapshotV1, ControlStateMachineV1, ControlStoreIdentityV1,
    ControlStorePort, ControlVoteV1,
};

/// A control store whose appends take `lag` longer than the disk, as a slow
/// device's would, and which times the calls that hold the core inline.
struct SlowAppends {
    inner: Arc<dyn ControlStorePort>,
    lag: Duration,
    slow: AtomicBool,
    appends: AtomicU64,
    purges: Mutex<Vec<Duration>>,
    votes: Mutex<Vec<Duration>>,
}

fn timed<T>(record: &Mutex<Vec<Duration>>, call: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = call();
    record
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(start.elapsed());
    result
}

impl ControlStorePort for SlowAppends {
    fn identity(&self) -> ControlStoreIdentityV1 {
        self.inner.identity()
    }
    fn read_vote(&self) -> Result<Option<ControlVoteV1>, StorageError> {
        self.inner.read_vote()
    }
    fn save_vote(&self, vote: &ControlVoteV1) -> Result<(), StorageError> {
        timed(&self.votes, || self.inner.save_vote(vote))
    }
    fn log_state(&self) -> Result<ControlLogStateV1, StorageError> {
        self.inner.log_state()
    }
    fn read_entries(&self, start: u64, end: u64) -> Result<Vec<ControlLogEntryV1>, StorageError> {
        self.inner.read_entries(start, end)
    }
    fn append(&self, entries: &[ControlLogEntryV1]) -> Result<(), StorageError> {
        if self.slow.load(Ordering::SeqCst) {
            self.appends.fetch_add(1, Ordering::SeqCst);
            // Injected device latency on the store thread, not synchronization.
            std::thread::sleep(self.lag);
        }
        self.inner.append(entries)
    }
    fn truncate_after(&self, last_kept: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.inner.truncate_after(last_kept)
    }
    fn purge_through(&self, through: ControlLogIdV1) -> Result<(), StorageError> {
        timed(&self.purges, || self.inner.purge_through(through))
    }
    fn save_committed(&self, committed: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.inner.save_committed(committed)
    }
    fn read_committed(&self) -> Result<Option<ControlLogIdV1>, StorageError> {
        self.inner.read_committed()
    }
    fn read_state_machine(&self) -> Result<ControlStateMachineV1, StorageError> {
        self.inner.read_state_machine()
    }
    fn save_state_machine(&self, state: &ControlStateMachineV1) -> Result<(), StorageError> {
        self.inner.save_state_machine(state)
    }
    fn read_snapshot(&self) -> Result<Option<ControlSnapshotV1>, StorageError> {
        self.inner.read_snapshot()
    }
    fn save_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.inner.save_snapshot(snapshot)
    }
    fn install_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.inner.install_snapshot(snapshot)
    }

    fn read_initial_membership(&self) -> Result<Option<ControlInitialMembershipV1>, StorageError> {
        self.inner.read_initial_membership()
    }

    fn save_initial_membership(
        &self,
        initial: &ControlInitialMembershipV1,
    ) -> Result<bool, StorageError> {
        self.inner.save_initial_membership(initial)
    }

    fn read_rollback_counter(&self) -> Result<u64, StorageError> {
        self.inner.read_rollback_counter()
    }

    fn read_peer_high_water(
        &self,
    ) -> Result<
        std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlPeerHighWaterV1,
        >,
        StorageError,
    > {
        self.inner.read_peer_high_water()
    }

    fn merge_peer_high_water(
        &self,
        updates: &std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlPeerHighWaterV1,
        >,
    ) -> Result<bool, StorageError> {
        self.inner.merge_peer_high_water(updates)
    }

    fn prune_peer_high_water(
        &self,
        keep: &std::collections::BTreeSet<riffdb_storage_api::control_store::ControlNodeIdV1>,
    ) -> Result<(), StorageError> {
        self.inner.prune_peer_high_water(keep)
    }
}

fn probe_config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        // Each snapshot purges all but two entries.
        snapshot_after_entries: 8,
        entries_kept_after_snapshot: 2,
        ..config()
    }
}

fn longest(record: &Mutex<Vec<Duration>>) -> Option<Duration> {
    record
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .copied()
        .max()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_follower_store_keeps_the_leader_lease_through_purge_and_vote() {
    let config = probe_config();
    probe(config, config.heartbeat_interval * 3).await;
}

/// The probe rerun at the heartbeat bound of decision 7, L/4 (WP-982 review
/// F1). The follower's vote write queues behind the store thread's lagging
/// append and every append queued with it; those are group-committed in one
/// write, so the vote waits for at most two append latencies, below the
/// election timeout. OpenRaft keeps one append in flight per follower, so
/// the library queues at most one append behind the lagging one here; the
/// binding's unit test `a_vote_behind_queued_appends_waits_for_one_grouped_write`
/// queues four.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_follower_votes_within_an_election_timeout_at_a_quarter_lease_heartbeat() {
    let config = ControlPlaneConfig {
        heartbeat_interval: probe_config().lease_duration / 4,
        ..probe_config()
    };
    // Two append latencies stay below the election timeout minimum.
    probe(config, config.election_timeout_min * 3 / 8).await;
}

async fn probe(config: ControlPlaneConfig, lag: Duration) {
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    let mut slow = None;
    nodes[1].wrap_store(|inner| {
        let store = Arc::new(SlowAppends {
            inner,
            lag,
            slow: AtomicBool::new(false),
            appends: AtomicU64::new(0),
            purges: Mutex::new(Vec::new()),
            votes: Mutex::new(Vec::new()),
        });
        slow = Some(store.clone());
        store
    });
    let slow = slow.unwrap();
    form_group(&net, &mut nodes, config).await;
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    let (leader, follower, third) = (ids[0], ids[1], ids[2]);
    let term = nodes[0].vote.epoch().unwrap().get() - control_net::BASE;
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    assert_eq!(designated, epoch(control_net::BASE + term));
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    // The leader's quorum is now itself and the slow follower only.
    net.partition(leader, third);
    net.partition(follower, third);
    slow.slow.store(true, Ordering::SeqCst);
    net.clear_deliveries();
    let window_start = Instant::now();

    // Sample the leader's cell concurrently with the churn.
    let sampling = Arc::new(AtomicBool::new(true));
    let sampler = {
        let sampling = sampling.clone();
        let authority = nodes[0].authority.clone();
        let vote = nodes[0].vote.clone();
        let clock = nodes[0].clock.clone();
        tokio::spawn(async move {
            use riffdb_commit::ControlLeaseClock as _;
            let mut interval = tokio::time::interval(Duration::from_millis(5));
            let (mut samples, mut closed) = (0_u64, Vec::new());
            while sampling.load(Ordering::SeqCst) {
                interval.tick().await;
                samples += 1;
                if let Err(refusal) = authority.check(&vote, clock.now()) {
                    closed.push((window_start.elapsed(), refusal));
                }
            }
            (samples, closed)
        })
    };

    // Membership churn: every entry must reach the slow follower's store
    // before it commits, and it snapshots and purges after eight.
    let stranger = ControlNodeIdV1::new(third.get() + 5_000).unwrap();
    for round in 0..12 {
        let members = if round % 2 == 0 {
            vec![leader, follower, third, stranger]
        } else {
            ids.clone()
        };
        propose(nodes[0].plane(), membership(&[&ids], &members))
            .await
            .expect("each churn entry commits through the slow follower");
    }
    eventually("the slow follower purged its log", || {
        !slow
            .purges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    })
    .await;
    sampling.store(false, Ordering::SeqCst);
    let (samples, closed) = sampler.await.unwrap();
    let window = window_start.elapsed();

    let lagged = slow.appends.load(Ordering::SeqCst);
    let acked = net
        .deliveries()
        .into_iter()
        .filter(|d| d.from == leader && d.to == follower && d.method == ControlRpcMethod::Append)
        .filter(|d| matches!(d.outcome, Ok(ControlRpcReply::Append(_))))
        .map(|d| d.answered)
        .collect::<BTreeSet<_>>();
    let longest_gap = acked
        .iter()
        .zip(acked.iter().skip(1))
        .map(|(a, b)| *b - *a)
        .max()
        .unwrap_or(window);
    let purge = longest(&slow.purges).unwrap();
    eprintln!(
        "slow-store probe: window {window:?}, lagged appends {lagged} of {lag:?}, \
         {samples} samples, {} closed, longest acknowledged-append gap {longest_gap:?}, \
         longest purge {purge:?}",
        closed.len()
    );
    assert!(lagged >= 12, "the churn went through the lagging store");
    assert!(samples > 100, "the cell was sampled throughout");
    assert!(
        closed.is_empty(),
        "the leader's authority cell stayed open: {closed:?}"
    );
    assert!(nodes[0].plane().is_leader());
    assert_eq!(nodes[0].vote.epoch(), Some(designated), "no new term");
    assert!(
        longest_gap < config.lease_duration / 2,
        "acknowledged heartbeats kept arriving: {longest_gap:?}"
    );

    // A vote on the slow follower: heal the third node, let it catch up, and
    // transfer leadership to it; it asks the slow follower for its vote.
    net.heal();
    let leader_last = nodes[0].plane().membership().unwrap();
    eventually("the third node catches up", || {
        nodes[2]
            .plane()
            .membership()
            .is_ok_and(|view| view.members() == leader_last.members())
    })
    .await;
    let votes_before = slow
        .votes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len();
    // One more entry, so the slow follower's store thread is inside a
    // lagging append when the vote arrives and the vote write queues
    // behind it.
    let appends_before = slow.appends.load(Ordering::SeqCst);
    let pending = {
        let plane = nodes[0].plane.clone().unwrap();
        let ids = ids.clone();
        tokio::spawn(async move { plane.propose_membership(membership(&[&ids], &ids)).await })
    };
    eventually("the slow follower is inside a lagging append", || {
        slow.appends.load(Ordering::SeqCst) > appends_before
    })
    .await;
    let transfer = Instant::now();
    nodes[0].plane().transfer_leadership(third).await.unwrap();
    eventually("the third node leads", || leader_of(&nodes) == Some(2)).await;
    let elected = transfer.elapsed();
    // The entry may commit or be discarded with the old leader's term.
    let _ = pending.await.unwrap();
    // The new leader needs only the old one's vote; the slow follower's
    // answer arrives once its vote write clears the lagging append.
    eventually("the slow follower answered the vote request", || {
        net.deliveries()
            .iter()
            .any(|d| d.from == third && d.to == follower && d.method == ControlRpcMethod::Vote)
    })
    .await;
    let votes = slow.votes.lock().unwrap_or_else(PoisonError::into_inner)[votes_before..].to_vec();
    // The vote request's round trip includes the slow follower's core
    // handling it and its inline vote write behind any queued appends.
    let vote_round_trips = net
        .deliveries()
        .into_iter()
        .filter(|d| d.from == third && d.to == follower && d.method == ControlRpcMethod::Vote)
        .map(|d| d.answered - d.sent)
        .collect::<Vec<_>>();
    eprintln!(
        "slow-store probe: transfer elected in {elected:?}; slow follower vote writes {votes:?}, \
         vote round trips {vote_round_trips:?}"
    );
    assert!(!votes.is_empty(), "the slow follower persisted a vote");
    assert!(
        vote_round_trips
            .iter()
            .all(|round_trip| *round_trip < config.election_timeout_min),
        "the slow follower answered the vote within an election timeout: {vote_round_trips:?}"
    );
    assert!(
        elected < config.lease_duration * 2,
        "the election completed despite the lagging store: {elected:?}"
    );
    assert!(
        nodes[0].check().is_err(),
        "the old leader's cell closed once it lost leadership"
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
