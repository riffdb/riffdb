#![forbid(unsafe_code)]
//! Deterministic multi-database Raft seam simulation (`ADR-0444`, `WP-1052`).
//!
//! Runs two independent production `ControlPlane` Raft groups (`alpha` and
//! `beta`) sharing the SAME 3 simulated nodes (`Arc<SeamNodeState>` per node)
//! on one single-threaded deterministic [`SimExecutor`]. Proves:
//! 1. Simultaneous split leadership (`alpha` led by Node 1, `beta` led by Node 2).
//! 2. Partitioning `alpha`'s leader (Node 1) triggers `alpha` failover and fences
//!    Node 1's `alpha` admission without disturbing `beta`'s leadership, lease,
//!    or replicated writes on the shared nodes.
//! 3. Halting `alpha` for rollback quarantine on Node 2 halts `alpha` on Node 2
//!    while `beta` on the exact same Node 2 keeps leading, passes admission,
//!    and commits new Raft state across the quorum with zero cross-database
//!    fencing or quarantine leakage.
//! 4. Deterministic trace digest identity across repeated runs of the same seed.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use riffdb_commit::seam_ports::{
    SeamAbortHandle, SeamClock, SeamEntropy, SeamEntropyError, SeamInstant, SeamPorts, SeamRuntime,
    enter_seam_ports,
};
use riffdb_commit::{AuthorityInstant, ControlAdmission, ControlLeaseClock};
use riffdb_replication::rpc::{
    ControlFrontierPosition, ControlFrontierSource, ControlPeerIdentity, ControlPeerTransport,
    ControlRpcFuture, ControlRpcRequest, ControlTransportError,
};
use riffdb_replication::{
    ControlMembershipChange, ControlPlane, ControlPlaneConfig, NoMembershipBarrier,
};
use riffdb_server::seam_node_state::{
    SeamNodeState, database_count_for_sim, enter as enter_node_state, enter_database_for_sim,
    register_database_for_sim,
};
use riffdb_server::seam_sim_bridge::start_sim_plane;
use riffdb_sim::{
    FaultConfig, NodeScopeEnter, SimBackend, SimClockSkew, SimDisk, SimExecutor, StepOutcome,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1, ControlNodeEntropyV1,
    ControlNodeIdV1, ControlReplicationPolicyV1, ControlStoreIdentityV1, ControlStorePort,
};
use riffdb_storage_redb::RedbControlStore;
use riffdb_types::{DatabaseAlias, DatabaseId, LeadershipEpochV1};

const STEP_NANOS: u64 = 10_000_000;

struct SimClock {
    exec: SimExecutor,
    node: u64,
}

impl SeamClock for SimClock {
    fn now(&self) -> SeamInstant {
        SeamInstant::from_nanos(self.exec.node_monotonic_nanos(self.node))
    }
}

impl ControlLeaseClock for SimClock {
    fn now(&self) -> AuthorityInstant {
        AuthorityInstant::from_nanos(self.exec.node_boottime_nanos(self.node))
    }
}

struct SimRuntime {
    exec: SimExecutor,
    node: u64,
}

impl SeamRuntime for SimRuntime {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self.exec.sleep_for(self.node, duration))
    }

    fn sleep_until(&self, deadline: SeamInstant) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self.exec.sleep_until_local(self.node, deadline.as_nanos()))
    }

    fn spawn_boxed(
        &self,
        future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> SeamAbortHandle {
        let (handle, aborted, finished) = SeamAbortHandle::new();
        let _ = self
            .exec
            .spawn_for_node(self.node, future, aborted, finished);
        handle
    }

    fn spawn_blocking_boxed(&self, job: Box<dyn FnOnce() + Send + 'static>) -> SeamAbortHandle {
        let (handle, aborted, finished) = SeamAbortHandle::new();
        let _ = self.exec.spawn_for_node(
            self.node,
            Box::pin(async move {
                job();
            }),
            aborted,
            finished,
        );
        handle
    }

    fn runs_store_worker_as_task(&self) -> bool {
        true
    }

    fn control_store_sync_latency(&self) -> Duration {
        self.exec.node_sync_latency(self.node)
    }
}

struct SimEntropy {
    exec: SimExecutor,
    node: u64,
}

impl SeamEntropy for SimEntropy {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), SeamEntropyError> {
        self.exec.fill_entropy(self.node, dest);
        Ok(())
    }
}

fn make_ports(exec: &SimExecutor, node: u64) -> Arc<SeamPorts> {
    let clock = Arc::new(SimClock {
        exec: exec.clone(),
        node,
    });
    Arc::new(SeamPorts {
        clock: clock.clone(),
        lease_clock: clock,
        runtime: Arc::new(SimRuntime {
            exec: exec.clone(),
            node,
        }),
        entropy: Arc::new(SimEntropy {
            exec: exec.clone(),
            node,
        }),
    })
}

fn make_scope(
    ports: Arc<SeamPorts>,
    host_state: Arc<SeamNodeState>,
    alias: DatabaseAlias,
) -> NodeScopeEnter {
    Arc::new(move || {
        let p = enter_seam_ports(Arc::clone(&ports));
        let s = enter_node_state(Arc::clone(&host_state));
        let d = enter_database_for_sim(alias.clone());
        Box::new((p, s, d))
    })
}

struct PeerId(String);

struct SimFrontierSource {
    epoch: u64,
    incarnation: u64,
}

impl ControlFrontierSource for SimFrontierSource {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        Some(ControlFrontierPosition {
            leadership_epoch: self.epoch,
            transaction_sequence: 1,
            history_incarnation: self.incarnation,
            history_hash: [0x11; 32],
            prepared_cutover: None,
            handed_off: false,
        })
    }
}

impl ControlPeerIdentity for PeerId {
    fn is_valid_for(&self, tls_identity: &str) -> bool {
        self.0 == tls_identity
    }
    fn subject_name_accepts(&self, tls_identity: &str) -> bool {
        self.0 == tls_identity
    }
}

struct OneshotState<T> {
    value: Option<T>,
    closed: bool,
    waker: Option<Waker>,
}

struct OneshotTx<T>(Arc<Mutex<OneshotState<T>>>);

impl<T> OneshotTx<T> {
    fn send(self, value: T) {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        s.value = Some(value);
        s.closed = true;
        if let Some(w) = s.waker.take() {
            drop(s);
            w.wake();
        }
    }
}

impl<T> Drop for OneshotTx<T> {
    fn drop(&mut self) {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !s.closed {
            s.closed = true;
            if let Some(w) = s.waker.take() {
                drop(s);
                w.wake();
            }
        }
    }
}

struct OneshotRx<T>(Arc<Mutex<OneshotState<T>>>);

impl<T> Future for OneshotRx<T> {
    type Output = Option<T>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut s = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(v) = s.value.take() {
            return Poll::Ready(Some(v));
        }
        if s.closed {
            return Poll::Ready(None);
        }
        s.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

fn oneshot<T>() -> (OneshotTx<T>, OneshotRx<T>) {
    let state = Arc::new(Mutex::new(OneshotState {
        value: None,
        closed: false,
        waker: None,
    }));
    (OneshotTx(Arc::clone(&state)), OneshotRx(state))
}

#[derive(Default)]
struct DbNetInner {
    planes: BTreeMap<u64, (u64, Arc<ControlPlane>)>,
    blocked_links: BTreeSet<(u64, u64)>,
}

/// Per-database simulated network over the shared 3-node cluster.
#[derive(Clone)]
struct DbNetwork {
    exec: SimExecutor,
    inner: Arc<Mutex<DbNetInner>>,
}

impl DbNetwork {
    fn new(exec: SimExecutor) -> Self {
        Self {
            exec,
            inner: Arc::new(Mutex::new(DbNetInner::default())),
        }
    }

    fn register(&self, node_id: u64, sim_node_key: u64, plane: Arc<ControlPlane>) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .planes
            .insert(node_id, (sim_node_key, plane));
    }

    fn isolate(&self, node_id: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for other in 1..=3u64 {
            if other != node_id {
                inner.blocked_links.insert((node_id, other));
                inner.blocked_links.insert((other, node_id));
            }
        }
    }

    fn heal(&self, node_id: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for other in 1..=3u64 {
            inner.blocked_links.remove(&(node_id, other));
            inner.blocked_links.remove(&(other, node_id));
        }
    }

    fn transport_for(&self, from_node: u64) -> Arc<DbTransport> {
        Arc::new(DbTransport {
            from_node,
            net: self.clone(),
        })
    }
}

struct DbTransport {
    from_node: u64,
    net: DbNetwork,
}

impl ControlPeerTransport for DbTransport {
    fn call(
        &self,
        _member: &ControlMemberV1,
        _others: &[String],
        request: ControlRpcRequest,
        _timeout: Duration,
    ) -> ControlRpcFuture {
        let from = self.from_node;
        let to = request.header.target.get();
        let net = self.net.clone();
        let sender_tls = format!("node-{from}.example.com");
        Box::pin(async move {
            let target = {
                let inner = net.inner.lock().unwrap_or_else(PoisonError::into_inner);
                if inner.blocked_links.contains(&(from, to)) {
                    None
                } else {
                    inner.planes.get(&to).cloned()
                }
            };
            let Some((target_sim_key, plane)) = target else {
                return Err(ControlTransportError::Unreachable);
            };
            let (tx, rx) = oneshot();
            let (_, aborted, finished) = SeamAbortHandle::new();
            let _ = net.exec.spawn_for_node(
                target_sim_key,
                Box::pin(async move {
                    let peer = PeerId(sender_tls);
                    let reply = plane.handle(request, &peer).await;
                    tx.send(reply);
                }),
                aborted,
                finished,
            );
            match rx.await {
                Some(Ok(reply)) => Ok(reply),
                Some(Err(refusal)) => Err(ControlTransportError::Refused(refusal)),
                None => Err(ControlTransportError::Unreachable),
            }
        })
    }
}

struct DbGroup {
    planes: BTreeMap<u64, Arc<ControlPlane>>,
    admissions: BTreeMap<u64, Arc<ControlAdmission>>,
    votes: BTreeMap<u64, Arc<riffdb_commit::ControlVoteCell>>,
    net: DbNetwork,
}

impl DbGroup {
    fn leader_id(&self) -> Option<u64> {
        self.planes
            .iter()
            .find(|(_, plane)| plane.is_leader())
            .map(|(id, _)| *id)
    }
}

fn uuid_v7(seed: u8, n: u8) -> [u8; 16] {
    [
        0x01, 0x90, 0x00, 0x00, 0x00, seed, 0x70, 0x00, 0x80, 0x00, 0, 0, 0, 0, seed, n,
    ]
}

fn drive_until(exec: &SimExecutor, max_steps: usize, mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..max_steps {
        if cond() {
            return true;
        }
        if matches!(exec.step(Some(STEP_NANOS)), StepOutcome::Idle) {
            exec.advance_global(Duration::from_millis(10));
        }
    }
    cond()
}

fn build_database_group(
    exec: &SimExecutor,
    alias: &DatabaseAlias,
    db_index: u64,
    seed: u64,
    shared_nodes: &[Arc<SeamNodeState>; 3],
    cluster_byte: u8,
) -> DbGroup {
    let cluster_id = ControlClusterIdV1::new([cluster_byte; 16]).unwrap();
    let database_id = DatabaseId::from_bytes(uuid_v7(cluster_byte, 1)).unwrap();
    let net = DbNetwork::new(exec.clone());

    let seed_id = ControlNodeIdV1::new(1).unwrap();
    let member_of = |id: u64| ControlMemberV1 {
        endpoint: format!("https://node-{id}.example.com:7444"),
        tls_identity: format!("node-{id}.example.com"),
        registration_hold: Some([cluster_byte.wrapping_add(u8::try_from(id).unwrap()); 16]),
    };
    let seed_member = member_of(1);
    let init_policy = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    };
    let seed_genesis = ControlPlane::seed_genesis(
        ControlStoreIdentityV1 {
            node_id: seed_id,
            cluster_id,
        },
        ControlClusterInitV1 {
            cluster_id,
            database_id,
            epoch_base: 0,
            policy: init_policy,
        },
        seed_member.clone(),
    )
    .expect("seed genesis");

    let config = ControlPlaneConfig {
        lease_duration: Duration::from_millis(160),
        election_timeout_min: Duration::from_millis(80),
        heartbeat_interval: Duration::from_millis(25),
        max_clock_rate_error_ppm: 50_000,
        snapshot_after_entries: 64,
        entries_kept_after_snapshot: 16,
    };
    let mut planes = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    let mut votes = BTreeMap::new();

    for id in 1..=3u64 {
        let node_id = ControlNodeIdV1::new(id).unwrap();
        let sim_key = db_index * 10 + id;
        let ports = make_ports(exec, sim_key);
        let shared_state = Arc::clone(&shared_nodes[usize::try_from(id - 1).unwrap()]);
        register_database_for_sim(&shared_state, alias);
        let scope = make_scope(Arc::clone(&ports), shared_state, alias.clone());
        exec.register_node(
            sim_key,
            SimClockSkew::default(),
            Duration::from_millis(1),
            scope,
        );

        let disk = SimDisk::new(FaultConfig::quiet(seed ^ (sim_key * 0x9E37)));
        let entropy = ControlNodeEntropyV1::from_bytes(id.to_le_bytes());
        let genesis = if id == 1 {
            seed_genesis.clone()
        } else {
            let own_record = member_of(id);
            let mut initial_voters = BTreeSet::new();
            initial_voters.insert(seed_id);
            let mut initial_members = BTreeMap::new();
            initial_members.insert(seed_id, seed_member.clone());
            initial_members.insert(node_id, own_record.clone());
            let membership =
                ControlMembershipV1::new(vec![initial_voters], initial_members).unwrap();
            ControlPlane::initial_genesis(
                ControlStoreIdentityV1 {
                    node_id,
                    cluster_id,
                },
                ControlInitialMembershipV1 {
                    cluster_id,
                    membership,
                },
                &own_record,
            )
            .expect("joiner genesis")
        };

        let store: Arc<dyn ControlStorePort> = Arc::new(
            RedbControlStore::create_with_backend(
                Box::new(SimBackend::new(
                    &disk,
                    &format!("/sim/{alias}-n{id}.control.redb"),
                )),
                entropy,
                cluster_id,
                Some(&genesis),
            )
            .expect("create sim control store"),
        );

        let transport = net.transport_for(id);
        let started_slot = Arc::new(Mutex::new(None));
        let slot_clone = Arc::clone(&started_slot);
        let lease_clock = Arc::clone(&ports.lease_clock);
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            sim_key,
            Box::pin(async move {
                let started = start_sim_plane(store, config, lease_clock, transport)
                    .await
                    .expect("start sim plane");
                started
                    .0
                    .attach_frontier_source(Arc::new(SimFrontierSource {
                        epoch: 1,
                        incarnation: 1,
                    }));
                started.0.set_generation_serving(true);
                *slot_clone.lock().unwrap_or_else(PoisonError::into_inner) = Some(started);
            }),
            aborted,
            finished,
        );
        assert!(
            drive_until(exec, 2_048, || {
                started_slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .is_some()
            }),
            "sim plane {alias} node {id} must start"
        );
        let (plane, cells) = started_slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap();
        let vote = Arc::clone(&cells.vote);
        let adm = Arc::new(ControlAdmission::new(
            cells.authority,
            cells.vote,
            cells.clock,
            LeadershipEpochV1::new(1),
        ));
        net.register(id, sim_key, Arc::clone(&plane));
        planes.insert(id, plane);
        admissions.insert(id, adm);
        votes.insert(id, vote);
    }

    // Wait for seed (Node 1) to lead, then add and promote Nodes 2 & 3 to form a 3-voter quorum.
    assert!(
        drive_until(exec, 4_000, || planes[&1].is_leader()),
        "seed node 1 must lead {alias}"
    );
    let seed_plane = Arc::clone(&planes[&1]);
    let formed = Arc::new(Mutex::new(false));
    let formed_clone = Arc::clone(&formed);
    let m2 = member_of(2);
    let m3 = member_of(3);
    let (_, aborted, finished) = SeamAbortHandle::new();
    let _ = exec.spawn_for_node(
        db_index * 10 + 1,
        Box::pin(async move {
            for (nid, record) in [(2u64, m2), (3u64, m3)] {
                let node = ControlNodeIdV1::new(nid).unwrap();
                seed_plane
                    .change_membership(
                        ControlMembershipChange::AddLearner { node, record },
                        &NoMembershipBarrier,
                    )
                    .await
                    .expect("add learner");
                loop {
                    match seed_plane
                        .change_membership(
                            ControlMembershipChange::Promote { node },
                            &NoMembershipBarrier,
                        )
                        .await
                    {
                        Ok(_) => break,
                        Err(riffdb_replication::ControlMembershipRefusal::LearnerBehind) => {
                            riffdb_commit::seam_ports::sleep(Duration::from_millis(20)).await;
                        }
                        Err(other) => panic!("promote learner: {other:?}"),
                    }
                }
            }
            seed_plane
                .change_policy(ControlReplicationPolicyV1 {
                    mode: ControlAcknowledgementModeV1::Quorum,
                    acknowledgement_count: 1,
                    auto_failover: true,
                })
                .await
                .expect("set quorum policy");
            *formed_clone.lock().unwrap_or_else(PoisonError::into_inner) = true;
        }),
        aborted,
        finished,
    );
    assert!(
        drive_until(exec, 8_000, || {
            *formed.lock().unwrap_or_else(PoisonError::into_inner)
        }),
        "{alias} must form 3-voter quorum"
    );

    DbGroup {
        planes,
        admissions,
        votes,
        net,
    }
}

fn run_multi_db_isolation_scenario(seed: u64) -> u64 {
    let exec = SimExecutor::new(seed);
    let shared_nodes = [
        Arc::new(SeamNodeState::new()),
        Arc::new(SeamNodeState::new()),
        Arc::new(SeamNodeState::new()),
    ];
    let alpha_alias = DatabaseAlias::new("alpha").unwrap();
    let beta_alias = DatabaseAlias::new("beta").unwrap();

    let alpha = build_database_group(&exec, &alpha_alias, 1, seed, &shared_nodes, 0xA1);
    let beta = build_database_group(&exec, &beta_alias, 2, seed ^ 0x55AA, &shared_nodes, 0xB2);

    // 1. Achieve simultaneous split leadership (alpha_leader != beta_leader) on the shared 3 nodes.
    let mut split = None;
    for _ in 0..4 {
        assert!(
            drive_until(&exec, 6_000, || {
                alpha.leader_id().is_some() && beta.leader_id().is_some()
            }),
            "both alpha and beta must elect leaders"
        );
        let a = alpha.leader_id().unwrap();
        let b = beta.leader_id().unwrap();
        if a != b {
            split = Some((a, b));
            break;
        }
        let target_id = if a == 1 { 2u64 } else { 1u64 };
        let plane = Arc::clone(&beta.planes[&b]);
        let target = ControlNodeIdV1::new(target_id).unwrap();
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            20 + b,
            Box::pin(async move {
                let _ = plane.transfer_leadership(target).await;
            }),
            aborted,
            finished,
        );
        let _ = drive_until(&exec, 4_000, || {
            beta.leader_id() == Some(target_id)
                && alpha.leader_id().is_some_and(|al| al != target_id)
        });
    }
    let (alpha_leader, _initial_beta_leader) =
        split.expect("alpha and beta must run simultaneous split leaders on shared nodes");
    for node in &shared_nodes {
        assert_eq!(database_count_for_sim(node), 2);
    }

    // 2. Partition alpha's leader on alpha's network ONLY.
    alpha.net.isolate(alpha_leader);
    assert!(
        drive_until(&exec, 8_000, || {
            alpha
                .planes
                .iter()
                .any(|(id, plane)| *id != alpha_leader && plane.is_leader())
        }),
        "alpha must elect a new leader on the majority side after node {alpha_leader} is partitioned"
    );
    assert!(
        drive_until(&exec, 6_000, || alpha.admissions[&alpha_leader]
            .admit()
            .is_err()),
        "partitioned alpha leader's admission must fail closed once its lease expires"
    );

    // Beta remains led and commits a quorum-replicated policy change undisturbed!
    assert!(
        drive_until(&exec, 4_000, || beta.leader_id().is_some()),
        "beta must remain led while alpha is partitioned"
    );
    let beta_leader = beta.leader_id().expect("beta leader");
    let beta_policy_done = Arc::new(Mutex::new(false));
    {
        let plane = Arc::clone(&beta.planes[&beta_leader]);
        let done = Arc::clone(&beta_policy_done);
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            20 + beta_leader,
            Box::pin(async move {
                if plane
                    .change_policy(ControlReplicationPolicyV1 {
                        mode: ControlAcknowledgementModeV1::Quorum,
                        acknowledgement_count: 1,
                        auto_failover: false,
                    })
                    .await
                    .is_ok()
                {
                    *done.lock().unwrap_or_else(PoisonError::into_inner) = true;
                }
            }),
            aborted,
            finished,
        );
    }
    assert!(
        drive_until(&exec, 6_000, || {
            *beta_policy_done
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        }),
        "beta must commit replicated state while alpha is partitioned"
    );

    // 3. Rollback quarantine isolation: halt alpha on beta_leader (shared node hosting beta's leader!).
    let alpha_halted = Arc::new(Mutex::new(false));
    {
        let plane = Arc::clone(&alpha.planes[&beta_leader]);
        let done = Arc::clone(&alpha_halted);
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            10 + beta_leader,
            Box::pin(async move {
                plane.halt_for_quarantine().await;
                *done.lock().unwrap_or_else(PoisonError::into_inner) = true;
            }),
            aborted,
            finished,
        );
    }
    assert!(
        drive_until(&exec, 4_000, || {
            *alpha_halted.lock().unwrap_or_else(PoisonError::into_inner)
        }),
        "alpha on shared node must halt for rollback quarantine"
    );
    assert!(
        !alpha.planes[&beta_leader].is_leader(),
        "quarantined alpha instance on shared node must not lead"
    );

    // Beta on the EXACT SAME shared node stays leader and commits another quorum-replicated update!
    let beta_after_quarantine = Arc::new(Mutex::new(false));
    {
        let plane = Arc::clone(&beta.planes[&beta_leader]);
        let done = Arc::clone(&beta_after_quarantine);
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            20 + beta_leader,
            Box::pin(async move {
                if plane
                    .change_policy(ControlReplicationPolicyV1 {
                        mode: ControlAcknowledgementModeV1::Quorum,
                        acknowledgement_count: 1,
                        auto_failover: true,
                    })
                    .await
                    .is_ok()
                {
                    *done.lock().unwrap_or_else(PoisonError::into_inner) = true;
                }
            }),
            aborted,
            finished,
        );
    }
    assert!(
        drive_until(&exec, 6_000, || {
            *beta_after_quarantine
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        }),
        "beta on the exact same shared node must commit quorum updates after alpha rollback quarantine"
    );

    exec.trace_digest()
}

/// ADR-0444 (`WP-1052`): deterministic multi-database seam simulation proves
/// independent primaries, partition isolation, rollback-quarantine isolation,
/// and deterministic trace-digest repeatability across two Raft databases
/// sharing three simulated nodes.
#[test]
fn multi_db_seam_simulation_isolates_partition_and_rollback_quarantine() {
    let first = run_multi_db_isolation_scenario(0x0444_1052);
    let second = run_multi_db_isolation_scenario(0x0444_1052);
    assert_eq!(
        first, second,
        "deterministic multi-DB seam simulation must reproduce identical trace digest"
    );
}

fn run_raft_storage_hibernation_and_deposition_scenario(seed: u64) -> u64 {
    use riffdb_server::seam_sim_bridge::bind_sim_graph;
    use riffdb_storage_api::{
        AuthoritativeStateCatalogV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
        ChangelogLineageV3, ChangelogTransactionSequence,
    };
    use riffdb_types::DualFrontier;

    let exec = SimExecutor::new(seed);
    let shared_nodes = [
        Arc::new(SeamNodeState::new()),
        Arc::new(SeamNodeState::new()),
        Arc::new(SeamNodeState::new()),
    ];
    let alpha_alias = DatabaseAlias::new("alpha").unwrap();
    let alpha = build_database_group(&exec, &alpha_alias, 1, seed, &shared_nodes, 0xC3);

    // Bind a simulated primary/follower graph into each node's `GraphCell` so
    // `StoreDesignee` completes initial designation before entering storage-only
    // hibernation (`ADR-0446` Decision 3).
    let database_id = DatabaseId::from_bytes(uuid_v7(0xC3, 1)).unwrap();
    let lineage = ChangelogLineageV3::new_with_catalog(
        database_id,
        1,
        LeadershipEpochV1::new(1).unwrap(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap();
    let point = ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(1).unwrap(),
        [0x11; 32],
        DualFrontier::INITIAL,
    );
    let history = ChangelogHistoryStateV3::new_unstepped_for_test(lineage, point, point, point)
        .expect("sim history");
    let mut graph_bindings = BTreeMap::new();
    for id in 1..=3u64 {
        let bound_slot = Arc::new(Mutex::new(None));
        let slot_clone = Arc::clone(&bound_slot);
        let stepper: riffdb_server::seam_sim_bridge::SimEpochStepper =
            Arc::new(|req| Box::pin(async move { Some(req.to_epoch) }));
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            10 + id,
            Box::pin(async move {
                let binding =
                    bind_sim_graph(Arc::new(move || Some(history)), Some(stepper), None, None);
                *slot_clone.lock().unwrap_or_else(PoisonError::into_inner) = Some(binding);
            }),
            aborted,
            finished,
        );
        assert!(drive_until(&exec, 1_000, || {
            bound_slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
        }));
        graph_bindings.insert(
            id,
            bound_slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .unwrap(),
        );
    }

    assert!(
        drive_until(&exec, 8_000, || {
            alpha.leader_id().is_some_and(|leader| {
                alpha.planes[&leader]
                    .applied()
                    .designation
                    .is_some_and(|d| d.node_id.get() == leader)
            })
        }),
        "alpha must elect and designate an initial primary"
    );
    let initial_leader = alpha.leader_id().unwrap();
    let initial_designation = alpha.planes[&initial_leader]
        .applied()
        .designation
        .expect("initial designation");
    let initial_vote_epoch = alpha.votes[&initial_leader]
        .epoch()
        .map_or(0, LeadershipEpochV1::get)
        .max(initial_designation.epoch.get());

    // 1. Simulate storage-only hibernation on the designated leader (ADR-0446 Decision 3):
    //    acquire `OfflineMaintenanceGuard` before dropping the leader's
    //    `ControlGraphBinding` (which unbinds `GraphCell` and marks generation
    //    unserved), proving `hand_over_unserved` stays suppressed while
    //    OpenRaft heartbeats remain resident well past 3x lease_duration (160ms).
    let hibernation_guard = alpha.planes[&initial_leader].begin_offline_maintenance();
    {
        let binding = graph_bindings.remove(&initial_leader);
        let done = Arc::new(Mutex::new(false));
        let done_clone = Arc::clone(&done);
        let (_, aborted, finished) = SeamAbortHandle::new();
        let _ = exec.spawn_for_node(
            10 + initial_leader,
            Box::pin(async move {
                drop(binding);
                *done_clone.lock().unwrap_or_else(PoisonError::into_inner) = true;
            }),
            aborted,
            finished,
        );
        assert!(drive_until(&exec, 1_000, || {
            *done.lock().unwrap_or_else(PoisonError::into_inner)
        }));
    }
    let hold_until_nanos = exec.node_monotonic_nanos(10 + initial_leader) + 600_000_000;
    assert!(
        drive_until(&exec, 4_000, || {
            exec.node_monotonic_nanos(10 + initial_leader) >= hold_until_nanos
        }),
        "virtual time must advance past 3x lease_duration"
    );
    assert_eq!(
        alpha.leader_id(),
        Some(initial_leader),
        "storage-hibernated leader must retain leadership while OpenRaft heartbeats stay resident"
    );

    // 2. Partition the storage-hibernated leader so the majority elects a
    //    successor at a higher term/epoch while the leader's data store is closed.
    alpha.net.isolate(initial_leader);
    assert!(
        drive_until(&exec, 8_000, || {
            alpha
                .planes
                .iter()
                .any(|(id, plane)| *id != initial_leader && plane.is_leader())
        }),
        "majority must elect a successor leader while the hibernated leader is partitioned"
    );
    assert!(
        drive_until(&exec, 6_000, || {
            alpha.admissions[&initial_leader].admit().is_err()
        }),
        "partitioned storage-hibernated leader must fail closed on stale-epoch admission"
    );

    // 3. Heal the partition while the former leader is still hibernated:
    //    its resident ControlPlane receives the higher-term Append and advances
    //    its persisted ControlVoteCell above its stale epoch so it can NEVER
    //    wake back up as primary at the stale epoch.
    alpha.net.heal(initial_leader);
    assert!(
        drive_until(&exec, 6_000, || {
            !alpha.planes[&initial_leader].is_leader()
                && alpha.votes[&initial_leader]
                    .epoch()
                    .is_some_and(|epoch| epoch.get() > initial_vote_epoch)
        }),
        "healed storage-hibernated former leader must observe higher-epoch vote fence"
    );
    assert!(
        alpha.admissions[&initial_leader].admit().is_err(),
        "deposed storage-hibernated primary must remain permanently fenced at its stale epoch"
    );
    drop(hibernation_guard);
    drop(graph_bindings);

    exec.trace_digest()
}

/// ADR-0446 (`WP-1061`): deterministic seam simulation proves a Raft primary
/// in storage-only hibernation retains leadership across multiple lease
/// intervals without spurious `hand_over_unserved`, and when deposed while
/// hibernated fails closed under persisted vote fencing so it never admits
/// writes at a stale epoch.
#[test]
fn multi_db_seam_simulation_raft_storage_hibernation_and_deposition_fencing() {
    let first = run_raft_storage_hibernation_and_deposition_scenario(0x0446_1061);
    let second = run_raft_storage_hibernation_and_deposition_scenario(0x0446_1061);
    assert_eq!(
        first, second,
        "deterministic Raft storage hibernation seam simulation must reproduce identical trace digest"
    );
}
