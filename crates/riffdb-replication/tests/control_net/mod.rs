//! An in-process control network: every RPC is encoded to its
//! `riffdb.control.v1` bytes, decoded strictly, served by the target's
//! `ControlPlane::handle`, and its reply encoded and decoded again, so the
//! tests run the whole wire path but the socket.

#![allow(dead_code, reason = "each test binary uses part of the harness")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use riffdb_commit::{
    AdmissionAuthorityCell, AdmissionRefusal, BoottimeLeaseClock, ControlVoteCell,
};
use riffdb_replication::rpc::{
    ControlPeerTransport, ControlRpc, ControlRpcFuture, ControlRpcMethod, ControlRpcReply,
    ControlRpcRequest, ControlTransportError,
};
use riffdb_replication::{
    ControlDesignationRequest, ControlPlane, ControlPlaneCells, ControlPlaneConfig, wire,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlInitialMembershipV1,
    ControlMemberV1, ControlMembershipV1, ControlNodeEntropyV1, ControlNodeIdV1,
    ControlReplicationPolicyV1, ControlStorePort,
};
use riffdb_storage_redb::RedbMaintenanceStorage;
use riffdb_storage_redb::boottime::read_boottime_nanos;
use riffdb_types::{DatabaseId, LeadershipEpochV1};

pub(crate) const BASE: u64 = 41;

/// Deliveries kept for assertions; older ones are dropped.
const MAX_DELIVERIES: usize = 65_536;

pub(crate) fn cluster() -> ControlClusterIdV1 {
    ControlClusterIdV1::new([0x5a; 16]).unwrap()
}

pub(crate) fn init() -> ControlClusterInitV1 {
    ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
        cluster_id: cluster(),
        epoch_base: BASE,
        policy: ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
    }
}

pub(crate) fn member(id: ControlNodeIdV1) -> ControlMemberV1 {
    ControlMemberV1 {
        endpoint: format!("https://node-{}.example.com:7443", id.get()),
        tls_identity: format!("node-{}.example.com", id.get()),
        registration_hold: None,
    }
}

/// A caller whose verified certificate is valid for exactly one identity.
pub(crate) struct Identity(pub(crate) String);

impl Identity {
    /// The identity the in-memory network vouches for: node `id`'s record.
    pub(crate) fn of(id: ControlNodeIdV1) -> Self {
        Self(member(id).tls_identity)
    }
}

impl riffdb_replication::rpc::ControlPeerIdentity for Identity {
    fn is_valid_for(&self, tls_identity: &str) -> bool {
        self.0 == tls_identity
    }

    fn subject_name_accepts(&self, tls_identity: &str) -> bool {
        self.0 == tls_identity
    }
}

pub(crate) fn designation() -> ControlDesignationRequest {
    ControlDesignationRequest {
        kind: ControlDesignationKindV1::Continue,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: BASE,
            transaction_sequence: 10,
            history_incarnation: 1,
            history_hash: [3; 32],
        },
        reports_digest: [4; 32],
        accepted_loss: false,
    }
}

/// A designation of a node other than the latest designee: only the latest
/// designee continues (review D2).
pub(crate) fn fork() -> ControlDesignationRequest {
    ControlDesignationRequest {
        kind: ControlDesignationKindV1::Fork,
        ..designation()
    }
}

pub(crate) fn config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        lease_duration: Duration::from_millis(800),
        election_timeout_min: Duration::from_millis(400),
        heartbeat_interval: Duration::from_millis(100),
        max_clock_rate_error_ppm: 50_000,
        snapshot_after_entries: 512,
        entries_kept_after_snapshot: 64,
    }
}

pub(crate) fn node_entropy() -> ControlNodeEntropyV1 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    ControlNodeEntropyV1::from_bytes(NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes())
}

pub(crate) fn membership(
    configs: &[&[ControlNodeIdV1]],
    members: &[ControlNodeIdV1],
) -> ControlMembershipV1 {
    ControlMembershipV1::new(
        configs
            .iter()
            .map(|config| config.iter().copied().collect::<BTreeSet<_>>())
            .collect(),
        members.iter().map(|id| (*id, member(*id))).collect(),
    )
    .unwrap()
}

pub(crate) async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..1_500 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

/// Waits until some node's applied designation names that node and its
/// admission opens, and returns its index. With every driver started, the
/// leader of whichever term designates first designates itself: the seeded
/// node leads at formation, but under load another can win a later term
/// before the first designation, so the first primary is any node.
pub(crate) async fn first_primary(nodes: &[Node]) -> usize {
    let mut found = None;
    eventually("the first primary is designated and admits", || {
        found = nodes.iter().position(|node| {
            node.plane.as_ref().is_some_and(|plane| {
                plane
                    .applied()
                    .designation
                    .is_some_and(|designation| designation.node_id == node.id())
            }) && node.check().is_ok()
        });
        found.is_some()
    })
    .await;
    found.expect("a first primary")
}

pub(crate) fn epoch(value: u64) -> LeadershipEpochV1 {
    LeadershipEpochV1::new(value).unwrap()
}

/// One RPC as the network carried it.
#[derive(Clone, Debug)]
pub(crate) struct Delivery {
    pub(crate) from: ControlNodeIdV1,
    pub(crate) to: ControlNodeIdV1,
    pub(crate) method: ControlRpcMethod,
    pub(crate) request: ControlRpcRequest,
    pub(crate) outcome: Result<ControlRpcReply, ControlTransportError>,
    pub(crate) sent: Instant,
    pub(crate) answered: Instant,
}

#[derive(Default)]
struct Inner {
    planes: Mutex<BTreeMap<ControlNodeIdV1, Arc<ControlPlane>>>,
    /// Directed links that drop every request.
    blocked: Mutex<BTreeSet<(ControlNodeIdV1, ControlNodeIdV1)>>,
    deliveries: Mutex<Vec<Delivery>>,
    /// Called as each request enters the network, before it is carried.
    on_send: Mutex<Option<SendHook>>,
    /// Called as each carried request reaches its target, before it is served.
    on_arrive: Mutex<Option<SendHook>>,
    /// Async gate that can pause specific requests before they reach their target.
    gate: Mutex<Option<GateHook>>,
    /// Directed links that drop appends carrying entries, heartbeats passing.
    entries_blocked: Mutex<BTreeSet<(ControlNodeIdV1, ControlNodeIdV1)>>,
    /// One-way delay of every request and every reply.
    delay: Mutex<Duration>,
}

/// Observes each request as the sender hands it to the network.
pub(crate) type SendHook = Arc<dyn Fn(&ControlRpcRequest) + Send + Sync>;

/// Optional async gate called before a request reaches its target.
pub(crate) type GateHook = Arc<
    dyn Fn(&ControlRpcRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

/// The network all nodes of one test share.
#[derive(Clone, Default)]
pub(crate) struct Net {
    inner: Arc<Inner>,
}

struct Port {
    inner: Arc<Inner>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ControlPeerTransport for Port {
    fn call(
        &self,
        member: &ControlMemberV1,
        others: &[String],
        request: ControlRpcRequest,
        timeout: Duration,
    ) -> ControlRpcFuture {
        let inner = Arc::clone(&self.inner);
        let hook = lock(&inner.on_send).clone();
        if let Some(hook) = hook {
            hook(&request);
        }
        // The callee's leaf names its own identity; the caller accepts it
        // only as the recorded member's and no other recorded member's.
        let served_by = Identity::of(request.header.target).0;
        let verified = served_by == member.tls_identity && !others.contains(&served_by);
        Box::pin(async move {
            if !verified {
                return Err(ControlTransportError::Unreachable);
            }
            let sent = Instant::now();
            let from = request.header.sender;
            let to = request.header.target;
            let (method, bytes) = wire::encode_request(&request)?;
            let delay = *lock(&inner.delay);
            if !delay.is_zero() {
                // Injected link latency, not synchronization.
                tokio::time::sleep(delay).await;
            }
            if lock(&inner.blocked).contains(&(from, to)) {
                return Err(ControlTransportError::Unreachable);
            }
            if matches!(&request.body, ControlRpc::Append(append) if !append.entries.is_empty())
                && lock(&inner.entries_blocked).contains(&(from, to))
            {
                return Err(ControlTransportError::Unreachable);
            }
            let arrive = lock(&inner.on_arrive).clone();
            if let Some(arrive) = arrive {
                arrive(&request);
            }
            let gate = lock(&inner.gate).clone();
            if let Some(gate) = gate {
                gate(&request).await;
            }
            let plane = lock(&inner.planes)
                .get(&to)
                .cloned()
                .ok_or(ControlTransportError::Unreachable)?;
            let served = async {
                match wire::decode_request(method, &bytes) {
                    Ok(decoded) => plane.handle(decoded, &Identity::of(from)).await,
                    Err(refusal) => Err(refusal),
                }
            };
            let reply = tokio::time::timeout(timeout, served)
                .await
                .map_err(|_| ControlTransportError::Timeout)?;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let reply_bytes = wire::encode_reply(method, &reply);
            let outcome = if lock(&inner.blocked).contains(&(to, from)) {
                Err(ControlTransportError::Unreachable)
            } else {
                wire::decode_reply(method, &reply_bytes)
            };
            let mut deliveries = lock(&inner.deliveries);
            if deliveries.len() >= MAX_DELIVERIES {
                deliveries.remove(0);
            }
            deliveries.push(Delivery {
                from,
                to,
                method,
                request,
                outcome,
                sent,
                answered: Instant::now(),
            });
            outcome
        })
    }
}

impl Net {
    pub(crate) fn port(&self) -> Arc<dyn ControlPeerTransport> {
        Arc::new(Port {
            inner: Arc::clone(&self.inner),
        })
    }

    pub(crate) fn attach(&self, plane: Arc<ControlPlane>) {
        lock(&self.inner.planes).insert(plane.node_id(), plane);
    }

    pub(crate) fn detach(&self, id: ControlNodeIdV1) -> Option<Arc<ControlPlane>> {
        lock(&self.inner.planes).remove(&id)
    }

    /// Drops every request in both directions between `a` and `b`.
    pub(crate) fn partition(&self, a: ControlNodeIdV1, b: ControlNodeIdV1) {
        let mut blocked = lock(&self.inner.blocked);
        blocked.insert((a, b));
        blocked.insert((b, a));
    }

    /// Calls `hook` with every request as its sender hands it over.
    pub(crate) fn on_send(&self, hook: SendHook) {
        *lock(&self.inner.on_send) = Some(hook);
    }

    /// Calls `hook` with every carried request as it reaches its target.
    pub(crate) fn on_arrive(&self, hook: SendHook) {
        *lock(&self.inner.on_arrive) = Some(hook);
    }

    pub(crate) fn set_gate(&self, hook: Option<GateHook>) {
        *lock(&self.inner.gate) = hook;
    }

    /// Drops appends carrying entries from `from` to `to`; heartbeats pass.
    pub(crate) fn drop_entries(&self, from: ControlNodeIdV1, to: ControlNodeIdV1) {
        lock(&self.inner.entries_blocked).insert((from, to));
    }

    /// Carries every append again.
    pub(crate) fn pass_entries(&self) {
        lock(&self.inner.entries_blocked).clear();
    }

    /// The plane serving `id`, while attached.
    pub(crate) fn plane(&self, id: ControlNodeIdV1) -> Option<Arc<ControlPlane>> {
        lock(&self.inner.planes).get(&id).cloned()
    }

    /// Delays every request and every reply by `delay` each way.
    pub(crate) fn set_delay(&self, delay: Duration) {
        *lock(&self.inner.delay) = delay;
    }

    pub(crate) fn heal(&self) {
        lock(&self.inner.blocked).clear();
    }

    pub(crate) fn deliveries(&self) -> Vec<Delivery> {
        lock(&self.inner.deliveries).clone()
    }

    pub(crate) fn clear_deliveries(&self) {
        lock(&self.inner.deliveries).clear();
    }
}

/// One node: its maintenance owner, its control store and its plane.
pub(crate) struct Node {
    pub(crate) dir: tempfile::TempDir,
    pub(crate) owner: RedbMaintenanceStorage,
    id: ControlNodeIdV1,
    store: Option<Arc<dyn ControlStorePort>>,
    pub(crate) plane: Option<Arc<ControlPlane>>,
    pub(crate) authority: Arc<AdmissionAuthorityCell>,
    pub(crate) vote: Arc<ControlVoteCell>,
    pub(crate) clock: Arc<TestClock>,
}

/// The production lease clock, `BoottimeLeaseClock` over the real
/// `CLOCK_BOOTTIME`, plus a suspension the test injects into its source: a
/// jump of the boot-time clock with no jump of the monotonic clock tokio and
/// OpenRaft run on, as a real suspension is.
#[derive(Debug)]
pub(crate) struct TestClock {
    production: BoottimeLeaseClock,
    suspended: Arc<AtomicU64>,
    failing: Arc<AtomicBool>,
}

impl Default for TestClock {
    fn default() -> Self {
        let suspended = Arc::new(AtomicU64::new(0));
        let failing = Arc::new(AtomicBool::new(false));
        let (jump, fail) = (Arc::clone(&suspended), Arc::clone(&failing));
        let production = BoottimeLeaseClock::new(Arc::new(move || {
            if fail.load(Ordering::SeqCst) {
                return None;
            }
            read_boottime_nanos()
                .ok()
                .map(|nanos| nanos + jump.load(Ordering::SeqCst))
        }))
        .expect("CLOCK_BOOTTIME reads on Linux");
        Self {
            production,
            suspended,
            failing,
        }
    }
}

impl TestClock {
    /// Adds `duration` of suspension, at once.
    pub(crate) fn suspend(&self, duration: Duration) {
        let nanos = u64::try_from(duration.as_nanos()).unwrap();
        self.suspended.fetch_add(nanos, Ordering::SeqCst);
    }

    /// Makes every boot-time read fail, or succeed again.
    pub(crate) fn fail_reads(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }
}

impl riffdb_commit::ControlLeaseClock for TestClock {
    fn now(&self) -> riffdb_commit::AuthorityInstant {
        self.production.now()
    }

    fn try_now(&self) -> Option<riffdb_commit::AuthorityInstant> {
        self.production.try_now()
    }
}

impl Node {
    pub(crate) fn create() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = PathBuf::from(dir.path()).canonicalize().unwrap();
        let (owner, _) =
            RedbMaintenanceStorage::open(root.join("database.redb"), root.join("backups")).unwrap();
        let store: Arc<dyn ControlStorePort> = Arc::new(
            owner
                .create_control_store(node_entropy(), cluster())
                .unwrap(),
        );
        Self {
            dir,
            owner,
            id: store.identity().node_id,
            store: Some(store),
            plane: None,
            authority: Arc::new(AdmissionAuthorityCell::closed()),
            vote: Arc::new(ControlVoteCell::new()),
            clock: Arc::new(TestClock::default()),
        }
    }

    pub(crate) const fn id(&self) -> ControlNodeIdV1 {
        self.id
    }

    pub(crate) fn store(&self) -> Arc<dyn ControlStorePort> {
        self.store.clone().expect("the store is open")
    }

    /// Wraps the store, for a store that fails or lags on purpose.
    pub(crate) fn wrap_store(
        &mut self,
        wrap: impl FnOnce(Arc<dyn ControlStorePort>) -> Arc<dyn ControlStorePort>,
    ) {
        let store = self.store.take().expect("the store is open");
        self.store = Some(wrap(store));
    }

    pub(crate) fn cells(&self) -> ControlPlaneCells {
        ControlPlaneCells {
            authority: self.authority.clone(),
            vote: self.vote.clone(),
            clock: self.clock.clone(),
        }
    }

    pub(crate) fn check(&self) -> Result<LeadershipEpochV1, AdmissionRefusal> {
        use riffdb_commit::ControlLeaseClock as _;
        self.authority.check(&self.vote, self.clock.now())
    }

    pub(crate) async fn start(&mut self, net: &Net, config: ControlPlaneConfig) {
        // A plane claims its cell's only writer, so each start takes fresh cells.
        self.authority = Arc::new(AdmissionAuthorityCell::closed());
        self.vote = Arc::new(ControlVoteCell::new());
        let plane = Arc::new(
            ControlPlane::start_with_peers(self.store(), config, self.cells(), net.port())
                .await
                .unwrap(),
        );
        // Every test node serves a data generation (ADR-0393 Amendment 1)
        // and reports a frontier, so it may stand for election and take a
        // transfer; a test that needs its own frontier attaches one.
        plane.set_generation_serving(true);
        plane.attach_frontier_source(Arc::new(ServingFrontier));
        net.attach(plane.clone());
        self.plane = Some(plane);
    }

    pub(crate) fn plane(&self) -> &ControlPlane {
        self.plane.as_ref().expect("started")
    }

    /// Stops the plane and closes the store, as a process exit does.
    pub(crate) async fn stop(&mut self, net: &Net) {
        net.detach(self.id());
        if let Some(mut plane) = self.plane.take() {
            // An answered RPC releases its handle on the plane; none is
            // started once the plane is detached.
            for _ in 0..1_500 {
                match Arc::try_unwrap(plane) {
                    Ok(owned) => {
                        owned.shutdown().await;
                        return;
                    }
                    Err(shared) => {
                        plane = shared;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            panic!("an RPC kept the plane");
        }
    }

    /// Closes the store and opens it again after `stop`, as a process restart
    /// does. The store thread releases the old handle when it exits.
    pub(crate) async fn reopen(&mut self) {
        self.store = None;
        for _ in 0..1_500 {
            if let Ok(store) = self.owner.open_control_store() {
                assert_eq!(store.identity().node_id, self.id);
                self.store = Some(Arc::new(store));
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the control store was not released");
    }
}

/// Seeds `nodes[0]` as a one-voter cluster and starts it, adds the rest as
/// learners, starts each with that `member add` output as its initial
/// membership (ADR-0393 decision 5), and walks the joint and final phases
/// until every node is a voter.
pub(crate) async fn form_group(net: &Net, nodes: &mut [Node], config: ControlPlaneConfig) {
    form_group_with(net, nodes, config, init()).await;
}

/// As `form_group`, seeding the cluster with `init`.
pub(crate) async fn form_group_with(
    net: &Net,
    nodes: &mut [Node],
    config: ControlPlaneConfig,
    init: ControlClusterInitV1,
) {
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    ControlPlane::seed_cluster(nodes[0].store().as_ref(), init, member(ids[0])).unwrap();
    nodes[0].start(net, config).await;
    let leader = nodes[0].plane.clone().unwrap();
    eventually("the seeded node leads", || leader.is_leader()).await;
    let first = &ids[..1];
    let added = membership(&[first], &ids);
    propose(&leader, added.clone()).await.expect("learners");
    for node in &mut nodes[1..] {
        join(node, &added);
        node.start(net, config).await;
    }
    for (phase, proposed) in [
        ("joint", membership(&[first, &ids], &ids)),
        ("final", membership(&[&ids], &ids)),
    ] {
        propose(&leader, proposed).await.expect(phase);
    }
    for node in nodes.iter() {
        let plane = node.plane.clone().unwrap();
        let expected = ids.iter().copied().collect::<BTreeSet<_>>();
        eventually("every node sees every voter", || {
            plane
                .membership()
                .is_ok_and(|view| view.voters() == expected && !view.is_joint())
        })
        .await;
        eventually("every node binds against its applied membership", || {
            !plane.is_joining()
                && plane
                    .binding_membership()
                    .is_some_and(|membership| membership.configurations() == [expected.clone()])
        })
        .await;
    }
}

/// The join step: stores `added`, the `member add` output, as `node`'s
/// initial membership.
pub(crate) fn join(node: &Node, added: &ControlMembershipV1) {
    ControlPlane::store_initial_membership(
        node.store().as_ref(),
        ControlInitialMembershipV1 {
            cluster_id: init().cluster_id,
            membership: added.clone(),
        },
        &member(node.id()),
    )
    .unwrap();
}

/// Proposes `proposed`, retrying while an earlier change commits.
pub(crate) async fn propose(
    leader: &ControlPlane,
    proposed: ControlMembershipV1,
) -> Result<(), riffdb_replication::ControlPlaneError> {
    for _ in 0..1_500 {
        match leader.propose_membership(proposed.clone()).await {
            Err(riffdb_replication::ControlPlaneError::MembershipInProgress) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => return other,
        }
    }
    Err(riffdb_replication::ControlPlaneError::MembershipInProgress)
}

/// Designates through `leader`, retrying, within a bound, while a new leader
/// is still inside the window in which OpenRaft refuses its writes until its
/// lease is credited (it answers `NotLeader` though it reports leading).
pub(crate) async fn designate_as_leader(
    leader: &ControlPlane,
    request: ControlDesignationRequest,
) -> Result<LeadershipEpochV1, riffdb_replication::ControlPlaneError> {
    for _ in 0..1_500 {
        match leader.designate(request).await {
            Err(riffdb_replication::ControlPlaneError::NotLeader) if leader.is_leader() => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => return other,
        }
    }
    Err(riffdb_replication::ControlPlaneError::NotLeader)
}

/// The node that leads, if exactly one does.
pub(crate) fn leader_of(nodes: &[Node]) -> Option<usize> {
    let leaders = nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| node.plane.as_ref().is_some_and(|plane| plane.is_leader()))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    (leaders.len() == 1).then(|| leaders[0])
}

/// The frontier of a node whose generation serves, at the history's first
/// position; a test that ranks reports attaches its own.
struct ServingFrontier;

impl riffdb_replication::rpc::ControlFrontierSource for ServingFrontier {
    fn frontier(&self) -> Option<riffdb_replication::rpc::ControlFrontierPosition> {
        Some(riffdb_replication::rpc::ControlFrontierPosition {
            leadership_epoch: 1,
            transaction_sequence: 1,
            history_incarnation: 1,
            history_hash: [1; 32],
            prepared_cutover: None,
            handed_off: false,
        })
    }
}
