//! In-memory harness for the WP-980 OpenRaft probes.
//!
//! Every probe runs on a paused tokio clock over a bounded in-memory network
//! of at most five nodes. The network can drop requests or replies per link
//! and RPC kind, delay replies, and records when each request was sent, so a
//! probe can relate OpenRaft's clock readings to real send times. The log
//! store and state machine count every storage write and record every applied
//! entry. Nothing here is production code: the binding (WP-981 onwards) owns
//! the real control store and transport.

#![allow(dead_code, unreachable_pub, missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures_util::StreamExt;
use openraft::error::{RPCError, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::{
    LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    Config, EntryPayload, Instant as _, LogState, Raft, RaftLogReader, RaftNetworkV2,
    RaftSnapshotBuilder, ServerState, SnapshotPolicy, TokioInstant,
};

/// One probe command. The control plane's real entries are WP-981's closed
/// set; the probes only need distinguishable application payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Probe(pub u64);

impl fmt::Display for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "probe-{}", self.0)
    }
}

openraft::declare_raft_types!(
    /// The probe type configuration: ADR-0387 decision 1's `leader_id_std`
    /// mode, `u64` terms and node ids, and the tokio runtime.
    pub ProbeConfig:
        D = Probe,
        R = (),
        NodeId = u64,
        Node = openraft::EmptyNode,
        Term = u64,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

pub type NodeId = u64;
pub type ProbeRaft = Raft<ProbeConfig, StateMachine>;
pub type ProbeVote = VoteOf<ProbeConfig>;
pub type ProbeLogId = LogIdOf<ProbeConfig>;
pub type ProbeEntry = openraft::type_config::alias::EntryOf<ProbeConfig>;
pub type ProbeMembership = openraft::type_config::alias::MembershipOf<ProbeConfig>;

/// Lease length L in the probes, set as `election_timeout_max` (ADR-0387
/// decision 7).
pub const LEASE: Duration = Duration::from_millis(1_000);
pub const ELECTION_TIMEOUT_MIN: Duration = Duration::from_millis(500);
/// At most L/4 (ADR-0387 decision 7).
pub const HEARTBEAT: Duration = Duration::from_millis(100);

/// The configuration every probe starts from.
pub fn probe_config() -> Config {
    Config {
        cluster_name: "wp-980-probe".to_string(),
        election_timeout_min: ELECTION_TIMEOUT_MIN.as_millis() as u64,
        election_timeout_max: LEASE.as_millis() as u64,
        heartbeat_interval: HEARTBEAT.as_millis() as u64,
        snapshot_policy: SnapshotPolicy::Never,
        ..Config::default()
    }
}

pub fn validated(config: Config) -> Arc<Config> {
    Arc::new(config.validate().expect("probe config is valid"))
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// Counts of every storage write a node performed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteCounts {
    pub save_vote: u64,
    pub append_calls: u64,
    pub appended_entries: u64,
    pub truncate: u64,
    pub purge: u64,
    pub save_committed: u64,
    pub applied_entries: u64,
}

#[derive(Debug, Default)]
struct LogInner {
    vote: Option<ProbeVote>,
    committed: Option<ProbeLogId>,
    purged: Option<ProbeLogId>,
    log: BTreeMap<u64, ProbeEntry>,
}

/// The shared state of one node's log store and state machine.
#[derive(Debug, Default)]
pub struct StoreState {
    log: Mutex<LogInner>,
    sm: Mutex<SmInner>,
    writes: Mutex<WriteCounts>,
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<ProbeLogId>,
    membership: StoredMembershipOf<ProbeConfig>,
    applied: Vec<AppliedEntry>,
}

/// What the state machine applied, in apply order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedEntry {
    pub log_id: ProbeLogId,
    pub kind: EntryKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryKind {
    Blank,
    Normal(u64),
    Membership(Vec<BTreeSet<NodeId>>),
}

pub fn entry_kind(entry: &ProbeEntry) -> EntryKind {
    match &entry.payload {
        EntryPayload::Blank => EntryKind::Blank,
        EntryPayload::Normal(Probe(value)) => EntryKind::Normal(*value),
        EntryPayload::Membership(membership) => {
            EntryKind::Membership(membership.get_joint_config().clone())
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("probe store lock is never poisoned")
}

impl StoreState {
    pub fn writes(&self) -> WriteCounts {
        *lock(&self.writes)
    }

    pub fn applied(&self) -> Vec<AppliedEntry> {
        lock(&self.sm).applied.clone()
    }

    pub fn log_entries(&self) -> Vec<(ProbeLogId, EntryKind)> {
        lock(&self.log)
            .log
            .values()
            .map(|entry| (entry.log_id, entry_kind(entry)))
            .collect()
    }

    pub fn stored_vote(&self) -> Option<ProbeVote> {
        lock(&self.log).vote
    }

    /// Seed a store before its node starts, bypassing `Raft::initialize`.
    pub fn seed(&self, vote: Option<ProbeVote>, entries: Vec<ProbeEntry>) {
        let mut log = lock(&self.log);
        log.vote = vote;
        for entry in entries {
            log.log.insert(entry.log_id.index, entry);
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct LogStore {
    pub state: Arc<StoreState>,
}

impl RaftLogReader<ProbeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<ProbeEntry>, io::Error> {
        let start = match range.start_bound() {
            Bound::Included(start) => Bound::Included(*start),
            Bound::Excluded(start) => Bound::Excluded(*start),
            Bound::Unbounded => Bound::Unbounded,
        };
        let end = match range.end_bound() {
            Bound::Included(end) => Bound::Included(*end),
            Bound::Excluded(end) => Bound::Excluded(*end),
            Bound::Unbounded => Bound::Unbounded,
        };
        Ok(lock(&self.state.log)
            .log
            .range((start, end))
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<ProbeVote>, io::Error> {
        Ok(lock(&self.state.log).vote)
    }
}

impl RaftLogStorage<ProbeConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> Result<LogState<ProbeConfig>, io::Error> {
        let log = lock(&self.state.log);
        let last = log.log.values().next_back().map(|entry| entry.log_id);
        Ok(LogState {
            last_purged_log_id: log.purged,
            last_log_id: last.or(log.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &ProbeVote) -> Result<(), io::Error> {
        lock(&self.state.log).vote = Some(*vote);
        lock(&self.state.writes).save_vote += 1;
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<ProbeLogId>) -> Result<(), io::Error> {
        lock(&self.state.log).committed = committed;
        lock(&self.state.writes).save_committed += 1;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<ProbeLogId>, io::Error> {
        Ok(lock(&self.state.log).committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<ProbeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = ProbeEntry> + Send,
        I::IntoIter: Send,
    {
        let mut count = 0;
        {
            let mut log = lock(&self.state.log);
            for entry in entries {
                log.log.insert(entry.log_id.index, entry);
                count += 1;
            }
        }
        {
            let mut writes = lock(&self.state.writes);
            writes.append_calls += 1;
            writes.appended_entries += count;
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<ProbeLogId>) -> Result<(), io::Error> {
        {
            let mut log = lock(&self.state.log);
            let keep_through = last_log_id.map(|id| id.index);
            log.log
                .retain(|index, _| keep_through.is_some_and(|keep| *index <= keep));
        }
        lock(&self.state.writes).truncate += 1;
        Ok(())
    }

    async fn purge(&mut self, log_id: ProbeLogId) -> Result<(), io::Error> {
        {
            let mut log = lock(&self.state.log);
            log.log.retain(|index, _| *index > log_id.index);
            log.purged = Some(log_id);
        }
        lock(&self.state.writes).purge += 1;
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct StateMachine {
    pub state: Arc<StoreState>,
}

fn unsupported_snapshot() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "the probes never snapshot")
}

impl RaftSnapshotBuilder<ProbeConfig> for StateMachine {
    type SnapshotData = io::Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<ProbeConfig, Self::SnapshotData>, io::Error> {
        Err(unsupported_snapshot())
    }
}

impl RaftStateMachine<ProbeConfig> for StateMachine {
    type SnapshotData = io::Cursor<Vec<u8>>;
    type SnapshotBuilder = StateMachine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<ProbeLogId>, StoredMembershipOf<ProbeConfig>), io::Error> {
        let sm = lock(&self.state.sm);
        Ok((sm.last_applied, sm.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<ProbeConfig>, io::Error>>
            + Unpin
            + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            {
                let mut sm = lock(&self.state.sm);
                sm.last_applied = Some(entry.log_id);
                if let EntryPayload::Membership(membership) = &entry.payload {
                    sm.membership =
                        openraft::StoredMembership::new(Some(entry.log_id), membership.clone());
                }
                sm.applied.push(AppliedEntry {
                    log_id: entry.log_id,
                    kind: entry_kind(&entry),
                });
            }
            lock(&self.state.writes).applied_entries += 1;
            if let Some(responder) = responder {
                responder.send(());
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<ProbeConfig>,
        _snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        Err(unsupported_snapshot())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<ProbeConfig, Self::SnapshotData>>, io::Error> {
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Network
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rpc {
    Append,
    Vote,
    PreVote,
    Transfer,
}

pub const ALL_RPCS: [Rpc; 4] = [Rpc::Append, Rpc::Vote, Rpc::PreVote, Rpc::Transfer];

/// One request the network carried to its target.
#[derive(Clone, Debug)]
pub struct Delivery {
    pub from: NodeId,
    pub to: NodeId,
    pub rpc: Rpc,
    /// When the sender handed the request to the network.
    pub sent_at: tokio::time::Instant,
    /// Number of log entries an append carried; zero for a heartbeat.
    pub entries: usize,
    /// Whether the sender received the reply.
    pub replied: bool,
}

#[derive(Default)]
struct RouterInner {
    nodes: BTreeMap<NodeId, ProbeRaft>,
    drop_requests: BTreeSet<(NodeId, NodeId, Rpc)>,
    drop_replies: BTreeSet<(NodeId, NodeId, Rpc)>,
    reply_delay: BTreeMap<(NodeId, NodeId), Duration>,
    deliveries: Vec<Delivery>,
}

/// The in-memory network shared by every node of one probe.
#[derive(Clone, Default)]
pub struct Router {
    inner: Arc<Mutex<RouterInner>>,
}

/// Bounded probe size (WP-980 standing design test: at most five nodes).
pub const MAX_PROBE_NODES: usize = 5;
/// Bound on recorded deliveries; probes run for seconds of virtual time.
const MAX_DELIVERIES: usize = 200_000;

impl Router {
    fn inner(&self) -> MutexGuard<'_, RouterInner> {
        lock(&self.inner)
    }

    pub fn register(&self, id: NodeId, raft: ProbeRaft) {
        let mut inner = self.inner();
        inner.nodes.insert(id, raft);
        assert!(
            inner.nodes.len() <= MAX_PROBE_NODES,
            "probes stay within five nodes"
        );
    }

    pub fn remove(&self, id: NodeId) {
        self.inner().nodes.remove(&id);
    }

    /// Drop requests of `rpcs` from `from` to `to`.
    pub fn drop_requests(&self, from: NodeId, to: NodeId, rpcs: &[Rpc]) {
        let mut inner = self.inner();
        for rpc in rpcs {
            inner.drop_requests.insert((from, to, *rpc));
        }
    }

    /// Deliver requests of `rpcs` from `from` to `to`, but drop the reply.
    pub fn drop_replies(&self, from: NodeId, to: NodeId, rpcs: &[Rpc]) {
        let mut inner = self.inner();
        for rpc in rpcs {
            inner.drop_replies.insert((from, to, *rpc));
        }
    }

    /// Cut every RPC kind in both directions between `node` and every other.
    pub fn isolate(&self, node: NodeId, peers: &[NodeId]) {
        for peer in peers.iter().copied().filter(|peer| *peer != node) {
            self.drop_requests(node, peer, &ALL_RPCS);
            self.drop_requests(peer, node, &ALL_RPCS);
        }
    }

    pub fn heal(&self) {
        let mut inner = self.inner();
        inner.drop_requests.clear();
        inner.drop_replies.clear();
        inner.reply_delay.clear();
    }

    /// Delay replies sent by `responder` to `requester`.
    pub fn delay_replies(&self, responder: NodeId, requester: NodeId, delay: Duration) {
        self.inner()
            .reply_delay
            .insert((responder, requester), delay);
    }

    pub fn deliveries(&self) -> Vec<Delivery> {
        self.inner().deliveries.clone()
    }

    pub fn delivery_count(&self) -> usize {
        self.inner().deliveries.len()
    }

    fn admit(
        &self,
        from: NodeId,
        to: NodeId,
        rpc: Rpc,
        entries: usize,
    ) -> Option<(ProbeRaft, usize)> {
        let mut inner = self.inner();
        if inner.drop_requests.contains(&(from, to, rpc)) {
            return None;
        }
        let raft = inner.nodes.get(&to)?.clone();
        assert!(
            inner.deliveries.len() < MAX_DELIVERIES,
            "probe delivery log stays bounded"
        );
        inner.deliveries.push(Delivery {
            from,
            to,
            rpc,
            sent_at: tokio::time::Instant::now(),
            entries,
            replied: false,
        });
        Some((raft, inner.deliveries.len() - 1))
    }

    async fn reply(&self, from: NodeId, to: NodeId, rpc: Rpc, delivery: usize) -> bool {
        let delay = self.inner().reply_delay.get(&(to, from)).copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let mut inner = self.inner();
        if inner.drop_replies.contains(&(from, to, rpc)) {
            return false;
        }
        inner.deliveries[delivery].replied = true;
        true
    }
}

fn unreachable<E: std::error::Error>(why: &str) -> RPCError<ProbeConfig, E> {
    RPCError::Unreachable(Unreachable::from_string(why))
}

pub struct NetworkFactory {
    from: NodeId,
    router: Router,
}

pub struct Network {
    from: NodeId,
    to: NodeId,
    router: Router,
}

impl RaftNetworkFactory<ProbeConfig> for NetworkFactory {
    type Network = Network;

    async fn new_client(&mut self, target: NodeId, _node: &openraft::EmptyNode) -> Self::Network {
        Network {
            from: self.from,
            to: target,
            router: self.router.clone(),
        }
    }
}

impl RaftNetworkV2<ProbeConfig> for Network {
    type SnapshotData = io::Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ProbeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<ProbeConfig>, RPCError<ProbeConfig>> {
        let entries = rpc.entries.len();
        let Some((raft, delivery)) = self.router.admit(self.from, self.to, Rpc::Append, entries)
        else {
            return Err(unreachable("append dropped"));
        };
        let result = raft
            .append_entries(rpc)
            .await
            .map_err(|_| unreachable("append failed"))?;
        if self
            .router
            .reply(self.from, self.to, Rpc::Append, delivery)
            .await
        {
            Ok(result)
        } else {
            Err(unreachable("append reply dropped"))
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<ProbeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ProbeConfig>, RPCError<ProbeConfig>> {
        let Some((raft, delivery)) = self.router.admit(self.from, self.to, Rpc::Vote, 0) else {
            return Err(unreachable("vote dropped"));
        };
        let result = raft
            .vote(rpc)
            .await
            .map_err(|_| unreachable("vote failed"))?;
        if self
            .router
            .reply(self.from, self.to, Rpc::Vote, delivery)
            .await
        {
            Ok(result)
        } else {
            Err(unreachable("vote reply dropped"))
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<ProbeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ProbeConfig>, RPCError<ProbeConfig>> {
        let Some((raft, delivery)) = self.router.admit(self.from, self.to, Rpc::PreVote, 0) else {
            return Err(unreachable("pre-vote dropped"));
        };
        let result = raft
            .pre_vote(rpc)
            .await
            .map_err(|_| unreachable("pre-vote failed"))?;
        if self
            .router
            .reply(self.from, self.to, Rpc::PreVote, delivery)
            .await
        {
            Ok(result)
        } else {
            Err(unreachable("pre-vote reply dropped"))
        }
    }

    async fn full_snapshot(
        &mut self,
        _vote: ProbeVote,
        _snapshot: SnapshotOf<ProbeConfig, Self::SnapshotData>,
        _cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<ProbeConfig>, StreamingError<ProbeConfig>> {
        Err(StreamingError::Unreachable(Unreachable::from_string(
            "the probes never snapshot",
        )))
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<ProbeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<ProbeConfig>, RPCError<ProbeConfig>> {
        let Some((raft, delivery)) = self.router.admit(self.from, self.to, Rpc::Transfer, 0) else {
            return Err(unreachable("transfer dropped"));
        };
        let result = raft
            .handle_transfer_leader(req)
            .await
            .map_err(|_| unreachable("transfer failed"))?;
        if self
            .router
            .reply(self.from, self.to, Rpc::Transfer, delivery)
            .await
        {
            Ok(result)
        } else {
            Err(unreachable("transfer reply dropped"))
        }
    }
}

// ---------------------------------------------------------------------------
// Cluster
// ---------------------------------------------------------------------------

pub struct Node {
    pub raft: ProbeRaft,
    pub store: Arc<StoreState>,
}

/// A probe cluster on the paused clock.
pub struct Cluster {
    pub router: Router,
    pub nodes: BTreeMap<NodeId, Node>,
}

impl Cluster {
    pub fn new() -> Self {
        Self {
            router: Router::default(),
            nodes: BTreeMap::new(),
        }
    }

    /// Start a node over a fresh store.
    pub async fn start(&mut self, id: NodeId, config: Config) -> ProbeRaft {
        self.start_with_store(id, config, Arc::new(StoreState::default()))
            .await
    }

    /// Start a node over `store`, which may have been seeded.
    pub async fn start_with_store(
        &mut self,
        id: NodeId,
        config: Config,
        store: Arc<StoreState>,
    ) -> ProbeRaft {
        let network = NetworkFactory {
            from: id,
            router: self.router.clone(),
        };
        let log = LogStore {
            state: store.clone(),
        };
        let sm = StateMachine {
            state: store.clone(),
        };
        let raft = Raft::new(id, validated(config), network, log, sm)
            .await
            .expect("probe node starts");
        self.router.register(id, raft.clone());
        self.nodes.insert(
            id,
            Node {
                raft: raft.clone(),
                store,
            },
        );
        raft
    }

    pub fn raft(&self, id: NodeId) -> &ProbeRaft {
        &self.nodes[&id].raft
    }

    pub fn store(&self, id: NodeId) -> &Arc<StoreState> {
        &self.nodes[&id].store
    }

    /// Start `voters` with `config`, initialise them from the first, and
    /// wait until it leads with every voter following.
    pub async fn voters(voters: &[NodeId], config: Config) -> Self {
        let mut cluster = Self::new();
        for id in voters {
            cluster.start(*id, config.clone()).await;
        }
        let first = voters[0];
        let members: BTreeSet<NodeId> = voters.iter().copied().collect();
        cluster
            .raft(first)
            .initialize(members)
            .await
            .expect("initialise the probe cluster");
        cluster.wait_leader(first).await;
        cluster
    }

    pub async fn wait_leader(&self, leader: NodeId) {
        for id in self.nodes.keys() {
            self.raft(*id)
                .wait(Some(Duration::from_secs(30)))
                .current_leader(leader, "every node follows the leader")
                .await
                .expect("leader elected");
        }
        let committed = metrics(self.raft(leader)).last_log_index;
        for id in self.nodes.keys() {
            self.raft(*id)
                .wait(Some(Duration::from_secs(30)))
                .applied_index_at_least(committed, "every node applied the leader's log")
                .await
                .expect("log applied");
        }
    }

    pub fn term(&self, id: NodeId) -> u64 {
        metrics(self.raft(id)).current_term
    }

    pub fn state(&self, id: NodeId) -> ServerState {
        metrics(self.raft(id)).state
    }

    pub async fn shutdown(self) {
        for node in self.nodes.into_values() {
            node.raft.shutdown().await.expect("probe node shuts down");
        }
    }
}

/// A copy of the node's current metrics.
pub fn metrics(raft: &ProbeRaft) -> openraft::RaftMetrics<ProbeConfig> {
    use openraft::type_config::async_runtime::WatchReceiver as _;
    raft.metrics().borrow_watched().clone()
}

/// Convert an OpenRaft instant into the tokio instant it was read from.
pub fn to_tokio(instant: TokioInstant) -> tokio::time::Instant {
    let now_tokio = tokio::time::Instant::now();
    let now_raft = TokioInstant::now();
    if instant <= now_raft {
        now_tokio - (now_raft - instant)
    } else {
        now_tokio + (instant - now_raft)
    }
}

/// Advance the paused clock to exactly `deadline`.
pub async fn run_until(deadline: tokio::time::Instant) {
    let now = tokio::time::Instant::now();
    assert!(
        deadline >= now,
        "deadline {deadline:?} is not in the past (now {now:?})"
    );
    tokio::time::sleep_until(deadline).await;
    assert_eq!(
        tokio::time::Instant::now(),
        deadline,
        "the paused clock lands on the deadline"
    );
}

/// A vote request from `candidate` at `term`, claiming `last_log_id`.
pub fn vote_request(
    term: u64,
    candidate: NodeId,
    last_log_id: Option<ProbeLogId>,
) -> VoteRequest<ProbeConfig> {
    VoteRequest::new(openraft::Vote::new(term, candidate), last_log_id)
}
