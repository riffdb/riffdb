//! The OpenRaft binding. This module tree is the only place in the workspace
//! that names an OpenRaft path, and it declares no unrestricted `pub` item
//! (ADR-0387 decision 2; `scripts/check-consensus-confinement`).

mod authority;
#[cfg(feature = "test-fixtures")]
pub(crate) use authority::renewal_hold;
#[cfg(feature = "test-fixtures")]
pub(crate) use state_machine::apply_hold;
mod driver;
mod inbound;
mod log_store;
mod network;
mod seam_rt;
mod shared;
mod state_machine;
mod types;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use openraft::type_config::async_runtime::WatchReceiver as _;
use openraft::{Config, Precondition, Raft, ServerState, SnapshotPolicy};
use riffdb_commit::seam_ports::{self, SeamInstant, SeamJoinHandle};
use riffdb_commit::{AdmissionAuthorityCell, ControlLeaseClock, ControlVoteCell};
use riffdb_storage_api::control_store::{
    ControlApplyOutcomeV1, ControlClusterIdV1, ControlClusterInitV1, ControlDesignatePrimaryV1,
    ControlEntryPayloadV1, ControlInitialMembershipV1, ControlLogEntryV1, ControlLogIdV1,
    ControlMemberV1, ControlMembershipV1, ControlNodeIdV1, ControlPeerHighWaterV1,
    ControlRollbackQuarantineV1, ControlStateMachineV1, ControlStoreGenesisV1,
    ControlStoreIdentityV1, ControlStorePort, ControlVoteV1,
};
use riffdb_types::LeadershipEpochV1;
use tokio::sync::Semaphore;

use crate::control_plane::{
    ControlDesignationAttempt, ControlDesignationRequest, ControlMembershipView,
    ControlPlaneConfig, ControlPlaneError,
};
use crate::rpc::{
    ControlFrontierReport, ControlFrontierSource, ControlPeerIdentity, ControlPeerTransport,
    ControlRollbackCheckReply, ControlRollbackCheckRequest, ControlRpc, ControlRpcHeader,
    ControlRpcRefusal, ControlRpcReply, ControlRpcRequest, ControlTransportError,
    MAX_CONTROL_APPEND_ENTRIES,
};
use authority::WriterSlot;
use log_store::LogStore;
use network::PeerNetwork;
use shared::Shared;
use state_machine::StateMachine;
use types::{ControlCommand, ControlConfig, membership_from_record, membership_to_record};
use worker::StoreWorker;

type FrontierSlot = Arc<RwLock<Option<Arc<dyn ControlFrontierSource>>>>;

pub(crate) type ControlRaft = Raft<ControlConfig, StateMachine>;

/// A running binding. However it ends, by `shutdown` or by drop (an error
/// path, an unwind, a cancelled owner), it first takes the authority cell's
/// writer, closing admission, and then stops the library.
pub(crate) struct Binding {
    raft: ControlRaft,
    shared: Arc<Shared>,
    me: ControlNodeIdV1,
    cluster_id: ControlClusterIdV1,
    transport: Arc<dyn ControlPeerTransport>,
    frontier: FrontierSlot,
    inbound: Arc<Semaphore>,
    pub(crate) lease_duration: Duration,
    election_timeout_min: Duration,
    /// Whether the store held any control state at start: a log entry or
    /// an applied membership. Only a store without either is empty.
    recorded: bool,
    writer: WriterSlot,
    authority: Option<SeamJoinHandle<()>>,
    /// The designation driver's latest (term, outcome).
    attempts: tokio::sync::watch::Sender<Option<(u64, ControlDesignationAttempt)>>,
    /// Whether a data generation serves on this node (ADR-0393 Amendment 1
    /// decision 5), and since when none has.
    serving: Mutex<Serving>,
    /// Active in-flight designation/promotion executions on this leader.
    /// While nonzero, `hand_over_unserved` must not transfer leadership away
    /// because promotion itself takes the follower generation offline before
    /// installing the new primary generation.
    promoting: AtomicUsize,
    /// Active in-flight deliberate offline maintenance replacements (offline
    /// contract migration, offline restore, etc.) on this leader. While
    /// nonzero, `hand_over_unserved` must not preempt the replacement with a
    /// voluntary leadership transfer; once the replacement completes (rebind
    /// sets `serving = true`) or fails/quarantines (guard drops with
    /// `serving = false`), ADR-0393 Amendment 1 decision 6(d) resumes.
    offline_maintenance: Arc<AtomicUsize>,
    /// The voters that answered a frontier report in the latest term this
    /// node collected them in (Amendment 1 decision 6(b)).
    reporters: Mutex<(u64, BTreeSet<ControlNodeIdV1>)>,
    stopped: bool,
}

/// RAII guard tracking an in-flight promotion/designation cutover on this
/// leader so `hand_over_unserved` does not preempt it while offline.
pub(super) struct PromotingGuard<'a>(&'a AtomicUsize);

impl Drop for PromotingGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Owned RAII guard tracking an in-flight deliberate offline maintenance
/// generation replacement on this leader so `hand_over_unserved` does not
/// transfer leadership away mid-migration or mid-restore.
#[derive(Debug)]
#[must_use]
pub struct OfflineMaintenanceGuard(Arc<AtomicUsize>);

impl Drop for OfflineMaintenanceGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// A node's serving generation, as its plane observes it.
#[derive(Clone, Copy)]
struct Serving {
    serving: bool,
    /// When the last serving generation stopped; `None` while one serves or
    /// before any did.
    stopped_at: Option<SeamInstant>,
}

/// Whether every member is reached over TLS: its endpoint is `https://`
/// with a non-empty authority. No other scheme ever carries a credential.
fn members_use_tls(membership: &ControlMembershipV1) -> bool {
    membership.members().values().all(|member| {
        member
            .endpoint
            .strip_prefix("https://")
            .is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'))
    })
}

fn raft_config(config: &ControlPlaneConfig) -> Result<Arc<Config>, ControlPlaneError> {
    let millis = |duration: Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    Config {
        cluster_name: "riffdb-control".to_owned(),
        election_timeout_min: millis(config.election_timeout_min),
        // Decision 7: L is OpenRaft's election_timeout_max.
        election_timeout_max: millis(config.lease_duration),
        heartbeat_interval: millis(config.heartbeat_interval),
        enable_pre_vote: Some(true),
        // ADR-0393 Amendment 1 decision 6(a): a member stands for election
        // only while a data generation serves; the plane starts with
        // automatic elections off, and binding a serving generation turns
        // them on. A restarted former leader starts as a follower and leads
        // again only at a higher term, so no log id is reused.
        enable_elect: false,
        enable_leader_restore: Some(false),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(config.snapshot_after_entries),
        max_in_snapshot_log_to_keep: config.entries_kept_after_snapshot,
        // Every append batch fits one bounded control RPC.
        max_payload_entries: MAX_CONTROL_APPEND_ENTRIES as u64,
        ..Config::default()
    }
    .validate()
    .map(Arc::new)
    .map_err(|_| ControlPlaneError::InvalidConfig)
}

fn storage(error: riffdb_storage_api::StorageError) -> ControlPlaneError {
    ControlPlaneError::Store(error.kind())
}

impl Binding {
    /// Publishes the vote `store` persisted into `cell`, mapped through the
    /// applied epoch base, before the plane runs (decision 6a, CPC-006): a
    /// restarted member's received frames are fenced by its persisted vote
    /// from the moment its store opens, not from when the plane starts. No
    /// vote, or no applied `ClusterInit`, publishes nothing, as a running
    /// plane does before it learns the base.
    pub(crate) fn publish_persisted_vote(
        store: &dyn ControlStorePort,
        cell: &ControlVoteCell,
    ) -> Result<(), ControlPlaneError> {
        let Some(vote) = store.read_vote().map_err(storage)? else {
            return Ok(());
        };
        let Some(init) = store.read_state_machine().map_err(storage)?.cluster_init else {
            return Ok(());
        };
        if let Some(epoch) = shared::vote_epoch(init.epoch_base, vote.term) {
            cell.publish(epoch);
        }
        Ok(())
    }

    /// Seeds an empty store as a one-voter cluster (decision 4, amendment 1:
    /// `ClusterInit` seeds the store; the library's `initialize` cannot carry
    /// the epoch base). The first leader is elected at term 1, so the first
    /// designation's epoch is the base plus one.
    pub(crate) fn seed(
        store: &dyn ControlStorePort,
        init: ControlClusterInitV1,
        member: ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        if store.read_vote().map_err(storage)?.is_some()
            || store.log_state().map_err(storage)?.last.is_some()
            || store.read_state_machine().map_err(storage)? != ControlStateMachineV1::default()
        {
            return Err(ControlPlaneError::AlreadyInitialised);
        }
        let ControlStoreGenesisV1::Seed {
            entries,
            committed,
            vote,
        } = Self::seed_genesis(store.identity(), init, member)?
        else {
            return Err(ControlPlaneError::InvalidConfig);
        };
        store.append(&entries).map_err(storage)?;
        store.save_committed(Some(committed)).map_err(storage)?;
        store.save_vote(&vote).map_err(storage)
    }

    /// The seed a one-voter cluster of `identity`'s node is created with:
    /// its membership and `ClusterInit` entries, committed, and its vote
    /// (`cluster init` commits its own single-voter entries, ADR-0393
    /// decision 5), for the store's first transaction (ADR-0414 decision 5).
    pub(crate) fn seed_genesis(
        identity: ControlStoreIdentityV1,
        init: ControlClusterInitV1,
        member: ControlMemberV1,
    ) -> Result<ControlStoreGenesisV1, ControlPlaneError> {
        if init.cluster_id != identity.cluster_id {
            return Err(ControlPlaneError::ForeignCluster);
        }
        let me = identity.node_id;
        let membership =
            ControlMembershipV1::new(vec![BTreeSet::from([me])], BTreeMap::from([(me, member)]))
                .map_err(|_| ControlPlaneError::InvalidConfig)?;
        if !members_use_tls(&membership) {
            return Err(ControlPlaneError::InvalidMembership);
        }
        let committed = ControlLogIdV1 { term: 0, index: 1 };
        Ok(ControlStoreGenesisV1::Seed {
            entries: vec![
                ControlLogEntryV1 {
                    log_id: ControlLogIdV1 { term: 0, index: 0 },
                    payload: ControlEntryPayloadV1::Membership(membership),
                },
                ControlLogEntryV1 {
                    log_id: committed,
                    payload: ControlEntryPayloadV1::ClusterInit(init),
                },
            ],
            committed,
            vote: ControlVoteV1 {
                term: 0,
                node_id: me,
                committed: true,
            },
        })
    }

    /// The initial membership a joiner of `identity` is created with, from
    /// its join file (ADR-0414 decision 4(c)), checked as the join step
    /// checks it against `own_record`, the node's configuration.
    pub(crate) fn initial_genesis(
        identity: ControlStoreIdentityV1,
        initial: ControlInitialMembershipV1,
        own_record: &ControlMemberV1,
    ) -> Result<ControlStoreGenesisV1, ControlPlaneError> {
        Self::check_initial(identity, &initial, own_record)?;
        Ok(ControlStoreGenesisV1::Initial(initial))
    }

    fn check_initial(
        identity: ControlStoreIdentityV1,
        initial: &ControlInitialMembershipV1,
        own_record: &ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        if initial.cluster_id != identity.cluster_id {
            return Err(ControlPlaneError::ForeignCluster);
        }
        // The registration hold is the cluster's, assigned by `member add`
        // (ADR-0410 decision 4): compared only when the configuration names
        // one.
        let recorded = initial.membership.members().get(&identity.node_id);
        if !recorded.is_some_and(|recorded| {
            recorded.endpoint == own_record.endpoint
                && recorded.tls_identity == own_record.tls_identity
                && own_record
                    .registration_hold
                    .is_none_or(|hold| recorded.registration_hold == Some(hold))
        }) || initial.membership.configurations().is_empty()
            || !members_use_tls(&initial.membership)
            || membership_from_record(&initial.membership).is_err()
        {
            return Err(ControlPlaneError::InvalidMembership);
        }
        Ok(())
    }

    /// Stores the initial membership a joining node is started with
    /// (ADR-0393 decision 5, ADR-0387 annex 4.5's join step), only when its
    /// cluster id is this store's and it records this node at the endpoint
    /// and TLS identity of `own_record`, the node's configuration. Replaces a stored one; once
    /// the node has applied a membership that records it, stores nothing.
    pub(crate) fn store_initial_membership(
        store: &dyn ControlStorePort,
        initial: ControlInitialMembershipV1,
        own_record: &ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        Self::check_initial(store.identity(), &initial, own_record)?;
        store
            .save_initial_membership(&initial)
            .map(|_| ())
            .map_err(storage)
    }

    pub(crate) async fn start(
        store: Arc<dyn ControlStorePort>,
        config: &ControlPlaneConfig,
        authority_cell: Arc<AdmissionAuthorityCell>,
        vote_cell: Arc<ControlVoteCell>,
        clock: Arc<dyn ControlLeaseClock>,
        transport: Arc<dyn ControlPeerTransport>,
    ) -> Result<Self, ControlPlaneError> {
        config.validate()?;
        let raft_config = raft_config(config)?;
        let identity = store.identity();
        let me = identity.node_id;
        let state = store.read_state_machine().map_err(storage)?;
        let recorded =
            store.log_state().map_err(storage)?.last.is_some() || state.membership_log_id.is_some();
        let initial = store
            .read_initial_membership()
            .map_err(storage)?
            .map(|initial| initial.membership);
        let vote_term = store
            .read_vote()
            .map_err(storage)?
            .map_or(0, |vote| vote.term);
        let rollback_counter = Arc::new(std::sync::atomic::AtomicU64::new(
            store.read_rollback_counter().map_err(storage)?,
        ));
        let peer_high_water = store.read_peer_high_water().map_err(storage)?;
        // One writer per cell, for its whole life.
        let writer = authority_cell
            .try_claim_writer()
            .ok_or(ControlPlaneError::AuthorityClaimed)?;
        writer.close();
        let writer: WriterSlot = Arc::new(Mutex::new(Some(writer)));
        let worker = StoreWorker::spawn(store, Arc::clone(&rollback_counter))
            .map_err(|_| ControlPlaneError::Stopped)?;
        let shared = Arc::new(Shared::new(
            worker,
            vote_cell,
            state,
            vote_term,
            me,
            identity.cluster_id,
            rollback_counter,
            peer_high_water,
            initial,
            writer.clone(),
        ));
        let raft = Raft::new(
            me,
            raft_config,
            PeerNetwork {
                me,
                cluster_id: identity.cluster_id,
                transport: Arc::clone(&transport),
                shared: shared.clone(),
            },
            LogStore {
                shared: shared.clone(),
            },
            StateMachine {
                shared: shared.clone(),
            },
        )
        .await
        .map_err(|_| ControlPlaneError::Stopped)?;
        let authority = seam_ports::spawn(authority::run(
            raft.clone(),
            shared.clone(),
            me,
            writer.clone(),
            clock,
            authority::LeaseTiming {
                window: authority::lease_window(
                    config.lease_duration,
                    config.max_clock_rate_error_ppm,
                ),
                lease: config.lease_duration,
                refresh: config.heartbeat_interval,
            },
        ));
        Ok(Self {
            raft,
            shared,
            me,
            cluster_id: identity.cluster_id,
            transport,
            frontier: Arc::new(RwLock::new(None)),
            inbound: inbound::inbound_capacity(),
            lease_duration: config.lease_duration,
            election_timeout_min: config.election_timeout_min,
            recorded,
            writer,
            authority: Some(authority),
            attempts: tokio::sync::watch::Sender::new(None),
            serving: Mutex::new(Serving {
                serving: false,
                stopped_at: Some(seam_ports::now()),
            }),
            promoting: AtomicUsize::new(0),
            offline_maintenance: Arc::new(AtomicUsize::new(0)),
            reporters: Mutex::new((0, BTreeSet::new())),
            stopped: false,
        })
    }

    /// Records whether a data generation serves on this node (ADR-0393
    /// Amendment 1 decisions 5 and 6(a)): automatic elections follow it, so
    /// a member without one never starts a term.
    pub(crate) fn set_serving(&self, serving: bool) {
        let mut state = self.serving.lock().unwrap_or_else(PoisonError::into_inner);
        if state.serving != serving {
            state.serving = serving;
            state.stopped_at = (!serving).then(seam_ports::now);
        }
        self.raft
            .runtime_config()
            .elect(serving && !election_hold::held());
    }

    /// Holds or releases this node's automatic elections (test-only).
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn hold_elections(&self, held: bool) {
        election_hold::set(held);
        self.raft.runtime_config().elect(self.serving() && !held);
    }

    /// Whether a data generation serves on this node.
    pub(crate) fn serving(&self) -> bool {
        self.serving
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .serving
    }

    /// How long no data generation has served, `None` while one does.
    fn unserved_for(&self) -> Option<Duration> {
        let state = *self.serving.lock().unwrap_or_else(PoisonError::into_inner);
        (!state.serving).then(|| state.stopped_at.map_or(Duration::MAX, |at| at.elapsed()))
    }

    /// Marks an in-flight promotion/designation execution on this leader until
    /// the returned guard drops (including on cancellation or unwind).
    pub(super) fn begin_promotion(&self) -> PromotingGuard<'_> {
        self.promoting.fetch_add(1, Ordering::AcqRel);
        PromotingGuard(&self.promoting)
    }

    /// Whether this leader is currently executing a designation/promotion
    /// cutover whose offline phase must not be preempted by `hand_over_unserved`.
    pub(super) fn is_promoting(&self) -> bool {
        self.promoting.load(Ordering::Acquire) > 0
    }

    /// Marks an in-flight deliberate offline maintenance generation
    /// replacement on this node until the returned guard drops (including on
    /// error, cancellation, or unwind).
    pub(crate) fn begin_offline_maintenance(&self) -> OfflineMaintenanceGuard {
        self.offline_maintenance.fetch_add(1, Ordering::AcqRel);
        OfflineMaintenanceGuard(Arc::clone(&self.offline_maintenance))
    }

    /// Whether this node is currently executing a deliberate offline
    /// maintenance generation replacement whose offline interval must not be
    /// preempted by `hand_over_unserved`.
    pub(super) fn is_offline_maintenance(&self) -> bool {
        self.offline_maintenance.load(Ordering::Acquire) > 0
    }

    /// Whether `voter` answered a frontier report in `term`.
    fn reported_in(&self, term: u64, voter: ControlNodeIdV1) -> bool {
        let reporters = self
            .reporters
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        reporters.0 == term && reporters.1.contains(&voter)
    }

    /// The voters other than this node that answered a frontier report in
    /// `term`.
    fn reporters_in(&self, term: u64) -> BTreeSet<ControlNodeIdV1> {
        let reporters = self
            .reporters
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if reporters.0 == term {
            reporters.1.clone()
        } else {
            BTreeSet::new()
        }
    }

    /// Closes admission for good and stops the authority task.
    fn revoke(&self) {
        authority::revoke(&self.writer);
        if let Some(task) = &self.authority {
            task.abort();
        }
    }

    pub(crate) const fn node_id(&self) -> ControlNodeIdV1 {
        self.me
    }

    pub(crate) fn applied(&self) -> ControlStateMachineV1 {
        self.shared.state()
    }

    pub(crate) fn membership(&self) -> Result<ControlMembershipView, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = membership_to_record(metrics.membership_config.membership())
            .map_err(|_| ControlPlaneError::Stopped)?;
        Ok(ControlMembershipView::new(
            membership,
            metrics.current_leader,
        ))
    }

    /// Whether this node's view of the designee is current (ADR-0414
    /// Amendment 4 decision 2): it knows the current leader in its vote's
    /// term t, as the authority task publishes it, and its applied latest
    /// designation was made in t. Atomic loads and one clock read.
    pub(crate) fn designation_view_current(&self) -> bool {
        self.shared
            .knows_leader_in_vote_term()
            .is_some_and(|term| self.shared.designation_made_in(term))
    }

    pub(crate) fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        metrics.state == ServerState::Leader && metrics.current_leader == Some(self.me)
    }

    /// Whether this node leads the term that `epoch` maps to and its newest
    /// durable vote is in that term, so no later term has reached it.
    pub(crate) fn leads_at(&self, epoch: LeadershipEpochV1) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let base = self.shared.epoch_base();
        metrics.state == ServerState::Leader
            && metrics.current_leader == Some(self.me)
            && base.and_then(|base| shared::vote_epoch(base, metrics.current_term)) == Some(epoch)
            && self.shared.durable_vote_epoch() == Some(epoch)
    }

    /// Proposes this node's designation at the epoch base plus the current
    /// term. Apply refuses it unless the entry's own log id has that term and
    /// the term holds no designation yet.
    pub(crate) async fn designate(
        &self,
        request: ControlDesignationRequest,
    ) -> Result<LeadershipEpochV1, ControlPlaneError> {
        let term = self.raft.metrics().borrow_watched().current_term;
        self.designate_at(term, request).await
    }

    /// Proposes this node's designation at the epoch of `term`, the term its
    /// reports were sealed for. Appended in any other term, apply refuses it
    /// as an epoch mismatch, so a designation never outlives its reports'
    /// term (review D4).
    pub(crate) async fn designate_at(
        &self,
        term: u64,
        request: ControlDesignationRequest,
    ) -> Result<LeadershipEpochV1, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader
            || metrics.current_leader != Some(self.me)
            || metrics.current_term != term
        {
            return Err(ControlPlaneError::NotLeader);
        }
        let state = self.shared.state();
        let policy = state.policy.ok_or(ControlPlaneError::NotInitialised)?;
        let epoch = state
            .designation_epoch(ControlLogIdV1 { term, index: 0 })
            .ok_or(ControlPlaneError::NotInitialised)?;
        let designation = ControlDesignatePrimaryV1 {
            node_id: self.me,
            epoch,
            kind: request.kind,
            anchor: request.anchor,
            policy,
            reports_digest: request.reports_digest,
            accepted_loss: request.accepted_loss,
        };
        let response = self
            .raft
            .client_write(ControlCommand::DesignatePrimary(designation))
            .await
            .map_err(|_| ControlPlaneError::NotLeader)?;
        match response.data {
            ControlApplyOutcomeV1::Applied => Ok(epoch),
            ControlApplyOutcomeV1::Refused(refusal) => Err(ControlPlaneError::Refused(refusal)),
        }
    }

    pub(crate) fn binding_membership(&self) -> Option<ControlMembershipV1> {
        self.shared
            .binding_membership()
            .map(|binding| binding.membership().clone())
    }

    pub(crate) fn is_joining(&self) -> bool {
        matches!(
            self.shared.binding_membership(),
            Some(shared::BindingMembership::Joining(_))
        )
    }

    /// Attaches the source of this node's durable received frontier.
    pub(crate) fn attach_frontier(&self, source: Arc<dyn ControlFrontierSource>) {
        *self
            .frontier
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(source);
    }

    fn frontier_source(&self) -> Option<Arc<dyn ControlFrontierSource>> {
        self.frontier
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn leader_metrics(&self) -> Result<openraft::RaftMetrics<ControlConfig>, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.running_state.is_err() {
            return Err(ControlPlaneError::Stopped);
        }
        if metrics.state != ServerState::Leader || metrics.current_leader != Some(self.me) {
            return Err(ControlPlaneError::NotLeader);
        }
        Ok(metrics)
    }

    /// Appends `proposed` as the next membership (decision 8): only on the
    /// leader, only after the last membership entry it knows of, and naming as
    /// a voter only a node the effective membership already records, so every
    /// new voter joined as a learner first. The binding never uses the
    /// library's single-step change; the caller walks learner, joint and
    /// final phases itself.
    pub(crate) async fn propose_membership(
        &self,
        proposed: ControlMembershipV1,
    ) -> Result<(), ControlPlaneError> {
        let metrics = self.leader_metrics()?;
        let effective = metrics.membership_config.membership();
        let learner_first = proposed
            .configurations()
            .iter()
            .flatten()
            .all(|voter| effective.get_node(voter).is_some());
        if !learner_first || !members_use_tls(&proposed) {
            return Err(ControlPlaneError::InvalidMembership);
        }
        let membership =
            membership_from_record(&proposed).map_err(|_| ControlPlaneError::InvalidMembership)?;
        let precondition = Precondition::LastMembershipLogId {
            last_membership_log_id: *metrics.membership_config.log_id(),
        };
        let response = self
            .raft
            .append_membership(
                membership,
                openraft::entry::RaftPayload::blank(),
                [precondition],
            )
            .await
            .map_err(|error| {
                use openraft::error::{ChangeMembershipError, ClientWriteError, RaftError};
                match error {
                    RaftError::Fatal(_) => ControlPlaneError::Stopped,
                    RaftError::APIError(
                        ClientWriteError::ForwardToLeader(_)
                        | ClientWriteError::LogEntryDiscarded(_),
                    ) => ControlPlaneError::NotLeader,
                    RaftError::APIError(ClientWriteError::ChangeMembershipError(
                        ChangeMembershipError::InProgress(_)
                        | ChangeMembershipError::UncommittedLeaderLog(_),
                    )) => ControlPlaneError::MembershipInProgress,
                    RaftError::APIError(_) => ControlPlaneError::InvalidMembership,
                }
            })?;
        // Wait until the metrics watch publishes the committed membership so
        // immediate follow-up checks (`members_caught_up`, `propose_membership`
        // for the next phase) never observe the pre-change membership. Check
        // the current snapshot first so already-current callers (and
        // deterministic simulation) schedule no extra timer.
        let mut watch = self.raft.metrics();
        let target = Some(response.log_id);
        if *watch.borrow_watched().membership_config.log_id() < target {
            let _ = seam_ports::timeout(self.lease_duration, async {
                while *watch.borrow_watched().membership_config.log_id() < target {
                    if watch.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }
        Ok(())
    }

    /// Asks voter `to` to campaign once it holds this leader's log. The
    /// library sends the transfer over the transport; the outcome is the new
    /// leader observed in the membership view.
    /// One `ReadPolicy::ReadIndex` confirmation (annex 4.9): true only when
    /// this node leads and a heartbeat round broadcast after the call was
    /// acknowledged by a majority of every voter configuration, within the
    /// lease duration L.
    pub(crate) async fn confirm_read_index(&self) -> bool {
        if self.leader_metrics().is_err() {
            return false;
        }
        matches!(
            seam_ports::timeout(
                self.lease_duration,
                self.raft
                    .ensure_linearizable(openraft::ReadPolicy::ReadIndex),
            )
            .await,
            Ok(Ok(_))
        )
    }

    pub(crate) async fn transfer_leadership(
        &self,
        to: ControlNodeIdV1,
    ) -> Result<(), ControlPlaneError> {
        let metrics = self.leader_metrics()?;
        if to == self.me
            || !metrics
                .membership_config
                .membership()
                .voter_ids()
                .any(|voter| voter == to)
        {
            return Err(ControlPlaneError::InvalidMembership);
        }
        // A leader transfers only to a voter that answered a frontier report
        // in its term (ADR-0393 Amendment 1 decision 6(b)): such a voter has
        // a serving generation, and a node without one refuses the transfer.
        let term = metrics.current_term;
        if !self.reported_in(term, to) {
            self.collect_frontier_reports(self.lease_duration).await?;
        }
        if !self.reported_in(term, to) {
            return Err(ControlPlaneError::InvalidMembership);
        }
        let metrics = self.leader_metrics()?;
        if metrics.current_term != term {
            return Err(ControlPlaneError::NotLeader);
        }
        // Write and read admission close before the library can send the
        // transfer (decision 5, annex 4.7); the network closes it again for
        // any transfer the library sends on its own.
        self.shared.close_admission_through(metrics.current_term);
        self.raft
            .trigger()
            .transfer_leader(to)
            .await
            .map_err(|_| ControlPlaneError::Stopped)
    }

    /// Collects a frontier report from every voter of the effective
    /// membership (decision 6b), this node's own included, each bounded by
    /// `timeout` and all sent at once; the fan-out is bounded by the
    /// membership maximum. A voter that does not answer is reported by its
    /// transport error.
    pub(crate) async fn collect_frontier_reports(
        &self,
        timeout: Duration,
    ) -> Result<
        BTreeMap<ControlNodeIdV1, Result<ControlFrontierReport, ControlTransportError>>,
        ControlPlaneError,
    > {
        let metrics = self.leader_metrics()?;
        let timeout = timeout.min(self.lease_duration);
        let membership = metrics.membership_config.membership();
        let term = metrics.current_term;
        let started = seam_ports::now();
        let peer_voters: Vec<(ControlNodeIdV1, ControlMemberV1)> = membership
            .voter_ids()
            .filter(|voter| *voter != self.me)
            .filter_map(|voter| {
                membership
                    .get_node(&voter)
                    .map(|member| (voter, member.clone()))
            })
            .collect();
        let query_peers = |targets: &[(ControlNodeIdV1, ControlMemberV1)],
                           call_timeout: Duration| {
            let calls = targets
                .iter()
                .map(|(voter, member)| {
                    let voter = *voter;
                    let member = member.clone();
                    let others = self.shared.other_identities(voter);
                    let call = self.transport.call(
                        &member,
                        &others,
                        ControlRpcRequest {
                            header: ControlRpcHeader {
                                cluster_id: self.cluster_id,
                                sender: self.me,
                                target: voter,
                                sender_rollback_counter: self.shared.rollback_counter(),
                            },
                            body: ControlRpc::FrontierReport { term },
                        },
                        call_timeout,
                    );
                    async move {
                        let reply = match seam_ports::timeout(call_timeout, call).await {
                            Ok(Ok(ControlRpcReply::FrontierReport(report))) => Ok(report),
                            Ok(Ok(_)) => Err(ControlTransportError::Corrupt),
                            Ok(Err(error)) => Err(error),
                            Err(_) => Err(ControlTransportError::Timeout),
                        };
                        (voter, reply)
                    }
                })
                .collect::<Vec<_>>();
            futures_util::future::join_all(calls)
        };
        let mut reports = query_peers(&peer_voters, timeout)
            .await
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        // A live voter that answered promptly with `vote_term < term` simply
        // served `FrontierReport { term }` before persisting the new leader's
        // concurrent `Vote`/`AppendEntries` for `term` (common during a
        // 3-voter switchover when the third voter grants the vote first).
        // Retry only those live lagging-vote voters within a bounded window so
        // their sealed report (including `handed_off`) is not silently dropped.
        let retry_deadline = started + timeout.min(self.lease_duration / 2);
        let mut backoff = Duration::from_millis(15);
        loop {
            let lagging: Vec<(ControlNodeIdV1, ControlMemberV1)> = peer_voters
                .iter()
                .filter(|(voter, _)| {
                    reports
                        .get(voter)
                        .is_some_and(|r| matches!(r, Ok(report) if report.vote_term < term))
                })
                .cloned()
                .collect();
            if lagging.is_empty() {
                break;
            }
            let now = seam_ports::now();
            if now >= retry_deadline
                || self
                    .leader_metrics()
                    .map_or(true, |m| m.current_term != term)
            {
                break;
            }
            let remaining = retry_deadline.saturating_duration_since(now);
            seam_ports::sleep(backoff.min(remaining)).await;
            backoff = (backoff * 2).min(Duration::from_millis(100));
            let now = seam_ports::now();
            if now >= retry_deadline
                || self
                    .leader_metrics()
                    .map_or(true, |m| m.current_term != term)
            {
                break;
            }
            let call_timeout = retry_deadline.saturating_duration_since(now);
            for (voter, reply) in query_peers(&lagging, call_timeout).await {
                if reply.is_ok() {
                    reports.insert(voter, reply);
                }
            }
        }
        {
            let answered = reports
                .iter()
                .filter(|(_, report)| report.is_ok())
                .map(|(voter, _)| *voter)
                .collect::<BTreeSet<_>>();
            let mut reporters = self
                .reporters
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if reporters.0 != term {
                *reporters = (term, BTreeSet::new());
            }
            reporters.1.extend(answered);
        }
        // ADR-0387 Amendment 10 item 2: persist each voter's reported
        // vote_term and durable frontier into peer_high_water.
        let mut high_water_updates = BTreeMap::new();
        for (&voter, result) in &reports {
            if let Ok(report) = result {
                high_water_updates.insert(
                    voter,
                    ControlPeerHighWaterV1 {
                        rollback_counter: 0,
                        voted_term: report.vote_term,
                        acked_epoch: report.position.leadership_epoch,
                        acked_sequence: report.position.transaction_sequence,
                    },
                );
            }
        }
        let advanced = self.shared.observe_peer_high_water(&high_water_updates);
        if !advanced.is_empty() {
            self.shared.persist_peer_high_water(advanced).await;
        }
        reports.insert(
            self.me,
            self.local_frontier_report()
                .ok_or(ControlTransportError::Refused(
                    crate::rpc::ControlRpcRefusal::Unavailable,
                )),
        );
        Ok(reports)
    }

    /// Starts the designation driver over `designee`; it ends when the
    /// binding is dropped or stops.
    pub(crate) fn spawn_driver(
        self: &Arc<Self>,
        designee: Arc<dyn crate::control_plane::ControlDesignee>,
    ) -> SeamJoinHandle<()> {
        seam_ports::spawn(driver::run(
            Arc::downgrade(self),
            designee,
            self.me,
            self.election_timeout_min,
        ))
    }

    /// Follows the designation driver's latest (term, outcome).
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn designation_attempts(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<(u64, ControlDesignationAttempt)>> {
        self.attempts.subscribe()
    }

    /// Whether, on the leader, every member of the effective membership,
    /// learners included, holds the leader's whole log.
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn members_caught_up(&self) -> bool {
        let Ok(metrics) = self.leader_metrics() else {
            return false;
        };
        let replicated = metrics.replication.clone().unwrap_or_default();
        metrics
            .membership_config
            .membership()
            .nodes()
            .all(|(node, _)| {
                *node == self.me
                    || replicated
                        .get(node)
                        .and_then(|matched| matched.as_ref())
                        .map(|matched| matched.index)
                        == metrics.last_log_index
            })
    }

    /// Whether, on the leader, member `node` holds the leader's whole log, so
    /// a learner may join a voter configuration without stalling the quorum
    /// the lease and every write depend on (etcd's promote rule).
    pub(crate) fn member_caught_up(&self, node: ControlNodeIdV1) -> bool {
        let Ok(metrics) = self.leader_metrics() else {
            return false;
        };
        if node == self.me {
            return true;
        }
        metrics
            .replication
            .as_ref()
            .and_then(|replicated| replicated.get(&node))
            .and_then(|matched| matched.as_ref())
            .map(|matched| matched.index)
            == metrics.last_log_index
    }

    /// The membership entry the leader last appended has committed: no
    /// membership change is in flight in the library. Applied is read from
    /// the state machine, which records an entry before the library
    /// publishes its metrics, so a change whose append has returned is never
    /// still reported in flight.
    pub(crate) fn membership_committed(&self) -> bool {
        let Ok(metrics) = self.leader_metrics() else {
            return false;
        };
        let appended = (*metrics.membership_config.log_id()).map(|log_id| log_id.index);
        let applied = self.shared.applied_membership_index();
        appended <= applied
    }

    /// Waits, at most `bound`, on the library's metrics notifications until
    /// the membership entry the leader last appended is applied. False when
    /// the bound passes, the library stops, or this node stops leading.
    pub(crate) async fn wait_membership_committed(&self, bound: Duration) -> bool {
        let mut metrics = self.raft.metrics();
        seam_ports::timeout(bound, async {
            loop {
                if self.leader_metrics().is_err() {
                    return false;
                }
                if self.membership_committed() {
                    return true;
                }
                if metrics.changed().await.is_err() {
                    return false;
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    /// Waits, at most `bound`, for the library's next metrics change:
    /// an append, a commit or an apply. False when the bound passes or the
    /// library stops.
    pub(crate) async fn wait_metrics_change(&self, bound: Duration) -> bool {
        let mut metrics = self.raft.metrics();
        matches!(
            seam_ports::timeout(bound, metrics.changed()).await,
            Ok(Ok(()))
        )
    }

    /// Appends a replication policy entry on the leader. The range checks
    /// are the caller's: `ControlPlane::change_policy` for the operator
    /// surface, none for the test-fixture `propose_policy`.
    pub(crate) async fn propose_policy(
        &self,
        policy: riffdb_storage_api::control_store::ControlReplicationPolicyV1,
    ) -> Result<(), ControlPlaneError> {
        self.leader_metrics()?;
        let response = self
            .raft
            .client_write(ControlCommand::ReplicationPolicy(policy))
            .await
            .map_err(|_| ControlPlaneError::NotLeader)?;
        match response.data {
            ControlApplyOutcomeV1::Applied => Ok(()),
            ControlApplyOutcomeV1::Refused(refusal) => Err(ControlPlaneError::Refused(refusal)),
        }
    }

    /// Closes admission for good, as `shutdown` and drop do.
    pub(crate) fn close_for_good(&self) {
        self.revoke();
    }

    /// Records a follower changelog acknowledgement `(epoch, seq)` in memory
    /// (zero data-hot-path fsyncs), flushed on heartbeat/shutdown/RollbackCheck
    /// (ADR-0387 Amendment 10 item 2).
    pub(crate) fn record_member_ack(&self, node: ControlNodeIdV1, epoch: u64, seq: u64) {
        self.shared.record_member_ack(node, epoch, seq);
    }

    /// Flushes dirty in-memory peer high-water marks to the control store.
    pub(crate) async fn flush_peer_high_water(&self) {
        self.shared.flush_dirty_peer_high_water().await;
    }

    /// Watch receiver fired if a peer reports this member rolled back at runtime.
    pub(crate) fn rollback_watch(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ControlRollbackQuarantineV1>> {
        self.shared.rollback_watch()
    }

    /// Closes admission permanently and shuts down the Raft node after runtime
    /// rollback detection (ADR-0387 Amendment 10 item 2).
    pub(crate) async fn halt_for_quarantine(&self) {
        self.close_for_good();
        let _ = self.raft.shutdown().await;
    }

    /// Handles a single inbound `RollbackCheck` RPC while the local node is
    /// still in its pre-participation startup phase (before OpenRaft starts),
    /// refusing every other control RPC as `Unavailable`. Read-only against the
    /// local control store: casts no vote, acknowledges no frame, serves no
    /// application traffic (ADR-0387 Amendment 10 item 2).
    pub(crate) fn handle_pre_participation_rollback_check(
        store: &dyn ControlStorePort,
        request: ControlRpcRequest,
        peer: &dyn ControlPeerIdentity,
    ) -> Result<ControlRpcReply, ControlRpcRefusal> {
        let identity = store.identity();
        if request.header.cluster_id != identity.cluster_id {
            return Err(ControlRpcRefusal::ForeignCluster);
        }
        if request.header.target != identity.node_id {
            return Err(ControlRpcRefusal::WrongTarget);
        }
        if request.header.sender == identity.node_id {
            return Err(ControlRpcRefusal::InvalidRequest);
        }
        if !matches!(request.body, ControlRpc::RollbackCheck(_)) {
            return Err(ControlRpcRefusal::Unavailable);
        }
        let state = store
            .read_state_machine()
            .map_err(|_| ControlRpcRefusal::Unavailable)?;
        let Some(_) = state.membership_log_id else {
            return Err(ControlRpcRefusal::Unavailable);
        };
        let membership = &state.membership;
        let Some(member) = membership.members().get(&request.header.sender) else {
            return Err(ControlRpcRefusal::NotMember);
        };
        let speaks_for_another = membership.members().iter().any(|(id, other)| {
            *id != request.header.sender && peer.subject_name_accepts(&other.tls_identity)
        });
        if !peer.is_valid_for(&member.tls_identity) || speaks_for_another {
            return Err(ControlRpcRefusal::NotMember);
        }
        let observed = store
            .read_peer_high_water()
            .map_err(|_| ControlRpcRefusal::Unavailable)?
            .get(&request.header.sender)
            .copied();
        Ok(ControlRpcReply::RollbackCheck(ControlRollbackCheckReply {
            observed,
            member_removed: false,
        }))
    }

    /// Runs the pre-participation peer rollback check before OpenRaft,
    /// follower replication, or application serving starts (ADR-0387 Amendment
    /// 10 item 2).
    pub(crate) async fn check_peers_before_start(
        store: &dyn ControlStorePort,
        local_durable_tail: (u64, u64),
        lease_duration: Duration,
        transport: &dyn ControlPeerTransport,
    ) -> Result<crate::control_plane::ControlRollbackCheckOutcome, ControlPlaneError> {
        let identity = store.identity();
        let me = identity.node_id;
        let state = store.read_state_machine().map_err(storage)?;
        // Only an existing store that has already applied a membership
        // participates in the peer rollback check (fresh seeds and joiners have
        // no prior votes or acknowledgements).
        if state.membership_log_id.is_none() {
            return Ok(crate::control_plane::ControlRollbackCheckOutcome::Clean);
        }
        let membership = state.membership;
        let other_voters: Vec<(ControlNodeIdV1, ControlMemberV1)> = membership
            .configurations()
            .iter()
            .flat_map(|voters| voters.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|&voter| voter != me)
            .filter_map(|voter| {
                membership
                    .members()
                    .get(&voter)
                    .map(|member| (voter, member.clone()))
            })
            .collect();
        if other_voters.is_empty() {
            return Ok(crate::control_plane::ControlRollbackCheckOutcome::Clean);
        }

        let local_counter = store.read_rollback_counter().map_err(storage)?;
        let local_vote_term = store
            .read_vote()
            .map_err(storage)?
            .map_or(0, |vote| vote.term);
        let (local_durable_epoch, local_durable_sequence) = local_durable_tail;
        let check_body = ControlRpc::RollbackCheck(ControlRollbackCheckRequest {
            local_counter,
            local_vote_term,
            local_durable_epoch,
            local_durable_sequence,
        });
        let started = seam_ports::now();
        let mut clean_voters: BTreeSet<ControlNodeIdV1> = BTreeSet::new();
        let rpc_timeout = lease_duration.min(Duration::from_millis(500));

        loop {
            let pending: Vec<(ControlNodeIdV1, ControlMemberV1)> = other_voters
                .iter()
                .filter(|(id, _)| !clean_voters.contains(id))
                .cloned()
                .collect();
            let calls = pending.into_iter().map(|(voter, member)| {
                let others: Vec<String> = membership
                    .members()
                    .iter()
                    .filter(|(id, _)| **id != voter)
                    .map(|(_, record)| record.tls_identity.clone())
                    .collect();
                let request = ControlRpcRequest {
                    header: ControlRpcHeader {
                        cluster_id: identity.cluster_id,
                        sender: me,
                        target: voter,
                        sender_rollback_counter: local_counter,
                    },
                    body: check_body.clone(),
                };
                async move {
                    let reply = match seam_ports::timeout(
                        rpc_timeout,
                        transport.call(&member, &others, request, rpc_timeout),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(ControlTransportError::Timeout),
                    };
                    (voter, reply)
                }
            });
            for (voter, reply) in futures_util::future::join_all(calls).await {
                match reply {
                    Ok(ControlRpcReply::RollbackCheck(answer)) => {
                        let regressed = answer.member_removed
                            || answer.observed.is_some_and(|mark| {
                                mark.rollback_counter > local_counter
                                    || mark.voted_term > local_vote_term
                                    || (mark.acked_epoch > 0
                                        && (mark.acked_epoch, mark.acked_sequence)
                                            > (local_durable_epoch, local_durable_sequence))
                            });
                        if regressed {
                            let obs = answer.observed.unwrap_or_default();
                            return Ok(
                                crate::control_plane::ControlRollbackCheckOutcome::Detected(
                                    ControlRollbackQuarantineV1 {
                                        identity,
                                        observed_counter: obs.rollback_counter,
                                        observed_voted_term: obs.voted_term,
                                        observed_acked_epoch: obs.acked_epoch,
                                        observed_acked_sequence: obs.acked_sequence,
                                    },
                                ),
                            );
                        }
                        clean_voters.insert(voter);
                    }
                    Err(ControlTransportError::Refused(
                        ControlRpcRefusal::MemberRolledBack | ControlRpcRefusal::NotMember,
                    )) => {
                        return Ok(crate::control_plane::ControlRollbackCheckOutcome::Detected(
                            ControlRollbackQuarantineV1 {
                                identity,
                                observed_counter: local_counter.saturating_add(1),
                                observed_voted_term: local_vote_term,
                                observed_acked_epoch: local_durable_epoch,
                                observed_acked_sequence: local_durable_sequence,
                            },
                        ));
                    }
                    Ok(_) | Err(_) => {}
                }
            }

            // (a) Every other voter answered clean: proceed at once.
            if clean_voters.len() == other_voters.len() {
                return Ok(crate::control_plane::ControlRollbackCheckOutcome::Clean);
            }
            // (b) A majority of every voter configuration (including `me` when
            // `me` is a voter) answered clean and one lease duration `L` has
            // elapsed for any slow/unreachable voter to respond.
            let quorum_covered = membership.configurations().iter().all(|cfg| {
                let needed = cfg.len() / 2 + 1;
                let have = cfg
                    .iter()
                    .filter(|id| **id == me || clean_voters.contains(id))
                    .count();
                have >= needed
            });
            if quorum_covered && started.elapsed() >= lease_duration {
                return Ok(crate::control_plane::ControlRollbackCheckOutcome::Clean);
            }
            seam_ports::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Closes admission, then stops the library.
    pub(crate) async fn shutdown(mut self) {
        self.revoke();
        if let Some(task) = self.authority.take() {
            let _ = task.await;
        }
        let _ = self.raft.shutdown().await;
        self.stopped = true;
    }
}

impl Drop for Binding {
    fn drop(&mut self) {
        self.revoke();
        if !self.stopped {
            let raft = self.raft.clone();
            let _ = seam_ports::try_spawn(async move {
                let _ = raft.shutdown().await;
            });
        }
    }
}

#[cfg(test)]
mod tests;

/// The test's hold on automatic elections: never set by a production build.
mod election_hold {
    #[cfg(feature = "test-fixtures")]
    static HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    #[cfg(feature = "test-fixtures")]
    pub(super) fn set(held: bool) {
        HELD.store(held, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn held() -> bool {
        #[cfg(feature = "test-fixtures")]
        {
            HELD.load(std::sync::atomic::Ordering::SeqCst)
        }
        #[cfg(not(feature = "test-fixtures"))]
        {
            false
        }
    }
}
