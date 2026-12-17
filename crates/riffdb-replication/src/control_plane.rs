//! The control-plane facade: RiffDB types only (ADR-0387 decision 2).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_commit::{AdmissionAuthorityCell, ControlLeaseClock, ControlVoteCell};
use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_api::control_store::{
    ControlClusterInitV1, ControlDesignationAnchorV1, ControlDesignationKindV1,
    ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    ControlRefusalV1, ControlRollbackQuarantineV1, ControlStateMachineV1, ControlStoreGenesisV1,
    ControlStoreIdentityV1, ControlStorePort,
};
use riffdb_types::LeadershipEpochV1;

use crate::raft::Binding;
use crate::rpc::{
    ControlFrontierPosition, ControlFrontierReport, ControlFrontierSource, ControlPeerIdentity,
    ControlPeerTransport, ControlRpcRefusal, ControlRpcReply, ControlRpcRequest,
    ControlTransportError, NoControlPeers,
};

/// Lowest accepted `max_clock_rate_error_ppm` (decision 7).
pub const MIN_CLOCK_RATE_ERROR_PPM: u32 = 1_000;
/// Highest accepted `max_clock_rate_error_ppm` (decision 7).
pub const MAX_CLOCK_RATE_ERROR_PPM: u32 = 100_000;

/// Timing of one control plane.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlPlaneConfig {
    /// L, `lease_duration_ms`, used as the election timeout maximum.
    pub lease_duration: Duration,
    /// Election timeout minimum, below L.
    pub election_timeout_min: Duration,
    /// Heartbeat interval, at most L/4.
    pub heartbeat_interval: Duration,
    /// ρ, `max_clock_rate_error_ppm`.
    pub max_clock_rate_error_ppm: u32,
    /// Applied entries between snapshots; each snapshot purges the log.
    pub snapshot_after_entries: u64,
    /// Entries a snapshot leaves in the log for lagging members.
    pub entries_kept_after_snapshot: u64,
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_millis(2_000),
            election_timeout_min: Duration::from_millis(1_000),
            heartbeat_interval: Duration::from_millis(250),
            max_clock_rate_error_ppm: 50_000,
            snapshot_after_entries: 512,
            entries_kept_after_snapshot: 64,
        }
    }
}

impl ControlPlaneConfig {
    /// Refuses timings outside decision 7.
    pub fn validate(&self) -> Result<(), ControlPlaneError> {
        let valid = !self.heartbeat_interval.is_zero()
            && self.heartbeat_interval.saturating_mul(4) <= self.lease_duration
            && self.election_timeout_min > self.heartbeat_interval
            && self.election_timeout_min < self.lease_duration
            && (MIN_CLOCK_RATE_ERROR_PPM..=MAX_CLOCK_RATE_ERROR_PPM)
                .contains(&self.max_clock_rate_error_ppm)
            && (1..=riffdb_storage_api::control_store::MAX_CONTROL_RETAINED_ENTRIES_V1 / 2)
                .contains(&self.snapshot_after_entries)
            && self.entries_kept_after_snapshot <= self.snapshot_after_entries;
        if valid {
            Ok(())
        } else {
            Err(ControlPlaneError::InvalidConfig)
        }
    }
}

/// The cells the control plane writes and the coordinator reads.
#[derive(Clone)]
pub struct ControlPlaneCells {
    /// Admission authority: epoch and lease deadline. The plane claims its
    /// only writer, so each start takes a fresh cell.
    pub authority: Arc<AdmissionAuthorityCell>,
    /// The epoch the persisted vote maps to.
    pub vote: Arc<ControlVoteCell>,
    /// The clock lease deadlines are read on.
    pub clock: Arc<dyn ControlLeaseClock>,
}

/// A control-plane failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlPlaneError {
    /// The configuration is outside its bounds.
    InvalidConfig,
    /// The control store failed.
    Store(StorageErrorKind),
    /// The store already holds control state.
    AlreadyInitialised,
    /// The cluster is not initialised.
    NotInitialised,
    /// The initialisation names another cluster than the store.
    ForeignCluster,
    /// This node is not the leader.
    NotLeader,
    /// The entry committed but apply refused it.
    Refused(ControlRefusalV1),
    /// The control plane stopped.
    Stopped,
    /// The admission authority cell already has its writer; a control plane
    /// takes a fresh cell.
    AuthorityClaimed,
    /// The proposed membership or transfer target is refused: a new voter
    /// that is not yet a member, a stale membership precondition, or a target
    /// that is not another voter.
    InvalidMembership,
    /// An earlier membership change, or the leader's first entry of its
    /// term, has not committed yet; the change may be retried.
    MembershipInProgress,
    /// A new leader did not apply its own term's first entry within the
    /// bound, so its applied control state cannot be read yet.
    ApplyBehind,
}

impl std::fmt::Display for ControlPlaneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidConfig => "control plane configuration is invalid",
            Self::Store(kind) => kind.safe_message(),
            Self::AlreadyInitialised => "control store is already initialised",
            Self::NotInitialised => "control plane is not initialised",
            Self::ForeignCluster => "control store belongs to another cluster",
            Self::NotLeader => "this node does not lead the control plane",
            Self::Refused(_) => "control entry was refused",
            Self::Stopped => "control plane stopped",
            Self::AuthorityClaimed => "admission authority cell already has a writer",
            Self::InvalidMembership => "control membership change is refused",
            Self::MembershipInProgress => "a control membership change is in progress",
            Self::ApplyBehind => "the control leader has not applied its own term yet",
        })
    }
}

impl std::error::Error for ControlPlaneError {}

/// Outcome of the pre-participation peer rollback check (ADR-0387 Amendment 10
/// item 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRollbackCheckOutcome {
    /// No peer reported a regression against this member's durable state.
    Clean,
    /// At least one authenticated voter reported a higher counter, vote term,
    /// acknowledged frontier, or removal from membership.
    Detected(ControlRollbackQuarantineV1),
}

/// The effective membership and the known leader.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlMembershipView {
    membership: ControlMembershipV1,
    leader: Option<ControlNodeIdV1>,
}

impl ControlMembershipView {
    pub(crate) fn new(membership: ControlMembershipV1, leader: Option<ControlNodeIdV1>) -> Self {
        Self { membership, leader }
    }

    /// Voters of every configuration.
    #[must_use]
    pub fn voters(&self) -> BTreeSet<ControlNodeIdV1> {
        self.membership
            .configurations()
            .iter()
            .flatten()
            .copied()
            .collect()
    }

    /// Members that are not voters.
    #[must_use]
    pub fn learners(&self) -> BTreeSet<ControlNodeIdV1> {
        let voters = self.voters();
        self.membership
            .members()
            .keys()
            .filter(|id| !voters.contains(id))
            .copied()
            .collect()
    }

    /// Whether two configurations are in force.
    #[must_use]
    pub fn is_joint(&self) -> bool {
        self.membership.configurations().len() > 1
    }

    /// Every member record.
    #[must_use]
    pub const fn members(&self) -> &BTreeMap<ControlNodeIdV1, ControlMemberV1> {
        self.membership.members()
    }

    /// The leader this node knows of.
    #[must_use]
    pub const fn leader(&self) -> Option<ControlNodeIdV1> {
        self.leader
    }
}

/// What a designation records beside its node, epoch and policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlDesignationRequest {
    /// `Fork` or `Continue`.
    pub kind: ControlDesignationKindV1,
    /// The designee's durable head.
    pub anchor: ControlDesignationAnchorV1,
    /// Digest of every frontier report used.
    pub reports_digest: [u8; 32],
    /// Whether the designation accepts loss.
    pub accepted_loss: bool,
}

/// What the designation driver did in one term this node led.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlDesignationAttempt {
    /// This node did not lead the term, or the term already held a
    /// designation.
    Idle,
    /// The policy leaves this designation to an operator (decision 9).
    Operator,
    /// This node designated itself and, for a `Continue`, its store
    /// reached the designated epoch.
    Designated,
    /// Leadership was transferred to a strictly better reporter.
    Transferred,
    /// Nothing could be designated in the term; a new term collects again.
    Failed,
}

/// The data plane a designation drives (decision 6a and 6c).
pub trait ControlDesignee: Send + Sync + 'static {
    /// Applies every frame this node durably received before its vote,
    /// with a prepared cutover its report ranked, and returns its head; a
    /// designee is appended at that head. `None` when it cannot.
    fn drain(&self) -> Pin<Box<dyn Future<Output = Option<ControlFrontierPosition>> + Send + '_>>;

    /// Writes the one epoch step of `designation`, this node's applied
    /// `Continue` in cluster `cluster_id`, at its anchor (ADR-0403 decision
    /// 3), and returns whether the store's lineage reached the designated
    /// epoch, by this step or one it already holds. False gives the term up.
    fn step(
        &self,
        cluster_id: riffdb_storage_api::control_store::ControlClusterIdV1,
        designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;

    /// Whether this node's store is a follower's, so its own `Continue`, a
    /// switchover target's (ADR-0387 Amendment 2 item 3), is reached by
    /// [`Self::promote`], a lossless promotion, rather than by
    /// [`Self::step`] of a primary store.
    fn hosts_follower(&self) -> bool {
        false
    }

    /// Promotes this node on `designation`, its own applied latest `Fork`,
    /// or `Continue` while it hosts a follower (a lossless switchover
    /// promotion keeping the incarnation), in cluster `cluster_id`, with
    /// `reports`, every frontier report the designation's ranking used
    /// (ADR-0405 decision 5), for `initiator`, whom its attempt receipt
    /// names, and returns whether the promotion committed. False gives the
    /// term up.
    fn promote(
        &self,
        cluster_id: riffdb_storage_api::control_store::ControlClusterIdV1,
        designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
        reports: std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlReportDigestInputV1,
        >,
        initiator: ControlPromotionInitiator,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;
}

/// Whom a designation promotion's attempt receipt names (ADR-0405 decision 5,
/// ADR-0387 Amendment 3 item 6). It travels with the one promotion call that
/// designated it, never through shared state, so a driver promotion and an
/// operator's cannot take each other's principal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlPromotionInitiator {
    /// The driver's own designation: the fixed `riffdb-control-plane`
    /// service principal and the `ControlPlane` ingress.
    ControlPlane,
    /// `cluster promote --target`: the operator's authenticated principal
    /// and the ingress its request arrived by.
    Operator {
        /// The operator's principal.
        principal: riffdb_storage_api::AuditPrincipalV1,
        /// The request's own ingress.
        ingress: riffdb_types::ServiceIngressKindV1,
    },
}

/// A running control plane of one database on this node.
pub struct ControlPlane {
    pub(crate) binding: Arc<Binding>,
    driver: Mutex<Option<riffdb_commit::seam_ports::SeamJoinHandle<()>>>,
    /// The data plane designation drives, once started; an operator
    /// promotion designates through it too.
    designee: Mutex<Option<Arc<dyn ControlDesignee>>>,
    /// Serialises operator membership and policy changes on this node.
    pub(crate) changes: tokio::sync::Mutex<()>,
}

impl Drop for ControlPlane {
    fn drop(&mut self) {
        self.binding.close_for_good();
        if let Some(driver) = self
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            driver.abort();
        }
    }
}

impl std::fmt::Debug for ControlPlane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlane")
            .field("node_id", &self.binding.node_id())
            .finish_non_exhaustive()
    }
}

impl ControlPlane {
    /// Seeds an empty control store as a one-voter cluster whose only voter
    /// is this node, carrying `init` (`cluster init`).
    pub fn seed_cluster(
        store: &dyn ControlStorePort,
        init: ControlClusterInitV1,
        member: ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        Binding::seed(store, init, member)
    }

    /// The seed `cluster init` creates its node's store with, written in
    /// the store's first transaction (ADR-0414 decision 5).
    pub fn seed_genesis(
        identity: ControlStoreIdentityV1,
        init: ControlClusterInitV1,
        member: ControlMemberV1,
    ) -> Result<ControlStoreGenesisV1, ControlPlaneError> {
        Binding::seed_genesis(identity, init, member)
    }

    /// The initial membership a joiner creates its store with from its join
    /// file, checked against `own_record`, its configuration (ADR-0414
    /// decision 4(c)).
    pub fn initial_genesis(
        identity: ControlStoreIdentityV1,
        initial: ControlInitialMembershipV1,
        own_record: &ControlMemberV1,
    ) -> Result<ControlStoreGenesisV1, ControlPlaneError> {
        Binding::initial_genesis(identity, initial, own_record)
    }

    /// Publishes the vote `store` persisted into `cell` (ADR-0387 decision
    /// 6a, CPC-006), so a restarted member applies and acknowledges no frame
    /// of an epoch below its persisted vote even before its plane starts, or
    /// when the plane never starts.
    pub fn publish_persisted_vote(
        store: &dyn ControlStorePort,
        cell: &ControlVoteCell,
    ) -> Result<(), ControlPlaneError> {
        Binding::publish_persisted_vote(store, cell)
    }

    /// The join step (ADR-0393 decision 5): stores the `member add` output
    /// this node is started with as its initial membership, only when its
    /// cluster id is this store's and it records this node exactly as
    /// `own_record`, this node's configuration. A restart before the node
    /// has applied a membership recording it replaces the stored one; after
    /// that, it stores nothing.
    pub fn store_initial_membership(
        store: &dyn ControlStorePort,
        initial: ControlInitialMembershipV1,
        own_record: &ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        Binding::store_initial_membership(store, initial, own_record)
    }

    /// Starts the control plane over `store`, claiming the authority cell's
    /// only writer (refused if it was ever claimed) and keeping the cell
    /// closed until this node leads and has applied its own designation.
    /// Dropping the plane, like `shutdown`, closes the cell for good.
    pub async fn start(
        store: Arc<dyn ControlStorePort>,
        config: ControlPlaneConfig,
        cells: ControlPlaneCells,
    ) -> Result<Self, ControlPlaneError> {
        Self::start_with_peers(store, config, cells, Arc::new(NoControlPeers)).await
    }

    /// Starts the control plane like [`ControlPlane::start`], reaching the
    /// other members through `transport`.
    pub async fn start_with_peers(
        store: Arc<dyn ControlStorePort>,
        config: ControlPlaneConfig,
        cells: ControlPlaneCells,
        transport: Arc<dyn ControlPeerTransport>,
    ) -> Result<Self, ControlPlaneError> {
        Ok(Self {
            binding: Arc::new(
                Binding::start(
                    store,
                    &config,
                    cells.authority,
                    cells.vote,
                    cells.clock,
                    transport,
                )
                .await?,
            ),
            driver: Mutex::new(None),
            designee: Mutex::new(None),
            changes: tokio::sync::Mutex::new(()),
        })
    }

    /// Serves one inbound control RPC. The caller has already authenticated
    /// its administrative replication permission and verified its client
    /// certificate's chain; this binds the request to the recorded
    /// membership and refuses a foreign cluster, another target, a sender
    /// that is not a member, or a caller whose certificate is not valid for
    /// the claimed sender's recorded TLS identity, before anything reaches
    /// the consensus core.
    pub async fn handle(
        &self,
        request: ControlRpcRequest,
        peer: &dyn ControlPeerIdentity,
    ) -> Result<ControlRpcReply, ControlRpcRefusal> {
        self.binding.handle(request, peer).await
    }

    /// The membership inbound binding reads: a joining node's initial
    /// membership until it first applies a membership that records it, then
    /// only the applied membership; `None` while neither exists.
    #[must_use]
    pub fn binding_membership(&self) -> Option<ControlMembershipV1> {
        self.binding.binding_membership()
    }

    /// Whether this node still binds against its initial membership, serving
    /// only its voters' appends and snapshot installs.
    #[must_use]
    pub fn is_joining(&self) -> bool {
        self.binding.is_joining()
    }

    /// Attaches the source frontier reports read this node's durable
    /// received frontier from. Until then, reports are refused as
    /// unavailable.
    pub fn attach_frontier_source(&self, source: Arc<dyn ControlFrontierSource>) {
        self.binding.attach_frontier(source);
    }

    /// Records whether a data generation serves on this node (ADR-0393
    /// Amendment 1 decisions 5 and 6): the plane starts as if none did, with
    /// automatic elections off; binding a serving generation turns them on,
    /// and unbinding turns them off before its store closes. Without one,
    /// this node refuses a leadership transfer, and as leader hands over
    /// after L to a voter that reports in its term.
    pub fn set_generation_serving(&self, serving: bool) {
        self.binding.set_serving(serving);
    }

    /// Marks an in-flight deliberate offline maintenance generation
    /// replacement (such as offline contract migration or restore cutover) on
    /// this node so `hand_over_unserved` does not preempt it with a voluntary
    /// leadership transfer while its generation is intentionally closed.
    /// Dropping the returned guard restores normal unserved handover if no
    /// generation has rebound.
    pub fn begin_offline_maintenance(&self) -> crate::raft::OfflineMaintenanceGuard {
        self.binding.begin_offline_maintenance()
    }

    /// Starts automatic designation over `designee` (decisions 6 and 9): in
    /// each term this node leads without a designation, it ranks sealed
    /// frontier reports and transfers to a better reporter, or drains and
    /// designates itself. A second call replaces nothing.
    pub fn start_designation(&self, designee: Arc<dyn ControlDesignee>) {
        let mut driver = self.driver.lock().unwrap_or_else(PoisonError::into_inner);
        if driver.is_none() {
            *self.designee.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(Arc::clone(&designee));
            *driver = Some(self.binding.spawn_driver(designee));
        }
    }

    /// The data plane designation drives, once started.
    pub(crate) fn designee(&self) -> Option<Arc<dyn ControlDesignee>> {
        self.designee
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Appends `proposed` as the next membership, on the leader only. A new
    /// voter must already be a member (learner first); the caller walks the
    /// learner, joint and final phases of decision 8.
    pub async fn propose_membership(
        &self,
        proposed: ControlMembershipV1,
    ) -> Result<(), ControlPlaneError> {
        self.binding.propose_membership(proposed).await
    }

    /// One read-index confirmation round for the batched release gate
    /// (ADR-0387 decision 7, annex 4.9): true only when this node leads and
    /// a heartbeat round broadcast after the call was acknowledged by a
    /// majority of every voter configuration, within L. No clock decides it.
    pub async fn confirm_read_index(&self) -> bool {
        self.binding.confirm_read_index().await
    }

    /// Asks voter `to` to take leadership over from this leader.
    pub async fn transfer_leadership(&self, to: ControlNodeIdV1) -> Result<(), ControlPlaneError> {
        self.binding.transfer_leadership(to).await
    }

    /// Collects the frontier report of every voter, this node's included,
    /// each bounded by `timeout` (at most L).
    pub async fn collect_frontier_reports(
        &self,
        timeout: Duration,
    ) -> Result<
        BTreeMap<ControlNodeIdV1, Result<ControlFrontierReport, ControlTransportError>>,
        ControlPlaneError,
    > {
        self.binding.collect_frontier_reports(timeout).await
    }

    /// Follows the designation driver's latest (term, outcome). Test-only.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn designation_attempts(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<(u64, ControlDesignationAttempt)>> {
        self.binding.designation_attempts()
    }

    /// Whether, on the leader, every member, learners included, holds the
    /// leader's whole log: a learner may then be promoted without stalling
    /// the voters' quorum. Test-only.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn members_caught_up(&self) -> bool {
        self.binding.members_caught_up()
    }

    /// Whether, on the leader, member `node` holds the leader's whole log,
    /// the condition `member promote` and `member replace` require.
    #[must_use]
    pub fn member_caught_up(&self, node: ControlNodeIdV1) -> bool {
        self.binding.member_caught_up(node)
    }

    /// Holds or releases this process's lease renewal: while held, the
    /// lease deadline stays at the first one opened under the hold, so the
    /// lease ends although heartbeats keep succeeding. Test-only.
    #[cfg(feature = "test-fixtures")]
    pub fn hold_lease_renewal(&self, held: bool) {
        crate::raft::renewal_hold::set(held);
    }

    /// Holds or releases this node's automatic elections: while held, it
    /// starts no term whether or not a generation serves, so its vote stays
    /// in the term it last saw. Test-only.
    #[cfg(feature = "test-fixtures")]
    pub fn hold_elections(&self, held: bool) {
        self.binding.hold_elections(held);
    }

    /// Holds or releases this process's apply: while held, committed
    /// entries wait before they are applied, so the applied state stays
    /// behind the log while the node votes and appends. Test-only.
    #[cfg(feature = "test-fixtures")]
    pub fn hold_apply(&self, held: bool) {
        crate::raft::apply_hold::set(held);
    }

    /// Whether an entry waits on [`Self::hold_apply`] now. Test-only.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn apply_waiting(&self) -> bool {
        crate::raft::apply_hold::waiting()
    }

    /// Whether the lease held by [`Self::hold_lease_renewal`] has ended on
    /// the lease clock. Test-only.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn held_lease_expired(&self) -> bool {
        crate::raft::renewal_hold::expired()
    }

    /// Appends a replication policy on the leader, without the range checks
    /// of the audited `cluster policy` surface. Test-only.
    #[cfg(feature = "test-fixtures")]
    pub async fn propose_policy(
        &self,
        policy: riffdb_storage_api::control_store::ControlReplicationPolicyV1,
    ) -> Result<(), ControlPlaneError> {
        self.binding.propose_policy(policy).await
    }

    /// This node's id.
    #[must_use]
    pub fn node_id(&self) -> ControlNodeIdV1 {
        self.binding.node_id()
    }

    /// Whether this node currently leads.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.binding.is_leader()
    }

    /// Whether this node leads the term `epoch` maps to and its newest
    /// durable vote is in that term (ADR-0387 Amendment 5 item 1): no later
    /// term has reached it. Read with the vote cell under the report lock.
    #[must_use]
    pub fn leads_at(&self, epoch: LeadershipEpochV1) -> bool {
        self.binding.leads_at(epoch)
    }

    /// Whether this node may say who the designee is: it knows a current
    /// leader in its vote's term, and its applied latest designation was
    /// made in that term (the Raft known-leader rule). A member whose view
    /// is not current, such as one restarted and not yet heard from a
    /// leader, or one that has not applied its term's designation, answers
    /// neither designee nor not-designee.
    #[must_use]
    pub fn designation_view_current(&self) -> bool {
        self.binding.designation_view_current()
    }

    /// The effective membership.
    pub fn membership(&self) -> Result<ControlMembershipView, ControlPlaneError> {
        self.binding.membership()
    }

    /// The applied control state.
    #[must_use]
    pub fn applied(&self) -> ControlStateMachineV1 {
        self.binding.applied()
    }

    /// The lease duration L every bounded control-plane wait uses.
    #[must_use]
    pub fn lease_duration(&self) -> std::time::Duration {
        self.binding.lease_duration
    }

    /// `cluster switchover --target`'s transfer (ADR-0387 Amendment 2 item
    /// 4.5): this leader hands leadership to voter `target`, which must
    /// have reported a frontier in its term, with write and read admission
    /// closed first (annex 4.7).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::NotLeader`] when this node does not lead,
    /// [`ControlPlaneError::InvalidMembership`] when `target` is not
    /// another voter that reported in its term, and
    /// [`ControlPlaneError::Stopped`] when the library refuses it.
    pub async fn transfer_to(&self, target: ControlNodeIdV1) -> Result<(), ControlPlaneError> {
        self.binding.transfer_leadership(target).await
    }

    /// Designates this node at the epoch base plus the current term.
    pub async fn designate(
        &self,
        request: ControlDesignationRequest,
    ) -> Result<LeadershipEpochV1, ControlPlaneError> {
        self.binding.designate(request).await
    }

    /// Handles one inbound `RollbackCheck` RPC while the local node is still in
    /// its pre-participation startup phase, refusing every other method as
    /// `Unavailable` (ADR-0387 Amendment 10 item 2).
    pub fn handle_pre_participation_rollback_check(
        store: &dyn ControlStorePort,
        request: ControlRpcRequest,
        peer: &dyn ControlPeerIdentity,
    ) -> Result<ControlRpcReply, ControlRpcRefusal> {
        Binding::handle_pre_participation_rollback_check(store, request, peer)
    }

    /// Runs the pre-participation peer rollback check before OpenRaft,
    /// replication, or application serving starts (ADR-0387 Amendment 10 item 2).
    pub async fn check_peers_before_start(
        store: &dyn ControlStorePort,
        local_durable_tail: (u64, u64),
        lease_duration: Duration,
        transport: &dyn ControlPeerTransport,
    ) -> Result<ControlRollbackCheckOutcome, ControlPlaneError> {
        Binding::check_peers_before_start(store, local_durable_tail, lease_duration, transport)
            .await
    }

    /// Records a follower changelog acknowledgement `(epoch, seq)` in memory
    /// (zero data-hot-path fsyncs), flushed on heartbeat/shutdown/RollbackCheck
    /// (ADR-0387 Amendment 10 item 2).
    pub fn record_member_ack(&self, node: ControlNodeIdV1, epoch: u64, seq: u64) {
        self.binding.record_member_ack(node, epoch, seq);
    }

    /// Flushes dirty in-memory peer high-water marks to the control store.
    pub async fn flush_peer_high_water(&self) {
        self.binding.flush_peer_high_water().await;
    }

    /// Watch receiver fired if a peer reports this member rolled back at runtime.
    #[must_use]
    pub fn rollback_watch(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ControlRollbackQuarantineV1>> {
        self.binding.rollback_watch()
    }

    /// Permanently closes admission, stops the designation driver, and shuts
    /// down the Raft node after runtime rollback detection (ADR-0387
    /// Amendment 10 item 2).
    pub async fn halt_for_quarantine(&self) {
        if let Some(driver) = self
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            driver.abort();
        }
        self.binding.halt_for_quarantine().await;
    }

    /// Stops the control plane; the authority cell is left closed.
    pub async fn shutdown(self) {
        self.binding.flush_peer_high_water().await;
        self.binding.close_for_good();
        let driver = self
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(driver) = driver {
            driver.abort();
            let _ = driver.await;
        }
        let binding = Arc::clone(&self.binding);
        drop(self);
        // The driver held the binding only while it acted, and it has ended.
        if let Ok(binding) = Arc::try_unwrap(binding) {
            binding.shutdown().await;
        }
    }
}
