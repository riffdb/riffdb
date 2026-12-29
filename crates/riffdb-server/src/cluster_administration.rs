//! The server side of the cluster operator surface (`ADR-0387` decision 12)
//! and the data plane's half of a membership change (decision 8, annex 4.4
//! and 4.10).
//!
//! [`ClusterAdministration`] answers `GetClusterStatus` from the running
//! control plane's applied state and runs each `ChangeCluster` to completion
//! on its own task, so a caller that stops waiting never leaves a barrier
//! open. [`ReleaseBarrier`] is the primary's [`ControlMembershipBarrier`]:
//! from `begin` until `end` every quorum release also counts the proposed
//! configuration ([`crate::control_plane_host::quorum_configurations`] reads
//! it), `begin` fixes the target at the highest sequence quorum-acknowledged
//! before the barrier started, and `covered` waits on the acknowledgement
//! notifications, bounded by the quorum timeout, until the proposed
//! configuration alone holds it.

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::storage::SharedRedbOperationalPorts;
use riffdb_replication::{
    ControlMembershipBarrier, ControlMembershipChange, ControlMembershipRefusal,
    ControlPolicyRefusal, ControlPromotionInitiator, ControlPromotionRefusal,
};
use riffdb_service::{
    ClusterAcknowledgementMode, ClusterAdministrationPort, ClusterAdministrationPortError,
    ClusterChange, ClusterMember, ClusterOperator, ClusterPolicy, ClusterRefusal, ClusterResult,
    ClusterStatus, PortFuture,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlMemberV1, ControlNodeIdV1, ControlReplicationPolicyV1,
};

use crate::control_plane_host::{self, VoterConfiguration};

/// Mode passed to [`CutoverSettler`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CutoverSettleMode {
    /// Settle for a voter-membership change: withdraw `Proposed` or report
    /// `Activating` (`ADR-0380` decision 13).
    SettleForMembership,
    /// Inspect for `cluster switchover`: report `Proposed` (retryable refusal)
    /// or `Activating` (wait for swap first) without withdrawing (`ADR-0380`
    /// decision 13).
    SwitchoverInspect,
    /// Wait for an `Activating` cutover swap to finish.
    WaitForSwapComplete,
}

/// What the barrier's settle step found (annex 4.10, `ADR-0380` decision 13).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CutoverSettlement {
    /// No contract cutover is open.
    Settled,
    /// A `Proposed` attempt is open (reported only to `SwitchoverInspect`).
    Proposed,
    /// A `Proposed` attempt was withdrawn; wait for the withdrawal record to
    /// be quorum-acknowledged before appending a voter configuration.
    Withdrawn,
    /// An `Activating` (or just-completed) cutover is open: wait for swap
    /// completion and for `C` to be quorum-acknowledged first.
    Activating {
        operation_id: riffdb_types::ContractMigrationOperationId,
        cutover_sequence: Option<u64>,
    },
}

/// Settles or inspects an open contract cutover; `None` when receipts cannot
/// be read or settlement failed, which refuses.
pub(crate) type CutoverSettler =
    Arc<dyn Fn(CutoverSettleMode) -> Option<CutoverSettlement> + Send + Sync>;

/// The primary's side of a membership change over its own releases.
///
/// Every count it takes ranks only the points this primary process counted
/// in memory under its current epoch, as a release does: a persisted hold is
/// retention only and counts toward no barrier target, coverage or learner
/// catch-up check (ADR-0410 Amendments 2 and 3, ADR-0413 Amendment 1).
pub(crate) struct ReleaseBarrier {
    storage: SharedRedbOperationalPorts,
    points: Arc<crate::replication_source::AcknowledgedPoints>,
    acknowledgements: Option<tokio::sync::watch::Receiver<u64>>,
    timeout: Duration,
    settler: CutoverSettler,
}

impl ReleaseBarrier {
    pub(crate) fn new(
        storage: SharedRedbOperationalPorts,
        points: Arc<crate::replication_source::AcknowledgedPoints>,
        acknowledgements: Option<tokio::sync::watch::Receiver<u64>>,
        timeout: Duration,
        settler: CutoverSettler,
    ) -> Self {
        Self {
            storage,
            points,
            acknowledgements,
            timeout,
            settler,
        }
    }

    /// The K of the current epoch's designation (annex 4.4), or `None`
    /// under local acknowledgement, when releases count no acknowledgement.
    fn designated_k() -> Option<Option<std::num::NonZeroU32>> {
        let plane = control_plane_host::running()?;
        let designation = plane.applied().designation?;
        Some(match designation.policy.mode {
            ControlAcknowledgementModeV1::Local => None,
            ControlAcknowledgementModeV1::Quorum => {
                std::num::NonZeroU32::new(designation.policy.acknowledgement_count)
            }
        })
    }

    /// The progress of `holds` as a release counts it: only points this
    /// process counted in memory under its current epoch rank. Reads the
    /// latest primary generation's handles if an in-place cutover swap
    /// replaced this barrier's original graph (`ADR-0380` decision 13).
    fn release_progress(
        &self,
        holds: &[riffdb_storage_api::ReplicationSourceHoldIdV1],
    ) -> Option<riffdb_storage_api::ReplicationSourceProgressV3> {
        if let Some(latest) = control_plane_host::current_primary_progress() {
            return latest
                .storage
                .shared_read_ports()
                .observe_replication_source_release_progress_v3(
                    Some(holds),
                    &latest.points.counted(),
                )
                .ok();
        }
        self.storage
            .shared_read_ports()
            .observe_replication_source_release_progress_v3(Some(holds), &self.points.counted())
            .ok()
    }

    /// The highest changelog sequence `configuration` alone has
    /// quorum-acknowledged under K, or 0 when it has none.
    fn acknowledged_by(
        &self,
        configuration: &VoterConfiguration,
        k: std::num::NonZeroU32,
    ) -> Option<u64> {
        let progress = self.release_progress(&configuration.holds)?;
        Some(
            progress
                .kth_follower_acknowledged(configuration.required_acknowledgements(k))
                .map_or(0, |point| point.sequence().get()),
        )
    }

    /// The highest sequence quorum-acknowledged in every configuration now
    /// counted, or 0 when any has none.
    fn quorum_acknowledged(&self, k: std::num::NonZeroU32) -> Option<u64> {
        let configurations = control_plane_host::quorum_configurations()?();
        if configurations.is_empty() {
            return None;
        }
        configurations
            .iter()
            .map(|configuration| self.acknowledged_by(configuration, k))
            .try_fold(u64::MAX, |lowest, sequence| Some(lowest.min(sequence?)))
    }

    /// Waits, at most `budget`, until `held` is true, rechecking it at each
    /// acknowledgement the latest primary source publishes.
    async fn wait_until_within(
        &self,
        budget: Duration,
        mut held: impl FnMut() -> Option<bool>,
    ) -> bool {
        if held() == Some(true) {
            return true;
        }
        let ack_rx = control_plane_host::current_primary_progress()
            .map(|latest| latest.acknowledgements.clone())
            .or_else(|| self.acknowledgements.clone());
        let Some(mut acknowledgements) = ack_rx else {
            return false;
        };
        riffdb_commit::seam_ports::timeout(budget, async move {
            loop {
                let _ = acknowledgements.borrow_and_update();
                match held() {
                    Some(true) => return true,
                    Some(false) => {}
                    None => return false,
                }
                if acknowledgements.changed().await.is_err() {
                    // The graph swapped in place: rebind to the successor's
                    // acknowledgement channel if present.
                    if let Some(latest) = control_plane_host::current_primary_progress() {
                        acknowledgements = latest.acknowledgements.clone();
                        continue;
                    }
                    return false;
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    async fn wait_until(&self, held: impl FnMut() -> Option<bool>) -> bool {
        self.wait_until_within(self.timeout, held).await
    }

    /// Whether learner `node` has attached to this primary's lineage and
    /// acknowledged a position under its epoch: a registration awaiting
    /// bootstrap, or one still at the anchor, counts toward no learner
    /// catch-up check (ADR-0410 Amendments 2 and 3). A node that records no
    /// registration hold is left to the membership checks.
    fn learner_attached(
        &self,
        plane: &riffdb_replication::ControlPlane,
        node: ControlNodeIdV1,
    ) -> bool {
        let Some(hold) = plane
            .applied()
            .membership
            .members()
            .get(&node)
            .and_then(|member| member.registration_hold)
            .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
        else {
            return true;
        };
        self.release_progress(&[hold]).is_some_and(|progress| {
            progress
                .kth_follower_acknowledged(std::num::NonZeroU32::MIN)
                .is_some()
        })
    }

    /// The store's current changelog tail (reading the latest primary
    /// generation if an in-place cutover swap replaced this barrier's graph).
    fn tail(&self) -> Option<u64> {
        let ports = control_plane_host::current_primary_progress()
            .map(|latest| latest.storage.shared_read_ports())
            .unwrap_or_else(|| self.storage.shared_read_ports());
        Some(
            ports
                .observe_replication_source_progress_v3()
                .ok()?
                .history()
                .tail()
                .sequence()
                .get(),
        )
    }
}

impl ControlMembershipBarrier for ReleaseBarrier {
    fn settle_cutover(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let settler = Arc::clone(&self.settler);
            let outcome = riffdb_commit::seam_ports::spawn_blocking(move || {
                settler(CutoverSettleMode::SettleForMembership)
            })
            .await
            .ok()
            .flatten();
            match outcome {
                None | Some(CutoverSettlement::Proposed) => false,
                Some(CutoverSettlement::Settled) => true,
                // ADR-0380 decision 13: a membership command withdraws a
                // `Proposed` attempt as pause does, so the withdrawal record
                // must be quorum-acknowledged before membership changes.
                Some(CutoverSettlement::Withdrawn) => {
                    let Some(k) = Self::designated_k() else {
                        return false;
                    };
                    let Some(k) = k else {
                        return true;
                    };
                    let Some(target) = self.tail() else {
                        return false;
                    };
                    self.wait_until(|| Some(self.quorum_acknowledged(k)? >= target))
                        .await
                }
                // Annex 4.10, ADR-0380 decision 13: an activated cutover must
                // finish swapping and `C` must be quorum-acknowledged before a
                // voter configuration is appended, bounded by the swap budget
                // plus the quorum acknowledgement timeout.
                Some(CutoverSettlement::Activating {
                    operation_id: _,
                    cutover_sequence,
                }) => {
                    let settler = Arc::clone(&self.settler);
                    let swapped = riffdb_commit::seam_ports::spawn_blocking(move || {
                        settler(CutoverSettleMode::WaitForSwapComplete)
                    })
                    .await
                    .ok()
                    .flatten();
                    if !matches!(swapped, Some(CutoverSettlement::Settled)) {
                        return false;
                    }
                    let Some(k) = Self::designated_k() else {
                        return false;
                    };
                    let Some(k) = k else {
                        return true;
                    };
                    let Some(target) = cutover_sequence.or_else(|| self.tail()) else {
                        return false;
                    };
                    let budget =
                        crate::cutover_quorum::PROPOSAL_SWAP_BUDGET.saturating_add(self.timeout);
                    self.wait_until_within(budget, || Some(self.quorum_acknowledged(k)? >= target))
                        .await
                }
            }
        })
    }

    fn begin(&self, proposed: &BTreeSet<ControlNodeIdV1>) -> Option<u64> {
        let k = Self::designated_k()?;
        // From here every release also counts `proposed`; the target is
        // read after, so nothing released before it can be above it.
        control_plane_host::begin_barrier(proposed.clone());
        match k {
            None => Some(0),
            Some(k) => {
                let target = control_plane_host::quorum_configurations().and_then(|read| {
                    let current = read();
                    // The proposed configuration is the last one counted; the
                    // target is what the others held before it began.
                    let (_, before) = current.split_last()?;
                    before
                        .iter()
                        .map(|configuration| self.acknowledged_by(configuration, k))
                        .try_fold(u64::MAX, |lowest, sequence| Some(lowest.min(sequence?)))
                        .filter(|target| *target != u64::MAX)
                });
                if target.is_none() {
                    control_plane_host::end_barrier();
                }
                target
            }
        }
    }

    fn covered(
        &self,
        _proposed: &BTreeSet<ControlNodeIdV1>,
        target: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let Some(k) = Self::designated_k() else {
                return false;
            };
            let Some(k) = k else {
                return true;
            };
            self.wait_until(|| {
                let configurations = control_plane_host::quorum_configurations()?();
                let proposed = configurations.last()?;
                Some(self.acknowledged_by(proposed, k)? >= target)
            })
            .await
        })
    }

    fn end(&self) {
        control_plane_host::end_barrier();
    }
}

/// Runs `cluster init` on the node's maintenance owner: `None` when it
/// could not be run to an answer, so whether a store was created is unknown.
pub(crate) type ControlInitialiser = Arc<
    dyn Fn(
            ControlReplicationPolicyV1,
        )
            -> Option<Result<control_plane_host::Initialised, control_plane_host::InitRefusal>>
        + Send
        + Sync,
>;

/// The control plane's operator surface: the running plane's, or `cluster
/// init` on a node that awaits it.
pub(crate) struct ClusterAdministration {
    alias: Option<riffdb_types::DatabaseAlias>,
    barrier: Arc<ReleaseBarrier>,
    initialiser: ControlInitialiser,
    executor: riffdb_commit::ControlPlaneExecutor,
}

impl ClusterAdministration {
    pub(crate) fn new(
        barrier: ReleaseBarrier,
        initialiser: ControlInitialiser,
        executor: riffdb_commit::ControlPlaneExecutor,
    ) -> Self {
        Self {
            alias: crate::seam_node_state::active_database_alias(),
            barrier: Arc::new(barrier),
            initialiser,
            executor,
        }
    }
}

/// The one-voter cluster `cluster init` created, as `cluster status` prints
/// it; no designation is applied until the plane starts.
fn initialised_status(initialised: &control_plane_host::Initialised) -> Option<ClusterStatus> {
    let node_id = NonZeroU64::new(initialised.node_id.get())?;
    Some(ClusterStatus {
        cluster_id: *initialised.cluster_id.as_bytes(),
        node_id,
        members: vec![ClusterMember {
            node_id,
            endpoint: initialised.member.endpoint.clone(),
            tls_identity: initialised.member.tls_identity.clone(),
            registration_hold: initialised.member.registration_hold,
            voter: true,
        }],
        membership_changing: false,
        designated_node_id: None,
        policy: Some(policy_from(initialised.policy)),
        lineage: None,
    })
}

/// Runs `cluster init` to completion off the async runtime.
async fn initialise(
    initialiser: ControlInitialiser,
    policy: ClusterPolicy,
) -> Result<ClusterResult, ClusterAdministrationPortError> {
    use control_plane_host::InitRefusal;
    let answer = riffdb_commit::seam_ports::spawn_blocking(move || initialiser(policy_to(policy)))
        .await
        .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
        .ok_or(ClusterAdministrationPortError::OutcomeUnknown)?;
    Ok(match answer {
        Ok(initialised) => ClusterResult::Status(
            initialised_status(&initialised)
                .ok_or(ClusterAdministrationPortError::OutcomeUnknown)?,
        ),
        Err(InitRefusal::NotConfigured) => ClusterResult::Refused(ClusterRefusal::NotConfigured),
        Err(InitRefusal::AlreadyInitialised) => {
            ClusterResult::Refused(ClusterRefusal::AlreadyInitialised)
        }
        Err(InitRefusal::InvalidPolicy) => ClusterResult::Refused(ClusterRefusal::InvalidPolicy),
        Err(InitRefusal::AcknowledgementOutOfRange) => {
            ClusterResult::Refused(ClusterRefusal::AcknowledgementOutOfRange)
        }
    })
}

fn policy_from(policy: ControlReplicationPolicyV1) -> ClusterPolicy {
    ClusterPolicy {
        mode: match policy.mode {
            ControlAcknowledgementModeV1::Local => ClusterAcknowledgementMode::Local,
            ControlAcknowledgementModeV1::Quorum => ClusterAcknowledgementMode::Quorum,
        },
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    }
}

fn policy_to(policy: ClusterPolicy) -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: match policy.mode {
            ClusterAcknowledgementMode::Local => ControlAcknowledgementModeV1::Local,
            ClusterAcknowledgementMode::Quorum => ControlAcknowledgementModeV1::Quorum,
        },
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    }
}

fn node(node_id: NonZeroU64) -> Option<ControlNodeIdV1> {
    ControlNodeIdV1::new(node_id.get())
}

/// The applied membership of `plane`, as `cluster status` prints it.
fn status_of(plane: &riffdb_replication::ControlPlane) -> Option<ClusterStatus> {
    let applied = plane.applied();
    let cluster_id = *applied.cluster_init?.cluster_id.as_bytes();
    let configurations = applied.membership.configurations();
    let voters = configurations.last().cloned().unwrap_or_default();
    let members = applied
        .membership
        .members()
        .iter()
        .filter_map(|(id, record)| {
            Some(ClusterMember {
                node_id: NonZeroU64::new(id.get())?,
                endpoint: record.endpoint.clone(),
                tls_identity: record.tls_identity.clone(),
                registration_hold: record.registration_hold,
                voter: voters.contains(id),
            })
        })
        .collect();
    Some(ClusterStatus {
        cluster_id,
        node_id: NonZeroU64::new(plane.node_id().get())?,
        members,
        membership_changing: configurations.len() > 1,
        designated_node_id: applied
            .designation
            .and_then(|designation| NonZeroU64::new(designation.node_id.get())),
        policy: applied.policy.map(policy_from),
        // ADR-0414 Amendment 2: read from this node's own store.
        lineage: control_plane_host::bound_history().and_then(|history| {
            let lineage = history.lineage();
            Some((
                *lineage.database_id().as_bytes(),
                NonZeroU64::new(lineage.history_incarnation())?,
            ))
        }),
    })
}

const fn membership_refusal(refusal: ControlMembershipRefusal) -> Option<ClusterRefusal> {
    Some(match refusal {
        ControlMembershipRefusal::NotLeader => ClusterRefusal::NotLeader,
        ControlMembershipRefusal::InProgress => ClusterRefusal::InProgress,
        ControlMembershipRefusal::AlreadyMember => ClusterRefusal::AlreadyMember,
        ControlMembershipRefusal::InvalidRecord => ClusterRefusal::InvalidRecord,
        ControlMembershipRefusal::UnknownMember => ClusterRefusal::UnknownMember,
        ControlMembershipRefusal::NotLearner => ClusterRefusal::NotLearner,
        ControlMembershipRefusal::NotVoter => ClusterRefusal::NotVoter,
        ControlMembershipRefusal::LearnerBehind => ClusterRefusal::LearnerBehind,
        ControlMembershipRefusal::RemovesDesignatedPrimary => {
            ClusterRefusal::RemovesDesignatedPrimary
        }
        ControlMembershipRefusal::AcknowledgementOutOfRange => {
            ClusterRefusal::AcknowledgementOutOfRange
        }
        ControlMembershipRefusal::LimitExceeded => ClusterRefusal::LimitExceeded,
        ControlMembershipRefusal::CutoverUnsettled => ClusterRefusal::CutoverUnsettled,
        ControlMembershipRefusal::BarrierNotCovered => ClusterRefusal::BarrierNotCovered,
        // A stopped or failed plane: whether a phase was appended is unknown.
        ControlMembershipRefusal::Unavailable => return None,
    })
}

const fn policy_refusal(refusal: ControlPolicyRefusal) -> Option<ClusterRefusal> {
    Some(match refusal {
        ControlPolicyRefusal::NotLeader => ClusterRefusal::NotLeader,
        ControlPolicyRefusal::MembershipInProgress => ClusterRefusal::InProgress,
        ControlPolicyRefusal::InvalidPolicy => ClusterRefusal::InvalidPolicy,
        ControlPolicyRefusal::AcknowledgementOutOfRange => {
            ClusterRefusal::AcknowledgementOutOfRange
        }
        ControlPolicyRefusal::Unavailable => return None,
    })
}

const fn promotion_refusal(refusal: ControlPromotionRefusal) -> Option<ClusterRefusal> {
    Some(match refusal {
        ControlPromotionRefusal::NotLeader => ClusterRefusal::NotLeader,
        ControlPromotionRefusal::NotVoter => ClusterRefusal::NotVoter,
        ControlPromotionRefusal::InProgress => ClusterRefusal::InProgress,
        ControlPromotionRefusal::Designated => ClusterRefusal::Designated,
        ControlPromotionRefusal::NoMajority => ClusterRefusal::NoMajority,
        ControlPromotionRefusal::TargetNotFrontier => ClusterRefusal::TargetNotFrontier,
        ControlPromotionRefusal::LossNotAccepted => ClusterRefusal::LossNotAccepted,
        // A designation may have been appended and its promotion not
        // confirmed.
        ControlPromotionRefusal::Unavailable => return None,
    })
}

/// The operator a `cluster promote` designation's promotion receipt names
/// (ADR-0387 Amendment 3 item 6).
fn initiator(operator: ClusterOperator) -> ControlPromotionInitiator {
    ControlPromotionInitiator::Operator {
        principal: riffdb_storage_api::AuditPrincipalV1::new(
            operator.principal_id,
            operator.actor_kind,
            operator.capability_id,
            operator.capability_revision,
        ),
        ingress: operator.ingress,
    }
}

/// `cluster promote --target` on `plane` (ADR-0387 Amendment 3).
async fn promote(
    plane: Arc<riffdb_replication::ControlPlane>,
    target: NonZeroU64,
    accept_loss: bool,
    operator: ClusterOperator,
) -> Result<ClusterResult, ClusterAdministrationPortError> {
    let target = node(target).ok_or(ClusterAdministrationPortError::Unavailable)?;
    match plane
        .promote(target, accept_loss, initiator(operator))
        .await
    {
        Ok(()) => status_of(&plane)
            .map(ClusterResult::Status)
            .ok_or(ClusterAdministrationPortError::OutcomeUnknown),
        Err(refusal) => promotion_refusal(refusal)
            .map(ClusterResult::Refused)
            .ok_or(ClusterAdministrationPortError::OutcomeUnknown),
    }
}

/// `follower rebootstrap <node>` on `plane` (ADR-0410 Amendment 8 decision
/// 10.1): served only by the designated primary, which commits one audited
/// accepted-loss permission for a member other than itself through its
/// commit coordinator. The coordinator re-checks, under the report lock and
/// inside the write transaction, that the latest applied designation names
/// this node at the store's epoch and that its vote maps to it; a node that
/// does not lead, or has not applied and admitted at its own designation,
/// refuses `NOT_LEADER`.
async fn rebootstrap(
    plane: Arc<riffdb_replication::ControlPlane>,
    executor: riffdb_commit::ControlPlaneExecutor,
    node_id: NonZeroU64,
    operator: ClusterOperator,
) -> Result<ClusterResult, ClusterAdministrationPortError> {
    use riffdb_storage_api::{
        AcceptedLossPermissionOutcomeV1 as Outcome, ControlRegistrationRefusalV1 as Refusal,
    };
    let applied = plane.applied();
    let me = plane.node_id();
    let designated = applied
        .designation
        .is_some_and(|designation| designation.node_id == me);
    if !plane.is_leader() || !designated {
        return Ok(ClusterResult::Refused(ClusterRefusal::NotLeader));
    }
    let Some(target) = node(node_id) else {
        return Ok(ClusterResult::Refused(ClusterRefusal::UnknownMember));
    };
    if target == me {
        return Ok(ClusterResult::Refused(
            ClusterRefusal::RemovesDesignatedPrimary,
        ));
    }
    let Some(hold) = applied
        .membership
        .members()
        .get(&target)
        .and_then(|member| member.registration_hold)
        .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
    else {
        return Ok(ClusterResult::Refused(ClusterRefusal::UnknownMember));
    };
    let members = applied
        .membership
        .members()
        .keys()
        .filter_map(|id| NonZeroU64::new(id.get()))
        .collect();
    let request = riffdb_storage_api::AcceptedLossPermissionRequestV1::new(
        hold,
        node_id,
        members,
        operator.request_id,
        riffdb_storage_api::AuditPrincipalV1::new(
            operator.principal_id,
            operator.actor_kind,
            operator.capability_id,
            operator.capability_revision,
        ),
    );
    let receipt = executor
        .reserve_capacity()
        .await
        .map_err(|_| ClusterAdministrationPortError::Unavailable)?
        .submit_accepted_loss_permission(riffdb_commit::ControlAcceptedLossPermissionIntent::new(
            request,
        ))
        .map_err(|_| ClusterAdministrationPortError::Unavailable)?;
    let outcome = receipt
        .completion()
        .await
        .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?;
    #[cfg(feature = "test-fixtures")]
    control_plane_host::fixture::observe(&format!(
        "accepted-loss-permission\t{}",
        match &outcome {
            Outcome::Committed(_) => "committed",
            Outcome::Replayed(_) => "replayed",
            Outcome::Refused(_) => "refused",
        }
    ));
    #[cfg(feature = "test-fixtures")]
    if matches!(outcome, Outcome::Committed(_)) {
        control_plane_host::fixture::rebootstrap_edge("permission");
    }
    let refusal = match outcome {
        Outcome::Committed(_) | Outcome::Replayed(_) => {
            return status_of(&plane)
                .map(ClusterResult::Status)
                .ok_or(ClusterAdministrationPortError::OutcomeUnknown);
        }
        Outcome::Refused(Refusal::NotAuthorized) => ClusterRefusal::NotLeader,
        Outcome::Refused(Refusal::InProgress) => ClusterRefusal::InProgress,
        Outcome::Refused(Refusal::CapacityExhausted) => ClusterRefusal::LimitExceeded,
        Outcome::Refused(Refusal::RequestReused) => {
            return Err(ClusterAdministrationPortError::RequestReused);
        }
        // The member's hold names no live registration at this lineage yet.
        Outcome::Refused(Refusal::Conflict | Refusal::NotPermitted) => {
            ClusterRefusal::UnknownMember
        }
    };
    Ok(ClusterResult::Refused(refusal))
}

/// Releases the cutover hold a switchover took, whatever its outcome.
struct SwitchoverHold(Option<Arc<crate::cutover_hold_gate::CutoverHoldRoute>>);

impl Drop for SwitchoverHold {
    fn drop(&mut self) {
        if let Some(route) = self.0.take() {
            route.gate().release_hold();
        }
    }
}

/// Bounded pause between two checks of a switchover's waits, when no
/// acknowledgement arrives sooner.
const SWITCHOVER_TICK: Duration = Duration::from_millis(20);

/// Per-node switchover serialization and post-revert hold-off state.
pub(crate) struct State {
    switchover: tokio::sync::Mutex<()>,
    reopened: std::sync::Mutex<Option<riffdb_commit::seam_ports::SeamInstant>>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            switchover: tokio::sync::Mutex::new(()),
            reopened: std::sync::Mutex::new(None),
        }
    }
}

/// Step 1's checks (ADR-0387 Amendment 2 item 4): this node leads with its
/// own applied designation, no membership change is in progress, and
/// `target` is another voter with a registration hold. Its epoch, the
/// target's node id and its hold, or the refusal.
fn switchover_target(
    plane: &riffdb_replication::ControlPlane,
    target: NonZeroU64,
) -> Result<
    (
        riffdb_types::LeadershipEpochV1,
        ControlNodeIdV1,
        riffdb_storage_api::ReplicationSourceHoldIdV1,
    ),
    ClusterRefusal,
> {
    let me = plane.node_id();
    let applied = plane.applied();
    let epoch = applied
        .designation
        .filter(|designation| designation.node_id == me)
        .map(|designation| designation.epoch)
        .ok_or(ClusterRefusal::NotLeader)?;
    if !plane.is_leader() {
        return Err(ClusterRefusal::NotLeader);
    }
    let configurations = applied.membership.configurations();
    if configurations.len() > 1 {
        return Err(ClusterRefusal::InProgress);
    }
    let target = node(target).ok_or(ClusterRefusal::NotVoter)?;
    let voter = configurations
        .last()
        .is_some_and(|voters| voters.contains(&target));
    let hold = applied
        .membership
        .members()
        .get(&target)
        .and_then(|member| member.registration_hold)
        .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new);
    match (voter && target != me, hold) {
        (true, Some(hold)) => Ok((epoch, target, hold)),
        _ => Err(ClusterRefusal::NotVoter),
    }
}

/// Whether the target registered under `hold` acknowledges this primary's
/// durable tail, as it stands now, within `lease`; admission stays open
/// meanwhile (ADR-0387 Amendment 9 item 1). An unreadable tail never
/// catches up.
async fn caught_up(
    barrier: &ReleaseBarrier,
    hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
    lease: Duration,
) -> bool {
    let Some(tail) = barrier.tail() else {
        return false;
    };
    let deadline = riffdb_commit::seam_ports::now() + lease;
    let mut acknowledgements = barrier.acknowledgements.clone();
    loop {
        let acknowledged = barrier
            .release_progress(&[hold])
            .and_then(|progress| progress.kth_follower_acknowledged(std::num::NonZeroU32::MIN));
        if acknowledged.is_some_and(|point| point.sequence().get() >= tail) {
            return true;
        }
        let now = riffdb_commit::seam_ports::now();
        if now >= deadline {
            return false;
        }
        let pause = SWITCHOVER_TICK.min(deadline - now);
        match acknowledgements.as_mut() {
            Some(watch) => {
                let _ = riffdb_commit::seam_ports::timeout(pause, watch.changed()).await;
            }
            None => riffdb_commit::seam_ports::sleep(pause).await,
        }
    }
}

/// Whether admission reopened from a reverted hold less than `lease`
/// before `now`, so no switchover may close it again yet.
fn reopened_within(lease: Duration, now: riffdb_commit::seam_ports::SeamInstant) -> bool {
    crate::seam_node_state::current_database()
        .cluster_admin
        .reopened
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_some_and(|reopened| now.saturating_duration_since(reopened) < lease)
}

/// Reverts this primary's hand-off, or finds its row still `Active`, and
/// reopens admission (ADR-0387 Amendment 5 items 1 and 2), before the
/// switchover answers; `false` when the revert was not authorized or did
/// not complete, which leaves admission closed.
async fn revert_handoff(executor: &riffdb_commit::ControlPlaneExecutor) -> bool {
    use riffdb_storage_api::ControlHandoffOutcomeV1 as Outcome;
    let outcome = match executor.clone().reserve_capacity().await {
        Ok(capacity) => match capacity.submit_handoff_revert() {
            Ok(receipt) => receipt.completion().await.ok(),
            Err(_) => None,
        },
        Err(_) => None,
    };
    #[cfg(feature = "test-fixtures")]
    control_plane_host::fixture::observe(&format!("switchover-revert\t{outcome:?}"));
    let reopened = matches!(outcome, Some(Outcome::Reverted | Outcome::Active));
    if reopened {
        *crate::seam_node_state::current_database()
            .cluster_admin
            .reopened
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(riffdb_commit::seam_ports::now());
    }
    reopened
}

/// `cluster switchover --target` on this node (ADR-0387 Amendment 2 item 4):
/// the designated primary, while it leads, refuses a target that is not
/// another voter and any switchover during a membership change; closes
/// write and read admission and drains in-flight commits behind
/// `CutoverHoldGate`; waits at most L until the target has acknowledged the
/// drained tail, `S_handoff`, under its epoch; records its hand-off in its
/// admission row, which writes no frame; transfers leadership to the
/// target; and answers the status once the target's designation is applied,
/// or after L as it stands. A target that does not acknowledge `S_handoff`
/// in time is refused `TARGET_BEHIND`, and nothing is written. A transfer
/// that fails, or after which this node still leads its term with no later
/// designation applied after L, is reverted and answered `UNAVAILABLE`
/// (Amendment 5). Admission reopens only through the revert transaction,
/// which finds the row `Active` or makes it so. A retry from the record
/// skips the drain and the record (item 5).
async fn switchover(
    plane: Arc<riffdb_replication::ControlPlane>,
    barrier: Arc<ReleaseBarrier>,
    executor: riffdb_commit::ControlPlaneExecutor,
    target: NonZeroU64,
) -> Result<ClusterResult, ClusterAdministrationPortError> {
    let refused = |refusal| Ok(ClusterResult::Refused(refusal));
    let node_state = crate::seam_node_state::current_database();
    let Ok(_serial) = node_state.cluster_admin.switchover.try_lock() else {
        return refused(ClusterRefusal::InProgress);
    };
    // ADR-0380 decision 13: `cluster switchover` answers a typed retryable
    // refusal while a contract cutover is `Proposed`, and completes the swap
    // first while `Activating`.
    {
        let settler = Arc::clone(&barrier.settler);
        let state = riffdb_commit::seam_ports::spawn_blocking(move || {
            settler(CutoverSettleMode::SwitchoverInspect)
        })
        .await
        .ok()
        .flatten();
        match state {
            Some(CutoverSettlement::Proposed) | None => {
                return Err(ClusterAdministrationPortError::Unavailable);
            }
            Some(CutoverSettlement::Activating { .. }) => {
                let settler = Arc::clone(&barrier.settler);
                let waited = riffdb_commit::seam_ports::spawn_blocking(move || {
                    settler(CutoverSettleMode::WaitForSwapComplete)
                })
                .await
                .ok()
                .flatten();
                if !matches!(waited, Some(CutoverSettlement::Settled)) {
                    return Err(ClusterAdministrationPortError::Unavailable);
                }
            }
            Some(CutoverSettlement::Settled | CutoverSettlement::Withdrawn) => {}
        }
    }
    let me = plane.node_id();
    let requested = target;
    let (epoch, target, hold) = match switchover_target(&plane, requested) {
        Ok(checked) => checked,
        Err(refusal) => return refused(refusal),
    };
    let Some(admission) = control_plane_host::current_admission() else {
        return Err(ClusterAdministrationPortError::Unavailable);
    };
    let lease = plane.lease_duration();
    // Amendment 8 item 5: not within a lease of reopening from a reverted
    // hold.
    if reopened_within(lease, riffdb_commit::seam_ports::now()) {
        #[cfg(feature = "test-fixtures")]
        control_plane_host::fixture::observe("switchover-held-off");
        return refused(ClusterRefusal::TargetBehind);
    }
    // Amendment 9 item 1: only an attached target, and only once it has
    // acknowledged the durable tail, within a lease and with admission open;
    // then step 1's checks again. A retry from the record, which closed
    // admission for good, skips it, as it skips the drain and the record.
    if !admission.closed_for_handoff() {
        if !crate::member_streams::attached(target.get()) {
            let reattached = if let Some(swap_at) =
                crate::control_plane_host::last_cutover_swap_at()
                && swap_at.elapsed() < lease
            {
                let deadline = swap_at + lease;
                loop {
                    if crate::member_streams::attached(target.get()) {
                        break true;
                    }
                    let now = riffdb_commit::seam_ports::now();
                    if now >= deadline {
                        break false;
                    }
                    riffdb_commit::seam_ports::sleep(SWITCHOVER_TICK.min(deadline - now)).await;
                }
            } else {
                false
            };
            if !reattached {
                #[cfg(feature = "test-fixtures")]
                control_plane_host::fixture::observe(&format!(
                    "switchover-detached\t{}",
                    target.get()
                ));
                return refused(ClusterRefusal::TargetBehind);
            }
        }
        if !caught_up(&barrier, hold, lease).await {
            #[cfg(feature = "test-fixtures")]
            control_plane_host::fixture::observe(&format!("switchover-behind\t{}", target.get()));
            return refused(ClusterRefusal::TargetBehind);
        }
        #[cfg(feature = "test-fixtures")]
        control_plane_host::fixture::wait_switchover_caught_up().await;
        match switchover_target(&plane, requested) {
            Ok(checked) if checked == (epoch, target, hold) => {}
            Ok(_) => return refused(ClusterRefusal::InProgress),
            Err(refusal) => return refused(refusal),
        }
    }
    // Step 2: admission closes before the drain; the hold parks new callers.
    admission.close_for_handoff(epoch);
    #[cfg(feature = "test-fixtures")]
    {
        control_plane_host::fixture::observe("switchover-hold");
        control_plane_host::fixture::switchover_drops_target_stream(target.get());
    }
    let route = control_plane_host::cutover_route();
    if let Some(route) = &route {
        route.gate().begin_hold();
        route.gate().wait_for_in_flight_drain().await;
    }
    let _hold = SwitchoverHold(route);
    // Steps 3 and 4: the record is written only once the target holds the
    // store's tail, which the writer checks again inside the transaction.
    // A retry from the record checks this target against it too.
    let deadline = riffdb_commit::seam_ports::now() + lease;
    let mut acknowledgements = barrier.acknowledgements.clone();
    let recorded = loop {
        let acknowledged = barrier
            .release_progress(&[hold])
            .and_then(|progress| progress.kth_follower_acknowledged(std::num::NonZeroU32::MIN));
        #[cfg(feature = "test-fixtures")]
        if acknowledged.is_some() {
            control_plane_host::fixture::switchover_edge("before-record");
        }
        let intent = riffdb_commit::ControlHandoffIntent::new(Box::new(move |tail| {
            acknowledged.is_some_and(|point| point.sequence() >= tail.sequence())
        }));
        let outcome = match executor.clone().reserve_capacity().await {
            Ok(capacity) => match capacity.submit_handoff(intent) {
                Ok(receipt) => receipt.completion().await.ok(),
                Err(_) => None,
            },
            Err(_) => None,
        };
        use riffdb_storage_api::ControlHandoffOutcomeV1 as Outcome;
        match outcome {
            Some(Outcome::Recorded(..)) => break true,
            Some(Outcome::Found(point)) => {
                if acknowledged.is_some_and(|ack| ack.sequence() >= point.sequence()) {
                    break true;
                }
            }
            Some(Outcome::Refused(_)) => {
                revert_handoff(&executor).await;
                return refused(ClusterRefusal::NotLeader);
            }
            Some(Outcome::TargetBehind | Outcome::Reverted | Outcome::Active) | None => {}
        }
        let now = riffdb_commit::seam_ports::now();
        if now >= deadline {
            break false;
        }
        let pause = SWITCHOVER_TICK.min(deadline - now);
        match acknowledgements.as_mut() {
            Some(watch) => {
                let _ = riffdb_commit::seam_ports::timeout(pause, watch.changed()).await;
            }
            None => riffdb_commit::seam_ports::sleep(pause).await,
        }
    };
    if !recorded {
        // Nothing was written unless an earlier attempt's outcome was
        // unknown; the revert makes the row `Active` either way.
        return if revert_handoff(&executor).await {
            refused(ClusterRefusal::TargetBehind)
        } else {
            Err(ClusterAdministrationPortError::Unavailable)
        };
    }
    #[cfg(feature = "test-fixtures")]
    control_plane_host::fixture::switchover_edge("after-record");
    // Step 5: admission is already closed (annex 4.7).
    #[cfg(feature = "test-fixtures")]
    let transfer_fails = control_plane_host::fixture::switchover_transfer_fails();
    #[cfg(not(feature = "test-fixtures"))]
    let transfer_fails = false;
    let transferred = !transfer_fails && plane.transfer_to(target).await.is_ok();
    #[cfg(feature = "test-fixtures")]
    if transferred {
        control_plane_host::fixture::switchover_edge("after-transfer");
    }
    // Step 6: the status once the target's designation is applied, or as it
    // stands after L.
    let deadline = riffdb_commit::seam_ports::now() + lease;
    while transferred
        && plane
            .applied()
            .designation
            .is_none_or(|designation| designation.node_id != target)
        && riffdb_commit::seam_ports::now() < deadline
    {
        riffdb_commit::seam_ports::sleep(SWITCHOVER_TICK).await;
    }
    // Amendment 5 item 1: a transfer that failed, or that left this node
    // leading its term with its own designation still the latest, is
    // reverted; the revert's authorization refuses once a later term or
    // designation has reached this node.
    let stranded = plane.leads_at(epoch)
        && plane
            .applied()
            .designation
            .is_some_and(|designation| designation.node_id == me && designation.epoch == epoch);
    if (!transferred || stranded) && revert_handoff(&executor).await {
        return Err(ClusterAdministrationPortError::Unavailable);
    }
    status_of(&plane)
        .map(ClusterResult::Status)
        .ok_or(ClusterAdministrationPortError::OutcomeUnknown)
}

/// Runs one change on `plane` to completion.
async fn change(
    plane: Arc<riffdb_replication::ControlPlane>,
    barrier: Arc<ReleaseBarrier>,
    change: ClusterChange,
    operator: ClusterOperator,
) -> Result<ClusterResult, ClusterAdministrationPortError> {
    let unknown =
        |node: Option<ControlNodeIdV1>| node.ok_or(ClusterAdministrationPortError::Unavailable);
    // The hold an added learner is registered under (ADR-0410 decision 4).
    let mut added_hold = None;
    let membership = match change {
        // Served before a plane is looked up; never reaches a running one.
        ClusterChange::Initialize(_) => {
            return Ok(ClusterResult::Refused(ClusterRefusal::AlreadyInitialised));
        }
        ClusterChange::SetPolicy(policy) => {
            return match plane.change_policy(policy_to(policy)).await {
                Ok(()) => status_of(&plane)
                    .map(ClusterResult::Status)
                    .ok_or(ClusterAdministrationPortError::OutcomeUnknown),
                Err(refusal) => policy_refusal(refusal)
                    .map(ClusterResult::Refused)
                    .ok_or(ClusterAdministrationPortError::OutcomeUnknown),
            };
        }
        ClusterChange::Promote {
            target,
            accept_loss,
        } => return promote(plane, target, accept_loss, operator).await,
        // Served before a barrier is taken; see `ClusterAdministration::change`.
        ClusterChange::RebootstrapMember(_) | ClusterChange::SwitchoverTo(_) => {
            return Err(ClusterAdministrationPortError::Unavailable);
        }
        ClusterChange::AddLearner {
            endpoint,
            tls_identity,
        } => {
            // ADR-0414 decision 1: the designated primary mints the new
            // member's node id and hold; no operator or joiner names them.
            let (node, hold) = control_plane_host::mint_member(&plane.applied().membership)
                .ok_or(ClusterAdministrationPortError::Unavailable)?;
            added_hold = riffdb_storage_api::ReplicationSourceHoldIdV1::new(hold);
            ControlMembershipChange::AddLearner {
                node,
                record: ControlMemberV1 {
                    endpoint,
                    tls_identity,
                    registration_hold: Some(hold),
                },
            }
        }
        ClusterChange::PromoteLearner(node_id) => {
            let node = unknown(node(node_id))?;
            if !barrier.learner_attached(&plane, node) {
                return Ok(ClusterResult::Refused(ClusterRefusal::LearnerBehind));
            }
            ControlMembershipChange::Promote { node }
        }
        ClusterChange::RemoveMember(node_id) => ControlMembershipChange::Remove {
            node: unknown(node(node_id))?,
        },
        ClusterChange::ReplaceVoter { voter, learner } => {
            let new = unknown(node(learner))?;
            if !barrier.learner_attached(&plane, new) {
                return Ok(ClusterResult::Refused(ClusterRefusal::LearnerBehind));
            }
            ControlMembershipChange::Replace {
                old: unknown(node(voter))?,
                new,
            }
        }
    };
    // ADR-0380 decision 13: track voter-changing membership operations (not
    // pure learner additions or removals) so no cutover proposal starts while
    // one is in flight.
    let _voter_change_guard = match &membership {
        ControlMembershipChange::Promote { .. } | ControlMembershipChange::Replace { .. } => {
            Some(control_plane_host::enter_membership_voter_change())
        }
        ControlMembershipChange::Remove { node }
            if plane
                .applied()
                .membership
                .configurations()
                .iter()
                .any(|voters| voters.contains(node)) =>
        {
            Some(control_plane_host::enter_membership_voter_change())
        }
        ControlMembershipChange::AddLearner { .. } | ControlMembershipChange::Remove { .. } => None,
    };
    match plane.change_membership(membership, barrier.as_ref()).await {
        Ok(_) => {
            // The primary registers the added learner before the change
            // answers, bounded by the quorum timeout; one still pending then
            // completes on the registrar's next round.
            // ADR-0414 decision 2: `member add` answers only once the hold
            // is registered; otherwise the outcome is unknown and the next
            // designation registers it (ADR-0410 decision 4).
            if let Some(hold) = added_hold
                && !control_plane_host::registered(hold, barrier.timeout).await
            {
                return Err(ClusterAdministrationPortError::OutcomeUnknown);
            }
            status_of(&plane)
                .map(ClusterResult::Status)
                .ok_or(ClusterAdministrationPortError::OutcomeUnknown)
        }
        Err(refusal) => membership_refusal(refusal)
            .map(ClusterResult::Refused)
            .ok_or(ClusterAdministrationPortError::OutcomeUnknown),
    }
}

impl ClusterAdministrationPort for ClusterAdministration {
    fn status(&self) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError> {
        let alias = self.alias.clone();
        Box::pin(async move {
            let _scope = alias.map(crate::seam_node_state::enter_database);
            let Some(plane) = control_plane_host::running() else {
                return Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured));
            };
            Ok(status_of(&plane).map_or(
                ClusterResult::Refused(ClusterRefusal::NotConfigured),
                ClusterResult::Status,
            ))
        })
    }

    fn change(
        &self,
        request: ClusterChange,
        operator: ClusterOperator,
    ) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError> {
        let alias = self.alias.clone();
        let _scope = alias.map(crate::seam_node_state::enter_database);
        // `cluster init` acts on a node that awaits it, which runs no plane;
        // on a node running one it is refused as already initialised.
        if let ClusterChange::Initialize(policy) = request {
            if control_plane_host::running().is_some() {
                return Box::pin(async {
                    Ok(ClusterResult::Refused(ClusterRefusal::AlreadyInitialised))
                });
            }
            let task = crate::seam_node_state::spawn_inheriting_database(initialise(
                Arc::clone(&self.initialiser),
                policy,
            ));
            return Box::pin(async move {
                task.await
                    .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
            });
        }
        let Some(plane) = control_plane_host::running() else {
            return Box::pin(async { Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured)) });
        };
        // The change runs to completion on its own task: dropping the
        // caller's wait never leaves a barrier open or a phase half-walked.
        if let ClusterChange::SwitchoverTo(target) = request {
            let task = crate::seam_node_state::spawn_inheriting_database(switchover(
                plane,
                Arc::clone(&self.barrier),
                self.executor.clone(),
                target,
            ));
            return Box::pin(async move {
                task.await
                    .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
            });
        }
        if let ClusterChange::RebootstrapMember(node_id) = request {
            let task = crate::seam_node_state::spawn_inheriting_database(rebootstrap(
                plane,
                self.executor.clone(),
                node_id,
                operator,
            ));
            return Box::pin(async move {
                task.await
                    .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
            });
        }
        let task = crate::seam_node_state::spawn_inheriting_database(change(
            plane,
            Arc::clone(&self.barrier),
            request,
            operator,
        ));
        Box::pin(async move {
            task.await
                .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
        })
    }
}

/// The cluster port of a follower graph on a node that hosts a control
/// plane. The service admits only `cluster promote` on a follower (ADR-0387
/// Amendment 3 item 6): the leader that serves it hosts no primary store.
/// Every other arm, and status, never reaches it and is refused here as not
/// configured, should it.
pub(crate) struct FollowerClusterAdministration {
    alias: Option<riffdb_types::DatabaseAlias>,
}

impl FollowerClusterAdministration {
    pub(crate) fn new() -> Self {
        Self {
            alias: crate::seam_node_state::active_database_alias(),
        }
    }
}

impl ClusterAdministrationPort for FollowerClusterAdministration {
    fn status(&self) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError> {
        Box::pin(async { Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured)) })
    }

    fn change(
        &self,
        request: ClusterChange,
        operator: ClusterOperator,
    ) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError> {
        let alias = self.alias.clone();
        let _scope = alias.clone().map(crate::seam_node_state::enter_database);
        // ADR-0387 Amendment 2 item 10: the designated primary, the leader,
        // serves `switchover`; a follower refuses it.
        if matches!(request, ClusterChange::SwitchoverTo(_)) {
            return Box::pin(async { Ok(ClusterResult::Refused(ClusterRefusal::NotLeader)) });
        }
        let ClusterChange::Promote {
            target,
            accept_loss,
        } = request
        else {
            return Box::pin(async { Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured)) });
        };
        let Some(plane) = control_plane_host::running() else {
            return Box::pin(async { Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured)) });
        };
        // Run to completion on its own task, as on a primary.
        let task = match alias {
            Some(db) => crate::seam_node_state::spawn_in_database(
                db,
                promote(plane, target, accept_loss, operator),
            ),
            None => riffdb_commit::seam_ports::spawn(promote(plane, target, accept_loss, operator)),
        };
        Box::pin(async move {
            task.await
                .map_err(|_| ClusterAdministrationPortError::OutcomeUnknown)?
        })
    }
}
