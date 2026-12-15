//! Operator membership and policy changes (ADR-0387 decision 8, annex 4.4,
//! 4.8 and 4.10): explicit `append_membership` phases, each appended only
//! after the previous one committed, with a new voter always a caught-up
//! learner first, the voter-drop barrier, and the acknowledgement range.
//!
//! Every refusal is decided before the first entry of a change is appended,
//! except the library's own in-progress answer between phases, which the
//! change retries within a bound. A refused change appends nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    ControlReplicationPolicyV1, MAX_CONTROL_MEMBERS_V1,
};
use riffdb_types::MAX_REPLICATION_VOTERS_V1;

use crate::control_plane::{ControlPlane, ControlPlaneError};

/// One operator membership change. None names an epoch, term, vote or
/// designation, and none forces membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlMembershipChange {
    /// `member add`: records a new member as a learner.
    AddLearner {
        /// The node id the joiner's control store minted.
        node: ControlNodeIdV1,
        /// Its endpoint, TLS identity and registration hold.
        record: ControlMemberV1,
    },
    /// `member promote`: a caught-up learner becomes a voter.
    Promote {
        /// The learner.
        node: ControlNodeIdV1,
    },
    /// `member remove`: a learner leaves, or a voter leaves behind the
    /// voter-drop barrier.
    Remove {
        /// The member.
        node: ControlNodeIdV1,
    },
    /// `member replace`: a caught-up learner takes a voter's place behind
    /// the voter-drop barrier.
    Replace {
        /// The voter that leaves.
        old: ControlNodeIdV1,
        /// The learner that takes its place.
        new: ControlNodeIdV1,
    },
}

/// Why a membership change was refused; membership is then unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlMembershipRefusal {
    /// This node does not lead the control plane.
    NotLeader,
    /// Another membership or policy change is in flight; retry.
    InProgress,
    /// The node is already a member.
    AlreadyMember,
    /// The TLS identity is already recorded for another member, or the
    /// record does not name the node over `https`.
    InvalidRecord,
    /// The node is not a member.
    UnknownMember,
    /// A new voter that is not a learner first (decision 8).
    NotLearner,
    /// The node is not a voter.
    NotVoter,
    /// The learner does not yet hold the leader's log.
    LearnerBehind,
    /// The change would remove the designated primary, which leaves only
    /// after a leadership transfer.
    RemovesDesignatedPrimary,
    /// A configuration the change creates puts the current epoch's K or the
    /// latest policy's K outside ceil(N/2) − 1 to N − 1.
    AcknowledgementOutOfRange,
    /// The change would exceed the voter or member limit.
    LimitExceeded,
    /// An open contract cutover could not be settled first (annex 4.10).
    CutoverUnsettled,
    /// The new configuration alone did not cover the barrier target in time
    /// (annex 4.4).
    BarrierNotCovered,
    /// The control plane stopped or failed.
    Unavailable,
}

impl std::fmt::Display for ControlMembershipRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotLeader => "this node does not lead the control plane",
            Self::InProgress => "a membership or policy change is in progress",
            Self::AlreadyMember => "the node is already a member",
            Self::InvalidRecord => "the member record is invalid or its identity is in use",
            Self::UnknownMember => "the node is not a member",
            Self::NotLearner => "a new voter must first join as a learner",
            Self::NotVoter => "the node is not a voter",
            Self::LearnerBehind => "the learner has not caught up",
            Self::RemovesDesignatedPrimary => "the designated primary cannot be removed",
            Self::AcknowledgementOutOfRange => {
                "the acknowledgement count would leave its range for the voters"
            }
            Self::LimitExceeded => "the voter or member limit would be exceeded",
            Self::CutoverUnsettled => "an open contract cutover was not settled",
            Self::BarrierNotCovered => "the new configuration did not cover the barrier target",
            Self::Unavailable => "the control plane is unavailable",
        })
    }
}

impl std::error::Error for ControlMembershipRefusal {}

/// Why a policy change was refused; the policy is then unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlPolicyRefusal {
    /// This node does not lead the control plane.
    NotLeader,
    /// A membership change is in flight (annex 4.8, WP-983's model rule).
    MembershipInProgress,
    /// A quorum policy whose K is 0, or a local policy naming a K.
    InvalidPolicy,
    /// K is outside ceil(N/2) − 1 to N − 1 for a voter configuration.
    AcknowledgementOutOfRange,
    /// The control plane stopped or failed.
    Unavailable,
}

impl std::fmt::Display for ControlPolicyRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotLeader => "this node does not lead the control plane",
            Self::MembershipInProgress => "a membership change is in progress",
            Self::InvalidPolicy => "the policy is invalid",
            Self::AcknowledgementOutOfRange => {
                "the acknowledgement count is out of range for the voters"
            }
            Self::Unavailable => "the control plane is unavailable",
        })
    }
}

impl std::error::Error for ControlPolicyRefusal {}

/// Why `cluster promote --target` was refused (ADR-0387 decision 12 and
/// Amendment 3); nothing was written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlPromotionRefusal {
    /// This node does not lead the control plane. When the target ranks
    /// highest and another node led, leadership was handed to the target,
    /// which now serves the command.
    NotLeader,
    /// The target is not a voter.
    NotVoter,
    /// A membership change is in flight.
    InProgress,
    /// This term already holds a designation of another node.
    Designated,
    /// Frontier reports from a majority of every voter configuration could
    /// not be collected in this term.
    NoMajority,
    /// Another reporter's frontier ranks above the target's.
    TargetNotFrontier,
    /// The promotion can lose a write acknowledged under local
    /// acknowledgement and the request does not accept it.
    LossNotAccepted,
    /// The control plane stopped or failed, or the designation was not
    /// confirmed; whether it was appended is unknown.
    Unavailable,
}

impl std::fmt::Display for ControlPromotionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotLeader => "this node does not lead the control plane",
            Self::NotVoter => "the target is not a voter",
            Self::InProgress => "a membership change is in progress",
            Self::Designated => "this term already holds a designation of another node",
            Self::NoMajority => "frontier reports from a majority could not be collected",
            Self::TargetNotFrontier => "another reporter's frontier ranks above the target's",
            Self::LossNotAccepted => "the promotion can lose an acknowledged write",
            Self::Unavailable => "the control plane is unavailable",
        })
    }
}

impl std::error::Error for ControlPromotionRefusal {}

/// The data plane's side of a membership change, on the primary.
pub trait ControlMembershipBarrier: Send + Sync {
    /// Annex 4.10: withdraws an open `Proposed` contract cutover and waits,
    /// bounded, for an `Activating` one to be quorum-acknowledged, before a
    /// voter configuration is appended or a barrier starts. False refuses.
    fn settle_cutover(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;

    /// Starts the barrier before a configuration that drops a voter: from
    /// now every release also needs the acknowledgement condition in
    /// `proposed`, and the target returned is the highest sequence
    /// quorum-acknowledged before this call. `None` refuses the change.
    fn begin(&self, proposed: &BTreeSet<ControlNodeIdV1>) -> Option<u64>;

    /// Waits, at most the quorum acknowledgement timeout, until `proposed`
    /// alone meets the acknowledgement condition (K + 1 holders among its
    /// voters, the primary only where it is one) at `target`.
    fn covered(
        &self,
        proposed: &BTreeSet<ControlNodeIdV1>,
        target: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;

    /// Ends the barrier; releases count the applied configurations alone.
    fn end(&self);
}

/// A barrier for a deployment whose releases count no acknowledgements:
/// nothing to settle, the target is trivially covered. Used where every
/// epoch is under local acknowledgement and no contract cutover exists.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoMembershipBarrier;

impl ControlMembershipBarrier for NoMembershipBarrier {
    fn settle_cutover(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { true })
    }
    fn begin(&self, _proposed: &BTreeSet<ControlNodeIdV1>) -> Option<u64> {
        Some(0)
    }
    fn covered(
        &self,
        _proposed: &BTreeSet<ControlNodeIdV1>,
        _target: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { true })
    }
    fn end(&self) {}
}

/// Whether `policy`'s K is in range for a configuration of `voters` voters:
/// ceil(N/2) − 1 to N − 1 under quorum acknowledgement (decision 8). Local
/// acknowledgement counts no K.
#[must_use]
pub fn acknowledgement_in_range(policy: &ControlReplicationPolicyV1, voters: usize) -> bool {
    match policy.mode {
        ControlAcknowledgementModeV1::Local => true,
        ControlAcknowledgementModeV1::Quorum => {
            let Ok(n) = u32::try_from(voters) else {
                return false;
            };
            let k = policy.acknowledgement_count;
            n >= 1 && k >= n.div_ceil(2).saturating_sub(1) && k < n
        }
    }
}

/// Whether `policy` is well formed: a quorum K is at least 1, a local
/// policy names none, and `auto_failover` only under quorum (decision 9).
#[must_use]
pub fn policy_well_formed(policy: &ControlReplicationPolicyV1) -> bool {
    match policy.mode {
        ControlAcknowledgementModeV1::Local => {
            policy.acknowledgement_count == 0 && !policy.auto_failover
        }
        ControlAcknowledgementModeV1::Quorum => policy.acknowledgement_count >= 1,
    }
}

/// Bound on one phase, from its first proposal until it is applied: an
/// earlier phase or the leader's first entry commits within a few
/// heartbeats, so a phase still open after this is refused as in progress.
const PHASE_BOUND: Duration = Duration::from_secs(10);

fn refusal(error: ControlPlaneError) -> ControlMembershipRefusal {
    match error {
        ControlPlaneError::NotLeader => ControlMembershipRefusal::NotLeader,
        ControlPlaneError::MembershipInProgress => ControlMembershipRefusal::InProgress,
        ControlPlaneError::InvalidMembership => ControlMembershipRefusal::NotLearner,
        _ => ControlMembershipRefusal::Unavailable,
    }
}

/// The phases a change walks after its checks, each a whole membership.
struct Plan {
    phases: Vec<ControlMembershipV1>,
    /// The voter configuration a voter-dropping change ends at, behind the
    /// barrier.
    barrier: Option<BTreeSet<ControlNodeIdV1>>,
    /// Whether a voter configuration is appended (annex 4.10).
    voters_change: bool,
}

impl ControlPlane {
    /// Applies one operator membership change on the leader as explicit
    /// phases (decision 8, annex 4.4): adding a voter needs no barrier;
    /// dropping one starts `barrier`, waits for the new configuration alone
    /// to cover its target, and only then appends the joint entry. Returns
    /// the membership the change ended at.
    pub async fn change_membership(
        &self,
        change: ControlMembershipChange,
        barrier: &dyn ControlMembershipBarrier,
    ) -> Result<ControlMembershipV1, ControlMembershipRefusal> {
        let _change = self
            .changes
            .try_lock()
            .map_err(|_| ControlMembershipRefusal::InProgress)?;
        if !self.is_leader() {
            return Err(ControlMembershipRefusal::NotLeader);
        }
        if !self.binding.membership_committed() {
            return Err(ControlMembershipRefusal::InProgress);
        }
        let view = self.membership().map_err(refusal)?;
        let current = self.binding_membership_record(&view)?;
        if current.configurations().len() != 1 {
            return Err(ControlMembershipRefusal::InProgress);
        }
        let plan = self.plan(&current, change)?;
        if plan.voters_change && !barrier.settle_cutover().await {
            return Err(ControlMembershipRefusal::CutoverUnsettled);
        }
        let ended = plan.phases.last().cloned().unwrap_or(current);
        let Some(proposed) = plan.barrier else {
            for phase in plan.phases {
                self.append_phase(phase).await?;
            }
            return Ok(ended);
        };
        // Annex 4.4: from here every release counts both configurations;
        // nothing is appended until the new one alone covers the target.
        let Some(target) = barrier.begin(&proposed) else {
            barrier.end();
            return Err(ControlMembershipRefusal::BarrierNotCovered);
        };
        if !barrier.covered(&proposed, target).await {
            barrier.end();
            return Err(ControlMembershipRefusal::BarrierNotCovered);
        }
        let mut result = Ok(());
        for phase in plan.phases {
            result = self.append_phase(phase).await;
            if result.is_err() {
                break;
            }
        }
        // From the joint entry on, the applied configurations carry both;
        // a failure between phases leaves the library's joint state, which
        // counts both configurations too.
        barrier.end();
        result.map(|()| ended)
    }

    /// Appends a replication policy on the leader (annex 4.8): refused while
    /// a membership change is in flight, for a quorum K of 0, and unless K
    /// is in range for every voter configuration. It governs from the next
    /// designation.
    pub async fn change_policy(
        &self,
        policy: ControlReplicationPolicyV1,
    ) -> Result<(), ControlPolicyRefusal> {
        let _change = self
            .changes
            .try_lock()
            .map_err(|_| ControlPolicyRefusal::MembershipInProgress)?;
        if !policy_well_formed(&policy) {
            return Err(ControlPolicyRefusal::InvalidPolicy);
        }
        if !self.is_leader() {
            return Err(ControlPolicyRefusal::NotLeader);
        }
        if !self.binding.membership_committed() {
            return Err(ControlPolicyRefusal::MembershipInProgress);
        }
        let view = self
            .membership()
            .map_err(|_| ControlPolicyRefusal::Unavailable)?;
        if view.is_joint() {
            return Err(ControlPolicyRefusal::MembershipInProgress);
        }
        let voters = view.voters().len();
        if !acknowledgement_in_range(&policy, voters) {
            return Err(ControlPolicyRefusal::AcknowledgementOutOfRange);
        }
        self.binding
            .propose_policy(policy)
            .await
            .map_err(|error| match error {
                ControlPlaneError::NotLeader => ControlPolicyRefusal::NotLeader,
                _ => ControlPolicyRefusal::Unavailable,
            })
    }

    /// `cluster promote --target` (ADR-0387 decision 12 and Amendment 3):
    /// on the leader, designates `target`, which must rank highest among
    /// the frontier reports of a live majority, recording accepted loss only
    /// when the `Fork` can discard an epoch designated under local
    /// acknowledgement that the previous primary's report does not cover.
    /// A leader other than the target transfers leadership to it and
    /// answers [`ControlPromotionRefusal::NotLeader`]. A `Fork` this node
    /// promotes on names `operator` in its attempt receipt (Amendment 3
    /// item 6).
    pub async fn promote(
        &self,
        target: ControlNodeIdV1,
        accept_loss: bool,
        operator: crate::ControlPromotionInitiator,
    ) -> Result<(), ControlPromotionRefusal> {
        let _change = self
            .changes
            .try_lock()
            .map_err(|_| ControlPromotionRefusal::InProgress)?;
        if !self.is_leader() {
            return Err(ControlPromotionRefusal::NotLeader);
        }
        if !self.binding.membership_committed() {
            return Err(ControlPromotionRefusal::InProgress);
        }
        let view = self
            .membership()
            .map_err(|_| ControlPromotionRefusal::Unavailable)?;
        if view.is_joint() {
            return Err(ControlPromotionRefusal::InProgress);
        }
        if !view.voters().contains(&target) {
            return Err(ControlPromotionRefusal::NotVoter);
        }
        let designee = self
            .designee()
            .ok_or(ControlPromotionRefusal::Unavailable)?;
        self.binding
            .promote_operator(designee.as_ref(), target, accept_loss, operator)
            .await
    }

    fn binding_membership_record(
        &self,
        view: &crate::ControlMembershipView,
    ) -> Result<ControlMembershipV1, ControlMembershipRefusal> {
        let configurations = if view.is_joint() {
            return Err(ControlMembershipRefusal::InProgress);
        } else {
            vec![view.voters()]
        };
        ControlMembershipV1::new(configurations, view.members().clone())
            .map_err(|_| ControlMembershipRefusal::Unavailable)
    }

    /// Decides every refusal and the phases of `change` over `current`.
    fn plan(
        &self,
        current: &ControlMembershipV1,
        change: ControlMembershipChange,
    ) -> Result<Plan, ControlMembershipRefusal> {
        let voters = current
            .configurations()
            .first()
            .cloned()
            .unwrap_or_default();
        let members = current.members().clone();
        let applied = self.applied();
        let designated = applied.designation.map(|designation| designation.node_id);
        // Decision 8: the current epoch's K and the latest policy's K.
        let policies = [
            applied.designation.map(|designation| designation.policy),
            applied.policy,
        ];
        let in_range = |configuration: &BTreeSet<ControlNodeIdV1>| {
            policies
                .iter()
                .flatten()
                .all(|policy| acknowledgement_in_range(policy, configuration.len()))
        };
        let membership =
            |configurations: Vec<BTreeSet<ControlNodeIdV1>>,
             members: &BTreeMap<ControlNodeIdV1, ControlMemberV1>| {
                ControlMembershipV1::new(configurations, members.clone())
                    .map_err(|_| ControlMembershipRefusal::LimitExceeded)
            };
        match change {
            ControlMembershipChange::AddLearner { node, record } => {
                if members.contains_key(&node) {
                    return Err(ControlMembershipRefusal::AlreadyMember);
                }
                if members
                    .values()
                    .any(|member| member.tls_identity == record.tls_identity)
                    || record.tls_identity.is_empty()
                    || !record.endpoint.starts_with("https://")
                {
                    return Err(ControlMembershipRefusal::InvalidRecord);
                }
                if members.len() >= MAX_CONTROL_MEMBERS_V1 {
                    return Err(ControlMembershipRefusal::LimitExceeded);
                }
                let mut added = members;
                added.insert(node, record);
                Ok(Plan {
                    phases: vec![membership(vec![voters], &added)?],
                    barrier: None,
                    voters_change: false,
                })
            }
            ControlMembershipChange::Promote { node } => {
                if !members.contains_key(&node) {
                    return Err(ControlMembershipRefusal::UnknownMember);
                }
                if voters.contains(&node) {
                    return Err(ControlMembershipRefusal::AlreadyMember);
                }
                if voters.len() >= MAX_REPLICATION_VOTERS_V1 {
                    return Err(ControlMembershipRefusal::LimitExceeded);
                }
                let mut grown = voters.clone();
                grown.insert(node);
                if !in_range(&grown) {
                    return Err(ControlMembershipRefusal::AcknowledgementOutOfRange);
                }
                if !self.binding.member_caught_up(node) {
                    return Err(ControlMembershipRefusal::LearnerBehind);
                }
                Ok(Plan {
                    phases: vec![
                        membership(vec![voters, grown.clone()], &members)?,
                        membership(vec![grown], &members)?,
                    ],
                    barrier: None,
                    voters_change: true,
                })
            }
            ControlMembershipChange::Remove { node } => {
                if !members.contains_key(&node) {
                    return Err(ControlMembershipRefusal::UnknownMember);
                }
                if designated == Some(node) {
                    return Err(ControlMembershipRefusal::RemovesDesignatedPrimary);
                }
                let mut remaining = members.clone();
                remaining.remove(&node);
                if !voters.contains(&node) {
                    return Ok(Plan {
                        phases: vec![membership(vec![voters], &remaining)?],
                        barrier: None,
                        voters_change: false,
                    });
                }
                let mut shrunk = voters.clone();
                shrunk.remove(&node);
                if shrunk.is_empty() {
                    return Err(ControlMembershipRefusal::RemovesDesignatedPrimary);
                }
                if !in_range(&shrunk) {
                    return Err(ControlMembershipRefusal::AcknowledgementOutOfRange);
                }
                Ok(Plan {
                    phases: vec![
                        membership(vec![voters, shrunk.clone()], &members)?,
                        membership(vec![shrunk.clone()], &remaining)?,
                    ],
                    barrier: Some(shrunk),
                    voters_change: true,
                })
            }
            ControlMembershipChange::Replace { old, new } => {
                if !members.contains_key(&old) || !members.contains_key(&new) {
                    return Err(ControlMembershipRefusal::UnknownMember);
                }
                if !voters.contains(&old) {
                    return Err(ControlMembershipRefusal::NotVoter);
                }
                if voters.contains(&new) {
                    return Err(ControlMembershipRefusal::AlreadyMember);
                }
                if designated == Some(old) {
                    return Err(ControlMembershipRefusal::RemovesDesignatedPrimary);
                }
                let mut replaced = voters.clone();
                replaced.remove(&old);
                replaced.insert(new);
                if !in_range(&replaced) {
                    return Err(ControlMembershipRefusal::AcknowledgementOutOfRange);
                }
                if !self.binding.member_caught_up(new) {
                    return Err(ControlMembershipRefusal::LearnerBehind);
                }
                let mut remaining = members.clone();
                remaining.remove(&old);
                Ok(Plan {
                    phases: vec![
                        membership(vec![voters, replaced.clone()], &members)?,
                        membership(vec![replaced.clone()], &remaining)?,
                    ],
                    barrier: Some(replaced),
                    voters_change: true,
                })
            }
        }
    }

    /// Appends one phase, retrying within a bound while the previous one
    /// commits.
    async fn append_phase(
        &self,
        phase: ControlMembershipV1,
    ) -> Result<(), ControlMembershipRefusal> {
        let deadline = riffdb_commit::seam_ports::now() + PHASE_BOUND;
        loop {
            let remaining = deadline.saturating_duration_since(riffdb_commit::seam_ports::now());
            if remaining.is_zero() {
                return Err(ControlMembershipRefusal::InProgress);
            }
            match self.binding.propose_membership(phase.clone()).await {
                Ok(()) => return self.phase_committed(deadline).await,
                // The previous phase, or the leader's blank entry, has not
                // committed yet: wait for the library's next progress.
                Err(ControlPlaneError::MembershipInProgress) => {
                    if !self.binding.wait_metrics_change(remaining).await {
                        return Err(ControlMembershipRefusal::InProgress);
                    }
                }
                Err(error) => return Err(refusal(error)),
            }
        }
    }

    /// Waits, until `deadline`, on the library's applied-index
    /// notifications until the appended phase is applied on the leader, so
    /// the next phase, and the operator's next change, starts from it.
    async fn phase_committed(
        &self,
        deadline: riffdb_commit::seam_ports::SeamInstant,
    ) -> Result<(), ControlMembershipRefusal> {
        let remaining = deadline.saturating_duration_since(riffdb_commit::seam_ports::now());
        if self.binding.wait_membership_committed(remaining).await {
            return Ok(());
        }
        Err(if self.is_leader() {
            ControlMembershipRefusal::InProgress
        } else {
            ControlMembershipRefusal::NotLeader
        })
    }
}
