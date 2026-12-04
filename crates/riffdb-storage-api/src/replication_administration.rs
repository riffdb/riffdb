//! Checked follower lifecycle receipt values. These are evidence shapes, never
//! authorization, ancestry, durability, acknowledgement or release capabilities.
#[path = "replication_administration_request.rs"]
mod request;
pub use request::ReplicationAdministrationRequestV1;
#[path = "replication_administration_transaction.rs"]
mod transaction;
pub use transaction::*;
#[path = "replication_registration_maintenance.rs"]
mod maintenance;
pub use maintenance::*;
#[path = "replication_control_registration.rs"]
mod control_registration;
pub use control_registration::*;

use crate::{
    AuditPrincipalV1, ChangelogHistoryPointV3 as Point, ChangelogTransactionSequence,
    FollowerRegistrationPhaseV1 as Phase, ReplicationSourceHoldKindV1 as Kind,
    ReplicationSourceHoldV1 as Hold, ReplicationSourceHoldV2 as Policy, StorageValueError as Error,
};
use riffdb_types::{
    AdministrationSequence, ApprovalId, ReplicationFollowerAuditTargetV1, RequestId, Timestamp,
};

/// The two accepted generations of source-hold evidence; neither grants authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicationSourceHoldStateV1 {
    /// Frozen unregistered hold, also used by archive and bootstrap owners.
    Legacy(Hold),
    /// Audited follower registration policy, including retired tombstones.
    Registered(Policy),
}

/// Closed actions in the accepted replication administration receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicationAdministrationActionV1 {
    /// Register a fresh identity or preserve a legacy follower's exact fence.
    RegisterFollower,
    /// Explicitly retire one exact live generation.
    RetireFollower,
    /// Continue a previously authorized configured expiry after degradation.
    ExpireFollower,
    /// A `Fork` designee's receipt for the suffix a member past its fork point
    /// discards (ADR-0410 Amendment 8 decision 3). The member's registration
    /// is its target and its hold is unchanged.
    DiscardSuffix,
    /// `riffdb follower rebootstrap`'s accepted-loss permission (ADR-0410
    /// Amendment 8 decision 10.1). The member's registration is its target
    /// and its hold is unchanged.
    PermitAcceptedLoss,
}

/// The suffix one member past its fork point discards (ADR-0410 Amendment 8
/// decision 3): its node, the predecessor incarnation P its designee's
/// minting fact names and its open's lineage epoch, the fork point T, and the
/// range T + 1 through the range end. The range's first digest is T's history
/// hash and its last and chained digest the range end's, which V3 history
/// hashes chain to T. Construction grants no authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredSuffixDiscardV1 {
    node_id: std::num::NonZeroU64,
    predecessor_incarnation: std::num::NonZeroU64,
    lineage_epoch: riffdb_types::LeadershipEpochV1,
    fork_point: Point,
    range_end: Point,
    accepted_loss: bool,
}

impl StoredSuffixDiscardV1 {
    /// Checks that the range is not empty: the range end lies past the fork
    /// point.
    pub fn new(
        node_id: std::num::NonZeroU64,
        predecessor_incarnation: std::num::NonZeroU64,
        lineage_epoch: riffdb_types::LeadershipEpochV1,
        fork_point: Point,
        range_end: Point,
        accepted_loss: bool,
    ) -> Result<Self, Error> {
        if range_end.sequence() <= fork_point.sequence() {
            return Err(Error::InvalidShape);
        }
        Ok(Self {
            node_id,
            predecessor_incarnation,
            lineage_epoch,
            fork_point,
            range_end,
            accepted_loss,
        })
    }
    /// The member's control-plane node id.
    #[must_use]
    pub const fn node_id(&self) -> std::num::NonZeroU64 {
        self.node_id
    }
    /// The predecessor incarnation P its designee's minting fact names.
    #[must_use]
    pub const fn predecessor_incarnation(&self) -> std::num::NonZeroU64 {
        self.predecessor_incarnation
    }
    /// The open's lineage epoch.
    #[must_use]
    pub const fn lineage_epoch(&self) -> riffdb_types::LeadershipEpochV1 {
        self.lineage_epoch
    }
    /// The fork point T, from the minting fact: the range's first digest.
    #[must_use]
    pub const fn fork_point(&self) -> Point {
        self.fork_point
    }
    /// The open's own point: the range's last and chained digest.
    #[must_use]
    pub const fn range_end(&self) -> Point {
        self.range_end
    }
    /// Whether the discard is an accepted loss (`riffdb follower
    /// rebootstrap`, Amendment 8 decision 10); false under quorum.
    #[must_use]
    pub const fn accepted_loss(&self) -> bool {
        self.accepted_loss
    }
    /// Whether `other` discards the same range: the same node, predecessor
    /// incarnation and range end, sequence and hash (decision 3's
    /// idempotency key).
    #[must_use]
    pub fn same_receipt_key(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.predecessor_incarnation == other.predecessor_incarnation
            && self.range_end.sequence() == other.range_end.sequence()
            && self.range_end.history_hash() == other.range_end.history_hash()
    }
}

/// Explicit invocation or the original registration's expiry provenance.
#[derive(Clone, Eq, PartialEq)]
pub enum ReplicationAdministrationOriginV1 {
    /// The service supplies checked current authority; the value cannot prove it.
    Explicit {
        /// Exact invocation identity used for replay.
        request_id: RequestId,
        /// Authenticated principal and the authorized capability revision.
        principal: AuditPrincipalV1,
        /// Approval checked by the service, where required.
        approval_id: Option<ApprovalId>,
    },
    /// No new authenticated invocation is invented for internal expiry.
    ConfiguredExpiry {
        /// Original authorized registration's administration receipt sequence.
        registration: AdministrationSequence,
    },
    /// A new primary's registration of a member's or learner's membership
    /// hold, authorized by its applied designation, vote and membership, never
    /// by a capability (ADR-0410 decision 4 and Amendment 1). Its ingress is
    /// `ControlPlane`.
    ControlPlane {
        /// The fixed service principal `riffdb-control-plane`, actor kind
        /// `Service`, with a capability id minted per registration.
        principal: AuditPrincipalV1,
        /// The designation's epoch, which is the store's epoch at the write.
        designation_epoch: riffdb_types::LeadershipEpochV1,
    },
}
impl std::fmt::Debug for ReplicationAdministrationOriginV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationAdministrationOriginV1([redacted])")
    }
}

/// Complete bounded administration receipt. The owner additionally validates
/// current authorization, exact stored before-image, original receipt and history
/// ancestry, and atomically persists the receipt, hold and V3 transaction.
#[derive(Clone, Eq, PartialEq)]
pub struct StoredReplicationAdministrationV1 {
    administration_sequence: AdministrationSequence,
    timestamp: Timestamp,
    action: ReplicationAdministrationActionV1,
    target: ReplicationFollowerAuditTargetV1,
    before: Option<ReplicationSourceHoldStateV1>,
    after: Policy,
    observed: Point,
    origin: ReplicationAdministrationOriginV1,
    suffix_discard: Option<StoredSuffixDiscardV1>,
    accepted_loss_permission: Option<crate::AcceptedLossPermissionV1>,
}
impl StoredReplicationAdministrationV1 {
    /// Checks an accepted-loss permission record (ADR-0410 Amendment 8
    /// decision 10.1) without granting permission to write it: the target is
    /// the member's live registration at the store's lineage, before and
    /// after are its hold, unchanged, the origin is the operator's explicit
    /// request, the permission names the target's epoch, and the
    /// administration sequence immediately follows the drained source
    /// predecessor.
    #[allow(clippy::too_many_arguments)]
    pub fn new_accepted_loss_permission(
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        target: ReplicationFollowerAuditTargetV1,
        registration: Policy,
        observed: Point,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        permission: crate::AcceptedLossPermissionV1,
    ) -> Result<Self, Error> {
        let hold = registration.hold();
        let lineage = hold.lineage();
        if target.database_id() != lineage.database_id()
            || target.history_incarnation() != lineage.history_incarnation()
            || target.leadership_epoch() < lineage.leadership_epoch()
            || target.hold_id() != hold.id()
            || next_administration(observed)? != administration_sequence
            || observed.sequence().checked_next().is_none()
            || !hold.fence().precedes_or_equals(observed)
            || !registration.registered_at().precedes_or_equals(observed)
        {
            return Err(Error::IdentityMismatch);
        }
        if permission.primary_epoch() != target.leadership_epoch()
            || registration.phase() == Phase::Retired
            || permission
                .predecessor_incarnation()
                .is_some_and(|incarnation| incarnation.get() >= target.history_incarnation())
        {
            return Err(Error::InvalidShape);
        }
        Ok(Self {
            administration_sequence,
            timestamp,
            action: ReplicationAdministrationActionV1::PermitAcceptedLoss,
            target,
            before: Some(ReplicationSourceHoldStateV1::Registered(registration)),
            after: registration,
            observed,
            origin: ReplicationAdministrationOriginV1::Explicit {
                request_id,
                principal,
                approval_id: None,
            },
            suffix_discard: None,
            accepted_loss_permission: Some(permission),
        })
    }

    /// The permission, exactly for
    /// [`ReplicationAdministrationActionV1::PermitAcceptedLoss`].
    #[must_use]
    pub const fn accepted_loss_permission(&self) -> Option<&crate::AcceptedLossPermissionV1> {
        self.accepted_loss_permission.as_ref()
    }

    /// Checks a `Fork` designee's suffix receipt (ADR-0410 Amendment 8
    /// decision 3) without granting permission to write it: the target is the
    /// member's live registration at the store's lineage, before and after
    /// are its hold, unchanged, the origin is the control plane at the
    /// target's epoch, and the administration sequence immediately follows
    /// the drained source predecessor.
    #[allow(clippy::too_many_arguments)]
    pub fn new_suffix_discard(
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        target: ReplicationFollowerAuditTargetV1,
        registration: Policy,
        observed: Point,
        principal: AuditPrincipalV1,
        designation_epoch: riffdb_types::LeadershipEpochV1,
        discard: StoredSuffixDiscardV1,
    ) -> Result<Self, Error> {
        let hold = registration.hold();
        let lineage = hold.lineage();
        if target.database_id() != lineage.database_id()
            || target.history_incarnation() != lineage.history_incarnation()
            || target.leadership_epoch() < lineage.leadership_epoch()
            || target.hold_id() != hold.id()
            || next_administration(observed)? != administration_sequence
            || observed.sequence().checked_next().is_none()
            || !hold.fence().precedes_or_equals(observed)
            || !registration.registered_at().precedes_or_equals(observed)
        {
            return Err(Error::IdentityMismatch);
        }
        if principal.actor_kind() != riffdb_types::ActorKind::Service
            || designation_epoch != target.leadership_epoch()
            || registration.phase() == Phase::Retired
            || discard.predecessor_incarnation().get() >= target.history_incarnation()
        {
            return Err(Error::InvalidShape);
        }
        Ok(Self {
            administration_sequence,
            timestamp,
            action: ReplicationAdministrationActionV1::DiscardSuffix,
            target,
            before: Some(ReplicationSourceHoldStateV1::Registered(registration)),
            after: registration,
            observed,
            origin: ReplicationAdministrationOriginV1::ControlPlane {
                principal,
                designation_epoch,
            },
            suffix_discard: Some(discard),
            accepted_loss_permission: None,
        })
    }

    /// The discarded suffix, exactly for [`ReplicationAdministrationActionV1::DiscardSuffix`].
    #[must_use]
    pub const fn suffix_discard(&self) -> Option<&StoredSuffixDiscardV1> {
        self.suffix_discard.as_ref()
    }

    /// Checks an exact service-success link without granting mutation authority.
    /// Replays may have a new request identity, but never another target or action.
    #[must_use]
    pub fn matches_service_result(
        &self,
        operation: riffdb_types::ServiceOperationV1,
        targets: &riffdb_types::ServiceAuditTargetsV1,
    ) -> bool {
        use riffdb_types::{ServiceAuditTargetV1, ServiceOperationV1};
        matches!(
            (operation, self.action),
            (
                ServiceOperationV1::RegisterFollower,
                ReplicationAdministrationActionV1::RegisterFollower
            ) | (
                ServiceOperationV1::RetireFollower,
                ReplicationAdministrationActionV1::RetireFollower
            )
        ) && matches!(targets.as_slice(), [ServiceAuditTargetV1::ReplicationFollower(target)] if *target == self.target)
    }

    /// Checks a complete transition without granting permission to perform it.
    /// The administration sequence must immediately follow the drained source
    /// predecessor. Exact retries return the old receipt instead of a new value.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        action: ReplicationAdministrationActionV1,
        target: ReplicationFollowerAuditTargetV1,
        before: Option<ReplicationSourceHoldStateV1>,
        after: Policy,
        observed: Point,
        origin: ReplicationAdministrationOriginV1,
    ) -> Result<Self, Error> {
        use ReplicationAdministrationActionV1 as Action;
        use ReplicationAdministrationOriginV1 as Origin;
        use ReplicationSourceHoldStateV1 as State;
        let hold = after.hold();
        let lineage = hold.lineage();
        // An operator retirement names the source's epoch when it is written;
        // a hold registered before an epoch step keeps its lineage, which the
        // source's continues (ADR-0403 decision 1), so a retirement target's
        // epoch is the hold's or above it, and the writer checks it against
        // the source. Registration and expiry name the hold's own epoch.
        let epoch_admitted = if action == Action::RetireFollower {
            target.leadership_epoch() >= lineage.leadership_epoch()
        } else {
            target.leadership_epoch() == lineage.leadership_epoch()
        };
        if target.database_id() != lineage.database_id()
            || target.history_incarnation() != lineage.history_incarnation()
            || !epoch_admitted
            || target.hold_id() != hold.id()
            || next_administration(observed)? != administration_sequence
            || observed.sequence().checked_next().is_none()
            || !hold.fence().precedes_or_equals(observed)
            || !after.registered_at().precedes_or_equals(observed)
            || after
                .degraded_at()
                .is_some_and(|p| !p.precedes_or_equals(observed))
        {
            return Err(Error::IdentityMismatch);
        }
        match (action, before, &origin) {
            (
                Action::RegisterFollower,
                None,
                Origin::ControlPlane {
                    principal,
                    designation_epoch,
                },
            ) => {
                // Registered at the store's own lineage at the designation's
                // epoch, attached with the hold at or below the observed
                // predecessor (the store's anchor, or the predecessor itself
                // for a learner that still bootstraps).
                if principal.actor_kind() != riffdb_types::ActorKind::Service
                    || *designation_epoch != lineage.leadership_epoch()
                    || after.registered_at() != observed
                    || after.degraded_at().is_some()
                    || after.expires_at().is_some()
                {
                    return Err(Error::InvalidShape);
                }
                match after.phase() {
                    Phase::Attached => {}
                    Phase::AwaitingBootstrap if hold.fence() == observed => {}
                    _ => return Err(Error::InvalidShape),
                }
            }
            (Action::RegisterFollower, prior, Origin::Explicit { .. }) => {
                if after.registered_at() != observed || after.degraded_at().is_some() {
                    return Err(Error::InvalidShape);
                }
                match prior {
                    None if after.phase() == Phase::AwaitingBootstrap
                        && hold.fence() == observed => {}
                    Some(State::Legacy(prior))
                        if prior.kind() == Kind::FollowerAcknowledgement
                            && prior == hold
                            && after.phase() == Phase::Attached => {}
                    _ => return Err(Error::InvalidShape),
                }
            }
            (
                Action::RetireFollower | Action::ExpireFollower,
                Some(State::Registered(prior)),
                _,
            ) => {
                if prior.phase() == Phase::Retired
                    || after.phase() != Phase::Retired
                    || prior.hold() != hold
                    || prior.registered_at() != after.registered_at()
                    || prior.budget() != after.budget()
                    || prior.expires_at() != after.expires_at()
                    || prior.degraded_at() != after.degraded_at()
                    || prior.generation() > observed.sequence()
                    || next_administration(prior.registered_at())? >= administration_sequence
                {
                    return Err(Error::InvalidShape);
                }
                match (action, &origin) {
                    (Action::RetireFollower, Origin::Explicit { .. }) => {}
                    (Action::ExpireFollower, Origin::ConfiguredExpiry { registration }) => {
                        let expiry = prior.expires_at().ok_or(Error::InvalidShape)?;
                        if prior.degraded_at().is_none()
                            || observed
                                .frontier()
                                .application()
                                .is_none_or(|head| head < expiry)
                            || next_administration(prior.registered_at())? != *registration
                            || *registration >= administration_sequence
                        {
                            return Err(Error::InvalidShape);
                        }
                    }
                    _ => return Err(Error::InvalidShape),
                }
            }
            _ => return Err(Error::InvalidShape),
        }
        Ok(Self {
            administration_sequence,
            timestamp,
            action,
            target,
            before,
            after,
            observed,
            origin,
            suffix_discard: None,
            accepted_loss_permission: None,
        })
    }
    /// Coordinator-assigned administration sequence, not a caller-selected result.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// Coordinator timestamp, never a source of deterministic runtime time.
    #[must_use]
    pub const fn timestamp(&self) -> Timestamp {
        self.timestamp
    }
    /// Exact closed lifecycle action.
    #[must_use]
    pub const fn action(&self) -> ReplicationAdministrationActionV1 {
        self.action
    }
    /// Request-selected, lineage-scoped follower identity.
    #[must_use]
    pub const fn target(&self) -> ReplicationFollowerAuditTargetV1 {
        self.target
    }
    /// Exact immutable physical registration generation.
    #[must_use]
    pub const fn generation(&self) -> ChangelogTransactionSequence {
        self.after.generation()
    }
    /// Absent, frozen legacy or checked registered before-image.
    #[must_use]
    pub const fn before(&self) -> Option<ReplicationSourceHoldStateV1> {
        self.before
    }
    /// Exact post-transition policy; retirement preserves all policy fields.
    #[must_use]
    pub const fn after(&self) -> Policy {
        self.after
    }
    /// Drained source predecessor; storage must additionally prove its ancestry.
    #[must_use]
    pub const fn observed(&self) -> Point {
        self.observed
    }
    /// Explicit authenticated invocation or prior authorization's continuation.
    #[must_use]
    pub const fn origin(&self) -> &ReplicationAdministrationOriginV1 {
        &self.origin
    }
}
impl std::fmt::Debug for StoredReplicationAdministrationV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoredReplicationAdministrationV1([redacted])")
    }
}
fn next_administration(point: Point) -> Result<AdministrationSequence, Error> {
    point
        .frontier()
        .administration()
        .map_or(0, |s| s.get())
        .checked_add(1)
        .and_then(AdministrationSequence::new)
        .ok_or(Error::InvalidShape)
}
