//! A new primary's control-plane registration of a member's or learner's
//! membership hold (ADR-0410 decision 4 and Amendment 1). It is authorized by
//! the node's applied control state, never by a capability: the coordinator
//! asks its control-plane authority inside the one write transaction that
//! writes the registration, and no request, configuration value or public RPC
//! carries one.
use crate::{
    AuditPrincipalV1, FollowerHoldBudget, StorageError, StoredReplicationAdministrationV1,
};
use riffdb_types::{LeadershipEpochV1, ReplicationSourceHoldIdV1, Timestamp};

/// Where a control-plane registration places its hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRegistrationPlacementV1 {
    /// At the store's anchor, attached: a member or learner of the history
    /// before this primary's designation, which resumes from the anchor
    /// without a bootstrap.
    Anchor,
    /// At the store's tail, awaiting its bootstrap, as an operator
    /// registration places it: a learner added under this primary, which has
    /// no history yet.
    Bootstrap,
}

/// One control-plane registration; construction grants no authority.
#[derive(Clone, Eq, PartialEq)]
pub struct ControlRegistrationRequestV1 {
    hold: ReplicationSourceHoldIdV1,
    placement: ControlRegistrationPlacementV1,
    budget: FollowerHoldBudget,
    principal: AuditPrincipalV1,
}

impl ControlRegistrationRequestV1 {
    /// Registers `hold` with `placement` and `budget` under `principal`.
    #[must_use]
    pub const fn new(
        hold: ReplicationSourceHoldIdV1,
        placement: ControlRegistrationPlacementV1,
        budget: FollowerHoldBudget,
        principal: AuditPrincipalV1,
    ) -> Self {
        Self {
            hold,
            placement,
            budget,
            principal,
        }
    }
    /// The membership hold registered.
    #[must_use]
    pub const fn hold(&self) -> ReplicationSourceHoldIdV1 {
        self.hold
    }
    /// Where its hold is placed.
    #[must_use]
    pub const fn placement(&self) -> ControlRegistrationPlacementV1 {
        self.placement
    }
    /// Its hold's sequence allowance.
    #[must_use]
    pub const fn budget(&self) -> FollowerHoldBudget {
        self.budget
    }
    /// The fixed service principal the audit record names.
    #[must_use]
    pub const fn principal(&self) -> &AuditPrincipalV1 {
        &self.principal
    }
}

impl std::fmt::Debug for ControlRegistrationRequestV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ControlRegistrationRequestV1([REDACTED])")
    }
}

/// Why a control-plane registration wrote nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRegistrationRefusalV1 {
    /// The control plane did not authorize it at the store's epoch:
    /// `control_registration_refused`.
    NotAuthorized,
    /// The hold id names a retired registration, a frozen legacy hold, or a
    /// registration of another lineage.
    Conflict,
    /// The bounded source hold set is full.
    CapacityExhausted,
    /// An accepted-loss suffix receipt that no outstanding permission at the
    /// store's epoch covers (ADR-0410 Amendment 8 decision 10.3).
    NotPermitted,
    /// An accepted-loss permission for a node that already holds one
    /// (decision 10.1): `IN_PROGRESS`.
    InProgress,
    /// An accepted-loss permission replayed under a request id whose record
    /// names another node (ADR-0387 Amendment 6 item 3):
    /// `IDEMPOTENCY_KEY_REUSE`.
    RequestReused,
}

/// The outcome of one control-plane registration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlRegistrationOutcomeV1 {
    /// The registration row, hold and audit record were written atomically.
    Registered(Box<StoredReplicationAdministrationV1>),
    /// A live registration of this hold id at this lineage already exists:
    /// nothing was written.
    AlreadyRegistered,
    /// Nothing was written.
    Refused(ControlRegistrationRefusalV1),
}

/// The control-plane registration a store writes under the coordinator's
/// sole-writer barrier.
pub trait ControlRegistrationPort {
    /// In one write transaction under the barrier: reads the store's
    /// lineage, asks `authorize` whether the control plane authorizes this
    /// registration at the store's epoch, and only then finds or writes it.
    /// `authorize` runs while the transaction is open and before any write.
    fn register_control_member(
        &self,
        request: ControlRegistrationRequestV1,
        timestamp: Timestamp,
        authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
    ) -> Result<ControlRegistrationOutcomeV1, StorageError>;

    /// ADR-0410 Amendment 8 decision 3: in one write transaction under the
    /// barrier, reads the store's lineage, asks `authorize` at the store's
    /// epoch, and only then finds a suffix receipt of the same key (node,
    /// predecessor incarnation and range end) or writes one targeting the
    /// member's live registration of `request`'s hold, with its hold
    /// unchanged.
    fn discard_member_suffix(
        &self,
        request: SuffixDiscardRequestV1,
        timestamp: Timestamp,
        authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
    ) -> Result<SuffixDiscardOutcomeV1, StorageError>;

    /// ADR-0410 Amendment 8 decision 10.1, stored per ADR-0387 Amendment 4
    /// item 2: in one write transaction under the barrier, reads the store's
    /// lineage, asks `authorize` at the store's epoch, and only then replays
    /// a permission record of the same request id, refuses a node that
    /// already holds a permission, or writes the audited
    /// `ACTION_PERMIT_ACCEPTED_LOSS` record targeting the member's live
    /// registration of `request`'s hold, unchanged, and rewrites `Active`
    /// with the entry added, dropping any entry for a node `request` does not
    /// name as a member.
    fn permit_accepted_loss(
        &self,
        request: AcceptedLossPermissionRequestV1,
        timestamp: Timestamp,
        authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
    ) -> Result<AcceptedLossPermissionOutcomeV1, StorageError>;

    /// ADR-0387 Amendment 2 item 1, stored per Amendment 4 item 1: in one
    /// write transaction under the barrier, reads the store's lineage and
    /// tail, asks `authorize` at the store's epoch and `acknowledged` whether
    /// the switchover target has acknowledged exactly that tail, and only
    /// then replaces `Active` at that lineage with `handed_off` at the tail.
    /// It writes no history frame, so the tail stays `S_handoff`. A row
    /// already handed off at that lineage and tail is found with nothing
    /// written.
    fn record_handoff(
        &self,
        authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
        acknowledged: &mut dyn FnMut(crate::ChangelogHistoryPointV3) -> bool,
    ) -> Result<ControlHandoffOutcomeV1, StorageError>;

    /// ADR-0387 Amendment 5 item 1: in one write transaction under the
    /// barrier, reads the store's lineage, asks `authorize` at the store's
    /// epoch, and only then replaces `handed_off` at that lineage with
    /// `Active` holding `permissions`, re-stamped to that epoch. A row
    /// already `Active` at that lineage is left unchanged.
    fn revert_handoff(
        &self,
        authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
        permissions: Vec<crate::AcceptedLossPermissionV1>,
    ) -> Result<ControlHandoffOutcomeV1, StorageError>;
}

/// The outcome of [`ControlRegistrationPort::record_handoff`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlHandoffOutcomeV1 {
    /// `handed_off` was written at this point, `S_handoff`, replacing
    /// `Active` and these accepted-loss entries, which a revert restores
    /// (ADR-0387 Amendment 5 item 1).
    Recorded(
        crate::ChangelogHistoryPointV3,
        Vec<crate::AcceptedLossPermissionV1>,
    ),
    /// The row was already handed off at this point: nothing was written.
    Found(crate::ChangelogHistoryPointV3),
    /// The target has not acknowledged the store's tail: nothing was
    /// written.
    TargetBehind,
    /// Nothing was written: the control plane does not authorize it, or the
    /// row is not `Active` (for a revert, neither `Active` nor `handed_off`)
    /// at the store's lineage.
    Refused(ControlRegistrationRefusalV1),
    /// A revert replaced `handed_off` with `Active` (ADR-0387 Amendment 5).
    Reverted,
    /// A revert found the row already `Active`: nothing was written.
    Active,
}

/// One `riffdb follower rebootstrap` permission to write; construction grants
/// no authority.
#[derive(Clone, Eq, PartialEq)]
pub struct AcceptedLossPermissionRequestV1 {
    hold: ReplicationSourceHoldIdV1,
    node_id: std::num::NonZeroU64,
    members: Vec<std::num::NonZeroU64>,
    request_id: riffdb_types::RequestId,
    principal: AuditPrincipalV1,
}

impl AcceptedLossPermissionRequestV1 {
    /// A permission for `node_id`, whose registration hold is `hold`, under
    /// the operator's `request_id` and `principal`; `members` are the applied
    /// membership's node ids, at most [`crate::MAX_ACCEPTED_LOSS_PERMISSIONS_V1`].
    /// The store names the predecessor incarnation its minting fact names.
    #[must_use]
    pub const fn new(
        hold: ReplicationSourceHoldIdV1,
        node_id: std::num::NonZeroU64,
        members: Vec<std::num::NonZeroU64>,
        request_id: riffdb_types::RequestId,
        principal: AuditPrincipalV1,
    ) -> Self {
        Self {
            hold,
            node_id,
            members,
            request_id,
            principal,
        }
    }
    /// The member's registration hold, the record's target.
    #[must_use]
    pub const fn hold(&self) -> ReplicationSourceHoldIdV1 {
        self.hold
    }
    /// The covered member's node id.
    #[must_use]
    pub const fn node_id(&self) -> std::num::NonZeroU64 {
        self.node_id
    }
    /// The applied membership's node ids.
    #[must_use]
    pub fn members(&self) -> &[std::num::NonZeroU64] {
        &self.members
    }
    /// The operator's request id, the replay key.
    #[must_use]
    pub const fn request_id(&self) -> riffdb_types::RequestId {
        self.request_id
    }
    /// The operator principal the record names.
    #[must_use]
    pub const fn principal(&self) -> &AuditPrincipalV1 {
        &self.principal
    }
}

impl std::fmt::Debug for AcceptedLossPermissionRequestV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AcceptedLossPermissionRequestV1([REDACTED])")
    }
}

/// The outcome of one accepted-loss permission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AcceptedLossPermissionOutcomeV1 {
    /// The record, its history frame and the rewritten `Active` row were
    /// written atomically.
    Committed(Box<StoredReplicationAdministrationV1>),
    /// A permission record of the same request id exists: nothing was
    /// written.
    Replayed(Box<StoredReplicationAdministrationV1>),
    /// Nothing was written.
    Refused(ControlRegistrationRefusalV1),
}

/// One suffix receipt to write; construction grants no authority.
#[derive(Clone, Eq, PartialEq)]
pub struct SuffixDiscardRequestV1 {
    hold: ReplicationSourceHoldIdV1,
    discard: crate::StoredSuffixDiscardV1,
    principal: AuditPrincipalV1,
}

impl SuffixDiscardRequestV1 {
    /// Records `discard` against the member's registration of `hold` under
    /// `principal`.
    #[must_use]
    pub const fn new(
        hold: ReplicationSourceHoldIdV1,
        discard: crate::StoredSuffixDiscardV1,
        principal: AuditPrincipalV1,
    ) -> Self {
        Self {
            hold,
            discard,
            principal,
        }
    }
    /// The member's registration hold, the receipt's target.
    #[must_use]
    pub const fn hold(&self) -> ReplicationSourceHoldIdV1 {
        self.hold
    }
    /// The suffix it discards.
    #[must_use]
    pub const fn discard(&self) -> &crate::StoredSuffixDiscardV1 {
        &self.discard
    }
    /// The fixed service principal the audit record names.
    #[must_use]
    pub const fn principal(&self) -> &AuditPrincipalV1 {
        &self.principal
    }
}

impl std::fmt::Debug for SuffixDiscardRequestV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SuffixDiscardRequestV1([REDACTED])")
    }
}

/// The outcome of one suffix receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SuffixDiscardOutcomeV1 {
    /// The receipt and its history frame were written atomically.
    Committed(Box<StoredReplicationAdministrationV1>),
    /// A receipt of the same key already exists: nothing was written.
    Found(Box<StoredReplicationAdministrationV1>),
    /// Nothing was written: not authorized at the store's epoch
    /// (`NotAuthorized`), or the hold is no live registration (`Conflict`).
    Refused(ControlRegistrationRefusalV1),
}
