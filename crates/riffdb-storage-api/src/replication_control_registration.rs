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
}
