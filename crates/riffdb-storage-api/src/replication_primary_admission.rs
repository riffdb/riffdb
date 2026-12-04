//! Bounded primary-admission evidence. Values do not authorize a write, certify
//! retained ancestry, authenticate a source, or permit promotion or an upgrade.
#[path = "replication_primary_fence_request.rs"]
mod request;
pub use request::PrimaryFenceRequestV1;
#[path = "replication_primary_fence_transaction.rs"]
mod transaction;
pub use transaction::*;

/// Internal coordinator startup input from an already validated source store.
/// The implementation reads one immutable root, checks its source role and exact
/// lineage, and returns explicit admission. Missing, malformed, foreign or
/// follower state is an error, never an implicit Active default. This read does
/// not replace complete startup validation or authorize any mutation.
pub trait ReplicationPrimaryAdmissionReadPort {
    /// Reads the checked durable admission before any executor is exposed.
    fn read_replication_primary_admission(
        &self,
    ) -> Result<ReplicationPrimaryAdmissionV1, crate::StorageError>;
}

use crate::{
    AuditPrincipalV1, ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence,
    StorageValueError,
};
use riffdb_types::{
    AdministrationSequence, ApprovalId, CommitSequence, ReplicationFenceOperationId,
    ReplicationFollowerAuditTargetV1, RequestId, Timestamp,
};

/// Immutable fence administration result. Storage must atomically persist this
/// record, the matching Fenced metadata and the complete V3 transaction, after
/// current authorization and exact registration/history validation under the
/// coordinator barrier. Construction alone proves none of those preconditions.
#[derive(Clone, Eq, PartialEq)]
pub struct StoredPrimaryFenceAdministrationV1 {
    administration_sequence: AdministrationSequence,
    timestamp: Timestamp,
    operation_id: ReplicationFenceOperationId,
    request_id: RequestId,
    principal: AuditPrincipalV1,
    approval_id: Option<ApprovalId>,
    target: ReplicationFollowerAuditTargetV1,
    generation: ChangelogTransactionSequence,
    observed: ChangelogHistoryPointV3,
    lineage: ChangelogLineageV3,
}

impl StoredPrimaryFenceAdministrationV1 {
    /// Constructs catalog-bound V3 evidence through the same semantic owner.
    /// This exact lineage is a value, never source or mutation authority. The
    /// revision-1 constructor and decoder keep the reserved catalog V2's fixed
    /// semantics and exist only for its frozen vectors (ADR-0399).
    #[allow(clippy::too_many_arguments)]
    pub fn new_catalog_bound(
        lineage: ChangelogLineageV3,
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        operation_id: ReplicationFenceOperationId,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        approval_id: Option<ApprovalId>,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        observed: ChangelogHistoryPointV3,
    ) -> Result<Self, StorageValueError> {
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV3.digest()
            || lineage.database_id() != target.database_id()
            || lineage.history_incarnation() != target.history_incarnation()
            || lineage.leadership_epoch() != target.leadership_epoch()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Self::checked(
            lineage,
            administration_sequence,
            timestamp,
            operation_id,
            request_id,
            principal,
            approval_id,
            target,
            generation,
            observed,
        )
    }

    /// Binds a service-success link to this exact original fence authority.
    /// Retries may use another request ID, but cannot substitute target,
    /// principal, capability revision or approval. This grants no authority.
    #[must_use]
    pub fn matches_service_result(
        &self,
        operation: riffdb_types::ServiceOperationV1,
        targets: &riffdb_types::ServiceAuditTargetsV1,
        principal: Option<&AuditPrincipalV1>,
        approval_id: Option<&ApprovalId>,
    ) -> bool {
        operation == riffdb_types::ServiceOperationV1::FenceReplicationPrimary
            && principal == Some(&self.principal)
            && approval_id == self.approval_id.as_ref()
            && matches!(targets.as_slice(),
                [riffdb_types::ServiceAuditTargetV1::ReplicationFollower(target)] if *target == self.target)
    }

    /// Checks sequence shape, preserving the exact drained application head.
    /// Retries return the original value, including its original invocation.
    #[allow(clippy::too_many_arguments)]
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn new(
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        operation_id: ReplicationFenceOperationId,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        approval_id: Option<ApprovalId>,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        observed: ChangelogHistoryPointV3,
    ) -> Result<Self, StorageValueError> {
        let lineage = ChangelogLineageV3::new_with_catalog(
            target.database_id(),
            target.history_incarnation(),
            target.leadership_epoch(),
            crate::AuthoritativeStateCatalogV2.digest(),
        )
        .map_err(|_| StorageValueError::IdentityMismatch)?;
        Self::checked(
            lineage,
            administration_sequence,
            timestamp,
            operation_id,
            request_id,
            principal,
            approval_id,
            target,
            generation,
            observed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn checked(
        lineage: ChangelogLineageV3,
        administration_sequence: AdministrationSequence,
        timestamp: Timestamp,
        operation_id: ReplicationFenceOperationId,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        approval_id: Option<ApprovalId>,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        observed: ChangelogHistoryPointV3,
    ) -> Result<Self, StorageValueError> {
        let next_administration = observed
            .frontier()
            .administration()
            .ok_or(StorageValueError::InvalidShape)?
            .get()
            .checked_add(1)
            .and_then(AdministrationSequence::new)
            .ok_or(StorageValueError::InvalidShape)?;
        if next_administration != administration_sequence
            || generation > observed.sequence()
            || observed.sequence().checked_next().is_none()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            administration_sequence,
            timestamp,
            operation_id,
            request_id,
            principal,
            approval_id,
            target,
            generation,
            observed,
            lineage,
        })
    }
    /// Exact coordinator-assigned control sequence.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// Final authorization/audit sample supplied by the coordinator.
    #[must_use]
    pub const fn timestamp(&self) -> Timestamp {
        self.timestamp
    }
    /// Caller-stable fence identity, distinct from a transport submission.
    #[must_use]
    pub const fn operation_id(&self) -> ReplicationFenceOperationId {
        self.operation_id
    }
    /// Original authenticated transport submission, preserved on retries.
    #[must_use]
    pub const fn request_id(&self) -> RequestId {
        self.request_id
    }
    /// Original authenticated principal and capability revision; no bearer.
    #[must_use]
    pub const fn principal(&self) -> &AuditPrincipalV1 {
        &self.principal
    }
    /// Original checked approval, when required by current policy.
    #[must_use]
    pub const fn approval_id(&self) -> Option<&ApprovalId> {
        self.approval_id.as_ref()
    }
    /// Exact selected follower, including database incarnation and epoch.
    #[must_use]
    pub const fn target(&self) -> ReplicationFollowerAuditTargetV1 {
        self.target
    }
    /// Original physical registration generation; never an application sequence.
    #[must_use]
    pub const fn generation(&self) -> ChangelogTransactionSequence {
        self.generation
    }
    /// Drained predecessor, whose ancestry storage must prove independently.
    #[must_use]
    pub const fn observed(&self) -> ChangelogHistoryPointV3 {
        self.observed
    }
    /// Immutable application head; BeforeFirst is represented by absence.
    #[must_use]
    pub const fn final_application_head(&self) -> Option<CommitSequence> {
        self.observed.frontier().application()
    }
    /// Exact source identity and nonzero leadership fences.
    #[must_use]
    pub const fn lineage(&self) -> ChangelogLineageV3 {
        self.lineage
    }
}
impl std::fmt::Debug for StoredPrimaryFenceAdministrationV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoredPrimaryFenceAdministrationV1([redacted])")
    }
}

/// One outstanding `riffdb follower rebootstrap` permission (ADR-0410
/// Amendment 8 decision 10, stored per ADR-0387 Amendment 4 item 2): the
/// node it covers, the predecessor incarnation the primary's minting fact
/// names, if any, and the primary's epoch. Construction grants no authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AcceptedLossPermissionV1 {
    node_id: std::num::NonZeroU64,
    predecessor_incarnation: Option<std::num::NonZeroU64>,
    primary_epoch: riffdb_types::LeadershipEpochV1,
}

impl AcceptedLossPermissionV1 {
    /// A permission value; its owner checks membership and authority.
    #[must_use]
    pub const fn new(
        node_id: std::num::NonZeroU64,
        predecessor_incarnation: Option<std::num::NonZeroU64>,
        primary_epoch: riffdb_types::LeadershipEpochV1,
    ) -> Self {
        Self {
            node_id,
            predecessor_incarnation,
            primary_epoch,
        }
    }
    /// The covered member's control-plane node id.
    #[must_use]
    pub const fn node_id(&self) -> std::num::NonZeroU64 {
        self.node_id
    }
    /// The predecessor incarnation the primary's minting fact names, if any.
    #[must_use]
    pub const fn predecessor_incarnation(&self) -> Option<std::num::NonZeroU64> {
        self.predecessor_incarnation
    }
    /// The primary's epoch when the permission was committed.
    #[must_use]
    pub const fn primary_epoch(&self) -> riffdb_types::LeadershipEpochV1 {
        self.primary_epoch
    }
}

/// At most one permission per member (ADR-0387 Amendment 4 item 2).
pub const MAX_ACCEPTED_LOSS_PERMISSIONS_V1: usize = riffdb_types::MAX_CLUSTER_MEMBERS_V1;

/// Checks Amendment 4 item 2's rules for the entries of a row at `lineage`:
/// unique and ascending by node id, at most
/// [`MAX_ACCEPTED_LOSS_PERMISSIONS_V1`], each at the lineage's epoch.
fn check_permissions(
    lineage: ChangelogLineageV3,
    permissions: &[AcceptedLossPermissionV1],
) -> Result<(), StorageValueError> {
    if permissions.len() > MAX_ACCEPTED_LOSS_PERMISSIONS_V1
        || permissions
            .windows(2)
            .any(|pair| pair[0].node_id >= pair[1].node_id)
        || permissions
            .iter()
            .any(|permission| permission.primary_epoch != lineage.leadership_epoch())
    {
        return Err(StorageValueError::InvalidShape);
    }
    Ok(())
}

/// A designated primary's durable switchover hand-off (ADR-0387 Amendment 2
/// item 1, stored per Amendment 4 item 1): its lineage at the designation
/// epoch, the drained point `S_handoff`, and the accepted-loss entries of the
/// `Active` row it replaced (Amendment 7 item 1). Construction grants no
/// authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlHandoffV1 {
    lineage: ChangelogLineageV3,
    handoff: ChangelogHistoryPointV3,
    permissions: Vec<AcceptedLossPermissionV1>,
}

impl ControlHandoffV1 {
    /// A catalog-V3 hand-off value at `handoff` holding `permissions`, under
    /// the rules of [`ReplicationPrimaryAdmissionV1::active_with_permissions`].
    pub fn new(
        lineage: ChangelogLineageV3,
        handoff: ChangelogHistoryPointV3,
        permissions: Vec<AcceptedLossPermissionV1>,
    ) -> Result<Self, StorageValueError> {
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV3.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        check_permissions(lineage, &permissions)?;
        Ok(Self {
            lineage,
            handoff,
            permissions,
        })
    }
    /// The primary's lineage at its designation epoch.
    #[must_use]
    pub const fn lineage(&self) -> ChangelogLineageV3 {
        self.lineage
    }
    /// The drained head `S_handoff`.
    #[must_use]
    pub const fn handoff(&self) -> ChangelogHistoryPointV3 {
        self.handoff
    }
    /// The accepted-loss entries the hand-off closed, which a revert
    /// restores and a `Continue` of the same primary carries (ADR-0387
    /// Amendment 7 items 2 and 3). None is consumable while handed off.
    #[must_use]
    pub fn accepted_loss_permissions(&self) -> &[AcceptedLossPermissionV1] {
        &self.permissions
    }
}

#[derive(Clone, Eq, PartialEq)]
enum State {
    Active {
        lineage: ChangelogLineageV3,
        permissions: Vec<AcceptedLossPermissionV1>,
    },
    Fenced(Box<StoredPrimaryFenceAdministrationV1>),
    HandedOff(ControlHandoffV1),
}

/// Required source-only admission metadata in AuthoritativeStateCatalogV2.
/// Missing metadata is not Active. Attached followers must not retain this row.
/// Constructing Active does not grant a writer or provide an unfence operation.
#[derive(Clone, Eq, PartialEq)]
pub struct ReplicationPrimaryAdmissionV1(State);

impl ReplicationPrimaryAdmissionV1 {
    /// Constructs explicit catalog-V3 Active evidence, never writer authority.
    /// The historical active constructor remains fixed to catalog V2.
    pub fn active_catalog_bound(lineage: ChangelogLineageV3) -> Result<Self, StorageValueError> {
        Self::active_with_permissions(lineage, Vec::new())
    }

    /// Catalog-V3 Active evidence with `permissions` (ADR-0387 Amendment 4
    /// item 2): unique and ascending by node id, at most
    /// [`MAX_ACCEPTED_LOSS_PERMISSIONS_V1`], each at the lineage's epoch.
    pub fn active_with_permissions(
        lineage: ChangelogLineageV3,
        permissions: Vec<AcceptedLossPermissionV1>,
    ) -> Result<Self, StorageValueError> {
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV3.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        check_permissions(lineage, &permissions)?;
        Ok(Self(State::Active {
            lineage,
            permissions,
        }))
    }

    /// Reconstructs explicit Active evidence. Only a validated atomic initial
    /// activation or promotion may install it; source opens may never infer it.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn active(lineage: ChangelogLineageV3) -> Result<Self, StorageValueError> {
        if lineage.catalog_digest() != crate::AuthoritativeStateCatalogV2.digest() {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self(State::Active {
            lineage,
            permissions: Vec::new(),
        }))
    }
    /// Retains the complete exact control receipt, with no independently mutable
    /// operation, target, generation, lineage or application-head copy.
    #[must_use]
    pub fn fenced(receipt: StoredPrimaryFenceAdministrationV1) -> Self {
        Self(State::Fenced(Box::new(receipt)))
    }
    /// Admission closed at the hand-off's epoch by the primary's durable
    /// switchover hand-off (ADR-0387 Amendment 4 item 1).
    #[must_use]
    pub fn handed_off(handoff: ControlHandoffV1) -> Self {
        Self(State::HandedOff(handoff))
    }
    /// Identity bound by any state.
    #[must_use]
    pub fn lineage(&self) -> ChangelogLineageV3 {
        match &self.0 {
            State::Active { lineage, .. } => *lineage,
            State::Fenced(receipt) => receipt.lineage(),
            State::HandedOff(handoff) => handoff.lineage(),
        }
    }
    /// Exact immutable control evidence, present only for Fenced.
    #[must_use]
    pub fn fence(&self) -> Option<&StoredPrimaryFenceAdministrationV1> {
        match &self.0 {
            State::Fenced(receipt) => Some(receipt),
            State::Active { .. } | State::HandedOff(_) => None,
        }
    }
    /// The durable hand-off, present only when handed off.
    #[must_use]
    pub fn handoff(&self) -> Option<&ControlHandoffV1> {
        match &self.0 {
            State::HandedOff(handoff) => Some(handoff),
            State::Active { .. } | State::Fenced(_) => None,
        }
    }
    /// Whether the primary admits writes at its epoch: Active only. Fenced
    /// and handed-off admission admit no write and release no result.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.0, State::Active { .. })
    }
    /// The outstanding accepted-loss permissions a receipt may consume,
    /// empty unless Active.
    #[must_use]
    pub fn accepted_loss_permissions(&self) -> &[AcceptedLossPermissionV1] {
        match &self.0 {
            State::Active { permissions, .. } => permissions,
            State::Fenced(_) | State::HandedOff(_) => &[],
        }
    }
    /// Every accepted-loss entry the row records at its epoch: Active's, or
    /// those a hand-off closed (ADR-0387 Amendment 7 item 2), which a
    /// `Continue` of the same primary carries. Empty when Fenced.
    #[must_use]
    pub fn recorded_accepted_loss_permissions(&self) -> &[AcceptedLossPermissionV1] {
        match &self.0 {
            State::Active { permissions, .. } => permissions,
            State::HandedOff(handoff) => handoff.accepted_loss_permissions(),
            State::Fenced(_) => &[],
        }
    }
    /// Rejects contradictory materialized source evidence. The storage owner must
    /// independently establish the current lineage/head, locate the original
    /// administration record, validate its complete V3 link, and retain the gate.
    /// Success here is consistency only, never write or promotion authority.
    pub fn validate_source_evidence(
        &self,
        lineage: ChangelogLineageV3,
        current_application_head: Option<CommitSequence>,
        retained_fence: Option<&StoredPrimaryFenceAdministrationV1>,
    ) -> Result<(), StorageValueError> {
        if self.lineage() != lineage {
            return Err(StorageValueError::IdentityMismatch);
        }
        match (&self.0, retained_fence) {
            (State::Active { .. }, None) => Ok(()),
            (State::HandedOff(handoff), None)
                if handoff.handoff().frontier().application() == current_application_head =>
            {
                Ok(())
            }
            (State::Fenced(expected), Some(retained))
                if expected.as_ref() == retained
                    && expected.final_application_head() == current_application_head =>
            {
                Ok(())
            }
            _ => Err(StorageValueError::IdentityMismatch),
        }
    }
}
impl std::fmt::Debug for ReplicationPrimaryAdmissionV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationPrimaryAdmissionV1([redacted])")
    }
}
