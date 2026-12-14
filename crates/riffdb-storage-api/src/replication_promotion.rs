//! Bounded promotion evidence, never peer authentication or a cutover capability.
//!
//! The exclusive owner must obtain current authority and authenticated source
//! proof, drain the sole follower applier and close readers before cutover.
//! Constructing or decoding these values establishes none of those conditions.

#[path = "replication_promotion_receipt.rs"]
mod receipt;
pub use receipt::*;
#[path = "replication_promotion_inventory.rs"]
mod inventory;
pub use inventory::*;
#[path = "replication_promotion_administration.rs"]
mod administration;
pub use administration::*;
#[path = "replication_promotion_retirement.rs"]
mod retirement;
pub use retirement::*;
#[path = "replication_promotion_designation.rs"]
mod designation;
pub use designation::*;

use crate::{
    ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence,
    PrimaryFenceSourceEvidenceV1, ReplicationFollowerStateV3, StorageValueError,
};
use riffdb_types::{
    ContractMigrationOperationId, LeadershipEpochV1, ReplicationFenceOperationId,
    ReplicationFollowerAuditTargetV1, ReplicationPromotionOperationId,
};

/// Exact stable request. Applications cannot select a result frontier, RPO,
/// incarnation or epoch. Invocation request IDs belong to individual audit attempts.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ReplicationPromotionRequestV1 {
    operation_id: ReplicationPromotionOperationId,
    fence_operation_id: ReplicationFenceOperationId,
    target: ReplicationFollowerAuditTargetV1,
    generation: ChangelogTransactionSequence,
    lossless_switchover: bool,
    accept_cutover_loss_operation_id: Option<ContractMigrationOperationId>,
}

impl ReplicationPromotionRequestV1 {
    /// Binds the existing source fence and registered follower generation.
    /// This does not prove that either exists or authorize promotion.
    #[must_use]
    pub const fn new(
        operation_id: ReplicationPromotionOperationId,
        fence_operation_id: ReplicationFenceOperationId,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
    ) -> Self {
        Self::new_with_mode(operation_id, fence_operation_id, target, generation, false)
    }

    /// Binds the source fence, registered follower generation, and whether
    /// coordinated lossless switchover (`RPO = 0`, preserved `history_incarnation`)
    /// is requested (`ADR-0353` Decision 3).
    #[must_use]
    pub const fn new_with_mode(
        operation_id: ReplicationPromotionOperationId,
        fence_operation_id: ReplicationFenceOperationId,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        lossless_switchover: bool,
    ) -> Self {
        Self {
            operation_id,
            fence_operation_id,
            target,
            generation,
            lossless_switchover,
            accept_cutover_loss_operation_id: None,
        }
    }

    /// Names a fenced primary's latest quorum-held cutover that an explicit
    /// non-control-plane promotion accepts dropping (`ADR-0380` decision 15).
    #[must_use]
    pub const fn with_accept_cutover_loss(
        mut self,
        operation_id: Option<ContractMigrationOperationId>,
    ) -> Self {
        self.accept_cutover_loss_operation_id = operation_id;
        self
    }

    /// Held cutover operation ID explicitly accepted for loss, if any.
    #[must_use]
    pub const fn accept_cutover_loss_operation_id(self) -> Option<ContractMigrationOperationId> {
        self.accept_cutover_loss_operation_id
    }
    /// The request of a designation promotion (`ADR-0405` decision 2): the
    /// source lineage with the designation's hold as target, the anchor's
    /// sequence as generation and `operation_id` as fence operation id.
    pub fn for_designation(
        operation_id: ReplicationPromotionOperationId,
        evidence: &DesignationFenceEvidenceV1,
    ) -> Result<Self, StorageValueError> {
        Self::for_designation_with_mode(operation_id, evidence, false)
    }
    /// [`Self::for_designation`] of a `Continue` designation a switchover
    /// hands a follower when `lossless_switchover` (ADR-0387 Amendment 2
    /// item 3): it publishes the source incarnation at exactly E.
    pub fn for_designation_with_mode(
        operation_id: ReplicationPromotionOperationId,
        evidence: &DesignationFenceEvidenceV1,
        lossless_switchover: bool,
    ) -> Result<Self, StorageValueError> {
        let source = evidence.source_history().lineage();
        let target = ReplicationFollowerAuditTargetV1::new(
            source.database_id(),
            source.history_incarnation(),
            source.leadership_epoch(),
            evidence.hold_id(),
        )
        .ok_or(StorageValueError::InvalidShape)?;
        let fence = ReplicationFenceOperationId::from_bytes(operation_id.into_bytes())
            .map_err(|_| StorageValueError::InvalidShape)?;
        Ok(Self::new_with_mode(
            operation_id,
            fence,
            target,
            evidence.applied().sequence(),
            lossless_switchover,
        ))
    }
    /// Whether this is a designation request: its fence operation id is its
    /// own operation id, since no old-primary fence is ever requested.
    #[must_use]
    pub fn is_designation(self) -> bool {
        self.fence_operation_id.into_bytes() == self.operation_id.into_bytes()
    }
    /// Stable promotion identity, separate from source fencing and transport.
    #[must_use]
    pub const fn operation_id(self) -> ReplicationPromotionOperationId {
        self.operation_id
    }
    /// The source fence that must be proved through the configured TLS peer.
    #[must_use]
    pub const fn fence_operation_id(self) -> ReplicationFenceOperationId {
        self.fence_operation_id
    }
    /// Exact selected follower in its original source lineage.
    #[must_use]
    pub const fn target(self) -> ReplicationFollowerAuditTargetV1 {
        self.target
    }
    /// Original physical registration generation, never an application position.
    #[must_use]
    pub const fn generation(self) -> ChangelogTransactionSequence {
        self.generation
    }
    /// True only for coordinated lossless switchover (`RPO = 0`, preserved `history_incarnation`).
    #[must_use]
    pub const fn lossless_switchover(self) -> bool {
        self.lossless_switchover
    }
}

/// Immutable choice for the external promotion receipt. The evidence retains
/// the original source fence and exact applied point; derived values cannot be
/// substituted by a caller or changed when reconstructing persisted metadata.
#[derive(Clone, Eq, PartialEq)]
pub struct ReplicationPromotionSelectionV1 {
    request: ReplicationPromotionRequestV1,
    evidence: ReplicationPromotionEvidenceV1,
    published_lineage: ChangelogLineageV3,
}

impl ReplicationPromotionSelectionV1 {
    /// Checks an attached follower's exact drained position against source
    /// evidence and derives both checked successors before any mutation. The
    /// published epoch is the designated `target_epoch`, which must be above
    /// the source's (`ADR-0403` decision 8); no successor epoch is derived.
    /// The caller still owns proof of drain, durability, ancestry and peer origin.
    pub fn new(
        request: ReplicationPromotionRequestV1,
        follower: ReplicationFollowerStateV3,
        evidence: PrimaryFenceSourceEvidenceV1,
        target_epoch: LeadershipEpochV1,
    ) -> Result<Self, StorageValueError> {
        let (lineage, applied, _) = follower
            .attached_state()
            .ok_or(StorageValueError::InvalidShape)?;
        if lineage != evidence.fence().lineage() || applied != evidence.applied() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let published = if request.lossless_switchover {
            let fence = evidence.fence();
            if evidence.application_rpo() != 0
                || evidence.applied().sequence() <= fence.observed().sequence()
                || evidence.applied().frontier().administration()
                    < Some(fence.administration_sequence())
            {
                return Err(StorageValueError::IdentityMismatch);
            }
            switchover_lineage(lineage, target_epoch)?
        } else {
            successor_lineage(lineage, target_epoch)?
        };
        let rpo = evidence.application_rpo();
        Self::from_canonical_parts(
            request,
            ReplicationPromotionEvidenceV1::PrimaryFence(Box::new(evidence)),
            published,
            rpo,
        )
    }

    /// A designation selection (`ADR-0405` decision 2): the attached
    /// follower's drained position must be the designation's anchor, and it
    /// publishes the source incarnation plus one at exactly E with RPO 0.
    /// The caller still owns the decision 3 checks against the applied
    /// control state, drain and durability.
    pub fn new_designated(
        request: ReplicationPromotionRequestV1,
        follower: ReplicationFollowerStateV3,
        evidence: DesignationFenceEvidenceV1,
    ) -> Result<Self, StorageValueError> {
        let (lineage, applied, _) = follower
            .attached_state()
            .ok_or(StorageValueError::InvalidShape)?;
        if lineage != evidence.source_history().lineage() || applied != evidence.applied() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let published = if request.lossless_switchover {
            switchover_lineage(lineage, evidence.epoch())?
        } else {
            successor_lineage(lineage, evidence.epoch())?
        };
        Self::from_canonical_parts(
            request,
            ReplicationPromotionEvidenceV1::Designation(Box::new(evidence)),
            published,
            0,
        )
    }

    /// Fixture shorthand: [`Self::new`] at the source's next epoch, as an
    /// operator designation without a control plane publishes.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[doc(hidden)]
    pub fn new_at_next_epoch(
        request: ReplicationPromotionRequestV1,
        follower: ReplicationFollowerStateV3,
        evidence: PrimaryFenceSourceEvidenceV1,
    ) -> Result<Self, StorageValueError> {
        let epoch = evidence
            .fence()
            .lineage()
            .leadership_epoch()
            .checked_next()
            .ok_or(StorageValueError::SizeOverflow)?;
        Self::new(request, follower, evidence, epoch)
    }

    /// Checks every redundant persisted choice through the same validator.
    /// This is evidence reconstruction, not fresh authorization or peer proof.
    pub fn from_canonical_parts(
        request: ReplicationPromotionRequestV1,
        evidence: ReplicationPromotionEvidenceV1,
        published_lineage: ChangelogLineageV3,
        application_rpo: u64,
    ) -> Result<Self, StorageValueError> {
        match &evidence {
            ReplicationPromotionEvidenceV1::PrimaryFence(fenced) => {
                check_fenced(request, fenced, published_lineage, application_rpo)?;
            }
            ReplicationPromotionEvidenceV1::Designation(designated) => {
                check_designated(request, designated, published_lineage, application_rpo)?;
            }
        }
        Ok(Self {
            request,
            evidence,
            published_lineage,
        })
    }

    /// Frozen request; retries cannot select another follower or source fence.
    #[must_use]
    pub const fn request(&self) -> ReplicationPromotionRequestV1 {
        self.request
    }
    /// Exact fence evidence, still requiring independent authenticated
    /// origin or, for a designation, the applied control state's check.
    #[must_use]
    pub const fn evidence(&self) -> &ReplicationPromotionEvidenceV1 {
        &self.evidence
    }
    /// The source history the promotion succeeds.
    #[must_use]
    pub fn source_history(&self) -> crate::ChangelogHistoryStateV3 {
        self.evidence.source_history()
    }
    /// True when the committed designation, not the old primary's fence
    /// record, is this selection's fence (`ADR-0405`).
    #[must_use]
    pub const fn is_designated(&self) -> bool {
        matches!(
            self.evidence,
            ReplicationPromotionEvidenceV1::Designation(_)
        )
    }
    /// Complete drained position, including history hash and both frontiers.
    #[must_use]
    pub fn applied(&self) -> ChangelogHistoryPointV3 {
        self.evidence.applied()
    }
    /// Exact application-sequence loss at fencing; BeforeFirst contributes zero.
    #[must_use]
    pub fn application_rpo(&self) -> u64 {
        self.evidence.application_rpo()
    }
    /// Same database and catalog with exact successor epoch (and incremented incarnation on failover).
    #[must_use]
    pub const fn published_lineage(&self) -> ChangelogLineageV3 {
        self.published_lineage
    }
    /// True when this promotion preserved `history_incarnation` via lossless switchover.
    #[must_use]
    pub const fn is_lossless_switchover(&self) -> bool {
        self.request.lossless_switchover
    }
}

fn check_fenced(
    request: ReplicationPromotionRequestV1,
    evidence: &PrimaryFenceSourceEvidenceV1,
    published_lineage: ChangelogLineageV3,
    application_rpo: u64,
) -> Result<(), StorageValueError> {
    let fence = evidence.fence();
    let expected_lineage = if request.lossless_switchover {
        if application_rpo != 0
            || evidence.applied().sequence() <= fence.observed().sequence()
            || evidence.applied().frontier().administration()
                < Some(fence.administration_sequence())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        switchover_lineage(fence.lineage(), published_lineage.leadership_epoch())?
    } else {
        successor_lineage(fence.lineage(), published_lineage.leadership_epoch())?
    };
    // ADR-0405 decision 2: the designation convention is never a fenced
    // request's identity.
    if request.is_designation()
        || request.fence_operation_id != fence.operation_id()
        || request.target != fence.target()
        || request.generation != fence.generation()
        || published_lineage != expected_lineage
        || application_rpo != evidence.application_rpo()
    {
        return Err(StorageValueError::IdentityMismatch);
    }
    Ok(())
}

/// `ADR-0405` decision 2: the request names the source lineage with the
/// designation's hold as target, the anchor's sequence as generation and its
/// own operation id as fence operation id, so the attempt cannot pair with an
/// operator fence; it publishes the source incarnation plus one at exactly E
/// with RPO 0, or, for the `Continue` a switchover hands a follower (ADR-0387
/// Amendment 2 item 3), the source incarnation at exactly E.
fn check_designated(
    request: ReplicationPromotionRequestV1,
    evidence: &DesignationFenceEvidenceV1,
    published_lineage: ChangelogLineageV3,
    application_rpo: u64,
) -> Result<(), StorageValueError> {
    let source = evidence.source_history().lineage();
    let target = ReplicationFollowerAuditTargetV1::new(
        source.database_id(),
        source.history_incarnation(),
        source.leadership_epoch(),
        evidence.hold_id(),
    )
    .ok_or(StorageValueError::InvalidShape)?;
    let expected = if request.lossless_switchover {
        switchover_lineage(source, evidence.epoch())?
    } else {
        successor_lineage(source, evidence.epoch())?
    };
    if request.fence_operation_id.as_bytes() != request.operation_id.as_bytes()
        || request.target != target
        || request.generation != evidence.applied().sequence()
        || application_rpo != 0
        || published_lineage.leadership_epoch() != evidence.epoch()
        || published_lineage != expected
    {
        return Err(StorageValueError::IdentityMismatch);
    }
    Ok(())
}

/// The designated epoch must be above the source's (`ADR-0403` decision 8).
fn designated_epoch(
    source: ChangelogLineageV3,
    target: LeadershipEpochV1,
) -> Result<LeadershipEpochV1, StorageValueError> {
    if target <= source.leadership_epoch() {
        return Err(StorageValueError::IdentityMismatch);
    }
    Ok(target)
}

fn successor_lineage(
    source: ChangelogLineageV3,
    target: LeadershipEpochV1,
) -> Result<ChangelogLineageV3, StorageValueError> {
    let incarnation = source
        .history_incarnation()
        .checked_add(1)
        .ok_or(StorageValueError::SizeOverflow)?;
    let epoch = designated_epoch(source, target)?;
    ChangelogLineageV3::new_with_catalog(
        source.database_id(),
        incarnation,
        epoch,
        source.catalog_digest(),
    )
    .map_err(|_| StorageValueError::InvalidShape)
}

fn switchover_lineage(
    source: ChangelogLineageV3,
    target: LeadershipEpochV1,
) -> Result<ChangelogLineageV3, StorageValueError> {
    let epoch = designated_epoch(source, target)?;
    ChangelogLineageV3::new_with_catalog(
        source.database_id(),
        source.history_incarnation(),
        epoch,
        source.catalog_digest(),
    )
    .map_err(|_| StorageValueError::InvalidShape)
}

impl std::fmt::Debug for ReplicationPromotionRequestV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationPromotionRequestV1([redacted])")
    }
}
impl std::fmt::Debug for ReplicationPromotionSelectionV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationPromotionSelectionV1([redacted])")
    }
}
