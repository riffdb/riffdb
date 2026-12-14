//! Bounded operator values; constructing one does not grant cutover or readiness.
pub use riffdb_auth::ReplicationPromotionRequestV1 as PromoteFollowerRequest;
use riffdb_auth::StoredPromotionAdministrationV1;
use riffdb_types::{
    AdministrationSequence, CommitSequence, ContractBundleHash, ContractMigrationOperationId,
    LeadershipEpochV1, ReplicationFollowerAuditTargetV1, ReplicationPromotionOperationId,
};

/// Summary released by the eventual promotion owner after complete reconciliation.
/// The complete principal, approval and source evidence remain in durable audit.
#[derive(Clone, Eq, PartialEq)]
pub struct PromoteFollowerResult {
    request: PromoteFollowerRequest,
    administration_sequence: AdministrationSequence,
    applied_application: Option<CommitSequence>,
    history_incarnation: u64,
    leadership_epoch: LeadershipEpochV1,
    application_rpo: u64,
    replayed: bool,
    handoff_promotion_receipt: Vec<u8>,
    dropped_cutover_operation_id: Option<ContractMigrationOperationId>,
    dropped_cutover_candidate_bundle_hash: Option<ContractBundleHash>,
}
impl PromoteFollowerResult {
    pub(crate) fn matches_request(&self, request: PromoteFollowerRequest) -> bool {
        self.request == request
    }

    /// Projects checked committed evidence without conferring runtime readiness.
    pub fn from_committed_record(
        record: &StoredPromotionAdministrationV1,
        replayed: bool,
    ) -> Option<Self> {
        let selection = record.attempt().selection()?;
        Some(Self {
            request: record.attempt().request(),
            administration_sequence: record.administration_sequence(),
            applied_application: selection.applied().frontier().application(),
            history_incarnation: selection.published_lineage().history_incarnation(),
            leadership_epoch: selection.published_lineage().leadership_epoch(),
            application_rpo: selection.application_rpo(),
            replayed,
            handoff_promotion_receipt: Vec::new(),
            dropped_cutover_operation_id: record.dropped_cutover_operation_id(),
            dropped_cutover_candidate_bundle_hash: record.dropped_cutover_candidate_bundle_hash(),
        })
    }

    /// Operation ID of the held cutover dropped by an accepted-loss promotion, if any.
    #[must_use]
    pub const fn dropped_cutover_operation_id(&self) -> Option<ContractMigrationOperationId> {
        self.dropped_cutover_operation_id
    }

    /// Candidate bundle hash of the dropped held cutover, if known to the target.
    #[must_use]
    pub const fn dropped_cutover_candidate_bundle_hash(&self) -> Option<ContractBundleHash> {
        self.dropped_cutover_candidate_bundle_hash
    }

    /// Attaches the canonical `AuthoritativeTransactionV3` promotion anchor receipt
    /// for coordinated lossless switchover (`ADR-0353` Decision 3).
    #[must_use]
    pub fn with_handoff_promotion_receipt(mut self, receipt: Vec<u8>) -> Self {
        self.handoff_promotion_receipt = receipt;
        self
    }

    /// Canonical promotion anchor receipt bytes (non-empty for lossless switchover).
    #[must_use]
    pub fn handoff_promotion_receipt(&self) -> &[u8] {
        &self.handoff_promotion_receipt
    }
    /// Stable promotion operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ReplicationPromotionOperationId {
        self.request.operation_id()
    }
    /// Exact old-lineage follower registration target.
    #[must_use]
    pub const fn target(&self) -> ReplicationFollowerAuditTargetV1 {
        self.request.target()
    }
    /// Original registration generation.
    #[must_use]
    pub const fn generation(&self) -> riffdb_auth::ChangelogTransactionSequence {
        self.request.generation()
    }
    /// New-lineage committed control sequence.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// Applied application prefix; None represents BeforeFirst.
    #[must_use]
    pub const fn applied_application(&self) -> Option<CommitSequence> {
        self.applied_application
    }
    /// Checked successor incarnation.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    /// Checked successor leadership epoch.
    #[must_use]
    pub const fn leadership_epoch(&self) -> LeadershipEpochV1 {
        self.leadership_epoch
    }
    /// Exact lost application-sequence count at fencing.
    #[must_use]
    pub const fn application_rpo(&self) -> u64 {
        self.application_rpo
    }
    /// Whether this observation reuses an already committed operation.
    #[must_use]
    pub const fn replayed(&self) -> bool {
        self.replayed
    }
}
impl std::fmt::Debug for PromoteFollowerResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PromoteFollowerResult([redacted])")
    }
}
